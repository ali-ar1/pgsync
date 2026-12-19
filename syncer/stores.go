package syncer

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

const sqlChunk = 500

func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

func chunkIDs(ids []int64, size int, fn func([]int64) error) error {
	for start := 0; start < len(ids); start += size {
		end := start + size
		if end > len(ids) {
			end = len(ids)
		}
		if err := fn(ids[start:end]); err != nil {
			return err
		}
	}
	return nil
}

// RebeccaDB reads users from and writes usage into Rebecca's MySQL database.
type RebeccaDB struct{ DB *sql.DB }

// ListUsers returns every user with the UUID Rebecca would give them.
func (r RebeccaDB) ListUsers(ctx context.Context) ([]RebeccaUser, error) {
	rows, err := r.DB.QueryContext(ctx, `
SELECT u.id,
       COALESCE(u.username, ''),
       LOWER(COALESCE(u.status, '')),
       COALESCE(u.used_traffic, 0),
       COALESCE(u.data_limit, 0),
       COALESCE(u.expire, 0),
       COALESCE(u.credential_key, ''),
       COALESCE((SELECT CAST(c.settings AS CHAR)
                   FROM user_credentials c
                  WHERE c.user_id = u.id AND LOWER(c.type) = 'vless'
                  ORDER BY c.id LIMIT 1), '')
  FROM users u
 WHERE LOWER(COALESCE(u.status, '')) <> 'deleted' -- Rebecca keeps deleted rows; a re-created user would fight its old row
 ORDER BY u.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var users []RebeccaUser
	for rows.Next() {
		var u RebeccaUser
		var credentialKey, vlessSettings string
		if err := rows.Scan(&u.ID, &u.Username, &u.Status, &u.UsedTraffic, &u.DataLimit, &u.Expire, &credentialKey, &vlessSettings); err != nil {
			return nil, err
		}
		u.UUID = DeriveUUID(vlessSettings, credentialKey)
		users = append(users, u)
	}
	return users, rows.Err()
}

// AddUsage adds bytes to used_traffic in one transaction, the same atomic
// "used_traffic = used_traffic + x" pattern Rebecca itself uses.
func (r RebeccaDB) AddUsage(ctx context.Context, add map[int64]int64) (map[int64]int64, error) {
	// Rebecca writes used_traffic at the same time, so InnoDB sometimes picks
	// this transaction as a deadlock victim. It is then rolled back whole, so
	// running it again cannot add usage twice.
	for attempt := 1; ; attempt++ {
		result, err := r.addUsageOnce(ctx, add)
		if err == nil || attempt == 5 || !lockConflict(err) {
			return result, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(attempt) * 200 * time.Millisecond):
		}
	}
}

// lockConflict reports a MySQL deadlock (1213) or lock wait timeout (1205).
func lockConflict(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "Error 1213") || strings.Contains(msg, "Error 1205")
}

func (r RebeccaDB) addUsageOnce(ctx context.Context, add map[int64]int64) (map[int64]int64, error) {
	ids := make([]int64, 0, len(add))
	for id, value := range add {
		if value > 0 {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] }) // same lock order every time
	result := make(map[int64]int64, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback() //nolint:errcheck
	err = chunkIDs(ids, sqlChunk, func(chunk []int64) error {
		var b strings.Builder
		b.WriteString("UPDATE users SET used_traffic = COALESCE(used_traffic, 0) + CASE id ")
		args := make([]any, 0, len(chunk)*3)
		for _, id := range chunk {
			b.WriteString("WHEN ? THEN ? ")
			args = append(args, id, add[id])
		}
		b.WriteString("ELSE 0 END WHERE id IN (" + placeholders(len(chunk)) + ")")
		for _, id := range chunk {
			args = append(args, id)
		}
		if _, err := tx.ExecContext(ctx, b.String(), args...); err != nil {
			return err
		}
		inArgs := make([]any, len(chunk))
		for i, id := range chunk {
			inArgs[i] = id
		}
		rows, err := tx.QueryContext(ctx, "SELECT id, COALESCE(used_traffic, 0) FROM users WHERE id IN ("+placeholders(len(chunk))+")", inArgs...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id, used int64
			if err := rows.Scan(&id, &used); err != nil {
				return err
			}
			result[id] = used
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	if err := chargeOwnersTx(ctx, tx, ids, add); err != nil {
		return nil, fmt.Errorf("admin usage: %w", err)
	}
	return result, tx.Commit()
}

// Admin and service usage, done the way Rebecca's own usage recorder does it
// (internal/app/nodecontroller/usage_repository.go persistUserUsage): only
// active/on_hold users count; an admin is charged the usage times the
// service's coefficient (or that admin's override on the service); the
// service and the admin-service row get their own totals.

type usageOwner struct{ admin, service sql.NullInt64 }

// chargeOwners splits user usage into admin, service and admin-service totals.
func chargeOwners(add map[int64]int64, owners map[int64]usageOwner, coef map[[2]int64]float64) (admins, services map[int64]int64, adminServices map[[2]int64]int64) {
	admins, services, adminServices = map[int64]int64{}, map[int64]int64{}, map[[2]int64]int64{}
	for id, value := range add {
		owner, ok := owners[id]
		if !ok || value <= 0 {
			continue
		}
		charged := value
		if owner.admin.Valid && owner.service.Valid {
			pair := [2]int64{owner.admin.Int64, owner.service.Int64}
			charged = scaleUsage(value, coef[pair])
			adminServices[pair] += charged
		}
		if owner.admin.Valid {
			admins[owner.admin.Int64] += charged
		}
		if owner.service.Valid {
			services[owner.service.Int64] += value
		}
	}
	return admins, services, adminServices
}

// scaleUsage matches Rebecca's scaleUserUsage: a missing or bad factor is 1.
func scaleUsage(value int64, factor float64) int64 {
	if factor <= 0 || math.IsNaN(factor) || math.IsInf(factor, 0) {
		factor = 1
	}
	scaled := math.Round(float64(value) * factor)
	if scaled >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	if scaled <= 0 {
		return 0
	}
	return int64(scaled)
}

func idArgs(ids []int64) []any {
	out := make([]any, len(ids))
	for i, id := range ids {
		out[i] = id
	}
	return out
}

func sortedKeys[K int64 | [2]int64](m map[K]int64, less func(a, b K) bool) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return less(keys[i], keys[j]) })
	return keys
}

func chargeOwnersTx(ctx context.Context, tx *sql.Tx, ids []int64, add map[int64]int64) error {
	load := func(withServices bool) (map[int64]usageOwner, error) {
		service := "service_id"
		if !withServices {
			service = "NULL"
		}
		owners := map[int64]usageOwner{}
		err := chunkIDs(ids, sqlChunk, func(chunk []int64) error {
			rows, err := tx.QueryContext(ctx, "SELECT id, admin_id, "+service+" FROM users WHERE COALESCE(status, '') IN ('active', 'on_hold') AND id IN ("+placeholders(len(chunk))+")", idArgs(chunk)...)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var id int64
				var o usageOwner
				if err := rows.Scan(&id, &o.admin, &o.service); err != nil {
					return err
				}
				owners[id] = o
			}
			return rows.Err()
		})
		return owners, err
	}
	owners, err := load(true)
	if err != nil && strings.Contains(err.Error(), "Error 1054") { // older Rebecca without services
		owners, err = load(false)
	}
	if err != nil {
		return err
	}

	coef := map[[2]int64]float64{}
	serviceSet := map[int64]bool{}
	for _, o := range owners {
		if o.admin.Valid && o.service.Valid {
			serviceSet[o.service.Int64] = true
		}
	}
	if len(serviceSet) > 0 {
		serviceIDs := make([]int64, 0, len(serviceSet))
		for id := range serviceSet {
			serviceIDs = append(serviceIDs, id)
		}
		rows, err := tx.QueryContext(ctx, `SELECT s.id, COALESCE(s.usage_coefficient, 1), sa.admin_id, sa.usage_coefficient
FROM services s LEFT JOIN service_admins sa ON sa.service_id = s.id
WHERE s.id IN (`+placeholders(len(serviceIDs))+`)`, idArgs(serviceIDs)...)
		if err != nil {
			return err
		}
		defaults := map[int64]float64{}
		overrides := map[[2]int64]float64{}
		for rows.Next() {
			var serviceID int64
			var serviceDefault float64
			var adminID sql.NullInt64
			var override sql.NullFloat64
			if err := rows.Scan(&serviceID, &serviceDefault, &adminID, &override); err != nil {
				rows.Close()
				return err
			}
			defaults[serviceID] = serviceDefault
			if adminID.Valid && override.Valid {
				overrides[[2]int64{adminID.Int64, serviceID}] = override.Float64
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, o := range owners {
			if o.admin.Valid && o.service.Valid {
				pair := [2]int64{o.admin.Int64, o.service.Int64}
				if v, ok := overrides[pair]; ok {
					coef[pair] = v
				} else {
					coef[pair] = defaults[o.service.Int64]
				}
			}
		}
	}

	admins, services, adminServices := chargeOwners(add, owners, coef)
	now := time.Now().UTC()
	byID := func(a, b int64) bool { return a < b }
	for _, id := range sortedKeys(admins, byID) {
		if _, err := tx.ExecContext(ctx, `UPDATE admins
SET users_usage = COALESCE(users_usage, 0) + ?, lifetime_usage = COALESCE(lifetime_usage, 0) + ?
WHERE id = ?`, admins[id], admins[id], id); err != nil {
			return fmt.Errorf("admin %d: %w", id, err)
		}
	}
	for _, id := range sortedKeys(services, byID) {
		if _, err := tx.ExecContext(ctx, `UPDATE services
SET used_traffic = COALESCE(used_traffic, 0) + ?, lifetime_used_traffic = COALESCE(lifetime_used_traffic, 0) + ?,
    users_usage = COALESCE(users_usage, 0) + ?, updated_at = ?
WHERE id = ?`, services[id], services[id], services[id], now, id); err != nil {
			return fmt.Errorf("service %d: %w", id, err)
		}
	}
	byPair := func(a, b [2]int64) bool { return a[0] < b[0] || (a[0] == b[0] && a[1] < b[1]) }
	for _, key := range sortedKeys(adminServices, byPair) {
		if _, err := tx.ExecContext(ctx, `UPDATE service_admins
SET used_traffic = COALESCE(used_traffic, 0) + ?, lifetime_used_traffic = COALESCE(lifetime_used_traffic, 0) + ?, updated_at = ?
WHERE admin_id = ? AND service_id = ?`, adminServices[key], adminServices[key], now, key[0], key[1]); err != nil {
			return fmt.Errorf("admin %d service %d: %w", key[0], key[1], err)
		}
	}
	return nil
}

// StateDB keeps the script's bookkeeping in its own MySQL database, one
// table per PasarGuard panel.
type StateDB struct {
	DB    *sql.DB
	Table string // "" = pgsync_users (the first panel); built by pgsync, never user input
}

func (s StateDB) table() string {
	if s.Table == "" {
		return "pgsync_users"
	}
	return s.Table
}

// Migrate creates the state table if needed.
func (s StateDB) Migrate(ctx context.Context) error {
	_, err := s.DB.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS `+s.table()+` (
  rebecca_id BIGINT NOT NULL PRIMARY KEY,
  rebecca_username VARCHAR(128) NOT NULL DEFAULT '',
  uuid VARCHAR(36) NOT NULL DEFAULT '',
  panel_id BIGINT NOT NULL DEFAULT 0,
  panel_username VARCHAR(128) NOT NULL DEFAULT '',
  panel_baseline BIGINT NOT NULL DEFAULT 0,
  rebecca_used_after BIGINT NOT NULL DEFAULT 0,
  pending_usage BIGINT NOT NULL DEFAULT 0,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	return err
}

// Load reads every state row.
func (s StateDB) Load(ctx context.Context) (map[int64]State, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT rebecca_id, rebecca_username, uuid, panel_id, panel_username,
       panel_baseline, rebecca_used_after, pending_usage FROM `+s.table())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int64]State{}
	for rows.Next() {
		var st State
		if err := rows.Scan(&st.RebeccaID, &st.RebeccaUsername, &st.UUID, &st.PanelID, &st.PanelUsername,
			&st.PanelBaseline, &st.RebeccaUsedAfter, &st.PendingUsage); err != nil {
			return nil, err
		}
		out[st.RebeccaID] = st
	}
	return out, rows.Err()
}

// Save upserts state rows in one transaction.
func (s StateDB) Save(ctx context.Context, states []State) error {
	if len(states) == 0 {
		return nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	for start := 0; start < len(states); start += sqlChunk {
		end := start + sqlChunk
		if end > len(states) {
			end = len(states)
		}
		chunk := states[start:end]
		var b strings.Builder
		b.WriteString(`INSERT INTO ` + s.table() + ` (rebecca_id, rebecca_username, uuid, panel_id, panel_username,
  panel_baseline, rebecca_used_after, pending_usage) VALUES `)
		args := make([]any, 0, len(chunk)*8)
		for i, st := range chunk {
			if i > 0 {
				b.WriteString(",")
			}
			b.WriteString("(?,?,?,?,?,?,?,?)")
			args = append(args, st.RebeccaID, st.RebeccaUsername, st.UUID, st.PanelID, st.PanelUsername,
				st.PanelBaseline, st.RebeccaUsedAfter, st.PendingUsage)
		}
		b.WriteString(` ON DUPLICATE KEY UPDATE rebecca_username = VALUES(rebecca_username), uuid = VALUES(uuid),
  panel_id = VALUES(panel_id), panel_username = VALUES(panel_username), panel_baseline = VALUES(panel_baseline),
  rebecca_used_after = VALUES(rebecca_used_after), pending_usage = VALUES(pending_usage)`)
		if _, err := tx.ExecContext(ctx, b.String(), args...); err != nil {
			return fmt.Errorf("save state: %w", err)
		}
	}
	return tx.Commit()
}
