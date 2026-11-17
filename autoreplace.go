package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Automatic replacement: each Rebecca host can be tied to a config number of
// the subscription monitor. When a full 15-minute window ends, the Host
// values of that Rebecca host are compared with the hosts the config used in
// the window; if the two sets differ at all, Rebecca's are replaced. Rebecca
// reads hosts from its database for every subscription, so no restart is
// needed.

// rebHost is one active Rebecca host (its Host header values, in order).
type rebHost struct {
	ID     int64
	Remark string
	Hosts  []string
}

// hostStore is the part of Rebecca's database automatic replacement uses.
type hostStore interface {
	ActiveHosts(ctx context.Context) ([]rebHost, error)
	SetHosts(ctx context.Context, id int64, hosts []string) error
}

type autoResult struct {
	HostID int64
	Remark string
	Config int
	Status string // ok | replaced | a problem
	Hosts  string // the hosts Rebecca has after the check
}

type autoReplace struct {
	mu      sync.Mutex
	envPath string
	store   hostStore
	logf    func(string, ...any)
	enabled bool
	mapping map[int64]int // Rebecca host id -> config number (1-based)
	last    time.Time
	window  string // the window the last check used
	results []autoResult
}

func newAutoReplace(envPath string, v map[string]string, store hostStore, logf func(string, ...any)) *autoReplace {
	return &autoReplace{envPath: envPath, store: store, logf: logf,
		enabled: v[keyAutoReplace] == "1", mapping: parseAutoMap(v[keyAutoMap])}
}

// parseAutoMap reads "hostID:config,hostID:config"; bad pairs are skipped.
func parseAutoMap(s string) map[int64]int {
	out := map[int64]int{}
	for _, pair := range strings.Split(s, ",") {
		id, cfg, ok := strings.Cut(strings.TrimSpace(pair), ":")
		hostID, err1 := strconv.ParseInt(id, 10, 64)
		config, err2 := strconv.Atoi(cfg)
		if ok && err1 == nil && err2 == nil && hostID > 0 && config > 0 {
			out[hostID] = config
		}
	}
	return out
}

func formatAutoMap(m map[int64]int) string {
	ids := make([]int64, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	pairs := make([]string, len(ids))
	for i, id := range ids {
		pairs[i] = fmt.Sprintf("%d:%d", id, m[id])
	}
	return strings.Join(pairs, ",")
}

// set saves the switch and the mapping.
func (a *autoReplace) set(enabled bool, mapping map[int64]int) error {
	on := ""
	if enabled {
		on = "1"
	}
	if err := updateEnv(a.envPath, map[string]string{keyAutoReplace: on, keyAutoMap: formatAutoMap(mapping)}); err != nil {
		return err
	}
	a.mu.Lock()
	a.enabled, a.mapping = enabled, mapping
	a.mu.Unlock()
	return nil
}

func sameHostSet(a, b []string) bool {
	set := map[string]bool{}
	for _, h := range a {
		set[strings.ToLower(h)] = true
	}
	other := map[string]bool{}
	for _, h := range b {
		if !set[strings.ToLower(h)] {
			return false
		}
		other[strings.ToLower(h)] = true
	}
	return len(other) == len(set)
}

// apply checks every mapped Rebecca host against the window that just ended.
func (a *autoReplace) apply(ctx context.Context, w subWindowView) {
	a.mu.Lock()
	enabled, mapping := a.enabled, a.mapping
	a.mu.Unlock()
	if !enabled || len(mapping) == 0 {
		return
	}
	byIndex := map[int][]string{}
	for _, c := range w.Configs {
		if c.Copy != "" {
			byIndex[c.Index] = strings.Split(c.Copy, ",")
		}
	}
	var results []autoResult
	hosts, err := a.store.ActiveHosts(ctx)
	if err != nil {
		a.logf("automatic replacement: read rebecca hosts failed: %v", err)
		results = append(results, autoResult{Status: "error reading Rebecca hosts: " + err.Error()})
	}
	byID := map[int64]rebHost{}
	for _, h := range hosts {
		byID[h.ID] = h
	}
	ids := make([]int64, 0, len(mapping))
	for id := range mapping {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		if err != nil {
			break
		}
		h, found := byID[id]
		r := autoResult{HostID: id, Remark: h.Remark, Config: mapping[id], Hosts: strings.Join(h.Hosts, ",")}
		want := byIndex[r.Config]
		switch {
		case !found:
			r.Status = "host not found or disabled in Rebecca"
		case len(want) == 0:
			// Never empty a Rebecca host because the subscription gave nothing.
			r.Status = fmt.Sprintf("config #%d had no hosts in this window; left unchanged", r.Config)
		case sameHostSet(h.Hosts, want):
			r.Status = "ok"
		default:
			if setErr := a.store.SetHosts(ctx, id, want); setErr != nil {
				r.Status = "error: " + setErr.Error()
				a.logf("automatic replacement: host %d (%s) update failed: %v", id, h.Remark, setErr)
				break
			}
			r.Status = "replaced"
			r.Hosts = strings.Join(want, ",")
			a.logf("automatic replacement: host %d (%s) set to config #%d hosts: %s", id, h.Remark, r.Config, r.Hosts)
		}
		results = append(results, r)
	}
	a.mu.Lock()
	a.last, a.results = time.Now(), results
	a.window = w.Start.Format("2006-01-02 15:04:05") + " → " + w.End.Format("15:04:05")
	a.mu.Unlock()
}

type autoView struct {
	Enabled bool
	Mapped  int
	Last    time.Time
	Window  string
	Results []autoResult
}

func (a *autoReplace) snapshot() autoView {
	a.mu.Lock()
	defer a.mu.Unlock()
	return autoView{Enabled: a.enabled, Mapped: len(a.mapping), Last: a.last, Window: a.window,
		Results: append([]autoResult(nil), a.results...)}
}

// rebeccaHosts reads and writes Rebecca's hosts table.
type rebeccaHosts struct {
	db        *sql.DB
	noOptions bool // older Rebecca without the host_options column
}

func (r *rebeccaHosts) ActiveHosts(ctx context.Context) ([]rebHost, error) {
	query := "SELECT id, remark, COALESCE(host, ''), host_options FROM hosts WHERE COALESCE(is_disabled, 0) = 0 ORDER BY sort, id"
	if r.noOptions {
		query = "SELECT id, remark, COALESCE(host, ''), NULL FROM hosts WHERE COALESCE(is_disabled, 0) = 0 ORDER BY id"
	}
	rows, err := r.db.QueryContext(ctx, query)
	if err != nil && !r.noOptions && strings.Contains(err.Error(), "Error 1054") { // unknown column
		r.noOptions = true
		return r.ActiveHosts(ctx)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []rebHost
	for rows.Next() {
		var h rebHost
		var host string
		var options sql.NullString
		if err := rows.Scan(&h.ID, &h.Remark, &host, &options); err != nil {
			return nil, err
		}
		h.Hosts = splitHosts(host)
		if options.Valid && options.String != "" {
			var extra []string
			if json.Unmarshal([]byte(options.String), &extra) == nil {
				for _, e := range extra {
					h.Hosts = append(h.Hosts, splitHosts(e)...)
				}
			}
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

// SetHosts stores every host in host as one comma list and clears
// host_options, the way Rebecca's own panel saves them, then reads the row
// back to confirm the change stuck.
func (r *rebeccaHosts) SetHosts(ctx context.Context, id int64, hosts []string) error {
	list := strings.Join(hosts, ",")
	query := "UPDATE hosts SET host = ?, host_options = NULL WHERE id = ?"
	if r.noOptions {
		query = "UPDATE hosts SET host = ? WHERE id = ?"
	}
	if _, err := r.db.ExecContext(ctx, query, list, id); err != nil {
		return err
	}
	var stored string
	if err := r.db.QueryRowContext(ctx, "SELECT COALESCE(host, '') FROM hosts WHERE id = ?", id).Scan(&stored); err != nil {
		return fmt.Errorf("read back: %w", err)
	}
	if !sameHostSet(splitHosts(stored), hosts) {
		return fmt.Errorf("write did not stick: Rebecca has %q", stored)
	}
	return nil
}

func splitHosts(s string) []string {
	var out []string
	for _, part := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == '\n' || r == '\r' }) {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
