package syncer

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
)

// Options tunes the engine.
type Options struct {
	DataLimit   int64   // bytes given to every PasarGuard user (e.g. 300 GB)
	ResetAt     int64   // reset PasarGuard usage once it reaches this many bytes
	Concurrency int     // parallel PasarGuard calls
	MaxCreates  int     // new PasarGuard users per cycle (0 = no limit); the rest wait for the next cycle
	DryRun      bool    // plan only: no API writes, no DB writes
	UsageFactor float64 // this panel's usage is multiplied by it before it reaches Rebecca (0 = 1)
	Logf        func(format string, args ...any)
	Now         func() time.Time
}

// Engine runs sync cycles.
type Engine struct {
	Panel   Panel
	Rebecca Rebecca
	State   StateStore
	Opt     Options

	mu        sync.Mutex
	failUntil map[int64]time.Time // creation back-off per Rebecca user
	failCount map[int64]int       // failed creates in a row, for the back-off
	modUntil  map[int64]time.Time // update back-off per panel user id, after a 422
	modCount  map[int64]int
	noReset   atomic.Bool // the panel refuses usage resets (403), learned on the first try
	noUUID    atomic.Bool // the panel refuses UUID changes (403)
}

const createRetryAfter = 30 * time.Minute

func (e *Engine) logf(format string, args ...any) {
	if e.Opt.Logf != nil {
		e.Opt.Logf(format, args...)
	}
}

func (e *Engine) now() time.Time {
	if e.Opt.Now != nil {
		return e.Opt.Now()
	}
	return time.Now()
}

// PanelUsernames returns the names tried for a Rebecca user, in order: the
// Rebecca username, the same name wrapped in "a...a", and a name cleaned to
// PasarGuard's rules with the Rebecca id appended. Only pgsync creates the
// last two, so a user found under them is ours.
func PanelUsernames(rb RebeccaUser) []string {
	name := strings.TrimSpace(rb.Username)
	names := []string{name, "a" + name + "a", safeUsername(name, rb.ID)}
	if strict := strictUsername(name, rb.ID); strict != names[2] {
		names = append(names, strict)
	}
	return names
}

// strictUsername is for panels (resellers) that take only 3-32 letters,
// digits and underscores: anything else becomes one "_".
func strictUsername(name string, id int64) string {
	suffix := fmt.Sprintf("_r%d", id)
	return strictBase(name, 32-len(suffix)) + suffix
}

// randomUsername is the strict name with three random digits, for a name
// the panel keeps refusing (taken there by someone else).
func randomUsername(name string) string {
	return fmt.Sprintf("%s%03d", strictBase(name, 29), rand.IntN(1000))
}

// strictBase keeps letters and digits (anything else becomes one "_"), at most n long.
func strictBase(name string, n int) string {
	var b strings.Builder
	for _, r := range name {
		if !(r < 128 && (unicode.IsLetter(r) || unicode.IsDigit(r))) {
			r = '_'
		}
		if r == '_' && strings.HasSuffix(b.String(), "_") {
			continue
		}
		b.WriteRune(r)
	}
	base := strings.Trim(b.String(), "_")
	if len(base) > n {
		base = strings.TrimRight(base[:n], "_")
	}
	if base == "" {
		base = "u"
	}
	return base
}

// safeUsername makes a name PasarGuard accepts: only a-z A-Z 0-9 - _ @ .,
// no two special characters in a row, at most 128 characters.
func safeUsername(name string, id int64) string {
	const special = "-_@."
	var b strings.Builder
	lastSpecial := false
	for _, r := range name {
		isSpecial := strings.ContainsRune(special, r)
		if !isSpecial && !(r < 128 && (unicode.IsLetter(r) || unicode.IsDigit(r))) {
			r, isSpecial = '_', true
		}
		if isSpecial && lastSpecial {
			continue
		}
		lastSpecial = isSpecial
		b.WriteRune(r)
	}
	suffix := fmt.Sprintf("_r%d", id)
	base := strings.TrimRight(b.String(), special)
	if len(base) > 128-len(suffix) {
		base = strings.TrimRight(base[:128-len(suffix)], special)
	}
	if base == "" {
		base = "u"
	}
	return base + suffix
}

type task struct {
	rb       RebeccaUser
	st       State
	hasState bool
	panel    *PanelUser
	orphan   bool

	create  bool
	desired UserInput
	modify  bool
	reset   bool
	delta   int64
	panelAt int64 // PasarGuard used_traffic observed this cycle

	// results
	created  bool
	adopted  bool
	modified bool
	didReset bool
	failed   bool
}

func (e *Engine) desiredFor(rb RebeccaUser, groups []int64) UserInput {
	status := "disabled"
	if rb.Active() {
		status = "active"
	}
	expire := rb.Expire
	if strings.EqualFold(rb.Status, "on_hold") || expire < 0 {
		expire = 0
	}
	return UserInput{
		Username:  rb.Username,
		UUID:      rb.UUID,
		Status:    status,
		DataLimit: e.Opt.DataLimit,
		Expire:    expire,
		GroupIDs:  groups,
	}
}

func sameIDSet(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	x := append([]int64(nil), a...)
	y := append([]int64(nil), b...)
	sort.Slice(x, func(i, j int) bool { return x[i] < x[j] })
	sort.Slice(y, func(i, j int) bool { return y[i] < y[j] })
	for i := range x {
		if x[i] != y[i] {
			return false
		}
	}
	return true
}

// needsModify compares PasarGuard's current user with what Rebecca wants.
func needsModify(pg PanelUser, want UserInput) bool {
	switch {
	case want.Status == "disabled" && pg.Status != "disabled":
		return true
	case want.Status == "active" && (pg.Status == "disabled" || pg.Status == "expired"):
		return true
	}
	diff := pg.Expire - want.Expire
	if diff < -60 || diff > 60 {
		return true
	}
	if pg.DataLimit != want.DataLimit {
		return true
	}
	if pg.GroupIDs != nil && !sameIDSet(pg.GroupIDs, want.GroupIDs) {
		return true
	}
	if want.UUID != "" && pg.VlessID != "" && !sameUUID(pg.VlessID, want.UUID) {
		return true
	}
	return false
}

// RunOnce performs one full sync cycle.
func (e *Engine) RunOnce(ctx context.Context) (Stats, error) {
	started := e.now()
	stats := Stats{}
	e.mu.Lock()
	if e.modUntil == nil {
		e.modUntil, e.modCount = map[int64]time.Time{}, map[int64]int{}
	}
	e.mu.Unlock()

	states, err := e.State.Load(ctx)
	if err != nil {
		return stats, fmt.Errorf("load state: %w", err)
	}
	if err := e.flushPending(ctx, states); err != nil {
		return stats, err
	}

	rbUsers, err := e.Rebecca.ListUsers(ctx)
	if err != nil {
		return stats, fmt.Errorf("read rebecca users: %w", err)
	}
	panelUsers, err := e.Panel.ListUsers(ctx)
	if err != nil {
		return stats, fmt.Errorf("read pasarguard users: %w", err)
	}
	groups, err := e.Panel.GroupIDs(ctx)
	if err != nil {
		return stats, fmt.Errorf("read pasarguard groups: %w", err)
	}
	if len(groups) == 0 {
		return stats, errors.New("pasarguard has no groups; refusing to create users without inbounds")
	}
	stats.RebeccaUsers = len(rbUsers)
	stats.PanelUsers = len(panelUsers)

	byID := make(map[int64]*PanelUser, len(panelUsers))
	byName := make(map[string]*PanelUser, len(panelUsers))
	for i := range panelUsers {
		pu := &panelUsers[i]
		byID[pu.ID] = pu
		byName[strings.ToLower(pu.Username)] = pu
	}

	now := e.now()
	seen := make(map[int64]bool, len(rbUsers))
	claimed := make(map[int64]bool, len(rbUsers)) // panel IDs used by a Rebecca user this cycle
	for _, rb := range rbUsers {
		if st, ok := states[rb.ID]; ok && st.PanelID > 0 && byID[st.PanelID] != nil {
			claimed[st.PanelID] = true
		}
	}
	tasks := make([]*task, 0, len(rbUsers))
	creates := 0

	for _, rb := range rbUsers {
		if rb.UUID == "" || strings.TrimSpace(rb.Username) == "" {
			stats.Skipped++
			continue
		}
		seen[rb.ID] = true
		t := &task{rb: rb}
		t.st, t.hasState = states[rb.ID]
		if t.hasState && t.st.PanelID > 0 {
			t.panel = byID[t.st.PanelID]
		}
		t.desired = e.desiredFor(rb, groups)

		if t.panel == nil {
			// Adopt an existing PasarGuard user with the same UUID (state lost or
			// user created earlier) instead of creating a duplicate.
			// A revoke in Rebecca changes the UUID, so a name match is also enough
			// for the "a<name>a" fallback (only pgsync creates those) and for the
			// panel name our state already recorded for this user.
			for i, name := range PanelUsernames(rb) {
				candidate := byName[strings.ToLower(name)]
				if candidate == nil || claimed[candidate.ID] {
					continue
				}
				ours := i > 0 || (t.hasState && strings.EqualFold(t.st.PanelUsername, candidate.Username))
				if ours || sameUUID(candidate.VlessID, rb.UUID) {
					t.panel = candidate
					t.adopted = true
					t.hasState = true
					claimed[candidate.ID] = true
					t.st = State{RebeccaID: rb.ID, PanelID: candidate.ID, PanelUsername: candidate.Username,
						PanelBaseline: candidate.UsedTraffic, RebeccaUsedAfter: rb.UsedTraffic}
					break
				}
			}
		}

		if t.panel == nil {
			// Only active (or on_hold) Rebecca users get a PasarGuard account;
			// an inactive one is created later, on the first cycle after it
			// becomes active again.
			if !rb.Active() {
				continue
			}
			e.mu.Lock()
			blockedUntil := e.failUntil[rb.ID]
			e.mu.Unlock()
			if now.Before(blockedUntil) {
				stats.Skipped++
				continue
			}
			if e.Opt.MaxCreates > 0 && creates >= e.Opt.MaxCreates {
				stats.Skipped++ // a slow panel is filled over several cycles, not flooded
				continue
			}
			creates++
			t.create = true
			tasks = append(tasks, t)
			continue
		}

		pg := *t.panel
		t.panelAt = pg.UsedTraffic
		if t.hasState && !t.adopted {
			delta := pg.UsedTraffic - t.st.PanelBaseline
			if delta < 0 { // PasarGuard usage was reset outside this cycle
				delta = pg.UsedTraffic
			}
			t.delta = delta
			if rb.UsedTraffic < t.st.RebeccaUsedAfter { // Rebecca reset/lowered usage
				t.reset = pg.UsedTraffic > 0
			}
		}
		if pg.UsedTraffic > 0 && ((e.Opt.ResetAt > 0 && pg.UsedTraffic >= e.Opt.ResetAt) || pg.Status == "limited") {
			t.reset = true
		}
		if e.noReset.Load() {
			e.raiseInsteadOfReset(t, pg)
		}
		if e.noUUID.Load() {
			t.desired.UUID = ""
		}
		t.modify = needsModify(pg, t.desired)
		if t.modify {
			e.mu.Lock()
			until := e.modUntil[pg.ID]
			e.mu.Unlock()
			if now.Before(until) {
				t.modify = false
				stats.Skipped++
			}
		}
		tasks = append(tasks, t)
	}

	// Rebecca rows that disappeared: disable their PasarGuard user.
	for id, st := range states {
		if seen[id] || st.PanelID <= 0 || claimed[st.PanelID] {
			continue
		}
		pg := byID[st.PanelID]
		if pg == nil || pg.Status == "disabled" {
			continue
		}
		tasks = append(tasks, &task{st: st, hasState: true, panel: pg, orphan: true, modify: true,
			desired: UserInput{Status: "disabled", DataLimit: -1, Expire: -1}})
	}

	stats.Skipped += e.execute(ctx, tasks)

	var save []State
	for _, t := range tasks {
		switch {
		case t.failed:
			stats.Errors++
		}
		if t.created {
			stats.Created++
		}
		if t.adopted {
			stats.Adopted++
		}
		if t.modified {
			stats.Modified++
			if t.desired.Status == "disabled" {
				stats.Disabled++
			}
		}
		if t.didReset {
			stats.Resets++
		}
		if !t.hasState || t.panel == nil {
			continue
		}
		st := t.st
		if !t.orphan {
			st.RebeccaID = t.rb.ID
			st.RebeccaUsername = t.rb.Username
			st.UUID = t.rb.UUID
			st.RebeccaUsedAfter = t.rb.UsedTraffic
		}
		st.PanelID = t.panel.ID
		st.PanelUsername = t.panel.Username
		if !t.created && !t.adopted {
			st.PanelBaseline = t.panelAt
			if t.didReset {
				st.PanelBaseline = 0
			}
			if t.delta > 0 {
				charged := scaleUsage(t.delta, e.Opt.UsageFactor)
				st.PendingUsage += charged
				stats.UsageUsers++
				stats.UsageBytes += charged
			}
		}
		save = append(save, st)
	}

	if e.Opt.DryRun {
		stats.Duration = e.now().Sub(started)
		return stats, nil
	}
	// Persist the new baselines (with the usage marked pending) before touching
	// Rebecca, so a crash can never count the same PasarGuard traffic twice.
	if err := e.State.Save(ctx, save); err != nil {
		return stats, fmt.Errorf("save state: %w", err)
	}
	pending := map[int64]State{}
	for _, st := range save {
		if st.PendingUsage > 0 {
			pending[st.RebeccaID] = st
		}
	}
	if err := e.flushPending(ctx, pending); err != nil {
		return stats, err
	}
	stats.Duration = e.now().Sub(started)
	return stats, nil
}

// flushPending writes pending usage into Rebecca and clears it.
func (e *Engine) flushPending(ctx context.Context, states map[int64]State) error {
	add := map[int64]int64{}
	for id, st := range states {
		if st.PendingUsage > 0 {
			add[id] = st.PendingUsage
		}
	}
	if len(add) == 0 || e.Opt.DryRun {
		return nil
	}
	newUsed, err := e.Rebecca.AddUsage(ctx, add)
	if err != nil {
		return fmt.Errorf("add usage to rebecca: %w", err)
	}
	cleared := make([]State, 0, len(add))
	for id := range add {
		st := states[id]
		st.PendingUsage = 0
		if used, ok := newUsed[id]; ok {
			st.RebeccaUsedAfter = used
		}
		states[id] = st
		cleared = append(cleared, st)
	}
	if err := e.State.Save(ctx, cleared); err != nil {
		return fmt.Errorf("clear pending usage: %w", err)
	}
	return nil
}

// tailReserve is the part of a cycle's deadline kept for saving state and
// charging usage after the panel work; tasks not started by then wait.
const tailReserve = 3 * time.Minute

// execute runs the panel work and returns how many tasks it left for the
// next cycle because the deadline was near (a slow panel must not cost the
// state save, or the usage of every user, of the whole cycle).
func (e *Engine) execute(ctx context.Context, tasks []*task) (skipped int) {
	work := ctx
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		work, cancel = context.WithDeadline(ctx, deadline.Add(-tailReserve))
		defer cancel()
	}
	workers := e.Opt.Concurrency
	if workers <= 0 {
		workers = 8
	}
	queue := make(chan *task)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range queue {
				e.runTask(work, t)
			}
		}()
	}
	for _, t := range tasks {
		if !t.create && !t.modify && !t.reset {
			continue
		}
		if work.Err() != nil { // select picks at random when both are ready
			skipped++
			continue
		}
		select {
		case queue <- t:
		case <-work.Done():
			skipped++
		}
	}
	close(queue)
	wg.Wait()
	return skipped
}

// learnPanelRules reads a refused update from a reseller panel: a renewal
// refused (422 with a later expire) means usage can't be reset there, so a
// renewal must raise the limit too; a UUID change refused (403) means the
// panel keeps its own UUID. It reports whether t.desired changed for a retry.
func (e *Engine) learnPanelRules(t *task, err error) bool {
	var apiErr *APIError
	if err == nil || !errors.As(err, &apiErr) || t.desired.DataLimit < 0 {
		return false
	}
	pg := *t.panel
	switch {
	case apiErr.Status == http.StatusUnprocessableEntity && t.desired.Expire > pg.Expire+60:
		if !e.noReset.Swap(true) {
			e.logf("the panel refuses renewals without more volume; raising data limits instead of resetting usage")
		}
		before := t.desired
		e.raiseInsteadOfReset(t, pg)
		return t.desired.DataLimit != before.DataLimit || t.desired.Expire != before.Expire
	case apiErr.Status == http.StatusForbidden && t.desired.UUID != "" && pg.VlessID != "" && !sameUUID(pg.VlessID, t.desired.UUID):
		if !e.noUUID.Swap(true) {
			e.logf("the panel refuses UUID changes; leaving its UUIDs as they are")
		}
		t.desired.UUID = ""
		return true
	}
	return false
}

func unavailable(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.Status == http.StatusServiceUnavailable
}

func forbidden(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.Status == http.StatusForbidden
}

// raiseInsteadOfReset is for panels that refuse usage resets (resellers):
// the user gets room by a higher data limit instead. Such panels accept a
// renewal (new expire) only with a higher limit too, and a raised limit is
// never lowered again.
func (e *Engine) raiseInsteadOfReset(t *task, pg PanelUser) {
	if t.reset = false; e.Opt.DataLimit <= 0 || t.desired.DataLimit < 0 {
		return // unlimited, or an orphan being disabled
	}
	// Such panels take a new volume or expire only as a renewal: both higher,
	// by whole days. Anything else would be refused, so the panel's own
	// values stay (status changes still go through).
	if pg.Expire <= 0 || pg.DataLimit <= 0 || t.desired.Expire < pg.Expire+86400 {
		t.desired.DataLimit, t.desired.Expire = pg.DataLimit, pg.Expire
		return
	}
	// Fresh room for the new period; at least 1 GB more, as a renewal must add volume.
	t.desired.DataLimit = max(t.desired.DataLimit, pg.UsedTraffic+e.Opt.DataLimit, pg.DataLimit+1<<30)
}

func conflict(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.Status == http.StatusConflict
}

func retryableName(err error) bool {
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	switch apiErr.Status {
	case http.StatusBadRequest, http.StatusConflict, http.StatusUnprocessableEntity:
		return true
	}
	return false
}

func (e *Engine) runTask(ctx context.Context, t *task) {
	if e.Opt.DryRun {
		if t.create {
			t.created = true
			t.hasState = true
			t.panel = &PanelUser{Username: t.rb.Username}
		}
		t.didReset = t.reset
		t.modified = t.modify
		return
	}
	if t.create {
		var lastErr error
		var adopted *PanelUser
		names := PanelUsernames(t.rb)
		ours := len(names) // names only pgsync uses; random ones after them are not
		for i := 0; i < len(names); i++ {
			name := names[i]
			in := t.desired
			in.Username = name
			created, err := e.Panel.CreateUser(ctx, in)
			if err != nil && conflict(err) {
				// The user exists but the list missed it: adopt it if it is ours
				// (same UUID, or the "a<name>a" fallback only pgsync creates).
				existing, getErr := e.Panel.GetUser(ctx, name)
				if getErr == nil && existing.ID > 0 && ((i > 0 && i < ours) || sameUUID(existing.VlessID, t.rb.UUID)) {
					adopted = &existing
					break
				}
				if getErr != nil && in.UUID != "" {
					// The name is free, so the UUID is taken (by another service on
					// a reseller panel): let the panel pick one, and keep it.
					in.UUID = ""
					if !e.noUUID.Swap(true) {
						e.logf("a UUID is taken on the panel; users there keep the UUID the panel gives them")
					}
					created, err = e.Panel.CreateUser(ctx, in)
				}
			}
			if err == nil {
				t.panel = &created
				t.created = true
				t.hasState = true
				t.st = State{RebeccaID: t.rb.ID, PanelID: created.ID, PanelUsername: created.Username,
					PanelBaseline: 0, RebeccaUsedAfter: t.rb.UsedTraffic}
				lastErr = nil
				break
			}
			lastErr = err
			if !retryableName(err) && !unavailable(err) {
				break
			}
			if i < ours && !retryableName(err) {
				i = ours - 1 // 503 on a name: the panel won't take it, go to random names
			}
			if i == len(names)-1 && len(names) < ours+3 {
				names = append(names, randomUsername(t.rb.Username)) // up to three tries
			}
		}
		if adopted != nil {
			t.panel = adopted
			t.adopted = true
			t.hasState = true
			t.st = State{RebeccaID: t.rb.ID, PanelID: adopted.ID, PanelUsername: adopted.Username,
				PanelBaseline: adopted.UsedTraffic, RebeccaUsedAfter: t.rb.UsedTraffic}
			t.modify = needsModify(*adopted, t.desired)
			e.logf("%q already existed in PasarGuard as %q; adopted it", t.rb.Username, adopted.Username)
			lastErr = nil
		}
		if lastErr != nil && ctx.Err() != nil {
			return // cut by the cycle's own deadline: not the panel's answer, try again next cycle
		}
		if lastErr != nil {
			t.failed = true
			e.mu.Lock()
			if e.failUntil == nil {
				e.failUntil, e.failCount = map[int64]time.Time{}, map[int64]int{}
			}
			// Doubling back-off (30m up to 16h): users a panel keeps refusing must
			// not take every create slot from the ones it would accept.
			e.failCount[t.rb.ID]++
			wait := createRetryAfter << min(e.failCount[t.rb.ID]-1, 5)
			e.failUntil[t.rb.ID] = e.now().Add(wait)
			e.mu.Unlock()
			e.logf("create %q failed (retry in %s): %v", t.rb.Username, wait, lastErr)
			return
		}
		if t.created || t.adopted {
			e.mu.Lock()
			delete(e.failCount, t.rb.ID)
			e.mu.Unlock()
		}
		if t.created {
			// Created users start active; mirror a disabled Rebecca status right away.
			t.modify = t.desired.Status == "disabled"
		}
	}
	if t.reset && t.panel != nil {
		if err := e.Panel.ResetUsage(ctx, *t.panel); forbidden(err) {
			if !e.noReset.Swap(true) {
				e.logf("the panel refuses usage resets; raising data limits instead")
			}
			e.raiseInsteadOfReset(t, *t.panel)
			t.modify = needsModify(*t.panel, t.desired)
		} else if err != nil {
			t.failed = true
			e.logf("reset usage of %q failed: %v", t.panel.Username, err)
		} else {
			t.didReset = true
		}
	}
	if t.modify && t.panel != nil {
		err := e.Panel.ModifyUser(ctx, *t.panel, t.desired)
		for range 2 { // one retry per rule learned (a UUID refusal can hide a renewal refusal)
			if !e.learnPanelRules(t, err) {
				break
			}
			if !needsModify(*t.panel, t.desired) {
				err = nil // nothing the panel would take is left to change
				break
			}
			err = e.Panel.ModifyUser(ctx, *t.panel, t.desired)
		}
		var apiErr *APIError
		switch {
		case err != nil && ctx.Err() != nil:
			// cut by the cycle's deadline: try again next cycle
		case err != nil:
			t.failed = true
			wait := ""
			if errors.As(err, &apiErr) && apiErr.Status == http.StatusUnprocessableEntity {
				// Refused as it stands (e.g. a reseller's pending change): retrying
				// every cycle only adds to the panel's queue, so back off.
				wait = fmt.Sprintf(" (retry in %s)", e.backOff(e.modUntil, e.modCount, t.panel.ID))
			}
			e.logf("update %q failed%s: %v", t.panel.Username, wait, err)
		default:
			t.modified = true
			e.mu.Lock()
			delete(e.modCount, t.panel.ID)
			e.mu.Unlock()
		}
	}
}

// backOff records one more failure for key and returns the wait before the
// next try: 30m doubling up to 16h.
func (e *Engine) backOff(until map[int64]time.Time, count map[int64]int, key int64) time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	count[key]++
	wait := createRetryAfter << min(count[key]-1, 5)
	until[key] = e.now().Add(wait)
	return wait
}

// PanelOrphans returns the PasarGuard users that belong to no current
// (not deleted) Rebecca user: not tied to one by saved state, not carrying
// its UUID, and (for a Rebecca user not tied to any account yet) not under
// one of its names. Nothing is changed.
func (e *Engine) PanelOrphans(ctx context.Context) (orphans []PanelUser, rebeccaUsers, panelUsers int, err error) {
	rbUsers, err := e.Rebecca.ListUsers(ctx)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("read rebecca users: %w", err)
	}
	if len(rbUsers) == 0 {
		return nil, 0, 0, errors.New("Rebecca returned no users; refusing to judge PasarGuard users")
	}
	states, err := e.State.Load(ctx)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("load state: %w", err)
	}
	all, err := e.Panel.ListUsers(ctx)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("read pasarguard users: %w", err)
	}
	keepID := map[int64]bool{}
	keepName := map[string]bool{}
	keepUUID := map[string]bool{}
	exists := make(map[int64]bool, len(all))
	for _, pu := range all {
		exists[pu.ID] = true
	}
	for _, rb := range rbUsers {
		if st, ok := states[rb.ID]; ok && st.PanelID > 0 && exists[st.PanelID] {
			// Tied to one account: its names no longer protect others, e.g. the
			// old account of a user deleted and re-created with the same name.
			keepID[st.PanelID] = true
		} else {
			for _, name := range PanelUsernames(rb) {
				keepName[strings.ToLower(name)] = true
			}
		}
		if id, ok := normalizeUUID(rb.UUID); ok {
			keepUUID[id] = true
		}
	}
	for _, pu := range all {
		if keepID[pu.ID] || keepName[strings.ToLower(pu.Username)] {
			continue
		}
		if id, ok := normalizeUUID(pu.VlessID); ok && keepUUID[id] {
			continue
		}
		orphans = append(orphans, pu)
	}
	if len(all) > 0 && len(orphans) == len(all) {
		return nil, len(rbUsers), len(all), errors.New("every PasarGuard user looks unowned; refusing")
	}
	return orphans, len(rbUsers), len(all), nil
}
