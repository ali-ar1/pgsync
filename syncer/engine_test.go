package syncer

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

const gb = int64(1 << 30)

// ---- fakes -------------------------------------------------------------

type fakePanel struct {
	mu        sync.Mutex
	users     map[int64]*PanelUser
	nextID    int64
	groups    []int64
	rejectRaw map[string]bool // usernames PasarGuard refuses (422)
	hidden    map[int64]bool  // users ListUsers misses (unstable paging)
	creates   []UserInput
	modifies  []UserInput
	resets    []int64
	noReset   bool   // refuses usage resets like a reseller panel
	reseller  bool   // also refuses renewals without more volume, and UUID changes
	rejectAll bool   // refuses every name with 503, like a reseller for a taken name
	takenUUID string // a UUID another service on the panel already uses (409)
	hang      bool   // creates never answer (until the caller gives up)
	pending   bool   // updates refused with 422, like a reseller's pending change
}

func newFakePanel() *fakePanel {
	return &fakePanel{users: map[int64]*PanelUser{}, nextID: 100, groups: []int64{1, 2, 3}, rejectRaw: map[string]bool{}}
}

func (p *fakePanel) ListUsers(context.Context) ([]PanelUser, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]PanelUser, 0, len(p.users))
	for _, u := range p.users {
		if p.hidden[u.ID] {
			continue
		}
		cp := *u
		cp.GroupIDs = append([]int64(nil), u.GroupIDs...)
		out = append(out, cp)
	}
	return out, nil
}

func (p *fakePanel) GroupIDs(context.Context) ([]int64, error) { return p.groups, nil }

func (p *fakePanel) GetUser(_ context.Context, username string) (PanelUser, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, u := range p.users {
		if strings.EqualFold(u.Username, username) {
			return *u, nil
		}
	}
	return PanelUser{}, &APIError{Status: http.StatusNotFound, Body: `{"detail":"User not found"}`}
}

func (p *fakePanel) CreateUser(ctx context.Context, in UserInput) (PanelUser, error) {
	if p.hang {
		<-ctx.Done()
		return PanelUser{}, ctx.Err()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.creates = append(p.creates, in)
	if in.UUID != "" && in.UUID == p.takenUUID {
		return PanelUser{}, &APIError{Status: http.StatusConflict, Body: `{"detail":"UUID taken"}`}
	}
	if p.rejectAll {
		return PanelUser{}, &APIError{Status: http.StatusServiceUnavailable, Body: `{"detail":"unavailable"}`}
	}
	if p.rejectRaw[in.Username] {
		return PanelUser{}, &APIError{Status: http.StatusUnprocessableEntity, Body: `{"detail":"invalid username"}`}
	}
	for _, u := range p.users {
		if strings.EqualFold(u.Username, in.Username) {
			return PanelUser{}, &APIError{Status: http.StatusConflict, Body: `{"detail":"User already exists"}`}
		}
	}
	p.nextID++
	u := &PanelUser{ID: p.nextID, Username: in.Username, Status: "active", DataLimit: in.DataLimit,
		Expire: in.Expire, VlessID: in.UUID, GroupIDs: append([]int64(nil), in.GroupIDs...)}
	p.users[u.ID] = u
	return *u, nil
}

func (p *fakePanel) ModifyUser(_ context.Context, user PanelUser, in UserInput) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.modifies = append(p.modifies, in)
	u := p.users[user.ID]
	if u == nil {
		return &APIError{Status: http.StatusNotFound, Body: `{"detail":"User not found"}`}
	}
	if p.pending {
		return &APIError{Status: http.StatusUnprocessableEntity, Body: `{"detail":"follow up the previous change first"}`}
	}
	if p.reseller && in.UUID != "" && !sameUUID(u.VlessID, in.UUID) {
		return &APIError{Status: http.StatusForbidden, Body: `{"detail":"change the UUID in the bot"}`}
	}
	if p.reseller && in.Expire > u.Expire && in.DataLimit <= u.DataLimit {
		return &APIError{Status: http.StatusUnprocessableEntity, Body: `{"detail":"renew with more volume"}`}
	}
	if in.Status != "" {
		u.Status = in.Status
	}
	if in.DataLimit >= 0 {
		u.DataLimit = in.DataLimit
	}
	if in.Expire >= 0 {
		u.Expire = in.Expire
	}
	if in.GroupIDs != nil {
		u.GroupIDs = append([]int64(nil), in.GroupIDs...)
	}
	if in.UUID != "" {
		u.VlessID = in.UUID
	}
	return nil
}

func (p *fakePanel) DeleteUsers(_ context.Context, users []PanelUser) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, u := range users {
		delete(p.users, u.ID)
	}
	return nil
}

func (p *fakePanel) ResetUsage(_ context.Context, user PanelUser) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.resets = append(p.resets, user.ID)
	if p.noReset {
		return &APIError{Status: http.StatusForbidden, Body: `{"detail":"not available"}`}
	}
	if u := p.users[user.ID]; u != nil {
		u.UsedTraffic = 0
		if u.Status == "limited" {
			u.Status = "active"
		}
	}
	return nil
}

func (p *fakePanel) byName(name string) *PanelUser {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, u := range p.users {
		if u.Username == name {
			return u
		}
	}
	return nil
}

func (p *fakePanel) use(name string, bytes int64) {
	u := p.byName(name)
	p.mu.Lock()
	u.UsedTraffic += bytes
	p.mu.Unlock()
}

type fakeRebecca struct {
	users   map[int64]*RebeccaUser
	addErr  error
	addCall int
}

func (r *fakeRebecca) ListUsers(context.Context) ([]RebeccaUser, error) {
	out := []RebeccaUser{}
	for id := int64(1); id <= 1000; id++ {
		if u, ok := r.users[id]; ok {
			out = append(out, *u)
		}
	}
	return out, nil
}

func (r *fakeRebecca) AddUsage(_ context.Context, add map[int64]int64) (map[int64]int64, error) {
	r.addCall++
	if r.addErr != nil {
		return nil, r.addErr
	}
	out := map[int64]int64{}
	for id, v := range add {
		r.users[id].UsedTraffic += v
		out[id] = r.users[id].UsedTraffic
	}
	return out, nil
}

type fakeState struct {
	rows    map[int64]State
	saveErr error
}

func (s *fakeState) Load(context.Context) (map[int64]State, error) {
	out := map[int64]State{}
	for k, v := range s.rows {
		out[k] = v
	}
	return out, nil
}

func (s *fakeState) Save(_ context.Context, states []State) error {
	if s.saveErr != nil {
		return s.saveErr
	}
	for _, st := range states {
		s.rows[st.RebeccaID] = st
	}
	return nil
}

type env struct {
	panel   *fakePanel
	rebecca *fakeRebecca
	state   *fakeState
	engine  *Engine
}

func newEnv(t *testing.T, users ...RebeccaUser) *env {
	t.Helper()
	e := &env{panel: newFakePanel(), rebecca: &fakeRebecca{users: map[int64]*RebeccaUser{}}, state: &fakeState{rows: map[int64]State{}}}
	for i := range users {
		u := users[i]
		e.rebecca.users[u.ID] = &u
	}
	e.engine = &Engine{Panel: e.panel, Rebecca: e.rebecca, State: e.state,
		Opt: Options{DataLimit: 300 * gb, ResetAt: 250 * gb, Concurrency: 4, Logf: t.Logf,
			Now: func() time.Time { return time.Unix(1_800_000_000, 0) }}}
	return e
}

func (e *env) run(t *testing.T) Stats {
	t.Helper()
	stats, err := e.engine.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	return stats
}

const (
	uuidA = "11111111-2222-3333-4444-555555555555"
	uuidB = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
)

func alice() RebeccaUser {
	return RebeccaUser{ID: 1, Username: "alice", Status: "active", UsedTraffic: 5 * gb, DataLimit: 50 * gb, Expire: 1_900_000_000, UUID: uuidA}
}

// ---- tests -------------------------------------------------------------

func TestCreatesUserWithSameUUIDExpireAllGroupsAnd300GB(t *testing.T) {
	e := newEnv(t, alice())
	stats := e.run(t)
	if stats.Created != 1 {
		t.Fatalf("created = %d", stats.Created)
	}
	u := e.panel.byName("alice")
	if u == nil || u.VlessID != uuidA || u.Expire != 1_900_000_000 || u.DataLimit != 300*gb || !sameIDSet(u.GroupIDs, []int64{1, 2, 3}) || u.Status != "active" {
		t.Fatalf("panel user = %+v", u)
	}
	st := e.state.rows[1]
	if st.PanelID != u.ID || st.PanelBaseline != 0 || st.RebeccaUsedAfter != 5*gb {
		t.Fatalf("state = %+v", st)
	}
	// Second cycle with nothing changed does nothing.
	stats = e.run(t)
	if stats.Created+stats.Modified+stats.Resets+stats.UsageUsers != 0 || len(e.panel.creates) != 1 {
		t.Fatalf("idle cycle did work: %+v", stats)
	}
}

func TestAddsPanelUsageToRebeccaAndKeepsRebeccaOwnUsage(t *testing.T) {
	e := newEnv(t, alice())
	e.run(t)
	e.panel.use("alice", 2*gb)
	e.rebecca.users[1].UsedTraffic += 1 * gb // Rebecca's own nodes
	stats := e.run(t)
	if stats.UsageBytes != 2*gb || e.rebecca.users[1].UsedTraffic != 8*gb {
		t.Fatalf("usage stats=%+v rebecca used=%d", stats, e.rebecca.users[1].UsedTraffic)
	}
	e.panel.use("alice", 1*gb)
	e.run(t)
	if e.rebecca.users[1].UsedTraffic != 9*gb {
		t.Fatalf("second delta: rebecca used=%d, want 9GB", e.rebecca.users[1].UsedTraffic)
	}
	st := e.state.rows[1]
	if st.PanelBaseline != 3*gb || st.PendingUsage != 0 || st.RebeccaUsedAfter != 9*gb {
		t.Fatalf("state = %+v", st)
	}
}

func TestRebeccaResetResetsPanelUsage(t *testing.T) {
	e := newEnv(t, alice())
	e.run(t)
	e.panel.use("alice", 4*gb)
	e.run(t)                           // rebecca now 9GB
	e.rebecca.users[1].UsedTraffic = 0 // admin pressed reset in Rebecca
	e.panel.use("alice", 1*gb)         // traffic after the reset
	stats := e.run(t)
	if stats.Resets != 1 || e.panel.byName("alice").UsedTraffic != 0 {
		t.Fatalf("panel not reset: %+v", stats)
	}
	if e.rebecca.users[1].UsedTraffic != 1*gb {
		t.Fatalf("rebecca used after reset = %d, want 1GB", e.rebecca.users[1].UsedTraffic)
	}
	e.panel.use("alice", 2*gb)
	e.run(t)
	if e.rebecca.users[1].UsedTraffic != 3*gb {
		t.Fatalf("baseline after reset wrong: rebecca used = %d, want 3GB", e.rebecca.users[1].UsedTraffic)
	}
}

func TestPanelUsageResetAtThresholdWithoutLosingUsage(t *testing.T) {
	big := alice()
	big.DataLimit = 0
	e := newEnv(t, big)
	e.run(t)
	e.panel.use("alice", 260*gb)
	stats := e.run(t)
	if stats.Resets != 1 || e.panel.byName("alice").UsedTraffic != 0 {
		t.Fatalf("expected threshold reset: %+v", stats)
	}
	if e.rebecca.users[1].UsedTraffic != 265*gb {
		t.Fatalf("usage lost on reset: %d", e.rebecca.users[1].UsedTraffic)
	}
	e.panel.use("alice", 3*gb)
	e.run(t)
	if e.rebecca.users[1].UsedTraffic != 268*gb {
		t.Fatalf("after reset: %d", e.rebecca.users[1].UsedTraffic)
	}
}

func TestPanelLimitedStatusIsResetEvenBelowThreshold(t *testing.T) {
	e := newEnv(t, alice())
	e.run(t)
	u := e.panel.byName("alice")
	u.UsedTraffic = 10 * gb
	u.Status = "limited"
	e.run(t)
	if e.panel.byName("alice").Status != "active" || e.panel.byName("alice").UsedTraffic != 0 {
		t.Fatalf("limited panel user not revived: %+v", *e.panel.byName("alice"))
	}
}

func TestRebeccaLimitedOrExpiredDisablesAndReEnables(t *testing.T) {
	e := newEnv(t, alice())
	e.run(t)
	for _, status := range []string{"limited", "expired", "disabled", "deleted"} {
		e.rebecca.users[1].Status = status
		e.run(t)
		if got := e.panel.byName("alice").Status; got != "disabled" {
			t.Fatalf("rebecca %s -> panel %s", status, got)
		}
		e.rebecca.users[1].Status = "active"
		e.run(t)
		if got := e.panel.byName("alice").Status; got != "active" {
			t.Fatalf("rebecca active again -> panel %s", got)
		}
	}
}

func TestRebeccaEditOfExpireAndUUIDIsMirrored(t *testing.T) {
	e := newEnv(t, alice())
	e.run(t)
	e.rebecca.users[1].Expire = 1_950_000_000
	e.rebecca.users[1].UUID = uuidB
	stats := e.run(t)
	u := e.panel.byName("alice")
	if stats.Modified != 1 || u.Expire != 1_950_000_000 || u.VlessID != uuidB {
		t.Fatalf("edit not mirrored: stats=%+v user=%+v", stats, *u)
	}
	e.rebecca.users[1].Expire = 0 // made unlimited
	e.run(t)
	if e.panel.byName("alice").Expire != 0 {
		t.Fatalf("unlimited expire not mirrored")
	}
}

func TestUsernameFallbackWrapsWithA(t *testing.T) {
	odd := alice()
	odd.Username = "x"
	e := newEnv(t, odd)
	e.panel.rejectRaw["x"] = true
	e.run(t)
	if e.panel.byName("axa") == nil {
		t.Fatalf("fallback username not used: creates=%+v", e.panel.creates)
	}
	if e.state.rows[1].PanelUsername != "axa" {
		t.Fatalf("state username = %q", e.state.rows[1].PanelUsername)
	}
}

func TestUsernameTakenByOtherUUIDUsesFallback(t *testing.T) {
	e := newEnv(t, alice())
	e.panel.users[5] = &PanelUser{ID: 5, Username: "alice", Status: "active", VlessID: uuidB}
	e.run(t)
	u := e.panel.byName("aalicea")
	if u == nil || u.VlessID != uuidA {
		t.Fatalf("expected aalicea with alice's uuid, got %+v", u)
	}
	if e.panel.users[5].VlessID != uuidB {
		t.Fatalf("foreign user was modified")
	}
}

func TestAdoptsExistingPanelUserWithSameUUIDWithoutDoubleCounting(t *testing.T) {
	e := newEnv(t, alice())
	e.panel.users[7] = &PanelUser{ID: 7, Username: "alice", Status: "active", UsedTraffic: 40 * gb,
		DataLimit: 300 * gb, Expire: 1_900_000_000, VlessID: uuidA, GroupIDs: []int64{1, 2, 3}}
	stats := e.run(t)
	if stats.Created != 0 || stats.Adopted != 1 || e.rebecca.users[1].UsedTraffic != 5*gb {
		t.Fatalf("adopt: stats=%+v used=%d", stats, e.rebecca.users[1].UsedTraffic)
	}
	e.panel.use("alice", 1*gb)
	e.run(t)
	if e.rebecca.users[1].UsedTraffic != 6*gb {
		t.Fatalf("after adopt only new usage should count, used=%d", e.rebecca.users[1].UsedTraffic)
	}
}

func TestPendingUsageSurvivesRebeccaWriteFailure(t *testing.T) {
	e := newEnv(t, alice())
	e.run(t)
	e.panel.use("alice", 2*gb)
	e.rebecca.addErr = errors.New("db down")
	if _, err := e.engine.RunOnce(context.Background()); err == nil {
		t.Fatal("expected error")
	}
	if e.state.rows[1].PendingUsage != 2*gb {
		t.Fatalf("pending not kept: %+v", e.state.rows[1])
	}
	e.rebecca.addErr = nil
	e.run(t)
	if e.rebecca.users[1].UsedTraffic != 7*gb || e.state.rows[1].PendingUsage != 0 {
		t.Fatalf("pending not flushed exactly once: used=%d state=%+v", e.rebecca.users[1].UsedTraffic, e.state.rows[1])
	}
}

func TestDeletedRebeccaRowDisablesPanelUser(t *testing.T) {
	e := newEnv(t, alice())
	e.run(t)
	delete(e.rebecca.users, 1)
	e.run(t)
	if e.panel.byName("alice").Status != "disabled" {
		t.Fatalf("orphan not disabled")
	}
}

func TestInactiveRebeccaUserIsNotCreatedUntilActive(t *testing.T) {
	for _, status := range []string{"limited", "expired", "disabled", "deleted"} {
		u := alice()
		u.Status = status
		e := newEnv(t, u)
		stats := e.run(t)
		if stats.Created != 0 || len(e.panel.creates) != 0 || len(e.state.rows) != 0 {
			t.Fatalf("%s user was created: stats=%+v", status, stats)
		}
		if status == "deleted" {
			continue
		}
		e.rebecca.users[1].Status = "active" // renewed / reset / enabled in Rebecca
		stats = e.run(t)
		got := e.panel.byName("alice")
		if stats.Created != 1 || got == nil || got.Status != "active" || got.VlessID != uuidA {
			t.Fatalf("%s -> active: not created: stats=%+v user=%+v", status, stats, got)
		}
	}
}

func TestOnHoldUserHasNoExpireAndIsActive(t *testing.T) {
	u := alice()
	u.Status = "on_hold"
	u.Expire = 0
	e := newEnv(t, u)
	e.run(t)
	if got := e.panel.byName("alice"); got.Status != "active" || got.Expire != 0 {
		t.Fatalf("got %+v", *got)
	}
}

func TestUsersWithoutUUIDAreSkipped(t *testing.T) {
	u := alice()
	u.UUID = ""
	e := newEnv(t, u)
	stats := e.run(t)
	if stats.Skipped != 1 || len(e.panel.creates) != 0 {
		t.Fatalf("stats=%+v", stats)
	}
}

func TestDryRunChangesNothing(t *testing.T) {
	e := newEnv(t, alice())
	e.engine.Opt.DryRun = true
	stats := e.run(t)
	if stats.Created != 1 || len(e.panel.users) != 0 || len(e.state.rows) != 0 {
		t.Fatalf("dry run wrote: stats=%+v", stats)
	}
}

func TestNoGroupsRefusesToCreate(t *testing.T) {
	e := newEnv(t, alice())
	e.panel.groups = nil
	if _, err := e.engine.RunOnce(context.Background()); err == nil {
		t.Fatal("expected error without groups")
	}
}

func TestManyUsers(t *testing.T) {
	var users []RebeccaUser
	for i := int64(1); i <= 1000; i++ {
		u := alice()
		u.ID = i
		u.Username = "user" + string(rune('a'+i%26)) + strings.Repeat("x", int(i%5)) + itoa(i)
		u.UUID = "00000000-0000-0000-0000-" + pad12(i)
		users = append(users, u)
	}
	e := newEnv(t, users...)
	stats := e.run(t)
	if stats.Created != 1000 || len(e.state.rows) != 1000 {
		t.Fatalf("stats=%+v", stats)
	}
	for _, u := range e.panel.users {
		u.UsedTraffic = gb
	}
	stats = e.run(t)
	if stats.UsageUsers != 1000 || stats.UsageBytes != 1000*gb {
		t.Fatalf("stats=%+v", stats)
	}
}

func itoa(i int64) string {
	const digits = "0123456789"
	if i == 0 {
		return "0"
	}
	s := ""
	for i > 0 {
		s = string(digits[i%10]) + s
		i /= 10
	}
	return s
}

func pad12(i int64) string {
	s := itoa(i)
	return strings.Repeat("0", 12-len(s)) + s
}

func TestRevokedUUIDAdoptsOwnFallbackUserAndSetsNewUUID(t *testing.T) {
	e := newEnv(t, alice()) // alice now has uuidA after a revoke in Rebecca
	e.panel.users[5] = &PanelUser{ID: 5, Username: "alice", Status: "active", VlessID: uuidB}
	e.panel.users[6] = &PanelUser{ID: 6, Username: "aalicea", Status: "active", VlessID: uuidB}
	stats := e.run(t)
	if stats.Created != 0 || stats.Adopted != 1 || stats.Errors != 0 {
		t.Fatalf("stats=%+v creates=%+v", stats, e.panel.creates)
	}
	if e.panel.users[6].VlessID != uuidA || e.panel.users[5].VlessID != uuidB {
		t.Fatalf("fallback uuid=%s foreign uuid=%s", e.panel.users[6].VlessID, e.panel.users[5].VlessID)
	}
}

func TestRevokedUUIDAdoptsPanelNameRecordedInState(t *testing.T) {
	e := newEnv(t, alice())
	e.panel.users[5] = &PanelUser{ID: 5, Username: "alice", Status: "active", VlessID: uuidB}
	e.state.rows[1] = State{RebeccaID: 1, PanelID: 99, PanelUsername: "alice"} // panel id went stale
	stats := e.run(t)
	if stats.Created != 0 || stats.Adopted != 1 || e.panel.users[5].VlessID != uuidA {
		t.Fatalf("stats=%+v uuid=%s", stats, e.panel.users[5].VlessID)
	}
}

func TestConflictAdoptsOwnUserMissingFromList(t *testing.T) {
	e := newEnv(t, alice())
	e.panel.hidden = map[int64]bool{5: true, 6: true}
	e.panel.users[5] = &PanelUser{ID: 5, Username: "alice", Status: "active", VlessID: uuidB}   // someone else
	e.panel.users[6] = &PanelUser{ID: 6, Username: "aalicea", Status: "active", VlessID: uuidB} // ours, old UUID
	stats := e.run(t)
	if stats.Errors != 0 || stats.Adopted != 1 || stats.Created != 0 {
		t.Fatalf("stats=%+v", stats)
	}
	if e.panel.users[6].VlessID != uuidA || e.panel.users[5].VlessID != uuidB || e.state.rows[1].PanelID != 6 {
		t.Fatalf("ours=%s foreign=%s state=%+v", e.panel.users[6].VlessID, e.panel.users[5].VlessID, e.state.rows[1])
	}
}

func TestConflictAdoptsSameUUIDUserMissingFromList(t *testing.T) {
	e := newEnv(t, alice())
	e.panel.hidden = map[int64]bool{5: true}
	e.panel.users[5] = &PanelUser{ID: 5, Username: "alice", Status: "active", UsedTraffic: 7 * gb, VlessID: uuidA}
	stats := e.run(t)
	if stats.Errors != 0 || stats.Adopted != 1 || e.state.rows[1].PanelID != 5 || e.state.rows[1].PanelBaseline != 7*gb {
		t.Fatalf("stats=%+v state=%+v", stats, e.state.rows[1])
	}
}

func TestSafeUsername(t *testing.T) {
	for in, want := range map[string]string{
		"Sima..n":   "Sima.n_r7",
		"ali":       "ali_r7",
		"علی..x":    "_x_r7",
		"a__b--":    "a_b_r7",
		"...":       "u_r7",
		"Ok.Name@1": "Ok.Name@1_r7",
	} {
		if got := safeUsername(in, 7); got != want {
			t.Errorf("%q: got %q want %q", in, got, want)
		}
	}
	if got := safeUsername(strings.Repeat("x", 200), 12345); len(got) != 128 || !strings.HasSuffix(got, "_r12345") {
		t.Errorf("long name: %q (%d)", got, len(got))
	}
}

func TestInvalidUsernameUsesSafeName(t *testing.T) {
	odd := alice()
	odd.Username = "Sima..n"
	e := newEnv(t, odd)
	e.panel.rejectRaw["Sima..n"] = true
	e.panel.rejectRaw["aSima..na"] = true
	stats := e.run(t)
	if stats.Created != 1 || stats.Errors != 0 || e.panel.byName("Sima.n_r1") == nil {
		t.Fatalf("stats=%+v creates=%+v", stats, e.panel.creates)
	}
	e.panel.creates = nil
	if stats := e.run(t); stats.Created != 0 || stats.Errors != 0 || len(e.panel.creates) != 0 {
		t.Fatalf("second run created again: %+v %+v", stats, e.panel.creates)
	}
}

func TestRecreatedUserIsNotDisabledByItsOldRow(t *testing.T) {
	e := newEnv(t, alice()) // the re-created user (id 1); the deleted old row (id 2) is no longer listed
	e.panel.users[6] = &PanelUser{ID: 6, Username: "aalicea", Status: "active", DataLimit: 300 * gb, Expire: 1_900_000_000, VlessID: uuidA, GroupIDs: []int64{1, 2, 3}}
	e.state.rows[1] = State{RebeccaID: 1, PanelID: 6, PanelUsername: "aalicea", RebeccaUsedAfter: 5 * gb}
	e.state.rows[2] = State{RebeccaID: 2, PanelID: 6, PanelUsername: "aalicea"}
	stats := e.run(t)
	if e.panel.users[6].Status != "active" || stats.Disabled != 0 {
		t.Fatalf("panel user disabled by the old row: status=%s stats=%+v", e.panel.users[6].Status, stats)
	}
}

func TestPanelOrphans(t *testing.T) {
	e := newEnv(t, alice())
	bob := RebeccaUser{ID: 2, Username: "bob", Status: "disabled", UUID: uuidB}
	e.rebecca.users[2] = &bob
	e.panel.users[10] = &PanelUser{ID: 10, Username: "x1"}                       // tied by state
	e.panel.users[11] = &PanelUser{ID: 11, Username: "abob" + "a"}               // bob's fallback name
	e.panel.users[12] = &PanelUser{ID: 12, Username: "other", VlessID: uuidA}    // alice's UUID
	e.panel.users[13] = &PanelUser{ID: 13, Username: "gone", Status: "disabled"} // deleted from Rebecca
	e.panel.users[14] = &PanelUser{ID: 14, Username: "extra", Status: "active"}  // never in Rebecca
	e.state.rows[1] = State{RebeccaID: 1, PanelID: 10}
	orphans, rb, panel, err := e.engine.PanelOrphans(context.Background())
	if err != nil || rb != 2 || panel != 5 {
		t.Fatalf("err=%v rb=%d panel=%d", err, rb, panel)
	}
	got := map[int64]bool{}
	for _, o := range orphans {
		got[o.ID] = true
	}
	if len(got) != 2 || !got[13] || !got[14] {
		t.Fatalf("orphans %+v", orphans)
	}

	empty := newEnv(t)
	if _, _, _, err := empty.engine.PanelOrphans(context.Background()); err == nil {
		t.Fatal("no Rebecca users must refuse")
	}
}

func TestPanelOrphansRecreatedUser(t *testing.T) {
	e := newEnv(t, alice())                                                                     // re-created: new id 1, new UUID A, tied to "aalicea"
	e.panel.users[5] = &PanelUser{ID: 5, Username: "alice", Status: "disabled", VlessID: uuidB} // the old account
	e.panel.users[6] = &PanelUser{ID: 6, Username: "aalicea", Status: "active", VlessID: uuidA}
	e.state.rows[1] = State{RebeccaID: 1, PanelID: 6}
	orphans, _, _, err := e.engine.PanelOrphans(context.Background())
	if err != nil || len(orphans) != 1 || orphans[0].ID != 5 {
		t.Fatalf("err=%v orphans=%+v", err, orphans)
	}

	// Not tied yet (e.g. before its first sync): its names still protect.
	delete(e.state.rows, 1)
	orphans, _, _, err = e.engine.PanelOrphans(context.Background())
	if err != nil || len(orphans) != 0 {
		t.Fatalf("untied: err=%v orphans=%+v", err, orphans)
	}
}

func TestPanelUsageFactorMultipliesWhatReachesRebecca(t *testing.T) {
	e := newEnv(t, alice())
	e.engine.Opt.UsageFactor = 2
	e.run(t)
	e.panel.use("alice", 3*gb)
	stats := e.run(t)
	if stats.UsageBytes != 6*gb || e.rebecca.users[1].UsedTraffic != 11*gb {
		t.Fatalf("factor 2: stats=%+v rebecca used=%d", stats, e.rebecca.users[1].UsedTraffic)
	}
	if st := e.state.rows[1]; st.PanelBaseline != 3*gb { // the panel's own counter is tracked unscaled
		t.Fatalf("baseline %d", st.PanelBaseline)
	}
	e.engine.Opt.UsageFactor = 0.5
	e.panel.use("alice", 2*gb)
	e.run(t)
	if e.rebecca.users[1].UsedTraffic != 12*gb {
		t.Fatalf("factor 0.5: rebecca used=%d", e.rebecca.users[1].UsedTraffic)
	}
}

func TestMaxCreatesSpreadsNewUsersOverCycles(t *testing.T) {
	var users []RebeccaUser
	for i := int64(1); i <= 5; i++ {
		users = append(users, RebeccaUser{ID: i, Username: fmt.Sprintf("u%d", i), Status: "active", UUID: fmt.Sprintf("00000000-0000-0000-0000-00000000000%d", i)})
	}
	e := newEnv(t, users...)
	e.engine.Opt.MaxCreates = 2
	for _, want := range []int{2, 4, 5} {
		e.run(t)
		if len(e.panel.users) != want {
			t.Fatalf("after a cycle: %d panel users, want %d", len(e.panel.users), want)
		}
	}
}

func TestNearDeadlineLeavesWorkForNextCycleButSavesState(t *testing.T) {
	e := newEnv(t, RebeccaUser{ID: 1, Username: "u1", Status: "active", UUID: uuidA})
	ctx, cancel := context.WithTimeout(context.Background(), tailReserve-time.Second)
	defer cancel()
	stats, err := e.engine.RunOnce(ctx)
	if err != nil || stats.Skipped != 1 || stats.Errors != 0 || len(e.panel.users) != 0 {
		t.Fatalf("err=%v stats=%+v panel=%d", err, stats, len(e.panel.users))
	}
	e.run(t)
	if len(e.panel.users) != 1 {
		t.Fatal("skipped user not created next cycle")
	}
}

// A reseller panel refuses resets and renewals that don't raise the limit:
// the user is renewed with a higher limit, usage still counts once.
func TestPanelWithoutResetGetsHigherLimitOnRenewal(t *testing.T) {
	e := newEnv(t, alice())
	e.panel.noReset = true
	e.run(t)
	e.panel.use("alice", 4*gb)
	e.run(t)
	e.rebecca.users[1].UsedTraffic = 0 // renewed in Rebecca: usage reset and a later expire
	e.rebecca.users[1].Expire += 30 * 86400
	stats := e.run(t)
	u := e.panel.byName("alice")
	if stats.Errors != 0 || u.DataLimit != 4*gb+300*gb || u.Expire != e.rebecca.users[1].Expire || u.UsedTraffic != 4*gb {
		t.Fatalf("stats %+v user %+v", stats, u)
	}
	e.panel.use("alice", 1*gb)
	stats = e.run(t)
	if e.rebecca.users[1].UsedTraffic != 1*gb || stats.Modified != 0 || e.panel.byName("alice").DataLimit != 304*gb {
		t.Fatalf("after renewal: rebecca %d stats %+v limit %d", e.rebecca.users[1].UsedTraffic, stats, e.panel.byName("alice").DataLimit)
	}
}

func TestStrictUsernameForResellerPanels(t *testing.T) {
	for in, want := range map[string]string{
		"Lucky.test":                    "Lucky_test_r7",
		"@PHERIXNET-2":                  "PHERIXNET_2_r7",
		"..":                            "u_r7",
		strings.Repeat("abcdefghij", 5): "abcdefghijabcdefghijabcdefghi_r7",
	} {
		if got := strictUsername(in, 7); got != want || len(got) > 32 {
			t.Errorf("strictUsername(%q) = %q, want %q", in, got, want)
		}
	}
	if n := PanelUsernames(RebeccaUser{ID: 7, Username: "Lucky.test"}); n[len(n)-1] != "Lucky_test_r7" {
		t.Fatalf("names %v", n)
	}
	if n := PanelUsernames(RebeccaUser{ID: 7, Username: "plain"}); len(n) != 3 {
		t.Fatalf("duplicate strict name: %v", n)
	}
}

func TestNameRefusedByResellerGetsStrictName(t *testing.T) {
	e := newEnv(t, RebeccaUser{ID: 1, Username: "Lucky.test", Status: "active", UUID: uuidA})
	for _, n := range []string{"Lucky.test", "aLucky.testa", "Lucky.test_r1"} {
		e.panel.rejectRaw[n] = true
	}
	if stats := e.run(t); stats.Created != 1 || e.panel.byName("Lucky_test_r1") == nil {
		t.Fatalf("stats %+v", stats)
	}
}

func TestCreateBackOffDoubles(t *testing.T) {
	e := newEnv(t, RebeccaUser{ID: 1, Username: "x.y", Status: "active", UUID: uuidA})
	e.panel.rejectAll = true
	now := time.Unix(1_800_000_000, 0)
	e.engine.Opt.Now = func() time.Time { return now }
	for i, wait := range []time.Duration{30 * time.Minute, time.Hour, 2 * time.Hour} {
		e.run(t)
		if got := e.engine.failUntil[1].Sub(now); got != wait {
			t.Fatalf("failure %d: back-off %s, want %s", i+1, got, wait)
		}
		now = now.Add(wait + time.Second)
	}
}

// A reseller panel refuses a renewal without more volume (422) and a UUID
// change (403): both are learned and the update goes through.
func TestResellerRenewalAndUUIDChange(t *testing.T) {
	e := newEnv(t, alice())
	e.panel.reseller = true
	e.run(t)
	e.panel.use("alice", 2*gb)
	e.rebecca.users[1].Expire += 30 * 86400 // renewed in Rebecca, usage not reset
	e.rebecca.users[1].UUID = uuidB         // and its UUID revoked
	stats := e.run(t)
	u := e.panel.byName("alice")
	if stats.Errors != 0 || u.Expire != e.rebecca.users[1].Expire || u.DataLimit != 302*gb || u.VlessID != uuidA {
		t.Fatalf("stats %+v user %+v", stats, u)
	}
	if stats = e.run(t); stats.Modified != 0 || stats.Errors != 0 {
		t.Fatalf("keeps updating: %+v", stats)
	}
}

// A name the panel keeps refusing gets three random-digit tries.
func TestTakenNameGetsRandomDigits(t *testing.T) {
	e := newEnv(t, RebeccaUser{ID: 1, Username: "kiarash", Status: "active", UUID: uuidA})
	for _, n := range PanelUsernames(RebeccaUser{ID: 1, Username: "kiarash"}) {
		e.panel.rejectRaw[n] = true
	}
	if stats := e.run(t); stats.Created != 1 {
		t.Fatalf("stats %+v", stats)
	}
	var made string
	for _, u := range e.panel.users {
		made = u.Username
	}
	if !regexp.MustCompile(`^kiarash\d{3}$`).MatchString(made) {
		t.Fatalf("created %q", made)
	}
	// Refused every time: three random tries, then the back-off.
	e2 := newEnv(t, RebeccaUser{ID: 1, Username: "kiarash", Status: "active", UUID: uuidA})
	e2.panel.rejectAll = true
	if stats := e2.run(t); stats.Errors != 1 || len(e2.panel.creates) != 1+3 { // 503 on its name: straight to the random ones
		t.Fatalf("stats %+v creates %d", stats, len(e2.panel.creates))
	}
}

// On a reseller panel only real renewals (both higher, by whole days) are
// sent; a few hours more or a new Rebecca limit keep the panel's values.
func TestResellerKeepsValuesWithoutRealRenewal(t *testing.T) {
	e := newEnv(t, alice())
	e.panel.reseller = true
	e.engine.noReset.Store(true)
	e.run(t)
	e.rebecca.users[1].Expire += 3 * 3600 // a few hours: not a renewal there
	e.engine.Opt.DataLimit = 200 * gb     // and a lower limit
	if stats := e.run(t); stats.Modified != 0 || stats.Errors != 0 {
		t.Fatalf("stats %+v", stats)
	}
	if u := e.panel.byName("alice"); u.DataLimit != 300*gb || u.Expire != 1_900_000_000 {
		t.Fatalf("panel values changed: %+v", u)
	}
	e.rebecca.users[1].Status = "disabled" // status still mirrors
	if stats := e.run(t); stats.Disabled != 1 || e.panel.byName("alice").Status != "disabled" {
		t.Fatalf("status not mirrored: %+v", stats)
	}
}

// A UUID already used by another service on the panel: created with the
// panel's own UUID, and not changed afterwards.
func TestTakenUUIDCreatesWithPanelUUID(t *testing.T) {
	e := newEnv(t, alice())
	e.panel.takenUUID = uuidA
	if stats := e.run(t); stats.Created != 1 || stats.Errors != 0 || e.panel.byName("alice").VlessID != "" {
		t.Fatalf("stats %+v", stats)
	}
	if stats := e.run(t); stats.Modified != 0 || stats.Errors != 0 {
		t.Fatalf("keeps changing the UUID: %+v", stats)
	}
}

// A create cut by the cycle's own deadline is not the panel refusing it: no back-off, no error.
func TestCreateCutByDeadlineIsNotAFailure(t *testing.T) {
	e := newEnv(t, alice())
	e.panel.hang = true
	ctx, cancel := context.WithTimeout(context.Background(), tailReserve+100*time.Millisecond)
	defer cancel()
	stats, err := e.engine.RunOnce(ctx)
	if err != nil || stats.Errors != 0 || len(e.engine.failUntil) != 0 {
		t.Fatalf("err=%v stats=%+v backoff=%v", err, stats, e.engine.failUntil)
	}
}

// An update the panel refuses with 422 is not sent again every cycle.
func TestRefusedUpdateBacksOff(t *testing.T) {
	e := newEnv(t, alice())
	e.run(t)
	e.panel.pending = true
	e.rebecca.users[1].Status = "disabled"
	if stats := e.run(t); stats.Errors != 1 {
		t.Fatalf("first: %+v", stats)
	}
	before := len(e.panel.modifies)
	if stats := e.run(t); stats.Errors != 0 || stats.Skipped != 1 || len(e.panel.modifies) != before {
		t.Fatalf("retried at once: %+v", stats)
	}
}
