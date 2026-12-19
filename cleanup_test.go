package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ali-ar1/pgsync/syncer"
)

type cleanPanel struct {
	mu    sync.Mutex
	users map[int64]syncer.PanelUser
}

func (p *cleanPanel) ListUsers(context.Context) ([]syncer.PanelUser, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []syncer.PanelUser
	for _, u := range p.users {
		out = append(out, u)
	}
	return out, nil
}
func (p *cleanPanel) GetUser(context.Context, string) (syncer.PanelUser, error) {
	return syncer.PanelUser{}, nil
}
func (p *cleanPanel) GroupIDs(context.Context) ([]int64, error) { return []int64{1}, nil }
func (p *cleanPanel) CreateUser(context.Context, syncer.UserInput) (syncer.PanelUser, error) {
	return syncer.PanelUser{}, nil
}
func (p *cleanPanel) ModifyUser(context.Context, syncer.PanelUser, syncer.UserInput) error {
	return nil
}
func (p *cleanPanel) ResetUsage(context.Context, syncer.PanelUser) error { return nil }
func (p *cleanPanel) DeleteUsers(_ context.Context, users []syncer.PanelUser) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, u := range users {
		delete(p.users, u.ID)
	}
	return nil
}

type cleanRebecca struct{ users []syncer.RebeccaUser }

func (r cleanRebecca) ListUsers(context.Context) ([]syncer.RebeccaUser, error) { return r.users, nil }
func (r cleanRebecca) AddUsage(context.Context, map[int64]int64) (map[int64]int64, error) {
	return nil, nil
}

type cleanState struct{}

func (cleanState) Load(context.Context) (map[int64]syncer.State, error) {
	return map[int64]syncer.State{}, nil
}
func (cleanState) Save(context.Context, []syncer.State) error { return nil }

func TestCleanupScanThenDelete(t *testing.T) {
	panel := &cleanPanel{users: map[int64]syncer.PanelUser{
		1: {ID: 1, Username: "alice", Status: "active"},
		2: {ID: 2, Username: "gone", Status: "disabled"},
		3: {ID: 3, Username: "extra", Status: "active"},
	}}
	m := newMonitor("p")
	engine := &syncer.Engine{Panel: panel, State: cleanState{},
		Rebecca: cleanRebecca{users: []syncer.RebeccaUser{{ID: 7, Username: "alice", Status: "active"}}}}
	m.pool = &panelPool{confs: []panelConf{{ID: 1, Factor: 1}}, newEngine: func(context.Context, panelConf) (*syncer.Engine, error) { return engine, nil }}
	h := m.handler("admin", "secret1")
	do := func(method, path string, form url.Values) (int, string) {
		req := httptest.NewRequest(method, path, strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.SetBasicAuth("admin", "secret1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code, rec.Body.String()
	}
	wait := func() {
		for i := 0; i < 200; i++ {
			p := m.cleanup.page()
			if !p.Scanning && !p.Deleting {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("cleanup did not finish")
	}

	if code, _ := do("POST", "/cleanup/delete", url.Values{"confirm": {"yes"}}); code != http.StatusSeeOther || len(panel.users) != 3 {
		t.Fatalf("delete without a scan changed something: %d %d", code, len(panel.users))
	}
	do("POST", "/cleanup/scan", nil)
	wait()
	if code, body := do("GET", "/cleanup", nil); code != 200 || !strings.Contains(body, "not in Rebecca: 2") || !strings.Contains(body, "gone") {
		t.Fatalf("scan page %d:\n%s", code, body)
	}
	if len(panel.users) != 3 {
		t.Fatal("scan deleted users")
	}
	if code, _ := do("POST", "/cleanup/delete", nil); code != http.StatusBadRequest {
		t.Fatalf("unconfirmed delete: %d", code)
	}
	panel.mu.Lock()
	panel.users[4] = syncer.PanelUser{ID: 4, Username: "new-after-scan"} // not in the scan: must stay
	panel.mu.Unlock()
	do("POST", "/cleanup/delete", url.Values{"confirm": {"yes"}})
	wait()
	if _, ok := panel.users[1]; !ok || len(panel.users) != 2 || panel.users[4].ID != 4 {
		t.Fatalf("after delete: %+v", panel.users)
	}
	if p := m.cleanup.page(); p.Deleted != 2 || !strings.Contains(p.LastRun, "2 deleted") {
		t.Fatalf("page %+v", p)
	}
}

func TestPanelsSaveLoadAndRunEveryPanel(t *testing.T) {
	envPath := newTestEnv(t)
	list := []panelConf{
		{ID: 1, Name: "main", URL: "https://a.example", User: "u", Pass: "p", Factor: 1},
		{ID: 3, Name: "two", URL: "https://b.example", User: "u2", Pass: "p2", Factor: 2.5, Parallel: 1},
	}
	if err := savePanels(envPath, list); err != nil {
		t.Fatal(err)
	}
	v, _ := syncer.ReadEnvFile(envPath)
	got := loadPanels(v)
	if len(got) != 2 || got[0] != list[0] || got[1] != list[1] || v[keyPanelURL] != "https://a.example" || v["PG_URL"] != "https://a.example" {
		t.Fatalf("round trip %+v env %v", got, v)
	}
	if stateTable(1) != "" || stateTable(3) != "pgsync_users_p3" {
		t.Fatal("state tables")
	}

	// Each panel gets its own engine; a failing panel does not stop the other.
	built := map[int]int{}
	ran := map[int]bool{}
	pool := &panelPool{confs: got, newEngine: func(_ context.Context, p panelConf) (*syncer.Engine, error) {
		built[p.ID]++
		pan := &cleanPanel{users: map[int64]syncer.PanelUser{}}
		if p.ID == 3 {
			ran[3] = true
			return &syncer.Engine{Panel: failPanel{pan}, State: cleanState{}, Rebecca: cleanRebecca{users: []syncer.RebeccaUser{{ID: 1, Username: "a"}}}}, nil
		}
		ran[1] = true
		return &syncer.Engine{Panel: pan, State: cleanState{}, Rebecca: cleanRebecca{}}, nil
	}}
	_, err := pool.runAll(context.Background())
	if !ran[1] || !ran[3] || err == nil || !strings.Contains(err.Error(), "two:") {
		t.Fatalf("runAll err=%v ran=%v", err, ran)
	}
	pool.runAll(context.Background())
	if built[1] != 1 || built[3] != 1 {
		t.Fatalf("engines rebuilt without a change: %v", built)
	}
	changed := pool.list()
	changed[1].Factor = 3
	pool.set(changed[:2])
	pool.runAll(context.Background())
	if built[3] != 2 || built[1] != 1 {
		t.Fatalf("changed panel not rebuilt: %v", built)
	}
	pool.set(changed[:1])
	if entries, _ := pool.current(context.Background()); len(entries) != 1 || pool.name(3) != "Panel 3" || pool.name(1) != "main" {
		t.Fatalf("removed panel still running: %d", len(entries))
	}
}

// failPanel fails listing users, like an unreachable panel.
type failPanel struct{ *cleanPanel }

func (failPanel) ListUsers(context.Context) ([]syncer.PanelUser, error) {
	return nil, errors.New("panel down")
}

func TestPanelsPageTestsLoginAndSaves(t *testing.T) {
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		if r.URL.Path == "/api/admin/token" && r.PostFormValue("password") == "good" {
			fmt.Fprint(w, `{"access_token":"t"}`)
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprint(w, `{"detail":"bad"}`)
	}))
	defer fake.Close()
	envPath := newTestEnv(t)
	m := newMonitor("p")
	m.envPath = envPath
	m.pool = &panelPool{confs: []panelConf{{ID: 1, URL: fake.URL, User: "admin", Pass: "good", Factor: 1}}}
	h := m.handler("admin", "secret1")
	post := func(form url.Values) (int, string) {
		req := httptest.NewRequest("POST", "/panels", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.SetBasicAuth("admin", "secret1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code, rec.Body.String()
	}
	keep := url.Values{"url1": {fake.URL}, "user1": {"admin"}, "factor1": {"1"}}

	form := url.Values{"url_new": {fake.URL}, "user_new": {"x"}, "pass_new": {"wrong"}, "factor_new": {"2"}}
	for k, v := range keep {
		form[k] = v
	}
	if code, body := post(form); code != http.StatusBadRequest || !strings.Contains(body, "login failed") || len(m.pool.list()) != 1 {
		t.Fatalf("bad login saved: %d %s", code, body)
	}
	form.Set("pass_new", "good")
	if code, body := post(form); code != http.StatusSeeOther {
		t.Fatalf("save: %d %s", code, body)
	}
	list := m.pool.list()
	if len(list) != 2 || list[1].ID != 2 || list[1].Factor != 2 || list[0].Pass != "good" {
		t.Fatalf("panels %+v", list)
	}
	if v, _ := syncer.ReadEnvFile(envPath); !strings.Contains(v[keyPanels], `"Factor":2`) || v[keyPanelPass] != "good" {
		t.Fatalf("env %v", v)
	}
	remove := url.Values{"url2": {fake.URL}, "user2": {"x"}, "factor2": {"2"}, "remove2": {"1"}}
	for k, v := range keep {
		remove[k] = v
	}
	if code, _ := post(remove); code != http.StatusSeeOther || len(m.pool.list()) != 1 {
		t.Fatalf("remove: %d %+v", code, m.pool.list())
	}
	req := httptest.NewRequest("GET", "/panels", nil)
	req.SetBasicAuth("admin", "secret1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `name="url_new"`) {
		t.Fatalf("panels page %d", rec.Code)
	}
}

func TestSlowPanelDoesNotHoldUpOthers(t *testing.T) {
	fast := &syncer.Engine{}
	slow := &syncer.Engine{}
	pool := &panelPool{confs: []panelConf{{ID: 1, Name: "fast"}, {ID: 2, Name: "slow"}},
		newEngine: func(_ context.Context, p panelConf) (*syncer.Engine, error) {
			if p.ID == 2 {
				return slow, nil
			}
			return fast, nil
		}}
	release := make(chan struct{})
	var mu sync.Mutex
	runs := map[string]int{}
	run := func(e *syncer.Engine) (syncer.Stats, error) {
		if e == slow {
			<-release
			return syncer.Stats{}, errors.New("timeout")
		}
		return syncer.Stats{Created: 1}, nil
	}
	var errs []string
	done := func(p panelConf, s syncer.Stats, err error) {
		mu.Lock()
		defer mu.Unlock()
		runs[p.label()]++
		if err != nil {
			errs = append(errs, err.Error())
		}
	}
	for i := 0; i < 3; i++ {
		pool.startDue(context.Background(), run, done)
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	if runs["fast"] != 3 || runs["slow"] != 0 {
		t.Fatalf("while slow runs: %v", runs)
	}
	mu.Unlock()
	close(release)
	pool.wait()
	if runs["slow"] != 1 || len(errs) != 1 || errs[0] != "slow: timeout" {
		t.Fatalf("slow panel: runs=%v errs=%v", runs, errs)
	}
}
