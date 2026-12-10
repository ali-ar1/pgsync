package main

import (
	"context"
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
	m.engine = &syncer.Engine{Panel: panel, State: cleanState{},
		Rebecca: cleanRebecca{users: []syncer.RebeccaUser{{ID: 7, Username: "alice", Status: "active"}}}}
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
