package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ali-ar1/pgsync/syncer"
)

type fakeHosts struct {
	hosts map[int64]*rebHost
	sets  []int64
	err   error
}

func (f *fakeHosts) ActiveHosts(context.Context) ([]rebHost, error) {
	if f.err != nil {
		return nil, f.err
	}
	var out []rebHost
	for _, h := range f.hosts {
		out = append(out, *h)
	}
	return out, nil
}

func (f *fakeHosts) SetHosts(_ context.Context, id int64, hosts []string) error {
	f.sets = append(f.sets, id)
	f.hosts[id].Hosts = append([]string(nil), hosts...)
	return nil
}

func TestAutoMapRoundTrip(t *testing.T) {
	m := parseAutoMap(" 12:2, 3:9 ,bad, 4:0, x:1, 7:1")
	if formatAutoMap(m) != "3:9,7:1,12:2" {
		t.Fatalf("map %v -> %q", m, formatAutoMap(m))
	}
}

func TestAutoReplaceApply(t *testing.T) {
	store := &fakeHosts{hosts: map[int64]*rebHost{
		1: {ID: 1, Remark: "same", Hosts: []string{"B.example", "a.example"}},
		2: {ID: 2, Remark: "one missing", Hosts: []string{"a.example", "b.example"}},
		3: {ID: 3, Remark: "no data", Hosts: []string{"keep.example"}},
	}}
	var logged []string
	a := &autoReplace{store: store, enabled: true, logf: func(f string, args ...any) { logged = append(logged, f) },
		mapping: map[int64]int{1: 1, 2: 2, 3: 9, 4: 1}}
	w := subWindowView{Start: time.Now(), End: time.Now(), Configs: []configStat{
		{Index: 1, Copy: "a.example,b.example"},
		{Index: 2, Copy: "a.example,b.example,c.example"},
	}}
	a.apply(context.Background(), w)
	got := map[int64]string{}
	for _, r := range a.snapshot().Results {
		got[r.HostID] = r.Status
	}
	if got[1] != "ok" || got[2] != "replaced" || !strings.Contains(got[3], "left unchanged") || !strings.Contains(got[4], "not found") {
		t.Fatalf("results %v", got)
	}
	if len(store.sets) != 1 || strings.Join(store.hosts[2].Hosts, ",") != "a.example,b.example,c.example" || store.hosts[3].Hosts[0] != "keep.example" {
		t.Fatalf("sets=%v hosts=%+v", store.sets, store.hosts)
	}
	if len(logged) != 0 {
		t.Fatalf("a successful replacement was logged: %v", logged)
	}

	a.enabled = false
	store.sets = nil
	store.hosts[1].Hosts = []string{"x"}
	a.apply(context.Background(), w)
	if len(store.sets) != 0 {
		t.Fatal("changed hosts while off")
	}

	a.enabled = true
	store.err = errors.New("db down")
	a.apply(context.Background(), w)
	if r := a.snapshot().Results; len(r) != 1 || !strings.Contains(r[0].Status, "db down") {
		t.Fatalf("db error results %+v", r)
	}
}

func TestAutoPageSavesSettings(t *testing.T) {
	envPath := newTestEnv(t)
	store := &fakeHosts{hosts: map[int64]*rebHost{5: {ID: 5, Remark: "DE<1>", Hosts: []string{"h.example"}}}}
	m := newMonitor("p")
	m.auto = newAutoReplace(envPath, map[string]string{}, store, m.logf)
	h := m.handler("admin", "secret1")

	req := httptest.NewRequest("GET", "/auto", nil)
	req.SetBasicAuth("admin", "secret1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if body := rec.Body.String(); rec.Code != 200 || !strings.Contains(body, "DE&lt;1&gt;") || !strings.Contains(body, `name="map5"`) {
		t.Fatalf("page %d:\n%s", rec.Code, body)
	}

	post := func(form url.Values) int {
		req := httptest.NewRequest("POST", "/auto", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.SetBasicAuth("admin", "secret1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	if code := post(url.Values{"enabled": {"1"}, "map5": {"0"}}); code != http.StatusBadRequest {
		t.Fatalf("bad number accepted: %d", code)
	}
	if code := post(url.Values{"enabled": {"1"}, "map5": {"3"}, "map6": {""}}); code != http.StatusSeeOther {
		t.Fatalf("save: %d", code)
	}
	if v, _ := syncer.ReadEnvFile(envPath); v[keyAutoReplace] != "1" || v[keyAutoMap] != "5:3" || v["PG_URL"] != "x" {
		t.Fatalf("env %v", v)
	}
	if s := m.snapshot(); s.Auto == nil || !s.Auto.Enabled || s.Auto.Mapped != 1 {
		t.Fatalf("snapshot %+v", s.Auto)
	}
}

func TestOnlyFullWindowsReachOnClose(t *testing.T) {
	envPath := newTestEnv(t)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	w := newSubWatch(envPath, [subSlots]string{"https://p.example/sub/a"}, t0)
	closed := make(chan subWindowView, 2)
	w.onClose = func(v subWindowView) { closed <- v }
	w.add(t0.Add(time.Minute), [subSlots]*fetchResult{res(subConfig{"h1", "A"})})
	if _, err := w.setURLs([subSlots]string{"https://q.example/sub/b"}, t0.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	w.add(t0.Add(3*time.Minute), [subSlots]*fetchResult{res(subConfig{"h2", "A"})})
	w.add(t0.Add(2*time.Minute+subWindow), [subSlots]*fetchResult{res(subConfig{"h3", "A"})})
	select {
	case v := <-closed:
		if v.Configs[0].Copy != "h2" {
			t.Fatalf("closed window %+v", v)
		}
	case <-time.After(time.Second):
		t.Fatal("onClose not called")
	}
	if len(closed) != 0 {
		t.Fatal("cut-short window reached onClose")
	}
}
