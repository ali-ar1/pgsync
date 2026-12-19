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

func (f *fakeHosts) SetValues(_ context.Context, id int64, field string, values []string) error {
	f.sets = append(f.sets, id)
	if field == "address" {
		f.hosts[id].Addrs = append([]string(nil), values...)
	} else {
		f.hosts[id].Hosts = append([]string(nil), values...)
	}
	return nil
}

func TestAutoMapRoundTrip(t *testing.T) {
	m := parseAutoMap(" 12:2, 3:9:ip ,bad, 4:0, x:1, 7:1:both, 8:1:nope")
	if formatAutoMap(m) != "3:9:ip::1,7:1:both::1,12:2:host::1" {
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
		mapping: map[int64]autoTarget{1: {Config: 1, Mode: modeHost}, 2: {Config: 2, Mode: modeHost}, 3: {Config: 9, Mode: modeHost}, 4: {Config: 1, Mode: modeHost}}}
	w := subWindowView{Start: time.Now(), End: time.Now(), Configs: []configStat{
		{Index: 1, Copy: "a.example,b.example"},
		{Index: 2, Copy: "a.example,b.example,c.example"},
	}}
	a.apply(context.Background(), w)
	got := map[int64]string{}
	for _, r := range a.snapshot().Results {
		got[r.HostID] = r.Status
	}
	if got[1] != "host: ok" || got[2] != "host: replaced" || !strings.Contains(got[3], "left unchanged") || !strings.Contains(got[4], "not found") {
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
	if code := post(url.Values{"enabled": {"1"}, "map5": {"3"}, "mode5": {"bad"}}); code != http.StatusBadRequest {
		t.Fatalf("bad mode accepted: %d", code)
	}
	if code := post(url.Values{"enabled": {"1"}, "map5": {"3"}, "mode5": {"ip"}, "map6": {""}}); code != http.StatusSeeOther {
		t.Fatalf("save: %d", code)
	}
	if v, _ := syncer.ReadEnvFile(envPath); v[keyAutoReplace] != "1" || v[keyAutoMap] != "5:3:ip::1" || v["PG_URL"] != "x" {
		t.Fatalf("env %v", v)
	}
	if s := m.snapshot(); s.Auto == nil || !s.Auto.Enabled || s.Auto.Mapped != 1 {
		t.Fatalf("snapshot %+v", s.Auto)
	}
}

func TestOnlyFullWindowsReachOnClose(t *testing.T) {
	envPath := newTestEnv(t)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	w := newSubWatch(envPath, [subSlots]string{"https://p.example/sub/a"}, [subSlots]int{}, t0)
	closed := make(chan subWindowView, 2)
	w.onClose = func(v subWindowView) { closed <- v }
	w.add(t0.Add(time.Minute), [subSlots]*fetchResult{res(subConfig{Host: "h1", Name: "A"})})
	if _, err := w.setURLs([subSlots]string{"https://q.example/sub/b"}, [subSlots]int{}, t0.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	w.add(t0.Add(3*time.Minute), [subSlots]*fetchResult{res(subConfig{Host: "h2", Name: "A"})})
	w.add(t0.Add(2*time.Minute+subWindow), [subSlots]*fetchResult{res(subConfig{Host: "h3", Name: "A"})})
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

func TestAutoReplaceIPModes(t *testing.T) {
	store := &fakeHosts{hosts: map[int64]*rebHost{
		1: {ID: 1, Hosts: []string{"h.example"}, Addrs: []string{"1.1.1.1"}},
		2: {ID: 2, Hosts: []string{"old.example"}, Addrs: []string{"1.1.1.1"}},
	}}
	a := &autoReplace{store: store, enabled: true, logf: func(string, ...any) {},
		mapping: map[int64]autoTarget{1: {Config: 1, Mode: modeIP}, 2: {Config: 1, Mode: modeBoth}}}
	w := subWindowView{Configs: []configStat{{Index: 1, Copy: "h.example", Addrs: "2.2.2.2,3.3.3.3"}}}
	a.apply(context.Background(), w)
	if strings.Join(store.hosts[1].Addrs, ",") != "2.2.2.2,3.3.3.3" || store.hosts[1].Hosts[0] != "h.example" {
		t.Fatalf("ip mode changed %+v", store.hosts[1])
	}
	if strings.Join(store.hosts[2].Addrs, ",") != "2.2.2.2,3.3.3.3" || store.hosts[2].Hosts[0] != "h.example" {
		t.Fatalf("both mode %+v", store.hosts[2])
	}
	got := map[int64]string{}
	for _, r := range a.snapshot().Results {
		got[r.HostID] = r.Status
	}
	if got[1] != "ip: replaced" || got[2] != "host: replaced · ip: replaced" {
		t.Fatalf("results %v", got)
	}
}

func TestAutoMapKeepsNames(t *testing.T) {
	in := map[int64]autoTarget{5: {Config: 2, Mode: modeBoth, Names: []string{"🇩🇪Germany•sr33", "a:b,c|d"}}}
	out := parseAutoMap(formatAutoMap(in))
	if got := out[5]; got.Config != 2 || got.Mode != modeBoth || strings.Join(got.Names, "#") != "🇩🇪Germany•sr33#a:b,c|d" {
		t.Fatalf("round trip %+v from %q", got, formatAutoMap(in))
	}
}

func TestAutoReplaceFollowsNames(t *testing.T) {
	envPath := newTestEnv(t)
	store := &fakeHosts{hosts: map[int64]*rebHost{
		1: {ID: 1, Hosts: []string{"old.example"}},
		2: {ID: 2, Hosts: []string{"keep.example"}},
		3: {ID: 3, Hosts: []string{"same.example"}},
	}}
	a := &autoReplace{envPath: envPath, store: store, enabled: true, logf: func(string, ...any) {}, mapping: map[int64]autoTarget{
		1: {Config: 2, Mode: modeHost, Names: []string{"DE sr33"}}, // moved from #2 to #4
		2: {Config: 3, Mode: modeHost, Names: []string{"gone"}},    // every name changed
		3: {Config: 1, Mode: modeHost, Names: []string{"FI sr5"}},  // still in place
	}}
	w := subWindowView{Configs: []configStat{
		{Index: 1, Names: []string{"FI sr5"}, Copy: "same.example"},
		{Index: 2, Names: []string{"NL sr1"}, Copy: "wrong.example"},
		{Index: 3, Names: []string{"new name"}, Copy: "other.example"},
		{Index: 4, Names: []string{"user X", "DE sr33"}, Copy: "de.example"},
	}}
	a.apply(context.Background(), w)
	if store.hosts[1].Hosts[0] != "de.example" || store.hosts[2].Hosts[0] != "keep.example" || store.hosts[3].Hosts[0] != "same.example" {
		t.Fatalf("hosts %+v %+v %+v", store.hosts[1], store.hosts[2], store.hosts[3])
	}
	if a.mapping[1].Config != 4 || a.mapping[2].Config != 3 {
		t.Fatalf("mapping %+v", a.mapping)
	}
	if v, _ := syncer.ReadEnvFile(envPath); !strings.Contains(v[keyAutoMap], "1:4:host:DE+sr33:1") {
		t.Fatalf("followed number not saved: %q", v[keyAutoMap])
	}
	got := map[int64]string{}
	for _, r := range a.snapshot().Results {
		got[r.HostID] = r.Status
	}
	if !strings.Contains(got[1], "from #2 to #4") || !strings.Contains(got[2], "not found") || got[3] != "host: ok" {
		t.Fatalf("results %v", got)
	}
}

func TestAutoReplaceFollowsOnlyItsPanel(t *testing.T) {
	store := &fakeHosts{hosts: map[int64]*rebHost{1: {ID: 1, Hosts: []string{"old"}}}}
	a := &autoReplace{envPath: newTestEnv(t), store: store, enabled: true, logf: func(string, ...any) {},
		mapping: map[int64]autoTarget{1: {Panel: 2, Config: 1, Mode: modeHost, Names: []string{"DE"}}}}
	w := subWindowView{Configs: []configStat{
		{Panel: 1, Index: 1, Names: []string{"DE"}, Copy: "panel1.example"},
		{Panel: 2, Index: 1, Names: []string{"FI"}, Copy: "wrong.example"},
		{Panel: 2, Index: 3, Names: []string{"DE"}, Copy: "panel2.example"},
	}}
	a.apply(context.Background(), w)
	if store.hosts[1].Hosts[0] != "panel2.example" || a.mapping[1].Config != 3 || a.mapping[1].Panel != 2 {
		t.Fatalf("hosts %v mapping %+v", store.hosts[1].Hosts, a.mapping[1])
	}
	if m := parseAutoMap(formatAutoMap(a.mapping)); m[1].Panel != 2 || m[1].Config != 3 {
		t.Fatalf("panel not kept in settings: %+v", m[1])
	}
	// A window where panel 2's subscription gave nothing changes nothing and keeps the last result.
	before := a.snapshot().Results[0].Status
	a.apply(context.Background(), subWindowView{Configs: []configStat{{Panel: 1, Index: 1, Names: []string{"DE"}, Copy: "panel1.example"}}})
	if store.hosts[1].Hosts[0] != "panel2.example" || a.snapshot().Results[0].Status != before {
		t.Fatalf("unfetched panel: hosts %v results %+v", store.hosts[1].Hosts, a.snapshot().Results)
	}
	a.results = nil
	a.apply(context.Background(), subWindowView{})
	if r := a.snapshot().Results; len(r) != 1 || !strings.Contains(r[0].Status, "not fetched") {
		t.Fatalf("first window without panel 2: %+v", r)
	}
}
