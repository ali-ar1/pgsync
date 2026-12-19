package main

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ali-ar1/pgsync/syncer"
)

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func TestParseSubFormats(t *testing.T) {
	a := "vless://id@151.101.36.222:443?security=tls&sni=video.example&type=xhttp&host=Gor5.global.ssl.fastly.net&path=%2F#DE%201"
	b := "trojan://pw@Host.Example:443?sni=x#NL" // no host parameter: the address is used
	vm := "vmess://" + b64(`{"add":"1.2.3.4","host":"cdn.example","port":"443","ps":"VM"}`)
	want := []subConfig{{"Gor5.global.ssl.fastly.net", "DE 1", "151.101.36.222"}, {"Host.Example", "NL", "Host.Example"}, {"cdn.example", "VM", "1.2.3.4"}}
	for name, body := range map[string]string{
		"plain":       a + "\n" + b + "\r\n" + vm,
		"one block":   b64(a + "\n" + b + "\n" + vm),
		"line base64": b64(a) + "\n" + b64(b) + "\n" + b64(vm) + "\n",
	} {
		got := parseSub(body)
		if len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
			t.Errorf("%s: got %+v", name, got)
		}
	}
	if got := parseSub("not a subscription"); len(got) != 0 {
		t.Errorf("garbage parsed: %+v", got)
	}
}

func res(configs ...subConfig) *fetchResult { return &fetchResult{configs: configs} }

func newTestEnv(t *testing.T) string {
	envPath := filepath.Join(t.TempDir(), ".env")
	if err := os.WriteFile(envPath, []byte("PG_URL=\"x\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return envPath
}

func names(cs []configStat) string {
	var out []string
	for _, c := range cs {
		out = append(out, fmt.Sprintf("%d:%s", c.Index, strings.Join(c.Names, "|")))
	}
	return strings.Join(out, ",")
}

func TestSubWindowMergesByPositionRollsOverAndSwitches(t *testing.T) {
	envPath := newTestEnv(t)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	w := newSubWatch(envPath, [subSlots]string{"https://p.example/sub/aaaaaaaaaa", "", "https://r.example/sub/cccccccccc"}, [subSlots]int{}, t0)

	// Config 2 is named per user in each subscription; it is still one row.
	w.add(t0.Add(15*time.Second), [subSlots]*fetchResult{
		res(subConfig{Host: "h0", Name: "info"}, subConfig{Host: "h1", Name: "300 GB left"}, subConfig{Host: "h2", Name: "DE"}), nil,
		res(subConfig{Host: "h0", Name: "info"}, subConfig{Host: "H1", Name: "user X"})})
	w.add(t0.Add(30*time.Second), [subSlots]*fetchResult{
		{err: errors.New("timeout")}, nil, res(subConfig{Host: "h0", Name: "info"}, subConfig{Host: "h3", Name: "user X"})})
	w.add(t0.Add(45*time.Second), [subSlots]*fetchResult{
		res(subConfig{Host: "h0", Name: "info"}, subConfig{Host: "h1", Name: "299 GB left"}, subConfig{Host: "h2", Name: "DE"})})
	s := w.snapshot(t0.Add(50 * time.Second))
	if got := names(s.Cur.Configs); got != "1:info,2:299 GB left|user X,3:DE" {
		t.Fatalf("rows = %s", got)
	}
	if c := s.Cur.Configs[1]; c.Count != 4 || c.Hosts[0] != (hostStat{"h1", 3}) || c.Hosts[1] != (hostStat{"h3", 1}) || c.Copy != "h1,h3" {
		t.Fatalf("merged config 2: %+v", c)
	}
	s1, s3 := s.Cur.Sources[0], s.Cur.Sources[2]
	if s1.Fetches != 2 || s1.Failed != 1 || s1.LastErr != "" || s3.Fetches != 2 || s3.MinConfigs != 2 || s3.MaxConfigs != 2 || s.Cur.Sources[1].Sub != "" {
		t.Fatalf("sources: %+v", s.Cur.Sources)
	}
	if s.Cur.HostCount != 4 {
		t.Fatalf("distinct hosts = %d", s.Cur.HostCount)
	}

	for i := 0; i < showHosts+3; i++ {
		w.add(t0.Add(50*time.Second), [subSlots]*fetchResult{res(subConfig{Host: fmt.Sprintf("x%d", i), Name: "many"})})
	}
	if c := w.snapshot(t0.Add(55 * time.Second)).Cur.Configs[0]; len(c.Hosts) != showHosts || c.More != 4 || strings.Count(c.Copy, ",") != showHosts+3 { // h0 plus x0..x10; copy has all
		t.Fatalf("host cap: %+v", c)
	}

	w.add(t0.Add(subWindow+time.Second), [subSlots]*fetchResult{res(subConfig{Host: "h9", Name: "Z"})}) // new window
	s = w.snapshot(t0.Add(subWindow + 2*time.Second))
	if s.Prev == nil || len(s.History) != 0 || len(s.Prev.Configs) != 3 || !s.Prev.End.Equal(t0.Add(subWindow)) || names(s.Cur.Configs) != "1:Z" {
		t.Fatalf("rollover: prev=%+v history=%d cur=%+v", s.Prev, len(s.History), s.Cur)
	}

	if _, err := w.setURLs([subSlots]string{"ftp://bad"}, [subSlots]int{}, t0); err == nil {
		t.Fatal("bad address accepted")
	}
	same := s.URLs
	if changed, err := w.setURLs(same, s.Panels, t0.Add(subWindow+3*time.Second)); err != nil || changed {
		t.Fatalf("unchanged save: changed=%v err=%v", changed, err)
	}
	if changed, err := w.setURLs([subSlots]string{"https://q.example/sub/bbbbbbbbbb"}, [subSlots]int{}, t0.Add(subWindow+4*time.Second)); err != nil || !changed {
		t.Fatalf("switch: changed=%v err=%v", changed, err)
	}
	s = w.snapshot(t0.Add(subWindow + 5*time.Second))
	if s.Prev == nil || len(s.History) != 1 || s.Cur.Sources[0].Sub != "q.example…bbbbbb" || s.Cur.Sources[2].Sub != "" || len(s.Cur.Configs) != 0 {
		t.Fatalf("switch: %+v", s)
	}
	if v, _ := syncer.ReadEnvFile(envPath); v[keySubURL] != "https://q.example/sub/bbbbbbbbbb" || v[keySubURL3] != "" || v["PG_URL"] != "x" {
		t.Fatalf("env not saved: %v", v)
	}
	if again := newSubWatch(envPath, [subSlots]string{}, [subSlots]int{}, t0); len(again.history) != 2 {
		t.Fatalf("history not persisted: %d", len(again.history))
	}
}

func TestPanelStateSurvivesRestart(t *testing.T) {
	envPath := newTestEnv(t)
	statePath := filepath.Join(filepath.Dir(envPath), "panel_state.json")
	urls := [subSlots]string{"https://p.example/sub/aaaaaaaaaa"}
	now := time.Now()

	m := newMonitor("p")
	m.sub = newSubWatch(envPath, urls, [subSlots]int{}, now)
	m.record("", syncer.Stats{RebeccaUsers: 18109, Created: 2}, nil)
	m.logf("update %q failed: %v", "ali", "timeout")
	m.sub.add(now, [subSlots]*fetchResult{res(subConfig{Host: "h1", Name: "A"})})
	if err := m.save(statePath); err != nil {
		t.Fatal(err)
	}

	// Same subscriptions, restarted within the window: everything continues.
	m2 := newMonitor("p")
	m2.sub = newSubWatch(envPath, urls, [subSlots]int{}, now.Add(time.Minute))
	m2.load(statePath, now.Add(time.Minute))
	s := m2.snapshot()
	if s.Last == nil || s.Last.Stats.RebeccaUsers != 18109 || s.Total.Created != 2 || len(s.Logs) != 1 || !s.Started.Equal(m.since) {
		t.Fatalf("monitor not restored: %+v", s)
	}
	m2.sub.add(now.Add(time.Minute), [subSlots]*fetchResult{res(subConfig{Host: "h1", Name: "A"})})
	if c := m2.snapshot().Sub.Cur.Configs; len(c) != 1 || c[0].Count != 2 {
		t.Fatalf("window not continued: %+v", c)
	}

	// Restarted after the window ended: the saved window becomes the previous one.
	m3 := newMonitor("p")
	m3.sub = newSubWatch(envPath, urls, [subSlots]int{}, now.Add(time.Hour))
	m3.load(statePath, now.Add(time.Hour))
	if sub := m3.snapshot().Sub; sub.Prev == nil || sub.Prev.Configs[0].Count != 1 || len(sub.Cur.Configs) != 0 {
		t.Fatalf("expired window not archived: %+v", sub)
	}

	// A corrupt file is ignored.
	_ = os.WriteFile(statePath, []byte("{"), 0o600)
	m4 := newMonitor("p")
	m4.load(statePath, now)
	if len(m4.snapshot().Cycles) != 0 {
		t.Fatal("corrupt state loaded")
	}
}

func TestSubFormRefusesCrossSitePost(t *testing.T) {
	envPath := newTestEnv(t)
	m := newMonitor("p")
	m.sub = newSubWatch(envPath, [subSlots]string{}, [subSlots]int{}, time.Now())
	h := m.handler("admin", "secret1")
	post := func(origin string, form url.Values) int {
		req := httptest.NewRequest("POST", "https://panel.example:2083/sub", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Origin", origin)
		req.SetBasicAuth("admin", "secret1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	form := url.Values{"url1": {"https://s.example/sub/x"}, "url3": {"https://t.example/sub/y"}}
	if code := post("https://evil.example", form); code != http.StatusForbidden {
		t.Fatalf("cross-site: %d", code)
	}
	if code := post("https://panel.example:2083", form); code != http.StatusSeeOther {
		t.Fatalf("same-site: %d", code)
	}
	if v, _ := syncer.ReadEnvFile(envPath); v[keySubURL] != "https://s.example/sub/x" || v[keySubURL3] != "https://t.example/sub/y" || v[keySubURL2] != "" {
		t.Fatalf("env: %v", v)
	}
	m.sub.add(time.Now(), [subSlots]*fetchResult{res(subConfig{Host: "h1", Name: "Germany"}), nil, res(subConfig{Host: "h2", Name: "Finland"})})
	for _, path := range []string{"/", "/sub"} {
		req := httptest.NewRequest("GET", path, nil)
		req.SetBasicAuth("admin", "secret1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		body := rec.Body.String()
		if rec.Code != 200 || !strings.Contains(body, "t.example") {
			t.Fatalf("%s: %d\n%s", path, rec.Code, body)
		}
		if path == "/" && (!strings.Contains(body, "Germany") || !strings.Contains(body, ">OK<") || !strings.Contains(body, `data-copy="h1,h2"`)) {
			t.Fatalf("page lacks merged table or status:\n%s", body)
		}
	}
}

func TestOldFormatHistoryIsDropped(t *testing.T) {
	envPath := newTestEnv(t)
	old := `[{"Start":"2026-01-01T00:00:00Z","Configs":[{"Name":"x","Count":3}]},{"Start":"2026-01-01T00:15:00Z","Configs":[{"Index":1,"Count":2,"Hosts":[{"Host":"a","Count":1},{"Host":"b","Count":1}]}]}]`
	_ = os.WriteFile(filepath.Join(filepath.Dir(envPath), "sub_windows.json"), []byte(old), 0o600)
	if w := newSubWatch(envPath, [subSlots]string{}, [subSlots]int{}, time.Now()); len(w.history) != 1 || w.history[0].Configs[0].Index != 1 || w.history[0].Configs[0].Copy != "a,b" {
		t.Fatalf("history = %+v", w.history)
	}
}

func TestSubIntervals(t *testing.T) {
	if subInterval(0) != 20*time.Second || subInterval(1) != 30*time.Second || subInterval(2) != 40*time.Second || subInterval(3) != 50*time.Second {
		t.Fatalf("intervals %v %v %v", subInterval(0), subInterval(1), subInterval(2))
	}
}

func TestSubConfigsNumberedPerPanel(t *testing.T) {
	envPath := newTestEnv(t)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	w := newSubWatch(envPath, [subSlots]string{"https://a.example/s/1", "https://a.example/s/2", "https://b.example/s/3"}, [subSlots]int{1, 1, 2}, t0)
	w.panelName = func(id int) string { return fmt.Sprintf("P%d", id) }
	w.add(t0.Add(time.Second), [subSlots]*fetchResult{
		res(subConfig{Host: "a1", Name: "x"}, subConfig{Host: "a2", Name: "y"}),
		res(subConfig{Host: "a1b", Name: "x2"}),
		res(subConfig{Host: "b1", Name: "z"}),
	})
	got := []string{}
	for _, c := range w.snapshot(t0.Add(2 * time.Second)).Cur.Configs {
		got = append(got, fmt.Sprintf("%s#%d:%s", c.PanelName, c.Index, c.Copy))
	}
	if strings.Join(got, " ") != "P1#1:a1,a1b P1#2:a2 P2#1:b1" {
		t.Fatalf("configs %v", got)
	}
	if s := w.snapshot(t0); s.Cur.Sources[2].PanelName != "P2" || s.Panels != [subSlots]int{1, 1, 2, 1} {
		t.Fatalf("sources %+v panels %v", s.Cur.Sources, s.Panels)
	}
	if changed, err := w.setURLs(w.urls, [subSlots]int{1, 2, 2, 1}, t0.Add(3*time.Second)); err != nil || !changed {
		t.Fatalf("panel change not saved: %v %v", changed, err)
	}
	if v, _ := syncer.ReadEnvFile(envPath); v["SUB_PANEL_2"] != "2" {
		t.Fatalf("env %v", v)
	}
	if err := w.setEvery([subSlots]int{0, 0, 0, 2000}); err == nil {
		t.Fatal("2000 minutes accepted")
	}
	if err := w.setEvery([subSlots]int{0, 0, 0, 60}); err != nil {
		t.Fatal(err)
	}
	if v, _ := syncer.ReadEnvFile(envPath); v["SUB_EVERY_4"] != "60" || v["SUB_EVERY_1"] != "" || w.snapshot(t0).Every[3] != 60 {
		t.Fatalf("every not saved: %v", v)
	}
	if nextWait(3, 60, false) != time.Hour || nextWait(3, 60, true) != subInterval(3) || nextWait(0, 0, false) != subInterval(0) {
		t.Fatal("nextWait")
	}
}
