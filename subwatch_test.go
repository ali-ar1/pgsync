package main

import (
	"encoding/base64"
	"errors"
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
	a := "vless://id@146.75.57.238:443/?encryption=none&security=tls#DE%201"
	b := "trojan://pw@Host.Example:443?sni=x#NL"
	vm := "vmess://" + b64(`{"add":"1.2.3.4","port":"443","ps":"VM"}`)
	want := []subConfig{{"146.75.57.238", "DE 1"}, {"Host.Example", "NL"}, {"1.2.3.4", "VM"}}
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

func TestSubWindowCountsRollsOverAndSwitches(t *testing.T) {
	dir := t.TempDir()
	envPath := filepath.Join(dir, ".env")
	if err := os.WriteFile(envPath, []byte("PG_URL=\"x\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	w := newSubWatch(envPath, "https://p.example/sub/aaaaaaaaaa", t0)

	w.add(t0.Add(5*time.Second), []subConfig{{"h1", "A"}, {"h1", "B"}, {"h2", "C"}}, nil)
	w.add(t0.Add(10*time.Second), []subConfig{{"H1", "A"}}, nil) // fewer configs, same host
	w.add(t0.Add(15*time.Second), nil, errors.New("timeout"))
	s := w.snapshot(t0.Add(20 * time.Second))
	if s.Cur.Fetches != 2 || s.Cur.Failed != 1 || s.Cur.MinConfigs != 1 || s.Cur.MaxConfigs != 3 || len(s.Cur.Hosts) != 2 {
		t.Fatalf("window: %+v", s.Cur)
	}
	if h := s.Cur.Hosts[0]; h.Host != "h1" || h.Count != 3 || strings.Join(h.Names, ",") != "A,B" {
		t.Fatalf("top host: %+v", h)
	}

	w.add(t0.Add(subWindow+time.Second), []subConfig{{"h9", "Z"}}, nil) // new window
	s = w.snapshot(t0.Add(subWindow + 2*time.Second))
	if len(s.History) != 1 || s.History[0].Hosts[0].Count != 3 || len(s.Cur.Hosts) != 1 || s.Cur.Hosts[0].Host != "h9" {
		t.Fatalf("rollover: history=%+v cur=%+v", s.History, s.Cur)
	}

	if err := w.setURL("ftp://bad", t0); err == nil {
		t.Fatal("bad address accepted")
	}
	if err := w.setURL("https://q.example/sub/bbbbbbbbbb", t0.Add(subWindow+3*time.Second)); err != nil {
		t.Fatal(err)
	}
	s = w.snapshot(t0.Add(subWindow + 4*time.Second))
	if len(s.History) != 2 || s.Cur.Fetches != 0 || s.Cur.Sub != "q.example…bbbbbb" {
		t.Fatalf("switch: history=%d cur=%+v", len(s.History), s.Cur)
	}
	if v, _ := syncer.ReadEnvFile(envPath); v[keySubURL] != "https://q.example/sub/bbbbbbbbbb" || v["PG_URL"] != "x" {
		t.Fatalf("env not saved: %v", v)
	}
	if again := newSubWatch(envPath, "", t0); len(again.history) != 2 {
		t.Fatalf("history not persisted: %d", len(again.history))
	}
}

func TestSubFormRefusesCrossSitePost(t *testing.T) {
	envPath := filepath.Join(t.TempDir(), ".env")
	_ = os.WriteFile(envPath, nil, 0o600)
	m := newMonitor("p")
	m.sub = newSubWatch(envPath, "", time.Now())
	h := m.handler("admin", "secret1")
	post := func(origin string) int {
		req := httptest.NewRequest("POST", "https://panel.example:2083/sub", strings.NewReader(url.Values{"url": {"https://s.example/sub/x"}}.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Origin", origin)
		req.SetBasicAuth("admin", "secret1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	if code := post("https://evil.example"); code != http.StatusForbidden {
		t.Fatalf("cross-site: %d", code)
	}
	if code := post("https://panel.example:2083"); code != http.StatusSeeOther || m.sub.snapshot(time.Now()).URL != "https://s.example/sub/x" {
		t.Fatalf("same-site: %d", code)
	}
	req := httptest.NewRequest("GET", "/", nil)
	req.SetBasicAuth("admin", "secret1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), "s.example") {
		t.Fatalf("page lacks subscription section")
	}
}
