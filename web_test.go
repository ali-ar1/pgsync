package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ali-ar1/pgsync/syncer"
)

func TestMonitorPanel(t *testing.T) {
	m := newMonitor("https://pg.example")
	for i := 0; i < keepCycles+5; i++ {
		m.record("", syncer.Stats{Created: 1, UsageBytes: 1 << 30}, nil)
	}
	m.record("", syncer.Stats{}, errors.New("read rebecca users: <boom>"))
	m.logf("update %q failed: %v", "ali", "timeout")

	s := m.snapshot()
	if len(s.Cycles) != keepCycles || s.OK != keepCycles+5 || s.Bad != 1 || s.Total.Created != keepCycles+5 {
		t.Fatalf("snapshot: cycles=%d ok=%d bad=%d created=%d", len(s.Cycles), s.OK, s.Bad, s.Total.Created)
	}

	h := m.handler("admin", "secret1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("no auth: got %d", rec.Code)
	}
	req := httptest.NewRequest("GET", "/", nil)
	req.SetBasicAuth("admin", "secret1")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body := rec.Body.String()
	if rec.Code != 200 || !strings.Contains(body, "FAILED") || !strings.Contains(body, "&lt;boom&gt;") || !strings.Contains(body, "105.00 GB") {
		t.Fatalf("page: %d\n%s", rec.Code, body)
	}
}

func TestClearLog(t *testing.T) {
	m := newMonitor("p")
	m.logf("create %q failed", "x")
	req := httptest.NewRequest("POST", "/log/clear", nil)
	req.SetBasicAuth("admin", "secret1")
	rec := httptest.NewRecorder()
	m.handler("admin", "secret1").ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther || len(m.snapshot().Logs) != 0 {
		t.Fatalf("code=%d logs=%d", rec.Code, len(m.snapshot().Logs))
	}
}
