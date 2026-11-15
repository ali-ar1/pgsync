package main

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"html/template"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ali-ar1/pgsync/syncer"
)

// monitor keeps what the web panel shows; everything lives in memory and
// starts empty after a restart.
type monitor struct {
	mu      sync.Mutex
	started time.Time
	panel   string
	cycles  []cycleRecord // newest last
	logs    []logLine     // newest last
	total   syncer.Stats  // sums since start
	ok, bad int
	subs    []*subWatch // empty outside "run"
}

type cycleRecord struct {
	At    time.Time
	Stats syncer.Stats
	Err   string
}

type logLine struct {
	At   time.Time
	Text string
}

const (
	keepCycles = 100
	keepLogs   = 300
)

func newMonitor(panelURL string) *monitor {
	return &monitor{started: time.Now(), panel: panelURL}
}

// logf logs to the journal and keeps the line for the panel.
func (m *monitor) logf(format string, args ...any) {
	text := fmt.Sprintf(format, args...)
	log.Print(text)
	m.mu.Lock()
	m.logs = append(m.logs, logLine{time.Now(), text})
	if len(m.logs) > keepLogs {
		m.logs = m.logs[len(m.logs)-keepLogs:]
	}
	m.mu.Unlock()
}

func (m *monitor) record(stats syncer.Stats, err error) {
	rec := cycleRecord{At: time.Now(), Stats: stats}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		rec.Err = err.Error()
		m.bad++
	} else {
		m.ok++
		t := &m.total
		t.Created += stats.Created
		t.Adopted += stats.Adopted
		t.Modified += stats.Modified
		t.Disabled += stats.Disabled
		t.Resets += stats.Resets
		t.UsageBytes += stats.UsageBytes
		t.Errors += stats.Errors
	}
	m.cycles = append(m.cycles, rec)
	if len(m.cycles) > keepCycles {
		m.cycles = m.cycles[len(m.cycles)-keepCycles:]
	}
}

type snapshot struct {
	Started time.Time
	Uptime  string
	Panel   string
	OK, Bad int
	Total   syncer.Stats
	Last    *cycleRecord
	Cycles  []cycleRecord // newest first
	Logs    []logLine     // newest first
	Now     time.Time
	Subs    []subSnapshot
}

func (m *monitor) snapshot() snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := snapshot{Started: m.started, Uptime: time.Since(m.started).Round(time.Second).String(),
		Panel: m.panel, OK: m.ok, Bad: m.bad, Total: m.total, Now: time.Now()}
	for i := len(m.cycles) - 1; i >= 0; i-- {
		s.Cycles = append(s.Cycles, m.cycles[i])
	}
	for i := len(m.logs) - 1; i >= 0; i-- {
		s.Logs = append(s.Logs, m.logs[i])
	}
	if len(s.Cycles) > 0 {
		last := s.Cycles[0]
		s.Last = &last
	}
	for _, w := range m.subs {
		s.Subs = append(s.Subs, w.snapshot(s.Now))
	}
	return s
}

func basicAuth(user, pass string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		userOK := subtle.ConstantTimeCompare([]byte(u), []byte(user)) == 1
		passOK := subtle.ConstantTimeCompare([]byte(p), []byte(pass)) == 1
		if !ok || !userOK || !passOK {
			w.Header().Set("WWW-Authenticate", `Basic realm="pgsync"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (m *monitor) handler(user, pass string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := pageTemplate.Execute(w, m.snapshot()); err != nil {
			log.Printf("web panel: %v", err)
		}
	})
	mux.HandleFunc("GET /api/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(m.snapshot())
	})
	mux.HandleFunc("GET /sub", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_ = subFormTemplate.Execute(w, m.snapshot())
	})
	mux.HandleFunc("POST /sub", func(w http.ResponseWriter, r *http.Request) {
		// Basic auth is sent by the browser on any site's form post; refuse cross-site posts.
		if origin := r.Header.Get("Origin"); origin != "" && origin != "https://"+r.Host && origin != "http://"+r.Host {
			http.Error(w, "cross-site request refused", http.StatusForbidden)
			return
		}
		if len(m.subs) == 0 {
			http.Error(w, "subscription monitor is not running", http.StatusServiceUnavailable)
			return
		}
		for _, sw := range m.subs {
			raw := strings.TrimSpace(r.PostFormValue(fmt.Sprintf("url%d", sw.slot)))
			if sw.snapshot(time.Now()).URL == raw {
				continue
			}
			if err := sw.setURL(raw, time.Now()); err != nil {
				http.Error(w, fmt.Sprintf("subscription %d: %v", sw.slot, err), http.StatusBadRequest)
				return
			}
			m.logf("subscription %d changed to %q", sw.slot, maskSub(raw))
		}
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})
	return basicAuth(user, pass, mux)
}

// serveWeb runs the HTTPS panel until ctx ends. A failure is logged, not
// fatal: the sync keeps running without the panel.
func (m *monitor) serveWeb(ctx context.Context, v map[string]string) {
	addr := net.JoinHostPort("", v[keyWebPort])
	srv := &http.Server{
		Addr:              addr,
		Handler:           m.handler(v[keyWebUser], v[keyWebPass]),
		ReadHeaderTimeout: 10 * time.Second,
		TLSConfig:         &tls.Config{MinVersion: tls.VersionTLS12},
	}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()
	m.logf("web panel on https://<server>:%s", v[keyWebPort])
	if err := srv.ListenAndServeTLS(v[keyWebCert], v[keyWebKey]); err != nil && err != http.ErrServerClosed {
		m.logf("web panel stopped: %v", err)
	}
}

func gbText(b int64) string { return fmt.Sprintf("%.2f GB", float64(b)/float64(1<<30)) }

func isErrorLine(s string) bool {
	s = strings.ToLower(s)
	return strings.Contains(s, "fail") || strings.Contains(s, "error")
}

var pageTemplate = template.Must(template.New("page").Funcs(template.FuncMap{
	"gb":    gbText,
	"isErr": isErrorLine,
	"ago":   func(now, t time.Time) string { return now.Sub(t).Round(time.Second).String() + " ago" },
	"ms":    func(d time.Duration) string { return d.Round(time.Millisecond).String() },
	"clock": func(t time.Time) string { return t.Format("2006-01-02 15:04:05") },
}).Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="refresh" content="15">
<title>pgsync</title>
<style>
body{font:14px system-ui,sans-serif;margin:0;background:#f5f6f8;color:#1d2330}
header{background:#1d2330;color:#fff;padding:14px 20px}header small{opacity:.7}
main{padding:20px;max-width:1200px;margin:auto}
.cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(160px,1fr));gap:12px;margin-bottom:20px}
.card{background:#fff;border-radius:8px;padding:12px 14px;box-shadow:0 1px 2px #0001}
.card b{display:block;font-size:22px;margin-top:4px}
.bad{color:#c62828}.good{color:#2e7d32}
h2{font-size:16px;margin:24px 0 8px}
table{width:100%;border-collapse:collapse;background:#fff;border-radius:8px;overflow:hidden;box-shadow:0 1px 2px #0001}
th,td{padding:6px 10px;text-align:left;border-bottom:1px solid #eee;font-variant-numeric:tabular-nums}
th{background:#fafafa;font-weight:600}
tr.err td{background:#fdecea}
.log{font-family:ui-monospace,monospace;font-size:12px;white-space:pre-wrap;word-break:break-all}
</style></head><body>
<header><b>pgsync</b> &nbsp;<small>Rebecca → {{.Panel}} · up {{.Uptime}} · refreshes every 15s</small></header>
<main>
{{with .Last}}
<div class="cards">
 <div class="card">Last cycle<b class="{{if .Err}}bad{{else}}good{{end}}">{{if .Err}}FAILED{{else}}OK{{end}}</b><small>{{ago $.Now .At}}</small></div>
 <div class="card">Duration<b>{{ms .Stats.Duration}}</b></div>
 <div class="card">Rebecca users<b>{{.Stats.RebeccaUsers}}</b></div>
 <div class="card">Panel users<b>{{.Stats.PanelUsers}}</b></div>
 <div class="card">Skipped<b>{{.Stats.Skipped}}</b></div>
 <div class="card">User errors<b class="{{if .Stats.Errors}}bad{{end}}">{{.Stats.Errors}}</b></div>
</div>
{{if .Err}}<p class="bad"><b>Error:</b> {{.Err}}</p>{{end}}
{{else}}<p>No sync cycle finished yet.</p>{{end}}

<h2>Since start ({{.Started | clock}})</h2>
<div class="cards">
 <div class="card">Cycles OK<b class="good">{{.OK}}</b></div>
 <div class="card">Cycles failed<b class="{{if .Bad}}bad{{end}}">{{.Bad}}</b></div>
 <div class="card">Created<b>{{.Total.Created}}</b></div>
 <div class="card">Adopted<b>{{.Total.Adopted}}</b></div>
 <div class="card">Updated<b>{{.Total.Modified}}</b></div>
 <div class="card">Disabled<b>{{.Total.Disabled}}</b></div>
 <div class="card">Usage resets<b>{{.Total.Resets}}</b></div>
 <div class="card">Usage added<b>{{gb .Total.UsageBytes}}</b></div>
</div>

<p><a href="/sub">Change subscriptions</a></p>
{{range .Subs}}{{if or .On .History}}
<h2>Subscription {{.Slot}} hosts · window {{clock .Cur.Start}} (ends in {{.EndsIn}})</h2>
{{if .On}}
<div class="cards">
 <div class="card">Subscription<b style="font-size:14px">{{.Cur.Sub}}</b></div>
 <div class="card">Fetches OK<b class="good">{{.Cur.Fetches}}</b></div>
 <div class="card">Fetches failed<b class="{{if .Cur.Failed}}bad{{end}}">{{.Cur.Failed}}</b></div>
 <div class="card">Configs now<b>{{.Cur.LastConfigs}}</b><small>min {{.Cur.MinConfigs}} · max {{.Cur.MaxConfigs}}</small></div>
 <div class="card">Configs seen<b>{{len .Cur.Configs}}</b></div>
 <div class="card">Distinct hosts<b>{{.Cur.HostCount}}</b></div>
</div>
{{if .Cur.LastErr}}<p class="bad"><b>Last fetch error:</b> {{.Cur.LastErr}}</p>{{end}}
{{template "hosts" .Cur.Configs}}
{{else}}<p>Off.</p>{{end}}
{{if .History}}<h2>Subscription {{.Slot}} · previous windows</h2>
{{range $i, $w := .History}}{{if lt $i 30}}
<details><summary>{{clock $w.Start}} → {{clock $w.End}} · {{$w.Sub}} · {{$w.Fetches}} fetches{{if $w.Failed}}, <span class="bad">{{$w.Failed}} failed</span>{{end}} · configs {{$w.MinConfigs}}–{{$w.MaxConfigs}} · {{$w.HostCount}} hosts</summary>
{{template "hosts" $w.Configs}}</details>{{end}}{{end}}
{{end}}
{{end}}{{end}}

<h2>Recent cycles</h2>
<table><tr><th>Time</th><th>Duration</th><th>Rebecca</th><th>Panel</th><th>Created</th><th>Adopted</th><th>Updated</th><th>Disabled</th><th>Resets</th><th>Usage</th><th>Errors</th><th>Result</th></tr>
{{range .Cycles}}<tr{{if or .Err .Stats.Errors}} class="err"{{end}}><td>{{clock .At}}</td><td>{{ms .Stats.Duration}}</td><td>{{.Stats.RebeccaUsers}}</td><td>{{.Stats.PanelUsers}}</td><td>{{.Stats.Created}}</td><td>{{.Stats.Adopted}}</td><td>{{.Stats.Modified}}</td><td>{{.Stats.Disabled}}</td><td>{{.Stats.Resets}}</td><td>{{.Stats.UsageUsers}} / {{gb .Stats.UsageBytes}}</td><td>{{.Stats.Errors}}</td><td>{{if .Err}}<span class="bad">{{.Err}}</span>{{else}}ok{{end}}</td></tr>
{{else}}<tr><td colspan="12">none yet</td></tr>{{end}}
</table>

<h2>Log (errors in red)</h2>
<table>{{range .Logs}}<tr{{if isErr .Text}} class="err"{{end}}><td style="width:150px">{{clock .At}}</td><td class="log">{{.Text}}</td></tr>
{{else}}<tr><td>empty</td></tr>{{end}}</table>
</main></body></html>
{{define "hosts"}}<table><tr><th>Config</th><th>Total</th><th>Hosts (count)</th></tr>
{{range .}}<tr><td>{{if .Name}}{{.Name}}{{else}}(no name){{end}}</td><td>{{.Count}}</td><td>{{range .Hosts}}<div>{{.Host}} <b>×{{.Count}}</b></div>{{end}}{{if .More}}<div><small>+{{.More}} more</small></div>{{end}}</td></tr>
{{else}}<tr><td colspan="3">nothing yet</td></tr>{{end}}</table>{{end}}`))

var subFormTemplate = template.Must(template.New("sub").Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>pgsync · subscription</title>
<style>body{font:14px system-ui,sans-serif;max-width:700px;margin:40px auto;padding:0 20px}input{width:100%;padding:8px;font:inherit;box-sizing:border-box}button{margin-top:10px;padding:8px 16px;font:inherit}</style>
</head><body>
<h2>Subscriptions to monitor</h2>
<p>Each is fetched every 15 seconds; config hosts are counted per 15-minute window. Changing one closes its current window (kept in history) and starts a new one. Leave a field empty to turn it off.</p>
<form method="post" action="/sub">
{{range .Subs}}<p><label for="url{{.Slot}}">Subscription {{.Slot}}</label>
<input id="url{{.Slot}}" name="url{{.Slot}}" type="url" value="{{.URL}}" placeholder="https://panel.example/sub/..."></p>
{{end}}<button type="submit">Save</button> &nbsp;<a href="/">back</a>
</form></body></html>`))
