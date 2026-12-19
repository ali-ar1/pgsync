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
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ali-ar1/pgsync/syncer"
)

// monitor keeps what the web panel shows. It is saved to a file every minute
// and on shutdown, so an update or restart does not empty the panel.
type monitor struct {
	mu      sync.Mutex
	started time.Time // this process
	since   time.Time // first start; totals count from here
	panel   string
	cycles  []cycleRecord // newest last
	logs    []logLine     // newest last
	total   syncer.Stats  // sums since start
	ok, bad int
	sub     *subWatch    // nil outside "run"
	auto    *autoReplace // nil outside "run"
	pool    *panelPool   // the PasarGuard panels and their sync engines
	envPath string
	syncMu  sync.RWMutex // read-held by each panel's sync, held alone by a cleanup delete
	cleanup cleanupState
}

// panelState is what save writes and load reads back.
type panelState struct {
	Since   time.Time
	Cycles  []cycleRecord
	Logs    []logLine
	Total   syncer.Stats
	OK, Bad int
	Sub     json.RawMessage `json:",omitempty"`
}

type cycleRecord struct {
	At    time.Time
	Panel string `json:",omitempty"`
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
	now := time.Now()
	return &monitor{started: now, since: now, panel: panelURL}
}

func (m *monitor) save(path string) error {
	m.mu.Lock()
	st := panelState{Since: m.since, Cycles: append([]cycleRecord(nil), m.cycles...),
		Logs: append([]logLine(nil), m.logs...), Total: m.total, OK: m.ok, Bad: m.bad}
	m.mu.Unlock()
	if m.sub != nil {
		sub, err := m.sub.stateJSON()
		if err != nil {
			return err
		}
		st.Sub = sub
	}
	data, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return writeFileAtomic(path, data)
}

// load restores a saved state; a missing or unreadable file starts empty.
func (m *monitor) load(path string, now time.Time) {
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var st panelState
	if err := json.Unmarshal(data, &st); err != nil {
		log.Printf("panel state %s unreadable, starting empty: %v", path, err)
		return
	}
	m.mu.Lock()
	if !st.Since.IsZero() {
		m.since = st.Since
	}
	m.cycles, m.logs, m.total, m.ok, m.bad = st.Cycles, st.Logs, st.Total, st.OK, st.Bad
	m.mu.Unlock()
	if m.sub != nil && len(st.Sub) > 0 {
		var sub subState
		if json.Unmarshal(st.Sub, &sub) == nil {
			m.sub.restore(sub, now)
		}
	}
}

// keepSaved saves the state every minute until ctx ends.
func (m *monitor) keepSaved(ctx context.Context, path string) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := m.save(path); err != nil {
				log.Printf("save panel state: %v", err)
			}
		}
	}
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

func (m *monitor) record(panel string, stats syncer.Stats, err error) {
	rec := cycleRecord{At: time.Now(), Panel: panel, Stats: stats}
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
	Started   time.Time
	Uptime    string
	Panel     string
	OK, Bad   int
	Total     syncer.Stats
	Last      *cycleRecord
	Cycles    []cycleRecord // newest first
	Logs      []logLine     // newest first
	Now       time.Time
	Sub       *subSnapshot
	Auto      *autoView
	PanelList []panelConf
}

func (m *monitor) snapshot() snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := snapshot{Started: m.since, Uptime: time.Since(m.started).Round(time.Second).String(),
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
	if m.pool != nil {
		s.PanelList = m.pool.list()
		names := make([]string, len(s.PanelList))
		for i, p := range s.PanelList {
			names[i] = p.label()
		}
		s.Panel = strings.Join(names, ", ")
	}
	if m.sub != nil {
		sub := m.sub.snapshot(s.Now)
		s.Sub = &sub
	}
	if m.auto != nil {
		auto := m.auto.snapshot()
		s.Auto = &auto
	}
	return s
}

// autoPage is the automatic replacement settings page.
type autoPage struct {
	Enabled bool
	Err     string
	Hosts   []autoRow
	Configs []configStat // the configs of the current window, as a reference
	Panels  []panelConf
}

type autoRow struct {
	ID           int64
	Remark       string
	Current      string // Host values now
	CurrentAddrs string // addresses (IPs) now
	Panel        int
	Config       int    // 0 = not mapped
	Mode         string // host | ip | both
	Names        []string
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

// configNames is the names config #index carries now (current window, else
// the previous one), which automatic replacement follows if the order changes.
func (m *monitor) configNames(panel, index int) []string {
	if m.sub == nil {
		return nil
	}
	s := m.sub.snapshot(time.Now())
	windows := []subWindowView{s.Cur}
	if s.Prev != nil {
		windows = append(windows, *s.Prev)
	}
	for _, w := range windows {
		for _, c := range w.Configs {
			if c.Panel == panel && c.Index == index && len(c.Names) > 0 {
				return c.Names
			}
		}
	}
	return nil
}

// sameOrigin refuses cross-site posts: the browser sends basic auth on any
// site's form post too.
func sameOrigin(w http.ResponseWriter, r *http.Request) bool {
	if origin := r.Header.Get("Origin"); origin != "" && origin != "https://"+r.Host && origin != "http://"+r.Host {
		http.Error(w, "cross-site request refused", http.StatusForbidden)
		return false
	}
	return true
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
	mux.HandleFunc("GET /auto", func(w http.ResponseWriter, r *http.Request) {
		if m.auto == nil {
			http.Error(w, "automatic replacement is not running", http.StatusServiceUnavailable)
			return
		}
		page := autoPage{}
		view := m.auto.snapshot()
		page.Enabled = view.Enabled
		if m.pool != nil {
			page.Panels = m.pool.list()
		}
		m.auto.mu.Lock()
		mapping := m.auto.mapping
		m.auto.mu.Unlock()
		hosts, err := m.auto.store.ActiveHosts(r.Context())
		if err != nil {
			page.Err = err.Error()
		}
		for _, h := range hosts {
			t := mapping[h.ID]
			if t.Mode == "" {
				t.Mode = modeHost
			}
			page.Hosts = append(page.Hosts, autoRow{ID: h.ID, Remark: h.Remark, Current: strings.Join(h.Hosts, ","),
				CurrentAddrs: strings.Join(h.Addrs, ","), Panel: max(t.Panel, 1), Config: t.Config, Mode: t.Mode, Names: t.Names})
		}
		if m.sub != nil {
			page.Configs = m.sub.snapshot(time.Now()).Cur.Configs
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_ = autoTemplate.Execute(w, page)
	})
	mux.HandleFunc("POST /auto", func(w http.ResponseWriter, r *http.Request) {
		if !sameOrigin(w, r) {
			return
		}
		if m.auto == nil {
			http.Error(w, "automatic replacement is not running", http.StatusServiceUnavailable)
			return
		}
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mapping := map[int64]autoTarget{}
		for key, values := range r.PostForm {
			idText, ok := strings.CutPrefix(key, "map")
			value := strings.TrimSpace(strings.Join(values, ""))
			if !ok || value == "" {
				continue
			}
			id, err1 := strconv.ParseInt(idText, 10, 64)
			config, err2 := strconv.Atoi(value)
			if err1 != nil || err2 != nil || id <= 0 || config < 1 {
				http.Error(w, fmt.Sprintf("bad config number %q for host %s", value, idText), http.StatusBadRequest)
				return
			}
			mode := r.PostFormValue("mode" + idText)
			if mode == "" {
				mode = modeHost
			}
			if !validMode(mode) {
				http.Error(w, fmt.Sprintf("bad mode %q for host %s", mode, idText), http.StatusBadRequest)
				return
			}
			panel, _ := strconv.Atoi(r.PostFormValue("panel" + idText))
			if panel < 1 {
				panel = 1
			}
			mapping[id] = autoTarget{Panel: panel, Config: config, Mode: mode, Names: m.configNames(panel, config)}
		}
		m.auto.mu.Lock()
		for id, t := range mapping {
			// No names seen for that number yet: keep the ones saved before for it.
			if old, ok := m.auto.mapping[id]; ok && len(t.Names) == 0 && old.Config == t.Config && max(old.Panel, 1) == t.Panel {
				t.Names = old.Names
				mapping[id] = t
			}
		}
		m.auto.mu.Unlock()
		enabled := r.PostFormValue("enabled") == "1"
		if err := m.auto.set(enabled, mapping); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		state := "off"
		if enabled {
			state = "on"
		}
		m.logf("automatic replacement %s, %d hosts mapped", state, len(mapping))
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})
	m.cleanupHandlers(mux)
	m.panelHandlers(mux)
	mux.HandleFunc("GET /sub", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_ = subFormTemplate.Execute(w, m.snapshot())
	})
	mux.HandleFunc("POST /log/clear", func(w http.ResponseWriter, r *http.Request) {
		if !sameOrigin(w, r) {
			return
		}
		m.mu.Lock()
		m.logs = nil
		m.mu.Unlock()
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})
	mux.HandleFunc("POST /sub", func(w http.ResponseWriter, r *http.Request) {
		if !sameOrigin(w, r) {
			return
		}
		if m.sub == nil {
			http.Error(w, "subscription monitor is not running", http.StatusServiceUnavailable)
			return
		}
		var urls [subSlots]string
		var panels [subSlots]int
		known := map[int]bool{1: true}
		if m.pool != nil {
			for _, p := range m.pool.list() {
				known[p.ID] = true
			}
		}
		for i := range urls {
			urls[i] = r.PostFormValue(fmt.Sprintf("url%d", i+1))
			panels[i], _ = strconv.Atoi(r.PostFormValue(fmt.Sprintf("panel%d", i+1)))
			if panels[i] == 0 {
				panels[i] = 1
			}
			if !known[panels[i]] {
				http.Error(w, fmt.Sprintf("subscription %d: unknown panel %d", i+1, panels[i]), http.StatusBadRequest)
				return
			}
		}
		var every [subSlots]int
		for i := range every {
			if raw := strings.TrimSpace(r.PostFormValue(fmt.Sprintf("every%d", i+1))); raw != "" {
				n, err := strconv.Atoi(raw)
				if err != nil {
					http.Error(w, fmt.Sprintf("subscription %d: minutes must be a number", i+1), http.StatusBadRequest)
					return
				}
				every[i] = n
			}
		}
		if err := m.sub.setEvery(every); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		changed, err := m.sub.setURLs(urls, panels, time.Now())
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if changed {
			masked := make([]string, len(urls))
			for i, u := range urls {
				masked[i] = maskSub(u)
			}
			m.logf("subscriptions changed: %q", masked)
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
	"autoBad": func(status string) bool {
		return strings.Contains(status, "error") || strings.Contains(status, "not found") || strings.Contains(status, "unchanged")
	},
	"ago":   func(now, t time.Time) string { return now.Sub(t).Round(time.Second).String() + " ago" },
	"ms":    func(d time.Duration) string { return d.Round(time.Millisecond).String() },
	"clock": func(t time.Time) string { return t.Format("2006-01-02 15:04:05") },
	"inc":   func(i int) int { return i + 1 },
}).Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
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
.copy{float:right;font-size:12px;cursor:pointer}
.log{font-family:ui-monospace,monospace;font-size:12px;white-space:pre-wrap;word-break:break-all}
</style></head><body>
<header><b>pgsync</b> &nbsp;<small>Rebecca → {{.Panel}} · up {{.Uptime}} · updates every 15s</small></header>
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

{{with .Sub}}
<h2>Subscription hosts · window {{clock .Cur.Start}} (ends in {{.EndsIn}}) · <a href="/sub">change subscriptions</a></h2>
{{if .On}}
{{template "sources" .Cur}}
<details><summary><b>Show live hosts (current window)</b></summary>
{{template "hosts" .Cur.Configs}}</details>
{{else}}<p>Off. <a href="/sub">Set subscriptions</a> to start counting hosts.</p>{{end}}
{{with .Prev}}
<h2>Previous window · {{clock .Start}} → {{clock .End}}</h2>
{{template "sources" .}}
{{template "hosts" .Configs}}
{{end}}
{{if .History}}<h2>Older windows</h2>
{{range $i, $w := .History}}{{if lt $i 30}}
<details><summary>{{clock $w.Start}} → {{clock $w.End}} · {{len $w.Configs}} configs · {{$w.HostCount}} hosts</summary>
{{template "sources" $w}}{{template "hosts" $w.Configs}}</details>{{end}}{{end}}
{{end}}
{{end}}

{{with .Auto}}
<h2>Automatic replacement · {{if .Enabled}}<span class="good">on</span>{{else}}off{{end}} · {{.Mapped}} hosts mapped · <a href="/auto">settings</a></h2>
{{if .Results}}<p><small>Last check {{clock .Last}} · window {{.Window}}</small></p>
<table><tr><th>Rebecca host</th><th>Panel · config #</th><th>Replaces</th><th>Result</th><th>Hosts now</th><th>IPs now</th></tr>
{{range .Results}}<tr{{if autoBad .Status}} class="err"{{end}}><td>{{if .HostID}}{{.HostID}} · {{.Remark}}{{end}}</td><td>{{if .Config}}{{.PanelName}} · #{{.Config}}{{end}}</td><td>{{.Mode}}</td><td>{{.Status}}</td><td><small>{{.Hosts}}</small></td><td><small>{{.Addrs}}</small></td></tr>
{{end}}</table>
{{else if .Enabled}}<p>Waiting for the current 7-minute window to end.</p>{{end}}
{{end}}

<p><a href="/panels">PasarGuard panels</a> · <a href="/cleanup">PasarGuard cleanup</a> · delete PasarGuard users that are not in Rebecca</p>

<h2>Recent cycles</h2>
<table><tr><th>Time</th><th>Panel</th><th>Duration</th><th>Rebecca</th><th>Panel</th><th>Created</th><th>Adopted</th><th>Updated</th><th>Disabled</th><th>Resets</th><th>Usage</th><th>Errors</th><th>Result</th></tr>
{{range .Cycles}}<tr{{if or .Err .Stats.Errors}} class="err"{{end}}><td>{{clock .At}}</td><td>{{.Panel}}</td><td>{{ms .Stats.Duration}}</td><td>{{.Stats.RebeccaUsers}}</td><td>{{.Stats.PanelUsers}}</td><td>{{.Stats.Created}}</td><td>{{.Stats.Adopted}}</td><td>{{.Stats.Modified}}</td><td>{{.Stats.Disabled}}</td><td>{{.Stats.Resets}}</td><td>{{.Stats.UsageUsers}} / {{gb .Stats.UsageBytes}}</td><td>{{.Stats.Errors}}</td><td>{{if .Err}}<span class="bad">{{.Err}}</span>{{else}}ok{{end}}</td></tr>
{{else}}<tr><td colspan="13">none yet</td></tr>{{end}}
</table>

<h2>Log (errors in red) <form method="post" action="/log/clear" style="display:inline"><button type="submit">Clear log</button></form></h2>
<table>{{range .Logs}}<tr{{if isErr .Text}} class="err"{{end}}><td style="width:150px">{{clock .At}}</td><td class="log">{{.Text}}</td></tr>
{{else}}<tr><td>empty</td></tr>{{end}}</table>
</main>
<script>
// Copy a config's hosts as "a,b,c" (no counts).
document.addEventListener("click", async (e) => {
  const btn = e.target.closest("button.copy");
  if (!btn) return;
  const text = btn.dataset.copy;
  try {
    await navigator.clipboard.writeText(text);
  } catch {
    const ta = document.createElement("textarea");
    ta.value = text;
    document.body.appendChild(ta);
    ta.select();
    document.execCommand("copy");
    ta.remove();
  }
  btn.textContent = "Copied ✓";
  setTimeout(() => { btn.textContent = "Copy"; }, 1500);
});
// Update the numbers every 15s in place instead of reloading the page, so the
// scroll position and opened windows stay as they are.
setInterval(async () => {
  try {
    const res = await fetch(location.pathname, {cache: "no-store"});
    if (!res.ok) return;
    const next = new DOMParser().parseFromString(await res.text(), "text/html");
    const open = new Set([...document.querySelectorAll("details[open] > summary")].map((s) => s.textContent));
    document.querySelector("header").replaceWith(next.querySelector("header"));
    document.querySelector("main").replaceWith(next.querySelector("main"));
    document.querySelectorAll("details > summary").forEach((s) => { if (open.has(s.textContent)) s.parentElement.open = true; });
  } catch {}
}, 15000);
</script>
</body></html>
{{define "sources"}}<table style="margin-bottom:10px"><tr><th>#</th><th>Panel</th><th>Subscription</th><th>Status</th><th>Fetches OK</th><th>Failed</th><th>Configs now</th><th>Min–max</th></tr>
{{range $i, $s := .Sources}}{{if or $s.Sub $s.Fetches $s.Failed}}<tr{{if $s.LastErr}} class="err"{{end}}><td>{{inc $i}}</td><td>{{$s.PanelName}}</td><td>{{$s.Sub}}</td><td>{{if $s.LastErr}}<span class="bad">{{$s.LastErr}}</span>{{else if $s.Fetches}}<span class="good">OK</span>{{else}}waiting{{end}}</td><td>{{$s.Fetches}}</td><td>{{$s.Failed}}</td><td>{{$s.LastConfigs}}</td><td>{{$s.MinConfigs}}–{{$s.MaxConfigs}}</td></tr>{{end}}{{end}}
</table><p><small>{{len .Configs}} configs · {{.HostCount}} distinct hosts</small></p>{{end}}
{{define "hosts"}}<table><tr><th>Panel</th><th>#</th><th>Config names</th><th>Total</th><th>Hosts (count)</th></tr>
{{range .}}<tr><td>{{.PanelName}}</td><td>{{.Index}}</td><td>{{range .Names}}<div>{{.}}</div>{{end}}</td><td>{{.Count}}</td><td>{{if .Copy}}<button type="button" class="copy" data-copy="{{.Copy}}">Copy</button>{{end}}{{range .Hosts}}<div>{{.Host}} <b>×{{.Count}}</b></div>{{end}}{{if .More}}<div><small>+{{.More}} more</small></div>{{end}}</td></tr>
{{else}}<tr><td colspan="5">nothing yet</td></tr>{{end}}</table>{{end}}`))

var autoTemplate = template.Must(template.New("auto").Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>pgsync · automatic replacement</title>
<style>body{font:14px system-ui,sans-serif;max-width:1000px;margin:30px auto;padding:0 20px}
table{width:100%;border-collapse:collapse}th,td{padding:6px 8px;border-bottom:1px solid #eee;text-align:left;vertical-align:top}
input[type=number]{width:70px;padding:4px}button{font:inherit;padding:4px 10px;cursor:pointer}.bad{color:#c62828}small{color:#555;word-break:break-all}</style>
</head><body>
<h2>Automatic replacement</h2>
<p>When a 7-minute window ends, every Rebecca host below that has a config number gets the Host values (Host), the addresses (IP only) or both (IP + Host) that config used in the window. If even one value differs, Rebecca's list is replaced; if they match, nothing changes. A config with nothing in a window never empties a Rebecca host. On save, the names of each chosen config are kept: if the order in the subscription changes, the number follows the name; if none of the names are found, nothing is changed.</p>
{{if .Err}}<p class="bad"><b>Could not read Rebecca hosts:</b> {{.Err}}</p>{{end}}
<form method="post" action="/auto">
<p><label><input type="checkbox" name="enabled" value="1"{{if .Enabled}} checked{{end}}> <b>Automatic replacement on</b></label></p>
<table><tr><th>ID</th><th>Rebecca host (active)</th><th>Host values now</th><th>IPs now</th><th>Panel, config # and what to replace</th></tr>
{{range .Hosts}}<tr><td>{{.ID}}</td><td>{{.Remark}}</td><td><small>{{.Current}}</small></td><td><small>{{.CurrentAddrs}}</small></td><td>
<button type="button" class="add"{{if .Config}} hidden{{end}}>+</button>
<span class="pick"{{if not .Config}} hidden{{end}}>{{$row := .}}<select name="panel{{.ID}}">{{range $.Panels}}<option value="{{.ID}}"{{if eq .ID $row.Panel}} selected{{end}}>{{.ID}} · {{if .Name}}{{.Name}}{{else}}{{.URL}}{{end}}</option>{{end}}</select> <input type="number" min="1" name="map{{.ID}}" value="{{if .Config}}{{.Config}}{{end}}"> <button type="button" class="rm" title="remove">×</button>
<br><label><input type="radio" name="mode{{.ID}}" value="host"{{if eq .Mode "host"}} checked{{end}}> Host</label>
<label><input type="radio" name="mode{{.ID}}" value="ip"{{if eq .Mode "ip"}} checked{{end}}> IP only</label>
<label><input type="radio" name="mode{{.ID}}" value="both"{{if eq .Mode "both"}} checked{{end}}> IP + Host</label>
{{if .Names}}<br><small>follows: {{range $i, $n := .Names}}{{if $i}} · {{end}}{{$n}}{{end}}</small>{{end}}</span>
</td></tr>
{{else}}<tr><td colspan="4">no active hosts</td></tr>{{end}}</table>
<p><button type="submit">Save</button> &nbsp;<a href="/">back</a></p>
</form>
{{if .Configs}}<h3>Config numbers (current window)</h3>
<table><tr><th>Panel</th><th>#</th><th>Names</th><th>Hosts so far</th><th>IPs so far</th></tr>
{{range .Configs}}<tr><td>{{.PanelName}}</td><td>{{.Index}}</td><td>{{range .Names}}<div>{{.}}</div>{{end}}</td><td><small>{{.Copy}}</small></td><td><small>{{.Addrs}}</small></td></tr>{{end}}</table>{{end}}
<script>
document.addEventListener("click", (e) => {
  const cell = e.target.closest("td");
  if (!cell) return;
  if (e.target.matches("button.add")) {
    e.target.hidden = true;
    cell.querySelector(".pick").hidden = false;
    cell.querySelector("input").focus();
  } else if (e.target.matches("button.rm")) {
    cell.querySelector("input").value = "";
    cell.querySelector(".pick").hidden = true;
    cell.querySelector("button.add").hidden = false;
  }
});
</script>
</body></html>`))

var subFormTemplate = template.Must(template.New("sub").Funcs(template.FuncMap{"inc": func(i int) int { return i + 1 }}).Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>pgsync · subscription</title>
<style>body{font:14px system-ui,sans-serif;max-width:700px;margin:40px auto;padding:0 20px}input{width:100%;padding:8px;font:inherit;box-sizing:border-box}button{margin-top:10px;padding:8px 16px;font:inherit}</style>
</head><body>
<h2>Subscriptions to monitor</h2>
<p>Subscription 1 is fetched every 20 seconds, 2 every 30, 3 every 40 and 4 every 50; each belongs to a PasarGuard panel; the subscriptions of the same panel are counted together per 7-minute window (config numbers per panel). Changing any closes the current window (kept in history) and starts a new one. Leave a field empty to turn it off. Minutes: fetch that subscription only that often (e.g. 60 for a slow panel); a failed fetch is retried at its normal 20–50 second pace until one succeeds, and automatic replacement leaves that panel's hosts unchanged in windows where it was not fetched.</p>
<form method="post" action="/sub">
{{$all := .PanelList}}{{with .Sub}}{{$sub := .}}{{range $i, $u := .URLs}}<p><label for="url{{inc $i}}">Subscription {{inc $i}}</label>
<select name="panel{{inc $i}}">{{range $all}}<option value="{{.ID}}"{{if eq .ID (index $sub.Panels $i)}} selected{{end}}>{{.ID}} · {{if .Name}}{{.Name}}{{else}}{{.URL}}{{end}}</option>{{end}}</select>
<input id="url{{inc $i}}" name="url{{inc $i}}" type="url" value="{{$u}}" placeholder="https://panel.example/sub/...">
<input name="every{{inc $i}}" type="number" min="0" max="1440" value="{{with index $sub.Every $i}}{{.}}{{end}}" placeholder="every N minutes (empty = default; a failed fetch is retried until one succeeds)"></p>
{{end}}{{end}}<button type="submit">Save</button> &nbsp;<a href="/">back</a>
</form></body></html>`))
