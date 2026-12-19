package main

import (
	"context"
	"encoding/json"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ali-ar1/pgsync/syncer"
)

// Several PasarGuard panels: every Rebecca user is mirrored to each of them,
// and each panel's usage reaches Rebecca (user and admin) multiplied by the
// panel's factor. Panel 1 is the one set up by "pgsync setup" (PG_URL,
// PG_USER, PG_PASS); the others are kept as JSON in PANELS.

type panelConf struct {
	ID       int
	Name     string
	URL      string
	User     string
	Pass     string
	Factor   float64 // usage multiplier, 1 = normal
	Parallel int     // parallel requests to this panel (0 = the global CONCURRENCY); 1 for a slow panel
}

func (p panelConf) label() string {
	if p.Name != "" {
		return p.Name
	}
	return fmt.Sprintf("Panel %d", p.ID)
}

func parseFactor(s string) float64 {
	f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || f <= 0 {
		return 1
	}
	return f
}

func loadPanels(v map[string]string) []panelConf {
	parallel, _ := strconv.Atoi(v[keyPanelParallel])
	list := []panelConf{{ID: 1, Name: v[keyPanelName], URL: v[keyPanelURL], User: v[keyPanelUser], Pass: v[keyPanelPass],
		Factor: parseFactor(v[keyPanelFactor]), Parallel: max(parallel, 0)}}
	var extra []panelConf
	if json.Unmarshal([]byte(v[keyPanels]), &extra) == nil {
		for _, p := range extra {
			if p.ID > 1 && p.URL != "" {
				if p.Factor <= 0 {
					p.Factor = 1
				}
				list = append(list, p)
			}
		}
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	return list
}

func savePanels(envPath string, list []panelConf) error {
	set := map[string]string{}
	var extra []panelConf
	for _, p := range list {
		if p.ID == 1 {
			set[keyPanelName], set[keyPanelURL], set[keyPanelUser], set[keyPanelPass] = p.Name, p.URL, p.User, p.Pass
			set[keyPanelFactor] = strconv.FormatFloat(p.Factor, 'f', -1, 64)
			set[keyPanelParallel] = strconv.Itoa(p.Parallel)
		} else {
			extra = append(extra, p)
		}
	}
	raw, err := json.Marshal(extra)
	if err != nil {
		return err
	}
	set[keyPanels] = string(raw)
	return updateEnv(envPath, set)
}

// stateTable is each panel's own bookkeeping table; panel 1 keeps the
// original one.
func stateTable(id int) string {
	if id == 1 {
		return ""
	}
	return fmt.Sprintf("pgsync_users_p%d", id)
}

type poolEntry struct {
	conf   panelConf
	engine *syncer.Engine
}

// panelPool keeps one sync engine per configured panel and rebuilds an
// engine when its panel's settings change.
type panelPool struct {
	mu        sync.Mutex
	confs     []panelConf
	entries   map[int]*poolEntry
	running   map[int]bool // panels with a sync in progress
	wg        sync.WaitGroup
	newEngine func(context.Context, panelConf) (*syncer.Engine, error)
}

func (p *panelPool) set(confs []panelConf) {
	p.mu.Lock()
	p.confs = confs
	p.mu.Unlock()
}

func (p *panelPool) list() []panelConf {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]panelConf(nil), p.confs...)
}

func (p *panelPool) name(id int) string {
	for _, c := range p.list() {
		if c.ID == id {
			return c.label()
		}
	}
	return fmt.Sprintf("Panel %d", id)
}

// current returns an engine per configured panel, in panel order.
func (p *panelPool) current(ctx context.Context) ([]*poolEntry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.entries == nil {
		p.entries = map[int]*poolEntry{}
	}
	keep := map[int]bool{}
	var out []*poolEntry
	var errs []string
	for _, c := range p.confs {
		keep[c.ID] = true
		e := p.entries[c.ID]
		if e == nil || e.conf != c {
			engine, err := p.newEngine(ctx, c)
			if err != nil {
				errs = append(errs, fmt.Sprintf("%s: %v", c.label(), err))
				continue
			}
			e = &poolEntry{conf: c, engine: engine}
			p.entries[c.ID] = e
		}
		out = append(out, e)
	}
	for id := range p.entries {
		if !keep[id] {
			delete(p.entries, id)
		}
	}
	if len(errs) > 0 {
		return out, fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return out, nil
}

func (p *panelPool) engine(ctx context.Context, id int) *syncer.Engine {
	entries, _ := p.current(ctx)
	for _, e := range entries {
		if e.conf.ID == id {
			return e.engine
		}
	}
	return nil
}

// startDue starts a sync on every panel that is not still syncing, each on
// its own, so a slow panel never holds up the others. done gets each result.
func (p *panelPool) startDue(ctx context.Context, run func(*syncer.Engine) (syncer.Stats, error), done func(panelConf, syncer.Stats, error)) {
	entries, err := p.current(ctx)
	if err != nil {
		done(panelConf{Name: "panels"}, syncer.Stats{}, err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.running == nil {
		p.running = map[int]bool{}
	}
	for _, e := range entries {
		if p.running[e.conf.ID] {
			continue
		}
		p.running[e.conf.ID] = true
		p.wg.Add(1)
		go func(e *poolEntry) {
			defer p.wg.Done()
			stats, err := run(e.engine)
			p.mu.Lock()
			delete(p.running, e.conf.ID)
			p.mu.Unlock()
			if err != nil {
				err = fmt.Errorf("%s: %w", e.conf.label(), err)
			}
			done(e.conf, stats, err)
		}(e)
	}
}

// wait blocks until every started sync has finished.
func (p *panelPool) wait() { p.wg.Wait() }

// runAll runs one sync cycle on every panel; a failing panel does not stop
// the others.
func (p *panelPool) runAll(ctx context.Context) (syncer.Stats, error) {
	entries, err := p.current(ctx)
	var errs []string
	if err != nil {
		errs = append(errs, err.Error())
	}
	var total syncer.Stats
	for _, e := range entries {
		s, err := e.engine.RunOnce(ctx)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", e.conf.label(), err))
		}
		total.RebeccaUsers = max(total.RebeccaUsers, s.RebeccaUsers)
		total.PanelUsers += s.PanelUsers
		total.Created += s.Created
		total.Adopted += s.Adopted
		total.Modified += s.Modified
		total.Disabled += s.Disabled
		total.Resets += s.Resets
		total.UsageUsers += s.UsageUsers
		total.UsageBytes += s.UsageBytes
		total.Skipped += s.Skipped
		total.Errors += s.Errors
		total.Duration += s.Duration
	}
	if len(errs) > 0 {
		return total, fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return total, nil
}

// ---- panels page ------------------------------------------------------------

func validPanelURL(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}

func (m *monitor) panelHandlers(mux *http.ServeMux) {
	mux.HandleFunc("GET /panels", func(w http.ResponseWriter, r *http.Request) {
		if m.pool == nil {
			http.Error(w, "panels are not available", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_ = panelsTemplate.Execute(w, m.pool.list())
	})
	mux.HandleFunc("POST /panels", func(w http.ResponseWriter, r *http.Request) {
		if !sameOrigin(w, r) || m.pool == nil {
			return
		}
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		old := map[int]panelConf{}
		nextID := 1
		for _, p := range m.pool.list() {
			old[p.ID] = p
			nextID = max(nextID, p.ID+1)
		}
		read := func(suffix string) panelConf {
			f := func(k string) string { return strings.TrimSpace(r.PostFormValue(k + suffix)) }
			parallel, _ := strconv.Atoi(f("parallel"))
			return panelConf{Name: f("name"), URL: strings.TrimSuffix(strings.TrimRight(f("url"), "/"), "/dashboard"),
				User: f("user"), Pass: r.PostFormValue("pass" + suffix), Factor: parseFactor(f("factor")), Parallel: max(parallel, 0)}
		}
		var list []panelConf
		ids := make([]int, 0, len(old))
		for id := range old {
			ids = append(ids, id)
		}
		sort.Ints(ids)
		for _, id := range ids {
			suffix := strconv.Itoa(id)
			if id != 1 && r.PostFormValue("remove"+suffix) == "1" {
				continue
			}
			p := read(suffix)
			p.ID = id
			if p.Pass == "" {
				p.Pass = old[id].Pass // empty password field = keep
			}
			list = append(list, p)
		}
		if n := read("_new"); n.URL != "" {
			n.ID = nextID
			list = append(list, n)
		}
		for i, p := range list {
			if !validPanelURL(p.URL) || p.User == "" || p.Pass == "" {
				http.Error(w, fmt.Sprintf("%s: address (http/https), username and password are required", p.label()), http.StatusBadRequest)
				return
			}
			if o, ok := old[p.ID]; !ok || o.URL != p.URL || o.User != p.User || o.Pass != p.Pass {
				ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
				err := syncer.NewPanelClient(p.URL, p.User, p.Pass).Login(ctx)
				cancel()
				if err != nil {
					http.Error(w, fmt.Sprintf("%s: login failed, nothing saved: %v", p.label(), err), http.StatusBadRequest)
					return
				}
			}
			list[i] = p
		}
		if err := savePanels(m.envPath, list); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		m.pool.set(list)
		m.logf("panels saved: %d panels", len(list))
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})
}

var panelsTemplate = template.Must(template.New("panels").Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>pgsync · PasarGuard panels</title>
<style>body{font:14px system-ui,sans-serif;max-width:1100px;margin:30px auto;padding:0 20px}
table{width:100%;border-collapse:collapse}th,td{padding:6px 6px;border-bottom:1px solid #eee;text-align:left;vertical-align:top}
input{font:inherit;padding:4px;width:100%;box-sizing:border-box}input[type=checkbox]{width:auto}.f{width:70px}button{font:inherit;padding:6px 14px}</style>
</head><body>
<h2>PasarGuard panels</h2>
<p>Every Rebecca user is created and kept in sync on every panel below. Each panel's usage is added to the Rebecca user and its admin
multiplied by the panel's factor (1 = normal, 2 = counted twice). Changed login details are tested before saving; leave the password empty to keep it.
Removing a panel stops syncing it; its users stay on that panel.
Parallel = requests sent to the panel at the same time (0 = default); use 1 for a slow or reseller panel. At most 50 new users are created per panel per cycle, so a new panel fills up over several cycles.</p>
<form method="post" action="/panels">
<table><tr><th>#</th><th>Name</th><th>Address</th><th>Admin username</th><th>Admin password</th><th>Factor</th><th>Parallel</th><th>Remove</th></tr>
{{range .}}<tr><td>{{.ID}}</td>
<td><input name="name{{.ID}}" value="{{.Name}}" placeholder="Panel {{.ID}}"></td>
<td><input name="url{{.ID}}" type="url" value="{{.URL}}" required></td>
<td><input name="user{{.ID}}" value="{{.User}}" required></td>
<td><input name="pass{{.ID}}" type="password" placeholder="(unchanged)" autocomplete="new-password"></td>
<td><input class="f" name="factor{{.ID}}" type="number" step="0.01" min="0.01" value="{{.Factor}}"></td>
<td><input class="f" name="parallel{{.ID}}" type="number" min="0" value="{{.Parallel}}" title="0 = default"></td>
<td>{{if ne .ID 1}}<input type="checkbox" name="remove{{.ID}}" value="1">{{end}}</td></tr>
{{end}}
<tr><td>new</td>
<td><input name="name_new" placeholder="name"></td>
<td><input name="url_new" type="url" placeholder="https://panel.example"></td>
<td><input name="user_new"></td>
<td><input name="pass_new" type="password" autocomplete="new-password"></td>
<td><input class="f" name="factor_new" type="number" step="0.01" min="0.01" value="1"></td>
<td><input class="f" name="parallel_new" type="number" min="0" value="0"></td><td></td></tr>
</table>
<p><button type="submit">Save</button> &nbsp;<a href="/">back</a></p>
</form>
</body></html>`))
