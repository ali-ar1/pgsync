package main

import (
	"context"
	"fmt"
	"html/template"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/ali-ar1/pgsync/syncer"
)

// PasarGuard cleanup: delete PasarGuard users that belong to no current
// Rebecca user. A scan only counts; deleting needs a recent scan and an
// explicit confirmation, and deletes only users that were in the scan and
// are still unowned when it runs.

const (
	cleanupScanValid = 15 * time.Minute
	cleanupBatch     = 200
	cleanupShow      = 300 // usernames listed on the page
)

type cleanupState struct {
	mu        sync.Mutex
	panelID   int // the panel scanned
	scanning  bool
	deleting  bool
	scannedAt time.Time
	scanErr   string
	rebecca   int
	panel     int
	orphans   []syncer.PanelUser
	deleted   int
	failed    int
	lastRun   string // summary of the last delete
}

type cleanupPage struct {
	Panels             []panelConf
	PanelID            int
	PanelName          string
	Scanning, Deleting bool
	ScannedAt          time.Time
	Fresh              bool
	ScanErr            string
	Rebecca, Panel     int
	Total              int
	ByStatus           []statusCount
	Sample             []syncer.PanelUser
	More               int
	Deleted, Failed    int
	LastRun            string
}

type statusCount struct {
	Status string
	Count  int
}

func (c *cleanupState) page() cleanupPage {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := cleanupPage{PanelID: c.panelID, Scanning: c.scanning, Deleting: c.deleting, ScannedAt: c.scannedAt, ScanErr: c.scanErr,
		Rebecca: c.rebecca, Panel: c.panel, Total: len(c.orphans), Deleted: c.deleted, Failed: c.failed, LastRun: c.lastRun,
		Fresh: !c.scannedAt.IsZero() && time.Since(c.scannedAt) < cleanupScanValid}
	counts := map[string]int{}
	for _, u := range c.orphans {
		counts[u.Status]++
	}
	for status, n := range counts {
		p.ByStatus = append(p.ByStatus, statusCount{status, n})
	}
	sort.Slice(p.ByStatus, func(i, j int) bool { return p.ByStatus[i].Count > p.ByStatus[j].Count })
	p.Sample = c.orphans
	if len(p.Sample) > cleanupShow {
		p.More = len(p.Sample) - cleanupShow
		p.Sample = p.Sample[:cleanupShow]
	}
	return p
}

func (m *monitor) cleanupScan(panelID int) {
	c := &m.cleanup
	c.mu.Lock()
	if c.scanning || c.deleting {
		c.mu.Unlock()
		return
	}
	c.scanning, c.scanErr, c.panelID, c.orphans, c.scannedAt = true, "", panelID, nil, time.Time{}
	c.mu.Unlock()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		engine := m.pool.engine(ctx, panelID)
		if engine == nil {
			c.mu.Lock()
			c.scanning, c.scanErr = false, "unknown panel"
			c.mu.Unlock()
			return
		}
		orphans, rb, panel, err := engine.PanelOrphans(ctx)
		c.mu.Lock()
		defer c.mu.Unlock()
		c.scanning = false
		if err != nil {
			c.scanErr, c.orphans, c.scannedAt = err.Error(), nil, time.Time{}
			return
		}
		c.orphans, c.rebecca, c.panel, c.scannedAt = orphans, rb, panel, time.Now()
	}()
}

// cleanupDelete deletes the scanned users that are still unowned now.
func (m *monitor) cleanupDelete() {
	c := &m.cleanup
	c.mu.Lock()
	if c.scanning || c.deleting || c.scannedAt.IsZero() || time.Since(c.scannedAt) >= cleanupScanValid {
		c.mu.Unlock()
		return
	}
	scanned := map[int64]bool{}
	for _, u := range c.orphans {
		scanned[u.ID] = true
	}
	panelID := c.panelID
	c.deleting, c.deleted, c.failed = true, 0, 0
	c.mu.Unlock()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
		defer cancel()
		m.syncMu.Lock() // no sync cycle while deleting
		defer m.syncMu.Unlock()
		finish := func(summary string) {
			c.mu.Lock()
			c.deleting, c.lastRun = false, time.Now().Format("2006-01-02 15:04:05")+" · "+summary
			c.orphans, c.scannedAt = nil, time.Time{}
			c.mu.Unlock()
		}
		engine := m.pool.engine(ctx, panelID)
		if engine == nil {
			finish("panel no longer configured, nothing deleted")
			return
		}
		now, _, _, err := engine.PanelOrphans(ctx)
		if err != nil {
			m.logf("cleanup: re-check failed, nothing deleted: %v", err)
			finish("re-check failed, nothing deleted: " + err.Error())
			return
		}
		var targets []syncer.PanelUser
		for _, u := range now {
			if scanned[u.ID] {
				targets = append(targets, u)
			}
		}
		for start := 0; start < len(targets); start += cleanupBatch {
			batch := targets[start:min(start+cleanupBatch, len(targets))]
			err := engine.Panel.DeleteUsers(ctx, batch)
			c.mu.Lock()
			if err != nil {
				c.failed += len(batch)
			} else {
				c.deleted += len(batch)
			}
			c.mu.Unlock()
			if err != nil {
				m.logf("cleanup: deleting %d PasarGuard users failed: %v", len(batch), err)
			}
		}
		c.mu.Lock()
		deleted, failed := c.deleted, c.failed
		c.mu.Unlock()
		m.logf("cleanup: deleted %d users not in Rebecca from %s (%d failed)", deleted, m.pool.name(panelID), failed)
		finish(fmt.Sprintf("%d deleted, %d failed", deleted, failed))
	}()
}

func (m *monitor) cleanupHandlers(mux *http.ServeMux) {
	mux.HandleFunc("GET /cleanup", func(w http.ResponseWriter, r *http.Request) {
		if m.pool == nil {
			http.Error(w, "cleanup is not available", http.StatusServiceUnavailable)
			return
		}
		p := m.cleanup.page()
		p.Panels = m.pool.list()
		if p.PanelID == 0 {
			p.PanelID = 1
		}
		p.PanelName = m.pool.name(p.PanelID)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_ = cleanupTemplate.Execute(w, p)
	})
	mux.HandleFunc("POST /cleanup/scan", func(w http.ResponseWriter, r *http.Request) {
		if !sameOrigin(w, r) || m.pool == nil {
			return
		}
		id, err := strconv.Atoi(r.PostFormValue("panel"))
		if err != nil || id < 1 {
			id = 1
		}
		m.cleanupScan(id)
		http.Redirect(w, r, "/cleanup", http.StatusSeeOther)
	})
	mux.HandleFunc("POST /cleanup/delete", func(w http.ResponseWriter, r *http.Request) {
		if !sameOrigin(w, r) || m.pool == nil {
			return
		}
		if r.PostFormValue("confirm") != "yes" {
			http.Error(w, "tick the confirmation box to delete", http.StatusBadRequest)
			return
		}
		m.cleanupDelete()
		http.Redirect(w, r, "/cleanup", http.StatusSeeOther)
	})
}

var cleanupTemplate = template.Must(template.New("cleanup").Funcs(template.FuncMap{
	"clock": func(t time.Time) string { return t.Format("2006-01-02 15:04:05") },
}).Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
{{if or .Scanning .Deleting}}<meta http-equiv="refresh" content="3">{{end}}
<title>pgsync · PasarGuard cleanup</title>
<style>body{font:14px system-ui,sans-serif;max-width:1000px;margin:30px auto;padding:0 20px}
table{border-collapse:collapse}th,td{padding:4px 10px;border-bottom:1px solid #eee;text-align:left}
button{font:inherit;padding:6px 14px;cursor:pointer}.bad{color:#c62828}.danger{background:#c62828;color:#fff;border:0;border-radius:4px}
.names{columns:4 180px;font-size:12px;font-family:ui-monospace,monospace}</style>
</head><body>
<h2>PasarGuard cleanup</h2>
<p>Finds PasarGuard users that belong to no Rebecca user (deleted from Rebecca, or never in it) and deletes them from PasarGuard.
A user is kept if pgsync's saved state ties it to a Rebecca user, if its name is one of a Rebecca user's names (name, a…a, …_r&lt;id&gt;), or if it has a Rebecca user's UUID. Rebecca is never changed.
<b>Deleting cannot be undone.</b></p>
<p><a href="/">back</a></p>

{{if .LastRun}}<p><b>Last delete:</b> {{.LastRun}}</p>{{end}}

{{if .Deleting}}<p><b>Deleting…</b> {{.Deleted}} deleted, <span class="bad">{{.Failed}} failed</span> so far. Sync cycles wait until this finishes.</p>
{{else if .Scanning}}<p><b>Scanning…</b> reading every Rebecca and PasarGuard user (can take a minute).</p>
{{else}}
<form method="post" action="/cleanup/scan">Panel: <select name="panel">{{range .Panels}}<option value="{{.ID}}"{{if eq .ID $.PanelID}} selected{{end}}>{{.ID}} · {{if .Name}}{{.Name}}{{else}}{{.URL}}{{end}}</option>{{end}}</select>
<button type="submit">Scan (nothing is deleted)</button></form>
{{if .ScanErr}}<p class="bad"><b>Scan failed:</b> {{.ScanErr}}</p>{{end}}
{{if .Fresh}}
<h3>Scan of {{.PanelName}} · {{clock .ScannedAt}}</h3>
<p>Rebecca users (not deleted): <b>{{.Rebecca}}</b> · PasarGuard users: <b>{{.Panel}}</b> · <b class="bad">not in Rebecca: {{.Total}}</b></p>
{{if .ByStatus}}<table><tr><th>PasarGuard status</th><th>Users to delete</th></tr>
{{range .ByStatus}}<tr><td>{{if .Status}}{{.Status}}{{else}}(none){{end}}</td><td>{{.Count}}</td></tr>{{end}}</table>{{end}}
{{if .Total}}
<form method="post" action="/cleanup/delete" style="margin:16px 0">
<label><input type="checkbox" name="confirm" value="yes" required> I checked the list; delete these {{.Total}} users from PasarGuard</label><br><br>
<button type="submit" class="danger">Delete {{.Total}} users from {{.PanelName}}</button>
</form>
<p><small>At delete time the list is checked again; a user that got a Rebecca owner since the scan is kept. The scan is valid for 15 minutes.</small></p>
<h3>Users that would be deleted</h3>
<div class="names">{{range .Sample}}<div>{{.Username}}{{if .Status}} <small>({{.Status}})</small>{{end}}</div>{{end}}</div>
{{if .More}}<p>… and {{.More}} more</p>{{end}}
{{else}}<p>Nothing to delete.</p>{{end}}
{{end}}
{{end}}
</body></html>`))
