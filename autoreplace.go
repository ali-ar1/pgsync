package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Automatic replacement: each Rebecca host can be tied to a config number of
// the subscription monitor. When a full window ends, the Host values and/or
// the addresses (IPs) of that Rebecca host are compared with the ones the
// config used in the window; if a set differs at all, Rebecca's is replaced.
// Rebecca reads hosts from its database for every subscription, so no
// restart is needed.

// What a mapping replaces.
const (
	modeHost = "host" // the Host header values (default)
	modeIP   = "ip"   // the addresses
	modeBoth = "both"
)

func validMode(m string) bool { return m == modeHost || m == modeIP || m == modeBoth }

// autoTarget is the config a Rebecca host follows and what it takes from it.
type autoTarget struct {
	Panel  int // PasarGuard panel whose configs it follows (0 = 1)
	Config int // 1-based, within that panel
	Mode   string
	Names  []string // the config's names when it was saved; empty = follow the number only
}

// rebHost is one active Rebecca host (its values, in order).
type rebHost struct {
	ID     int64
	Remark string
	Hosts  []string
	Addrs  []string
}

// hostStore is the part of Rebecca's database automatic replacement uses.
type hostStore interface {
	ActiveHosts(ctx context.Context) ([]rebHost, error)
	// SetValues replaces one field: "host" or "address".
	SetValues(ctx context.Context, id int64, field string, values []string) error
}

type autoResult struct {
	HostID    int64
	Remark    string
	PanelName string
	Config    int
	Mode      string
	Status    string // ok | replaced | a problem (one part per field)
	Hosts     string // the Host values Rebecca has after the check
	Addrs     string // the addresses Rebecca has after the check
}

type autoReplace struct {
	mu        sync.Mutex
	envPath   string
	store     hostStore
	logf      func(string, ...any)
	panelName func(int) string // nil = "Panel N"
	enabled   bool
	mapping   map[int64]autoTarget // Rebecca host id -> target
	last      time.Time
	window    string // the window the last check used
	results   []autoResult
}

func newAutoReplace(envPath string, v map[string]string, store hostStore, logf func(string, ...any)) *autoReplace {
	return &autoReplace{envPath: envPath, store: store, logf: logf,
		enabled: v[keyAutoReplace] == "1", mapping: parseAutoMap(v[keyAutoMap])}
}

// parseAutoMap reads "hostID:config[:mode[:names[:panel]]],..." (names:
// URL-escaped, "|" separated); mode defaults to host, panel to 1, and bad
// pairs are skipped.
func parseAutoMap(s string) map[int64]autoTarget {
	out := map[int64]autoTarget{}
	for _, pair := range strings.Split(s, ",") {
		parts := strings.Split(strings.TrimSpace(pair), ":")
		if len(parts) < 2 || len(parts) > 5 {
			continue
		}
		hostID, err1 := strconv.ParseInt(parts[0], 10, 64)
		config, err2 := strconv.Atoi(parts[1])
		mode := modeHost
		if len(parts) >= 3 {
			mode = parts[2]
		}
		var names []string
		if len(parts) >= 4 && parts[3] != "" {
			for _, n := range strings.Split(parts[3], "|") {
				if name, err := url.QueryUnescape(n); err == nil && name != "" {
					names = append(names, name)
				}
			}
		}
		panel := 1
		if len(parts) == 5 {
			if p, err := strconv.Atoi(parts[4]); err == nil && p > 0 {
				panel = p
			}
		}
		if err1 == nil && err2 == nil && hostID > 0 && config > 0 && validMode(mode) {
			out[hostID] = autoTarget{Panel: panel, Config: config, Mode: mode, Names: names}
		}
	}
	return out
}

func formatAutoMap(m map[int64]autoTarget) string {
	ids := make([]int64, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	pairs := make([]string, len(ids))
	for i, id := range ids {
		t := m[id]
		escaped := make([]string, len(t.Names))
		for j, n := range t.Names {
			escaped[j] = url.QueryEscape(n)
		}
		pairs[i] = fmt.Sprintf("%d:%d:%s:%s:%d", id, t.Config, t.Mode, strings.Join(escaped, "|"), max(t.Panel, 1))
	}
	return strings.Join(pairs, ",")
}

// set saves the switch and the mapping.
func (a *autoReplace) set(enabled bool, mapping map[int64]autoTarget) error {
	on := ""
	if enabled {
		on = "1"
	}
	if err := updateEnv(a.envPath, map[string]string{keyAutoReplace: on, keyAutoMap: formatAutoMap(mapping)}); err != nil {
		return err
	}
	a.mu.Lock()
	a.enabled, a.mapping = enabled, mapping
	a.mu.Unlock()
	return nil
}

func sameHostSet(a, b []string) bool {
	set := map[string]bool{}
	for _, h := range a {
		set[strings.ToLower(h)] = true
	}
	other := map[string]bool{}
	for _, h := range b {
		if !set[strings.ToLower(h)] {
			return false
		}
		other[strings.ToLower(h)] = true
	}
	return len(other) == len(set)
}

// followNames finds the config a mapping now points to: its saved number if
// that config still carries one of the saved names, otherwise the config
// that does. ok is false when no config carries any of the names.
func followNames(t autoTarget, configs []configStat) (index int, ok bool) {
	if len(t.Names) == 0 {
		return t.Config, true
	}
	has := func(c configStat) bool {
		for _, n := range c.Names {
			if slices.Contains(t.Names, n) {
				return true
			}
		}
		return false
	}
	panel := max(t.Panel, 1)
	for _, c := range configs {
		if max(c.Panel, 1) == panel && c.Index == t.Config && has(c) {
			return t.Config, true
		}
	}
	for _, c := range configs {
		if max(c.Panel, 1) == panel && has(c) {
			return c.Index, true
		}
	}
	return 0, false
}

func splitList(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, ",")
}

// apply checks every mapped Rebecca host against the window that just ended.
func (a *autoReplace) apply(ctx context.Context, w subWindowView) {
	a.mu.Lock()
	enabled, mapping, prev := a.enabled, a.mapping, a.results
	a.mu.Unlock()
	if !enabled || len(mapping) == 0 {
		return
	}
	configs := map[int]configStat{}
	fetched := map[int]bool{} // panels whose subscription answered in this window
	for _, c := range w.Configs {
		configs[cfgKey(c.Panel, c.Index)] = c
		fetched[max(c.Panel, 1)] = true
	}
	moved := map[int64]int{} // host id -> new config number
	var results []autoResult
	hosts, err := a.store.ActiveHosts(ctx)
	if err != nil {
		a.logf("automatic replacement: read rebecca hosts failed: %v", err)
		results = append(results, autoResult{Status: "error reading Rebecca hosts: " + err.Error()})
	}
	byID := map[int64]rebHost{}
	for _, h := range hosts {
		byID[h.ID] = h
	}
	ids := make([]int64, 0, len(mapping))
	for id := range mapping {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		if err != nil {
			break
		}
		target := mapping[id]
		h, found := byID[id]
		r := autoResult{HostID: id, Remark: h.Remark, PanelName: a.nameOf(target.Panel), Config: target.Config, Mode: target.Mode,
			Hosts: strings.Join(h.Hosts, ","), Addrs: strings.Join(h.Addrs, ",")}
		if !found {
			r.Status = "host not found or disabled in Rebecca"
			results = append(results, r)
			continue
		}
		if !fetched[max(target.Panel, 1)] {
			// A slow or hourly subscription gave nothing yet: change nothing, keep its last result.
			r.Status = "subscription of this panel not fetched in this window; left unchanged"
			for _, p := range prev {
				if p.HostID == id {
					r = p
				}
			}
			results = append(results, r)
			continue
		}
		var parts []string
		index, ok := followNames(target, w.Configs)
		if !ok {
			// Every name changed: do nothing rather than guess.
			r.Status = fmt.Sprintf("names of config #%d not found in this window; left unchanged", target.Config)
			results = append(results, r)
			continue
		}
		if index != target.Config {
			parts = append(parts, fmt.Sprintf("followed its name from #%d to #%d", target.Config, index))
			moved[id] = index
			target.Config = index
			r.Config = index
		}
		check := func(label, field string, have, want []string, after *string) {
			switch {
			case len(want) == 0:
				// Never empty a Rebecca host because the subscription gave nothing.
				parts = append(parts, fmt.Sprintf("%s: config #%d had none in this window; left unchanged", label, target.Config))
			case sameHostSet(have, want):
				parts = append(parts, label+": ok")
			default:
				if setErr := a.store.SetValues(ctx, id, field, want); setErr != nil {
					parts = append(parts, label+": error: "+setErr.Error())
					a.logf("automatic replacement: host %d (%s) %s update failed: %v", id, h.Remark, label, setErr)
					return
				}
				parts = append(parts, label+": replaced") // shown in the results table; the log only gets errors
				*after = strings.Join(want, ",")
			}
		}
		c := configs[cfgKey(target.Panel, target.Config)]
		if target.Mode == modeHost || target.Mode == modeBoth {
			check("host", "host", h.Hosts, splitList(c.Copy), &r.Hosts)
		}
		if target.Mode == modeIP || target.Mode == modeBoth {
			check("ip", "address", h.Addrs, splitList(c.Addrs), &r.Addrs)
		}
		r.Status = strings.Join(parts, " · ")
		results = append(results, r)
	}
	a.mu.Lock()
	a.last, a.results = time.Now(), results
	a.window = w.Start.Format("2006-01-02 15:04:05") + " → " + w.End.Format("15:04:05")
	var save string
	if len(moved) > 0 {
		next := make(map[int64]autoTarget, len(a.mapping)) // copy: readers hold the old map
		for id, t := range a.mapping {
			if n, ok := moved[id]; ok {
				t.Config = n
			}
			next[id] = t
		}
		a.mapping = next
		save = formatAutoMap(next)
	}
	a.mu.Unlock()
	if save != "" {
		if err := updateEnv(a.envPath, map[string]string{keyAutoMap: save}); err != nil {
			a.logf("automatic replacement: save followed config numbers failed: %v", err)
		}
	}
}

func (a *autoReplace) nameOf(panel int) string {
	if a.panelName != nil {
		return a.panelName(max(panel, 1))
	}
	return fmt.Sprintf("Panel %d", max(panel, 1))
}

type autoView struct {
	Enabled bool
	Mapped  int
	Last    time.Time
	Window  string
	Results []autoResult
}

func (a *autoReplace) snapshot() autoView {
	a.mu.Lock()
	defer a.mu.Unlock()
	return autoView{Enabled: a.enabled, Mapped: len(a.mapping), Last: a.last, Window: a.window,
		Results: append([]autoResult(nil), a.results...)}
}

// rebeccaHosts reads and writes Rebecca's hosts table.
type rebeccaHosts struct {
	db        *sql.DB
	noOptions bool // older Rebecca without the *_options columns
}

func (r *rebeccaHosts) ActiveHosts(ctx context.Context) ([]rebHost, error) {
	query := "SELECT id, remark, COALESCE(host, ''), host_options, COALESCE(address, ''), address_options FROM hosts WHERE COALESCE(is_disabled, 0) = 0 ORDER BY sort, id"
	if r.noOptions {
		query = "SELECT id, remark, COALESCE(host, ''), NULL, COALESCE(address, ''), NULL FROM hosts WHERE COALESCE(is_disabled, 0) = 0 ORDER BY id"
	}
	rows, err := r.db.QueryContext(ctx, query)
	if err != nil && !r.noOptions && strings.Contains(err.Error(), "Error 1054") { // unknown column
		r.noOptions = true
		return r.ActiveHosts(ctx)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []rebHost
	for rows.Next() {
		var h rebHost
		var host, addr string
		var hostOptions, addrOptions sql.NullString
		if err := rows.Scan(&h.ID, &h.Remark, &host, &hostOptions, &addr, &addrOptions); err != nil {
			return nil, err
		}
		h.Hosts = withOptions(host, hostOptions)
		h.Addrs = withOptions(addr, addrOptions)
		out = append(out, h)
	}
	return out, rows.Err()
}

// withOptions is the value list plus its JSON rotation options, the choices
// Rebecca picks from.
func withOptions(value string, options sql.NullString) []string {
	out := splitHosts(value)
	if options.Valid && options.String != "" {
		var extra []string
		if json.Unmarshal([]byte(options.String), &extra) == nil {
			for _, e := range extra {
				out = append(out, splitHosts(e)...)
			}
		}
	}
	return out
}

// SetValues stores every value in the field as one comma list and clears its
// *_options, the way Rebecca's own panel saves them, then reads the row back
// to confirm the change stuck.
func (r *rebeccaHosts) SetValues(ctx context.Context, id int64, field string, values []string) error {
	if field != "host" && field != "address" { // the name goes into SQL
		return fmt.Errorf("unknown field %q", field)
	}
	list := strings.Join(values, ",")
	query := "UPDATE hosts SET " + field + " = ?, " + field + "_options = NULL WHERE id = ?"
	if r.noOptions {
		query = "UPDATE hosts SET " + field + " = ? WHERE id = ?"
	}
	if _, err := r.db.ExecContext(ctx, query, list, id); err != nil {
		return err
	}
	var stored string
	if err := r.db.QueryRowContext(ctx, "SELECT COALESCE("+field+", '') FROM hosts WHERE id = ?", id).Scan(&stored); err != nil {
		return fmt.Errorf("read back: %w", err)
	}
	if !sameHostSet(splitHosts(stored), values) {
		return fmt.Errorf("write did not stick: Rebecca has %q", stored)
	}
	return nil
}

func splitHosts(s string) []string {
	var out []string
	for _, part := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == '\n' || r == '\r' }) {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
