package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ali-ar1/pgsync/syncer"
)

// The subscription monitor fetches up to subSlots subscriptions (each on its
// own interval, see subInterval) and counts, per subWindow, how often each config used each host (the Host
// header, else the address). A config is its position in the subscription:
// config 1 of every subscription is one row, whatever each one names it
// (names carry per-user text such as the remaining volume).
// Closed windows are kept in a JSON file.
const (
	subSlots    = 4
	subEvery    = 20 * time.Second // subscription 1; each next one subStep later
	subStep     = 10 * time.Second
	subWindow   = 7 * time.Minute
	keepWindows = 50 // about 6 hours; the oldest is dropped when the 51st closes
	maxSubBody  = 5 << 20
	showHosts   = 40 // hosts listed per config in the panel
)

// subKeys are the settings keys of the subscription slots; subPanelKeys
// hold the PasarGuard panel each one belongs to.
var subKeys = [subSlots]string{keySubURL, keySubURL2, keySubURL3, keySubURL4}
var subPanelKeys = [subSlots]string{"SUB_PANEL_1", "SUB_PANEL_2", "SUB_PANEL_3", "SUB_PANEL_4"}

// subEveryKeys hold the minutes between fetches of each slot; empty = subInterval.
var subEveryKeys = [subSlots]string{"SUB_EVERY_1", "SUB_EVERY_2", "SUB_EVERY_3", "SUB_EVERY_4"}

// Configs are numbered per panel: the subscriptions of one panel share
// numbers, another panel has its own. cfgKey packs both into one map key.
const panelKey = 1_000_000

func cfgKey(panel, index int) int { return max(panel, 1)*panelKey + index }

// envMu serialises read-modify-write of the settings file.
var envMu sync.Mutex

type subConfig struct{ Host, Name, Addr string } // Addr: the address (IP) the link connects to

type hostStat struct {
	Host  string
	Count int
}

// configStat is one config position and the hosts it used, most used first.
type configStat struct {
	Panel     int      // PasarGuard panel id
	PanelName string   // as shown
	Index     int      // 1-based position in that panel's subscriptions
	Names     []string // latest name in each subscription, duplicates dropped
	Count     int
	Hosts     []hostStat // at most showHosts
	More      int        // further hosts not listed
	Copy      string     // every host, most used first, comma separated (copy button)
	Addrs     string     // every address (IP), most used first, comma separated
}

// subSource is one subscription's fetch results within a window.
type subSource struct {
	Sub         string // masked address, "" = slot off
	Panel       int
	PanelName   string
	Fetches     int
	Failed      int
	MinConfigs  int
	MaxConfigs  int
	LastConfigs int
	LastErr     string `json:",omitempty"`
}

// subWindowView is one 7-minute window, ready to show.
type subWindowView struct {
	Start, End time.Time
	Sources    [subSlots]subSource
	HostCount  int // distinct hosts
	Configs    []configStat
}

// configAgg is the running count of one config position.
type configAgg struct {
	Names [subSlots]string     // latest name per subscription
	Hosts map[string]*hostStat // lower(host) -> stat
	Addrs map[string]*hostStat // lower(address) -> stat
}

// subState is the running window, saved across restarts.
type subState struct {
	URLs    [subSlots]string
	Panels  [subSlots]int
	Cur     subWindowView
	Configs map[int]*configAgg // cfgKey(panel, 0-based position)
}

type subWatch struct {
	mu        sync.Mutex
	envPath   string
	histPath  string
	urls      [subSlots]string
	panels    [subSlots]int // panel of each slot
	every     [subSlots]int // minutes between fetches of each slot, 0 = subInterval
	cur       subWindowView
	configs   map[int]*configAgg
	history   []subWindowView // newest last
	client    *http.Client
	onClose   func(subWindowView) // called (in its own goroutine) when a full window ends
	panelName func(int) string    // display name of a panel id; nil = "Panel N"
}

func newSubWatch(envPath string, urls [subSlots]string, panels [subSlots]int, now time.Time) *subWatch {
	for i := range panels {
		panels[i] = max(panels[i], 1)
	}
	w := &subWatch{envPath: envPath, histPath: filepath.Join(filepath.Dir(envPath), "sub_windows.json"),
		urls: urls, panels: panels, client: &http.Client{Timeout: 30 * time.Second}} // some panels (resellers) are slow to render a subscription
	if data, err := os.ReadFile(w.histPath); err == nil {
		_ = json.Unmarshal(data, &w.history)
	}
	// Windows saved before configs were grouped by position have no index.
	w.history = slices.DeleteFunc(w.history, func(v subWindowView) bool {
		return len(v.Configs) > 0 && v.Configs[0].Index == 0
	})
	// Windows saved before the copy button carry no copy list: use the listed hosts.
	for _, v := range w.history {
		for i := range v.Configs {
			if c := &v.Configs[i]; c.Copy == "" {
				names := make([]string, len(c.Hosts))
				for j, h := range c.Hosts {
					names[j] = h.Host
				}
				c.Copy = strings.Join(names, ",")
			}
		}
	}
	w.startWindow(now)
	return w
}

func maskSub(raw string) string {
	u, err := url.Parse(raw)
	if raw == "" || err != nil {
		return ""
	}
	tail := u.Path
	if len(tail) > 6 {
		tail = "…" + tail[len(tail)-6:]
	}
	return u.Host + tail
}

// startWindow, view and closeWindow need mu held (or an unshared watch).
func (w *subWatch) startWindow(now time.Time) {
	w.cur = subWindowView{Start: now}
	for i, u := range w.urls {
		w.cur.Sources[i].Sub = maskSub(u)
		w.cur.Sources[i].Panel = w.panels[i]
	}
	w.configs = map[int]*configAgg{}
}

func (w *subWatch) view() subWindowView {
	v := w.cur
	v.Configs = make([]configStat, 0, len(w.configs))
	distinct := map[string]bool{}
	for i := range v.Sources {
		v.Sources[i].PanelName = w.nameOf(v.Sources[i].Panel)
	}
	for key, agg := range w.configs {
		panel := max(key/panelKey, 1)
		c := configStat{Panel: panel, PanelName: w.nameOf(panel), Index: key%panelKey + 1}
		for _, name := range agg.Names {
			if name != "" && !slices.Contains(c.Names, name) {
				c.Names = append(c.Names, name)
			}
		}
		for key, h := range agg.Hosts {
			distinct[key] = true
			c.Count += h.Count
			c.Hosts = append(c.Hosts, *h)
		}
		sort.Slice(c.Hosts, func(i, j int) bool {
			if c.Hosts[i].Count != c.Hosts[j].Count {
				return c.Hosts[i].Count > c.Hosts[j].Count
			}
			return c.Hosts[i].Host < c.Hosts[j].Host
		})
		all := make([]string, len(c.Hosts))
		for i, h := range c.Hosts {
			all[i] = h.Host
		}
		c.Copy = strings.Join(all, ",")
		c.Addrs = joinByCount(agg.Addrs)
		if len(c.Hosts) > showHosts {
			c.More = len(c.Hosts) - showHosts
			c.Hosts = c.Hosts[:showHosts]
		}
		v.Configs = append(v.Configs, c)
	}
	sort.Slice(v.Configs, func(i, j int) bool {
		if v.Configs[i].Panel != v.Configs[j].Panel {
			return v.Configs[i].Panel < v.Configs[j].Panel
		}
		return v.Configs[i].Index < v.Configs[j].Index
	})
	v.HostCount = len(distinct)
	return v
}

// closeWindow archives the current window if it saw any fetch, and returns it.
func (w *subWatch) closeWindow(now time.Time) (closed subWindowView, ok bool) {
	seen := false
	for _, s := range w.cur.Sources {
		seen = seen || s.Fetches+s.Failed > 0
	}
	if seen {
		v := w.view()
		v.End = now
		if limit := v.Start.Add(subWindow); v.End.After(limit) {
			v.End = limit // e.g. the service was stopped across the window end
		}
		w.history = append(w.history, v)
		if len(w.history) > keepWindows {
			w.history = w.history[len(w.history)-keepWindows:]
		}
		if data, err := json.Marshal(w.history); err == nil {
			_ = writeFileAtomic(w.histPath, data)
		}
		closed, ok = v, true
	}
	w.startWindow(now)
	return closed, ok
}

// add records the results of one round of fetches (nil for a slot that is off).
func (w *subWatch) add(now time.Time, results [subSlots]*fetchResult) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if now.Sub(w.cur.Start) >= subWindow {
		// Only a full window goes to onClose, not one cut short by a
		// subscription change or a restart.
		if closed, ok := w.closeWindow(now); ok && w.onClose != nil {
			go w.onClose(closed)
		}
	}
	for slot, r := range results {
		if r == nil {
			continue
		}
		src := &w.cur.Sources[slot]
		if r.err != nil {
			src.Failed++
			src.LastErr = r.err.Error()
			continue
		}
		n := len(r.configs)
		if src.Fetches == 0 || n < src.MinConfigs {
			src.MinConfigs = n
		}
		if n > src.MaxConfigs {
			src.MaxConfigs = n
		}
		src.Fetches++
		src.LastConfigs = n
		src.LastErr = ""
		for index, c := range r.configs {
			ck := cfgKey(w.panels[slot], index)
			agg := w.configs[ck]
			if agg == nil {
				agg = &configAgg{Hosts: map[string]*hostStat{}}
				w.configs[ck] = agg
			}
			agg.Names[slot] = c.Name
			key := strings.ToLower(c.Host)
			h := agg.Hosts[key]
			if h == nil {
				h = &hostStat{Host: c.Host}
				agg.Hosts[key] = h
			}
			h.Count++
			if c.Addr != "" {
				if agg.Addrs == nil { // windows saved before addresses were counted
					agg.Addrs = map[string]*hostStat{}
				}
				akey := strings.ToLower(c.Addr)
				if agg.Addrs[akey] == nil {
					agg.Addrs[akey] = &hostStat{Host: c.Addr}
				}
				agg.Addrs[akey].Count++
			}
		}
	}
}

// joinByCount lists the values, most used first, comma separated.
func joinByCount(m map[string]*hostStat) string {
	list := make([]hostStat, 0, len(m))
	for _, h := range m {
		list = append(list, *h)
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].Count != list[j].Count {
			return list[i].Count > list[j].Count
		}
		return list[i].Host < list[j].Host
	})
	out := make([]string, len(list))
	for i, h := range list {
		out[i] = h.Host
	}
	return strings.Join(out, ",")
}

func validSubURL(raw string) error {
	if raw == "" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("subscription must be an http(s) address")
	}
	return nil
}

// setURLs saves the subscriptions; if any changed, the running window is
// archived and a new one starts. It reports whether anything changed.
func (w *subWatch) setURLs(urls [subSlots]string, panels [subSlots]int, now time.Time) (bool, error) {
	for i := range urls {
		urls[i] = strings.TrimSpace(urls[i])
		panels[i] = max(panels[i], 1)
		if err := validSubURL(urls[i]); err != nil {
			return false, fmt.Errorf("subscription %d: %w", i+1, err)
		}
	}
	w.mu.Lock()
	same := urls == w.urls && panels == w.panels
	w.mu.Unlock()
	if same {
		return false, nil
	}
	set := map[string]string{}
	for i, key := range subKeys {
		set[key] = urls[i]
		set[subPanelKeys[i]] = strconv.Itoa(panels[i])
	}
	if err := updateEnv(w.envPath, set); err != nil {
		return false, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closeWindow(now)
	w.urls, w.panels = urls, panels
	w.startWindow(now)
	return true, nil
}

// setEvery saves the minutes between fetches of each slot (0 = default).
// A slot picks up a new value after its current wait.
func (w *subWatch) setEvery(every [subSlots]int) error {
	set := map[string]string{}
	for i, key := range subEveryKeys {
		if every[i] < 0 || every[i] > 24*60 {
			return fmt.Errorf("subscription %d: minutes must be 0-1440", i+1)
		}
		set[key] = ""
		if every[i] > 0 {
			set[key] = strconv.Itoa(every[i])
		}
	}
	w.mu.Lock()
	same := every == w.every
	w.mu.Unlock()
	if same {
		return nil
	}
	if err := updateEnv(w.envPath, set); err != nil {
		return err
	}
	w.mu.Lock()
	w.every = every
	w.mu.Unlock()
	return nil
}

func (w *subWatch) nameOf(panel int) string {
	if w.panelName != nil {
		return w.panelName(panel)
	}
	return fmt.Sprintf("Panel %d", panel)
}

type subSnapshot struct {
	URLs    [subSlots]string
	Panels  [subSlots]int
	Every   [subSlots]int
	On      bool
	Cur     subWindowView
	EndsIn  string
	Prev    *subWindowView
	History []subWindowView // newest first, without Prev
}

func (w *subWatch) snapshot(now time.Time) subSnapshot {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := subSnapshot{URLs: w.urls, Panels: w.panels, Every: w.every, Cur: w.view(),
		EndsIn: (subWindow - now.Sub(w.cur.Start)).Round(time.Second).String()}
	for _, u := range w.urls {
		s.On = s.On || u != ""
	}
	for i := len(w.history) - 1; i >= 0; i-- {
		s.History = append(s.History, w.history[i])
	}
	if len(s.History) > 0 {
		prev := s.History[0]
		s.Prev = &prev
		s.History = s.History[1:]
	}
	return s
}

// stateJSON and restore carry the running window across a restart.
func (w *subWatch) stateJSON() (json.RawMessage, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return json.Marshal(subState{URLs: w.urls, Panels: w.panels, Cur: w.cur, Configs: w.configs})
}

func (w *subWatch) restore(st subState, now time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if st.Configs == nil || st.Cur.Start.IsZero() {
		return
	}
	for i := range st.Panels {
		st.Panels[i] = max(st.Panels[i], 1) // saved before panels existed
	}
	configs := make(map[int]*configAgg, len(st.Configs))
	for key, agg := range st.Configs {
		if key < panelKey {
			key = cfgKey(1, key)
		}
		configs[key] = agg
	}
	urls, panels := w.urls, w.panels
	w.urls, w.panels, w.cur, w.configs = st.URLs, st.Panels, st.Cur, configs
	w.cur.Configs = nil
	if urls != st.URLs || panels != st.Panels || now.Sub(w.cur.Start) >= subWindow {
		w.closeWindow(now)
		w.urls, w.panels = urls, panels
		w.startWindow(now)
	}
}

type fetchResult struct {
	configs []subConfig
	err     error
}

func (w *subWatch) fetch(ctx context.Context, subURL string) ([]subConfig, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, subURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxSubBody))
	if err != nil {
		return nil, err
	}
	configs := parseSub(string(body))
	if len(configs) == 0 {
		return nil, errors.New("no configs in subscription")
	}
	return configs, nil
}

// loop fetches each subscription on its own interval until ctx ends.
func (w *subWatch) loop(ctx context.Context, logf func(string, ...any)) {
	var wg sync.WaitGroup
	for slot := 0; slot < subSlots; slot++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.loopSlot(ctx, slot, logf)
		}()
	}
	wg.Wait()
}

// subInterval is how often a slot is fetched: 20s, 30s, 40s, 50s, so the
// subscriptions are not fetched at the same moment.
func subInterval(slot int) time.Duration { return subEvery + time.Duration(slot)*subStep }

// nextWait is the wait after a fetch: a slot with its own minutes waits that
// long after a success, but a failure is retried at subInterval until one succeeds.
func nextWait(slot, every int, failed bool) time.Duration {
	if every > 0 && !failed {
		return time.Duration(every) * time.Minute
	}
	return subInterval(slot)
}

// loopSlot fetches one subscription. Errors are logged only when they start
// or stop, not on every fetch.
func (w *subWatch) loopSlot(ctx context.Context, slot int, logf func(string, ...any)) {
	lastErr := ""
	for {
		w.mu.Lock()
		u, every := w.urls[slot], w.every[slot]
		w.mu.Unlock()
		wait := subInterval(slot)
		if u != "" {
			r := &fetchResult{}
			r.configs, r.err = w.fetch(ctx, u)
			if ctx.Err() != nil {
				return
			}
			var results [subSlots]*fetchResult
			results[slot] = r
			w.add(time.Now(), results)
			switch {
			case r.err != nil && r.err.Error() != lastErr:
				logf("subscription %d fetch failed: %v", slot+1, r.err)
				lastErr = r.err.Error()
			case r.err == nil && lastErr != "":
				logf("subscription %d fetch ok again (%d configs)", slot+1, len(r.configs))
				lastErr = ""
			}
			wait = nextWait(slot, every, r.err != nil)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// updateEnv sets keys in the settings file, keeping every other line.
func updateEnv(path string, set map[string]string) error {
	envMu.Lock()
	defer envMu.Unlock()
	v, err := syncer.ReadEnvFile(path)
	if err != nil {
		return err
	}
	for key, value := range set {
		v[key] = value
	}
	return os.WriteFile(path, []byte(syncer.FormatEnv(v, envOrder)), 0o600)
}

func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func decodeB64(s string) (string, bool) {
	s = strings.Join(strings.Fields(s), "")
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := enc.DecodeString(s); err == nil {
			return string(b), true
		}
	}
	return "", false
}

// parseSub reads a subscription body: plain share links, one base64 block,
// or one base64 link per line.
func parseSub(body string) []subConfig {
	body = strings.TrimSpace(body)
	if !strings.Contains(body, "://") {
		if decoded, ok := decodeB64(body); ok {
			body = decoded
		}
	}
	var out []subConfig
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if !strings.Contains(line, "://") {
			decoded, ok := decodeB64(line)
			if !ok {
				continue
			}
			line = strings.TrimSpace(decoded)
		}
		if c, ok := parseLink(line); ok {
			out = append(out, c)
		}
	}
	return out
}

func parseLink(link string) (subConfig, bool) {
	if rest, ok := strings.CutPrefix(link, "vmess://"); ok {
		decoded, ok := decodeB64(rest)
		if !ok {
			return subConfig{}, false
		}
		var vm struct {
			Add  string `json:"add"`
			Host string `json:"host"`
			Ps   string `json:"ps"`
		}
		if json.Unmarshal([]byte(decoded), &vm) != nil || vm.Add == "" {
			return subConfig{}, false
		}
		return subConfig{Host: firstNonEmpty(vm.Host, vm.Add), Name: vm.Ps, Addr: vm.Add}, true
	}
	u, err := url.Parse(link)
	if err != nil || u.Hostname() == "" {
		return subConfig{}, false
	}
	return subConfig{Host: firstNonEmpty(u.Query().Get("host"), u.Hostname()), Name: u.Fragment, Addr: u.Hostname()}, true
}
