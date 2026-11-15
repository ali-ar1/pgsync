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
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ali-ar1/pgsync/syncer"
)

// Each subscription monitor fetches one subscription every subEvery and counts,
// per subWindow, how often each config's host (the Host header, else the
// address) appeared. Closed windows are kept (newest last) in a JSON file next
// to the settings file. PasarGuard caches a rendered subscription for 15s, so
// fetching faster only repeats the same random pick.
const (
	subEvery    = 15 * time.Second
	subWindow   = 15 * time.Minute
	keepWindows = 200 // about two days
	maxSubBody  = 5 << 20
	showHosts   = 8 // hosts listed per config in the panel
)

type subConfig struct{ Host, Name string }

type hostStat struct {
	Host  string
	Count int
}

// configStat is one config (by name) and the hosts it used, most used first.
type configStat struct {
	Name  string
	Count int
	Hosts []hostStat // at most showHosts
	More  int        // further hosts not listed
}

// subWindowView is one 15-minute window, ready to show.
type subWindowView struct {
	Start, End  time.Time
	Sub         string // masked subscription address
	Fetches     int
	Failed      int
	MinConfigs  int
	MaxConfigs  int
	LastConfigs int
	LastErr     string `json:",omitempty"`
	HostCount   int    // distinct hosts
	Configs     []configStat
}

// subKeys are the settings keys of the subscription slots shown in the panel.
var subKeys = []string{keySubURL, keySubURL2, keySubURL3}

// envMu serialises read-modify-write of the settings file.
var envMu sync.Mutex

type subWatch struct {
	mu       sync.Mutex
	slot     int // 1-based
	key      string
	envPath  string
	histPath string
	url      string
	cur      subWindowView
	configs  map[string]map[string]*hostStat // name -> lower(host) -> stat
	history  []subWindowView
	client   *http.Client
}

func newSubWatch(envPath string, slot int, subURL string, now time.Time) *subWatch {
	hist := "sub_history.json"
	if slot > 1 {
		hist = fmt.Sprintf("sub_history_%d.json", slot)
	}
	w := &subWatch{slot: slot, key: subKeys[slot-1], envPath: envPath, histPath: filepath.Join(filepath.Dir(envPath), hist),
		url: subURL, client: &http.Client{Timeout: 10 * time.Second}}
	if data, err := os.ReadFile(w.histPath); err == nil {
		_ = json.Unmarshal(data, &w.history)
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

// startWindow must be called with mu held (or before the watch is shared).
func (w *subWatch) startWindow(now time.Time) {
	w.cur = subWindowView{Start: now, Sub: maskSub(w.url)}
	w.configs = map[string]map[string]*hostStat{}
}

func (w *subWatch) view() subWindowView {
	v := w.cur
	v.Configs = make([]configStat, 0, len(w.configs))
	distinct := map[string]bool{}
	for name, hosts := range w.configs {
		c := configStat{Name: name}
		for key, h := range hosts {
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
		if len(c.Hosts) > showHosts {
			c.More = len(c.Hosts) - showHosts
			c.Hosts = c.Hosts[:showHosts]
		}
		v.Configs = append(v.Configs, c)
	}
	sort.Slice(v.Configs, func(i, j int) bool {
		if v.Configs[i].Count != v.Configs[j].Count {
			return v.Configs[i].Count > v.Configs[j].Count
		}
		return v.Configs[i].Name < v.Configs[j].Name
	})
	v.HostCount = len(distinct)
	return v
}

// closeWindow archives the current window if it saw any fetch. mu held.
func (w *subWatch) closeWindow(now time.Time) {
	if w.cur.Fetches+w.cur.Failed > 0 {
		v := w.view()
		v.End = now
		w.history = append(w.history, v)
		if len(w.history) > keepWindows {
			w.history = w.history[len(w.history)-keepWindows:]
		}
		if data, err := json.Marshal(w.history); err == nil {
			_ = os.WriteFile(w.histPath, data, 0o600)
		}
	}
	w.startWindow(now)
}

// add records one fetch result.
func (w *subWatch) add(now time.Time, configs []subConfig, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if now.Sub(w.cur.Start) >= subWindow {
		w.closeWindow(now)
	}
	if err != nil {
		w.cur.Failed++
		w.cur.LastErr = err.Error()
		return
	}
	n := len(configs)
	if w.cur.Fetches == 0 || n < w.cur.MinConfigs {
		w.cur.MinConfigs = n
	}
	if n > w.cur.MaxConfigs {
		w.cur.MaxConfigs = n
	}
	w.cur.Fetches++
	w.cur.LastConfigs = n
	w.cur.LastErr = ""
	for _, c := range configs {
		hosts := w.configs[c.Name]
		if hosts == nil {
			hosts = map[string]*hostStat{}
			w.configs[c.Name] = hosts
		}
		key := strings.ToLower(c.Host)
		h := hosts[key]
		if h == nil {
			h = &hostStat{Host: c.Host}
			hosts[key] = h
		}
		h.Count++
	}
}

// setURL switches (or turns off, with "") the subscription: the running
// window is archived, a new one starts, and the address is saved.
func (w *subWatch) setURL(raw string, now time.Time) error {
	raw = strings.TrimSpace(raw)
	if raw != "" {
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return errors.New("subscription must be an http(s) address")
		}
	}
	envMu.Lock()
	v, err := syncer.ReadEnvFile(w.envPath)
	if err == nil {
		v[w.key] = raw
		err = os.WriteFile(w.envPath, []byte(syncer.FormatEnv(v, envOrder)), 0o600)
	}
	envMu.Unlock()
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if raw != w.url {
		w.closeWindow(now)
		w.url = raw
		w.cur.Sub = maskSub(raw)
	}
	return nil
}

type subSnapshot struct {
	Slot    int
	URL     string
	On      bool
	Cur     subWindowView
	EndsIn  string
	History []subWindowView // newest first
}

func (w *subWatch) snapshot(now time.Time) subSnapshot {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := subSnapshot{Slot: w.slot, URL: w.url, On: w.url != "", Cur: w.view(),
		EndsIn: (subWindow - now.Sub(w.cur.Start)).Round(time.Second).String()}
	for i := len(w.history) - 1; i >= 0; i-- {
		s.History = append(s.History, w.history[i])
	}
	return s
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

// loop fetches every subEvery until ctx ends. Errors are logged only when
// they start or stop, not every 5 seconds.
func (w *subWatch) loop(ctx context.Context, logf func(string, ...any)) {
	ticker := time.NewTicker(subEvery)
	defer ticker.Stop()
	lastErr := ""
	for {
		w.mu.Lock()
		subURL := w.url
		w.mu.Unlock()
		if subURL != "" {
			configs, err := w.fetch(ctx, subURL)
			if ctx.Err() != nil {
				return
			}
			w.add(time.Now(), configs, err)
			switch {
			case err != nil && err.Error() != lastErr:
				logf("subscription %d fetch failed: %v", w.slot, err)
				lastErr = err.Error()
			case err == nil && lastErr != "":
				logf("subscription %d fetch ok again (%d configs)", w.slot, len(configs))
				lastErr = ""
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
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
		return subConfig{Host: firstNonEmpty(vm.Host, vm.Add), Name: vm.Ps}, true
	}
	u, err := url.Parse(link)
	if err != nil || u.Hostname() == "" {
		return subConfig{}, false
	}
	return subConfig{Host: firstNonEmpty(u.Query().Get("host"), u.Hostname()), Name: u.Fragment}, true
}
