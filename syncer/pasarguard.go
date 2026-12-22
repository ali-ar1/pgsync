package syncer

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// PanelClient talks to the PasarGuard REST API.
type PanelClient struct {
	BaseURL  string
	Username string
	Password string
	HTTP     *http.Client
	PageSize int
	Parallel int // pages fetched at once once the total is known (0 or 1 = one by one)

	mu           sync.Mutex
	token        string
	legacyRoutes atomic.Bool  // panel only has username-based user routes
	noSort       atomic.Bool  // panel rejected the sort parameter
	slowPage     atomic.Int64 // smaller page size learned after a timeout (0 = PageSize)
	badPage      atomic.Int64 // smallest page size that failed (0 = none); pages grow back below it
}

// APIError is a non-2xx answer from PasarGuard.
type APIError struct {
	Method string
	Path   string
	Status int
	Body   string
}

func (e *APIError) Error() string {
	body := strings.TrimSpace(e.Body)
	if len(body) > 300 {
		body = body[:300] + "..."
	}
	return fmt.Sprintf("pasarguard %s %s: HTTP %d: %s", e.Method, e.Path, e.Status, body)
}

// NewPanelClient builds a client with sane defaults.
func NewPanelClient(baseURL, username, password string) *PanelClient {
	// HTTP/1.1 only: some resellers' gateways answer one request per HTTP/2
	// connection and leave the rest hanging. A fresh connection per request:
	// the same gateways drop idle ones silently, and a POST on a dropped
	// connection fails with EOF (Go retries only idempotent requests).
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetHTTP1(true)
	transport.DisableKeepAlives = true
	// Ask for http/1.1 by name: without ALPN such gateways answer in HTTP/2 anyway.
	transport.TLSClientConfig = &tls.Config{NextProtos: []string{"http/1.1"}}
	return &PanelClient{
		BaseURL:  strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		Username: username,
		Password: password,
		HTTP:     &http.Client{Timeout: 60 * time.Second, Transport: transport},
		PageSize: 100, // a reseller gateway asked for 100; with parallel pages that is fast enough everywhere
	}
}

// Login fetches an admin access token.
func (c *PanelClient) Login(ctx context.Context) error {
	form := url.Values{}
	form.Set("grant_type", "password")
	form.Set("username", c.Username)
	form.Set("password", c.Password)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/api/admin/token", strings.NewReader(form.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("pasarguard login: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode/100 != 2 {
		return &APIError{Method: http.MethodPost, Path: "/api/admin/token", Status: resp.StatusCode, Body: string(body)}
	}
	var out struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(body, &out); err != nil || out.AccessToken == "" {
		return fmt.Errorf("pasarguard login: no access_token in response")
	}
	c.mu.Lock()
	c.token = out.AccessToken
	c.mu.Unlock()
	return nil
}

func (c *PanelClient) currentToken() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.token
}

func (c *PanelClient) do(ctx context.Context, method, path string, payload any, out any) error {
	if c.currentToken() == "" {
		if err := c.Login(ctx); err != nil {
			return err
		}
	}
	var raw []byte
	if payload != nil {
		var err error
		if raw, err = json.Marshal(payload); err != nil {
			return err
		}
	}
	for attempt := 0; ; attempt++ {
		var body io.Reader
		if raw != nil {
			body = bytes.NewReader(raw)
		}
		req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, body)
		if err != nil {
			return err
		}
		req.Header.Set("Accept", "application/json")
		if raw != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("Authorization", "Bearer "+c.currentToken())
		resp, err := c.HTTP.Do(req)
		if err != nil {
			return fmt.Errorf("pasarguard %s %s: %w", method, path, err)
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
		resp.Body.Close()
		if readErr != nil {
			// A body cut off by the timeout is a timeout, not a short page.
			return fmt.Errorf("pasarguard %s %s: read body: %w", method, path, readErr)
		}
		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 {
			if err := c.Login(ctx); err != nil {
				return err
			}
			continue
		}
		if resp.StatusCode/100 != 2 {
			return &APIError{Method: method, Path: path, Status: resp.StatusCode, Body: string(data)}
		}
		if out != nil && len(bytes.TrimSpace(data)) > 0 {
			if err := json.Unmarshal(data, out); err != nil {
				return fmt.Errorf("pasarguard %s %s: decode: %w", method, path, err)
			}
		}
		return nil
	}
}

type panelUserJSON struct {
	ID            int64           `json:"id"`
	Username      string          `json:"username"`
	Status        string          `json:"status"`
	UsedTraffic   json.Number     `json:"used_traffic"`
	DataLimit     json.Number     `json:"data_limit"`
	Expire        json.RawMessage `json:"expire"`
	ProxySettings *struct {
		Vless *struct {
			ID string `json:"id"`
		} `json:"vless"`
	} `json:"proxy_settings"`
	GroupIDs []int64 `json:"group_ids"`
}

func (u panelUserJSON) toPanelUser() PanelUser {
	out := PanelUser{
		ID:          u.ID,
		Username:    u.Username,
		Status:      strings.ToLower(u.Status),
		UsedTraffic: numberToInt64(u.UsedTraffic),
		DataLimit:   numberToInt64(u.DataLimit),
		Expire:      parseExpire(u.Expire),
		GroupIDs:    u.GroupIDs,
	}
	if u.ProxySettings != nil && u.ProxySettings.Vless != nil {
		out.VlessID = u.ProxySettings.Vless.ID
	}
	return out
}

func numberToInt64(n json.Number) int64 {
	if n == "" {
		return 0
	}
	if v, err := n.Int64(); err == nil {
		return v
	}
	if f, err := n.Float64(); err == nil {
		return int64(f)
	}
	return 0
}

// parseExpire accepts null, unix seconds, or an ISO datetime (assumed UTC
// when it has no zone) and returns unix seconds (0 = never).
func parseExpire(raw json.RawMessage) int64 {
	text := strings.TrimSpace(string(raw))
	if text == "" || text == "null" {
		return 0
	}
	if strings.HasPrefix(text, "\"") {
		var s string
		if json.Unmarshal(raw, &s) != nil {
			return 0
		}
		s = strings.TrimSpace(s)
		if s == "" {
			return 0
		}
		if v, err := strconv.ParseInt(s, 10, 64); err == nil {
			return v
		}
		for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05.999999999", "2006-01-02T15:04:05", "2006-01-02 15:04:05"} {
			if t, err := time.Parse(layout, s); err == nil {
				return t.Unix()
			}
		}
		return 0
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil || f <= 0 {
		return 0
	}
	if f > 1e12 { // milliseconds
		f /= 1000
	}
	return int64(f)
}

func formatExpire(unix int64) any {
	if unix <= 0 {
		return 0
	}
	return time.Unix(unix, 0).UTC().Format("2006-01-02T15:04:05Z")
}

// minPage is the smallest page ListUsers shrinks to on timeouts.
const minPage = 5

// ListUsers pages through every PasarGuard user.
func (c *PanelClient) ListUsers(ctx context.Context) ([]PanelUser, error) {
	pageSize := c.PageSize
	if pageSize <= 0 {
		pageSize = 100
	}
	if learned := int(c.slowPage.Load()); learned > 0 {
		pageSize = learned
	}
	var all []PanelUser
	seen := map[int64]bool{}
	for offset := 0; ; {
		var page struct {
			Users []panelUserJSON `json:"users"`
			Total int             `json:"total"`
		}
		// Without a sort PasarGuard pages in no fixed order, so pages overlap
		// and some users are never listed (their create then fails with 409).
		// created_at ascending (id breaks ties) keeps new users on the last page.
		path := fmt.Sprintf("/api/users?offset=%d&limit=%d", offset, pageSize)
		sorted := !c.noSort.Load()
		query := path
		if sorted {
			query += "&sort=created_at"
		}
		err := c.getPage(ctx, query, &page)
		timedOut := func(err error) bool {
			var netErr net.Error
			return errors.As(err, &netErr) && netErr.Timeout() && ctx.Err() == nil && !transient(err)
		}
		var apiErr *APIError
		rejected := errors.As(err, &apiErr) && (apiErr.Status == http.StatusBadRequest || apiErr.Status == http.StatusUnprocessableEntity)
		if err != nil && sorted && offset == 0 && (rejected || timedOut(err)) {
			// Older panels reject the sort parameter; some resellers' gateways
			// never answer a request with a parameter they don't know.
			c.noSort.Store(true)
			wasTimeout := timedOut(err)
			err = c.getPage(ctx, path, &page)
			if wasTimeout && timedOut(err) {
				c.noSort.Store(false) // just slow, not the sort: keep sorting
			}
		}
		tooBig := timedOut(err) || (errors.As(err, &apiErr) && apiErr.Status == http.StatusUnprocessableEntity)
		if err != nil && tooBig && pageSize > minPage {
			// The panel can't (or won't) build a page this big: retry it smaller.
			if bad := c.badPage.Load(); bad == 0 || int64(pageSize) < bad {
				c.badPage.Store(int64(pageSize))
			}
			pageSize = max(pageSize/2, minPage)
			c.slowPage.Store(int64(pageSize))
			continue // same offset, smaller page
		}
		if err != nil {
			return nil, err
		}
		for _, u := range page.Users {
			pu := u.toPanelUser()
			if !seen[pu.ID] {
				seen[pu.ID] = true
				all = append(all, pu)
			}
		}
		end := len(page.Users) < pageSize // a short page is the last one, unless the total says more (a panel capping its pages)
		if page.Total > 0 {
			end = offset+len(page.Users) >= page.Total
		}
		if end || len(page.Users) == 0 {
			return all, nil
		}
		if offset == 0 && page.Total > 0 && c.Parallel > 1 {
			// A slow panel with small pages: thousands of pages one by one take
			// longer than a cycle. Fetch the rest at once, page size as it is now.
			return c.listRest(ctx, all, seen, len(page.Users), pageSize, page.Total)
		}
		offset += len(page.Users)
		// A page that failed once (a slow moment) must not keep a panel on
		// tiny pages for good: grow again, staying below the size that failed.
		if grown := pageSize * 2; grown <= max(c.PageSize, minPage) && (c.badPage.Load() == 0 || int64(grown) < c.badPage.Load()) {
			pageSize = grown
			c.slowPage.Store(int64(pageSize))
		}
	}
}

func (c *PanelClient) listRest(ctx context.Context, all []PanelUser, seen map[int64]bool, step, limit, total int) ([]PanelUser, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	var firstErr error
	var wg sync.WaitGroup
	slots := make(chan struct{}, c.Parallel)
	for offset := step; offset < total; offset += step {
		slots <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() { <-slots; wg.Done() }()
			var page struct {
				Users []panelUserJSON `json:"users"`
			}
			path := fmt.Sprintf("/api/users?offset=%d&limit=%d", offset, limit)
			if !c.noSort.Load() {
				path += "&sort=created_at"
			}
			err := c.getPage(ctx, path, &page)
			for try := 0; try < 2 && isTimeout(err) && ctx.Err() == nil; try++ {
				err = c.getPage(ctx, path, &page) // one slow page must not cost the whole listing
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if firstErr == nil {
					firstErr = err
					cancel()
				}
				return
			}
			for _, u := range page.Users {
				if pu := u.toPanelUser(); !seen[pu.ID] {
					seen[pu.ID] = true
					all = append(all, pu)
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return all, nil
}

// pageRetries is how often one page is retried after a passing network or
// server failure, so one blip does not cost a whole listing.
const pageRetries = 3

var pageRetryWait = 5 * time.Second

func (c *PanelClient) getPage(ctx context.Context, path string, out any) error {
	err := c.do(ctx, http.MethodGet, path, nil, out)
	for try := 0; try < pageRetries && (transient(err) || forbiddenErr(err)); try++ {
		select {
		case <-ctx.Done():
			return err
		case <-time.After(pageRetryWait):
		}
		if forbiddenErr(err) {
			// A reseller gateway answers some reads with 403 "account
			// ownership differs" now and then: sign in again and retry.
			if loginErr := c.Login(ctx); loginErr != nil {
				return err
			}
		}
		err = c.do(ctx, http.MethodGet, path, nil, out)
	}
	return err
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func forbiddenErr(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.Status == http.StatusForbidden
}

// transient: the panel could not be reached (dial) or failed on its side
// (5xx). Not a sign the page is too big.
func transient(err error) bool {
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" {
		return true
	}
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.Status >= 500
}

// GroupIDs returns the id of every group on the panel.
func (c *PanelClient) GroupIDs(ctx context.Context) ([]int64, error) {
	var lastErr error
	for _, path := range []string{"/api/groups", "/api/groups/simple"} {
		var raw json.RawMessage
		if err := c.do(ctx, http.MethodGet, path, nil, &raw); err != nil {
			lastErr = err
			continue
		}
		ids, err := decodeGroupIDs(raw)
		if err != nil {
			lastErr = err
			continue
		}
		return ids, nil
	}
	return nil, lastErr
}

func decodeGroupIDs(raw json.RawMessage) ([]int64, error) {
	type group struct {
		ID int64 `json:"id"`
	}
	var list []group
	if err := json.Unmarshal(raw, &list); err != nil {
		var wrapped struct {
			Groups []group `json:"groups"`
		}
		if err := json.Unmarshal(raw, &wrapped); err != nil {
			return nil, fmt.Errorf("pasarguard groups: unexpected response")
		}
		list = wrapped.Groups
	}
	ids := make([]int64, 0, len(list))
	for _, g := range list {
		if g.ID > 0 {
			ids = append(ids, g.ID)
		}
	}
	return ids, nil
}

func userPayload(in UserInput, create bool) map[string]any {
	payload := map[string]any{}
	if create {
		payload["username"] = in.Username
		payload["data_limit_reset_strategy"] = "no_reset"
		payload["note"] = "synced from Rebecca"
	}
	if in.Status != "" {
		payload["status"] = in.Status
	}
	if in.DataLimit >= 0 {
		payload["data_limit"] = in.DataLimit
	}
	if in.Expire >= 0 {
		payload["expire"] = formatExpire(in.Expire)
	}
	if in.GroupIDs != nil {
		payload["group_ids"] = in.GroupIDs
	}
	if in.UUID != "" {
		payload["proxy_settings"] = map[string]any{
			"vless": map[string]any{"id": in.UUID},
			"vmess": map[string]any{"id": in.UUID},
		}
	}
	return payload
}

// CreateUser creates a user (always created active; callers disable after).
func (c *PanelClient) CreateUser(ctx context.Context, in UserInput) (PanelUser, error) {
	payload := userPayload(in, true)
	payload["status"] = "active"
	var out panelUserJSON
	if err := c.do(ctx, http.MethodPost, "/api/user", payload, &out); err != nil {
		return PanelUser{}, err
	}
	user := out.toPanelUser()
	if user.Username == "" {
		user.Username = in.Username
	}
	return user, nil
}

// GetUser reads one user by username.
func (c *PanelClient) GetUser(ctx context.Context, username string) (PanelUser, error) {
	var out panelUserJSON
	if err := c.do(ctx, http.MethodGet, "/api/user/"+url.PathEscape(username), nil, &out); err != nil {
		return PanelUser{}, err
	}
	return out.toPanelUser(), nil
}

// routeMissing tells "this panel has no such route" apart from "user not found".
func routeMissing(err error) bool {
	apiErr, ok := err.(*APIError)
	if !ok {
		return false
	}
	if apiErr.Status == http.StatusMethodNotAllowed {
		return true
	}
	if apiErr.Status != http.StatusNotFound {
		return false
	}
	var body struct {
		Detail any `json:"detail"`
	}
	if json.Unmarshal([]byte(apiErr.Body), &body) != nil {
		return false
	}
	detail, _ := body.Detail.(string)
	return detail == "Not Found"
}

func (c *PanelClient) userPath(user PanelUser, suffix string) string {
	if c.legacyRoutes.Load() || user.ID <= 0 {
		return "/api/user/" + url.PathEscape(user.Username) + suffix
	}
	return "/api/user/by-id/" + strconv.FormatInt(user.ID, 10) + suffix
}

func (c *PanelClient) userCall(ctx context.Context, method string, user PanelUser, suffix string, payload any) error {
	err := c.do(ctx, method, c.userPath(user, suffix), payload, nil)
	if err != nil && !c.legacyRoutes.Load() && user.Username != "" && routeMissing(err) {
		c.legacyRoutes.Store(true)
		err = c.do(ctx, method, c.userPath(user, suffix), payload, nil)
	}
	return err
}

// ModifyUser updates status/limit/expire/groups/uuid of an existing user.
func (c *PanelClient) ModifyUser(ctx context.Context, user PanelUser, in UserInput) error {
	// Send only what changes: a reseller gateway reads any volume or expire in
	// the request as a renewal, even when the value is the one it has.
	if in.Status == user.Status {
		in.Status = ""
	}
	if in.DataLimit == user.DataLimit {
		in.DataLimit = -1
	}
	if in.Expire >= 0 && in.Expire-user.Expire <= 60 && user.Expire-in.Expire <= 60 {
		in.Expire = -1
	}
	if in.GroupIDs != nil && user.GroupIDs != nil && sameIDSet(in.GroupIDs, user.GroupIDs) {
		in.GroupIDs = nil
	}
	if in.UUID != "" && sameUUID(user.VlessID, in.UUID) {
		in.UUID = ""
	}
	return c.userCall(ctx, http.MethodPut, user, "", userPayload(in, false))
}

// DeleteUsers removes users from PasarGuard: one bulk call, or one call per
// user on panels without the bulk route.
func (c *PanelClient) DeleteUsers(ctx context.Context, users []PanelUser) error {
	ids := make([]int64, len(users))
	for i, u := range users {
		ids[i] = u.ID
	}
	err := c.do(ctx, http.MethodPost, "/api/users/bulk/delete", map[string]any{"ids": ids}, nil)
	if err == nil || !routeMissing(err) {
		return err
	}
	for _, u := range users {
		if err := c.userCall(ctx, http.MethodDelete, u, "", nil); err != nil {
			return err
		}
	}
	return nil
}

// ResetUsage zeroes the user's traffic on PasarGuard.
func (c *PanelClient) ResetUsage(ctx context.Context, user PanelUser) error {
	return c.userCall(ctx, http.MethodPost, user, "/reset", nil)
}
