package syncer

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeServer struct {
	mu          sync.Mutex
	logins      int
	expireToken bool // first authenticated call returns 401 once
	legacy      bool // panel without /api/user/by-id routes
	calls       []string
	bodies      []map[string]any
	users       int
	rejectSort  bool // panel without the sort parameter (422)
	sorted      int  // list requests that carried sort
}

func (f *fakeServer) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.calls = append(f.calls, r.Method+" "+r.URL.RequestURI())
		if r.URL.Path == "/api/admin/token" {
			_ = r.ParseForm()
			if r.Form.Get("username") != "admin" || r.Form.Get("password") != "secret" {
				w.WriteHeader(http.StatusUnauthorized)
				fmt.Fprint(w, `{"detail":"Incorrect username or password"}`)
				return
			}
			f.logins++
			fmt.Fprintf(w, `{"access_token":"tok%d","token_type":"bearer"}`, f.logins)
			return
		}
		if r.Header.Get("Authorization") != fmt.Sprintf("Bearer tok%d", f.logins) || f.expireToken {
			f.expireToken = false
			w.WriteHeader(http.StatusUnauthorized)
			fmt.Fprint(w, `{"detail":"Not authenticated"}`)
			return
		}
		if body, _ := io.ReadAll(r.Body); len(body) > 0 {
			var m map[string]any
			_ = json.Unmarshal(body, &m)
			f.bodies = append(f.bodies, m)
		}
		switch {
		case r.URL.Path == "/api/users":
			if sort := r.URL.Query().Get("sort"); f.rejectSort && sort != "" {
				w.WriteHeader(http.StatusUnprocessableEntity)
				fmt.Fprint(w, `{"detail":"bad sort"}`)
				return
			} else if sort != "" {
				f.sorted++
			}
			offset := r.URL.Query().Get("offset")
			var users []string
			start := 0
			fmt.Sscan(offset, &start)
			for i := start; i < start+2 && i < f.users; i++ {
				users = append(users, fmt.Sprintf(`{"id":%d,"username":"u%d","status":"active","used_traffic":%d,"data_limit":null,"expire":"2030-03-17T17:46:40","proxy_settings":{"vless":{"id":"11111111-2222-3333-4444-55555555555%d"}},"group_ids":[1,2]}`, i+1, i, int64(i)*1000, i))
			}
			fmt.Fprintf(w, `{"users":[%s],"total":%d}`, strings.Join(users, ","), f.users)
		case r.URL.Path == "/api/groups":
			fmt.Fprint(w, `{"groups":[{"id":1,"name":"a"},{"id":4,"name":"b"}],"total":2}`)
		case r.URL.Path == "/api/user" && r.Method == http.MethodPost:
			fmt.Fprint(w, `{"id":42,"username":"alice","status":"active","used_traffic":0,"expire":null}`)
		case strings.HasPrefix(r.URL.Path, "/api/user/by-id/"):
			if f.legacy {
				w.WriteHeader(http.StatusNotFound)
				fmt.Fprint(w, `{"detail":"Not Found"}`)
				return
			}
			fmt.Fprint(w, `{}`)
		case strings.HasPrefix(r.URL.Path, "/api/user/"):
			fmt.Fprint(w, `{}`)
		default:
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"detail":"Not Found"}`)
		}
	})
}

func newTestClient(t *testing.T, f *fakeServer) *PanelClient {
	srv := httptest.NewServer(f.handler(t))
	t.Cleanup(srv.Close)
	c := NewPanelClient(srv.URL+"/", "admin", "secret")
	c.PageSize = 2
	return c
}

func TestLoginWrongPassword(t *testing.T) {
	f := &fakeServer{}
	c := newTestClient(t, f)
	c.Password = "bad"
	if err := c.Login(context.Background()); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("err = %v", err)
	}
}

func TestListUsersPaginatesAndParses(t *testing.T) {
	f := &fakeServer{users: 5}
	c := newTestClient(t, f)
	users, err := c.ListUsers(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(users) != 5 {
		t.Fatalf("got %d users", len(users))
	}
	u := users[3]
	if u.ID != 4 || u.Username != "u3" || u.UsedTraffic != 3000 || u.DataLimit != 0 || u.Expire != 1900000000 ||
		u.VlessID != "11111111-2222-3333-4444-555555555553" || !sameIDSet(u.GroupIDs, []int64{1, 2}) {
		t.Fatalf("parsed %+v", u)
	}
}

func TestListUsersSortsAndFallsBackOnOldPanels(t *testing.T) {
	f := &fakeServer{users: 5}
	c := newTestClient(t, f)
	if users, err := c.ListUsers(context.Background()); err != nil || len(users) != 5 || f.sorted != 3 {
		t.Fatalf("sorted list: n=%d sorted=%d err=%v", len(users), f.sorted, err)
	}
	old := &fakeServer{users: 5, rejectSort: true}
	c = newTestClient(t, old)
	for i := 0; i < 2; i++ {
		if users, err := c.ListUsers(context.Background()); err != nil || len(users) != 5 {
			t.Fatalf("fallback: n=%d err=%v", len(users), err)
		}
	}
}

func TestReloginOn401(t *testing.T) {
	f := &fakeServer{users: 1}
	c := newTestClient(t, f)
	if _, err := c.ListUsers(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.expireToken = true
	if _, err := c.ListUsers(context.Background()); err != nil {
		t.Fatalf("relogin failed: %v", err)
	}
	if f.logins != 2 {
		t.Fatalf("logins = %d", f.logins)
	}
}

func TestGroupIDs(t *testing.T) {
	c := newTestClient(t, &fakeServer{})
	ids, err := c.GroupIDs(context.Background())
	if err != nil || !sameIDSet(ids, []int64{1, 4}) {
		t.Fatalf("ids=%v err=%v", ids, err)
	}
	if ids, err := decodeGroupIDs(json.RawMessage(`[{"id":7,"name":"x"}]`)); err != nil || len(ids) != 1 || ids[0] != 7 {
		t.Fatalf("plain list: %v %v", ids, err)
	}
}

func TestCreateAndModifyPayloads(t *testing.T) {
	f := &fakeServer{}
	c := newTestClient(t, f)
	created, err := c.CreateUser(context.Background(), UserInput{Username: "alice", UUID: "11111111-2222-3333-4444-555555555555",
		Status: "disabled", DataLimit: 300 << 30, Expire: 1900000000, GroupIDs: []int64{1, 4}})
	if err != nil || created.ID != 42 {
		t.Fatalf("create: %+v %v", created, err)
	}
	body := f.bodies[0]
	vless := body["proxy_settings"].(map[string]any)["vless"].(map[string]any)
	if body["username"] != "alice" || body["status"] != "active" || body["data_limit"] != float64(300<<30) ||
		body["expire"] != "2030-03-17T17:46:40Z" || vless["id"] != "11111111-2222-3333-4444-555555555555" ||
		len(body["group_ids"].([]any)) != 2 {
		t.Fatalf("create body = %v", body)
	}
	if err := c.ModifyUser(context.Background(), created, UserInput{Status: "disabled", DataLimit: -1, Expire: -1}); err != nil {
		t.Fatal(err)
	}
	mod := f.bodies[1]
	if mod["status"] != "disabled" || mod["data_limit"] != nil || mod["expire"] != nil || mod["username"] != nil || mod["proxy_settings"] != nil {
		t.Fatalf("partial modify body = %v", mod)
	}
	created.Expire = 1900000000 // as the panel has it; removing the expiry must send 0
	if err := c.ModifyUser(context.Background(), created, UserInput{Status: "active", DataLimit: 1, Expire: 0}); err != nil {
		t.Fatal(err)
	}
	if f.bodies[2]["expire"] != float64(0) {
		t.Fatalf("unlimited expire should be 0, got %v", f.bodies[2]["expire"])
	}
	last := f.calls[len(f.calls)-1]
	if last != "PUT /api/user/by-id/42" {
		t.Fatalf("modify route = %s", last)
	}
}

func TestLegacyRouteFallback(t *testing.T) {
	f := &fakeServer{legacy: true}
	c := newTestClient(t, f)
	user := PanelUser{ID: 42, Username: "alice"}
	if err := c.ResetUsage(context.Background(), user); err != nil {
		t.Fatal(err)
	}
	if got := f.calls[len(f.calls)-1]; got != "POST /api/user/alice/reset" {
		t.Fatalf("fallback route = %s", got)
	}
	if err := c.ModifyUser(context.Background(), user, UserInput{Status: "active", DataLimit: -1, Expire: -1}); err != nil {
		t.Fatal(err)
	}
	if got := f.calls[len(f.calls)-1]; got != "PUT /api/user/alice" {
		t.Fatalf("legacy mode not remembered: %s", got)
	}
}

func TestUserNotFoundIsNotTreatedAsMissingRoute(t *testing.T) {
	err := &APIError{Status: 404, Body: `{"detail":"User not found"}`}
	if routeMissing(err) {
		t.Fatal("user-not-found must not switch to legacy routes")
	}
	if !routeMissing(&APIError{Status: 404, Body: `{"detail":"Not Found"}`}) {
		t.Fatal("missing route not detected")
	}
}

func TestParseExpire(t *testing.T) {
	cases := map[string]int64{
		`null`:                         0,
		`0`:                            0,
		`1900000000`:                   1900000000,
		`1900000000000`:                1900000000,
		`"2030-03-17T17:46:40"`:        1900000000,
		`"2030-03-17T17:46:40Z"`:       1900000000,
		`"2030-03-17T21:16:40+03:30"`:  1900000000,
		`"2030-03-17T17:46:40.123456"`: 1900000000,
		`""`:                           0,
	}
	for in, want := range cases {
		if got := parseExpire(json.RawMessage(in)); got != want {
			t.Errorf("parseExpire(%s) = %d, want %d", in, got, want)
		}
	}
}

func TestDeriveUUID(t *testing.T) {
	if got := DeriveUUID(`{"id":"11111111-2222-3333-4444-555555555555","flow":""}`, "aaaaaaaabbbbccccddddeeeeeeeeeeee"); got != "11111111-2222-3333-4444-555555555555" {
		t.Fatalf("settings id: %s", got)
	}
	if got := DeriveUUID(`{}`, "AAAAAAAABBBBCCCCDDDDEEEEEEEEEEEE"); got != "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee" {
		t.Fatalf("credential key: %s", got)
	}
	if got := DeriveUUID(`{"id":"not-a-uuid"}`, ""); got != "" {
		t.Fatalf("invalid: %s", got)
	}
	if got := DeriveUUID("", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"); got != "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee" {
		t.Fatalf("dashed key: %s", got)
	}
}

func TestListUsersShrinksPagesOnTimeout(t *testing.T) {
	var mu sync.Mutex
	var limits []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			fmt.Fprint(w, `{"access_token":"t"}`)
			return
		}
		limit := r.URL.Query().Get("limit")
		mu.Lock()
		limits = append(limits, limit)
		mu.Unlock()
		if limit != "125" { // too slow for big pages
			time.Sleep(300 * time.Millisecond)
		}
		var start, n int
		fmt.Sscan(r.URL.Query().Get("offset"), &start)
		fmt.Sscan(limit, &n)
		var users []string
		for i := start; i < start+n && i < 300; i++ {
			users = append(users, fmt.Sprintf(`{"id":%d,"username":"u%d"}`, i+1, i))
		}
		fmt.Fprintf(w, `{"users":[%s],"total":300}`, strings.Join(users, ","))
	}))
	defer srv.Close()
	c := NewPanelClient(srv.URL, "a", "b")
	c.PageSize = 500
	c.HTTP.Timeout = 100 * time.Millisecond
	users, err := c.ListUsers(context.Background())
	if err != nil || len(users) != 300 {
		t.Fatalf("err=%v n=%d", err, len(users))
	}
	if c.slowPage.Load() != 125 {
		t.Fatalf("learned page %d", c.slowPage.Load())
	}
	mu.Lock()
	limits = nil
	mu.Unlock()
	_, err = c.ListUsers(context.Background())
	mu.Lock()
	first := limits[0]
	mu.Unlock()
	if err != nil || first != "125" {
		t.Fatalf("next call did not start small: %v %v", err, first)
	}
}

// A reseller gateway that hangs on the sort parameter and rejects big pages.
func TestListUsersOnGatewayThatHangsOnSortAndRejectsBigPages(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			fmt.Fprint(w, `{"access_token":"t"}`)
			return
		}
		q := r.URL.Query()
		if q.Get("sort") != "" {
			fmt.Fprint(w, `{"users":[`) // starts the answer, then stalls past the timeout
			w.(http.Flusher).Flush()
			time.Sleep(300 * time.Millisecond)
			return
		}
		var start, n int
		fmt.Sscan(q.Get("offset"), &start)
		fmt.Sscan(q.Get("limit"), &n)
		if n > 40 {
			w.WriteHeader(http.StatusUnprocessableEntity)
			fmt.Fprint(w, `{"detail":"صفحه معتبر نیست."}`)
			return
		}
		var users []string
		for i := start; i < start+n && i < 54; i++ {
			users = append(users, fmt.Sprintf(`{"id":%d,"username":"u%d"}`, i+1, i))
		}
		fmt.Fprintf(w, `{"users":[%s],"total":54}`, strings.Join(users, ","))
	}))
	defer srv.Close()
	c := NewPanelClient(srv.URL, "a", "b")
	c.HTTP.Timeout = 100 * time.Millisecond
	users, err := c.ListUsers(context.Background())
	if err != nil || len(users) != 54 || !c.noSort.Load() {
		t.Fatalf("err=%v n=%d noSort=%v page=%d", err, len(users), c.noSort.Load(), c.slowPage.Load())
	}
}

// A gateway that hangs on HTTP/2 must still be reached: the client speaks HTTP/1.1.
func TestPanelClientUsesHTTP1(t *testing.T) {
	var proto atomic.Value
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proto.Store(r.Proto + " alpn=" + r.TLS.NegotiatedProtocol)
		fmt.Fprint(w, `{"access_token":"t"}`)
	}))
	var conns atomic.Int32
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.EnableHTTP2 = true
	srv.TLS = &tls.Config{NextProtos: []string{"h2", "http/1.1"}} // like a real server: both on offer
	srv.StartTLS()
	defer srv.Close()
	c := NewPanelClient(srv.URL, "a", "b")
	tr := c.HTTP.Transport.(*http.Transport)
	tr.TLSClientConfig.RootCAs = srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	if err := c.Login(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := proto.Load(); got != "HTTP/1.1 alpn=http/1.1" {
		t.Fatalf("panel reached over %v", got)
	}
	if err := c.Login(context.Background()); err != nil || conns.Load() != 2 {
		t.Fatalf("second request reused a connection: %v conns=%d", err, conns.Load())
	}
}

// Pages shrunk by an old failure grow back, staying below a size the panel refuses.
func TestListUsersGrowsPagesBack(t *testing.T) {
	var mu sync.Mutex
	var limits []int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			fmt.Fprint(w, `{"access_token":"t"}`)
			return
		}
		var start, n int
		fmt.Sscan(r.URL.Query().Get("offset"), &start)
		fmt.Sscan(r.URL.Query().Get("limit"), &n)
		mu.Lock()
		limits = append(limits, n)
		mu.Unlock()
		if n > 100 {
			w.WriteHeader(http.StatusUnprocessableEntity)
			return
		}
		var users []string
		for i := start; i < start+n && i < 1000; i++ {
			users = append(users, fmt.Sprintf(`{"id":%d,"username":"u%d"}`, i+1, i))
		}
		fmt.Fprintf(w, `{"users":[%s],"total":1000}`, strings.Join(users, ","))
	}))
	defer srv.Close()
	c := NewPanelClient(srv.URL, "a", "b")
	c.slowPage.Store(5) // left over from a slow moment
	users, err := c.ListUsers(context.Background())
	if err != nil || len(users) != 1000 || len(limits) > 25 {
		t.Fatalf("err=%v users=%d requests=%d limits=%v", err, len(users), len(limits), limits)
	}
}

// A passing server failure is retried; it does not shrink the page or fail the listing.
func TestListUsersRetriesPassingFailures(t *testing.T) {
	pageRetryWait = time.Millisecond
	defer func() { pageRetryWait = 5 * time.Second }()
	var mu sync.Mutex
	var calls int
	var limits []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			fmt.Fprint(w, `{"access_token":"t"}`)
			return
		}
		mu.Lock()
		calls++
		n := calls
		limits = append(limits, r.URL.Query().Get("limit"))
		mu.Unlock()
		if n <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, `{"detail":"later"}`)
			return
		}
		fmt.Fprint(w, `{"users":[{"id":1,"username":"a"}],"total":1}`)
	}))
	defer srv.Close()
	c := NewPanelClient(srv.URL, "a", "b")
	users, err := c.ListUsers(context.Background())
	if err != nil || len(users) != 1 || limits[len(limits)-1] != "100" {
		t.Fatalf("err=%v users=%d limits=%v", err, len(users), limits)
	}
}

// Once the total is known, the other pages are fetched at once; a passing
// 403 ("account ownership differs") is retried after signing in again.
func TestListUsersFetchesPagesInParallel(t *testing.T) {
	pageRetryWait = time.Millisecond
	defer func() { pageRetryWait = 5 * time.Second }()
	var inFlight, peak, logins atomic.Int32
	var once sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			logins.Add(1)
			fmt.Fprint(w, `{"access_token":"t"}`)
			return
		}
		n := inFlight.Add(1)
		defer inFlight.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		var start int
		fmt.Sscan(r.URL.Query().Get("offset"), &start)
		forbid := false
		if start == 50 {
			once.Do(func() { forbid = true })
		}
		if forbid {
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `{"detail":"ownership"}`)
			return
		}
		time.Sleep(5 * time.Millisecond)
		var users []string
		for i := start; i < start+5 && i < 200; i++ { // the panel gives 5 per page whatever is asked
			users = append(users, fmt.Sprintf(`{"id":%d,"username":"u%d"}`, i+1, i))
		}
		fmt.Fprintf(w, `{"users":[%s],"total":200}`, strings.Join(users, ","))
	}))
	defer srv.Close()
	c := NewPanelClient(srv.URL, "a", "b")
	c.Parallel = 8
	users, err := c.ListUsers(context.Background())
	if err != nil || len(users) != 200 || peak.Load() < 2 || logins.Load() < 2 {
		t.Fatalf("err=%v users=%d peak=%d logins=%d", err, len(users), peak.Load(), logins.Load())
	}
}

// An update sends only the fields that change: a reseller gateway reads any
// volume or expire as a renewal.
func TestModifyUserSendsOnlyChanges(t *testing.T) {
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			fmt.Fprint(w, `{"access_token":"t"}`)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		fmt.Fprint(w, `{}`)
	}))
	defer srv.Close()
	c := NewPanelClient(srv.URL, "a", "b")
	pg := PanelUser{ID: 7, Username: "u", Status: "active", DataLimit: 300, Expire: 1_900_000_000, VlessID: "11111111-2222-3333-4444-555555555555", GroupIDs: []int64{1}}
	in := UserInput{Status: "disabled", DataLimit: 300, Expire: 1_900_000_030, GroupIDs: []int64{1}, UUID: pg.VlessID}
	if err := c.ModifyUser(context.Background(), pg, in); err != nil {
		t.Fatal(err)
	}
	if len(body) != 1 || body["status"] != "disabled" {
		t.Fatalf("sent %v", body)
	}
}

// A page that times out while the rest are fetched at once is tried again.
func TestParallelPageTimeoutIsRetried(t *testing.T) {
	var slowOnce sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			fmt.Fprint(w, `{"access_token":"t"}`)
			return
		}
		var start int
		fmt.Sscan(r.URL.Query().Get("offset"), &start)
		if start == 20 {
			slow := false
			slowOnce.Do(func() { slow = true })
			if slow {
				time.Sleep(300 * time.Millisecond)
			}
		}
		var users []string
		for i := start; i < start+10 && i < 50; i++ {
			users = append(users, fmt.Sprintf(`{"id":%d,"username":"u%d"}`, i+1, i))
		}
		fmt.Fprintf(w, `{"users":[%s],"total":50}`, strings.Join(users, ","))
	}))
	defer srv.Close()
	c := NewPanelClient(srv.URL, "a", "b")
	c.PageSize, c.Parallel = 10, 4
	c.HTTP.Timeout = 100 * time.Millisecond
	if users, err := c.ListUsers(context.Background()); err != nil || len(users) != 50 {
		t.Fatalf("err=%v users=%d", err, len(users))
	}
}
