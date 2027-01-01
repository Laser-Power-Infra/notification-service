package main

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"html"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"
)

const (
	claudeCallback = "https://claude.ai/api/mcp/auth_callback"
	testVerifier   = "a-verifier-of-at-least-43-characters-0123456789"
	authorizeURL   = "https://example.com/oauth/authorize"
	tokenURL       = "https://example.com/oauth/token"
)

func challengeOf(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func serve(key string, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	handler(key, noRead, nil).ServeHTTP(w, r)
	return w
}

func get(target string) *httptest.ResponseRecorder {
	return serve(testKey, httptest.NewRequest("GET", target, nil))
}

func postAs(key, target, contentType, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", target, strings.NewReader(body))
	r.Header.Set("Content-Type", contentType)
	return serve(key, r)
}

func postForm(target string, form url.Values) *httptest.ResponseRecorder {
	return postAs(testKey, target, "application/x-www-form-urlencoded", form.Encode())
}

// listTools is a tools/list call with this bearer.
func listTools(key, token string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "https://example.com/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept", "application/json, text/event-stream")
	r.Header.Set("Authorization", "Bearer "+token)
	return serve(key, r)
}

func decode(t *testing.T, w *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &m); err != nil {
		t.Fatalf("%d %q: %v", w.Code, w.Body, err)
	}
	return m
}

// ask is a good authorize request with these changes; an empty value takes the parameter away.
func ask(changes ...string) url.Values {
	v := url.Values{"response_type": {"code"}, "client_id": {"client-1"}, "redirect_uri": {claudeCallback}, "state": {"s"},
		"code_challenge": {challengeOf(testVerifier)}, "code_challenge_method": {"S256"}}
	for i := 0; i < len(changes); i += 2 {
		v.Set(changes[i], changes[i+1])
		if changes[i+1] == "" {
			v.Del(changes[i])
		}
	}
	return v
}

// swap is a good token request for a code of this age, with these changes.
func swap(age time.Duration, changes ...string) url.Values {
	code := sign(testKey, "code", claims{Challenge: challengeOf(testVerifier), Redirect: claudeCallback, Client: "client-1"}, time.Now().Add(-age))
	v := url.Values{"grant_type": {"authorization_code"}, "code": {code}, "client_id": {"client-1"},
		"redirect_uri": {claudeCallback}, "code_verifier": {testVerifier}}
	for i := 0; i < len(changes); i += 2 {
		v.Set(changes[i], changes[i+1])
	}
	return v
}

var hidden = regexp.MustCompile(`<input type="hidden" name="([^"]*)" value="([^"]*)">`)

func TestSignInEndToEnd(t *testing.T) {
	w := listTools(testKey, "nothing")
	where, ok := strings.CutPrefix(w.Header().Get("WWW-Authenticate"), `Bearer resource_metadata="`)
	if w.Code != 401 || !ok {
		t.Fatalf("%d %v", w.Code, w.Header())
	}
	resource := decode(t, get(strings.TrimSuffix(where, `"`)))
	if resource["resource"] != "https://example.com/mcp" {
		t.Fatalf("resource %v", resource)
	}
	server := decode(t, get(resource["authorization_servers"].([]any)[0].(string)+"/.well-known/oauth-authorization-server"))

	w = postAs(testKey, server["registration_endpoint"].(string), "application/json", `{"redirect_uris":["`+claudeCallback+`"],"client_name":"Claude"}`)
	client, _ := decode(t, w)["client_id"].(string)
	if w.Code != 201 || client == "" {
		t.Fatalf("register: %d %s", w.Code, w.Body)
	}

	const state = `a b&c=d+é"`
	endpoint := server["authorization_endpoint"].(string)
	w = get(endpoint + "?" + ask("client_id", client, "state", state, "resource", "https://example.com/mcp").Encode())
	for name, want := range map[string]string{
		"Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'",
		"Cache-Control":           "no-store",
		"Referrer-Policy":         "no-referrer",
	} {
		if got := w.Header().Get(name); got != want {
			t.Errorf("page %s: %q", name, got)
		}
	}
	if w.Code != 200 || !strings.Contains(w.Body.String(), "WhatsApp") {
		t.Fatalf("page: %d %s", w.Code, w.Body)
	}
	form := url.Values{"key": {testKey}}
	for _, m := range hidden.FindAllStringSubmatch(w.Body.String(), -1) {
		form.Set(m[1], html.UnescapeString(m[2]))
	}
	w = postForm(endpoint, form)
	back, err := url.Parse(w.Header().Get("Location"))
	if err != nil || w.Code != 302 || back.Scheme+"://"+back.Host+back.Path != claudeCallback || back.Query().Get("state") != state {
		t.Fatalf("authorize: %d %q %s", w.Code, back, w.Body)
	}

	w = postForm(server["token_endpoint"].(string), swap(0, "code", back.Query().Get("code"), "client_id", client, "resource", "https://example.com/mcp"))
	tokens := decode(t, w)
	if w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" || tokens["token_type"] != "Bearer" || tokens["expires_in"] != 3600.0 {
		t.Fatalf("token: %d %v", w.Code, w.Header())
	}
	again := decode(t, postForm(tokenURL, url.Values{"grant_type": {"refresh_token"}, "refresh_token": {tokens["refresh_token"].(string)}, "client_id": {client}}))
	for _, answer := range []map[string]any{tokens, again} {
		access, _ := answer["access_token"].(string)
		if w := listTools(testKey, access); w.Code != 200 || !strings.Contains(w.Body.String(), "send_message") {
			t.Fatalf("tools: %d %s", w.Code, w.Body)
		}
	}
}

func TestMetadata(t *testing.T) {
	for host, origin := range map[string]string{
		"x.vercel.app": "https://x.vercel.app", "localhost:3000": "http://localhost:3000", "127.0.0.1:3000": "http://127.0.0.1:3000",
		"localhost.evil.example": "https://localhost.evil.example",
	} {
		for _, path := range []string{"", "/mcp"} {
			r := httptest.NewRequest("GET", "/.well-known/oauth-protected-resource"+path, nil)
			r.Host = host
			if got := decode(t, serve(testKey, r)); got["resource"] != origin+"/mcp" {
				t.Errorf("%s: %v", host, got)
			}
		}
	}
	got, _ := json.Marshal(decode(t, get("https://example.com/.well-known/oauth-authorization-server")))
	want := `{"authorization_endpoint":"https://example.com/oauth/authorize","code_challenge_methods_supported":["S256"],` +
		`"grant_types_supported":["authorization_code","refresh_token"],"issuer":"https://example.com",` +
		`"registration_endpoint":"https://example.com/oauth/register","response_types_supported":["code"],` +
		`"token_endpoint":"https://example.com/oauth/token","token_endpoint_auth_methods_supported":["none"]}`
	if string(got) != want {
		t.Errorf("%s", got)
	}
}

func TestRegisterRefuses(t *testing.T) {
	for _, body := range []string{
		``, `{}`, `{"redirect_uris":[]}`, `{"redirect_uris":["https://evil.example/cb"]}`,
		`{"redirect_uris":["` + claudeCallback + `","http://localhost/cb"]}`,
		`{"client_name":"` + strings.Repeat("x", 100_000) + `","redirect_uris":["` + claudeCallback + `"]}`,
	} {
		if w := postAs(testKey, "https://example.com/oauth/register", "application/json", body); w.Code != 400 {
			t.Errorf("%.80s: %d", body, w.Code)
		}
	}
}

func TestAuthorizeRefuses(t *testing.T) {
	w := postForm(authorizeURL, ask("key", "wrong"))
	if w.Code != 401 || w.Header().Get("Location") != "" || !strings.Contains(w.Body.String(), "Wrong key") || !strings.Contains(w.Body.String(), `type="password"`) {
		t.Errorf("wrong key: %d %v %s", w.Code, w.Header(), w.Body)
	}
	for _, c := range [][]string{
		{"redirect_uri", "https://evil.example/cb"},
		{"redirect_uri", claudeCallback + "?x=1"},
		{"redirect_uri", claudeCallback + "/"},
		{"redirect_uri", "https://claude.ai@evil.example/api/mcp/auth_callback"},
		{"redirect_uri", "http://localhost:3000/cb"},
		{"redirect_uri", ""},
		{"code_challenge_method", "plain"},
		{"code_challenge_method", ""},
		{"code_challenge", ""},
		{"code_challenge", challengeOf("x")[:42]},
		{"code_challenge", challengeOf("x")[:42] + "="},
		{"response_type", "token"},
		{"client_id", ""},
		{"resource", "https://other.example/mcp"},
		{"state", strings.Repeat("x", 100_000)}, // over the body limit
	} {
		// the right key, straight to the POST: the page is not trusted
		answers := []*httptest.ResponseRecorder{postForm(authorizeURL, ask(append(c, "key", testKey)...))}
		if c[0] != "state" {
			answers = append(answers, get(authorizeURL+"?"+ask(c...).Encode()))
		}
		for _, w := range answers {
			if w.Code != 400 || w.Header().Get("Location") != "" || strings.Contains(w.Body.String(), "<form") {
				t.Errorf("%.80q: %d %v", c, w.Code, w.Header())
			}
		}
	}
	// a key in the address is not read
	if w := serve(testKey, httptest.NewRequest("POST", authorizeURL+"?"+ask("key", testKey).Encode(), nil)); w.Code != 400 {
		t.Errorf("key in the address: %d", w.Code)
	}
}

func TestTokenRefuses(t *testing.T) {
	if w := postForm(tokenURL, swap(0)); w.Code != 200 {
		t.Fatalf("a good request: %d %s", w.Code, w.Body)
	}
	refresh := sign(testKey, "refresh", claims{Client: "client-1"}, time.Now())
	for _, c := range []struct {
		name, want string
		form       url.Values
	}{
		{"wrong verifier", "invalid_grant", swap(0, "code_verifier", testVerifier+"x")},
		{"no verifier", "invalid_grant", swap(0, "code_verifier", "")},
		{"other client", "invalid_grant", swap(0, "client_id", "client-2")},
		{"other callback", "invalid_grant", swap(0, "redirect_uri", "https://claude.com/api/mcp/auth_callback")},
		{"old code", "invalid_grant", swap(61 * time.Second)},
		{"refresh token as code", "invalid_grant", swap(0, "code", refresh)},
		{"no code", "invalid_grant", swap(0, "code", "")},
		{"code as refresh token", "invalid_grant", swap(0, "grant_type", "refresh_token", "refresh_token", swap(0).Get("code"))},
		{"refresh token of another client", "invalid_grant", swap(0, "grant_type", "refresh_token", "refresh_token", refresh, "client_id", "client-2")},
		{"refresh token 30 days old", "invalid_grant", swap(0, "grant_type", "refresh_token", "refresh_token",
			sign(testKey, "refresh", claims{Client: "client-1"}, time.Now().Add(-30*24*time.Hour)))},
		{"other grant", "unsupported_grant_type", swap(0, "grant_type", "password")},
		{"other resource", "invalid_target", swap(0, "resource", "https://other.example/mcp")},
		{"too long", "invalid_request", swap(0, "x", strings.Repeat("x", 100_000))},
	} {
		w := postForm(tokenURL, c.form)
		if got := decode(t, w); w.Code != 400 || got["error"] != c.want || w.Header().Get("Cache-Control") != "no-store" {
			t.Errorf("%s: %d %v", c.name, w.Code, got)
		}
	}
}

func TestTokensEnd(t *testing.T) {
	now := time.Now()
	good := sign(testKey, "access", claims{}, now)
	if w := listTools(testKey, good); w.Code != 200 {
		t.Fatalf("a good token: %d", w.Code)
	}
	body, sig, _ := strings.Cut(good, ".")
	changed := "A" + sig[1:]
	if sig[0] == 'A' {
		changed = "B" + sig[1:]
	}
	for name, token := range map[string]string{
		"1 h old":               sign(testKey, "access", claims{}, now.Add(-time.Hour)),
		"refresh as access":     sign(testKey, "refresh", claims{}, now),
		"code as access":        sign(testKey, "code", claims{}, now),
		"kind given in claims":  sign(testKey, "refresh", claims{Kind: "access"}, now),
		"changed signature":     body + "." + changed,
		"no signature":          body + ".",
		"changed body":          base64.RawURLEncoding.EncodeToString([]byte(`{"Kind":"access","Exp":99999999999}`)) + "." + sig,
		"made with another key": sign(strings.Repeat("o", 32), "access", claims{}, now),
	} {
		if w := listTools(testKey, token); w.Code != 401 {
			t.Errorf("%s: %d", name, w.Code)
		}
	}
}

func TestShortKeyRefusesSignIn(t *testing.T) {
	short := testKey[:31]
	for name, w := range map[string]*httptest.ResponseRecorder{
		"page":      serve(short, httptest.NewRequest("GET", authorizeURL+"?"+ask().Encode(), nil)),
		"authorize": postAs(short, authorizeURL, "application/x-www-form-urlencoded", ask("key", short).Encode()),
		"token":     postAs(short, tokenURL, "application/x-www-form-urlencoded", swap(0, "code", sign(short, "code", claims{Challenge: challengeOf(testVerifier), Redirect: claudeCallback, Client: "client-1"}, time.Now())).Encode()),
	} {
		if w.Code != 503 || w.Header().Get("Location") != "" {
			t.Errorf("%s: %d %s", name, w.Code, w.Body)
		}
	}
	if w := listTools(short, sign(short, "access", claims{}, time.Now())); w.Code != 401 {
		t.Errorf("old token: %d", w.Code)
	}
}

func TestPageEscapes(t *testing.T) {
	const bad = `"><script>`
	page := get(authorizeURL + "?" + ask("state", bad).Encode()).Body.String()
	if strings.Contains(page, "<script") || !strings.Contains(page, `value="&#34;&gt;&lt;script&gt;"`) {
		t.Fatalf("%s", page)
	}
}

func TestPageSaysWhereAccessGoes(t *testing.T) {
	for _, host := range []string{"claude.ai", "claude.com"} {
		page := get(authorizeURL + "?" + ask("redirect_uri", "https://"+host+"/api/mcp/auth_callback").Encode()).Body.String()
		want := "Access goes to the Claude account that started this at " + host + ". Continue only if you just pressed Connect yourself."
		if !strings.Contains(page, want) {
			t.Errorf("%s: %s", host, page)
		}
	}
}
