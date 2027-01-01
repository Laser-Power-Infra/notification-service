package main

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"html/template"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// Sign-in for claude.ai: OAuth code flow with PKCE, where the person types MCP_KEY on our page.
// shortcut: codes and tokens are not stored, so one connection cannot be cut off alone; add a table when that is needed.
// For the same reason a code works until it expires (60 s).

var lives = map[string]time.Duration{"code": time.Minute, "access": time.Hour, "refresh": 30 * 24 * time.Hour}

// Clients are not stored, so this list is what stops a code going to a stranger's site.
var callbacks = []string{"https://claude.ai/api/mcp/auth_callback", "https://claude.com/api/mcp/auth_callback"}

const maxBody = 64 << 10 // of a request that needs no key

type claims struct {
	Kind, Challenge, Redirect, Client string
	Exp                               int64
}

func mac(key, text string) []byte {
	h := hmac.New(sha256.New, []byte(key))
	h.Write([]byte(text))
	return h.Sum(nil)
}

func signature(key, body string) string {
	return base64.RawURLEncoding.EncodeToString(mac(string(mac(key, "whatsapp-mcp tokens")), body))
}

// sign makes a token of this kind, living from now.
func sign(key, kind string, c claims, now time.Time) string {
	c.Kind, c.Exp = kind, now.Add(lives[kind]).Unix()
	raw, _ := json.Marshal(c) // strings and a number: cannot fail
	body := base64.RawURLEncoding.EncodeToString(raw)
	return body + "." + signature(key, body)
}

// verify gives the claims when the token is ours, of this kind and not expired.
func verify(key, kind, token string, now time.Time) (claims, bool) {
	body, sig, _ := strings.Cut(token, ".")
	if len(key) < minKey || !hmac.Equal([]byte(sig), []byte(signature(key, body))) {
		return claims{}, false
	}
	var c claims
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil || json.Unmarshal(raw, &c) != nil || c.Kind != kind || c.Exp <= now.Unix() {
		return claims{}, false
	}
	return c, true
}

// origin is the public address of this service.
func origin(r *http.Request) string {
	if name := (&url.URL{Host: r.Host}).Hostname(); name == "localhost" || name == "127.0.0.1" {
		return "http://" + r.Host
	}
	return "https://" + r.Host
}

// otherResource: the client wants a token for another server than this one.
func otherResource(r *http.Request, form url.Values) bool {
	resource := form.Get("resource")
	return resource != "" && resource != origin(r)+"/mcp"
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

// signIn answers the paths that need no key.
func signIn(w http.ResponseWriter, r *http.Request, key string) {
	if strings.HasPrefix(r.URL.Path, "/oauth/") && len(key) < minKey {
		http.Error(w, "sign-in is not set up", http.StatusServiceUnavailable)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	from := origin(r)
	switch r.Method + " " + r.URL.Path {
	case "GET /.well-known/oauth-protected-resource", "GET /.well-known/oauth-protected-resource/mcp":
		writeJSON(w, http.StatusOK, map[string]any{"resource": from + "/mcp", "authorization_servers": []string{from}})
	case "GET /.well-known/oauth-authorization-server":
		writeJSON(w, http.StatusOK, map[string]any{
			"issuer":                                from,
			"authorization_endpoint":                from + "/oauth/authorize",
			"token_endpoint":                        from + "/oauth/token",
			"registration_endpoint":                 from + "/oauth/register",
			"response_types_supported":              []string{"code"},
			"grant_types_supported":                 []string{"authorization_code", "refresh_token"},
			"code_challenge_methods_supported":      []string{"S256"},
			"token_endpoint_auth_methods_supported": []string{"none"},
		})
	case "POST /oauth/register":
		register(w, r)
	case "GET /oauth/authorize", "POST /oauth/authorize":
		authorize(w, r, key)
	case "POST /oauth/token":
		token(w, r, key)
	default:
		http.NotFound(w, r)
	}
}

func register(w http.ResponseWriter, r *http.Request) {
	var in struct {
		RedirectURIs []string `json:"redirect_uris"`
	}
	err := json.NewDecoder(r.Body).Decode(&in)
	stranger := func(uri string) bool { return !slices.Contains(callbacks, uri) }
	if err != nil || len(in.RedirectURIs) == 0 || slices.ContainsFunc(in.RedirectURIs, stranger) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_redirect_uri", "error_description": "Only Claude's own callbacks are allowed."})
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"client_id":                  rand.Text(),
		"redirect_uris":              in.RedirectURIs,
		"grant_types":                []string{"authorization_code", "refresh_token"},
		"response_types":             []string{"code"},
		"token_endpoint_auth_method": "none",
	})
}

var page = template.Must(template.New("").Parse(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Connect Claude to MD AI's WhatsApp</title>
<style>
:root { color-scheme: light dark }
body { font: 16px/1.5 system-ui, sans-serif; max-width: 26rem; margin: 10vh auto; padding: 0 1rem }
h1 { font-size: 1.4rem }
input, button { font: inherit; box-sizing: border-box; width: 100%; padding: .6rem; margin: .3rem 0 1rem }
</style>
</head>
<body>
<main>
<h1>Connect Claude to MD AI's WhatsApp</h1>
{{if .Refused}}<p role="alert">{{.Refused}}</p>
{{else}}<p>Claude will be able to read the WhatsApp messages of the MD AI number and send messages as MD AI.</p>
<p>Access goes to the Claude account that started this at {{.Host}}. Continue only if you just pressed Connect yourself.</p>
<form method="post" action="/oauth/authorize">
{{range $name, $value := .Ask}}<input type="hidden" name="{{$name}}" value="{{$value}}">
{{end}}{{if .WrongKey}}<p role="alert">Wrong key</p>
{{end}}<label for="key">Key</label>
<input type="password" id="key" name="key" required autofocus>
<button type="submit">Connect</button>
</form>
{{end}}</main>
</body>
</html>
`))

type pageData struct {
	Refused  string
	WrongKey bool
	Ask      map[string]string
	Host     string // of the checked redirect_uri
}

// authorize shows the page (GET) and takes the key from it (POST). Both check the whole request: a POST can come without
// the page.
func authorize(w http.ResponseWriter, r *http.Request, key string) {
	h := w.Header()
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'")
	h.Set("Cache-Control", "no-store")
	h.Set("Referrer-Policy", "no-referrer")
	show := func(status int, data pageData) {
		w.WriteHeader(status)
		page.Execute(w, data)
	}

	err := r.ParseForm()
	form := r.Form
	if r.Method == http.MethodPost {
		form = r.PostForm // never a key from the address
	}
	challenge, badChallenge := base64.RawURLEncoding.Strict().DecodeString(form.Get("code_challenge"))
	if err != nil || form.Get("response_type") != "code" || form.Get("client_id") == "" ||
		!slices.Contains(callbacks, form.Get("redirect_uri")) || form.Get("code_challenge_method") != "S256" ||
		badChallenge != nil || len(challenge) != sha256.Size || len(form.Get("code_challenge")) != 43 {
		show(http.StatusBadRequest, pageData{Refused: "This connection request is not valid. Remove the connector in Claude and add it again."})
		return
	}
	if otherResource(r, form) {
		show(http.StatusBadRequest, pageData{Refused: "This connection request is for another server (invalid_target)."})
		return
	}

	if r.Method == http.MethodGet || !sameKey(form.Get("key"), key) {
		back, _ := url.Parse(form.Get("redirect_uri")) // one of callbacks: parses
		data := pageData{WrongKey: r.Method == http.MethodPost, Ask: map[string]string{}, Host: back.Host}
		for _, name := range []string{"response_type", "client_id", "redirect_uri", "state", "code_challenge", "code_challenge_method", "resource"} {
			if form.Has(name) {
				data.Ask[name] = form.Get(name)
			}
		}
		status := http.StatusOK
		if data.WrongKey {
			status = http.StatusUnauthorized
		}
		show(status, data)
		return
	}

	back := url.Values{"code": {sign(key, "code", claims{
		Challenge: form.Get("code_challenge"), Redirect: form.Get("redirect_uri"), Client: form.Get("client_id"),
	}, time.Now())}}
	if form.Has("state") {
		back.Set("state", form.Get("state"))
	}
	http.Redirect(w, r, form.Get("redirect_uri")+"?"+back.Encode(), http.StatusFound)
}

// token swaps a code, or a refresh token, for an access token.
func token(w http.ResponseWriter, r *http.Request, key string) {
	refuse := func(why string) { writeJSON(w, http.StatusBadRequest, map[string]string{"error": why}) }
	if r.ParseForm() != nil {
		refuse("invalid_request")
		return
	}
	form, now := r.PostForm, time.Now()
	if otherResource(r, form) {
		refuse("invalid_target")
		return
	}
	var c claims
	var ok bool
	switch form.Get("grant_type") {
	case "authorization_code":
		c, ok = verify(key, "code", form.Get("code"), now)
		sum := sha256.Sum256([]byte(form.Get("code_verifier")))
		challenge := base64.RawURLEncoding.EncodeToString(sum[:])
		ok = ok && c.Client == form.Get("client_id") && c.Redirect == form.Get("redirect_uri") &&
			subtle.ConstantTimeCompare([]byte(challenge), []byte(c.Challenge)) == 1
	case "refresh_token":
		c, ok = verify(key, "refresh", form.Get("refresh_token"), now)
		ok = ok && (!form.Has("client_id") || c.Client == form.Get("client_id"))
	default:
		refuse("unsupported_grant_type")
		return
	}
	if !ok {
		refuse("invalid_grant")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"access_token":  sign(key, "access", claims{Client: c.Client}, now),
		"token_type":    "Bearer",
		"expires_in":    int(lives["access"].Seconds()),
		"refresh_token": sign(key, "refresh", claims{Client: c.Client}, now),
	})
}
