//! Webhook service: Evolution API allows one webhook per instance, so every instance points here and this service
//! sends each message on to the addresses registered for that instance.
//!
//!   POST /webhook/<instance>      Authorization: Bearer JOB_SECRET      (what Evolution calls)
//!   GET  /                        the page that manages it; it asks for the JOB_SECRET
//!
//! A rule says: a message that one of these numbers (one-to-one) or one of these groups writes to this instance's
//! WhatsApp goes, as it came, to this address. Rules are made on the page and kept in RULES_FILE. An address is a path
//! on the business flow app ("/api/...", after LASER_BUSINESS_FLOW_APP_BASEURL) or the full address of another
//! webhook; only the business flow app is sent the JOB_SECRET. Everything else (another sender, our own message,
//! every other event) is answered 200 and dropped here, so nothing else of that WhatsApp leaves this machine.
//! A message that is wanted is answered 202 at once and sent on.
//! With MESSAGES_DATABASE_URL every message, wanted or not, is saved in that database first (store.rs).

mod store;

use std::{
    collections::{BTreeMap, VecDeque},
    env, fs,
    path::{Path as FilePath, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Request, State},
    http::{
        header::{AUTHORIZATION, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_SECURITY_POLICY, CONTENT_TYPE},
        HeaderMap, HeaderName, StatusCode,
    },
    middleware::{from_fn, Next},
    response::Response,
    routing::{delete, get, post},
    Router,
};
use reqwest::{Method, Url};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// A WhatsApp file comes as base64 inside the message: 25 MB of file is about 34 MB of text.
const MAX_BODY: usize = 40 * 1024 * 1024;
/// The app may read a file with the AI before it answers.
const SEND_TIMEOUT: Duration = Duration::from_secs(310);
/// Waits before the second, third and fourth try of a message the app did not take.
const RETRY: [Duration; 3] = [Duration::from_secs(5), Duration::from_secs(30), Duration::from_secs(120)];
/// How many of the last sends the page shows.
const RECENT: usize = 100;
const EVOLUTION_TIMEOUT: Duration = Duration::from_secs(20);
/// Evolution asks WhatsApp for the groups live: over a minute for a large account.
const GROUPS_TIMEOUT: Duration = Duration::from_secs(180);

/// A message from one of `numbers` (one-to-one) or in one of `groups`, on this instance's WhatsApp, goes to `url`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Rule {
    #[serde(default)]
    id: u64,
    #[serde(default)]
    name: String,
    /// The name in this service's address: /webhook/<instance>.
    instance: String,
    /// The last 10 digits of each number.
    #[serde(default)]
    numbers: Vec<String>,
    #[serde(default)]
    groups: Vec<Group>,
    /// A path on the business flow app ("/api/..."), or the full address of another webhook.
    url: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Group {
    /// WhatsApp's id of the group: "...@g.us".
    id: String,
    #[serde(default)]
    name: String,
}

/// One message sent on to one rule's address, as the page shows it.
#[derive(Clone, Serialize)]
struct Sent {
    n: u64,
    at: u64,
    instance: String,
    rule: String,
    message_id: String,
    tries: u32,
    /// The app's last answer; 0 while none has come.
    status: u16,
    note: String,
    done: bool,
}

/// What came in for an instance since the service started.
#[derive(Clone, Default, Serialize)]
struct Count {
    received: u64,
    sent: u64,
    last: u64,
}

struct App {
    secret: String,
    rules: Mutex<Vec<Rule>>,
    /// Where the rules are kept.
    file: PathBuf,
    /// The last sends, newest last, and the counts per instance: in memory only.
    recent: Mutex<VecDeque<Sent>>,
    counts: Mutex<BTreeMap<String, Count>>,
    http: reqwest::Client,
    retry: Vec<Duration>,
    /// Evolution's address and API key; None while either is not set.
    evolution: Option<(String, String)>,
    /// The business flow app's address (LASER_BUSINESS_FLOW_APP_BASEURL) without a "/" at its end; empty while not set.
    base: String,
    /// This service's address as Evolution reaches it.
    own: String,
    /// Where every message is saved; None while MESSAGES_DATABASE_URL is not set.
    store: Option<store::Store>,
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn digits(s: &str) -> String {
    s.chars().filter(char::is_ascii_digit).collect()
}

/// The last 10 digits, so 98..., 9198... and +91 98... are the same number; None for less than 10.
fn tail(number: &str) -> Option<String> {
    let d = digits(number);
    (d.len() >= 10).then(|| d[d.len() - 10..].to_string())
}

/// What the page and the log call a rule.
fn label(rule: &Rule) -> String {
    if rule.name.is_empty() { rule.url.clone() } else { rule.name.clone() }
}

/// A rule as it was typed on the page, made tidy; or what is wrong with it, in words for the page.
fn tidy(mut rule: Rule) -> Result<Rule, String> {
    let short = |s: &str, max: usize| s.trim().chars().take(max).collect::<String>();
    rule.name = short(&rule.name, 80);
    rule.instance = rule.instance.trim().to_string();
    rule.url = rule.url.trim().to_string();
    if rule.instance.is_empty() || rule.instance.len() > 100 {
        return Err("Choose the instance.".into());
    }
    let path = rule.url.starts_with('/') && !rule.url.chars().any(|c| c.is_whitespace() || c.is_control());
    let full = Url::parse(&rule.url).is_ok_and(|u| matches!(u.scheme(), "http" | "https") && u.host_str().is_some());
    if !(path || full) || rule.url.len() > 500 {
        return Err("Give a path (/api/...) or an address that starts with http:// or https://.".into());
    }
    let mut numbers = Vec::new();
    for n in rule.numbers.iter().filter(|n| !n.trim().is_empty()) {
        let Some(number) = tail(n) else { return Err(format!("{} is not a phone number (10 digits or more).", short(n, 40))) };
        if !numbers.contains(&number) {
            numbers.push(number);
        }
    }
    let mut groups: Vec<Group> = Vec::new();
    for g in &rule.groups {
        let id = g.id.trim();
        if !id.ends_with("@g.us") || id.len() > 100 {
            return Err(format!("{} is not a group id (it ends with @g.us).", short(id, 40)));
        }
        if !groups.iter().any(|x| x.id == id) {
            groups.push(Group { id: id.to_string(), name: short(&g.name, 100) });
        }
    }
    if numbers.is_empty() && groups.is_empty() {
        return Err("Give at least one number or group.".into());
    }
    Ok(Rule { numbers, groups, ..rule })
}

/// The rules in the file; none when there is no file yet. A file that cannot be read stops the service: starting
/// without rules would drop every message, and the next change on the page would write over the file.
fn load(file: &FilePath) -> Vec<Rule> {
    match fs::read(file) {
        Ok(text) => serde_json::from_slice(&text).unwrap_or_else(|e| panic!("{} is not a list of rules: {e}", file.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => panic!("{} cannot be read: {e}", file.display()),
    }
}

/// Written beside the file and moved over it, so a stop half-way never leaves half a file.
fn save(file: &FilePath, rules: &[Rule]) -> std::io::Result<()> {
    if let Some(dir) = file.parent().filter(|d| !d.as_os_str().is_empty()) {
        fs::create_dir_all(dir)?;
    }
    let beside = file.with_extension("tmp");
    fs::write(&beside, serde_json::to_vec_pretty(rules)?)?;
    fs::rename(beside, file)
}

/// `base` with these parts added to its path, each one escaped (an instance's name may hold a space or a slash).
fn address(base: &str, parts: &[&str]) -> Option<Url> {
    let mut url = Url::parse(base).ok()?;
    url.path_segments_mut().ok()?.pop_if_empty().extend(parts);
    Some(url)
}

impl App {
    fn from_env() -> Self {
        let var = |name: &str| env::var(name).map(|v| v.trim().to_string()).unwrap_or_default();
        let or = |name: &str, default: &str| Some(var(name)).filter(|v| !v.is_empty()).unwrap_or_else(|| default.to_string());
        let file = PathBuf::from(or("RULES_FILE", "rules.json"));
        let (evolution, key) = (var("EVOLUTION_URL"), var("EVOLUTION_API_KEY"));
        let database = var("MESSAGES_DATABASE_URL");
        App {
            // the error is not shown: it may hold the address, and so the password
            store: (!database.is_empty()).then(|| store::Store::new(&database).unwrap_or_else(|_| panic!("MESSAGES_DATABASE_URL is not a Postgres address"))),
            secret: var("JOB_SECRET"),
            rules: Mutex::new(load(&file)),
            file,
            recent: Mutex::default(),
            counts: Mutex::default(),
            http: reqwest::Client::new(),
            retry: RETRY.to_vec(),
            evolution: (!evolution.is_empty() && !key.is_empty()).then_some((evolution, key)),
            base: var("LASER_BUSINESS_FLOW_APP_BASEURL").trim_end_matches('/').to_string(),
            own: or("WEBHOOK_URL", "http://webhook:6027"),
        }
    }

    /// The address an instance's webhook must have to come here.
    fn own_address(&self, instance: &str) -> Option<String> {
        address(&self.own, &["webhook", instance]).map(String::from)
    }

    /// Where a rule's address is, and whether the JOB_SECRET goes with the message: it goes only to the business
    /// flow app. None for a path while that app's address is not set.
    fn target(&self, url: &str) -> Option<(String, bool)> {
        if url.starts_with('/') {
            return (!self.base.is_empty()).then(|| (format!("{}{url}", self.base), true));
        }
        let origin = |u: &str| Url::parse(u).ok().map(|u| u.origin());
        Some((url.to_string(), !self.base.is_empty() && origin(url) == origin(&self.base)))
    }

    /// The rules as the page shows them: each with where its messages go ("to", null while that is not set) and
    /// whether the JOB_SECRET goes with them ("secret").
    fn views(&self, rules: &[Rule]) -> Value {
        let view = |r: &Rule| {
            let target = self.target(&r.url);
            let mut view = json!(r);
            view["to"] = json!(target.as_ref().map(|t| &t.0));
            view["secret"] = json!(target.is_some_and(|t| t.1));
            view
        };
        rules.iter().map(view).collect()
    }

    /// Changes the rules and keeps them; when the file cannot be written nothing is changed.
    fn change(&self, edit: impl FnOnce(&mut Vec<Rule>)) -> Reply {
        let mut rules = self.rules.lock().unwrap();
        let mut next = rules.clone();
        edit(&mut next);
        match save(&self.file, &next) {
            Ok(()) => {
                *rules = next;
                reply(StatusCode::OK, json!({ "ok": true, "rules": self.views(&rules) }))
            }
            Err(e) => reply(StatusCode::INTERNAL_SERVER_ERROR, json!({ "ok": false, "error": format!("The rules could not be saved: {e}") })),
        }
    }

    /// A send that is starting, added to the last sends; its number there.
    fn started(&self, rule: &Rule, id: &str) -> u64 {
        let mut recent = self.recent.lock().unwrap();
        let n = recent.back().map_or(1, |s| s.n + 1);
        if recent.len() == RECENT {
            recent.pop_front();
        }
        recent.push_back(Sent { n, at: now(), instance: rule.instance.clone(), rule: label(rule), message_id: id.to_string(), tries: 0, status: 0, note: String::new(), done: false });
        n
    }

    fn tried(&self, n: u64, tries: u32, status: u16, note: &str, done: bool) {
        if let Some(s) = self.recent.lock().unwrap().iter_mut().find(|s| s.n == n) {
            (s.tries, s.status, s.note, s.done) = (tries, status, note.to_string(), done);
        }
    }
}

/// Compared without stopping at the first different byte. No secret set = closed.
fn same_secret(given: &str, secret: &str) -> bool {
    !secret.is_empty() && given.len() == secret.len() && given.bytes().zip(secret.bytes()).fold(0, |d, (a, b)| d | (a ^ b)) == 0
}

fn authorized(headers: &HeaderMap, secret: &str) -> bool {
    let given = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer ")).unwrap_or("");
    same_secret(given, secret)
}

// Only what is needed to know the sender is read; the rest of the body (the file) is skipped, not copied.
#[derive(Deserialize)]
struct Hook {
    #[serde(default)]
    event: Option<String>,
    #[serde(default)]
    data: Data,
}
#[derive(Deserialize, Default)]
struct Data {
    #[serde(default)]
    key: Key,
}
#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct Key {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    from_me: Option<bool>,
    #[serde(default)]
    remote_jid: Option<String>,
    // The phone number when remoteJid is a "@lid" id (which of the two a version of Evolution sends differs).
    #[serde(default)]
    remote_jid_alt: Option<String>,
    #[serde(default)]
    sender_pn: Option<String>,
}

/// Where a message was written: a one-to-one chat (the other person's number, the last 10 digits, in each form
/// Evolution gave it) or a group.
#[derive(Debug, PartialEq)]
enum Chat {
    Person(Vec<String>),
    Group(String),
}

/// A message from someone else: its id and where it was written; else why it is dropped.
type Message = Result<(String, Chat), &'static str>;

fn message(body: &[u8]) -> Message {
    let Ok(hook) = serde_json::from_slice::<Hook>(body) else { return Err("not a message") };
    if hook.event.as_deref() != Some("messages.upsert") {
        return Err("not a message");
    }
    let key = hook.data.key;
    if key.from_me == Some(true) {
        return Err("our own message");
    }
    let id = key.id.unwrap_or_default();
    if let Some(group) = key.remote_jid.as_ref().filter(|j| j.ends_with("@g.us")) {
        return Ok((id, Chat::Group(group.clone())));
    }
    let jids = [key.remote_jid, key.remote_jid_alt, key.sender_pn];
    let phone = |j: &String| j.strip_suffix("@s.whatsapp.net").and_then(|n| tail(n.split(':').next().unwrap_or("")));
    Ok((id, Chat::Person(jids.iter().flatten().filter_map(phone).collect())))
}

/// Whether a rule gets a message written there.
fn wanted(chat: &Chat, rule: &Rule) -> bool {
    match chat {
        Chat::Person(numbers) => numbers.iter().any(|n| rule.numbers.contains(n)),
        Chat::Group(id) => rule.groups.iter().any(|g| &g.id == id),
    }
}

fn log(fields: Value) {
    println!("{fields}");
}

/// Sends a message on to one rule's address; tried again after a failure to connect, a 5xx or a 429. Other answers are final.
// shortcut: kept in memory only, so a restart loses a message still being sent or waiting for its next try;
// move to a queue (RabbitMQ is next door) when that ever loses a message.
// shortcut: only the business flow app is sent a secret, and another webhook none;
// give a rule a header of its own when another app needs one.
async fn send(app: Arc<App>, rule: Rule, url: String, with_secret: bool, n: u64, id: String, body: Bytes) {
    let tries = app.retry.len() + 1;
    for t in 1..=tries {
        let mut req = app.http.post(&url).timeout(SEND_TIMEOUT).header(CONTENT_TYPE, "application/json").body(body.clone());
        if with_secret {
            req = req.bearer_auth(&app.secret);
        }
        let (status, again, note) = match req.send().await {
            Ok(res) => {
                let status = res.status();
                // an answer of 400 or more says why in a few words; a good answer may hold a person's details and is not kept
                let note = if status.as_u16() >= 400 { res.text().await.unwrap_or_default().chars().take(300).collect() } else { String::new() };
                (status.as_u16(), status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS, note)
            }
            Err(e) => (0, true, e.without_url().to_string()),
        };
        let done = !again || t == tries;
        log(json!({ "rule": rule.id, "name": rule.name, "message_id": id, "try": t, "status": status, "note": note, "done": done }));
        app.tried(n, t as u32, status, &note, done);
        if done {
            return;
        }
        tokio::time::sleep(app.retry[t - 1]).await;
    }
}

type Reply = (StatusCode, [(HeaderName, &'static str); 1], String);

fn reply(status: StatusCode, body: Value) -> Reply {
    (status, [(CONTENT_TYPE, "application/json")], body.to_string())
}

fn refused() -> Reply {
    reply(StatusCode::UNAUTHORIZED, json!({ "ok": false, "error": "unauthorized" }))
}

fn failed((status, why): (StatusCode, String)) -> Reply {
    reply(status, json!({ "ok": false, "error": why }))
}

/// One line for every call to /webhook, the refused and the too large ones too: never what is in it.
async fn seen(req: Request, next: Next) -> Response {
    let path = req.uri().path().to_string();
    let bytes = req.headers().get(CONTENT_LENGTH).and_then(|v| v.to_str().ok()).and_then(|v| v.parse::<u64>().ok());
    let began = Instant::now();
    let res = next.run(req).await;
    let note = match res.status() {
        StatusCode::UNAUTHORIZED => "the secret is missing or is not DASHBOARD_JOB_SECRET",
        StatusCode::PAYLOAD_TOO_LARGE => "too large: the message is not saved",
        _ => "",
    };
    log(json!({ "received": path, "bytes": bytes, "status": res.status().as_u16(), "ms": began.elapsed().as_millis() as u64, "note": note }));
    res
}

/// What Evolution calls for every message of an instance.
async fn take(State(app): State<Arc<App>>, Path(instance): Path<String>, headers: HeaderMap, body: Bytes) -> Reply {
    if !authorized(&headers, &app.secret) {
        return refused();
    }
    // saved first: when it cannot be, nothing is sent on, and the 503 has Evolution post it again
    match app.store.as_ref().zip(store::row(&body, now() as i64)) {
        Some((store, row)) => match store.save(&instance, &row).await {
            Ok(new) => log(json!({ "saved": new, "note": if new { "" } else { "it was there already" }, "instance": instance, "message_id": row.message_id, "type": row.kind, "group": row.is_group, "from_me": row.from_me })),
            Err(e) => {
                log(json!({ "error": "the message could not be saved", "kind": store::kind_of(&e), "instance": instance, "message_id": row.message_id }));
                return reply(StatusCode::SERVICE_UNAVAILABLE, json!({ "ok": false, "error": "the message could not be saved" }));
            }
        },
        None => log(json!({ "saved": false, "note": if app.store.is_none() { "MESSAGES_DATABASE_URL is not set" } else { "not a message" }, "instance": instance })),
    }
    let rules: Vec<Rule> = app.rules.lock().unwrap().iter().filter(|r| r.instance == instance).cloned().collect();
    let msg = message(&body);
    let to: Vec<&Rule> = match &msg {
        Ok((_, chat)) => rules.iter().filter(|r| wanted(chat, r)).collect(),
        Err(_) => Vec::new(),
    };
    let id = msg.as_ref().map(|(id, _)| id.clone()).unwrap_or_default();
    let (mut sent, mut not_set) = (Vec::new(), false);
    for rule in &to {
        let Some((url, with_secret)) = app.target(&rule.url) else {
            not_set = true;
            continue;
        };
        let n = app.started(rule, &id);
        sent.push(label(rule));
        tokio::spawn(send(app.clone(), (*rule).clone(), url, with_secret, n, id.clone(), body.clone()));
    }
    {
        let mut counts = app.counts.lock().unwrap();
        let count = counts.entry(instance).or_default();
        count.received += 1;
        count.sent += u64::from(!sent.is_empty());
        count.last = now();
    }
    if let Err(why) = msg {
        return reply(StatusCode::OK, json!({ "ok": true, "dropped": why }));
    }
    if to.is_empty() {
        let why = if rules.is_empty() { "no rule for this instance" } else { "no rule for this sender" };
        return reply(StatusCode::OK, json!({ "ok": true, "dropped": why }));
    }
    if sent.is_empty() && not_set {
        // a 5xx: Evolution sends the message again later, when the address may be set
        return reply(StatusCode::SERVICE_UNAVAILABLE, json!({ "ok": false, "error": "LASER_BUSINESS_FLOW_APP_BASEURL is not set" }));
    }
    reply(StatusCode::ACCEPTED, json!({ "ok": true, "forwarded": sent }))
}

/// The page holds nothing secret: everything it shows it asks for with the JOB_SECRET typed into it.
async fn page() -> ([(HeaderName, &'static str); 3], &'static str) {
    const POLICY: &str = "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";
    ([(CONTENT_TYPE, "text/html; charset=utf-8"), (CONTENT_SECURITY_POLICY, POLICY), (CACHE_CONTROL, "no-store")], include_str!("ui.html"))
}

/// What the page shows without asking Evolution: the rules, the last sends and what came in per instance.
async fn state(State(app): State<Arc<App>>, headers: HeaderMap) -> Reply {
    if !authorized(&headers, &app.secret) {
        return refused();
    }
    let body = json!({
        "ok": true,
        "rules": app.views(&app.rules.lock().unwrap()),
        "recent": *app.recent.lock().unwrap(),
        "counts": *app.counts.lock().unwrap(),
        "evolution": app.evolution.is_some(),
        "app": (!app.base.is_empty()).then_some(&app.base),
    });
    reply(StatusCode::OK, body)
}

/// A new rule, or with the id of a rule the new wording of that rule.
async fn save_rule(State(app): State<Arc<App>>, headers: HeaderMap, body: Bytes) -> Reply {
    if !authorized(&headers, &app.secret) {
        return refused();
    }
    let rule = match serde_json::from_slice::<Rule>(&body).map_err(|_| "That is not a rule.".to_string()).and_then(tidy) {
        Ok(rule) => rule,
        Err(why) => return failed((StatusCode::UNPROCESSABLE_ENTITY, why)),
    };
    app.change(|rules| match rules.iter_mut().find(|r| rule.id != 0 && r.id == rule.id) {
        Some(old) => *old = rule,
        None => {
            let id = rules.iter().map(|r| r.id).max().unwrap_or(0) + 1;
            rules.push(Rule { id, ..rule });
        }
    })
}

async fn delete_rule(State(app): State<Arc<App>>, Path(id): Path<u64>, headers: HeaderMap) -> Reply {
    if !authorized(&headers, &app.secret) {
        return refused();
    }
    app.change(|rules| rules.retain(|r| r.id != id))
}

/// One call to Evolution's API: its answer, or the status and the words for the page.
async fn evolution(app: &App, method: Method, parts: &[&str], query: &[(&str, &str)], body: Option<Value>, timeout: Duration) -> Result<Value, (StatusCode, String)> {
    let Some((base, key)) = &app.evolution else {
        return Err((StatusCode::SERVICE_UNAVAILABLE, "Evolution is not set: this service needs EVOLUTION_URL and EVOLUTION_API_KEY.".into()));
    };
    let Some(mut url) = address(base, parts) else {
        return Err((StatusCode::SERVICE_UNAVAILABLE, "EVOLUTION_URL is not an address.".into()));
    };
    for (name, value) in query {
        url.query_pairs_mut().append_pair(name, value);
    }
    let mut req = app.http.request(method, url).timeout(timeout).header("apikey", key);
    if let Some(body) = body {
        req = req.header(CONTENT_TYPE, "application/json").body(body.to_string());
    }
    let res = req.send().await.map_err(|e| (StatusCode::BAD_GATEWAY, format!("Evolution did not answer: {}", e.without_url())))?;
    let status = res.status();
    let text = res.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err((StatusCode::BAD_GATEWAY, format!("Evolution answered {}: {}", status.as_u16(), text.chars().take(200).collect::<String>())));
    }
    Ok(serde_json::from_str(&text).unwrap_or(Value::Null))
}

/// What the page may know of an instance's webhook: its address, and whether it is this service set the right way.
/// Its headers are never passed on: they hold a secret, ours or another app's.
fn hook_view(app: &App, instance: &str, hook: &Value) -> Value {
    let url = hook["url"].as_str().unwrap_or("");
    if url.is_empty() {
        return Value::Null;
    }
    let on = |a: &str, b: &str| hook[a].as_bool().or_else(|| hook[b].as_bool()).unwrap_or(false);
    let enabled = hook["enabled"].as_bool().unwrap_or(false);
    let here = app.own_address(instance).as_deref() == Some(url);
    // a version of Evolution that does not show the headers is taken at its word
    let secret = hook["headers"].as_object().is_none_or(|h| h.get("Authorization").and_then(Value::as_str) == Some(&format!("Bearer {}", app.secret)));
    let events = hook["events"].as_array().is_some_and(|e| e.iter().any(|x| x.as_str() == Some("MESSAGES_UPSERT")));
    let right = here && enabled && secret && events && on("webhookBase64", "base64") && !on("webhookByEvents", "byEvents");
    json!({ "url": url, "enabled": enabled, "here": here, "right": right })
}

/// Evolution's instances, each with its webhook.
async fn instances(State(app): State<Arc<App>>, headers: HeaderMap) -> Reply {
    if !authorized(&headers, &app.secret) {
        return refused();
    }
    let list = match evolution(&app, Method::GET, &["instance", "fetchInstances"], &[], None, EVOLUTION_TIMEOUT).await {
        Ok(list) => list,
        Err(e) => return failed(e),
    };
    let mut out = Vec::new();
    for i in list.as_array().into_iter().flatten() {
        // "name" in Evolution 2, "instance.instanceName" in Evolution 1
        let Some(name) = i["name"].as_str().or_else(|| i["instance"]["instanceName"].as_str()) else { continue };
        let state = i["connectionStatus"].as_str().or_else(|| i["instance"]["status"].as_str()).unwrap_or("");
        let hook = match evolution(&app, Method::GET, &["webhook", "find", name], &[], None, EVOLUTION_TIMEOUT).await {
            Ok(hook) => hook,
            Err(e) => return failed(e),
        };
        out.push(json!({ "name": name, "state": state, "webhook": hook_view(&app, name, &hook) }));
    }
    reply(StatusCode::OK, json!({ "ok": true, "instances": out }))
}

/// Points an instance's webhook at this service. An instance has one webhook, so one that points elsewhere is
/// replaced only when the page says so ({"replace": true}), and its old address is written to the log.
async fn point(State(app): State<Arc<App>>, Path(instance): Path<String>, headers: HeaderMap, body: Bytes) -> Reply {
    if !authorized(&headers, &app.secret) {
        return refused();
    }
    let Some(own) = app.own_address(&instance) else {
        return failed((StatusCode::SERVICE_UNAVAILABLE, "WEBHOOK_URL is not an address.".into()));
    };
    let replace = serde_json::from_slice::<Value>(&body).ok().and_then(|v| v["replace"].as_bool()).unwrap_or(false);
    let was = match evolution(&app, Method::GET, &["webhook", "find", &instance], &[], None, EVOLUTION_TIMEOUT).await {
        Ok(hook) => hook["url"].as_str().unwrap_or("").to_string(),
        Err(e) => return failed(e),
    };
    let elsewhere = !was.is_empty() && was != own;
    if elsewhere && !replace {
        return reply(StatusCode::CONFLICT, json!({ "ok": false, "error": "This instance's webhook points elsewhere.", "url": was }));
    }
    let set = json!({ "webhook": {
        "enabled": true, "url": own, "byEvents": false, "base64": true,
        "headers": { "Authorization": format!("Bearer {}", app.secret) }, "events": ["MESSAGES_UPSERT"],
    } });
    if let Err(e) = evolution(&app, Method::POST, &["webhook", "set", &instance], &[], Some(set), EVOLUTION_TIMEOUT).await {
        return failed(e);
    }
    if elsewhere {
        log(json!({ "instance": instance, "webhook_was": was }));
    }
    // read again, so the page shows what Evolution kept and not what was asked for
    match evolution(&app, Method::GET, &["webhook", "find", &instance], &[], None, EVOLUTION_TIMEOUT).await {
        Ok(hook) => reply(StatusCode::OK, json!({ "ok": true, "webhook": hook_view(&app, &instance, &hook) })),
        Err(e) => failed(e),
    }
}

/// The groups an instance's WhatsApp is in, by name.
async fn groups(State(app): State<Arc<App>>, Path(instance): Path<String>, headers: HeaderMap) -> Reply {
    if !authorized(&headers, &app.secret) {
        return refused();
    }
    let list = match evolution(&app, Method::GET, &["group", "fetchAllGroups", &instance], &[("getParticipants", "false")], None, GROUPS_TIMEOUT).await {
        Ok(list) => list,
        Err(e) => return failed(e),
    };
    let mut out: Vec<Group> = list
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|g| {
            let id = g["id"].as_str().filter(|id| id.ends_with("@g.us"))?;
            Some(Group { id: id.to_string(), name: g["subject"].as_str().unwrap_or("").trim().to_string() })
        })
        .collect();
    out.sort_by_key(|g| g.name.to_lowercase());
    reply(StatusCode::OK, json!({ "ok": true, "groups": out }))
}

fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/", get(page))
        .route("/health", get(|| async { "ok" }))
        .route("/webhook/{instance}", post(take).layer(from_fn(seen)))
        .route("/api/state", get(state))
        .route("/api/rules", post(save_rule))
        .route("/api/rules/{id}", delete(delete_rule))
        .route("/api/instances", get(instances))
        .route("/api/instances/{instance}/webhook", post(point))
        .route("/api/instances/{instance}/groups", get(groups))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(app)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let app = App::from_env();
    let port: u16 = env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(6027);
    log(json!({ "rules": app.rules.lock().unwrap().len(), "rules_file": app.file.display().to_string(), "evolution_set": app.evolution.is_some(), "saves_messages": app.store.is_some(), "own_address": app.own }));
    if app.secret.is_empty() {
        log(json!({ "warning": "JOB_SECRET is not set: every request is refused" }));
    }
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await.expect("the port is free");
    log(json!({ "listening": port }));
    let app = Arc::new(app);
    // beside the service, so a slow database does not hold up its start
    let checked = app.clone();
    tokio::spawn(async move {
        let Some(store) = &checked.store else { return log(json!({ "warning": "MESSAGES_DATABASE_URL is not set: no message is saved" })) };
        match store.check().await {
            Ok(place) => log(json!({ "database": "ready", "table": format!("{place}.whatsapp_messages") })),
            Err(e) => log(json!({ "error": "the database cannot be used", "kind": store::kind_of(&e), "note": "tried again with the next message" })),
        }
    });
    axum::serve(listener, router(app)).await.expect("the server runs");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    const HR: &str = "919000000101";
    const SALES: &str = "919000000202";
    const TEAM: &str = "120363000000000001@g.us";

    /// An Evolution "messages.upsert" (invented numbers and ids) with a file of `size` base64 characters.
    fn upsert(key: Value, size: usize) -> Vec<u8> {
        json!({
            "event": "messages.upsert", "instance": "puja",
            "data": { "key": key, "pushName": "HR Desk", "messageType": "documentMessage", "messageTimestamp": 1798434000,
                      "message": { "documentMessage": { "fileName": "cv.pdf", "mimetype": "application/pdf" }, "base64": "A".repeat(size) } }
        })
        .to_string()
        .into_bytes()
    }
    fn from(number: &str) -> Value {
        json!({ "remoteJid": format!("{number}@s.whatsapp.net"), "fromMe": false, "id": "3EB0TEST01" })
    }
    fn in_group(group: &str) -> Value {
        json!({ "remoteJid": group, "participant": format!("{HR}@s.whatsapp.net"), "fromMe": false, "id": "3EB0GROUP1" })
    }
    fn rule(name: &str, url: &str, numbers: &[&str], groups: &[&str]) -> Rule {
        Rule {
            id: 0,
            name: name.into(),
            instance: "puja".into(),
            numbers: numbers.iter().filter_map(|n| tail(n)).collect(),
            groups: groups.iter().map(|g| Group { id: g.to_string(), name: String::new() }).collect(),
            url: url.into(),
        }
    }

    #[test]
    fn a_number_is_its_last_ten_digits() {
        let numbers: Vec<String> = "+91 90000 00101, 9000000102,123,".split(',').filter_map(tail).collect();
        assert_eq!(numbers, ["9000000101", "9000000102"]);
    }

    #[test]
    fn the_secret_must_be_the_same_and_set() {
        assert!(same_secret("s3cret", "s3cret"));
        assert!(!same_secret("s3creT", "s3cret"));
        assert!(!same_secret("s3cre", "s3cret"));
        assert!(!same_secret("", ""));
    }

    #[test]
    fn a_message_is_read_as_a_person_or_a_group_and_a_rule_wants_only_its_own() {
        let hr = rule("hr", "http://app.example.com/hr", &[HR], &[]);
        let team = rule("team", "http://app.example.com/team", &[], &[TEAM]);
        let wants = |body: &[u8], rule: &Rule| message(body).map(|(id, chat)| (id, wanted(&chat, rule)));
        assert_eq!(wants(&upsert(from(HR), 10), &hr), Ok(("3EB0TEST01".into(), true)));
        assert_eq!(wants(&upsert(from(HR), 10), &team), Ok(("3EB0TEST01".into(), false)));
        // a "@lid" id, with the phone number beside it
        let lid = json!({ "remoteJid": "111222333@lid", "remoteJidAlt": format!("{HR}:12@s.whatsapp.net"), "id": "A1" });
        assert_eq!(wants(&upsert(lid, 10), &hr), Ok(("A1".into(), true)));
        assert_eq!(wants(&upsert(from("919000000999"), 10), &hr), Ok(("3EB0TEST01".into(), false)));
        // the number as a "@lid" id is not a phone number
        assert_eq!(message(&upsert(json!({ "remoteJid": format!("{HR}@lid") }), 10)), Ok((String::new(), Chat::Person(vec![]))));
        // a group: the rule of that group gets it, a rule with the writer's number does not
        assert_eq!(message(&upsert(in_group(TEAM), 10)), Ok(("3EB0GROUP1".into(), Chat::Group(TEAM.into()))));
        assert_eq!(wants(&upsert(in_group(TEAM), 10), &team), Ok(("3EB0GROUP1".into(), true)));
        assert_eq!(wants(&upsert(in_group(TEAM), 10), &hr), Ok(("3EB0GROUP1".into(), false)));
        assert_eq!(wants(&upsert(in_group("120363000000000009@g.us"), 10), &team), Ok(("3EB0GROUP1".into(), false)));
        assert_eq!(message(&upsert(json!({ "remoteJid": format!("{HR}@s.whatsapp.net"), "fromMe": true }), 10)), Err("our own message"));
        assert_eq!(message(&upsert(json!({ "remoteJid": TEAM, "fromMe": true }), 10)), Err("our own message"));
        assert_eq!(message(br#"{"event":"connection.update","data":{"state":"open"}}"#), Err("not a message"));
        assert_eq!(message(br#"{"event":"contacts.upsert","data":[{"id":"x"}]}"#), Err("not a message"));
        assert_eq!(message(b"not json"), Err("not a message"));
    }

    #[test]
    fn a_rule_is_made_tidy_or_refused_with_the_reason() {
        let typed = |change: fn(&mut Rule)| {
            let mut r = Rule { name: "  CVs from HR ".into(), ..rule("", " https://app.example.com/api/webhook/whatsapp/hr-puja ", &[], &[]) };
            r.numbers = vec!["+91 90000 00101".into(), "9000000101".into(), " ".into()];
            r.groups = vec![Group { id: format!(" {TEAM} "), name: " Sales team ".into() }, Group { id: TEAM.into(), name: "again".into() }];
            change(&mut r);
            tidy(r)
        };
        let good = typed(|_| {}).unwrap();
        assert_eq!((good.name.as_str(), good.url.as_str()), ("CVs from HR", "https://app.example.com/api/webhook/whatsapp/hr-puja"));
        assert_eq!(good.numbers, ["9000000101"]);
        assert_eq!(good.groups, [Group { id: TEAM.into(), name: "Sales team".into() }]);
        assert_eq!(typed(|r| r.instance = " ".into()), Err("Choose the instance.".into()));
        for bad in ["", "app.example.com/hook", "ftp://app.example.com/hook", "file:///etc/passwd", "javascript:alert(1)", "/api/with space"] {
            let r = Rule { url: bad.into(), ..good.clone() };
            assert_eq!(tidy(r), Err("Give a path (/api/...) or an address that starts with http:// or https://.".into()), "{bad}");
        }
        assert_eq!(tidy(Rule { url: " /api/webhook/whatsapp/hr-puja ".into(), ..good.clone() }).unwrap().url, "/api/webhook/whatsapp/hr-puja");
        assert_eq!(typed(|r| r.numbers.push("12345".into())), Err("12345 is not a phone number (10 digits or more).".into()));
        assert_eq!(typed(|r| r.groups.push(Group { id: "9000000101@s.whatsapp.net".into(), name: String::new() })), Err("9000000101@s.whatsapp.net is not a group id (it ends with @g.us).".into()));
        assert_eq!(typed(|r| (r.numbers.clear(), r.groups.clear()).0), Err("Give at least one number or group.".into()));
    }

    type Got = Arc<Mutex<Vec<(String, String, usize)>>>;

    /// An app that keeps what it is sent (path, Authorization, body length) and answers with `answers` in turn, then 200.
    async fn app_at(answers: Vec<u16>) -> (String, Got) {
        let got: Got = Arc::default();
        let state = (got.clone(), Arc::new(Mutex::new(answers.into_iter())));
        let app = Router::new()
            .route(
                "/{*path}",
                post(|State((got, answers)): State<(Got, Arc<Mutex<std::vec::IntoIter<u16>>>)>, uri: axum::http::Uri, headers: HeaderMap, body: Bytes| async move {
                    let auth = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
                    got.lock().unwrap().push((uri.path().to_string(), auth, body.len()));
                    StatusCode::from_u16(answers.lock().unwrap().next().unwrap_or(200)).unwrap()
                }),
            )
            .layer(DefaultBodyLimit::max(MAX_BODY))
            .with_state(state);
        (serve(app).await, got)
    }

    async fn serve(app: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        url
    }

    static FILES: AtomicU32 = AtomicU32::new(0);

    /// This service on a free port with these rules (numbered from 1), a rules file of its own, the business flow app
    /// at `base` ("" = not set) and Evolution at `evolution`.
    async fn service(rules: Vec<Rule>, base: &str, evolution: Option<String>) -> (String, Arc<App>) {
        service_saving(rules, base, evolution, None).await
    }

    /// `service` that also saves every message in the database at `database`.
    async fn service_saving(rules: Vec<Rule>, base: &str, evolution: Option<String>, database: Option<&str>) -> (String, Arc<App>) {
        let file = env::temp_dir().join(format!("webhook-rules-{}-{}.json", std::process::id(), FILES.fetch_add(1, Ordering::Relaxed)));
        let _ = fs::remove_file(&file);
        let app = Arc::new(App {
            secret: "s3cret".into(),
            rules: Mutex::new(rules.into_iter().enumerate().map(|(i, r)| Rule { id: i as u64 + 1, ..r }).collect()),
            file,
            recent: Mutex::default(),
            counts: Mutex::default(),
            http: reqwest::Client::new(),
            retry: vec![Duration::from_millis(20); 2],
            evolution: evolution.map(|url| (url, "evo-key".into())),
            base: base.to_string(),
            own: "http://webhook:6027".into(),
            store: database.map(|url| store::Store::new(url).unwrap()),
        });
        (serve(router(app.clone())).await, app)
    }

    async fn post_to(url: &str, instance: &str, secret: Option<&str>, body: Vec<u8>) -> (u16, Value) {
        let mut req = reqwest::Client::new().post(format!("{url}/webhook/{instance}")).body(body);
        if let Some(s) = secret {
            req = req.bearer_auth(s);
        }
        let res = req.send().await.unwrap();
        (res.status().as_u16(), serde_json::from_str(&res.text().await.unwrap()).unwrap_or_default())
    }

    /// A call the page makes.
    async fn call(method: Method, url: &str, secret: Option<&str>, body: Option<Value>) -> (u16, Value) {
        let mut req = reqwest::Client::new().request(method, url);
        if let Some(s) = secret {
            req = req.bearer_auth(s);
        }
        if let Some(b) = body {
            req = req.body(b.to_string());
        }
        let res = req.send().await.unwrap();
        (res.status().as_u16(), serde_json::from_str(&res.text().await.unwrap()).unwrap_or_default())
    }

    async fn until(got: &Got, n: usize) {
        for _ in 0..200 {
            if got.lock().unwrap().len() >= n {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the app got {} of {n} requests", got.lock().unwrap().len());
    }

    /// The last sends once every one of them is done.
    async fn sends(app: &App) -> Vec<Sent> {
        for _ in 0..200 {
            let recent: Vec<Sent> = app.recent.lock().unwrap().iter().cloned().collect();
            if recent.iter().all(|s| s.done) {
                return recent;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("a send is not done");
    }

    #[tokio::test]
    async fn a_wanted_message_goes_on_as_it_came_with_the_secret() {
        let (base, got) = app_at(vec![]).await;
        let (url, app) = service(vec![rule("CVs from HR", "/api/webhook/whatsapp/hr-puja", &[HR], &[])], &base, None).await;
        let body = upsert(from(HR), 3_000_000); // a file of 3 MB, over the 2 MB a server takes unless told
        let (status, answer) = post_to(&url, "puja", Some("s3cret"), body.clone()).await;
        assert_eq!((status, &answer["forwarded"]), (202, &json!(["CVs from HR"])));
        until(&got, 1).await;
        assert_eq!(got.lock().unwrap()[0], ("/api/webhook/whatsapp/hr-puja".to_string(), "Bearer s3cret".to_string(), body.len()));
        let sent = sends(&app).await;
        assert_eq!((sent.len(), sent[0].rule.as_str(), sent[0].message_id.as_str(), sent[0].tries, sent[0].status), (1, "CVs from HR", "3EB0TEST01", 1, 200));
    }

    #[tokio::test]
    async fn only_the_business_flow_app_is_sent_the_secret() {
        let (ours, got_ours) = app_at(vec![]).await;
        let (theirs, got_theirs) = app_at(vec![]).await;
        // a path on the app, a full address on the app, and another webhook
        let rules = vec![rule("path", "/api/hr", &[HR], &[]), rule("full", &format!("{ours}/api/copy"), &[HR], &[]), rule("other", &format!("{theirs}/hook"), &[HR], &[])];
        let (url, _) = service(rules.clone(), &ours, None).await;
        assert_eq!(post_to(&url, "puja", Some("s3cret"), upsert(from(HR), 10)).await.1["forwarded"], json!(["path", "full", "other"]));
        until(&got_ours, 2).await;
        until(&got_theirs, 1).await;
        let mut at_ours: Vec<(String, String)> = got_ours.lock().unwrap().iter().map(|g| (g.0.clone(), g.1.clone())).collect();
        at_ours.sort();
        assert_eq!(at_ours, [("/api/copy".to_string(), "Bearer s3cret".to_string()), ("/api/hr".to_string(), "Bearer s3cret".to_string())]);
        let first = got_theirs.lock().unwrap()[0].clone();
        assert_eq!((first.0.as_str(), first.1.as_str()), ("/hook", ""));
        // the page is told where each rule goes and which carry the secret
        let (_, state) = call(Method::GET, &format!("{url}/api/state"), Some("s3cret"), None).await;
        let shown: Vec<(&Value, &Value)> = state["rules"].as_array().unwrap().iter().map(|r| (&r["to"], &r["secret"])).collect();
        let (path, copy, hook) = (json!(format!("{ours}/api/hr")), json!(format!("{ours}/api/copy")), json!(format!("{theirs}/hook")));
        assert_eq!(shown, [(&path, &json!(true)), (&copy, &json!(true)), (&hook, &json!(false))]);
        assert_eq!(state["app"], json!(ours));

        // the app's address is not set: a message for it is refused, so that Evolution sends it again
        let (unset, _) = service(vec![rule("path", "/api/hr", &[HR], &[])], "", None).await;
        let (status, answer) = post_to(&unset, "puja", Some("s3cret"), upsert(from(HR), 10)).await;
        assert_eq!((status, &answer["error"]), (503, &json!("LASER_BUSINESS_FLOW_APP_BASEURL is not set")));
        // another webhook still gets its own, and without the app's address nothing is sent the secret
        let (unset, app) = service(rules, "", None).await;
        assert_eq!(post_to(&unset, "puja", Some("s3cret"), upsert(from(HR), 10)).await.1["forwarded"], json!(["full", "other"]));
        until(&got_ours, 3).await;
        until(&got_theirs, 2).await;
        let third = got_ours.lock().unwrap()[2].clone();
        assert_eq!((third.0.as_str(), third.1.as_str()), ("/api/copy", ""));
        let (_, state) = call(Method::GET, &format!("{unset}/api/state"), Some("s3cret"), None).await;
        assert_eq!((&state["rules"][0]["to"], &state["rules"][0]["secret"], &state["app"]), (&Value::Null, &json!(false), &Value::Null));
        let sent_on = app.counts.lock().unwrap()["puja"].sent;
        assert_eq!((sent_on, sends(&app).await.len()), (1, 2));
    }

    #[tokio::test]
    async fn one_instance_feeds_every_rule_that_wants_the_message() {
        let (base, got) = app_at(vec![]).await;
        let to = |path: &str| format!("{base}{path}");
        let rules = vec![rule("hr", &to("/hr"), &[HR], &[]), rule("hr copy", &to("/hr-copy"), &[HR, SALES], &[]), rule("team", &to("/team"), &[], &[TEAM])];
        let (url, _) = service(rules, "", None).await;
        assert_eq!(post_to(&url, "puja", Some("s3cret"), upsert(from(HR), 10)).await.1["forwarded"], json!(["hr", "hr copy"]));
        assert_eq!(post_to(&url, "puja", Some("s3cret"), upsert(from(SALES), 10)).await.1["forwarded"], json!(["hr copy"]));
        assert_eq!(post_to(&url, "puja", Some("s3cret"), upsert(in_group(TEAM), 10)).await.1["forwarded"], json!(["team"]));
        until(&got, 4).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut paths: Vec<String> = got.lock().unwrap().iter().map(|g| g.0.clone()).collect();
        paths.sort();
        assert_eq!(paths, ["/hr", "/hr-copy", "/hr-copy", "/team"]);
    }

    #[tokio::test]
    async fn a_failed_send_is_tried_again_and_a_refusal_is_not() {
        let (base, got) = app_at(vec![500, 503]).await;
        let (url, app) = service(vec![rule("hr", &format!("{base}/hr"), &[HR], &[])], "", None).await;
        assert_eq!(post_to(&url, "puja", Some("s3cret"), upsert(from(HR), 10)).await.0, 202);
        until(&got, 3).await; // 500, 503, then taken
        let sent = sends(&app).await;
        assert_eq!((sent[0].tries, sent[0].status), (3, 200));

        let (base, got) = app_at(vec![422, 200]).await;
        let (url, app) = service(vec![rule("hr", &format!("{base}/hr"), &[HR], &[])], "", None).await;
        assert_eq!(post_to(&url, "puja", Some("s3cret"), upsert(from(HR), 10)).await.0, 202);
        until(&got, 1).await;
        let sent = sends(&app).await;
        assert_eq!((sent[0].tries, sent[0].status), (1, 422));
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(got.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn what_is_not_wanted_never_reaches_the_app() {
        let (base, got) = app_at(vec![]).await;
        let (url, app) = service(vec![rule("hr", &format!("{base}/hr"), &[HR], &[])], "", None).await;
        assert_eq!(post_to(&url, "puja", None, upsert(from(HR), 10)).await.0, 401);
        assert_eq!(post_to(&url, "puja", Some("wrong"), upsert(from(HR), 10)).await.0, 401);
        let dropped = |answer: (u16, Value)| (answer.0, answer.1["dropped"].as_str().unwrap_or("").to_string());
        assert_eq!(dropped(post_to(&url, "reminder-bot", Some("s3cret"), upsert(from(HR), 10)).await), (200, "no rule for this instance".into()));
        assert_eq!(dropped(post_to(&url, "puja", Some("s3cret"), upsert(from("919000000999"), 10)).await), (200, "no rule for this sender".into()));
        assert_eq!(dropped(post_to(&url, "puja", Some("s3cret"), upsert(in_group(TEAM), 10)).await), (200, "no rule for this sender".into()));
        assert_eq!(dropped(post_to(&url, "puja", Some("s3cret"), br#"{"event":"connection.update"}"#.to_vec()).await), (200, "not a message".into()));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(got.lock().unwrap().is_empty());
        // what came in is counted, and a call without the secret is not
        let counts = app.counts.lock().unwrap();
        assert_eq!((counts["puja"].received, counts["puja"].sent, counts["reminder-bot"].received), (3, 0, 1));
    }

    #[tokio::test]
    async fn rules_are_made_changed_and_removed_on_the_page_and_kept_in_the_file() {
        let (base, got) = app_at(vec![]).await;
        let (url, app) = service(vec![], "", None).await;
        let rules = format!("{url}/api/rules");
        let typed = json!({ "name": " CVs from HR ", "instance": "puja", "numbers": ["+91 90000 00101"], "groups": [{ "id": TEAM, "name": "Sales team" }], "url": format!("{base}/hr") });

        for (method, path) in [(Method::GET, "/api/state"), (Method::POST, "/api/rules"), (Method::DELETE, "/api/rules/1")] {
            assert_eq!(call(method.clone(), &format!("{url}{path}"), None, Some(typed.clone())).await.0, 401, "{method} {path}");
            assert_eq!(call(method.clone(), &format!("{url}{path}"), Some("wrong"), Some(typed.clone())).await.0, 401, "{method} {path}");
        }
        let (status, answer) = call(Method::POST, &rules, Some("s3cret"), Some(json!({ "instance": "puja", "url": format!("{base}/hr") }))).await;
        assert_eq!((status, &answer["error"]), (422, &json!("Give at least one number or group.")));
        assert_eq!(call(Method::POST, &rules, Some("s3cret"), Some(json!("no rule"))).await.0, 422);
        assert!(!app.file.exists());

        // made: tidy, numbered, kept in the file and used for the next message
        let (status, answer) = call(Method::POST, &rules, Some("s3cret"), Some(typed.clone())).await;
        let kept = json!([{ "id": 1, "name": "CVs from HR", "instance": "puja", "numbers": ["9000000101"], "groups": [{ "id": TEAM, "name": "Sales team" }], "url": format!("{base}/hr") }]);
        let mut shown = kept.clone();
        (shown[0]["to"], shown[0]["secret"]) = (json!(format!("{base}/hr")), json!(false));
        assert_eq!((status, &answer["rules"]), (200, &shown));
        assert_eq!(serde_json::to_value(load(&app.file)).unwrap(), kept);
        assert_eq!(post_to(&url, "puja", Some("s3cret"), upsert(from(HR), 10)).await.0, 202);
        until(&got, 1).await;

        // changed: the same rule, now for another number
        let (_, answer) = call(Method::POST, &rules, Some("s3cret"), Some(json!({ "id": 1, "name": "Sales", "instance": "puja", "numbers": [SALES], "url": format!("{base}/sales") }))).await;
        let sales = json!([{ "id": 1, "name": "Sales", "instance": "puja", "numbers": ["9000000202"], "groups": [], "url": format!("{base}/sales"), "to": format!("{base}/sales"), "secret": false }]);
        assert_eq!(answer["rules"], sales);
        assert_eq!(post_to(&url, "puja", Some("s3cret"), upsert(from(HR), 10)).await.1["dropped"], json!("no rule for this sender"));

        // a second rule gets the next number; what the page reads holds the rules, the last sends and the counts
        let (_, answer) = call(Method::POST, &rules, Some("s3cret"), Some(typed)).await;
        assert_eq!(answer["rules"][1]["id"], json!(2));
        sends(&app).await;
        let (status, state) = call(Method::GET, &format!("{url}/api/state"), Some("s3cret"), None).await;
        assert_eq!((status, state["rules"].as_array().unwrap().len(), &state["evolution"], &state["app"]), (200, 2, &json!(false), &Value::Null));
        assert_eq!((&state["recent"][0]["rule"], &state["recent"][0]["status"], &state["recent"][0]["done"]), (&json!("CVs from HR"), &json!(200), &json!(true)));
        assert_eq!((&state["counts"]["puja"]["received"], &state["counts"]["puja"]["sent"]), (&json!(2), &json!(1)));

        // removed
        assert_eq!(call(Method::DELETE, &format!("{rules}/1"), Some("s3cret"), None).await.1["rules"].as_array().unwrap().len(), 1);
        assert_eq!(call(Method::DELETE, &format!("{rules}/2"), Some("s3cret"), None).await.1["rules"], json!([]));
        assert_eq!(load(&app.file), []);
        let _ = fs::remove_file(&app.file);
    }

    type Hooks = Arc<Mutex<BTreeMap<String, Value>>>;

    /// A stand-in for Evolution: two instances, their webhooks in `hooks`, and the groups of a WhatsApp. It wants its API key.
    async fn evolution_at(hooks: Hooks) -> String {
        fn key(headers: &HeaderMap) -> bool {
            headers.get("apikey").and_then(|v| v.to_str().ok()) == Some("evo-key")
        }
        let app = Router::new()
            .route(
                "/instance/fetchInstances",
                get(|headers: HeaderMap| async move {
                    if !key(&headers) {
                        return (StatusCode::UNAUTHORIZED, "{}".to_string());
                    }
                    (StatusCode::OK, json!([{ "name": "puja", "connectionStatus": "open" }, { "name": "reminder bot", "connectionStatus": "close" }]).to_string())
                }),
            )
            .route(
                "/webhook/find/{name}",
                get(|State(hooks): State<Hooks>, Path(name): Path<String>, headers: HeaderMap| async move {
                    if !key(&headers) {
                        return (StatusCode::UNAUTHORIZED, "{}".to_string());
                    }
                    (StatusCode::OK, hooks.lock().unwrap().get(&name).cloned().unwrap_or(Value::Null).to_string())
                }),
            )
            .route(
                "/webhook/set/{name}",
                post(|State(hooks): State<Hooks>, Path(name): Path<String>, headers: HeaderMap, body: Bytes| async move {
                    if !key(&headers) {
                        return StatusCode::UNAUTHORIZED;
                    }
                    let w = serde_json::from_slice::<Value>(&body).unwrap()["webhook"].clone();
                    let kept = json!({ "url": w["url"], "enabled": w["enabled"], "events": w["events"], "headers": w["headers"], "webhookBase64": w["base64"], "webhookByEvents": w["byEvents"] });
                    hooks.lock().unwrap().insert(name, kept);
                    StatusCode::CREATED
                }),
            )
            .route(
                "/group/fetchAllGroups/{name}",
                get(|uri: axum::http::Uri, headers: HeaderMap| async move {
                    if !key(&headers) || uri.query() != Some("getParticipants=false") {
                        return (StatusCode::BAD_REQUEST, "{}".to_string());
                    }
                    let groups = json!([{ "id": TEAM, "subject": "Sales team" }, { "id": "120363000000000002@g.us", "subject": "accounts" }, { "id": "919000000101@s.whatsapp.net", "subject": "not a group" }]);
                    (StatusCode::OK, groups.to_string())
                }),
            )
            .with_state(hooks);
        serve(app).await
    }

    #[tokio::test]
    async fn an_instance_is_pointed_here_and_another_webhook_is_replaced_only_with_a_yes() {
        let hooks: Hooks = Arc::default();
        let theirs = "https://n8n.example.com/webhook/abc";
        hooks.lock().unwrap().insert("reminder bot".into(), json!({ "url": theirs, "enabled": true, "headers": { "x-key": "their-secret" }, "events": ["MESSAGES_UPSERT"] }));
        let (url, _) = service(vec![], "", Some(evolution_at(hooks.clone()).await)).await;
        let list = format!("{url}/api/instances");
        let point = |name: &str| format!("{url}/api/instances/{name}/webhook");

        assert_eq!(call(Method::GET, &list, None, None).await.0, 401);
        assert_eq!(call(Method::POST, &point("puja"), None, None).await.0, 401);
        assert_eq!(call(Method::GET, &format!("{url}/api/instances/puja/groups"), None, None).await.0, 401);

        // the list: each instance with its webhook's address, never its headers
        let (status, answer) = call(Method::GET, &list, Some("s3cret"), None).await;
        let elsewhere = json!({ "url": theirs, "enabled": true, "here": false, "right": false });
        assert_eq!((status, &answer["instances"]), (200, &json!([{ "name": "puja", "state": "open", "webhook": null }, { "name": "reminder bot", "state": "close", "webhook": elsewhere }])));
        assert!(!answer.to_string().contains("their-secret"));

        // an instance without a webhook is pointed here the right way
        let (status, answer) = call(Method::POST, &point("puja"), Some("s3cret"), None).await;
        assert_eq!((status, &answer["webhook"]["right"]), (200, &json!(true)));
        let ours = json!({ "url": "http://webhook:6027/webhook/puja", "enabled": true, "events": ["MESSAGES_UPSERT"], "headers": { "Authorization": "Bearer s3cret" }, "webhookBase64": true, "webhookByEvents": false });
        assert_eq!(hooks.lock().unwrap()["puja"], ours);

        // one that points elsewhere is left alone until the page says yes
        let (status, answer) = call(Method::POST, &point("reminder%20bot"), Some("s3cret"), None).await;
        assert_eq!((status, &answer["url"]), (409, &json!(theirs)));
        assert_eq!(hooks.lock().unwrap()["reminder bot"]["url"], json!(theirs));
        assert_eq!(call(Method::POST, &point("reminder%20bot"), Some("s3cret"), Some(json!({ "replace": true }))).await.0, 200);
        assert_eq!(hooks.lock().unwrap()["reminder bot"]["url"], json!("http://webhook:6027/webhook/reminder%20bot"));
        let (_, answer) = call(Method::GET, &list, Some("s3cret"), None).await;
        assert!(answer["instances"].as_array().unwrap().iter().all(|i| i["webhook"]["here"] == json!(true) && i["webhook"]["right"] == json!(true)));
        assert!(!answer.to_string().contains("s3cret"));

        // set here but not the right way (the file would not come inside the message)
        hooks.lock().unwrap().get_mut("puja").unwrap()["webhookBase64"] = json!(false);
        let (_, answer) = call(Method::GET, &list, Some("s3cret"), None).await;
        assert_eq!((&answer["instances"][0]["webhook"]["here"], &answer["instances"][0]["webhook"]["right"]), (&json!(true), &json!(false)));

        // the groups of an instance's WhatsApp, by name
        let (status, answer) = call(Method::GET, &format!("{url}/api/instances/puja/groups"), Some("s3cret"), None).await;
        assert_eq!((status, &answer["groups"]), (200, &json!([{ "id": "120363000000000002@g.us", "name": "accounts" }, { "id": TEAM, "name": "Sales team" }])));

        // without Evolution's address and key the page is told so
        let (bare, _) = service(vec![], "", None).await;
        assert_eq!(call(Method::GET, &format!("{bare}/api/instances"), Some("s3cret"), None).await.0, 503);
        assert_eq!(call(Method::POST, &format!("{bare}/api/instances/puja/webhook"), Some("s3cret"), None).await.0, 503);
    }

    #[tokio::test]
    async fn the_page_is_served_without_the_secret_and_holds_none() {
        let (url, _) = service(vec![rule("hr", "http://app.example.com/hr", &[HR], &[])], "", None).await;
        let res = reqwest::get(&url).await.unwrap();
        assert_eq!(res.status(), 200);
        assert!(res.headers()[CONTENT_TYPE].to_str().unwrap().starts_with("text/html"));
        assert!(res.headers()[CONTENT_SECURITY_POLICY].to_str().unwrap().contains("frame-ancestors 'none'"));
        let page = res.text().await.unwrap();
        assert!(page.contains("<title>") && !page.contains("s3cret") && !page.contains("9000000101"));
    }

    /// The throwaway database of the tests and an instance name no other run has; None (with a note) without one.
    fn database(test: &str) -> Option<(String, String)> {
        let Ok(url) = env::var("TEST_DATABASE_URL") else {
            println!("{test}: skipped, TEST_DATABASE_URL is not set");
            return None;
        };
        Some((url, format!("{test}-{}-{}", std::process::id(), SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos())))
    }

    /// The (message_id, from_me) of every row of an instance.
    async fn saved(url: &str, instance: &str) -> Vec<(String, bool)> {
        let pool = sqlx::PgPool::connect(url).await.unwrap();
        sqlx::query_as("SELECT message_id, from_me FROM whatsapp_messages WHERE instance = $1").bind(instance).fetch_all(&pool).await.unwrap()
    }

    #[tokio::test]
    async fn a_message_is_saved_once() {
        let Some((db, instance)) = database("once") else { return };
        let (url, _) = service_saving(vec![], "", None, Some(&db)).await;
        let post = || post_to(&url, &instance, Some("s3cret"), upsert(from(HR), 10));
        let (a, b) = tokio::join!(post(), post());
        assert_eq!((a.0, b.0), (200, 200));
        assert_eq!(post().await.0, 200);
        assert_eq!(saved(&db, &instance).await, [("3EB0TEST01".to_string(), false)]);
    }

    #[tokio::test]
    async fn the_check_at_start_says_where_the_table_is_and_a_save_says_whether_it_is_new() {
        let Some((db, instance)) = database("check") else { return };
        let store = store::Store::new(&db).unwrap();
        assert_eq!(store.check().await.unwrap(), "postgres.public");
        let row = store::row(&upsert(from(HR), 10), 0).unwrap();
        assert!(store.save(&instance, &row).await.unwrap());
        assert!(!store.save(&instance, &row).await.unwrap());
    }

    #[tokio::test]
    async fn our_own_message_is_saved_and_not_forwarded() {
        let Some((db, instance)) = database("own") else { return };
        let (base, got) = app_at(vec![]).await;
        let wants = Rule { instance: instance.clone(), ..rule("hr", "/hr", &[HR], &[]) };
        let (url, _) = service_saving(vec![wants], &base, None, Some(&db)).await;
        let mut key = from(HR);
        key["fromMe"] = json!(true);
        let (status, answer) = post_to(&url, &instance, Some("s3cret"), upsert(key, 10)).await;
        assert_eq!((status, &answer["dropped"]), (200, &json!("our own message")));
        assert_eq!(saved(&db, &instance).await, [("3EB0TEST01".to_string(), true)]);
        assert!(got.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_message_no_rule_wants_is_saved() {
        let Some((db, instance)) = database("unwanted") else { return };
        let (url, _) = service_saving(vec![], "", None, Some(&db)).await;
        let (status, answer) = post_to(&url, &instance, Some("s3cret"), upsert(from(SALES), 10)).await;
        assert_eq!((status, &answer["dropped"]), (200, &json!("no rule for this instance")));
        assert_eq!(saved(&db, &instance).await, [("3EB0TEST01".to_string(), false)]);
        // an unauthorized post saves nothing
        assert_eq!(post_to(&url, &instance, None, upsert(in_group(TEAM), 10)).await.0, 401);
        assert_eq!(saved(&db, &instance).await.len(), 1);
    }

    #[tokio::test]
    async fn a_database_that_is_down_answers_503_and_forwards_nothing() {
        let (base, got) = app_at(vec![]).await;
        let (url, app) = service_saving(vec![rule("hr", "/hr", &[HR], &[])], &base, None, Some("postgres://x:x@127.0.0.1:1/x")).await;
        let (status, answer) = post_to(&url, "puja", Some("s3cret"), upsert(from(HR), 10)).await;
        assert_eq!((status, answer), (503, json!({ "ok": false, "error": "the message could not be saved" })));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(got.lock().unwrap().is_empty() && app.recent.lock().unwrap().is_empty());
    }
}
