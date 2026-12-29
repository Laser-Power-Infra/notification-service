//! Webhook service: Evolution API allows one webhook per instance, so every instance points here and this service
//! sends each message on to the apps registered for that instance.
//!
//!   POST /webhook/<instance>      Authorization: Bearer JOB_SECRET
//!
//! An app is registered for an instance and a sender (ROUTES below): it gets the one-to-one messages that the sender's
//! numbers (WEBHOOK_FROM_<SENDER>) write to that instance's WhatsApp, as they came, at its own address. Everything else
//! (another sender, a group, our own message, every other event) is answered 200 and dropped here, so nothing else of
//! that WhatsApp leaves this machine. A message that is wanted is answered 202 at once and sent on.

use std::{env, sync::Arc, time::Duration};

use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::{
        header::{AUTHORIZATION, CONTENT_TYPE},
        HeaderMap, StatusCode,
    },
    routing::{get, post},
    Router,
};
use serde::Deserialize;
use serde_json::json;

struct Route {
    /// The name in this service's address: /webhook/<instance>.
    instance: &'static str,
    /// Who the messages are from: the numbers in WEBHOOK_FROM_<FROM>.
    from: &'static str,
    /// The setting that holds the app's address, and the path on that app.
    base_env: &'static str,
    path: &'static str,
}

/// Where each instance's messages go. One instance may have many lines: each app that wants its messages gets them.
const ROUTES: &[Route] = &[
    // CVs that HR sends to Puja, read by the armouring dashboard (HR > Recruitment).
    Route { instance: "puja", from: "hr", base_env: "LASER_BUSINESS_FLOW_APP_BASEURL", path: "/api/webhook/whatsapp/hr-puja" },
];

/// A WhatsApp file comes as base64 inside the message: 25 MB of file is about 34 MB of text.
const MAX_BODY: usize = 40 * 1024 * 1024;
/// The app may read a file with the AI before it answers.
const SEND_TIMEOUT: Duration = Duration::from_secs(310);
/// Waits before the second, third and fourth try of a message the app did not take.
const RETRY: [Duration; 3] = [Duration::from_secs(5), Duration::from_secs(30), Duration::from_secs(120)];

struct Target {
    instance: &'static str,
    path: &'static str,
    base_env: &'static str,
    /// Where its messages go; None while the app's address is not set.
    url: Option<String>,
    /// The last 10 digits of each number of the sender. Empty = nobody, so nothing is sent on.
    from: Vec<String>,
}

struct App {
    secret: String,
    routes: Vec<Target>,
    http: reqwest::Client,
    retry: Vec<Duration>,
}

fn digits(s: &str) -> String {
    s.chars().filter(char::is_ascii_digit).collect()
}

/// The last 10 digits, so 98..., 9198... and +91 98... are the same number; None for less than 10.
fn tail(number: &str) -> Option<String> {
    let d = digits(number);
    (d.len() >= 10).then(|| d[d.len() - 10..].to_string())
}

impl App {
    fn from_env() -> Self {
        let var = |name: &str| env::var(name).map(|v| v.trim().to_string()).unwrap_or_default();
        let routes = ROUTES
            .iter()
            .map(|r| {
                let base = var(r.base_env);
                Target {
                    instance: r.instance,
                    path: r.path,
                    base_env: r.base_env,
                    url: (!base.is_empty()).then(|| format!("{}{}", base.trim_end_matches('/'), r.path)),
                    from: var(&format!("WEBHOOK_FROM_{}", r.from.to_uppercase())).split(',').filter_map(tail).collect(),
                }
            })
            .collect();
        App { secret: var("JOB_SECRET"), routes, http: reqwest::Client::new(), retry: RETRY.to_vec() }
    }
}

/// Compared without stopping at the first different byte. No secret set = closed.
fn same_secret(given: &str, secret: &str) -> bool {
    !secret.is_empty() && given.len() == secret.len() && given.bytes().zip(secret.bytes()).fold(0, |d, (a, b)| d | (a ^ b)) == 0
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

/// A one-to-one message from someone else: its id and its sender's number (the last 10 digits); else why it is dropped.
type Message = Result<(String, Vec<String>), &'static str>;

fn message(body: &[u8]) -> Message {
    let Ok(hook) = serde_json::from_slice::<Hook>(body) else { return Err("not a message") };
    if hook.event.as_deref() != Some("messages.upsert") {
        return Err("not a message");
    }
    let key = hook.data.key;
    if key.from_me == Some(true) {
        return Err("our own message");
    }
    let jids = [key.remote_jid, key.remote_jid_alt, key.sender_pn];
    if jids.iter().flatten().any(|j| j.ends_with("@g.us")) {
        return Err("a group message");
    }
    let phone = |j: &String| j.strip_suffix("@s.whatsapp.net").and_then(|n| tail(n.split(':').next().unwrap_or("")));
    Ok((key.id.unwrap_or_default(), jids.iter().flatten().filter_map(phone).collect()))
}

/// The message's id when it is from one of `from`; else why this app does not get it.
fn wanted(msg: &Message, from: &[String]) -> Result<String, &'static str> {
    let (id, sender) = msg.as_ref().map_err(|why| *why)?;
    if from.is_empty() {
        return Err("no numbers are set for this sender");
    }
    if !sender.iter().any(|n| from.contains(n)) {
        return Err("not from this sender");
    }
    Ok(id.clone())
}

fn log(fields: serde_json::Value) {
    println!("{fields}");
}

/// Sends a message on to one app; tried again after a failure to connect, a 5xx or a 429. Other answers are final.
// shortcut: kept in memory only, so a restart loses a message still being sent or waiting for its next try;
// move to a queue (RabbitMQ is next door) when that ever loses a message.
async fn send(http: reqwest::Client, url: String, secret: String, to: &'static str, id: String, body: Bytes, retry: Vec<Duration>) {
    let tries = retry.len() + 1;
    for n in 1..=tries {
        let sent = http.post(&url).timeout(SEND_TIMEOUT).bearer_auth(&secret).header(CONTENT_TYPE, "application/json").body(body.clone()).send().await;
        let (status, again, note) = match sent {
            Ok(res) => {
                let status = res.status();
                // an answer of 400 or more says why in a few words; a good answer may hold a person's details and is not logged
                let note = if status.as_u16() >= 400 { res.text().await.unwrap_or_default().chars().take(300).collect() } else { String::new() };
                (status.as_u16(), status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS, note)
            }
            Err(e) => (0, true, e.without_url().to_string()),
        };
        log(json!({ "to": to, "message_id": id, "try": n, "status": status, "note": note, "done": !again || n == tries }));
        if !again || n == tries {
            return;
        }
        tokio::time::sleep(retry[n - 1]).await;
    }
}

fn reply(status: StatusCode, body: serde_json::Value) -> (StatusCode, [(axum::http::HeaderName, &'static str); 1], String) {
    (status, [(CONTENT_TYPE, "application/json")], body.to_string())
}

async fn take(State(app): State<Arc<App>>, Path(instance): Path<String>, headers: HeaderMap, body: Bytes) -> impl axum::response::IntoResponse {
    let given = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer ")).unwrap_or("");
    if !same_secret(given, &app.secret) {
        return reply(StatusCode::UNAUTHORIZED, json!({ "ok": false, "error": "unauthorized" }));
    }
    let routes: Vec<&Target> = app.routes.iter().filter(|r| r.instance == instance).collect();
    if routes.is_empty() {
        return reply(StatusCode::NOT_FOUND, json!({ "ok": false, "error": "no app is registered for this instance" }));
    }
    let msg = message(&body);
    let (mut sent, mut not_set, mut dropped) = (Vec::new(), Vec::new(), "");
    for r in routes {
        match (wanted(&msg, &r.from), &r.url) {
            (Err(why), _) => dropped = why,
            (Ok(_), None) => not_set.push(r.base_env),
            (Ok(id), Some(url)) => {
                tokio::spawn(send(app.http.clone(), url.clone(), app.secret.clone(), r.path, id, body.clone(), app.retry.clone()));
                sent.push(r.path);
            }
        }
    }
    if !sent.is_empty() {
        reply(StatusCode::ACCEPTED, json!({ "ok": true, "forwarded": sent }))
    } else if !not_set.is_empty() {
        // a 5xx: Evolution sends the message again later, when the address may be set
        reply(StatusCode::SERVICE_UNAVAILABLE, json!({ "ok": false, "error": format!("{} is not set", not_set.join(", ")) }))
    } else {
        reply(StatusCode::OK, json!({ "ok": true, "dropped": dropped }))
    }
}

fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/webhook/{instance}", post(take))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(app)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let app = App::from_env();
    let port: u16 = env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(6027);
    for r in &app.routes {
        log(json!({ "instance": r.instance, "to": r.path, "app_address_set": r.url.is_some(), "sender_numbers": r.from.len() }));
    }
    if app.secret.is_empty() {
        log(json!({ "warning": "JOB_SECRET is not set: every request is refused" }));
    }
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await.expect("the port is free");
    log(json!({ "listening": port }));
    axum::serve(listener, router(Arc::new(app))).await.expect("the server runs");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    const HR: &str = "919000000101";
    const SALES: &str = "919000000202";
    const HR_PATH: &str = "/api/webhook/whatsapp/hr-puja";

    /// An Evolution "messages.upsert" (invented numbers and ids) with a file of `size` base64 characters.
    fn upsert(key: serde_json::Value, size: usize) -> Vec<u8> {
        json!({
            "event": "messages.upsert", "instance": "puja",
            "data": { "key": key, "pushName": "HR Desk", "messageType": "documentMessage", "messageTimestamp": 1798434000,
                      "message": { "documentMessage": { "fileName": "cv.pdf", "mimetype": "application/pdf" }, "base64": "A".repeat(size) } }
        })
        .to_string()
        .into_bytes()
    }
    fn from(number: &str) -> serde_json::Value {
        json!({ "remoteJid": format!("{number}@s.whatsapp.net"), "fromMe": false, "id": "3EB0TEST01" })
    }
    fn numbers(list: &str) -> Vec<String> {
        list.split(',').filter_map(tail).collect()
    }
    fn check(body: &[u8], from: &[String]) -> Result<String, &'static str> {
        wanted(&message(body), from)
    }

    #[test]
    fn a_number_is_its_last_ten_digits() {
        assert_eq!(numbers("+91 90000 00101, 9000000102,123,"), ["9000000101", "9000000102"]);
    }

    #[test]
    fn the_secret_must_be_the_same_and_set() {
        assert!(same_secret("s3cret", "s3cret"));
        assert!(!same_secret("s3creT", "s3cret"));
        assert!(!same_secret("s3cre", "s3cret"));
        assert!(!same_secret("", ""));
    }

    #[test]
    fn only_a_message_from_the_sender_is_wanted() {
        let hr = numbers(HR);
        assert_eq!(check(&upsert(from(HR), 10), &hr), Ok("3EB0TEST01".into()));
        // a "@lid" id, with the phone number beside it
        let lid = json!({ "remoteJid": "111222333@lid", "remoteJidAlt": format!("{HR}:12@s.whatsapp.net"), "id": "A1" });
        assert_eq!(check(&upsert(lid, 10), &hr), Ok("A1".into()));
        assert_eq!(check(&upsert(from("919000000999"), 10), &hr), Err("not from this sender"));
        // the number as a "@lid" id is not a phone number
        assert_eq!(check(&upsert(json!({ "remoteJid": format!("{HR}@lid") }), 10), &hr), Err("not from this sender"));
        assert_eq!(check(&upsert(json!({ "remoteJid": format!("{HR}@s.whatsapp.net"), "fromMe": true }), 10), &hr), Err("our own message"));
        assert_eq!(check(&upsert(json!({ "remoteJid": "12036300000@g.us", "participant": format!("{HR}@s.whatsapp.net") }), 10), &hr), Err("a group message"));
        assert_eq!(check(&upsert(from(HR), 10), &[]), Err("no numbers are set for this sender"));
        assert_eq!(check(br#"{"event":"connection.update","data":{"state":"open"}}"#, &hr), Err("not a message"));
        assert_eq!(check(br#"{"event":"contacts.upsert","data":[{"id":"x"}]}"#, &hr), Err("not a message"));
        assert_eq!(check(b"not json", &hr), Err("not a message"));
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
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (url, got)
    }

    fn target(path: &'static str, base: Option<&str>, from: &str) -> Target {
        Target { instance: "puja", path, base_env: "LASER_BUSINESS_FLOW_APP_BASEURL", url: base.map(|b| format!("{b}{path}")), from: numbers(from) }
    }

    /// This service on a free port with these apps registered for instance "puja".
    async fn service(routes: Vec<Target>) -> String {
        let app = App { secret: "s3cret".into(), routes, http: reqwest::Client::new(), retry: vec![Duration::from_millis(20); 2] };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router(Arc::new(app))).await.unwrap() });
        url
    }

    async fn post_to(url: &str, instance: &str, secret: Option<&str>, body: Vec<u8>) -> (u16, serde_json::Value) {
        let mut req = reqwest::Client::new().post(format!("{url}/webhook/{instance}")).body(body);
        if let Some(s) = secret {
            req = req.bearer_auth(s);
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

    #[tokio::test]
    async fn a_wanted_message_goes_on_as_it_came_with_the_secret() {
        let (base, got) = app_at(vec![]).await;
        let url = service(vec![target(HR_PATH, Some(&base), HR)]).await;
        let body = upsert(from(HR), 3_000_000); // a file of 3 MB, over the 2 MB a server takes unless told
        let (status, answer) = post_to(&url, "puja", Some("s3cret"), body.clone()).await;
        assert_eq!((status, &answer["forwarded"]), (202, &json!([HR_PATH])));
        until(&got, 1).await;
        assert_eq!(got.lock().unwrap()[0], (HR_PATH.to_string(), "Bearer s3cret".to_string(), body.len()));
    }

    #[tokio::test]
    async fn one_instance_feeds_every_app_registered_for_it_each_with_its_own_sender() {
        let (base, got) = app_at(vec![]).await;
        let url = service(vec![target(HR_PATH, Some(&base), HR), target("/hooks/hr-copy", Some(&base), HR), target("/hooks/sales", Some(&base), SALES)]).await;
        let (status, answer) = post_to(&url, "puja", Some("s3cret"), upsert(from(HR), 10)).await;
        assert_eq!((status, &answer["forwarded"]), (202, &json!([HR_PATH, "/hooks/hr-copy"])));
        until(&got, 2).await;
        assert_eq!(post_to(&url, "puja", Some("s3cret"), upsert(from(SALES), 10)).await.1["forwarded"], json!(["/hooks/sales"]));
        until(&got, 3).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut paths: Vec<String> = got.lock().unwrap().iter().map(|g| g.0.clone()).collect();
        paths.sort();
        assert_eq!(paths, [HR_PATH, "/hooks/hr-copy", "/hooks/sales"]);
    }

    #[tokio::test]
    async fn a_failed_send_is_tried_again_and_a_refusal_is_not() {
        let (base, got) = app_at(vec![500, 503]).await;
        let url = service(vec![target(HR_PATH, Some(&base), HR)]).await;
        assert_eq!(post_to(&url, "puja", Some("s3cret"), upsert(from(HR), 10)).await.0, 202);
        until(&got, 3).await; // 500, 503, then taken

        let (base, got) = app_at(vec![422, 200]).await;
        let url = service(vec![target(HR_PATH, Some(&base), HR)]).await;
        assert_eq!(post_to(&url, "puja", Some("s3cret"), upsert(from(HR), 10)).await.0, 202);
        until(&got, 1).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(got.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn what_is_not_wanted_never_reaches_the_app() {
        let (base, got) = app_at(vec![]).await;
        let url = service(vec![target(HR_PATH, Some(&base), HR)]).await;
        assert_eq!(post_to(&url, "puja", None, upsert(from(HR), 10)).await.0, 401);
        assert_eq!(post_to(&url, "puja", Some("wrong"), upsert(from(HR), 10)).await.0, 401);
        assert_eq!(post_to(&url, "reminder-bot", Some("s3cret"), upsert(from(HR), 10)).await.0, 404);
        let (status, answer) = post_to(&url, "puja", Some("s3cret"), upsert(from("919000000999"), 10)).await;
        assert_eq!((status, &answer["dropped"]), (200, &json!("not from this sender")));
        // the app's address is not set: a wanted message is refused so that Evolution sends it again, anything else is dropped as ever
        let unset = service(vec![target(HR_PATH, None, HR)]).await;
        assert_eq!(post_to(&unset, "puja", Some("s3cret"), upsert(from(HR), 10)).await.0, 503);
        assert_eq!(post_to(&unset, "puja", Some("s3cret"), upsert(from("919000000999"), 10)).await.0, 200);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(got.lock().unwrap().is_empty());
    }

    #[test]
    fn the_registered_routes_are_well_formed() {
        for r in ROUTES {
            assert!(r.path.starts_with('/') && !r.instance.is_empty() && !r.from.is_empty() && !r.base_env.is_empty());
        }
    }
}
