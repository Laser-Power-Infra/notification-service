//! Every message of an instance, kept in Postgres (MESSAGES_DATABASE_URL) where the MCP server reads it. A file is not
//! kept: only its name and caption.

use std::time::Duration;

use serde::Deserialize;
use sqlx::postgres::{PgPool, PgPoolOptions};
use tokio::sync::OnceCell;

/// The MCP server reads this table: it is the only contract between the two.
const TABLE: &str = "
    CREATE TABLE IF NOT EXISTS whatsapp_messages (
      instance text NOT NULL, chat_id text NOT NULL, message_id text NOT NULL,
      is_group boolean NOT NULL, from_me boolean NOT NULL,
      sender text, sender_name text, type text, text text, file_name text,
      sent_at timestamptz NOT NULL, saved_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (instance, chat_id, message_id)
    );
    CREATE INDEX IF NOT EXISTS whatsapp_messages_sent ON whatsapp_messages (instance, sent_at DESC);";

pub struct Store {
    pool: PgPool,
    /// Set once the table is there.
    ready: OnceCell<()>,
    /// The longest one save may take, making the table included.
    limit: Duration,
}

impl Store {
    /// Nothing is connected yet, so a database that is down at start does not stop the service.
    pub fn new(url: &str) -> Result<Store, sqlx::Error> {
        let pool = PgPoolOptions::new().max_connections(5).acquire_timeout(Duration::from_secs(5)).connect_lazy(url)?;
        Ok(Store { pool, ready: OnceCell::new(), limit: Duration::from_secs(10) })
    }

    /// Two creations at the same moment can fail in Postgres, so they wait for each other on a lock.
    async fn create(&self) -> Result<(), sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext('whatsapp_messages'))").execute(&mut *tx).await?;
        sqlx::raw_sql(TABLE).execute(&mut *tx).await?;
        tx.commit().await
    }

    /// Makes the table when it is not there, and says where it is ("database.schema"): the MCP server must look in the same place.
    pub async fn check(&self) -> Result<String, sqlx::Error> {
        self.in_time(async {
            self.ready.get_or_try_init(|| self.create()).await?;
            sqlx::query_scalar("SELECT concat(current_database(), '.', current_schema())").fetch_one(&self.pool).await
        })
        .await
    }

    /// Saves a message once: the same one posted again changes nothing and gives false.
    pub async fn save(&self, instance: &str, row: &Row) -> Result<bool, sqlx::Error> {
        self.in_time(self.insert(instance, row)).await
    }

    async fn in_time<T>(&self, work: impl std::future::Future<Output = Result<T, sqlx::Error>>) -> Result<T, sqlx::Error> {
        let late = |_| sqlx::Error::Io(std::io::ErrorKind::TimedOut.into());
        tokio::time::timeout(self.limit, work).await.map_err(late)?
    }

    async fn insert(&self, instance: &str, row: &Row) -> Result<bool, sqlx::Error> {
        self.ready.get_or_try_init(|| self.create()).await?;
        let done = sqlx::query(
            "INSERT INTO whatsapp_messages (instance, chat_id, message_id, is_group, from_me, sender, sender_name, type, text, file_name, sent_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, to_timestamp($11)) ON CONFLICT DO NOTHING",
        )
        .bind(instance)
        .bind(&row.chat_id)
        .bind(&row.message_id)
        .bind(row.is_group)
        .bind(row.from_me)
        .bind(&row.sender)
        .bind(&row.sender_name)
        .bind(&row.kind)
        .bind(&row.text)
        .bind(&row.file_name)
        .bind(row.sent_at as f64)
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected() == 1)
    }
}

/// What kind of error it was, for the log: its words may hold the address or a message.
pub fn kind_of(e: &sqlx::Error) -> String {
    match e {
        sqlx::Error::Database(d) => format!("database error {}", d.code().unwrap_or_default()),
        sqlx::Error::Io(io) => format!("connection: {}", io.kind()),
        sqlx::Error::PoolTimedOut => "no connection in time".into(),
        sqlx::Error::Tls(_) => "TLS".into(),
        _ => "other".into(),
    }
}

/// A message as the table holds it; `sent_at` is in Unix seconds.
pub struct Row {
    pub chat_id: String,
    pub message_id: String,
    pub is_group: bool,
    pub from_me: bool,
    pub sender: Option<String>,
    pub sender_name: Option<String>,
    pub kind: Option<String>,
    pub text: Option<String>,
    pub file_name: Option<String>,
    pub sent_at: i64,
}

// Only these fields are read; the rest of the body (the file's base64) is skipped, not copied.
#[derive(Deserialize)]
struct Hook<D = Data> {
    event: Option<String>,
    data: Option<D>,
}
#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Data {
    key: Option<Key>,
    push_name: Option<String>,
    message_type: Option<String>,
    message_timestamp: Option<serde_json::Value>,
    message: Option<Message>,
}
#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Key {
    id: Option<String>,
    from_me: Option<bool>,
    remote_jid: Option<String>,
    remote_jid_alt: Option<String>,
    sender_pn: Option<String>,
    participant: Option<String>,
    participant_alt: Option<String>,
}
#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Message {
    conversation: Option<String>,
    extended_text_message: Option<Part>,
    image_message: Option<Part>,
    video_message: Option<Part>,
    document_message: Option<Part>,
    document_with_caption_message: Option<Wrapper>,
}
#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Part {
    text: Option<String>,
    caption: Option<String>,
    file_name: Option<String>,
}
#[derive(Deserialize)]
struct Wrapper {
    message: Option<Box<Message>>,
}

/// The UTF-16 unit of a "\uXXXX" escape at the start of `b`.
fn unit(b: &[u8]) -> Option<u16> {
    let hex = b.strip_prefix(br"\u")?.get(..4)?;
    u16::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()
}

/// The body with every half of a surrogate pair that stands alone (a text cut in the middle of an emoji) written as
/// U+FFFD: Node sends such a half as it is, and it cannot be read into a String.
fn repair(body: &[u8]) -> Vec<u8> {
    let mut out = body.to_vec();
    let mut i = 0;
    while i < body.len() {
        match unit(&body[i..]) {
            Some(0xD800..=0xDBFF) if matches!(unit(&body[i + 6..]), Some(0xDC00..=0xDFFF)) => i += 12,
            Some(0xD800..=0xDFFF) => {
                out[i..i + 6].copy_from_slice(br"\uFFFD");
                i += 6;
            }
            // any other escape is two bytes to step over, so that the second "\" of "\\" starts nothing
            _ => i += if body[i] == b'\\' { 2 } else { 1 },
        }
    }
    out
}

/// Postgres refuses the NUL character: kept without it, else the message would be tried again for ever.
fn clean(s: Option<String>) -> Option<String> {
    s.map(|s| s.replace('\0', "")).filter(|s| !s.is_empty())
}

/// A WhatsApp id without its ":device" part.
fn without_device(jid: String) -> String {
    match jid.split_once('@') {
        Some((user, server)) => format!("{}@{server}", user.split(':').next().unwrap_or(user)),
        None => jid,
    }
}

/// The text and the file name, where `_message_text` in notifier/api.py finds the text.
fn content(m: Message) -> (Option<String>, Option<String>) {
    if m.conversation.is_some() {
        return (m.conversation, None);
    }
    if let Some(text) = m.extended_text_message.and_then(|p| p.text) {
        return (Some(text), None);
    }
    if let Some(caption) = m.image_message.and_then(|p| p.caption).or_else(|| m.video_message.and_then(|p| p.caption)) {
        return (Some(caption), None);
    }
    if let Some(d) = m.document_message {
        return (d.caption, d.file_name);
    }
    m.document_with_caption_message.and_then(|w| w.message).map_or((None, None), |m| content(*m))
}

/// The row for a body Evolution posted; None unless it is a message with an id and a chat. `now` is the time of a
/// message that names none.
pub fn row(body: &[u8], now: i64) -> Option<Row> {
    // repaired only when it cannot be read as it came: a body may be 40 MB
    let Ok(hook) = serde_json::from_slice::<Hook>(body).or_else(|_| serde_json::from_slice(&repair(body))) else {
        // another event's data may have another shape, which is no loss
        if !serde_json::from_slice::<Hook<serde::de::IgnoredAny>>(body).is_ok_and(|h| h.event.as_deref() != Some("messages.upsert")) {
            crate::log(serde_json::json!({ "error": "a body could not be read, so nothing of it is saved" }));
        }
        return None;
    };
    if hook.event.as_deref() != Some("messages.upsert") {
        return None;
    }
    let data = hook.data?;
    let key = data.key?;
    let message_id = clean(key.id)?;
    let remote = clean(key.remote_jid);
    let is_group = remote.as_ref().is_some_and(|j| j.ends_with("@g.us"));
    // a "@lid" chat is filed under the phone number when Evolution gives it
    let phone = [remote.clone(), clean(key.remote_jid_alt), clean(key.sender_pn)].into_iter().flatten().find(|j| j.ends_with("@s.whatsapp.net"));
    let chat_id = if is_group { remote? } else { phone.map(without_device).or(remote)? };
    let from_me = key.from_me == Some(true);
    let sender = if is_group {
        clean(key.participant_alt).or_else(|| clean(key.participant)).map(without_device)
    } else {
        (!from_me).then(|| chat_id.clone())
    };
    let (text, file_name) = data.message.map(content).unwrap_or_default();
    // seconds, as a number or a string; one past the year 9999 is not a time Postgres takes
    let time = data.message_timestamp.and_then(|t| t.as_i64().or_else(|| t.as_str()?.parse().ok()));
    let sent_at = time.filter(|t| (1..=253_402_300_799).contains(t)).unwrap_or(now);
    Some(Row { chat_id, message_id, is_group, from_me, sender, sender_name: clean(data.push_name), kind: clean(data.message_type), text: clean(text), file_name: clean(file_name), sent_at })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    const NOW: i64 = 1798500000;

    fn read(key: Value, message: Value, time: Value) -> Option<Row> {
        let body = json!({ "event": "messages.upsert",
            "data": { "key": key, "pushName": "HR Desk", "messageType": "conversation", "messageTimestamp": time, "message": message } });
        row(body.to_string().as_bytes(), NOW)
    }
    fn key() -> Value {
        json!({ "remoteJid": "919000000101@s.whatsapp.net", "fromMe": false, "id": "A1" })
    }
    fn text(message: Value) -> Row {
        read(key(), message, json!(1798434000)).unwrap()
    }

    #[test]
    fn a_text_is_read() {
        let r = text(json!({ "conversation": "hello" }));
        assert_eq!((r.chat_id.as_str(), r.message_id.as_str(), r.is_group, r.from_me), ("919000000101@s.whatsapp.net", "A1", false, false));
        assert_eq!((r.sender.as_deref(), r.sender_name.as_deref(), r.kind.as_deref()), (Some("919000000101@s.whatsapp.net"), Some("HR Desk"), Some("conversation")));
        assert_eq!((r.text.as_deref(), r.file_name, r.sent_at), (Some("hello"), None, 1798434000));
        for (kind, field) in [("extendedTextMessage", "text"), ("imageMessage", "caption"), ("videoMessage", "caption")] {
            assert_eq!(text(json!({ kind: { field: "hi" } })).text.as_deref(), Some("hi"), "{kind}");
        }
        // our own one-to-one message has no sender: the chat is the other person
        let mine = read(json!({ "remoteJid": "919000000101@s.whatsapp.net", "fromMe": true, "id": "A2" }), json!(null), json!(1)).unwrap();
        assert_eq!((mine.from_me, mine.sender, mine.text), (true, None, None));
    }

    #[test]
    fn a_file_keeps_its_name_and_caption_only() {
        let document = json!({ "documentMessage": { "fileName": "cv.pdf", "caption": "my cv", "mimetype": "application/pdf" } });
        let wrapped = json!({ "documentWithCaptionMessage": { "message": document.clone() }, "base64": "AAAA" });
        for message in [document, wrapped] {
            let r = text(message);
            assert_eq!((r.file_name.as_deref(), r.text.as_deref()), (Some("cv.pdf"), Some("my cv")));
        }
    }

    #[test]
    fn a_group_message_names_its_writer() {
        let group = "120363000000000001@g.us";
        let key = json!({ "remoteJid": group, "participant": "111@lid", "participantAlt": "919000000101@s.whatsapp.net", "id": "G1" });
        let r = read(key, json!({ "conversation": "hi" }), json!(1)).unwrap();
        assert_eq!((r.chat_id.as_str(), r.is_group, r.sender.as_deref()), (group, true, Some("919000000101@s.whatsapp.net")));
        let r = read(json!({ "remoteJid": group, "participant": "111@lid", "id": "G2" }), json!(null), json!(1)).unwrap();
        assert_eq!(r.sender.as_deref(), Some("111@lid"));
    }

    #[test]
    fn a_lid_chat_uses_the_phone_number() {
        for field in ["remoteJidAlt", "senderPn"] {
            let key = json!({ "remoteJid": "111@lid", field: "919000000101:12@s.whatsapp.net", "id": "L1" });
            assert_eq!(read(key, json!(null), json!(1)).unwrap().chat_id, "919000000101@s.whatsapp.net", "{field}");
        }
        assert_eq!(read(json!({ "remoteJid": "111@lid", "id": "L2" }), json!(null), json!(1)).unwrap().chat_id, "111@lid");
    }

    #[test]
    fn the_time_may_be_a_number_a_string_or_missing() {
        for (time, sent_at) in [(json!(1798434000), 1798434000), (json!("1798434000"), 1798434000), (json!(null), NOW), (json!("soon"), NOW), (json!(i64::MAX), NOW)] {
            assert_eq!(read(key(), json!(null), time.clone()).unwrap().sent_at, sent_at, "{time}");
        }
    }

    #[test]
    fn nul_is_removed() {
        assert_eq!(text(json!({ "conversation": "a\u{0}b" })).text.as_deref(), Some("ab"));
        let r = read(json!({ "remoteJid": "1\u{0}@g.us", "id": "N\u{0}1" }), json!(null), json!(1)).unwrap();
        assert_eq!((r.chat_id.as_str(), r.message_id.as_str()), ("1@g.us", "N1"));
    }

    #[test]
    fn other_events_are_not_messages() {
        assert!(row(br#"{"event":"connection.update","data":{"state":"open"}}"#, NOW).is_none());
        assert!(row(b"not json", NOW).is_none());
        assert!(read(json!({ "remoteJid": "919000000101@s.whatsapp.net" }), json!(null), json!(1)).is_none());
        assert!(read(json!({ "id": "A1" }), json!(null), json!(1)).is_none());
    }

    /// A body as Evolution (Node) writes it, with `raw` put into the JSON string of the text as it stands.
    fn with_text(raw: &str) -> Option<Row> {
        let body = r#"{"event":"messages.upsert","data":{"key":{"remoteJid":"1@g.us","id":"S1"},"pushName":"NAME","message":{"conversation":"TEXT"}}}"#;
        row(body.replace("TEXT", raw).replace("NAME", raw).as_bytes(), NOW)
    }

    #[test]
    fn a_lone_surrogate_is_replaced_and_the_message_kept() {
        for (raw, read) in [(r"a\ud83d", "a\u{FFFD}"), (r"\ude00b", "\u{FFFD}b"), (r"\ud83d\ud83d\ude00", "\u{FFFD}😀"), (r"\uD83D\n", "\u{FFFD}\n")] {
            let r = with_text(raw).expect(raw);
            assert_eq!((r.text.as_deref(), r.sender_name.as_deref()), (Some(read), Some(read)), "{raw}");
        }
    }

    #[test]
    fn a_surrogate_pair_and_a_written_backslash_are_left_as_they_are() {
        // the lone one at the end sends each through the repair
        for (raw, read) in [(r"\ud83d\ude00", "😀"), (r"\\ud83d", r"\ud83d"), (r"\\\ud83d", "\\\u{FFFD}")] {
            assert_eq!(with_text(raw).expect(raw).text.as_deref(), Some(read), "{raw}");
            assert_eq!(with_text(&format!(r"{raw}x\udc00")).expect(raw).text, Some(format!("{read}x\u{FFFD}")), "{raw}");
        }
    }

    #[tokio::test]
    async fn a_save_that_gets_no_answer_ends_at_the_limit() {
        // the system takes the connection, and nothing ever answers on it
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut store = Store::new(&format!("postgres://x:x@{}/x", silent.local_addr().unwrap())).unwrap();
        assert_eq!(store.limit, Duration::from_secs(10));
        store.limit = Duration::from_millis(200);
        let began = std::time::Instant::now();
        let e = store.save("i", &text(json!(null))).await.unwrap_err();
        assert_eq!(kind_of(&e), "connection: timed out");
        assert!(began.elapsed() < Duration::from_secs(3));
    }
}
