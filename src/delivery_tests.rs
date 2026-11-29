//! What reaches the homeserver when emails are posted: what the events say, in which order,
//! under which transaction IDs, after a failure and after a restart. Against the mock
//! homeserver; a restart is the database closed and opened again.

use std::sync::{Arc, Mutex};

use mxbot_common::{
    matrix_sdk::ruma::RoomId,
    testing::{
        self,
        wiremock::{matchers, Mock, Request, Respond, ResponseTemplate},
        Homeserver,
    },
    Bot,
};
use serde_json::{json, Value};

use crate::{config::LimitsConfig, db::Db, email, email::RawEmail};

const ROOM: &str = "!list:example.org";

/// The message sends the homeserver got: (room, transaction ID, content). It answers each with
/// `$ev-<txn>` (the same event for the same ID, as a homeserver does), or 503 while `down`.
#[derive(Clone, Default)]
struct Sends {
    seen: Arc<Mutex<Vec<(String, String, Value)>>>,
    down: Arc<Mutex<bool>>,
}

impl Respond for Sends {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let parts: Vec<&str> = request.url.path().split('/').collect();
        let at = parts.iter().position(|p| *p == "send").unwrap();
        let room = parts[at - 1].replace("%21", "!").replace("%3A", ":");
        let txn = parts[at + 2].to_owned();
        let body: Value = serde_json::from_slice(&request.body).unwrap_or_default();
        self.seen.lock().unwrap().push((room, txn.clone(), body));
        if *self.down.lock().unwrap() {
            return testing::matrix_error(503, "M_UNKNOWN");
        }
        ResponseTemplate::new(200).set_body_json(json!({ "event_id": format!("$ev-{txn}") }))
    }
}

impl Sends {
    fn seen(&self) -> Vec<(String, String, Value)> {
        self.seen.lock().unwrap().clone()
    }
}

struct Setup {
    _homeserver: Homeserver,
    bot: Bot,
    sends: Sends,
    dir: tempfile::TempDir,
}

impl Setup {
    async fn new() -> Self {
        let homeserver = Homeserver::new().await;
        let dir = tempfile::tempdir().unwrap();
        let security = testing::security(&format!("allowed_rooms = [\"{ROOM}\"]"));
        let bot = homeserver
            .start_bot(&dir.path().join("store"), &security)
            .await
            .unwrap();
        let server = homeserver.server();
        server
            .sync_joined_room(&bot.client, &RoomId::parse(ROOM).unwrap())
            .await;
        // (the SDK's own mocks expect its test client's token: these answer the bot's)
        for (verb, path, answer) in [
            (
                "GET",
                r"/state/m\.room\.encryption",
                testing::matrix_error(404, "M_NOT_FOUND"),
            ),
            (
                "GET",
                r"/media/config$",
                ResponseTemplate::new(200).set_body_json(json!({"m.upload.size": 50_000_000})),
            ),
            (
                "POST",
                r"/upload$",
                ResponseTemplate::new(200)
                    .set_body_json(json!({"content_uri": "mxc://example.org/file"})),
            ),
        ] {
            Mock::given(matchers::method(verb))
                .and(matchers::path_regex(path))
                .respond_with(answer)
                .mount(server.server())
                .await;
        }
        let sends = Sends::default();
        Mock::given(matchers::method("PUT"))
            .and(matchers::path_regex(r"/send/m\.room\.message/"))
            .respond_with(sends.clone())
            .mount(server.server())
            .await;
        Self {
            _homeserver: homeserver,
            bot,
            sends,
            dir,
        }
    }

    fn db(&self) -> Db {
        Db::open(self.dir.path().join("email-bot.sqlite3")).unwrap()
    }
}

fn raw(uid: u32, headers: &str, body: &str) -> RawEmail {
    RawEmail {
        uid,
        mailbox: "INBOX".to_owned(),
        raw: format!("From: Alice <alice@example.org>\r\n{headers}\r\n\r\n{body}")
            .replace("\r\n", "\n")
            .replace('\n', "\r\n")
            .into_bytes(),
    }
}

fn first() -> RawEmail {
    raw(
        1,
        "Subject: Garden day\r\nMessage-ID: <m1@example.org>",
        "Saturday at ten.",
    )
}

fn reply() -> RawEmail {
    raw(
        2,
        "Subject: Re: Garden day\r\nMessage-ID: <m2@example.org>\r\nIn-Reply-To: <m1@example.org>\r\nReferences: <m1@example.org>",
        "I bring a rake.",
    )
}

fn with_attachment() -> RawEmail {
    raw(
        3,
        "Subject: Plan\r\nMessage-ID: <m3@example.org>\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"b\"",
        "--b\r\nContent-Type: text/plain\r\n\r\nSee the plan.\r\n--b\r\nContent-Type: application/pdf\r\nContent-Disposition: attachment; filename=\"plan.pdf\"\r\nContent-Transfer-Encoding: base64\r\n\r\nJVBERi0xLjc=\r\n--b--\r\n",
    )
}

// ── How the bot takes an email in and tries again: the one place that knows the code ──

/// An email as the send loop takes it (thread found, posted or kept for later).
async fn receive(s: &Setup, db: &Db, raw: &RawEmail) {
    let limits = LimitsConfig::default();
    let mut parsed = email::parse(raw, &limits).unwrap();
    email::reconstruct_thread(&mut parsed, db).await;
    if crate::matrix_post::post_email(&s.bot, &parsed, db, &limits)
        .await
        .is_err()
    {
        assert_eq!(
            crate::queue_for_retry(db, &parsed).await,
            crate::imap_sync::Handled::Done
        );
    }
}

/// What the retry worker does in one round (without its wait).
async fn retry(s: &Setup, db: &Db) {
    let limits = LimitsConfig::default();
    for (id, payload, _) in db.pop_retry(100).await.unwrap() {
        let parsed: crate::email::ParsedEmail = serde_json::from_str(&payload).unwrap();
        if crate::matrix_post::post_email(&s.bot, &parsed, db, &limits)
            .await
            .is_ok()
        {
            db.ack_retry(id).await.unwrap();
        }
    }
}

/// Make everything waiting due now (the retry worker's pause over).
fn due_now(db: &Db) {
    db.make_retries_due();
}

// ── The behaviour ───────────────────────────────────────────────────────────

#[tokio::test]
async fn an_email_its_reply_and_an_attachment_reach_the_room_as_before() {
    let s = Setup::new().await;
    let db = s.db();
    receive(&s, &db, &first()).await;
    receive(&s, &db, &reply()).await;
    receive(&s, &db, &with_attachment()).await;
    let seen = s.sends.seen();
    assert_eq!(seen.len(), 4, "{seen:#?}");
    assert!(seen.iter().all(|(room, _, _)| room == ROOM));
    let (_, root_txn, root) = &seen[0];
    assert_eq!(root["msgtype"], "m.text");
    assert!(root["body"].as_str().unwrap().contains("Garden day"));
    assert!(root["body"].as_str().unwrap().contains("Saturday at ten."));
    assert_eq!(root["format"], "org.matrix.custom.html");
    assert_eq!(root["m.mentions"], json!({}));
    assert!(root.get("m.relates_to").is_none());
    // the reply in the thread of the first
    let (_, _, answer) = &seen[1];
    assert!(answer["body"].as_str().unwrap().contains("I bring a rake."));
    let root_event = format!("$ev-{root_txn}");
    assert_eq!(
        answer["m.relates_to"],
        json!({"rel_type": "m.thread", "event_id": root_event,
               "m.in_reply_to": {"event_id": root_event}})
    );
    // the text first, then the file
    assert!(seen[2].2["body"]
        .as_str()
        .unwrap()
        .contains("See the plan."));
    assert_eq!(
        seen[3].2,
        json!({"msgtype": "m.file", "body": "plan.pdf", "url": "mxc://example.org/file",
               "info": {"mimetype": "application/pdf", "size": 8}, "m.mentions": {}})
    );
    // transaction IDs: one per email, room and part
    let txns: Vec<&String> = seen.iter().map(|(_, t, _)| t).collect();
    let mut unique = txns.clone();
    unique.dedup();
    assert_eq!(unique.len(), 4);
    // the route of a reply from Matrix: the event of the first email maps to its Message-ID
    let route = db
        .get_route_by_matrix_event(&root_event)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(route.email_message_id, "m1@example.org");
}

#[tokio::test]
async fn an_email_while_the_homeserver_is_down_is_posted_once_when_it_is_back_also_after_a_restart()
{
    let s = Setup::new().await;
    let db = s.db();
    *s.sends.down.lock().unwrap() = true;
    receive(&s, &db, &first()).await;
    let failed = s.sends.seen();
    assert!(!failed.is_empty(), "it was tried");
    drop(db);

    // the bot started again; the homeserver is back
    *s.sends.down.lock().unwrap() = false;
    let db = s.db();
    due_now(&db);
    retry(&s, &db).await;
    let seen = s.sends.seen();
    let ok = &seen[failed.len()..];
    assert_eq!(ok.len(), 1, "posted once: {seen:#?}");
    assert_eq!(
        ok[0].1, failed[0].1,
        "with the transaction ID of the first try"
    );
    assert_eq!(ok[0].2, failed[0].2, "saying the same");
    // nothing left to do
    due_now(&db);
    retry(&s, &db).await;
    assert_eq!(s.sends.seen().len(), seen.len());
}
