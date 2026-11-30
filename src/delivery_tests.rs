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
const OTHER: &str = "!other:example.org";

/// The message sends the homeserver got: (room, transaction ID, content). It answers each with
/// `$ev-<txn>` (the same event for the same ID, as a homeserver does), or 503 while `down`.
#[derive(Clone, Default)]
struct Sends {
    seen: Arc<Mutex<Vec<(String, String, Value)>>>,
    down: Arc<Mutex<bool>>,
    /// Only files answer 503.
    files_down: Arc<Mutex<bool>>,
    /// Answers come only after this long (a request whose answer never comes back).
    hang: Arc<Mutex<Option<std::time::Duration>>>,
}

impl Respond for Sends {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let parts: Vec<&str> = request.url.path().split('/').collect();
        let at = parts.iter().position(|p| *p == "send").unwrap();
        let room = parts[at - 1].replace("%21", "!").replace("%3A", ":");
        let txn = parts[at + 2].to_owned();
        let body: Value = serde_json::from_slice(&request.body).unwrap_or_default();
        let file = body["msgtype"] == "m.file";
        self.seen.lock().unwrap().push((room, txn.clone(), body));
        if *self.down.lock().unwrap() || (file && *self.files_down.lock().unwrap()) {
            return testing::matrix_error(503, "M_UNKNOWN");
        }
        let answer =
            ResponseTemplate::new(200).set_body_json(json!({ "event_id": format!("$ev-{txn}") }));
        match *self.hang.lock().unwrap() {
            Some(delay) => answer.set_delay(delay),
            None => answer,
        }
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
        Self::in_rooms(&[ROOM]).await
    }

    async fn in_rooms(rooms: &[&str]) -> Self {
        let homeserver = Homeserver::new().await;
        let dir = tempfile::tempdir().unwrap();
        let list: Vec<String> = rooms.iter().map(|r| format!("\"{r}\"")).collect();
        let security = testing::security(&format!("allowed_rooms = [{}]", list.join(", ")));
        let bot = homeserver
            .start_bot(&dir.path().join("store"), &security)
            .await
            .unwrap();
        let server = homeserver.server();
        server
            .mock_sync()
            .ok_and_run(&bot.client, |sync| {
                for room in rooms {
                    sync.add_joined_room(testing::sdk_test::JoinedRoomBuilder::new(
                        RoomId::parse(*room).unwrap(),
                    ));
                }
            })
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

/// An email as the send loop takes it (thread found, kept to post), and the outbox's round.
async fn receive(s: &Setup, db: &Db, raw: &RawEmail) {
    let limits = LimitsConfig::default();
    let mut parsed = email::parse(raw, &limits).unwrap();
    email::reconstruct_thread(&mut parsed, db).await;
    let rooms = s
        .bot
        .broadcast_rooms()
        .iter()
        .map(|room| room.room_id().to_owned())
        .collect();
    crate::posts::keep(db, &parsed, &limits, rooms)
        .await
        .unwrap();
    round(s, db).await;
}

/// The outbox of `db`, one try per round and no pause (the pause is the policy's).
fn outbox(db: &Db) -> crate::posts::Outbox {
    crate::posts::outbox(db).with_policy(mxbot_common::outbox::Policy {
        retry: mxbot_common::send::Retry::default().attempts(1),
        ..crate::posts::policy()
    })
}

/// A round of the outbox loop (without its wait).
async fn round(s: &Setup, db: &Db) {
    let limits = LimitsConfig::default();
    let outbox = outbox(db);
    let rooms = s
        .bot
        .broadcast_rooms()
        .iter()
        .map(|room| room.room_id().to_owned())
        .collect();
    crate::posts::fan_out(db, &limits, rooms).await.unwrap();
    let sender = crate::posts::EmailSender {
        db: db.clone(),
        limits,
        zone: mxbot_common::clock::Zone::DEFAULT,
    };
    let done = outbox.deliver_with(&s.bot.client, &sender).await.unwrap();
    crate::posts::after_round(db, &outbox, done).await.unwrap();
}

/// After a restart: the outbox reconciled, then its round.
async fn retry(s: &Setup, db: &Db) {
    outbox(db).reconcile().await.unwrap();
    round(s, db).await;
}

/// The text of the email was sent and that recorded, then the bot stopped before its thread
/// and route were saved.
fn sent_before_its_thread_was_saved(db: &Db, event: &str) {
    db.with(|c| {
        Ok(c.execute(
            "UPDATE mxbot_outbox SET state = 'sent', event_id = ?1, acked = 0
             WHERE json_extract(meta, '$.part') = 'post'",
            [event],
        )?)
    })
    .unwrap();
}

/// Make everything waiting due now (its pause over).
fn due_now(db: &Db) {
    db.with(|c| Ok(c.execute("UPDATE mxbot_outbox SET next_try_at = 0", [])?))
        .unwrap();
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

#[tokio::test]
async fn a_reply_to_an_email_still_waiting_goes_out_after_it_in_its_thread() {
    let s = Setup::new().await;
    let db = s.db();
    *s.sends.down.lock().unwrap() = true;
    receive(&s, &db, &first()).await;
    receive(&s, &db, &reply()).await;
    *s.sends.down.lock().unwrap() = false;
    let tried = s.sends.seen().len();
    due_now(&db);
    retry(&s, &db).await;
    let seen = s.sends.seen();
    let ok = &seen[tried..];
    assert_eq!(ok.len(), 2, "{seen:#?}");
    assert!(ok[0].2["body"]
        .as_str()
        .unwrap()
        .contains("Saturday at ten."));
    assert!(ok[1].2["body"]
        .as_str()
        .unwrap()
        .contains("I bring a rake."));
    let root = format!("$ev-{}", ok[0].1);
    assert_eq!(ok[1].2["m.relates_to"]["rel_type"], "m.thread");
    assert_eq!(ok[1].2["m.relates_to"]["event_id"], root.as_str());
}

#[tokio::test]
async fn an_attachment_that_failed_is_posted_once_it_goes() {
    let s = Setup::new().await;
    let db = s.db();
    *s.sends.files_down.lock().unwrap() = true;
    receive(&s, &db, &with_attachment()).await;
    *s.sends.files_down.lock().unwrap() = false;
    due_now(&db);
    retry(&s, &db).await;
    let files: Vec<(String, String, Value)> = s
        .sends
        .seen()
        .into_iter()
        .filter(|(_, _, body)| body["msgtype"] == "m.file")
        .collect();
    assert_eq!(files.len(), 2, "tried, then posted: {files:#?}");
    assert_eq!(files[0].1, files[1].1, "under one transaction ID");
    let texts = s
        .sends
        .seen()
        .iter()
        .filter(|(_, _, body)| body["msgtype"] == "m.text")
        .count();
    assert_eq!(texts, 1, "the text went once");
}

#[tokio::test]
async fn a_reply_is_in_the_thread_of_its_first_email_in_each_room() {
    let s = Setup::in_rooms(&[ROOM, OTHER]).await;
    let db = s.db();
    receive(&s, &db, &first()).await;
    receive(&s, &db, &reply()).await;
    let seen = s.sends.seen();
    assert_eq!(seen.len(), 4, "{seen:#?}");
    for room in [ROOM, OTHER] {
        let here: Vec<&(String, String, Value)> =
            seen.iter().filter(|(r, _, _)| r == room).collect();
        assert_eq!(here.len(), 2);
        let root = format!("$ev-{}", here[0].1);
        assert_eq!(
            here[1].2["m.relates_to"]["event_id"],
            root.as_str(),
            "in {room}"
        );
    }
}

#[tokio::test]
async fn a_post_a_stop_interrupted_goes_again_with_its_transaction_id_as_one_event() {
    let s = Setup::new().await;
    let db = s.db();
    // the homeserver has the request, its answer never comes: the bot stops meanwhile
    *s.sends.hang.lock().unwrap() = Some(std::time::Duration::from_secs(20));
    let cut = tokio::time::timeout(
        std::time::Duration::from_millis(800),
        receive(&s, &db, &first()),
    )
    .await;
    assert!(cut.is_err(), "the round was cut off");
    drop(db);

    *s.sends.hang.lock().unwrap() = None;
    let db = s.db();
    retry(&s, &db).await;
    let seen = s.sends.seen();
    assert_eq!(seen.len(), 2, "{seen:#?}");
    assert_eq!(seen[0].1, seen[1].1, "one transaction ID: one event");
    let event = format!("$ev-{}", seen[0].1);
    let route = db.get_route_by_matrix_event(&event).await.unwrap().unwrap();
    assert_eq!(route.email_message_id, "m1@example.org");
    retry(&s, &db).await;
    assert_eq!(s.sends.seen().len(), 2, "nothing more");
}

// ── The retry queue's emails, taken over ───────────────────────────────────

/// A database as the image before the outbox left it (its tables as it made them; no numbered
/// migration yet), with emails in its retry queue: one due,
/// one tried three times and waiting, one given up after ten tries, one that does not parse;
/// and an email posted before, with its thread.
fn old_database(path: &std::path::Path, now: i64) -> Vec<(i64, crate::email::ParsedEmail)> {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;")
        .unwrap();
    conn.execute_batch(crate::stored_db_tests::TABLES_BEFORE_NUMBERED_MIGRATIONS)
        .unwrap();
    let limits = LimitsConfig::default();
    let parse = |raw: &RawEmail| email::parse(raw, &limits).unwrap();
    let queued = vec![
        (0, parse(&first())),
        (3, parse(&with_attachment())),
        (
            10,
            parse(&raw(
                9,
                "Subject: Old\r\nMessage-ID: <m9@example.org>",
                "Dropped.",
            )),
        ),
    ];
    for (attempts, email) in &queued {
        conn.execute(
            "INSERT INTO retry_queue (payload, attempts, next_retry_at, created_at) VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![
                serde_json::to_string(email).unwrap(),
                attempts,
                if *attempts == 3 { now + 600 } else { now - 1 },
                now - 3600
            ],
        )
        .unwrap();
    }
    conn.execute(
        "INSERT INTO retry_queue (payload, attempts, next_retry_at, created_at) VALUES ('{', 0, 0, 0)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO thread_map VALUES ('m0@example.org', '$old:example.org', 'm0@example.org', 'INBOX', ?1)",
        [now - 7200],
    )
    .unwrap();
    queued
}

#[tokio::test]
async fn the_retry_queue_is_taken_over_each_open_email_posted_once_with_its_old_transaction_ids() {
    let s = Setup::new().await;
    let now = chrono::Utc::now().timestamp();
    let path = s.dir.path().join("email-bot.sqlite3");
    let queued = old_database(&path, now);
    let db = s.db();
    let count = |db: &Db, sql: &str| -> i64 {
        db.with(|c| Ok(c.query_row(sql, [], |r| r.get(0))?))
            .unwrap()
    };
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM email_posts"),
        2,
        "the two still open"
    );
    drop(db);
    // a second start: nothing again
    let db = s.db();
    assert_eq!(count(&db, "SELECT COUNT(*) FROM email_posts"), 2);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM schema_migrations"), 2);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM retry_queue"),
        4,
        "nothing deleted"
    );

    round(&s, &db).await;
    let limits = LimitsConfig::default();
    // the text the retry queue made its transaction IDs from: the date in UTC
    let old_txn = |email: &crate::email::ParsedEmail, part: &str| {
        let (plain, html) =
            crate::format::format_email(email, &limits, mxbot_common::clock::Zone::UTC);
        let (plain, _) =
            crate::format::fit_to_event(plain, html, crate::format::MAX_EVENT_CONTENT_BYTES);
        let base = crate::matrix_post::post_transaction_base(&email.message_id, &plain);
        crate::matrix_post::transaction_id(&base, ROOM, part).to_string()
    };
    let seen = s.sends.seen();
    assert_eq!(seen.len(), 1, "the due one: {seen:#?}");
    assert_eq!(seen[0].1, old_txn(&queued[0].1, "post"));
    assert!(seen[0].1.starts_with("email-") && seen[0].1.ends_with(&format!("-{ROOM}-post")));
    // the waiting one kept its tries and its wait
    let waiting: (i64, i64) = db
        .with(|c| {
            Ok(c.query_row(
                "SELECT attempts, next_try_at FROM mxbot_outbox
                 WHERE grp = 'retry-2' AND json_extract(meta, '$.part') = 'post'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap();
    assert_eq!(waiting, (3, now + 600));
    due_now(&db);
    round(&s, &db).await;
    let seen = s.sends.seen();
    assert_eq!(seen.len(), 3, "its text and its file: {seen:#?}");
    assert_eq!(seen[1].1, old_txn(&queued[1].1, "post"));
    assert_eq!(seen[2].1, old_txn(&queued[1].1, "attachment-0"));
    // nothing goes twice, also after another start
    drop(db);
    let db = s.db();
    due_now(&db);
    retry(&s, &db).await;
    assert_eq!(s.sends.seen().len(), 3);
    assert!(
        s.sends
            .seen()
            .iter()
            .all(|(_, _, body)| !body.to_string().contains("Dropped.")),
        "the one given up after ten tries stays given up"
    );
    // what an older image runs when it starts still works on this database
    db.with(|c| crate::db::migrate_tables(c)).unwrap();
}

#[tokio::test]
async fn a_post_whose_thread_a_stop_cut_off_gets_it_after_the_restart() {
    let s = Setup::new().await;
    let db = s.db();
    let limits = LimitsConfig::default();
    let parsed = email::parse(&first(), &limits).unwrap();
    let rooms = vec![RoomId::parse(ROOM).unwrap()];
    crate::posts::keep(&db, &parsed, &limits, rooms)
        .await
        .unwrap();
    sent_before_its_thread_was_saved(&db, "$posted:example.org");
    drop(db);

    let db = s.db();
    retry(&s, &db).await;
    assert!(s.sends.seen().is_empty(), "not sent again");
    let route = db
        .get_route_by_matrix_event("$posted:example.org")
        .await
        .unwrap()
        .expect("its route, for a reply by mail");
    assert_eq!(route.email_message_id, "m1@example.org");
    // and the reply goes into its thread
    receive(&s, &db, &reply()).await;
    let seen = s.sends.seen();
    assert_eq!(seen[0].2["m.relates_to"]["event_id"], "$posted:example.org");
}

/// The outbox rows of the emails posted so far as the image before the ledger keyed them
/// (`{email}:{room}:post`, a transaction ID of their own); the emails have no attachments.
fn keyed_as_before(db: &Db) {
    db.with(|c| {
        Ok(c.execute(
            "UPDATE mxbot_outbox SET dedup_key = grp || ':' || room_id || ':post',
                 txn_id = 'before-' || id
             WHERE grp IS NOT NULL",
            [],
        )?)
    })
    .unwrap();
}

#[tokio::test]
async fn a_reply_to_an_email_from_before_the_update_is_in_its_thread_and_nothing_goes_twice() {
    let s = Setup::in_rooms(&[ROOM, OTHER]).await;
    let db = s.db();
    receive(&s, &db, &first()).await;
    keyed_as_before(&db);
    let roots: Vec<(String, String)> = s
        .sends
        .seen()
        .iter()
        .map(|(room, txn, _)| (room.clone(), format!("$ev-{txn}")))
        .collect();
    assert_eq!(roots.len(), 2);
    drop(db);
    // the update: the database opened again, the email fetched once more, then its reply
    let db = s.db();
    retry(&s, &db).await;
    receive(&s, &db, &first()).await;
    receive(&s, &db, &reply()).await;
    let seen = s.sends.seen();
    assert_eq!(seen.len(), 4, "{seen:#?}");
    for (room, root) in roots {
        let (_, _, answer) = seen[2..].iter().find(|(r, _, _)| *r == room).unwrap();
        assert!(answer["body"].as_str().unwrap().contains("I bring a rake."));
        assert_eq!(
            answer["m.relates_to"],
            json!({"rel_type": "m.thread", "event_id": root, "m.in_reply_to": {"event_id": root}}),
            "in {room}"
        );
    }
}

#[tokio::test]
async fn an_emails_parts_go_with_transaction_ids_from_the_email_the_part_and_the_room() {
    let s = Setup::new().await;
    let db = s.db();
    receive(&s, &db, &with_attachment()).await;
    let email: String = db
        .with(|c| Ok(c.query_row("SELECT dedup_key FROM email_posts", [], |r| r.get(0))?))
        .unwrap();
    let room = RoomId::parse(ROOM).unwrap();
    let txn = |part: &str| {
        mxbot_common::ledger::send_key(crate::posts::LEDGER, &email, part)
            .txn_in(&room)
            .to_string()
    };
    let txns: Vec<String> = s.sends.seen().into_iter().map(|(_, t, _)| t).collect();
    assert_eq!(txns, [txn("post"), txn("attachment-0")]);
}

/// An email the image before this one kept (its key made from its text, the time in UTC) and
/// fetched again after the update (a restart before its UID was recorded): kept once, nothing
/// posted again.
#[tokio::test]
async fn an_email_kept_before_the_update_is_kept_once_when_fetched_again() {
    let s = Setup::new().await;
    let db = s.db();
    let limits = LimitsConfig::default();
    let dated = raw(
        4,
        "Subject: Plenum\r\nMessage-ID: <m4@example.org>\r\nDate: Thu, 21 May 2026 14:30:00 +0000",
        "Hi",
    );
    let parsed = email::parse(&dated, &limits).unwrap();
    // the key as that image wrote it
    let text = "📧 Plenum\n👤 Alice <alice@example.org>\n🕒 Thu 21 May 14:30\n\nHi";
    let key = format!(
        "email-{}",
        crate::matrix_post::post_transaction_base(&parsed.message_id, text)
    );
    let payload = serde_json::to_string(&parsed).unwrap();
    db.with(|c| {
        Ok(c.execute(
            "INSERT INTO email_posts (dedup_key, message_id, mailbox, subject, payload, created_at, queued_at)
             VALUES (?1, ?2, 'INBOX', 'Plenum', ?3, 0, 0)",
            rusqlite::params![key, parsed.message_id, payload],
        )?)
    })
    .unwrap();
    let rooms = vec![RoomId::parse(ROOM).unwrap()];
    let new = crate::posts::keep(&db, &parsed, &limits, rooms)
        .await
        .unwrap();
    assert!(!new, "kept once");
    round(&s, &db).await;
    assert!(s.sends.seen().is_empty(), "not posted again");
}
