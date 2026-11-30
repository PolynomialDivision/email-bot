//! A database as the image before the update left it, in each form it can have in production,
//! opened and read by the bot. The tables the bot made before numbered migrations are written
//! as that image wrote them (SQLite keeps that text, `sqlite_master`); after them the two
//! numbered migrations it applied.

use std::path::Path;

use mxbot_common::matrix_sdk::ruma::OwnedRoomId;
use rusqlite::Connection;

use crate::{
    config::LimitsConfig,
    db::Db,
    email::{self, RawEmail},
    posts,
};

/// The tables every database has had since before numbered migrations, as the image before
/// made them in a database it created.
pub(crate) const TABLES_BEFORE_NUMBERED_MIGRATIONS: &str = "
            CREATE TABLE IF NOT EXISTS seen_emails (
                uid INTEGER NOT NULL,
                mailbox TEXT NOT NULL,
                message_id TEXT,
                processed_at INTEGER NOT NULL,
                PRIMARY KEY (uid, mailbox)
            );

            CREATE TABLE IF NOT EXISTS thread_map (
                message_id TEXT PRIMARY KEY,
                matrix_event_id TEXT NOT NULL,
                thread_root_id TEXT NOT NULL,
                mailbox TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS retry_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                payload TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_retry_at INTEGER NOT NULL,
                created_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            -- Bidirectional bridge routing table.
            -- origin='email': an email was posted to Matrix (smtp_* columns are NULL).
            -- origin='matrix': a Matrix reply is being sent as email.
            --   smtp_status: 'pending' | 'failed' | 'smtp_accepted' |
            --                'list_confirmed' | 'delivery_unconfirmed'
            CREATE TABLE IF NOT EXISTS message_routes (
                matrix_event_id TEXT PRIMARY KEY,
                email_message_id TEXT NOT NULL,
                thread_root_email_message_id TEXT,
                subject TEXT,
                origin TEXT NOT NULL,
                smtp_status TEXT,
                smtp_attempts INTEGER NOT NULL DEFAULT 0,
                smtp_next_retry_at INTEGER,
                smtp_payload TEXT,
                room_id TEXT,
                smtp_accepted_at INTEGER,
                list_confirmed_at INTEGER,
                delivery_unconfirmed_at INTEGER,
                delivery_notice_claimed_at INTEGER,
                delivery_notice_sent_at INTEGER,
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_routes_email_id
                ON message_routes(email_message_id);
            ";

/// `message_routes` as a database created before July 2026 has it: the columns after
/// `smtp_payload` were added by the image before (`ALTER TABLE … ADD COLUMN`).
const MESSAGE_ROUTES_OF_MAY: &str = "CREATE TABLE message_routes (
                matrix_event_id TEXT PRIMARY KEY,
                email_message_id TEXT NOT NULL,
                thread_root_email_message_id TEXT,
                subject TEXT,
                origin TEXT NOT NULL,
                smtp_status TEXT,
                smtp_attempts INTEGER NOT NULL DEFAULT 0,
                smtp_next_retry_at INTEGER,
                smtp_payload TEXT,
                created_at INTEGER NOT NULL
            , room_id TEXT, smtp_accepted_at INTEGER, list_confirmed_at INTEGER, delivery_unconfirmed_at INTEGER, delivery_notice_claimed_at INTEGER, delivery_notice_sent_at INTEGER);";

/// Where a database in production can come from.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Created {
    /// by the image before the update (or since July 2026)
    ByTheImageBefore,
    /// in May 2026, brought up to date by the image before
    InMay,
}

/// The tables of before numbered migrations, as `created`.
pub(crate) fn tables(created: Created) -> String {
    match created {
        Created::ByTheImageBefore => TABLES_BEFORE_NUMBERED_MIGRATIONS.to_owned(),
        Created::InMay => {
            let start = TABLES_BEFORE_NUMBERED_MIGRATIONS
                .find("CREATE TABLE IF NOT EXISTS message_routes")
                .unwrap();
            let end = TABLES_BEFORE_NUMBERED_MIGRATIONS
                .find("CREATE INDEX IF NOT EXISTS idx_routes_email_id")
                .unwrap();
            format!(
                "{}{MESSAGE_ROUTES_OF_MAY}\n            {}",
                &TABLES_BEFORE_NUMBERED_MIGRATIONS[..start],
                &TABLES_BEFORE_NUMBERED_MIGRATIONS[end..]
            )
        }
    }
}

/// The numbered migrations the image before applied: the shared outbox's table, then
/// `email_posts` (which takes the retry queue's emails over).
fn migrations_of_the_image_before() -> [(i64, &'static str); 2] {
    [
        (1, mxbot_common::outbox::sqlite::SCHEMA),
        (2, include_str!("../migrations/002_email_posts.sql")),
    ]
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

/// The database file `path` as the image before left it, created as `created`: an email of
/// the retry queue taken over (not posted yet, the bot was in no room), one that does not
/// parse left behind; an email posted with its thread and route; a reply from Matrix waiting
/// for SMTP and one sent; the IMAP state.
pub(crate) fn left_by_the_image_before(path: &Path, created: Created, now: i64) {
    let mut conn = Connection::open(path).unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;")
        .unwrap();
    conn.execute_batch(&tables(created)).unwrap();
    let waiting = email::parse(
        &raw(
            7,
            "Subject: Garden day\r\nMessage-ID: <m7@example.org>\r\nIn-Reply-To: <m1@example.org>\r\nReferences: <m1@example.org>",
            "Saturday at ten.",
        ),
        &LimitsConfig::default(),
    )
    .unwrap();
    conn.execute(
        "INSERT INTO retry_queue (payload, attempts, next_retry_at, created_at)
         VALUES (?1, 2, ?2, ?3), ('{', 0, 0, 0)",
        rusqlite::params![
            serde_json::to_string(&waiting).unwrap(),
            now - 60,
            now - 3600
        ],
    )
    .unwrap();
    mxbot_common::sqlite::migrate(&mut conn, &migrations_of_the_image_before()).unwrap();
    conn.execute_batch(&format!(
        "INSERT INTO seen_emails VALUES (5, 'INBOX', 'm1@example.org', {now} - 7200),
                                        (7, 'INBOX', 'm7@example.org', {now} - 3600);
         INSERT INTO meta VALUES ('last_uid:INBOX', '7');
         INSERT INTO thread_map VALUES ('m1@example.org', '$post1:example.org',
                                        'm1@example.org', 'INBOX', {now} - 7200);
         INSERT INTO message_routes (matrix_event_id, email_message_id, subject, origin, room_id,
                                     created_at)
             VALUES ('$post1:example.org', 'm1@example.org', 'Garden', 'email',
                     '!list:example.org', {now} - 7200);
         INSERT INTO message_routes (matrix_event_id, email_message_id,
                                     thread_root_email_message_id, subject, origin, smtp_status,
                                     smtp_attempts, smtp_next_retry_at, smtp_payload, room_id,
                                     created_at)
             VALUES ('$reply:example.org', 'reply-1@example.org', 'm1@example.org',
                     'Re: Garden', 'matrix', 'failed', 3, {now} - 10, 'payload of the reply',
                     '!list:example.org', {now} - 1800),
                    ('$sent:example.org', 'reply-0@example.org', 'm1@example.org',
                     'Re: Garden', 'matrix', 'smtp_accepted', 1, NULL, NULL,
                     '!list:example.org', {now} - 5400);"
    ))
    .unwrap();
}

/// What the bot reads from its database, in a line each.
async fn what_the_bot_reads(db: &Db) -> Vec<String> {
    let route = db
        .get_route_by_matrix_event("$post1:example.org")
        .await
        .unwrap()
        .unwrap();
    let failed = db.get_failed_smtp_routes(10).await.unwrap();
    vec![
        format!(
            "seen: {} {}",
            db.uid_seen("INBOX", 5).await.unwrap(),
            db.uid_seen("INBOX", 6).await.unwrap()
        ),
        format!("last uid: {}", db.get_last_uid("INBOX").await.unwrap()),
        format!(
            "thread of m1: {:?}",
            db.get_thread_root("m1@example.org").await.unwrap()
        ),
        format!(
            "kept thread of m7: {:?}",
            db.kept_thread_root("m7@example.org").await.unwrap()
        ),
        format!(
            "route: {} {:?} {:?} {}",
            route.email_message_id, route.thread_root_email_message_id, route.subject, route.origin
        ),
        format!("smtp queue: {}", db.smtp_queue_stats().await.unwrap().0),
        format!(
            "smtp retries: {:?}",
            failed
                .iter()
                .map(|r| (
                    r.matrix_event_id.as_str(),
                    r.smtp_payload.as_str(),
                    r.attempts
                ))
                .collect::<Vec<_>>()
        ),
        format!(
            "sent by the bridge: {} {}",
            db.is_bridge_sent_email("reply-0@example.org")
                .await
                .unwrap(),
            db.is_bridge_sent_email("m1@example.org").await.unwrap()
        ),
    ]
}

const READ: &[&str] = &[
    "seen: true false",
    "last uid: 7",
    "thread of m1: Some((\"$post1:example.org\", \"m1@example.org\"))",
    "kept thread of m7: Some(\"m7@example.org\")",
    "route: m1@example.org None Some(\"Garden\") email",
    "smtp queue: 1",
    "smtp retries: [(\"$reply:example.org\", \"payload of the reply\", 3)]",
    "sent by the bridge: true false",
];

/// The bot reads what the image before left in `created`'s database, posts the email it took
/// over once, and goes on with the IMAP state.
async fn the_bot_takes_over(created: Created) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("email-bot.sqlite3");
    let now = chrono::Utc::now().timestamp();
    left_by_the_image_before(&path, created, now);

    let db = Db::open(&path).unwrap();
    assert_eq!(what_the_bot_reads(&db).await, READ, "{created:?}");
    let room: OwnedRoomId = "!list:example.org".try_into().unwrap();
    let limits = LimitsConfig::default();
    assert_eq!(
        posts::fan_out(&db, &limits, vec![room.clone()])
            .await
            .unwrap(),
        1,
        "{created:?}"
    );
    db.mark_uid_seen("INBOX", 8, Some("m8@example.org"))
        .await
        .unwrap();
    db.set_last_uid("INBOX", 8).await.unwrap();
    db.mark_route_smtp_accepted("$reply:example.org")
        .await
        .unwrap();
    drop(db);

    // after a restart: nothing taken over twice, the new state read
    let db = Db::open(&path).unwrap();
    assert_eq!(
        posts::fan_out(&db, &limits, vec![room]).await.unwrap(),
        0,
        "{created:?}"
    );
    assert!(db.uid_seen("INBOX", 8).await.unwrap());
    assert_eq!(db.get_last_uid("INBOX").await.unwrap(), 8);
    assert_eq!(db.smtp_queue_stats().await.unwrap().0, 0, "{created:?}");
    assert!(db
        .is_bridge_sent_email("reply-1@example.org")
        .await
        .unwrap());
}

#[tokio::test]
async fn a_database_the_image_before_created_is_read_and_carried_on() {
    the_bot_takes_over(Created::ByTheImageBefore).await;
}

#[tokio::test]
async fn a_database_from_may_is_read_and_carried_on() {
    the_bot_takes_over(Created::InMay).await;
}
