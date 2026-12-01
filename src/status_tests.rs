//! What someone who writes to the list from the chat sees of their mail's delivery, against
//! the mock homeserver: the message goes through the bot's reply handler, the mail server's
//! answer is the retry worker's record of it, the list's copy comes in as an email. A restart is
//! the database and the outbox opened anew.

use std::collections::HashSet;

use mxbot_common::{
    matrix_sdk::ruma::{EventId, RoomId, UserId},
    testing::{self, events, Homeserver},
    Bot,
};
use serde_json::{json, Value};

use crate::{
    config::{LimitsConfig, MailingListConfig, SmtpConfig},
    db::Db,
    email::RawEmail,
    matrix_reply::ReplyState,
};

const LIST: &str = "!list:example.org";
const ALICE: &str = "@alice:example.org";
/// How long the list has to send a copy back (house-infra's value).
const TIMEOUT: u64 = 3600;

fn room(id: &str) -> &RoomId {
    <&RoomId>::try_from(id).unwrap()
}

struct Bench {
    server: Homeserver,
    bot: Bot,
    inbound: mxbot_common::dispatch::Inbound,
    db: Db,
    dir: tempfile::TempDir,
}

/// The bot in the list's room; new threads from Matrix allowed; the mail server is away (the
/// handler's own try fails, the test says when it took a mail).
async fn email_bot() -> Bench {
    let server = Homeserver::new().await;
    let dir = tempfile::tempdir().unwrap();
    let bot = server
        .start_bot(
            &dir.path().join("store"),
            &testing::security(&format!("allowed_rooms = [\"{LIST}\"]")),
        )
        .await
        .unwrap();
    server.join(&bot, room(LIST)).await;
    server.accept_sends().await;
    let db = Db::open(dir.path().join("email-bot.sqlite3")).unwrap();
    let smtp_config: SmtpConfig = toml::from_str(&format!(
        "host = \"127.0.0.1\"\nport = 1\nusername = \"list\"\nfrom_address = \"list@example.org\"\n\
         list_address = \"house@example.org\"\nallow_new_threads_from_matrix = true\n\
         list_confirmation_timeout_secs = {TIMEOUT}"
    ))
    .unwrap();
    let state = ReplyState {
        allowed_repliers: HashSet::new(),
        smtp_config,
        smtp_password: "secret".to_owned(),
        db: db.clone(),
        allowed_rooms: mxbot_common::config::RoomAllowList::Only(HashSet::from([
            room(LIST).to_owned()
        ])),
    };
    let inbound = crate::inbound(&bot, Some(state)).start().await.unwrap();
    Bench {
        server,
        bot,
        inbound,
        db,
        dir,
    }
}

impl Bench {
    /// Alice writes `text` into the list's room as `event` (a new thread on the list); the bot
    /// takes it up and its own try at the mail server fails.
    async fn alice_writes(&self, event: &str, text: &str) {
        let message = events(room(LIST), &UserId::parse(ALICE).unwrap())
            .text_msg(text)
            .event_id(<&EventId>::try_from(event).unwrap())
            .into_raw_sync();
        self.server
            .deliver(&self.bot.client, &self.inbound, room(LIST), [message])
            .await;
        // the handler's own try, in a task of its own, fails at once
        for _ in 0..100 {
            if self.status(event) == "failed" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(self.status(event), "failed");
    }

    /// The mail of `event` is being sent (the answer of the mail server is awaited).
    fn sending(&self, event: &str) {
        self.db
            .with(|c| {
                Ok(c.execute(
                    "UPDATE message_routes SET smtp_status = 'pending' WHERE matrix_event_id = ?1",
                    [event],
                )?)
            })
            .unwrap();
    }

    fn status(&self, event: &str) -> String {
        self.db
            .with(|c| {
                Ok(c.query_row(
                    "SELECT smtp_status FROM message_routes WHERE matrix_event_id = ?1",
                    [event],
                    |r| r.get(0),
                )?)
            })
            .unwrap()
    }

    /// The mail server took the mail of `event` (the retry worker's record of it).
    async fn mail_server_takes(&self, event: &str) {
        self.db.mark_route_smtp_accepted(event).await.unwrap();
    }

    /// The list's copy of the mail of `event` comes in, as the bot fetches it.
    async fn list_copy_of(&self, event: &str) {
        let raw = format!(
            "From: House <house@example.org>\r\nTo: house@example.org\r\nList-Id: <house.example.org>\r\n\
             Subject: Alice via Matrix\r\nMessage-ID: <copy-{n}@example.org>\r\nX-Bridge-Origin: matrix\r\n\
             X-Matrix-Event-ID: {event}\r\n\r\nthe copy\r\n",
            n = event.trim_start_matches('$'),
        );
        let raw = RawEmail {
            uid: 7,
            mailbox: "INBOX".to_owned(),
            raw: raw.into_bytes(),
        };
        let list = MailingListConfig {
            list_id: Some("house.example.org".to_owned()),
            ..Default::default()
        };
        crate::handle_email(&self.bot, &raw, &self.db, &list, &LimitsConfig::default()).await;
    }

    /// The mail of `event` was taken by the mail server longer ago than the list has.
    fn long_ago(&self, event: &str) {
        self.db
            .with(|c| {
                Ok(c.execute(
                    "UPDATE message_routes SET smtp_accepted_at = smtp_accepted_at - ?2
                     WHERE matrix_event_id = ?1",
                    rusqlite::params![event, TIMEOUT as i64 + 60],
                )?)
            })
            .unwrap();
    }

    /// A round of the delivery confirmation (once a minute in the bot).
    async fn confirmation_round(&self) {
        crate::confirm_deliveries(
            &self.db,
            &crate::posts::outbox(&self.db),
            TIMEOUT,
            &mxbot_common::supervise::report("delivery confirmation under test"),
        )
        .await;
    }

    /// A round of the outbox loop (without its wait).
    async fn outbox_round(&self) {
        let limits = LimitsConfig::default();
        let outbox = crate::posts::outbox(&self.db).with_policy(mxbot_common::outbox::Policy {
            retry: mxbot_common::send::Retry::default().attempts(1),
            ..crate::posts::policy()
        });
        let sender = crate::posts::EmailSender {
            db: self.db.clone(),
            limits,
            zone: mxbot_common::clock::Zone::DEFAULT,
        };
        let done = outbox
            .deliver_with(&self.bot.client, &sender)
            .await
            .unwrap();
        crate::posts::after_round(&self.db, &outbox, done)
            .await
            .unwrap();
    }

    /// What the bot sent into the list's room: (event type, content).
    async fn sent(&self) -> Vec<(String, Value)> {
        self.server
            .sent()
            .await
            .into_iter()
            .filter(|sent| sent.room.as_str() == LIST)
            .map(|sent| (sent.event_type, sent.content))
            .collect()
    }
}

fn notice(event: &str) -> String {
    format!(
        "⚠️ Email delivery unconfirmed\n\n📤 The mail server accepted the message for event {event}.\n📭 But no copy came back from the mailing list within 60 minutes.\n🔁 I did not resend it."
    )
}

// ── Before the delivery status on the message (and with it switched off) ─────

#[tokio::test]
async fn today_a_mail_from_the_chat_gets_no_answer_and_unconfirmed_a_notice_loose_in_the_room() {
    let bench = email_bot().await;
    let _ = &bench.dir;
    bench.alice_writes("$alice", "Hello list").await;
    bench.outbox_round().await;
    assert_eq!(bench.sent().await, [], "taken up: nothing in the room");
    bench.mail_server_takes("$alice").await;
    bench.outbox_round().await;
    assert_eq!(bench.sent().await, [], "taken by the mail server: nothing");
    bench.confirmation_round().await;
    bench.outbox_round().await;
    assert_eq!(bench.sent().await, [], "within the hour: nothing");
    bench.long_ago("$alice");
    bench.confirmation_round().await;
    bench.outbox_round().await;
    bench.confirmation_round().await;
    bench.outbox_round().await;
    assert_eq!(
        bench.sent().await,
        [(
            "m.room.message".to_owned(),
            json!({"msgtype": "m.text", "body": notice("$alice"), "m.mentions": {}})
        )],
        "unconfirmed: one notice, loose in the room, naming the event"
    );
    assert_eq!(bench.status("$alice"), "delivery_unconfirmed");
    bench.list_copy_of("$alice").await;
    bench.outbox_round().await;
    assert_eq!(bench.sent().await.len(), 1, "the copy late: nothing more");
    assert_eq!(bench.status("$alice"), "list_confirmed");
}

#[tokio::test]
async fn today_a_mail_whose_list_copy_comes_in_time_gets_nothing_at_all() {
    let bench = email_bot().await;
    bench.alice_writes("$alice", "Hello list").await;
    bench.mail_server_takes("$alice").await;
    bench.list_copy_of("$alice").await;
    bench.outbox_round().await;
    assert_eq!(bench.status("$alice"), "list_confirmed");
    bench.long_ago("$alice");
    bench.confirmation_round().await;
    bench.outbox_round().await;
    assert_eq!(bench.sent().await, []);
    // a copy that comes while the mail server's answer is still awaited is a confirmation too
    bench.alice_writes("$early", "Hello again").await;
    bench.sending("$early");
    bench.list_copy_of("$early").await;
    bench.mail_server_takes("$early").await;
    bench.outbox_round().await;
    assert_eq!(bench.status("$early"), "list_confirmed");
    assert_eq!(bench.sent().await, []);
}
