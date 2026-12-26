//! What someone who writes to the list from the chat sees of their mail's delivery, against
//! the mock homeserver: the message goes through the bot's reply handler, the mail server's
//! answer is the retry worker's record of it, the list's copy comes in as an email. A restart is
//! the database and the outbox opened anew. A mail server that refuses is one on this machine
//! that answers every connection with a negative greeting.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};

use mxbot_common::{
    matrix_sdk::{
        ruma::{EventId, RoomId, UserId},
        Room,
    },
    testing::{
        self, events,
        wiremock::{matchers, Mock, ResponseTemplate},
        Away, Homeserver,
    },
    Bot,
};
use serde_json::{json, Value};

use crate::{
    config::{LimitsConfig, MailingListConfig, SmtpConfig},
    db::Db,
    email::RawEmail,
    matrix_reply::ReplyState,
};

/// A mail server on this machine that answers every connection with its greeting (an SMTP
/// reply line, the test sets it) and hangs up: lettre takes a negative greeting as the server's
/// answer, for good (5xx) or for now (4xx).
struct MailServer {
    port: u16,
    greeting: Arc<Mutex<String>>,
    /// The connections it answered so far.
    connections: Arc<std::sync::atomic::AtomicUsize>,
}

impl MailServer {
    async fn start(greeting: &str) -> Self {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let greeting = Arc::new(Mutex::new(greeting.to_owned()));
        let says = greeting.clone();
        let connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = connections.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let line = format!("{}\r\n", says.lock().unwrap());
                let _ = socket.write_all(line.as_bytes()).await;
            }
        });
        Self {
            port,
            greeting,
            connections,
        }
    }

    /// How many connections it answered so far: the tries that reached it.
    fn connections(&self) -> usize {
        self.connections.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// From now on it greets with `greeting`.
    fn says(&self, greeting: &str) {
        *self.greeting.lock().unwrap() = greeting.to_owned();
    }
}

/// What the mail server says while it cannot take mail for a while.
const BUSY: &str = "421 4.3.2 Busy, try again later";
/// What it says when it refuses for good.
const REFUSED: &str = "554 5.7.1 Relay access denied";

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
    /// The delivery status on the message (`[smtp] delivery_status_on_message`).
    on: bool,
    away: Away,
    smtp_config: SmtpConfig,
    mail_server: MailServer,
}

/// The bot in the list's room, the delivery status on the message `on` or off; new threads
/// from Matrix allowed; the mail server is busy (the handler's own try fails for now, the test
/// says when it took a mail). The homeserver keeps the bot's reactions and can be away.
async fn email_bot(on: bool) -> Bench {
    let mail_server = MailServer::start(BUSY).await;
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
    server.serves_reactions_it_made().await;
    let away = server.away().await;
    let db = Db::open(dir.path().join("email-bot.sqlite3"))
        .unwrap()
        .delivery_status_on_message(on);
    let smtp_config: SmtpConfig = toml::from_str(&format!(
        "host = \"127.0.0.1\"\nport = {port}\nusername = \"list\"\nfrom_address = \"list@example.org\"\n\
         list_address = \"house@example.org\"\nallow_new_threads_from_matrix = true\n\
         list_confirmation_timeout_secs = {TIMEOUT}",
        port = mail_server.port,
    ))
    .unwrap();
    let state = ReplyState {
        allowed_repliers: HashSet::new(),
        ignore_users: HashSet::new(),
        smtp_config: smtp_config.clone(),
        smtp_password: "secret".to_owned(),
        db: db.clone(),
        allowed_rooms: mxbot_common::config::RoomAllowList::Only(HashSet::from([
            room(LIST).to_owned()
        ])),
        outbox: crate::posts::outbox(&db),
    };
    let inbound = crate::inbound(&bot, Some(state)).start().await.unwrap();
    Bench {
        server,
        bot,
        inbound,
        db,
        dir,
        on,
        away,
        smtp_config,
        mail_server,
    }
}

impl Bench {
    /// Alice writes `text` into the list's room as `event` (a new thread on the list); the bot
    /// takes it up and its own try at the mail server fails.
    async fn alice_writes(&self, event: &str, text: &str) {
        self.alice_answers(event, text, None).await;
    }

    /// As [`Self::alice_writes`], in the thread of `root` when given (an email's post).
    async fn alice_answers(&self, event: &str, text: &str, root: Option<&str>) {
        self.alice_answers_and_waits(event, text, root, "failed")
            .await;
    }

    /// As [`Self::alice_answers`], the handler's own try ending its mail in `status`.
    async fn alice_answers_and_waits(
        &self,
        event: &str,
        text: &str,
        root: Option<&str>,
        status: &str,
    ) {
        let mut message = events(room(LIST), &UserId::parse(ALICE).unwrap())
            .text_msg(text)
            .event_id(<&EventId>::try_from(event).unwrap());
        if let Some(root) = root {
            let root = <&EventId>::try_from(root).unwrap();
            message = message.in_thread(root, root);
        }
        let message = message.into_raw_sync();
        self.server
            .deliver(&self.bot.client, &self.inbound, room(LIST), [message])
            .await;
        // the handler's own try, in a task of its own, fails at once
        for _ in 0..100 {
            if self.status(event) == status {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(self.status(event), status);
    }

    /// Alice takes her message `event` away (the server serves it redacted from now on).
    async fn alice_deletes(&self, event: &str) {
        let path = format!(
            r"/rooms/[^/]+/event/(%24|\$){}",
            event.trim_start_matches('$')
        );
        Mock::given(matchers::method("GET"))
            .and(matchers::path_regex(path))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "type": "m.room.message", "event_id": event, "room_id": LIST, "sender": ALICE,
                "origin_server_ts": 1, "content": {},
                "unsigned": {"redacted_because": {"type": "m.room.redaction", "event_id": "$r",
                    "sender": ALICE, "origin_server_ts": 2, "redacts": event, "content": {}}},
            })))
            .with_priority(1)
            .mount(self.server.server().server())
            .await;
    }

    /// An email the bot posted as `event` (Message-ID `message_id`): a reply to it goes to
    /// the list.
    fn posted_email(&self, event: &str, message_id: &str) {
        self.db
            .with(|c| {
                crate::db::store_route(
                    c,
                    event,
                    message_id,
                    Some(message_id),
                    Some("Garden day"),
                    "email",
                )
            })
            .unwrap();
    }

    /// The bot stops and starts again: its database and outbox opened anew.
    fn restart(&mut self) {
        self.db = Db::open(self.dir.path().join("email-bot.sqlite3"))
            .unwrap()
            .delivery_status_on_message(self.on);
    }

    /// Make everything waiting in the outbox due now (its pause over).
    fn due_now(&self) {
        self.db
            .with(|c| Ok(c.execute("UPDATE mxbot_outbox SET next_try_at = 0", [])?))
            .unwrap();
    }

    /// The bot's reactions on `event`, as the server holds them.
    async fn marks(&self, event: &str) -> Vec<String> {
        mxbot_common::reaction::collect(&self.room(), <&EventId>::try_from(event).unwrap())
            .await
            .unwrap()
            .own()
            .keys()
            .into_iter()
            .map(str::to_owned)
            .collect()
    }

    fn room(&self) -> Room {
        self.bot.client.get_room(room(LIST)).unwrap()
    }

    /// The bot's messages in the list's room (no reactions, no redactions): their content.
    async fn messages(&self) -> Vec<Value> {
        self.sent()
            .await
            .into_iter()
            .filter(|(kind, _)| kind == "m.room.message")
            .map(|(_, content)| content)
            .collect()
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

    /// A round of the retry worker with every mail waiting for its next try due now: each is
    /// sent again to the mail server (which says what [`MailServer::says`]).
    async fn retry_round(&self) {
        self.db
            .with(|c| {
                Ok(c.execute(
                    "UPDATE message_routes SET smtp_next_retry_at = 0
                     WHERE smtp_status IN ('pending', 'failed')",
                    [],
                )?)
            })
            .unwrap();
        let outbox = crate::posts::outbox(&self.db);
        for item in self.db.get_failed_smtp_routes(10).await.unwrap() {
            crate::try_again(&self.db, &outbox, &self.smtp_config, "secret", item).await;
        }
    }

    /// The tries the mail of `event` had.
    fn tries(&self, event: &str) -> i64 {
        self.db
            .with(|c| {
                Ok(c.query_row(
                    "SELECT smtp_attempts FROM message_routes WHERE matrix_event_id = ?1",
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
            &mxbot_common::supervise::report("delivery confirmation of the status tests"),
        )
        .await;
    }

    /// A round of the outbox loop (without its wait), after a restart the outbox's
    /// reconciling first.
    async fn outbox_round(&self) {
        crate::posts::outbox(&self.db).reconcile().await.unwrap();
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

// ── Switched off: as before the delivery status on the message ────────────────

#[tokio::test]
async fn switched_off_a_mail_from_the_chat_gets_no_answer_and_unconfirmed_a_notice_loose_in_the_room(
) {
    let bench = email_bot(false).await;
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
async fn switched_off_a_mail_whose_list_copy_comes_in_time_gets_nothing_at_all() {
    let bench = email_bot(false).await;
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

// ── The delivery status on the message ─────────────────────────────────────────

/// The notice in the thread `root`, answering `event`.
fn notice_in_thread(event: &str, root: &str) -> Value {
    json!({"msgtype": "m.text", "body": notice(event), "m.mentions": {},
           "m.relates_to": {"rel_type": "m.thread", "event_id": root,
                            "m.in_reply_to": {"event_id": event}}})
}

#[tokio::test]
async fn taken_then_confirmed_her_message_shows_one_state_after_the_other() {
    let bench = email_bot(true).await;
    bench.alice_writes("$alice", "Hello list").await;
    bench.outbox_round().await;
    assert!(
        bench.marks("$alice").await.is_empty(),
        "not taken yet: no mark"
    );
    bench.mail_server_takes("$alice").await;
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["📤"]);
    bench.list_copy_of("$alice").await;
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["✅"]);
    bench.long_ago("$alice");
    bench.confirmation_round().await;
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["✅"]);
    assert_eq!(
        bench.messages().await,
        Vec::<Value>::new(),
        "no message at all"
    );
    let kinds: Vec<_> = bench
        .sent()
        .await
        .into_iter()
        .map(|(kind, _)| kind)
        .collect();
    assert_eq!(kinds, ["m.reaction", "m.room.redaction", "m.reaction"]);
}

#[tokio::test]
async fn unconfirmed_her_message_shows_the_warning_and_the_notice_is_in_its_thread_then_confirmed()
{
    let bench = email_bot(true).await;
    bench.alice_writes("$alice", "Hello list").await;
    bench.mail_server_takes("$alice").await;
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["📤"]);
    bench.long_ago("$alice");
    bench.confirmation_round().await;
    bench.outbox_round().await;
    bench.confirmation_round().await;
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["⚠️"]);
    assert_eq!(
        bench.messages().await,
        [notice_in_thread("$alice", "$alice")],
        "one notice, in the thread of her message, answering it"
    );
    // the copy comes after all
    bench.list_copy_of("$alice").await;
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["✅"]);
    assert_eq!(bench.messages().await.len(), 1, "no second message");
}

#[tokio::test]
async fn an_answer_in_an_emails_thread_gets_the_notice_in_that_thread() {
    let bench = email_bot(true).await;
    bench.posted_email("$post", "m1@example.org");
    bench
        .alice_answers("$alice", "I bring a rake", Some("$post"))
        .await;
    bench.mail_server_takes("$alice").await;
    bench.long_ago("$alice");
    bench.confirmation_round().await;
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["⚠️"]);
    assert_eq!(
        bench.messages().await,
        [notice_in_thread("$alice", "$post")]
    );
}

#[tokio::test]
async fn a_restart_between_taken_and_confirmed_leaves_only_the_confirmation() {
    testing::quick_retries();
    let mut bench = email_bot(true).await;
    bench.alice_writes("$alice", "Hello list").await;
    bench.mail_server_takes("$alice").await;
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["📤"]);
    // the copy comes, the homeserver is away for the change, the bot restarts
    bench.list_copy_of("$alice").await;
    bench.away.set(true);
    bench.outbox_round().await;
    bench.away.set(false);
    assert_eq!(bench.marks("$alice").await, ["📤"], "not changed yet");
    bench.restart();
    bench.due_now();
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["✅"], "not 📤 and ✅ at once");
    bench.restart();
    bench.due_now();
    bench.outbox_round().await;
    let taken: Vec<_> = bench
        .server
        .sent()
        .await
        .into_iter()
        .filter(|sent| sent.event_type != "m.room.message")
        .map(|sent| sent.key().or(sent.redacts()).unwrap_or_default().to_owned())
        .collect();
    // tries the away server refused are listed too: it took one 📤, one redaction, one ✅
    assert_eq!(
        taken.iter().filter(|k| *k == "✅").count(),
        1,
        "once: {taken:?}"
    );
    assert_eq!(bench.marks("$alice").await, ["✅"]);
}

#[tokio::test]
async fn a_change_while_the_homeserver_is_away_comes_once_it_is_back() {
    testing::quick_retries();
    let mut bench = email_bot(true).await;
    bench.alice_writes("$alice", "Hello list").await;
    bench.mail_server_takes("$alice").await;
    bench.away.set(true);
    bench.outbox_round().await;
    bench.away.set(false);
    assert!(bench.marks("$alice").await.is_empty());
    bench.outbox_round().await;
    assert!(
        bench.marks("$alice").await.is_empty(),
        "waits for its pause"
    );
    bench.restart();
    bench.due_now();
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["📤"]);
    // the warning and the notice while it is away again
    bench.long_ago("$alice");
    bench.confirmation_round().await;
    bench.away.set(true);
    bench.outbox_round().await;
    bench.away.set(false);
    assert_eq!(bench.messages().await, Vec::<Value>::new());
    bench.due_now();
    bench.outbox_round().await;
    bench.due_now();
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["⚠️"]);
    // the notice waited behind its mark, in the room's order: one, in the thread
    assert_eq!(
        bench.messages().await,
        [notice_in_thread("$alice", "$alice")]
    );
}

#[tokio::test]
async fn a_message_she_took_away_gets_no_mark_and_no_notice() {
    let bench = email_bot(true).await;
    bench.alice_writes("$alice", "Hello list").await;
    bench.alice_deletes("$alice").await;
    bench.mail_server_takes("$alice").await;
    bench.outbox_round().await;
    bench.long_ago("$alice");
    bench.confirmation_round().await;
    bench.outbox_round().await;
    bench.list_copy_of("$alice").await;
    bench.outbox_round().await;
    assert_eq!(bench.sent().await, [], "nothing on or about it");
    let open: i64 = bench
        .db
        .with(|c| {
            Ok(c.query_row(
                "SELECT count(*) FROM mxbot_outbox WHERE state IN ('pending', 'sending')",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(open, 0, "nothing left to try");
}

// ── A mail that does not go out ────────────────────────────────────────────────

/// The mail of `event` is tried until the retry worker has nothing left to try.
async fn until_given_up(bench: &Bench) {
    for _ in 0..12 {
        bench.retry_round().await;
        bench.outbox_round().await;
    }
}

/// What she reads when her mail did not go out: her name (a pill that notifies her), why, the
/// server's answer.
fn not_sent_body(refused: bool, answer: &str) -> String {
    let why = if refused {
        "the mail server refused your message, so it did not reach the list."
    } else {
        "the mail server did not take your message after 10 tries, so it did not reach the list."
    };
    format!("❌ Email not sent\n\nalice, {why}\n📭 {answer}")
}

/// The one not-sent notice among `messages`, checked: `m.text`, notifying Alice, the body, and
/// in the thread `root` answering `event` (or loose without a root).
fn assert_not_sent(messages: &[Value], refused: bool, answer: &str, thread: Option<(&str, &str)>) {
    assert_eq!(messages.len(), 1, "one notice: {messages:?}");
    let notice = &messages[0];
    assert_eq!(
        notice["msgtype"], "m.text",
        "a text, not a notice: it notifies"
    );
    assert_eq!(notice["body"], not_sent_body(refused, answer));
    assert_eq!(notice["m.mentions"], json!({"user_ids": [ALICE]}));
    assert!(
        notice["formatted_body"]
            .as_str()
            .unwrap()
            .contains("https://matrix.to/#/@alice:example.org"),
        "her pill: {notice}"
    );
    match thread {
        Some((root, event)) => assert_eq!(
            notice["m.relates_to"],
            json!({"rel_type": "m.thread", "event_id": root, "m.in_reply_to": {"event_id": event}})
        ),
        None => assert!(notice.get("m.relates_to").is_none(), "loose: {notice}"),
    }
}

#[tokio::test]
async fn a_mail_the_server_refuses_for_good_shows_not_sent_and_tells_her_in_its_thread() {
    let bench = email_bot(true).await;
    bench.mail_server.says(REFUSED);
    bench
        .alice_answers_and_waits("$alice", "Hello list", None, "not_sent")
        .await;
    assert_eq!(
        bench.tries("$alice"),
        1,
        "refused for good: not tried again"
    );
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["❌"]);
    assert_not_sent(
        &bench.messages().await,
        true,
        REFUSED,
        Some(("$alice", "$alice")),
    );
    until_given_up(&bench).await;
    assert_eq!(bench.tries("$alice"), 1);
    assert_eq!(bench.messages().await.len(), 1, "told once");
}

#[tokio::test]
async fn a_mail_given_up_after_its_tries_shows_not_sent_with_the_servers_last_answer() {
    let bench = email_bot(true).await;
    bench.posted_email("$post", "m1@example.org");
    bench
        .alice_answers("$alice", "I bring a rake", Some("$post"))
        .await;
    for _ in 0..8 {
        bench.retry_round().await;
        bench.outbox_round().await;
    }
    assert_eq!(
        (bench.status("$alice"), bench.tries("$alice")),
        ("failed".to_owned(), 9)
    );
    assert_eq!(bench.sent().await, [], "still tried: nothing shown");
    bench.mail_server.says("452 4.2.2 Mailbox full,\r\n");
    until_given_up(&bench).await;
    assert_eq!(
        (bench.status("$alice"), bench.tries("$alice")),
        ("not_sent".to_owned(), 10)
    );
    assert_eq!(bench.marks("$alice").await, ["❌"]);
    assert_not_sent(
        &bench.messages().await,
        false,
        "452 4.2.2 Mailbox full,",
        Some(("$post", "$alice")),
    );
}

#[tokio::test]
async fn switched_off_a_mail_not_sent_gets_no_mark_and_its_notice_loose_in_the_room() {
    let bench = email_bot(false).await;
    bench.mail_server.says(REFUSED);
    bench
        .alice_answers_and_waits("$alice", "Hello list", None, "not_sent")
        .await;
    bench.outbox_round().await;
    assert!(bench.marks("$alice").await.is_empty());
    assert_not_sent(&bench.messages().await, true, REFUSED, None);
    let kinds: Vec<_> = bench
        .sent()
        .await
        .into_iter()
        .map(|(kind, _)| kind)
        .collect();
    assert_eq!(kinds, ["m.room.message"], "no reaction");
}

#[tokio::test]
async fn a_restart_between_the_failure_and_its_notice_shows_it_once() {
    let mut bench = email_bot(true).await;
    bench.mail_server.says(REFUSED);
    bench
        .alice_answers_and_waits("$alice", "Hello list", None, "not_sent")
        .await;
    bench.restart();
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["❌"]);
    bench.restart();
    bench.due_now();
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["❌"]);
    assert_not_sent(
        &bench.messages().await,
        true,
        REFUSED,
        Some(("$alice", "$alice")),
    );
}

#[tokio::test]
async fn not_sent_while_the_homeserver_is_away_comes_once_it_is_back() {
    testing::quick_retries();
    let mut bench = email_bot(true).await;
    bench.mail_server.says(REFUSED);
    bench
        .alice_answers_and_waits("$alice", "Hello list", None, "not_sent")
        .await;
    bench.away.set(true);
    bench.outbox_round().await;
    bench.away.set(false);
    assert!(bench.marks("$alice").await.is_empty());
    assert_eq!(bench.messages().await, Vec::<Value>::new());
    bench.restart();
    bench.due_now();
    bench.outbox_round().await;
    bench.due_now();
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["❌"]);
    assert_not_sent(
        &bench.messages().await,
        true,
        REFUSED,
        Some(("$alice", "$alice")),
    );
}

#[tokio::test]
async fn a_message_she_took_away_gets_no_not_sent_mark_and_no_notice() {
    let bench = email_bot(true).await;
    bench.mail_server.says(REFUSED);
    bench.alice_deletes("$alice").await;
    bench
        .alice_answers_and_waits("$alice", "Hello list", None, "not_sent")
        .await;
    bench.outbox_round().await;
    assert_eq!(bench.sent().await, [], "nothing on or about it");
}

#[tokio::test]
async fn while_the_database_takes_no_write_the_retry_worker_sends_nothing() {
    let bench = email_bot(true).await;
    bench.alice_writes("$alice", "Hello list").await;
    let tries_before = bench.mail_server.connections();
    bench
        .db
        .with(|c| Ok(c.execute("UPDATE message_routes SET smtp_next_retry_at = 0", [])?))
        .unwrap();
    // a full disk, a read-only volume: what is waiting can be read, nothing can be recorded
    bench
        .db
        .with(|c| Ok(c.execute_batch("PRAGMA query_only = ON")?))
        .unwrap();
    let outbox = crate::posts::outbox(&bench.db);
    let due = bench.db.get_failed_smtp_routes(10).await.unwrap();
    assert_eq!(due.len(), 1, "her mail waits for its next try");
    for _ in 0..3 {
        for item in bench.db.get_failed_smtp_routes(10).await.unwrap() {
            crate::try_again(&bench.db, &outbox, &bench.smtp_config, "secret", item).await;
        }
    }
    assert_eq!(
        bench.mail_server.connections(),
        tries_before,
        "a try that cannot be written down is not made: the mail would go out every round"
    );
    // writable again: the try is made, and written down before it
    bench
        .db
        .with(|c| Ok(c.execute_batch("PRAGMA query_only = OFF")?))
        .unwrap();
    for item in bench.db.get_failed_smtp_routes(10).await.unwrap() {
        crate::try_again(&bench.db, &outbox, &bench.smtp_config, "secret", item).await;
    }
    assert_eq!(bench.mail_server.connections(), tries_before + 1);
    assert!(
        bench
            .db
            .get_failed_smtp_routes(10)
            .await
            .unwrap()
            .is_empty(),
        "not due again before its next try"
    );
}

#[tokio::test]
async fn a_passing_failure_shows_nothing_and_the_try_that_works_shows_the_mail_taken() {
    let bench = email_bot(true).await;
    bench.alice_writes("$alice", "Hello list").await;
    bench.retry_round().await;
    bench.outbox_round().await;
    assert_eq!(
        (bench.status("$alice"), bench.tries("$alice")),
        ("failed".to_owned(), 2)
    );
    assert_eq!(bench.sent().await, [], "tried again later: nothing shown");
    bench.mail_server_takes("$alice").await;
    bench.outbox_round().await;
    assert_eq!(bench.marks("$alice").await, ["📤"]);
    assert_eq!(bench.messages().await, Vec::<Value>::new());
}

/// Every event the bot's own code logs on this thread (target `email_bot…`), with its fields.
#[derive(Clone, Default)]
struct LogLines(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for LogLines {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!(" {}={value:?}", field.name()));
            }
        }
        if !event.metadata().target().starts_with("email_bot") {
            return;
        }
        let mut fields = Fields(event.metadata().target().to_owned());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test]
async fn the_log_has_no_subject_and_no_text_of_a_mail_sent_or_received() {
    let lines = LogLines::default();
    let _logging = tracing::subscriber::set_default(lines.clone());
    // While one subscriber is registered, tracing asks the default of the thread that reaches a
    // log line first, another test's (none), and keeps "nobody listens" for good; with two it
    // asks the registered ones.
    let _second = tracing::Dispatch::new(LogLines::default());
    tracing::callsite::rebuild_interest_cache();
    let bench = email_bot(true).await;
    // a new thread from the chat: its first line is the mail's subject
    bench
        .alice_writes("$alice", "Zebra crossing on Friday\nbring a zebra costume")
        .await;
    bench.retry_round().await;
    // an answer to an email the bot posted: the mail goes out under that email's subject
    bench.posted_email("$garden", "<garden@example.org>");
    bench
        .alice_answers("$answer", "Zebras welcome", Some("$garden"))
        .await;
    // a mail coming in
    let raw =
        "From: Bob <bob@example.org>\r\nTo: house@example.org\r\nList-Id: <house.example.org>\r\n\
               Subject: Zebra party\r\nMessage-ID: <party@example.org>\r\n\r\nzebra stripes\r\n";
    let raw = RawEmail {
        uid: 8,
        mailbox: "INBOX".to_owned(),
        raw: raw.as_bytes().to_vec(),
    };
    let list = MailingListConfig {
        list_id: Some("house.example.org".to_owned()),
        ..Default::default()
    };
    crate::handle_email(&bench.bot, &raw, &bench.db, &list, &LimitsConfig::default()).await;
    let lines = lines.0.lock().unwrap().clone();
    for wanted in [
        "SMTP: sending Matrix-originated email",
        "Thread root found",
        "MIME: headers parsed",
        "Email parsed",
    ] {
        assert!(
            lines.iter().any(|line| line.contains(wanted)),
            "no line {wanted:?} in {lines:#?}"
        );
    }
    let told: Vec<_> = lines
        .iter()
        .filter(|line| {
            let line = line.to_lowercase();
            line.contains("zebra") || line.contains("garden day")
        })
        .collect();
    assert!(told.is_empty(), "text or subject in the log: {told:#?}");
}
