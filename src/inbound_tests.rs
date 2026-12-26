//! Which room messages the bot takes as replies to bridge to email, against the mock
//! homeserver.

use std::collections::HashSet;

use mxbot_common::{
    matrix_sdk::ruma::{
        event_id, events::room::message::RoomMessageEventContentWithoutRelation,
        events::AnySyncTimelineEvent, serde::Raw, RoomId, UserId,
    },
    testing::{self, deliver, events, Homeserver},
    Bot,
};

use crate::{config::SmtpConfig, db::Db, matrix_reply::ReplyState};

const LIST: &str = "!list:example.org";
const OTHER: &str = "!other:example.org";
const ADMIN_DM: &str = "!admin-dm:example.org";
const ADMIN: &str = "@admin:example.org";
const ALICE: &str = "@alice:example.org";
const BOB: &str = "@bob:example.org";
/// Another bot in the list's room: may reply as a member, and is in `ignore_users`.
const OTHER_BOT: &str = "@translate-bot:example.org";

struct Bench {
    server: Homeserver,
    bot: Bot,
    inbound: mxbot_common::dispatch::Inbound,
    db: Db,
    _dir: tempfile::TempDir,
}

fn room(id: &str) -> &RoomId {
    <&RoomId>::try_from(id).unwrap()
}

/// The bot in the list's room, a room it does not serve and an admin's direct chat; new
/// threads from Matrix allowed, Alice and the admin may reply, the SMTP server is away.
async fn email_bot() -> Bench {
    let server = Homeserver::new().await;
    let dir = tempfile::tempdir().unwrap();
    let bot = server
        .start_bot(
            &dir.path().join("store"),
            &testing::security(&format!(
                "admin_users = [\"{ADMIN}\"]\nallowed_rooms = [\"{LIST}\", \"{ADMIN_DM}\", \"{OTHER}\"]\n[admin_dm]\nrequire_encryption = false"
            )),
        )
        .await
        .unwrap();
    server.join(&bot, room(LIST)).await;
    server.join(&bot, room(OTHER)).await;
    server
        .admin_dm(&bot, room(ADMIN_DM), &UserId::parse(ADMIN).unwrap())
        .await;
    server.accept_sends().await;
    let db = Db::open(dir.path().join("email-bot.sqlite3")).unwrap();
    let smtp_config: SmtpConfig = toml::from_str(
        "host = \"127.0.0.1\"\nport = 1\nusername = \"list\"\nfrom_address = \"list@example.org\"\n\
         list_address = \"house@example.org\"\nallow_new_threads_from_matrix = true",
    )
    .unwrap();
    let state = ReplyState {
        allowed_repliers: HashSet::from([
            UserId::parse(ALICE).unwrap(),
            UserId::parse(ADMIN).unwrap(),
            UserId::parse(OTHER_BOT).unwrap(),
        ]),
        ignore_users: HashSet::from([UserId::parse(OTHER_BOT).unwrap()]),
        smtp_config,
        smtp_password: "secret".to_owned(),
        db: db.clone(),
        allowed_rooms: mxbot_common::config::RoomAllowList::Only(HashSet::from([
            room(LIST).to_owned(),
            room(ADMIN_DM).to_owned(),
        ])),
        outbox: crate::posts::outbox(&db),
    };
    let inbound = crate::inbound(&bot, Some(state)).start().await.unwrap();
    Bench {
        server,
        bot,
        inbound,
        db,
        _dir: dir,
    }
}

impl Bench {
    /// `events` in `room`, one sync, handled.
    async fn deliver(&self, room_id: &str, events: Vec<Raw<AnySyncTimelineEvent>>) {
        deliver(
            self.server.server(),
            &self.bot.client,
            &self.inbound,
            room(room_id),
            events,
        )
        .await;
        // the SMTP attempt runs in a task of its own
        self.server.settle().await;
    }

    /// Whether the bot took `event` up to send it as an email.
    async fn bridged(&self, event: &str) -> bool {
        self.db
            .get_route_by_matrix_event(event)
            .await
            .unwrap()
            .is_some()
    }
}

fn from(room_id: &str, sender: &str) -> testing::sdk_test::event_factory::EventFactory {
    events(room(room_id), &UserId::parse(sender).unwrap())
}

#[tokio::test]
async fn which_messages_go_out_as_email_and_which_not() {
    let bench = email_bot().await;
    let own = bench.bot.user_id.to_string();
    let alice = from(LIST, ALICE);
    bench
        .deliver(
            LIST,
            vec![
                alice
                    .text_msg("Hello everyone")
                    .event_id(event_id!("$hello"))
                    .into_raw_sync(),
                from(LIST, &own)
                    .text_msg("my own")
                    .event_id(event_id!("$own"))
                    .into_raw_sync(),
                from(LIST, BOB)
                    .text_msg("not allowed to")
                    .event_id(event_id!("$bob"))
                    .into_raw_sync(),
                // another bot's text, on its own and in her mail's thread: never to the list
                from(LIST, OTHER_BOT)
                    .text_msg("Hallo zusammen")
                    .event_id(event_id!("$bot"))
                    .into_raw_sync(),
                from(LIST, OTHER_BOT)
                    .text_msg("Hallo zusammen")
                    .in_thread(event_id!("$hello"), event_id!("$hello"))
                    .event_id(event_id!("$bot-in-thread"))
                    .into_raw_sync(),
                alice
                    .notice("a notice")
                    .event_id(event_id!("$notice"))
                    .into_raw_sync(),
                alice
                    .text_msg("* Hello everyone!")
                    .edit(
                        event_id!("$hello"),
                        RoomMessageEventContentWithoutRelation::text_plain("Hello everyone!"),
                    )
                    .event_id(event_id!("$edit"))
                    .into_raw_sync(),
                alice
                    .text_msg("a plain reply")
                    .reply_to(event_id!("$hello"))
                    .event_id(event_id!("$reply"))
                    .into_raw_sync(),
                alice
                    .reaction(event_id!("$hello"), "👍")
                    .event_id(event_id!("$tap"))
                    .into_raw_sync(),
            ],
        )
        .await;
    bench
        .deliver(
            OTHER,
            vec![from(OTHER, ALICE)
                .text_msg("elsewhere")
                .event_id(event_id!("$other"))
                .into_raw_sync()],
        )
        .await;
    bench
        .deliver(
            ADMIN_DM,
            vec![
                from(ADMIN_DM, ADMIN)
                    .text_msg("from my chat")
                    .event_id(event_id!("$dm"))
                    .into_raw_sync(),
                from(ADMIN_DM, ADMIN)
                    .text_msg("!admin status")
                    .event_id(event_id!("$console"))
                    .into_raw_sync(),
            ],
        )
        .await;
    let mut bridged = Vec::new();
    for event in [
        "$hello",
        "$own",
        "$bob",
        "$bot",
        "$bot-in-thread",
        "$notice",
        "$edit",
        "$reply",
        "$tap",
        "$other",
        "$dm",
        "$console",
    ] {
        if bench.bridged(event).await {
            bridged.push(event);
        }
    }
    assert_eq!(bridged, ["$hello"]);
    let answers: Vec<_> = bench
        .server
        .sent()
        .await
        .into_iter()
        .map(|sent| (sent.room.to_string(), sent.first_line().to_owned()))
        .collect();
    assert_eq!(
        answers,
        [(ADMIN_DM.to_owned(), "🤖 test-bot 0.0.0".to_owned())]
    );
}
