//! The delivery status of a mail written from the chat, on the message it was written in
//! (`[smtp] delivery_status_on_message`): the bot's one reaction on it, 📤 once the mail server
//! took the mail, ✅ once the list's copy came back, ⚠️ when it did not in time; the notice of
//! an unconfirmed delivery as an answer in that message's thread.
//!
//! Each change of a reply's status (`message_routes.smtp_status`) queues an outbox row in the
//! transaction that makes it ([`mark_row`], [`notice_row`]), so it is shown once, also across a
//! restart or a homeserver that is away. What a mark row shows is read when it goes out: the
//! reply's status then, so a late row shows the newest state and never an older one. The mark
//! itself is `mxbot_common::reaction::mark` (the old one taken back before the new one is set,
//! nothing on a message that was taken away); the notice asks the server first whether the
//! message is still there, and in which thread.

use mxbot_common::{
    format::Message,
    matrix_sdk::{
        ruma::{OwnedEventId, RoomId},
        Room,
    },
    outbox::{Outgoing, Row, Sent},
    reaction::{self, Marked},
    send::{self, Retry, Target},
};
use serde_json::json;
use tracing::info;

use crate::db::{notice_key, Db};

/// The mail server took the mail.
pub const ACCEPTED: &str = "📤";
/// The list's copy came back.
pub const CONFIRMED: &str = "✅";
/// The list's copy did not come back in time.
pub const UNCONFIRMED: &str = "⚠️";

/// A change of a reply's delivery status.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Accepted,
    Confirmed,
    Unconfirmed,
}

impl State {
    fn name(self) -> &'static str {
        match self {
            State::Accepted => "accepted",
            State::Confirmed => "confirmed",
            State::Unconfirmed => "unconfirmed",
        }
    }
}

/// The mark for a reply's status (`smtp_status`); none before the mail server took it.
pub fn mark_for(status: &str) -> Option<&'static str> {
    match status {
        "smtp_accepted" | "sent" => Some(ACCEPTED),
        "list_confirmed" => Some(CONFIRMED),
        "delivery_unconfirmed" => Some(UNCONFIRMED),
        _ => None,
    }
}

/// The outbox key of the mark row of `state` for the reply `matrix_event_id`: one per change.
pub fn mark_key(matrix_event_id: &str, state: State) -> String {
    format!("delivery-status:{matrix_event_id}:{}", state.name())
}

/// Whether the outbox row keyed `key` is a mark row.
pub fn is_mark(key: &str) -> bool {
    key.starts_with("delivery-status:")
}

/// The row that shows the status of the reply `matrix_event_id` on it, in `room`, after the
/// change to `state`.
pub fn mark_row(matrix_event_id: &str, room: &RoomId, state: State) -> Outgoing {
    Outgoing::later(mark_key(matrix_event_id, state), room)
        .meta(json!({ "status": matrix_event_id }))
}

/// The row of the notice that the reply `matrix_event_id` went out unconfirmed (no copy
/// within `minutes`), as an answer in its thread; made when it goes out.
pub fn notice_row(matrix_event_id: &str, room: &RoomId, minutes: u64) -> Outgoing {
    Outgoing::later(notice_key(matrix_event_id), room)
        .meta(json!({ "notice": matrix_event_id, "minutes": minutes }))
}

/// Send a mark row: the reply's status now, as the bot's one reaction on it.
pub async fn show(db: &Db, room: &Room, row: &Row, retry: Retry) -> Sent {
    let Some(event) = row.meta["status"].as_str() else {
        return Sent::Failed("a delivery status row without its message".to_owned());
    };
    let Ok(target) = OwnedEventId::try_from(event) else {
        return Sent::Failed("a delivery status for an invalid event ID".to_owned());
    };
    let status = match db.reply_status(event).await {
        Ok(status) => status,
        Err(e) => return Sent::Later(format!("reading a delivery status: {e:#}")),
    };
    let Some(mark) = status.as_deref().and_then(mark_for) else {
        return Sent::NotNeeded;
    };
    match reaction::mark(room, &target, Some(mark), &row.send_key(), retry).await {
        Marked::Shown => {
            info!(matrix_event_id = %event, status = ?status, "Delivery status shown on the message");
            Sent::Delivered
        }
        Marked::Gone => {
            info!(matrix_event_id = %event, "The message is gone: no delivery status on it");
            Sent::NotNeeded
        }
        Marked::Unsure(why) => Sent::Later(why),
        Marked::Refused(why) => Sent::Failed(why),
    }
}

/// Send a notice row: in the thread of the reply's message, answering it, unless it was
/// taken away.
pub async fn post_notice(room: &Room, row: &Row, retry: Retry) -> Sent {
    let (Some(event), Some(minutes)) = (row.meta["notice"].as_str(), row.meta["minutes"].as_u64())
    else {
        return Sent::Failed("a delivery notice row without its message".to_owned());
    };
    let Ok(target) = OwnedEventId::try_from(event) else {
        return Sent::Failed("a delivery notice for an invalid event ID".to_owned());
    };
    let thread = match send::target(room, &target).await {
        Target::There { thread } => thread,
        Target::Gone => {
            info!(matrix_event_id = %event, "The message is gone: no delivery notice for it");
            return Sent::NotNeeded;
        }
        Target::Unsure(error) => return Sent::Error(error),
    };
    let message: Message = crate::delivery_notice(event, minutes).thread_reply(&thread, &target);
    match send::post_with(room, &message, &row.send_key(), retry).await {
        Ok(posted) => Sent::Event(posted),
        Err(error) => Sent::Error(error),
    }
}
