//! The delivery status of a mail written from the chat, on the message it was written in
//! (`[smtp] delivery_status_on_message`): the bot's one reaction on it, 📤 once the mail server
//! took the mail, ✅ once the list's copy came back, ⚠️ when it did not in time, ❌ when it did
//! not go out at all; the notice of an unconfirmed delivery as an answer in that message's
//! thread.
//!
//! A mail that did not go out (the mail server refused it for good, or the tries are used up)
//! gets a notice that names its writer and gives the server's answer in one line
//! ([`not_sent_row`]): in the message's thread with the status on the message, loose in the
//! room without it. It notifies her (`m.text` with her mention): she has to send it again.
//!
//! Each change of a reply's status (`message_routes.smtp_status`) queues an outbox row in the
//! transaction that makes it ([`mark_row`], [`notice_row`]), so it is shown once, also across a
//! restart or a homeserver that is away. What a mark row shows is read when it goes out: the
//! reply's status then, so a late row shows the newest state and never an older one. The mark
//! itself is `mxbot_common::reaction::mark` (the old one taken back before the new one is set,
//! nothing on a message that was taken away); the notice asks the server first whether the
//! message is still there, and in which thread.

use mxbot_common::{
    format::{Message, Text},
    matrix_sdk::{
        ruma::{OwnedEventId, OwnedUserId, RoomId, UserId},
        Room,
    },
    outbox::{Outgoing, Row, Sent},
    reaction::{self, Marked},
    send::{self, Retry, Target},
};
use serde_json::json;
use tracing::info;

use crate::db::{notice_key, Db};
use crate::smtp_send::SmtpFailure;

/// The mail server took the mail.
pub const ACCEPTED: &str = "📤";
/// The list's copy came back.
pub const CONFIRMED: &str = "✅";
/// The list's copy did not come back in time.
pub const UNCONFIRMED: &str = "⚠️";
/// The mail did not go out, for good.
pub const NOT_SENT: &str = "❌";

/// A change of a reply's delivery status.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Accepted,
    Confirmed,
    Unconfirmed,
    NotSent,
}

impl State {
    fn name(self) -> &'static str {
        match self {
            State::Accepted => "accepted",
            State::Confirmed => "confirmed",
            State::Unconfirmed => "unconfirmed",
            State::NotSent => "not_sent",
        }
    }
}

/// The mark for a reply's status (`smtp_status`); none before the mail server took it.
pub fn mark_for(status: &str) -> Option<&'static str> {
    match status {
        "smtp_accepted" | "sent" => Some(ACCEPTED),
        "list_confirmed" => Some(CONFIRMED),
        "delivery_unconfirmed" => Some(UNCONFIRMED),
        "not_sent" => Some(NOT_SENT),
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

/// The outbox key of the notice that the reply `matrix_event_id`'s mail did not go out.
pub fn not_sent_key(matrix_event_id: &str) -> String {
    format!("delivery-not-sent:{matrix_event_id}")
}

/// The row of the notice that the reply `matrix_event_id`'s mail did not go out (`failure`),
/// naming its writer `sender` (`name`: her name as the mail had it); in the message's thread
/// when `in_thread`, else loose in the room. Made when it goes out.
pub fn not_sent_row(
    matrix_event_id: &str,
    room: &RoomId,
    failure: &SmtpFailure,
    sender: Option<(&UserId, &str)>,
    in_thread: bool,
) -> Outgoing {
    Outgoing::later(not_sent_key(matrix_event_id), room).meta(json!({
        "not_sent": matrix_event_id,
        "refused": failure.permanent,
        "line": failure.line,
        "sender": sender.map(|(user, _)| user.as_str()),
        "name": sender.map(|(_, name)| name),
        "thread": in_thread,
    }))
}

/// The notice that a mail did not go out: who wrote it (notified), why, the server's answer.
pub fn not_sent_notice(sender: Option<(&UserId, &str)>, refused: bool, line: &str) -> Message {
    let mut text = Text::new().push("❌ Email not sent\n\n");
    let why = if refused {
        "the mail server refused your message, so it did not reach the list."
    } else {
        "the mail server did not take your message after 10 tries, so it did not reach the list."
    };
    text = match sender {
        Some((user, name)) => text.mention(user, name).push(format!(", {why}")),
        None => {
            let mut why = why.to_owned();
            why.replace_range(..1, &why[..1].to_uppercase());
            text.push(why)
        }
    };
    Message::text(text.push(format!("\n📭 {line}")))
}

/// Send a not-sent notice row: in the thread of the reply's message unless it was taken away,
/// or loose in the room.
pub async fn post_not_sent(room: &Room, row: &Row, retry: Retry) -> Sent {
    let (Some(event), Some(line)) = (row.meta["not_sent"].as_str(), row.meta["line"].as_str())
    else {
        return Sent::Failed("a not-sent notice row without its message".to_owned());
    };
    let Ok(target) = OwnedEventId::try_from(event) else {
        return Sent::Failed("a not-sent notice for an invalid event ID".to_owned());
    };
    let sender = row.meta["sender"]
        .as_str()
        .and_then(|user| OwnedUserId::try_from(user).ok());
    let name = row.meta["name"]
        .as_str()
        .filter(|name| !name.trim().is_empty())
        .map(str::to_owned)
        .or_else(|| sender.as_ref().map(|user| user.localpart().to_owned()))
        .unwrap_or_default();
    let mut message = not_sent_notice(
        sender.as_deref().map(|user| (user, name.as_str())),
        row.meta["refused"].as_bool().unwrap_or(false),
        line,
    );
    if row.meta["thread"].as_bool().unwrap_or(false) {
        let thread = match send::target(room, &target).await {
            Target::There { thread } => thread,
            Target::Gone => {
                info!(matrix_event_id = %event, "The message is gone: no not-sent notice for it");
                return Sent::NotNeeded;
            }
            Target::Unsure(error) => return Sent::Error(error),
        };
        message = message.thread_reply(&thread, &target);
    }
    match send::post_with(room, &message, &row.send_key(), retry).await {
        Ok(posted) => {
            info!(matrix_event_id = %event, "Not-sent notice posted");
            Sent::Event(posted)
        }
        Err(error) => Sent::Error(error),
    }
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
