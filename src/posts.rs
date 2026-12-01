//! Emails into the rooms, through the outbox (`mxbot_common::outbox`).
//!
//! An email to post is a row of `email_posts` (its parsed form, until all of it went out) and,
//! in the email's group, one outbox row per room for its text and one per attachment, queued
//! in the same transaction. What a row says is made when it goes out ([`EmailSender`]): from
//! the email, in the thread of its first email as posted in that room by then, also when that
//! one went out just before in the same round. Once the text is in a room, its thread and the
//! route for replies by mail are saved and the row acknowledged ([`after_round`]): after a
//! restart in between, that happens then.
//!
//! An email kept while the bot is in no room gets its rows once it is in one ([`fan_out`]), as
//! do the emails taken over from the old retry queue (migration 2), with that queue's tries
//! and transaction IDs.
//!
//! Where an email went is the ledger's (`mxbot_common::ledger`, [`LEDGER`]): the email (its
//! `dedup_key`) is the source, its rows are keyed `{email}:{part}:{room}` in its group with a
//! transaction ID from them, and the sent rows say where each part is
//! ([`mxbot_common::ledger::sqlite::sent_in`], also the rows keyed `{email}:{room}:{part}` before
//! the ledger). The thread mapping (`thread_map`) is kept for the emails posted before the outbox
//! kept them, and for threads started from Matrix.
//!
//! The same outbox carries the delivery status of replies written from the chat, the notices
//! of unconfirmed deliveries and those of mails that did not go out ([`crate::delivery_status`]).

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use mxbot_common::{
    clock::Zone,
    format::Message,
    ledger,
    matrix_sdk::{
        ruma::{EventId, OwnedEventId, OwnedRoomId},
        Room,
    },
    outbox::{
        self,
        sqlite::{self as store, SqliteStore},
        Outgoing, Policy, Row, Sender, Sent,
    },
    send::{self, Retry, SendKey},
};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::json;
use tracing::{error, info, warn};

use crate::{
    config::LimitsConfig,
    db::{self, Db},
    delivery_status,
    email::ParsedEmail,
    format::{fit_to_event, format_email, MAX_EVENT_CONTENT_BYTES},
    matrix_post::{file_of, post_message, post_transaction_base, transaction_id},
};

pub type Outbox = outbox::Outbox<SqliteStore>;

/// The ledger's name: in the transaction IDs of the emails' rows.
pub const LEDGER: &str = "email";

/// The outbox of the emails and the delivery notices (queue `email posts` in the status file):
/// ten tries, as the retry queue had, the pause from a minute up to an hour.
pub fn outbox(db: &Db) -> Outbox {
    Outbox::new("email posts", SqliteStore(db.common())).with_policy(policy())
}

pub fn policy() -> Policy {
    Policy {
        max_attempts: Some(10),
        backoff: Duration::from_secs(60),
        backoff_max: Duration::from_secs(3600),
        ..Policy::default()
    }
}

/// The text of `email` in a room, after the limits, its date in `zone`.
fn text_of(email: &ParsedEmail, limits: &LimitsConfig, zone: Zone) -> (String, String) {
    let (plain, html) = format_email(email, limits, zone);
    fit_to_event(plain, html, MAX_EVENT_CONTENT_BYTES)
}

/// The text an email's key and the retry queue's transaction IDs are made from: its date in
/// UTC, as the versions before showed it, so an email kept then is known again.
fn key_text(email: &ParsedEmail, limits: &LimitsConfig) -> String {
    text_of(email, limits, Zone::UTC).0
}

/// Keep `email` to post, with its rows for `rooms` (none: later, [`fan_out`]), in one
/// transaction. Whether it is new: the same email again (fetched again after a restart) is
/// kept once.
pub async fn keep(
    db: &Db,
    email: &ParsedEmail,
    limits: &LimitsConfig,
    rooms: Vec<OwnedRoomId>,
) -> Result<bool> {
    let key = format!(
        "email-{}",
        post_transaction_base(&email.message_id, &key_text(email, limits))
    );
    let payload = serde_json::to_string(email).context("the email as JSON")?;
    let (email, limits) = (email.clone(), limits.clone());
    db.run(move |conn| {
        let tx = conn.transaction()?;
        let now = chrono::Utc::now().timestamp();
        let added = tx.execute(
            "INSERT OR IGNORE INTO email_posts (dedup_key, message_id, thread_root, mailbox,
                 subject, payload, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                key,
                email.message_id,
                email.thread_root,
                email.mailbox,
                email.subject,
                payload,
                now
            ],
        )? == 1;
        if added && !rooms.is_empty() {
            queue_rows(&tx, &key, &email, &limits, &rooms, false)?;
            tx.execute(
                "UPDATE email_posts SET queued_at = ?2 WHERE dedup_key = ?1",
                params![key, now],
            )?;
        }
        tx.commit()?;
        Ok(added)
    })
    .await
}

/// The outbox rows of `email` (kept as `key`) for `rooms`: its text, then each attachment
/// within the size limit. `legacy`: the transaction IDs the retry queue sent it with.
fn queue_rows(
    conn: &Connection,
    key: &str,
    email: &ParsedEmail,
    limits: &LimitsConfig,
    rooms: &[OwnedRoomId],
    legacy: bool,
) -> Result<()> {
    let base = legacy.then(|| post_transaction_base(&email.message_id, &key_text(email, limits)));
    let max_bytes = limits.effective_max_attachment_bytes();
    for room in rooms {
        let with_txn = |row: Outgoing, part: &str| match &base {
            Some(base) => row.send_key(&SendKey::stored(transaction_id(base, room.as_str(), part))),
            None => row,
        };
        let post = ledger::later(LEDGER, key, "post", room)
            .follow_up()
            .meta(json!({ "email": key, "part": "post" }));
        store::enqueue(conn, &with_txn(post, "post"))?;
        for (index, attachment) in email.attachments.iter().enumerate() {
            if attachment.data.len() > max_bytes {
                warn!(
                    message_id = %email.message_id,
                    filename = %attachment.filename,
                    bytes = attachment.data.len(),
                    max_bytes = max_bytes,
                    "Skipping attachment, exceeds size limit"
                );
                continue;
            }
            let part = format!("attachment-{index}");
            let row = ledger::later(LEDGER, key, &part, room)
                .meta(json!({ "email": key, "part": "attachment", "index": index }));
            store::enqueue(conn, &with_txn(row, &part))?;
        }
    }
    Ok(())
}

/// Rows for the emails kept without any (the bot was in no room then; taken over from the
/// retry queue), now that there are `rooms`. Their number.
pub async fn fan_out(db: &Db, limits: &LimitsConfig, rooms: Vec<OwnedRoomId>) -> Result<usize> {
    if rooms.is_empty() {
        return Ok(0);
    }
    let limits = limits.clone();
    db.run(move |conn| {
        let kept: Vec<(String, String, bool, i64, Option<i64>)> = conn
            .prepare(
                "SELECT dedup_key, payload, legacy, attempts, next_try_at FROM email_posts
                 WHERE queued_at IS NULL AND payload IS NOT NULL ORDER BY created_at, rowid",
            )?
            .query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        let mut queued = 0;
        for (key, payload, legacy, attempts, next_try_at) in kept {
            let tx = conn.transaction()?;
            let now = chrono::Utc::now().timestamp();
            match serde_json::from_str::<ParsedEmail>(&payload) {
                Ok(email) => {
                    queue_rows(&tx, &key, &email, &limits, &rooms, legacy)?;
                    if legacy {
                        // the tries it had in the retry queue, and its wait
                        tx.execute(
                            "UPDATE mxbot_outbox SET attempts = ?2,
                                 next_try_at = max(next_try_at, coalesce(?3, 0))
                             WHERE grp = ?1",
                            params![key, attempts, next_try_at],
                        )?;
                    }
                    queued += 1;
                }
                Err(e) => {
                    error!(email = %key, error = %e, "A kept email does not parse: discarded");
                    tx.execute(
                        "UPDATE email_posts SET payload = NULL WHERE dedup_key = ?1",
                        [&key],
                    )?;
                }
            }
            tx.execute(
                "UPDATE email_posts SET queued_at = ?2 WHERE dedup_key = ?1",
                params![key, now],
            )?;
            tx.commit()?;
        }
        Ok(queued)
    })
    .await
}

/// The event of `thread_root`'s email in `room`: where the ledger says its text went (posted
/// through the outbox, also in this round; the newest email of that Message-ID first), else as
/// the thread mapping has it (posted before the outbox, or by another room).
fn thread_root_event(
    conn: &Connection,
    thread_root: Option<&str>,
    room: &str,
) -> Result<Option<OwnedEventId>> {
    let Some(root) = thread_root else {
        return Ok(None);
    };
    let emails: Vec<String> = conn
        .prepare(
            "SELECT dedup_key FROM email_posts WHERE message_id = ?1
             ORDER BY created_at DESC, rowid DESC",
        )?
        .query_map([root], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let mut posted = None;
    for email in emails {
        posted = ledger::sqlite::sent_in(conn, &email)?
            .into_iter()
            .rev()
            .find(|entry| entry.part == "post" && entry.room.as_str() == room)
            .map(|entry| entry.event.to_string());
        if posted.is_some() {
            break;
        }
    }
    let event = match posted {
        Some(event) => Some(event),
        None => conn
            .query_row(
                "SELECT matrix_event_id FROM thread_map WHERE message_id = ?1",
                [root],
                |r| r.get(0),
            )
            .optional()?,
    };
    Ok(event.and_then(|event: String| match OwnedEventId::try_from(event.as_str()) {
        Ok(event) => Some(event),
        Err(e) => {
            warn!(root_event_id = %event, error = %e, "Invalid root event ID, posting without thread relation");
            None
        }
    }))
}

/// Sends the outbox rows of the emails: renders each from its email when it goes out.
pub struct EmailSender {
    pub db: Db,
    pub limits: LimitsConfig,
    /// The zone an email's date is shown in.
    pub zone: Zone,
}

impl Sender for EmailSender {
    async fn send(&self, room: &Room, row: &Row, retry: Retry) -> Sent {
        // a reply's delivery status on its message, and the notice in its thread
        if delivery_status::is_mark(&row.key) {
            return delivery_status::show(&self.db, room, row, retry).await;
        }
        if row.meta["notice"].is_string() {
            return delivery_status::post_notice(room, row, retry).await;
        }
        if row.meta["not_sent"].is_string() {
            return delivery_status::post_not_sent(room, row, retry).await;
        }
        let (Some(key), Some(part)) = (row.meta["email"].as_str(), row.meta["part"].as_str())
        else {
            return Sent::Failed("an outbox row without its email".to_owned());
        };
        let (key, room_id) = (key.to_owned(), room.room_id().to_string());
        let loaded = self
            .db
            .run(move |conn| {
                let kept: Option<(Option<String>, Option<String>)> = conn
                    .query_row(
                        "SELECT payload, thread_root FROM email_posts WHERE dedup_key = ?1",
                        [&key],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
                let Some((Some(payload), thread_root)) = kept else {
                    return Ok(None);
                };
                let root = thread_root_event(conn, thread_root.as_deref(), &room_id)?;
                Ok(Some((payload, root)))
            })
            .await;
        let (payload, root) = match loaded {
            Ok(Some(loaded)) => loaded,
            Ok(None) => return Sent::Failed("the email to post is gone".to_owned()),
            Err(e) => return Sent::Later(format!("reading the email to post: {e:#}")),
        };
        let email: ParsedEmail = match serde_json::from_str(&payload) {
            Ok(email) => email,
            Err(e) => return Sent::Failed(format!("a corrupt email payload: {e}")),
        };
        let message = match part {
            "post" => {
                let (plain, html) = text_of(&email, &self.limits, self.zone);
                post_message(plain, html, root)
            }
            "attachment" => {
                let index = row.meta["index"].as_u64().unwrap_or(u64::MAX) as usize;
                let Some(attachment) = email.attachments.get(index) else {
                    return Sent::Failed("an attachment the email does not have".to_owned());
                };
                let mime = attachment
                    .content_type
                    .parse()
                    .unwrap_or(mime::APPLICATION_OCTET_STREAM);
                Message::file(Arc::new(file_of(attachment, mime)))
            }
            other => return Sent::Failed(format!("an unknown part of an email: {other}")),
        };
        match send::post_with(room, &message, &row.send_key(), retry).await {
            Ok(event_id) => {
                info!(message_id = %email.message_id, room_id = %room.room_id(), %event_id, part, "Email posted");
                Sent::Event(event_id)
            }
            Err(e) => Sent::Error(e),
        }
    }

    /// An email's text is in the room as `event_id`: its thread (a later email answering it
    /// goes there) and the route of a reply to it by mail, in one transaction. Also after a
    /// restart cut this off.
    async fn after_send(&self, room: &Room, row: &Row, event_id: &EventId) -> bool {
        let Some(key) = row.meta["email"].as_str() else {
            return true;
        };
        let (key, room, event) = (
            key.to_owned(),
            room.room_id().to_string(),
            event_id.to_string(),
        );
        let saved = self
            .db
            .run(move |conn| {
                let tx = conn.transaction()?;
                let kept: Option<(String, Option<String>, String, String)> = tx
                    .query_row(
                        "SELECT message_id, thread_root, mailbox, subject FROM email_posts
                         WHERE dedup_key = ?1",
                        [&key],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                    )
                    .optional()?;
                if let Some((message_id, thread_root, mailbox, subject)) = kept {
                    // in a thread when its first email was found, else the first of its own
                    let thread_root_id = match thread_root {
                        Some(root) if thread_root_event(&tx, Some(&root), &room)?.is_some() => root,
                        _ => message_id.clone(),
                    };
                    db::store_thread(&tx, &message_id, &event, &thread_root_id, &mailbox)?;
                    db::store_route(
                        &tx,
                        &event,
                        &message_id,
                        Some(&thread_root_id),
                        Some(&subject),
                        "email",
                    )?;
                }
                tx.commit()?;
                Ok(())
            })
            .await;
        match saved {
            Ok(()) => true,
            Err(e) => {
                error!(error = %e, "Could not save the thread of a posted email");
                false
            }
        }
    }
}

/// What a delivery round did, for the status file.
pub struct Done {
    pub sent: usize,
    /// Rows given up in the round: (key, why).
    pub gave_up: Vec<(String, String)>,
    /// Why a row waits, briefly.
    pub waiting: Option<String>,
}

/// After a delivery round: what was given up, and the parsed emails of which all went out
/// dropped.
pub async fn after_round(db: &Db, outbox: &Outbox, round: outbox::Round) -> Result<Done> {
    let mut groups = BTreeSet::new();
    for (row, _) in &round.sent {
        groups.extend(row.group.clone());
    }
    let mut gave_up = Vec::new();
    for row in round.failed.iter().chain(&round.cancelled) {
        groups.extend(row.group.clone());
    }
    for row in &round.failed {
        let reason = row.last_error.clone().unwrap_or_default();
        if delivery_status::is_mark(&row.key) {
            error!(key = %row.key, room_id = %row.room, attempts = row.attempts, "Delivery status not shown, given up: {reason}");
        } else {
            error!(key = %row.key, room_id = %row.room, attempts = row.attempts, "Email not posted, given up: {reason}");
        }
        gave_up.push((row.key.clone(), reason));
    }
    for group in groups {
        if outbox.group_done(&group).await? {
            db.run(move |conn| {
                conn.execute(
                    "UPDATE email_posts SET payload = NULL WHERE dedup_key = ?1",
                    [&group],
                )?;
                Ok(())
            })
            .await?;
        }
    }
    Ok(Done {
        sent: round.sent.len() + round.delivered.len(),
        gave_up,
        waiting: round.error,
    })
}
