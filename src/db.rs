use anyhow::{Context, Result};
use mxbot_common::{format::Message, matrix_sdk::ruma::OwnedRoomId, outbox::sqlite as outbox};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::path::Path;

use crate::delivery_status::{self, State};
use crate::smtp_send::{SmtpFailure, SmtpReply};

pub struct RouteRecord {
    pub email_message_id: String,
    pub thread_root_email_message_id: Option<String>,
    pub subject: Option<String>,
    pub origin: String,
}

pub struct SmtpRetryItem {
    pub matrix_event_id: String,
    pub smtp_payload: String,
    pub attempts: i64,
}

pub struct ConfirmationMatch {
    pub matrix_event_id: String,
    pub previous_status: String,
}

/// What became of a reply whose mail failed to go out.
#[derive(Debug, PartialEq, Eq)]
pub enum AfterFailure {
    /// Tried again later.
    Retried,
    /// Not sent, for good: its mark and notice are queued.
    NotSent,
    /// Not waiting for the mail server any more (another try got further): left as it is.
    Untouched,
}

/// The tries of a reply's mail (the handler's own and the retry worker's) before it is given up.
pub const MAX_SMTP_ATTEMPTS: i64 = 10;

/// How long a reply being sent inline is left to that send before the retry worker may take
/// it: well above one SMTP exchange (lettre gives each command a minute).
pub const INLINE_SEND_GRACE_SECS: i64 = 600;

/// Numbered migrations (`mxbot_common::sqlite`): never edit one that has shipped, add the next.
/// 0 is the tables every database has had since before numbered migrations ([`TABLES`]): it is
/// numbered 0 so that an image that knows only 1 and 2 still opens a database this one opened.
pub(crate) const MIGRATIONS: &[(i64, &str)] = &[
    (0, TABLES),
    (1, outbox::SCHEMA),
    (2, include_str!("../migrations/002_email_posts.sql")),
];

/// The dedup key of the delivery notice for the Matrix reply `matrix_event_id`.
pub fn notice_key(matrix_event_id: &str) -> String {
    format!("delivery-unconfirmed:{matrix_event_id}")
}

#[derive(Clone)]
pub struct Db {
    inner: mxbot_common::sqlite::Db,
    /// A change of a reply's delivery status queues its mark on the reply's message, and the
    /// notice of an unconfirmed delivery goes into that message's thread
    /// ([`crate::delivery_status`]); off: neither, the notice loose in the room.
    status_on_message: bool,
}

impl Db {
    /// Open (or create) the database at `path` and apply the migrations not applied yet. A
    /// database from a newer image is refused.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let conn = mxbot_common::sqlite::open_connection(
            path.as_ref(),
            MIGRATIONS,
            mxbot_common::sqlite::Options::default(),
        )?;
        Ok(Self {
            inner: mxbot_common::sqlite::Db::from_connection(conn),
            status_on_message: false,
        })
    }

    /// Show the delivery status of replies on their messages (`[smtp]
    /// delivery_status_on_message`; off when not set here).
    pub fn delivery_status_on_message(mut self, on: bool) -> Self {
        self.status_on_message = on;
        self
    }

    /// The database as `mxbot_common` takes it (the outbox's store).
    pub fn common(&self) -> mxbot_common::sqlite::Db {
        self.inner.clone()
    }

    /// Run `f` on the connection, off the async runtime.
    pub async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.inner.run(f).await
    }

    /// Run `f` on the connection here (tests).
    #[cfg(test)]
    pub fn with<T>(&self, f: impl FnOnce(&mut Connection) -> Result<T>) -> Result<T> {
        self.inner.with(f)
    }
}

/// Where the bot is in a mailbox ([`Db::mailbox_position`]).
#[derive(Debug, PartialEq, Eq)]
pub struct MailboxPosition {
    /// The last UID handled; `None`: the mailbox was never read (the first run). `Some(0)`:
    /// read, and empty then.
    pub last_uid: Option<u32>,
    /// The server made the mailbox anew since the last read: `last_uid` is of the old one
    /// and void ([`Db::start_mailbox_over`]).
    pub made_anew: bool,
}

/// The value of `key` in the `meta` table.
fn meta_value(conn: &Connection, key: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row("SELECT value FROM meta WHERE key = ?1", [key], |row| {
        row.get(0)
    })
    .optional()
}

fn set_meta(conn: &Connection, key: &str, value: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO meta (key, value) VALUES (?1, ?2) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![key, value],
    )?;
    Ok(())
}

/// Migration 0: the tables every database has had since before numbered migrations, written as
/// the images before made them (SQLite keeps that text): on a database of those images it
/// changes nothing, on an empty one it makes the same tables. Those images also added the
/// columns of `message_routes` after `smtp_payload` to databases from before July 2026, at
/// every start; a database none of them brought up to date is refused (the `SELECT` fails, and
/// the migration leaves the database as it was).
const TABLES: &str = "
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
            SELECT room_id, smtp_accepted_at, list_confirmed_at, delivery_unconfirmed_at,
                   delivery_notice_claimed_at, delivery_notice_sent_at
                FROM message_routes LIMIT 0;
            ";

impl Db {
    pub async fn uid_seen(&self, mailbox: &str, uid: u32) -> Result<bool> {
        let mailbox = mailbox.to_owned();
        self.inner
            .run(move |conn| {
                let count: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM seen_emails WHERE uid = ?1 AND mailbox = ?2",
                    params![uid, mailbox],
                    |row| row.get(0),
                )?;
                Ok::<bool, anyhow::Error>(count > 0)
            })
            .await
            .context("uid_seen")
    }

    pub async fn mark_uid_seen(
        &self,
        mailbox: &str,
        uid: u32,
        message_id: Option<&str>,
    ) -> Result<()> {
        let mailbox = mailbox.to_owned();
        let message_id = message_id.map(str::to_owned);
        let now = chrono::Utc::now().timestamp();
        self.inner
            .run(move |conn| {
                conn.execute(
                    "INSERT OR IGNORE INTO seen_emails (uid, mailbox, message_id, processed_at) VALUES (?1, ?2, ?3, ?4)",
                    params![uid, mailbox, message_id, now],
                )?;
                Ok::<(), anyhow::Error>(())
                })
            .await
            .context("mark_uid_seen")
    }

    pub async fn get_thread_root(&self, message_id: &str) -> Result<Option<(String, String)>> {
        let message_id = message_id.to_owned();
        self.inner
            .run(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT matrix_event_id, thread_root_id FROM thread_map WHERE message_id = ?1",
                )?;
                let result = stmt.query_row(params![message_id], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                });
                match result {
                    Ok(row) => Ok(Some(row)),
                    Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
                    Err(e) => Err(anyhow::anyhow!(e)),
                }
            })
            .await
            .context("get_thread_root")
    }

    pub async fn store_thread(
        &self,
        message_id: &str,
        matrix_event_id: &str,
        thread_root_id: &str,
        mailbox: &str,
    ) -> Result<()> {
        let message_id = message_id.to_owned();
        let matrix_event_id = matrix_event_id.to_owned();
        let thread_root_id = thread_root_id.to_owned();
        let mailbox = mailbox.to_owned();
        self.inner
            .run(move |conn| {
                store_thread(
                    conn,
                    &message_id,
                    &matrix_event_id,
                    &thread_root_id,
                    &mailbox,
                )
            })
            .await
            .context("store_thread")
    }

    /// The first email of the thread `message_id` is in, if it waits in `email_posts` (not
    /// posted yet, or posted lately): its Message-ID.
    pub async fn kept_thread_root(&self, message_id: &str) -> Result<Option<String>> {
        let message_id = message_id.to_owned();
        self.inner
            .run(move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT coalesce(thread_root, message_id) FROM email_posts \
                         WHERE message_id = ?1 ORDER BY created_at LIMIT 1",
                        [message_id],
                        |row| row.get(0),
                    )
                    .optional()?)
            })
            .await
            .context("kept_thread_root")
    }

    /// The last UID handled in `mailbox`, 0 before the first (the tests' reader; the bot
    /// reads [`Self::mailbox_position`]).
    #[cfg(test)]
    pub async fn get_last_uid(&self, mailbox: &str) -> Result<u32> {
        let key = format!("last_uid:{}", mailbox);
        self.inner
            .run(move |conn| {
                let result = conn.query_row(
                    "SELECT value FROM meta WHERE key = ?1",
                    params![key],
                    |row| row.get::<_, String>(0),
                );
                match result {
                    Ok(val) => Ok(val.parse::<u32>().unwrap_or(0)),
                    Err(rusqlite::Error::QueryReturnedNoRows) => Ok(0),
                    Err(e) => Err(anyhow::anyhow!(e)),
                }
            })
            .await
            .context("get_last_uid")
    }

    /// Where the bot is in `mailbox`, whose UIDVALIDITY the server gives as `uid_validity`
    /// now. One the bot did not know yet (a database from before it was kept) is learned.
    /// Another one than remembered: the server made the mailbox anew, and nothing is changed
    /// here; [`Self::start_mailbox_over`] does that, once the caller knows what is in it.
    pub async fn mailbox_position(
        &self,
        mailbox: &str,
        uid_validity: Option<u32>,
    ) -> Result<MailboxPosition> {
        let mailbox = mailbox.to_owned();
        self.inner
            .run(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let known: Option<u32> =
                    meta_value(&tx, &format!("uid_validity:{mailbox}"))?.and_then(|v| v.parse().ok());
                if let (None, Some(now)) = (known, uid_validity) {
                    set_meta(&tx, &format!("uid_validity:{mailbox}"), &now.to_string())?;
                }
                let last_uid =
                    meta_value(&tx, &format!("last_uid:{mailbox}"))?.and_then(|v| v.parse().ok());
                tx.commit()?;
                Ok::<MailboxPosition, anyhow::Error>(MailboxPosition {
                    last_uid,
                    made_anew: matches!((known, uid_validity), (Some(known), Some(now)) if known != now),
                })
            })
            .await
            .context("mailbox_position")
    }

    /// The server made `mailbox` anew (its UIDVALIDITY is `uid_validity` now): the UIDs the bot
    /// kept are void. The messages in it now (`uids`) count as seen, the last of them is where
    /// the bot goes on, and the new UIDVALIDITY is remembered, all in one transaction: cut off
    /// before it, the next cycle finds the mailbox made anew again.
    pub async fn start_mailbox_over(
        &self,
        mailbox: &str,
        uid_validity: u32,
        uids: &[u32],
    ) -> Result<()> {
        let mailbox = mailbox.to_owned();
        let uids = uids.to_vec();
        let now = chrono::Utc::now().timestamp();
        self.inner
            .run(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                tx.execute("DELETE FROM seen_emails WHERE mailbox = ?1", [&mailbox])?;
                for uid in &uids {
                    tx.execute(
                        "INSERT OR IGNORE INTO seen_emails (uid, mailbox, message_id, processed_at) \
                         VALUES (?1, ?2, NULL, ?3)",
                        params![uid, mailbox, now],
                    )?;
                }
                let last_uid = uids.iter().max().copied().unwrap_or(0);
                set_meta(&tx, &format!("last_uid:{mailbox}"), &last_uid.to_string())?;
                set_meta(&tx, &format!("uid_validity:{mailbox}"), &uid_validity.to_string())?;
                tx.commit()?;
                Ok::<(), anyhow::Error>(())
            })
            .await
            .context("start_mailbox_over")
    }

    pub async fn set_last_uid(&self, mailbox: &str, uid: u32) -> Result<()> {
        let key = format!("last_uid:{}", mailbox);
        let value = uid.to_string();
        self.inner
            .run(move |conn| {
                conn.execute(
                    "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
                    params![key, value],
                )?;
                Ok::<(), anyhow::Error>(())
            })
            .await
            .context("set_last_uid")
    }

    /// Matrix replies waiting for SMTP delivery (pending or failed, still retried) and the
    /// creation time of the oldest, for the status file.
    pub async fn smtp_queue_stats(&self) -> Result<(u64, Option<i64>)> {
        self.queue_stats(
            "SELECT COUNT(*), MIN(created_at) FROM message_routes \
             WHERE origin = 'matrix' \
               AND (smtp_status = 'pending' OR smtp_status = 'failed') \
               AND smtp_attempts < 10",
        )
        .await
    }

    async fn queue_stats(&self, sql: &'static str) -> Result<(u64, Option<i64>)> {
        self.inner
            .run(move |conn| {
                let (count, oldest) = conn.query_row(sql, [], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?))
                })?;
                Ok::<(u64, Option<i64>), anyhow::Error>((count.max(0) as u64, oldest))
            })
            .await
            .context("queue_stats")
    }

    pub async fn get_route_by_matrix_event(
        &self,
        matrix_event_id: &str,
    ) -> Result<Option<RouteRecord>> {
        let matrix_event_id = matrix_event_id.to_owned();
        self.inner
            .run(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT email_message_id, thread_root_email_message_id, subject, origin \
                     FROM message_routes WHERE matrix_event_id = ?1",
                )?;
                let result = stmt.query_row(params![matrix_event_id], |row| {
                    Ok(RouteRecord {
                        email_message_id: row.get(0)?,
                        thread_root_email_message_id: row.get(1)?,
                        subject: row.get(2)?,
                        origin: row.get(3)?,
                    })
                });
                match result {
                    Ok(r) => Ok(Some(r)),
                    Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
                    Err(e) => Err(anyhow::anyhow!(e)),
                }
            })
            .await
            .context("get_route_by_matrix_event")
    }

    /// Insert a pending Matrix→Email route before attempting SMTP.
    /// Uses INSERT OR IGNORE so duplicate events from Matrix sync are harmless.
    ///
    /// The row is due for the retry worker only after [`INLINE_SEND_GRACE_SECS`]: until then
    /// the inline send owns it (the worker would send the same mail a second time). Should the
    /// bot stop before the outcome is recorded, the worker sends it once that time is over.
    pub async fn store_matrix_reply_pending(
        &self,
        matrix_event_id: &str,
        room_id: &str,
        our_message_id: &str,
        thread_root_email_message_id: Option<&str>,
        subject: Option<&str>,
        smtp_payload: &str,
    ) -> Result<()> {
        let matrix_event_id = matrix_event_id.to_owned();
        let room_id = room_id.to_owned();
        let our_message_id = our_message_id.to_owned();
        let thread_root_email_message_id = thread_root_email_message_id.map(str::to_owned);
        let subject = subject.map(str::to_owned);
        let smtp_payload = smtp_payload.to_owned();
        let now = chrono::Utc::now().timestamp();
        self.inner
            .run(move |conn| {
                conn.execute(
                    "INSERT OR IGNORE INTO message_routes \
                     (matrix_event_id, email_message_id, thread_root_email_message_id, \
                      subject, origin, smtp_status, smtp_attempts, smtp_payload, room_id, created_at, \
                      smtp_next_retry_at) \
                     VALUES (?1, ?2, ?3, ?4, 'matrix', 'pending', 0, ?5, ?6, ?7, ?8)",
                    params![
                        matrix_event_id,
                        our_message_id,
                        thread_root_email_message_id,
                        subject,
                        smtp_payload,
                        room_id,
                        now,
                        now + INLINE_SEND_GRACE_SECS
                    ],
                )?;
                Ok::<(), anyhow::Error>(())
                })
            .await
            .context("store_matrix_reply_pending")
    }

    /// The mail server took the reply `matrix_event_id`'s mail; with the status on the message,
    /// its 📤 queued in the same transaction.
    pub async fn mark_route_smtp_accepted(&self, matrix_event_id: &str) -> Result<()> {
        let matrix_event_id = matrix_event_id.to_owned();
        let now = chrono::Utc::now().timestamp();
        let on = self.status_on_message;
        self.inner
            .run(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let room: Option<Option<String>> = tx
                    .query_row(
                        "SELECT room_id FROM message_routes \
                         WHERE matrix_event_id = ?1 AND smtp_status IN ('pending', 'failed', 'sent')",
                        [&matrix_event_id],
                        |row| row.get(0),
                    )
                    .optional()?;
                tx.execute(
                    "UPDATE message_routes \
                     SET smtp_status = 'smtp_accepted', smtp_accepted_at = ?1, smtp_next_retry_at = NULL \
                     WHERE matrix_event_id = ?2 AND smtp_status IN ('pending', 'failed', 'sent')",
                    params![now, matrix_event_id],
                )?;
                if on {
                    queue_mark(&tx, &matrix_event_id, room.flatten(), State::Accepted)?;
                }
                tx.commit()?;
                Ok::<(), anyhow::Error>(())
            })
            .await
            .context("mark_route_smtp_accepted")
    }

    /// The delivery status of the reply `matrix_event_id` (`smtp_status`), if it is one.
    pub async fn reply_status(&self, matrix_event_id: &str) -> Result<Option<String>> {
        let matrix_event_id = matrix_event_id.to_owned();
        self.inner
            .run(move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT smtp_status FROM message_routes \
                         WHERE matrix_event_id = ?1 AND origin = 'matrix'",
                        [matrix_event_id],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .optional()?
                    .flatten())
            })
            .await
            .context("reply_status")
    }

    /// Confirm a mailing-list echo by exact Message-ID, falling back to the
    /// Matrix event correlation header when the list rewrites Message-ID. A delivery notice
    /// for it that still waits in the outbox is cancelled.
    pub async fn confirm_list_delivery(
        &self,
        email_message_id: &str,
        matrix_event_id: Option<&str>,
    ) -> Result<Option<ConfirmationMatch>> {
        let email_message_id = email_message_id.to_owned();
        let matrix_event_id = matrix_event_id
            .filter(|id| !id.is_empty())
            .map(str::to_owned);
        let now = chrono::Utc::now().timestamp();
        let on = self.status_on_message;
        self.inner
            .run(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let matched = tx
                    .query_row(
                        "SELECT matrix_event_id, smtp_status, room_id \
                         FROM message_routes \
                         WHERE origin = 'matrix' \
                           AND (email_message_id = ?1 OR (?2 IS NOT NULL AND matrix_event_id = ?2)) \
                           AND smtp_status IN ('pending', 'sent', 'smtp_accepted', 'delivery_unconfirmed') \
                         LIMIT 1",
                        params![email_message_id, matrix_event_id],
                        |row| {
                            Ok((
                                ConfirmationMatch {
                                    matrix_event_id: row.get(0)?,
                                    previous_status: row.get(1)?,
                                },
                                row.get::<_, Option<String>>(2)?,
                            ))
                        },
                    )
                    .optional()?;
                if let Some((ref matched, ref room)) = matched {
                    tx.execute(
                        "UPDATE message_routes \
                         SET smtp_status = 'list_confirmed', list_confirmed_at = ?1, \
                             delivery_notice_claimed_at = NULL \
                         WHERE matrix_event_id = ?2",
                        params![now, matched.matrix_event_id],
                    )?;
                    outbox::cancel(&tx, &notice_key(&matched.matrix_event_id))?;
                    if on {
                        queue_mark(&tx, &matched.matrix_event_id, room.clone(), State::Confirmed)?;
                    }
                }
                let matched = matched.map(|(matched, _)| matched);
                tx.commit()?;
                Ok(matched)
            })
            .await
            .context("confirm_list_delivery")
    }

    /// Queue a delivery notice for each reply the list did not send back within
    /// `timeout_secs` (`notice` says what it says), in the transaction that marks it as
    /// handed over: each once, also across a restart. Its count, and the event IDs of the
    /// replies whose room ID is broken (marked, no notice).
    pub async fn queue_unconfirmed_notices(
        &self,
        timeout_secs: i64,
        notice: impl Fn(&str) -> Message + Send + 'static,
    ) -> Result<(usize, Vec<String>)> {
        let now = chrono::Utc::now().timestamp();
        let cutoff = now - timeout_secs;
        let on = self.status_on_message;
        let minutes = (timeout_secs.max(0) as u64).div_ceil(60);
        self.inner
            .run(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let candidates: Vec<(String, String, bool)> = {
                    let mut stmt = tx.prepare(
                        "SELECT matrix_event_id, room_id, delivery_notice_claimed_at IS NOT NULL \
                         FROM message_routes \
                         WHERE origin = 'matrix' AND room_id IS NOT NULL \
                           AND delivery_notice_sent_at IS NULL \
                           AND ((smtp_status = 'smtp_accepted' AND smtp_accepted_at <= ?1) \
                                OR smtp_status = 'delivery_unconfirmed') \
                         ORDER BY COALESCE(smtp_accepted_at, created_at) ASC",
                    )?;
                    let rows = stmt
                        .query_map(params![cutoff], |row| {
                            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                        })?
                        .collect::<rusqlite::Result<_>>()?;
                    rows
                };
                let (mut queued, mut broken) = (0, Vec::new());
                for (event_id, room_id, claimed_before) in candidates {
                    match mxbot_common::matrix_sdk::ruma::OwnedRoomId::try_from(room_id) {
                        Ok(room) => {
                            let mut row = if on {
                                // its mark first, then the notice in its thread
                                queue_mark(
                                    &tx,
                                    &event_id,
                                    Some(room.to_string()),
                                    State::Unconfirmed,
                                )?;
                                delivery_status::notice_row(&event_id, &room, minutes)
                            } else {
                                mxbot_common::outbox::Outgoing::new(
                                    notice_key(&event_id),
                                    &room,
                                    &notice(&event_id),
                                )
                            };
                            if claimed_before {
                                // claimed by an older image, which may have posted it before
                                // it stopped: the transaction ID it posted with
                                row = row.send_key(&mxbot_common::send::SendKey::stored(format!(
                                    "email-delivery-unconfirmed:{event_id}"
                                )));
                            }
                            outbox::enqueue(&tx, &row)?;
                            queued += 1;
                        }
                        Err(_) => broken.push(event_id.clone()),
                    }
                    tx.execute(
                        "UPDATE message_routes \
                         SET smtp_status = 'delivery_unconfirmed', \
                             delivery_unconfirmed_at = COALESCE(delivery_unconfirmed_at, ?1), \
                             delivery_notice_sent_at = ?1 \
                         WHERE matrix_event_id = ?2",
                        params![now, event_id],
                    )?;
                }
                tx.commit()?;
                Ok((queued, broken))
            })
            .await
            .context("queue_unconfirmed_notices")
    }

    /// The mail of the reply `matrix_event_id` failed to go out (`failure`): tried again at
    /// `next_retry_at`, unless the mail server refused it for good or this was its last try
    /// ([`MAX_SMTP_ATTEMPTS`]). Then it is not sent (`smtp_status` `not_sent`), and the notice
    /// for its writer is queued in the same transaction (with the status on the message, its ❌
    /// first): each once, also across a restart.
    pub async fn record_smtp_failure(
        &self,
        matrix_event_id: &str,
        next_retry_at: i64,
        failure: &SmtpFailure,
    ) -> Result<AfterFailure> {
        let matrix_event_id = matrix_event_id.to_owned();
        let failure = failure.clone();
        let on = self.status_on_message;
        self.inner
            .run(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let route: Option<(i64, Option<String>, Option<String>)> = tx
                    .query_row(
                        "SELECT smtp_attempts, room_id, smtp_payload FROM message_routes \
                         WHERE matrix_event_id = ?1 AND smtp_status IN ('pending', 'failed')",
                        [&matrix_event_id],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .optional()?;
                let Some((attempts, room, payload)) = route else {
                    return Ok(AfterFailure::Untouched);
                };
                if !failure.permanent && attempts + 1 < MAX_SMTP_ATTEMPTS {
                    tx.execute(
                        "UPDATE message_routes \
                         SET smtp_status = 'failed', smtp_attempts = smtp_attempts + 1, \
                             smtp_next_retry_at = ?1 \
                         WHERE matrix_event_id = ?2",
                        params![next_retry_at, matrix_event_id],
                    )?;
                    tx.commit()?;
                    return Ok(AfterFailure::Retried);
                }
                tx.execute(
                    "UPDATE message_routes \
                     SET smtp_status = 'not_sent', smtp_attempts = smtp_attempts + 1, \
                         smtp_next_retry_at = NULL \
                     WHERE matrix_event_id = ?1",
                    [&matrix_event_id],
                )?;
                if let Some(room) = room.and_then(|room| OwnedRoomId::try_from(room).ok()) {
                    if on {
                        queue_mark(
                            &tx,
                            &matrix_event_id,
                            Some(room.to_string()),
                            State::NotSent,
                        )?;
                    }
                    // who wrote it, from the mail as it was kept (her ID and name, nothing else)
                    let writer = payload
                        .and_then(|payload| serde_json::from_str::<SmtpReply>(&payload).ok())
                        .and_then(|reply| {
                            mxbot_common::matrix_sdk::ruma::OwnedUserId::try_from(
                                reply.sender_matrix_id,
                            )
                            .ok()
                            .map(|user| (user, reply.display_name))
                        });
                    outbox::enqueue(
                        &tx,
                        &delivery_status::not_sent_row(
                            &matrix_event_id,
                            &room,
                            &failure,
                            writer
                                .as_ref()
                                .map(|(user, name)| (user.as_ref(), name.as_str())),
                            on,
                        ),
                    )?;
                }
                tx.commit()?;
                Ok(AfterFailure::NotSent)
            })
            .await
            .context("record_smtp_failure")
    }

    /// Increment attempt counter and schedule next retry.
    /// Records with smtp_attempts ≥ 10 are no longer returned by get_failed_smtp_routes.
    pub async fn mark_route_failed(&self, matrix_event_id: &str, next_retry_at: i64) -> Result<()> {
        let matrix_event_id = matrix_event_id.to_owned();
        self.inner
            .run(move |conn| {
                conn.execute(
                    "UPDATE message_routes \
                     SET smtp_status = 'failed', \
                         smtp_attempts = smtp_attempts + 1, \
                         smtp_next_retry_at = ?1 \
                     WHERE matrix_event_id = ?2 AND smtp_status IN ('pending', 'failed')",
                    params![next_retry_at, matrix_event_id],
                )?;
                Ok::<(), anyhow::Error>(())
            })
            .await
            .context("mark_route_failed")
    }

    /// Before the retry worker sends a due mail: its next try moved to `next_retry_at`, so a
    /// send whose outcome cannot be recorded afterwards is not due again a second later.
    /// `false`: the route no longer waits for a try (recorded by another path meanwhile). An
    /// error: the database takes no write, and the worker must send nothing.
    pub async fn claim_smtp_retry(
        &self,
        matrix_event_id: &str,
        next_retry_at: i64,
    ) -> Result<bool> {
        let matrix_event_id = matrix_event_id.to_owned();
        self.inner
            .run(move |conn| {
                let claimed = conn.execute(
                    "UPDATE message_routes SET smtp_next_retry_at = ?1 \
                     WHERE matrix_event_id = ?2 AND smtp_status IN ('pending', 'failed')",
                    params![next_retry_at, matrix_event_id],
                )?;
                Ok::<bool, anyhow::Error>(claimed > 0)
            })
            .await
            .context("claim_smtp_retry")
    }

    /// Fetch SMTP routes eligible for (re)delivery: status is 'pending' or 'failed',
    /// attempts < 10, and next_retry_at is either NULL (a pending row written before it got
    /// one) or already past due. Covers crash-recovery of PENDING records.
    pub async fn get_failed_smtp_routes(&self, limit: usize) -> Result<Vec<SmtpRetryItem>> {
        let now = chrono::Utc::now().timestamp();
        self.inner
            .run(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT matrix_event_id, smtp_payload, smtp_attempts \
                     FROM message_routes \
                     WHERE origin = 'matrix' \
                       AND (smtp_status = 'pending' OR smtp_status = 'failed') \
                       AND smtp_attempts < 10 \
                       AND (smtp_next_retry_at IS NULL OR smtp_next_retry_at <= ?1) \
                     ORDER BY smtp_next_retry_at ASC \
                     LIMIT ?2",
                )?;
                let rows = stmt.query_map(params![now, limit as i64], |row| {
                    Ok(SmtpRetryItem {
                        matrix_event_id: row.get(0)?,
                        smtp_payload: row.get(1)?,
                        attempts: row.get(2)?,
                    })
                })?;
                let mut results = Vec::new();
                for row in rows {
                    results.push(row?);
                }
                Ok::<Vec<SmtpRetryItem>, anyhow::Error>(results)
            })
            .await
            .context("get_failed_smtp_routes")
    }

    /// Return the earliest next_retry_at across all retriable routes (attempts < 10).
    /// NULL next_retry_at (pending, never attempted) is coalesced to 0: treated as
    /// immediately due. Returns None when there are no eligible routes at all.
    pub async fn get_next_smtp_retry_at(&self) -> Result<Option<i64>> {
        self.inner
            .run(move |conn| {
                let result = conn.query_row(
                    "SELECT MIN(COALESCE(smtp_next_retry_at, 0)) \
                     FROM message_routes \
                     WHERE origin = 'matrix' \
                       AND (smtp_status = 'pending' OR smtp_status = 'failed') \
                       AND smtp_attempts < 10",
                    [],
                    |row| row.get::<_, Option<i64>>(0),
                )?;
                Ok::<Option<i64>, anyhow::Error>(result)
            })
            .await
            .context("get_next_smtp_retry_at")
    }

    /// Returns true for emails accepted by SMTP, including confirmed and
    /// unconfirmed list-delivery states. Used to break the echo loop.
    pub async fn is_bridge_sent_email(&self, email_message_id: &str) -> Result<bool> {
        let email_message_id = email_message_id.to_owned();
        self.inner
            .run(move |conn| {
                let count: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM message_routes \
                     WHERE email_message_id = ?1 AND origin = 'matrix' \
                       AND smtp_status IN ('sent', 'smtp_accepted', 'list_confirmed', 'delivery_unconfirmed')",
                    params![email_message_id],
                    |row| row.get(0),
                )?;
                Ok::<bool, anyhow::Error>(count > 0)
                })
            .await
            .context("is_bridge_sent_email")
    }

    /// Thread mappings older than `older_than_secs`, and emails posted that long ago (their
    /// Message-ID and thread: the parsed email went once it was out).
    pub async fn cleanup_old_threads(&self, older_than_secs: i64) -> Result<usize> {
        let cutoff = chrono::Utc::now().timestamp() - older_than_secs;
        self.inner
            .run(move |conn| {
                let deleted = conn.execute(
                    "DELETE FROM thread_map WHERE created_at < ?1",
                    params![cutoff],
                )?;
                conn.execute(
                    "DELETE FROM email_posts WHERE payload IS NULL AND created_at < ?1",
                    params![cutoff],
                )?;
                Ok::<usize, anyhow::Error>(deleted)
            })
            .await
            .context("cleanup_old_threads")
    }
}

/// Queue the mark of `state` on the reply `matrix_event_id` in `room` (its route's room, if it
/// has a valid one; a route from before rooms were kept has none: no mark).
fn queue_mark(
    tx: &Connection,
    matrix_event_id: &str,
    room: Option<String>,
    state: State,
) -> Result<()> {
    let Some(room) = room.and_then(|room| OwnedRoomId::try_from(room).ok()) else {
        return Ok(());
    };
    outbox::enqueue(
        tx,
        &delivery_status::mark_row(matrix_event_id, &room, state),
    )?;
    Ok(())
}

/// [`Db::store_thread`] with `conn`.
pub fn store_thread(
    conn: &Connection,
    message_id: &str,
    matrix_event_id: &str,
    thread_root_id: &str,
    mailbox: &str,
) -> Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO thread_map (message_id, matrix_event_id, thread_root_id, mailbox, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![message_id, matrix_event_id, thread_root_id, mailbox, chrono::Utc::now().timestamp()],
    )?;
    Ok(())
}

/// The route of an email posted as `matrix_event_id`: a reply to that event goes to its
/// thread by mail.
pub fn store_route(
    conn: &Connection,
    matrix_event_id: &str,
    email_message_id: &str,
    thread_root_email_message_id: Option<&str>,
    subject: Option<&str>,
    origin: &str,
) -> Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO message_routes \
         (matrix_event_id, email_message_id, thread_root_email_message_id, subject, origin, created_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![matrix_event_id, email_message_id, thread_root_email_message_id, subject, origin, chrono::Utc::now().timestamp()],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::{notice_key, Db};
    use mxbot_common::{
        format::Message,
        outbox::{sqlite as outbox, State},
    };

    fn notice(event: &str) -> Message {
        Message::plain(format!("unconfirmed: {event}"))
    }

    /// Notices queued now, with a timeout of an hour.
    async fn queue_notices(db: &Db) -> usize {
        db.queue_unconfirmed_notices(3600, notice).await.unwrap().0
    }

    fn notice_state(db: &Db, event_id: &str) -> Option<State> {
        db.with(|c| outbox::by_key(c, &notice_key(event_id)))
            .unwrap()
            .map(|row| row.state)
    }

    fn test_db() -> (TempDir, Db) {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path().join("email-bot.sqlite3")).unwrap();
        (dir, db)
    }

    async fn accepted_route(db: &Db, event_id: &str, message_id: &str) {
        db.store_matrix_reply_pending(
            event_id,
            "!room:example.org",
            message_id,
            Some(message_id),
            Some("subject"),
            "{}",
        )
        .await
        .unwrap();
        db.mark_route_smtp_accepted(event_id).await.unwrap();
    }

    fn make_overdue(db: &Db, event_id: &str) {
        db.with(|conn| {
            conn.execute(
                "UPDATE message_routes SET smtp_accepted_at = ?1 WHERE matrix_event_id = ?2",
                rusqlite::params![chrono::Utc::now().timestamp() - 7200, event_id],
            )?;
            Ok(())
        })
        .unwrap();
    }

    fn route_state(db: &Db, event_id: &str) -> (String, i64, String) {
        db.with(|conn| {
            Ok(conn.query_row(
                "SELECT smtp_status, smtp_attempts, email_message_id \
                 FROM message_routes WHERE matrix_event_id = ?1",
                [event_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?)
        })
        .unwrap()
    }

    #[tokio::test]
    async fn a_reply_being_sent_is_not_picked_up_by_the_retry_worker() {
        let (_dir, db) = test_db();
        db.store_matrix_reply_pending("$a", "!room:example.org", "<a@x>", None, None, "{}")
            .await
            .unwrap();
        // the inline send is still running: the retry worker must not send it a second time
        assert!(db.get_failed_smtp_routes(10).await.unwrap().is_empty());
        // a crash before the outcome was recorded: due once its grace time is over
        db.with(|conn| {
            conn.execute(
                "UPDATE message_routes SET smtp_next_retry_at = ?1 WHERE matrix_event_id = '$a'",
                rusqlite::params![chrono::Utc::now().timestamp() - 1],
            )?;
            Ok(())
        })
        .unwrap();
        let due = db.get_failed_smtp_routes(10).await.unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].matrix_event_id, "$a");
    }

    #[tokio::test]
    async fn queues_are_counted_with_their_oldest_item() {
        let (_dir, db) = test_db();
        assert_eq!(db.smtp_queue_stats().await.unwrap(), (0, None));
        db.store_matrix_reply_pending("$a", "!room:example.org", "<a@x>", None, None, "{}")
            .await
            .unwrap();
        accepted_route(&db, "$b", "<b@x>").await;
        assert_eq!(
            db.smtp_queue_stats().await.unwrap().0,
            1,
            "only the pending one"
        );
    }

    #[tokio::test]
    async fn list_copy_received_before_timeout() {
        let (_dir, db) = test_db();
        accepted_route(&db, "$event", "message@example.org").await;

        let matched = db
            .confirm_list_delivery("message@example.org", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(matched.matrix_event_id, "$event");
        assert_eq!(matched.previous_status, "smtp_accepted");
        assert_eq!(queue_notices(&db).await, 0);
    }

    #[tokio::test]
    async fn delayed_list_copy_received_before_notice_claim() {
        let (_dir, db) = test_db();
        accepted_route(&db, "$event", "message@example.org").await;
        make_overdue(&db, "$event");

        db.confirm_list_delivery("message@example.org", None)
            .await
            .unwrap();
        assert_eq!(queue_notices(&db).await, 0);
    }

    #[tokio::test]
    async fn fast_list_copy_is_not_overwritten_by_smtp_acceptance_update() {
        let (_dir, db) = test_db();
        db.store_matrix_reply_pending(
            "$event",
            "!room:example.org",
            "message@example.org",
            None,
            Some("subject"),
            "{}",
        )
        .await
        .unwrap();

        db.confirm_list_delivery("message@example.org", Some("$event"))
            .await
            .unwrap();
        db.mark_route_smtp_accepted("$event").await.unwrap();

        assert_eq!(route_state(&db, "$event").0, "list_confirmed");
    }

    #[tokio::test]
    async fn list_copy_after_claim_suppresses_notice() {
        let (_dir, db) = test_db();
        accepted_route(&db, "$event", "message@example.org").await;
        make_overdue(&db, "$event");

        assert_eq!(queue_notices(&db).await, 1);
        assert_eq!(notice_state(&db, "$event"), Some(State::Pending));
        db.confirm_list_delivery("message@example.org", None)
            .await
            .unwrap();
        assert_eq!(notice_state(&db, "$event"), Some(State::Cancelled));
    }

    #[tokio::test]
    async fn duplicate_scheduler_execution_claims_once() {
        let (_dir, db) = test_db();
        accepted_route(&db, "$event", "message@example.org").await;
        make_overdue(&db, "$event");

        assert_eq!(queue_notices(&db).await, 1);
        assert_eq!(queue_notices(&db).await, 0);
    }

    #[tokio::test]
    async fn waiting_period_survives_restart() {
        let (dir, db) = test_db();
        let path = dir.path().join("email-bot.sqlite3");
        accepted_route(&db, "$event", "message@example.org").await;
        make_overdue(&db, "$event");
        drop(db);

        let reopened = Db::open(path).unwrap();
        assert_eq!(queue_notices(&reopened).await, 1);
    }

    #[tokio::test]
    async fn rewritten_message_id_uses_matrix_event_header() {
        let (_dir, db) = test_db();
        accepted_route(&db, "$event", "original@example.org").await;

        let matched = db
            .confirm_list_delivery("rewritten@list.example", Some("$event"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(matched.matrix_event_id, "$event");
        assert_eq!(route_state(&db, "$event").0, "list_confirmed");
    }

    #[tokio::test]
    async fn stripped_custom_header_falls_back_to_message_id() {
        let (_dir, db) = test_db();
        accepted_route(&db, "$event", "original@example.org").await;

        assert!(db
            .confirm_list_delivery("original@example.org", None)
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn no_correlation_marks_unconfirmed_without_resending() {
        let (_dir, db) = test_db();
        accepted_route(&db, "$event", "original@example.org").await;
        make_overdue(&db, "$event");

        assert!(db
            .confirm_list_delivery("rewritten@list.example", None)
            .await
            .unwrap()
            .is_none());
        assert_eq!(queue_notices(&db).await, 1);
        assert_eq!(
            route_state(&db, "$event"),
            (
                "delivery_unconfirmed".to_owned(),
                0,
                "original@example.org".to_owned()
            )
        );
    }
}
