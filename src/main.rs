use std::time::Duration;

use anyhow::{Context, Result};
use mxbot_common::{
    dispatch::{Event, InboundBuilder, Rooms, Said},
    format::Message,
    matrix_sdk::ruma::OwnedRoomId,
    schedule::{Every, Outcome},
    status,
    supervise::{supervise, supervise_ticking, Alive},
    Bot,
};
use tokio::{fs, sync::mpsc, time::sleep};
use tracing::{debug, error, info, warn};

mod config;
mod db;
mod delivery_status;
#[cfg(test)]
mod delivery_tests;
mod email;
mod format;
mod html_clean;
mod imap_sync;
#[cfg(test)]
mod inbound_tests;
mod matrix_post;
mod matrix_reply;
mod posts;
mod smtp_send;
#[cfg(test)]
mod status_tests;
#[cfg(test)]
mod stored_db_tests;

use config::{parse_allowed_repliers, parse_ignore_users, Config, Secrets};
use db::Db;
use email::RawEmail;
use imap_sync::{Fetched, Handled};

fn install_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        let location = info
            .location()
            .map(|l| format!("{}:{}", l.file(), l.line()))
            .unwrap_or_else(|| "unknown location".to_owned());
        let message = if let Some(s) = info.payload().downcast_ref::<&str>() {
            s.to_string()
        } else if let Some(s) = info.payload().downcast_ref::<String>() {
            s.clone()
        } else {
            "(non-string panic payload)".to_owned()
        };
        // Use eprintln as fallback in case tracing itself is broken.
        eprintln!("PANIC at {location}: {message}");
        tracing::error!(
            panic.location = %location,
            panic.message = %message,
            "PANIC: its task ends (a supervised loop ends the bot and Docker restarts it). Set RUST_BACKTRACE=1 for stack trace"
        );
    }));
}

#[tokio::main]
async fn main() -> Result<()> {
    mxbot_common::health::check_if_asked();
    // The bot's own lines at info, the SDK's at warn (mxbot_common::logging). RUST_LOG replaces
    // that filter, e.g. RUST_LOG=email_bot=debug,warn; a bare RUST_LOG=info also lets the SDK
    // write a long line for every sync.
    mxbot_common::logging::init("email_bot");

    install_panic_hook();

    info!(version = env!("CARGO_PKG_VERSION"), "email-bot starting");
    info!(
        "Runtime debugging:\n  \
         RUST_LOG=debug: verbose output from all crates\n  \
         RUST_LOG=email_bot=debug,warn: debug this bot, quiet external crates\n  \
         RUST_BACKTRACE=1: print stack traces on panic"
    );

    let config_path = mxbot_common::config::config_path_from_args();
    info!(config_path = %config_path.display(), "Loading config");
    let config: Config = mxbot_common::config::load_toml(&config_path)?;
    config.validate().context("Config validation failed")?;
    info!(config_path = %config_path.display(), "Config loaded successfully");

    let secrets = Secrets::from_env().context("Loading secrets from environment")?;
    debug!(
        imap_password_set = !secrets.imap_password.is_empty(),
        smtp_password_set = secrets.smtp_password.is_some(),
        "Secrets loaded from environment"
    );

    // Init store directory and database
    let store_path = mxbot_common::config::store_path_from_env();
    debug!(store_path = %store_path.display(), "Ensuring store directory exists");
    fs::create_dir_all(&store_path)
        .await
        .with_context(|| format!("Creating store directory {}", store_path.display()))?;

    let db_path = store_path.join("email-bot.sqlite3");
    info!(db_path = %db_path.display(), "Opening SQLite database");
    let db = Db::open(&db_path)
        .context("Opening SQLite database")?
        .delivery_status_on_message(
            config
                .smtp
                .as_ref()
                .is_some_and(|smtp| smtp.delivery_status_on_message),
        );
    info!(db_path = %db_path.display(), "Database opened (WAL mode, migrations applied)");

    // Print startup diagnostics before touching Matrix
    print_startup_diagnostics(&config, &secrets, &db_path);

    let allowed_repliers = parse_allowed_repliers(&config.security)
        .context("Invalid allowed_repliers in [security] config")?;
    info!(strategy = ?config.security.common.encryption_strategy, "Encryption strategy configured");
    if config.security.common.allowed_rooms.is_none() {
        warn!("allowed_rooms = [], bot will not operate in any room");
    }

    info!(
        homeserver = %config.matrix.homeserver,
        user_id = %config.matrix.user_id,
        device_id = %config.matrix.device_id,
        store_path = %store_path.display(),
        "Building Matrix client"
    );
    let bot = Bot::builder("email-bot", env!("CARGO_PKG_VERSION"))
        .store_path(&store_path)
        .start(&config.matrix, &config.security.common)
        .await
        .context("Matrix client setup failed")?;

    // Clone smtp config so both the reply handler and the retry worker can own a copy.
    let smtp_config_opt = config.smtp.clone();
    let list_confirmation_timeout_secs = smtp_config_opt
        .as_ref()
        .and_then(|smtp| smtp.list_confirmation_timeout_secs)
        .map(|seconds| seconds.max(300));

    // Emails, delivery statuses and notices on their way into the rooms, kept across a
    // restart; one a stop interrupted while it was being sent goes again with its transaction
    // ID. Read (reconciled) before its loop starts, below.
    let outbox = posts::outbox(&db);

    let mut reply_state = None;
    if let Some(smtp_config) = config.smtp {
        match secrets.smtp_password {
            Some(ref smtp_password) => {
                let tls_mode = if smtp_config.require_smtps {
                    "SMTPS (implicit TLS, port 465)"
                } else {
                    "STARTTLS (port 587)"
                };
                info!(
                    smtp_host = %smtp_config.host,
                    smtp_port = smtp_config.port,
                    tls_mode = tls_mode,
                    smtp_username = %smtp_config.username,
                    from_address = %smtp_config.from_address,
                    list_address = %smtp_config.list_address,
                    allow_new_threads_from_matrix = smtp_config.allow_new_threads_from_matrix,
                    list_confirmation_timeout_secs = ?list_confirmation_timeout_secs,
                    delivery_status_on_message = smtp_config.delivery_status_on_message,
                    allowed_replier_count = allowed_repliers.len(),
                    ignored_user_count = smtp_config.ignore_users.len(),
                    "Matrix→Email reply bridging: enabled"
                );
                if allowed_repliers.is_empty() {
                    info!(
                        "All room members may send email replies (no allowed_repliers restriction)"
                    );
                }
                let ignore_users = parse_ignore_users(&smtp_config)?;
                reply_state = Some(matrix_reply::ReplyState {
                    allowed_repliers,
                    ignore_users,
                    smtp_config,
                    smtp_password: smtp_password.clone(),
                    db: db.clone(),
                    allowed_rooms: config.security.common.allowed_rooms.clone(),
                    outbox: outbox.clone(),
                });
            }
            None => {
                warn!(
                    "[smtp] section is present in config but SMTP_PASSWORD env var is not set, \
                     so Matrix→Email reply bridging is DISABLED. \
                     Set SMTP_PASSWORD to enable it."
                );
            }
        }
    } else {
        info!("No [smtp] section in config, Matrix→Email reply bridging disabled");
    }

    inbound(&bot, reply_state).start().await?;

    // Initial sync to populate room state before processing emails (also
    // processes invites received while offline).
    info!("Performing initial Matrix sync (lazy loading)...");
    let t_sync0 = std::time::Instant::now();
    bot.initial_sync().await;
    info!(
        elapsed_ms = t_sync0.elapsed().as_millis(),
        "Initial Matrix sync complete"
    );

    {
        let rooms = bot.client.joined_rooms();
        info!(room_count = rooms.len(), "Joined rooms after initial sync");
        for room in &rooms {
            debug!(
                room_id = %room.room_id(),
                name = ?room.name(),
                "Joined room"
            );
        }
        if rooms.is_empty() {
            warn!(
                "Bot is not in any rooms: emails will be fetched but cannot be posted. \
                 Invite the bot to a Matrix room."
            );
        }
        if !config.security.common.allowed_rooms.is_all() {
            for room in &rooms {
                if !config.security.common.allowed_rooms.allows(room.room_id()) {
                    warn!(
                        room_id = %room.room_id(),
                        name = ?room.name(),
                        "Bot is joined to a room not in allowed_rooms: consider leaving it"
                    );
                }
            }
        }
    }

    // IMAP → parse → post channel
    let (tx, rx) = mpsc::channel::<Fetched>(100);
    debug!("Email processing channel created (capacity=100)");

    let imap_config = config.imap;
    let imap_password = secrets.imap_password;
    let mailing_list_config = config.mailing_list;
    let limits_config = config.limits;
    // An email's date as the house reads it: TZ, else Europe/Berlin (no key of its own).
    let zone = mxbot_common::clock::Zone::or_env(None)?;

    // Background tasks run as long as the bot: if one ends, the process exits and the
    // container is restarted. A loop in rounds that misses its ticks for `within` makes the
    // health check fail.
    let db_imap = db.clone();
    // A round per poll or reconnect (backoff up to 300s); a round may fetch many emails.
    let imap_within =
        Duration::from_secs(3 * (imap_config.effective_poll_interval_secs().max(300) + 600));
    let _imap_handle = supervise_ticking("imap sync", imap_within, |alive| {
        imap_sync::imap_loop(imap_config, imap_password, tx, db_imap, alive)
    });

    outbox.reconcile().await.context("Reading the outbox")?;

    let db_sender = db.clone();
    let bot_sender = bot.clone();
    let limits_sender = limits_config.clone();
    let mailing_list_sender = mailing_list_config.clone();
    let outbox_sender = outbox.clone();
    let _send_handle = supervise(
        "matrix send",
        matrix_send_loop(
            bot_sender,
            rx,
            db_sender,
            outbox_sender,
            mailing_list_sender,
            limits_sender,
        ),
    );

    let db_cleanup = db.clone();
    let _cleanup_handle = supervise("cleanup", cleanup_loop(db_cleanup));

    let db_outbox = db.clone();
    let bot_outbox = bot.clone();
    let limits_outbox = limits_config.clone();
    let outbox_loop_outbox = outbox.clone();
    let _outbox_handle =
        supervise_ticking("matrix outbox", Duration::from_secs(45 * 60), |alive| {
            outbox_loop(
                bot_outbox,
                db_outbox,
                outbox_loop_outbox,
                limits_outbox,
                zone,
                alive,
            )
        });

    let _smtp_retry_handle =
        if let (Some(smtp_cfg), Some(smtp_pw)) = (smtp_config_opt, secrets.smtp_password.clone()) {
            info!("Spawning SMTP retry worker");
            let db_smtp_retry = db.clone();
            let outbox_smtp_retry = outbox.clone();
            Some(supervise_ticking(
                "smtp retry",
                Duration::from_secs(45 * 60),
                |alive| smtp_retry_loop(db_smtp_retry, outbox_smtp_retry, smtp_cfg, smtp_pw, alive),
            ))
        } else {
            debug!("SMTP retry worker not started (no SMTP config or SMTP_PASSWORD)");
            None
        };

    let _delivery_confirmation_handle = if let Some(timeout_secs) = list_confirmation_timeout_secs {
        info!(
            timeout_secs = timeout_secs,
            automatic_retry = false,
            "Spawning mailing-list confirmation monitor"
        );
        let db_confirmation = db.clone();
        let outbox_confirmation = outbox.clone();
        Some(supervise_ticking(
            "delivery confirmation",
            Duration::from_secs(15 * 60),
            |alive| {
                delivery_confirmation_loop(
                    db_confirmation,
                    outbox_confirmation,
                    timeout_secs,
                    alive,
                )
            },
        ))
    } else {
        info!("Mailing-list confirmation notices disabled");
        None
    };

    info!("All background tasks spawned, entering Matrix continuous sync loop");
    bot.run().await
}

fn print_startup_diagnostics(config: &Config, secrets: &Secrets, db_path: &std::path::Path) {
    info!("=== Startup Diagnostics ===");
    info!(
        homeserver = %config.matrix.homeserver,
        user_id = %config.matrix.user_id,
        device_id = %config.matrix.device_id,
        has_recovery_key = config.matrix.recovery_key.is_some(),
        "Matrix"
    );
    info!(
        host = %config.imap.host,
        port = config.imap.port,
        tls_mode = "IMAPS (implicit TLS)",
        username = %config.imap.username,
        mailbox = config.imap.effective_mailbox(),
        poll_interval_secs = config.imap.effective_poll_interval_secs(),
        initial_fetch_limit = config.imap.effective_initial_fetch_limit(),
        skip_initial_history = config.imap.effective_skip_initial_history(),
        imap_password_set = !secrets.imap_password.is_empty(),
        "IMAP"
    );
    match &config.smtp {
        Some(smtp) => {
            let tls_mode = if smtp.require_smtps {
                "SMTPS"
            } else {
                "STARTTLS"
            };
            info!(
                host = %smtp.host,
                port = smtp.port,
                tls_mode = tls_mode,
                username = %smtp.username,
                from_address = %smtp.from_address,
                list_address = %smtp.list_address,
                allow_new_threads_from_matrix = smtp.allow_new_threads_from_matrix,
                smtp_password_set = secrets.smtp_password.is_some(),
                "SMTP"
            );
        }
        None => info!("SMTP: not configured, Matrix→Email bridging disabled"),
    }
    let list_cfg = &config.mailing_list;
    info!(
        list_id = ?list_cfg.list_id,
        sender_domains = ?list_cfg.sender_domains,
        sender_emails = ?list_cfg.sender_emails,
        subject_prefix = ?list_cfg.subject_prefix,
        "Mailing list filters"
    );
    info!(
        db_path = %db_path.display(),
        max_body_bytes = config.limits.effective_max_body_bytes(),
        max_attachment_bytes = config.limits.effective_max_attachment_bytes(),
        max_quote_lines = config.limits.effective_max_quote_lines(),
        "Limits and storage"
    );
    info!("=== End Startup Diagnostics ===");
}

async fn matrix_send_loop(
    bot: Bot,
    mut rx: mpsc::Receiver<Fetched>,
    db: Db,
    outbox: posts::Outbox,
    mailing_list_config: config::MailingListConfig,
    limits: config::LimitsConfig,
) {
    info!("Matrix send loop: ready, waiting for emails");
    while let Some(Fetched { raw, handled }) = rx.recv().await {
        let outcome = handle_email(&bot, &raw, &db, &mailing_list_config, &limits).await;
        if outcome == Handled::Done {
            outbox.wake();
        }
        // The IMAP side waits for this and marks the UID seen only when it is Done.
        let _ = handled.send(outcome);
    }
    warn!("Matrix send loop: channel closed, IMAP sync task may have exited");
}

/// Parses, filters and keeps one fetched email to post (the outbox posts it).
async fn handle_email(
    bot: &Bot,
    raw: &RawEmail,
    db: &Db,
    mailing_list_config: &config::MailingListConfig,
    limits: &config::LimitsConfig,
) -> Handled {
    let uid = raw.uid;
    let mailbox = raw.mailbox.clone();
    debug!(uid = uid, mailbox = %mailbox, bytes = raw.raw.len(), "Matrix send loop: received raw email");

    let mut parsed = match email::parse(raw, limits) {
        Err(e) => {
            warn!(uid = uid, mailbox = %mailbox, error = %e, "Failed to parse email, skipping");
            return Handled::Done;
        }
        Ok(parsed) => parsed,
    };
    debug!(
        uid = uid,
        message_id = %parsed.message_id,
        from = %parsed.from_email,
        "Email parsed"
    );

    let is_list_email = email::is_mailing_list_email(&parsed, mailing_list_config);
    if is_list_email {
        match db
            .confirm_list_delivery(&parsed.message_id, parsed.matrix_event_id.as_deref())
            .await
        {
            Ok(Some(confirmation)) => info!(
                uid = uid,
                message_id = %parsed.message_id,
                matrix_event_id = %confirmation.matrix_event_id,
                previous_status = %confirmation.previous_status,
                matched_by = if parsed.matrix_event_id.as_deref() == Some(confirmation.matrix_event_id.as_str()) {
                    "matrix_event_id"
                } else {
                    "message_id"
                },
                "Mailing-list delivery confirmed"
            ),
            Ok(None) => debug!(
                uid = uid,
                message_id = %parsed.message_id,
                matrix_event_id = ?parsed.matrix_event_id,
                "Mailing-list message did not match an awaiting delivery"
            ),
            Err(e) => warn!(
                uid = uid,
                message_id = %parsed.message_id,
                error = %e,
                "Failed to check mailing-list delivery correlation"
            ),
        }
    }

    // Layer 1 loop guard: X-Bridge-Origin header set by this bridge on send.
    if parsed.bridge_origin.as_deref() == Some("matrix") {
        info!(
            uid = uid,
            message_id = %parsed.message_id,
            "Loop guard (L1): skipping bridge-echo (X-Bridge-Origin: matrix)"
        );
        return Handled::Done;
    }

    // Layer 2 loop guard: check DB for emails we sent (catches header-stripped bounces).
    match db.is_bridge_sent_email(&parsed.message_id).await {
        Ok(true) => {
            info!(
                uid = uid,
                message_id = %parsed.message_id,
                "Loop guard (L2): skipping bridge-echo (found in message_routes as sent)"
            );
            return Handled::Done;
        }
        Err(e) => {
            warn!(
                uid = uid,
                message_id = %parsed.message_id,
                error = %e,
                "DB error on bridge-echo check: proceeding to avoid lost content"
            );
        }
        Ok(false) => {
            debug!(uid = uid, message_id = %parsed.message_id, "Loop guard passed");
        }
    }

    if !is_list_email {
        info!(
            uid = uid,
            message_id = %parsed.message_id,
            from = %parsed.from_email,
            list_id = ?parsed.list_id,
            "Skipping non-list email"
        );
        return Handled::Done;
    }

    debug!(uid = uid, message_id = %parsed.message_id, "Reconstructing email thread");
    email::reconstruct_thread(&mut parsed, db).await;
    debug!(
        uid = uid,
        message_id = %parsed.message_id,
        thread_root = ?parsed.thread_root,
        "Thread reconstruction complete"
    );

    let rooms: Vec<OwnedRoomId> = bot
        .broadcast_rooms()
        .iter()
        .map(|room| room.room_id().to_owned())
        .collect();
    if rooms.is_empty() {
        // Kept, and posted once the bot is in a room.
        warn!(
            uid = uid,
            message_id = %parsed.message_id,
            "No joined room to post the email to (check the bot's invite): kept until there is one"
        );
    }
    match posts::keep(db, &parsed, limits, rooms).await {
        Ok(new) => {
            debug!(uid = uid, message_id = %parsed.message_id, new, "Email kept to post");
            Handled::Done
        }
        Err(e) => {
            // The UID stays unseen: IMAP fetches the email again next cycle.
            error!(
                uid = uid,
                message_id = %parsed.message_id,
                error = %e,
                "Failed to keep the email to post: fetching it again next cycle"
            );
            Handled::Again
        }
    }
}

/// What a round of a retry or monitor loop reports for the status file
/// (`mxbot_common::status`): the worst thing that happened in the round.
#[derive(Debug, PartialEq, Eq)]
enum Round {
    /// Nothing to do.
    Idle,
    Ok,
    Failed(String),
    /// A piece of work dropped for good.
    GaveUp(String),
}

impl Round {
    fn rank(&self) -> u8 {
        match self {
            Round::Idle => 0,
            Round::Ok => 1,
            Round::Failed(_) => 2,
            Round::GaveUp(_) => 3,
        }
    }

    /// `self` or `other`, whichever is worse (the first of two equally bad ones).
    fn and(self, other: Round) -> Round {
        if other.rank() > self.rank() {
            other
        } else {
            self
        }
    }

    fn report(self, alive: &Alive) {
        match self {
            Round::Idle => alive.idle(),
            Round::Ok => alive.ok(),
            Round::Failed(reason) => alive.failed(reason),
            Round::GaveUp(reason) => alive.gave_up(reason),
        }
    }
}

/// A queue's length and the creation time (Unix seconds) of its oldest item into the status
/// file; a failed count leaves the last one.
fn report_queue(name: &str, stats: Result<(u64, Option<i64>)>) {
    match stats {
        Ok((pending, oldest)) => status::queue(name).set_since(
            pending,
            oldest.map(|secs| std::time::UNIX_EPOCH + Duration::from_secs(secs.max(0) as u64)),
        ),
        Err(e) => debug!(queue = name, error = %e, "Could not count the queue for the status file"),
    }
}

/// How often the outbox is looked at without a new email (a row waiting for the homeserver,
/// or for a room).
const OUTBOX_CHECK: Duration = Duration::from_secs(30);

/// Posts what the outbox holds (emails, delivery statuses and notices), for as long as the bot
/// runs:
/// whenever an email was kept, at least every [`OUTBOX_CHECK`].
async fn outbox_loop(
    bot: Bot,
    db: Db,
    outbox: posts::Outbox,
    limits: config::LimitsConfig,
    zone: mxbot_common::clock::Zone,
    alive: Alive,
) {
    info!("Outbox: started");
    alive.expect_every(OUTBOX_CHECK);
    let sender = posts::EmailSender {
        db: db.clone(),
        limits: limits.clone(),
        zone,
    };
    loop {
        alive.tick();
        let rooms = bot
            .broadcast_rooms()
            .iter()
            .map(|room| room.room_id().to_owned())
            .collect();
        if let Err(e) = posts::fan_out(&db, &limits, rooms).await {
            error!(error = %e, "Outbox: could not queue the kept emails");
        }
        let done = match outbox.deliver_with(&bot.client, &sender).await {
            Ok(round) => posts::after_round(&db, &outbox, round).await,
            Err(e) => Err(e),
        };
        match done {
            Ok(done) => outbox_round(&done).report(&alive),
            Err(e) => {
                error!(error = %e, "Outbox: a round failed");
                alive.failed(format!("posting from the outbox: {e:#}"));
            }
        }
        outbox.wait(OUTBOX_CHECK).await;
    }
}

/// A delivery round for the status file: a row given up, one that waits, something sent, or
/// nothing to do.
fn outbox_round(done: &posts::Done) -> Round {
    let mut round = if done.sent > 0 {
        Round::Ok
    } else {
        Round::Idle
    };
    if let Some(reason) = &done.waiting {
        round = round.and(Round::Failed(format!("posting a mail: {reason}")));
    }
    if let Some((key, reason)) = done.gave_up.first() {
        let what = if delivery_status::is_mark(key) {
            "a delivery status not shown"
        } else {
            "a mail not posted"
        };
        round = round.and(Round::GaveUp(format!("{what}, given up: {reason}")));
    }
    round
}

async fn smtp_retry_loop(
    db: Db,
    outbox: posts::Outbox,
    smtp_config: config::SmtpConfig,
    smtp_password: String,
    alive: Alive,
) {
    let tls_mode = if smtp_config.require_smtps {
        "SMTPS"
    } else {
        "STARTTLS"
    };
    info!(
        smtp_host = %smtp_config.host,
        smtp_port = smtp_config.port,
        tls_mode = tls_mode,
        "SMTP retry loop: started"
    );

    // Rounds come at least every 5 minutes (the longest sleep below).
    alive.expect_every(Duration::from_secs(300));
    loop {
        alive.tick();
        report_queue("smtp retry", db.smtp_queue_stats().await);
        debug!("SMTP retry loop: polling queue");
        let items = match db.get_failed_smtp_routes(10).await {
            Ok(v) => v,
            Err(e) => {
                error!(error = %e, "SMTP retry loop: failed to fetch queue");
                alive.failed(format!("reading the SMTP queue: {e:#}"));
                sleep(Duration::from_secs(30)).await;
                continue;
            }
        };
        let mut round = Round::Idle;

        if !items.is_empty() {
            info!(count = items.len(), "SMTP retry loop: processing items");
        } else {
            debug!("SMTP retry loop: queue empty");
        }

        for item in items {
            round = round.and(try_again(&db, &outbox, &smtp_config, &smtp_password, item).await);
        }
        round.report(&alive);

        // Sleep until the next scheduled retry, up to a 5-minute cap.
        let sleep_dur = match db.get_next_smtp_retry_at().await {
            Ok(None) => {
                debug!("SMTP retry loop: nothing queued, sleeping 300s");
                Duration::from_secs(300)
            }
            Ok(Some(ts)) => {
                let now = chrono::Utc::now().timestamp();
                let secs = (ts - now).clamp(1, 300) as u64;
                debug!(
                    next_retry_at = ts,
                    sleep_secs = secs,
                    "SMTP retry loop: sleeping until next retry"
                );
                Duration::from_secs(secs)
            }
            Err(e) => {
                error!(error = %e, "SMTP retry loop: failed to query next retry time, sleeping 300s");
                Duration::from_secs(300)
            }
        };
        sleep(sleep_dur).await;
    }
}

/// One due mail of the retry worker: sent again, and the outcome recorded on its route.
async fn try_again(
    db: &Db,
    outbox: &posts::Outbox,
    smtp_config: &config::SmtpConfig,
    smtp_password: &str,
    item: db::SmtpRetryItem,
) -> Round {
    let tls_mode = if smtp_config.require_smtps {
        "SMTPS"
    } else {
        "STARTTLS"
    };
    let reply: smtp_send::SmtpReply = match serde_json::from_str(&item.smtp_payload) {
        Ok(r) => r,
        Err(e) => {
            error!(
                matrix_event_id = %item.matrix_event_id,
                error = %e,
                "SMTP retry loop: corrupt payload, parking with max retry_at to stop blocking queue"
            );
            db.mark_route_failed(&item.matrix_event_id, i64::MAX)
                .await
                .ok();
            return Round::GaveUp("a corrupt SMTP payload parked".into());
        }
    };

    // The next try is written down before the mail leaves. A send whose outcome cannot be
    // recorded afterwards (a full disk, a read-only volume) is then not due again a second
    // later, and while the database takes no write at all, no mail is sent: the same mail went
    // to the list once a second otherwise.
    let backoff_secs = (60u64 * (1u64 << (item.attempts as u32).min(10))).min(3600);
    let next_retry_at = chrono::Utc::now().timestamp() + backoff_secs as i64;
    match db
        .claim_smtp_retry(&item.matrix_event_id, next_retry_at)
        .await
    {
        Ok(true) => {}
        Ok(false) => return Round::Idle,
        Err(e) => {
            error!(
                matrix_event_id = %item.matrix_event_id,
                error = %e,
                "SMTP retry loop: the try could not be written down, nothing sent"
            );
            return Round::Failed(format!("recording a retry before sending it: {e:#}"));
        }
    }

    info!(
        matrix_event_id = %item.matrix_event_id,
        our_message_id = %reply.our_message_id,
        attempt = item.attempts + 1,
        max_attempts = 10,
        smtp_host = %smtp_config.host,
        tls_mode = tls_mode,
        "SMTP retry loop: attempting delivery"
    );
    let t = std::time::Instant::now();
    match smtp_send::send_reply(smtp_config, smtp_password, &reply).await {
        Ok(()) => {
            info!(
                matrix_event_id = %item.matrix_event_id,
                our_message_id = %reply.our_message_id,
                attempt = item.attempts + 1,
                elapsed_ms = t.elapsed().as_millis(),
                "SMTP retry loop: relay accepted message"
            );
            if let Err(e) = db.mark_route_smtp_accepted(&item.matrix_event_id).await {
                // sent, and still waiting in the database: tried again at `next_retry_at`
                error!(
                    matrix_event_id = %item.matrix_event_id,
                    error = %e,
                    "SMTP retry loop: the accepted mail could not be recorded"
                );
                return Round::Failed(format!("recording an accepted mail: {e:#}"));
            }
            // its delivery status, when shown on the message
            outbox.wake();
            Round::Ok
        }
        Err(e) => {
            warn!(
                matrix_event_id = %item.matrix_event_id,
                our_message_id = %reply.our_message_id,
                attempt = item.attempts + 1,
                max_attempts = 10,
                backoff_secs = backoff_secs,
                elapsed_ms = t.elapsed().as_millis(),
                error = %e,
                error_chain = ?e,
                "SMTP retry loop: delivery failed, backoff {}s", backoff_secs
            );
            record_failure(
                db,
                outbox,
                &item.matrix_event_id,
                next_retry_at,
                &smtp_send::failure_of(&e),
            )
            .await;
            Round::Failed(format!("sending a reply by SMTP: {e:#}"))
        }
    }
}

/// Record that the mail of the reply `matrix_event_id` failed (`failure`): tried again at
/// `next_retry_at`, or, refused for good or out of tries, not sent, and its writer told
/// (the outbox woken for that).
pub(crate) async fn record_failure(
    db: &Db,
    outbox: &posts::Outbox,
    matrix_event_id: &str,
    next_retry_at: i64,
    failure: &smtp_send::SmtpFailure,
) {
    match db
        .record_smtp_failure(matrix_event_id, next_retry_at, failure)
        .await
    {
        Ok(db::AfterFailure::NotSent) => {
            warn!(
                matrix_event_id = %matrix_event_id,
                refused = failure.permanent,
                "Mail not sent, given up: its writer is told"
            );
            outbox.wake();
        }
        Ok(db::AfterFailure::Retried) => {
            debug!(matrix_event_id = %matrix_event_id, "Route state: FAILED (scheduled for retry)")
        }
        Ok(db::AfterFailure::Untouched) => {}
        Err(e) => {
            warn!(matrix_event_id = %matrix_event_id, error = %e, "Failed to mark route FAILED")
        }
    }
}

/// The notice that a mail the list never sent back went out unconfirmed (queued once per
/// event, [`Db::queue_unconfirmed_notices`]).
fn delivery_notice(matrix_event_id: &str, minutes: u64) -> Message {
    Message::plain(format!(
        "⚠️ Email delivery unconfirmed\n\n📤 The mail server accepted the message for event {}.\n📭 But no copy came back from the mailing list within {} minutes.\n🔁 I did not resend it.",
        matrix_event_id, minutes
    ))
}

/// Every minute: a delivery notice into the outbox for each reply the list did not send back
/// in time (cancelled there when its copy still comes before it went out).
async fn delivery_confirmation_loop(
    db: Db,
    outbox: posts::Outbox,
    timeout_secs: u64,
    alive: Alive,
) {
    // An idle round every minute; a failed one waits for the next, as a good one does.
    let report = alive.clone();
    Every::new("delivery confirmation", Duration::from_secs(60))
        .run(Some(alive), move || {
            let (db, outbox, alive) = (db.clone(), outbox.clone(), report.clone());
            async move {
                confirm_deliveries(&db, &outbox, timeout_secs, &alive).await;
                Outcome::Done
            }
        })
        .await
}

/// One round of [`delivery_confirmation_loop`].
async fn confirm_deliveries(db: &Db, outbox: &posts::Outbox, timeout_secs: u64, alive: &Alive) {
    let minutes = timeout_secs.div_ceil(60);
    match db
        .queue_unconfirmed_notices(timeout_secs as i64, move |event| {
            delivery_notice(event, minutes)
        })
        .await
    {
        Ok((queued, broken)) => {
            for event in &broken {
                error!(
                    matrix_event_id = %event,
                    "Invalid room ID for delivery notice: parking notice"
                );
            }
            if queued > 0 {
                info!(
                    queued,
                    timeout_secs = timeout_secs,
                    "Mailing-list delivery remains unconfirmed: notice queued; no resend scheduled"
                );
                outbox.wake();
            }
            match (queued, broken.is_empty()) {
                (_, false) => alive.gave_up("a delivery notice with an invalid room ID parked"),
                (0, true) => alive.idle(),
                _ => alive.ok(),
            }
        }
        Err(e) => {
            error!(error = %e, "Delivery confirmation monitor failed to queue notices");
            alive.failed(format!("queuing delivery notices: {e:#}"));
        }
    }
}

/// Once a day, the first at the start: thread mappings older than 90 days go.
async fn cleanup_loop(db: Db) {
    info!("Cleanup loop: started (interval: 24h)");
    Every::new("cleanup", Duration::from_secs(24 * 60 * 60))
        .run(None, move || {
            let db = db.clone();
            async move {
                debug!("Cleanup loop: removing thread mappings older than 90 days");
                let cutoff_secs = 90 * 24 * 60 * 60;
                match db.cleanup_old_threads(cutoff_secs).await {
                    Ok(n) if n > 0 => {
                        info!(deleted = n, "Cleanup loop: removed old thread mappings")
                    }
                    Ok(_) => debug!("Cleanup loop: no old thread mappings to remove"),
                    Err(e) => error!(error = %e, "Cleanup loop: thread cleanup failed"),
                }
                Outcome::Done
            }
        })
        .await
}

/// What the bot receives (the admin console runs in the pipeline): a message in a room of
/// `allowed_rooms` that is no admin's direct chat may be a reply to bridge to email.
fn inbound(bot: &Bot, reply_state: Option<matrix_reply::ReplyState>) -> InboundBuilder {
    let builder = bot.inbound().console(false);
    let Some(state) = reply_state else {
        return builder;
    };
    let (admin, allowed) = (bot.admin.clone(), state.allowed_rooms.clone());
    builder
        .rooms(Rooms::check(move |event: Event| {
            let (admin, allowed) = (admin.clone(), allowed.clone());
            async move {
                if admin.is_admin_dm(&event.room) {
                    return false;
                }
                if !allowed.allows(event.room.room_id()) {
                    warn!(
                        event_id = %event.event_id,
                        room_id = %event.room.room_id(),
                        sender = %event.sender,
                        "Skip: room not in allowed_rooms"
                    );
                    return false;
                }
                true
            }
        }))
        .on_message(move |event: Event, _: Said| {
            let state = state.clone();
            async move {
                if let Some(ev) = event.message_event() {
                    matrix_reply::handle_possible_reply(state, event.room, ev).await;
                }
            }
        })
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_round_reports_its_worst_outcome() {
        use super::Round;
        assert_eq!(Round::Idle.and(Round::Ok), Round::Ok);
        assert_eq!(
            Round::Ok.and(Round::Failed("a".into())).and(Round::Ok),
            Round::Failed("a".into())
        );
        assert_eq!(
            Round::Failed("a".into()).and(Round::Failed("b".into())),
            Round::Failed("a".into()),
            "the first of two failures"
        );
        assert_eq!(
            Round::Failed("a".into()).and(Round::GaveUp("dropped".into())),
            Round::GaveUp("dropped".into())
        );
        assert_eq!(Round::Idle.and(Round::Idle), Round::Idle);
    }

    use super::*;

    fn parsed_email() -> email::ParsedEmail {
        let raw = RawEmail {
            uid: 5,
            mailbox: "INBOX".to_owned(),
            raw: b"From: a@example.com\r\nSubject: Hi\r\nMessage-ID: <m5@example.com>\r\n\r\nBody"
                .to_vec(),
        };
        email::parse(&raw, &config::LimitsConfig::default()).unwrap()
    }

    #[tokio::test]
    async fn an_email_is_done_once_it_is_kept_to_post_also_without_a_room() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path().join("email-bot.sqlite3")).unwrap();
        let limits = config::LimitsConfig::default();
        assert!(posts::keep(&db, &parsed_email(), &limits, Vec::new())
            .await
            .unwrap());
        // fetched again (a restart before the UID was marked seen): kept once
        assert!(!posts::keep(&db, &parsed_email(), &limits, Vec::new())
            .await
            .unwrap());
        let kept: i64 = db
            .with(|c| Ok(c.query_row("SELECT COUNT(*) FROM email_posts", [], |r| r.get(0))?))
            .unwrap();
        assert_eq!(kept, 1);
    }

    #[tokio::test]
    async fn an_email_that_cannot_be_kept_is_fetched_again() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path().join("email-bot.sqlite3")).unwrap();
        db.with(|c| Ok(c.execute_batch("DROP TABLE email_posts")?))
            .unwrap();
        assert!(posts::keep(
            &db,
            &parsed_email(),
            &config::LimitsConfig::default(),
            Vec::new()
        )
        .await
        .is_err());
    }

    #[test]
    fn what_a_delivery_notice_sends() {
        let message = delivery_notice("$ev:example.org", 30);
        assert_eq!(
            message.to_json(None),
            serde_json::json!({"msgtype": "m.text", "body": "⚠️ Email delivery unconfirmed\n\n📤 The mail server accepted the message for event $ev:example.org.\n📭 But no copy came back from the mailing list within 30 minutes.\n🔁 I did not resend it.", "m.mentions": {}})
        );
    }

    /// A thread mapping older than 90 days for each message ID of `ids`.
    fn old_threads(db: &Db, ids: &[&str]) {
        let long_ago = chrono::Utc::now().timestamp() - 91 * 24 * 60 * 60;
        for id in ids {
            db.with(|c| {
                Ok(c.execute(
                    "INSERT INTO thread_map (message_id, matrix_event_id, thread_root_id, mailbox, created_at) VALUES (?1, '$e', '$r', 'INBOX', ?2)",
                    rusqlite::params![id, long_ago],
                )?)
            })
            .unwrap();
        }
    }

    fn threads(db: &Db) -> i64 {
        db.with(|c| Ok(c.query_row("SELECT COUNT(*) FROM thread_map", [], |r| r.get(0))?))
            .unwrap()
    }

    /// The cleanup runs once at the start, then a day later (not before).
    #[tokio::test]
    async fn the_cleanup_runs_at_the_start_and_then_once_a_day() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path().join("email-bot.sqlite3")).unwrap();
        old_threads(&db, &["<a@example.com>"]);
        let task = tokio::spawn(cleanup_loop(db.clone()));
        for _ in 0..100 {
            if threads(&db) == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(threads(&db), 0, "at the start");
        old_threads(&db, &["<b@example.com>"]);
        tokio::time::sleep(Duration::from_millis(300)).await;
        task.abort();
        assert_eq!(threads(&db), 1, "not again before a day");
    }

    /// The delivery confirmation looks once at the start, reports it, expects a round a
    /// minute, and does not look again before then.
    #[tokio::test]
    async fn the_delivery_confirmation_looks_at_the_start_and_then_every_minute() {
        use mxbot_common::supervise::{report, snapshot};
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path().join("email-bot.sqlite3")).unwrap();
        let outbox = posts::outbox(&db);
        let name = "delivery confirmation under test";
        let task = tokio::spawn(delivery_confirmation_loop(db, outbox, 1800, report(name)));
        let status = || snapshot().into_iter().find(|t| t.name == name).unwrap();
        for _ in 0..100 {
            if status().idle_total > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        task.abort();
        let t = status();
        assert_eq!((t.idle_total, t.ok_total, t.failed_total), (1, 0, 0));
        assert_eq!(t.expected, Some(Duration::from_secs(60)));
        assert_eq!(t.next_due, None);
    }
}
