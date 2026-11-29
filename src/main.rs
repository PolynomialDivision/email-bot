use std::time::Duration;

use anyhow::{Context, Result};
use mxbot_common::{
    admin::Dispatch,
    format::Message,
    matrix_sdk::{
        deserialized_responses::EncryptionInfo,
        ruma::{events::room::message::OriginalSyncRoomMessageEvent, OwnedRoomId},
        Client, Room, RoomState,
    },
    send::SendKey,
    status,
    supervise::{supervise, supervise_ticking, Alive},
    Bot,
};
use tokio::{fs, sync::mpsc, time::sleep};
use tracing::{debug, error, info, warn};

mod config;
mod db;
#[cfg(test)]
mod delivery_tests;
mod email;
mod format;
mod html_clean;
mod imap_sync;
mod matrix_post;
mod matrix_reply;
mod smtp_send;

use config::{parse_allowed_repliers, Config, Secrets};
use db::Db;
use email::{ParsedEmail, RawEmail};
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
            "PANIC: the bot ends (panic = \"abort\") and Docker restarts it. Set RUST_BACKTRACE=1 for stack trace"
        );
    }));
}

#[tokio::main]
async fn main() -> Result<()> {
    // Env-filter subscriber: RUST_LOG controls verbosity.
    // Examples:
    //   RUST_LOG=info: default, recommended for production
    //   RUST_LOG=debug: verbose, includes all internal state
    //   RUST_LOG=email_bot=debug,warn: debug this crate, quiet external crates
    //   RUST_LOG=email_bot=debug,matrix_sdk=info,warn
    // RUST_LOG overrides the default (email_bot=info, SDK at warn), e.g.
    //   RUST_LOG=email_bot=debug,warn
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
    let db = Db::open(&db_path).context("Opening SQLite database")?;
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
                    allowed_replier_count = allowed_repliers.len(),
                    "Matrix→Email reply bridging: enabled"
                );
                if allowed_repliers.is_empty() {
                    info!(
                        "All room members may send email replies (no allowed_repliers restriction)"
                    );
                }
                reply_state = Some(matrix_reply::ReplyState {
                    bot_user_id: bot.user_id.clone(),
                    allowed_repliers,
                    smtp_config,
                    smtp_password: smtp_password.clone(),
                    db: db.clone(),
                    allowed_rooms: config.security.common.allowed_rooms.clone(),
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

    // Room messages: admin console first; everything else outside admin
    // direct chats may be a reply to bridge to email.
    bot.client.add_event_handler({
        let bot = bot.clone();
        move |ev: OriginalSyncRoomMessageEvent, room: Room, encryption: Option<EncryptionInfo>| {
            let bot = bot.clone();
            let reply_state = reply_state.clone();
            async move {
                if room.state() == RoomState::Joined
                    && bot.admin.handle(&room, &ev, encryption.as_ref()).await == Dispatch::Handled
                {
                    return;
                }
                if bot.admin.is_admin_dm(&room) {
                    return;
                }
                if let Some(state) = reply_state {
                    matrix_reply::handle_possible_reply(state, room, ev).await;
                }
            }
        }
    });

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

    let db_sender = db.clone();
    let bot_sender = bot.clone();
    let limits_sender = limits_config.clone();
    let mailing_list_sender = mailing_list_config.clone();
    let _send_handle = supervise(
        "matrix send",
        matrix_send_loop(
            bot_sender,
            rx,
            db_sender,
            mailing_list_sender,
            limits_sender,
        ),
    );

    let db_cleanup = db.clone();
    let _cleanup_handle = supervise("cleanup", cleanup_loop(db_cleanup));

    let db_retry = db.clone();
    let bot_retry = bot.clone();
    let limits_retry = limits_config.clone();
    let _retry_handle = supervise_ticking("email retry", Duration::from_secs(45 * 60), |alive| {
        retry_loop(bot_retry, db_retry, limits_retry, alive)
    });

    let _smtp_retry_handle =
        if let (Some(smtp_cfg), Some(smtp_pw)) = (smtp_config_opt, secrets.smtp_password.clone()) {
            info!("Spawning SMTP retry worker");
            let db_smtp_retry = db.clone();
            Some(supervise_ticking(
                "smtp retry",
                Duration::from_secs(45 * 60),
                |alive| smtp_retry_loop(db_smtp_retry, smtp_cfg, smtp_pw, alive),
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
        let client_confirmation = bot.client.clone();
        Some(supervise_ticking(
            "delivery confirmation",
            Duration::from_secs(15 * 60),
            |alive| {
                delivery_confirmation_loop(
                    client_confirmation,
                    db_confirmation,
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
    mailing_list_config: config::MailingListConfig,
    limits: config::LimitsConfig,
) {
    info!("Matrix send loop: ready, waiting for emails");
    while let Some(Fetched { raw, handled }) = rx.recv().await {
        let outcome = handle_email(&bot, &raw, &db, &mailing_list_config, &limits).await;
        // The IMAP side waits for this and marks the UID seen only when it is Done.
        let _ = handled.send(outcome);
    }
    warn!("Matrix send loop: channel closed, IMAP sync task may have exited");
}

/// Parses, filters and posts one fetched email (or queues it for a retry).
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
        subject = %parsed.subject,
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

    let t_post = std::time::Instant::now();
    if let Err(e) = matrix_post::post_email(bot, &parsed, db, limits).await {
        warn!(
            uid = uid,
            message_id = %parsed.message_id,
            error = %e,
            error_chain = ?e,
            "Failed to post email to Matrix: adding to retry queue"
        );
        return queue_for_retry(db, &parsed).await;
    }
    debug!(
        uid = uid,
        message_id = %parsed.message_id,
        elapsed_ms = t_post.elapsed().as_millis(),
        "Email posted to Matrix"
    );
    Handled::Done
}

/// Puts an email that could not be posted into the retry queue. `Again` when that fails
/// too: the UID then stays unseen and IMAP fetches the email again next cycle.
async fn queue_for_retry(db: &Db, parsed: &ParsedEmail) -> Handled {
    let uid = parsed.uid;
    match serde_json::to_string(parsed) {
        Ok(payload) => match db.push_retry(&payload).await {
            Err(db_err) => {
                error!(
                    uid = uid,
                    message_id = %parsed.message_id,
                    error = %db_err,
                    "Failed to push to retry queue: fetching the email again next cycle"
                );
                Handled::Again
            }
            Ok(()) => {
                debug!(uid = uid, message_id = %parsed.message_id, "Email added to retry queue");
                Handled::Done
            }
        },
        Err(e) => {
            // Would fail the same way next time: fetching it again does not help.
            error!(
                uid = uid,
                message_id = %parsed.message_id,
                error = %e,
                "Failed to serialize email for retry: email lost"
            );
            Handled::Done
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

const RETRY_POLL: Duration = Duration::from_secs(300);

async fn retry_loop(bot: Bot, db: Db, limits: config::LimitsConfig, alive: Alive) {
    info!("Email retry loop: started (poll interval: 300s)");
    alive.expect_every(RETRY_POLL);
    loop {
        report_queue("email retry", db.retry_queue_stats().await);
        sleep(RETRY_POLL).await;
        alive.tick();
        debug!("Email retry loop: polling queue");

        let mut round = Round::Idle;
        match db.pop_retry(10).await {
            Err(e) => {
                error!(error = %e, "Email retry loop: failed to poll retry queue");
                alive.failed(format!("polling the retry queue: {e:#}"));
                continue;
            }
            Ok(items) => {
                if items.is_empty() {
                    debug!("Email retry loop: queue empty");
                    alive.idle();
                    continue;
                }
                info!(count = items.len(), "Email retry loop: processing items");
                for (id, payload, attempts) in items {
                    let parsed: ParsedEmail = match serde_json::from_str(&payload) {
                        Ok(p) => p,
                        Err(e) => {
                            error!(
                                retry_id = id,
                                error = %e,
                                "Email retry loop: corrupt payload, discarding"
                            );
                            db.ack_retry(id).await.ok();
                            round = round
                                .and(Round::GaveUp("a corrupt retry payload discarded".into()));
                            continue;
                        }
                    };

                    if attempts >= 10 {
                        warn!(
                            retry_id = id,
                            message_id = %parsed.message_id,
                            attempts = attempts,
                            "Email retry loop: max attempts reached, dropping"
                        );
                        db.ack_retry(id).await.ok();
                        round = round.and(Round::GaveUp("a mail dropped after 10 attempts".into()));
                        continue;
                    }

                    info!(
                        retry_id = id,
                        message_id = %parsed.message_id,
                        attempt = attempts + 1,
                        max_attempts = 10,
                        "Email retry loop: retrying post"
                    );
                    let t = std::time::Instant::now();
                    match matrix_post::post_email(&bot, &parsed, &db, &limits).await {
                        Ok(()) => {
                            info!(
                                retry_id = id,
                                message_id = %parsed.message_id,
                                attempt = attempts + 1,
                                elapsed_ms = t.elapsed().as_millis(),
                                "Email retry loop: retry succeeded"
                            );
                            db.ack_retry(id).await.ok();
                            round = round.and(Round::Ok);
                        }
                        Err(e) => {
                            let backoff_secs = (60u64 * (1u64 << attempts.min(10))).min(3600);
                            let next_retry_at =
                                chrono::Utc::now().timestamp() + backoff_secs as i64;
                            warn!(
                                retry_id = id,
                                message_id = %parsed.message_id,
                                attempt = attempts + 1,
                                max_attempts = 10,
                                backoff_secs = backoff_secs,
                                error = %e,
                                error_chain = ?e,
                                "Email retry loop: retry failed, backoff {}s", backoff_secs
                            );
                            db.fail_retry(id, next_retry_at).await.ok();
                            round = round.and(Round::Failed(format!("posting a mail: {e:#}")));
                        }
                    }
                }
            }
        }
        round.report(&alive);
    }
}

async fn smtp_retry_loop(
    db: Db,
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
                    round = round.and(Round::GaveUp("a corrupt SMTP payload parked".into()));
                    continue;
                }
            };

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
            match smtp_send::send_reply(&smtp_config, &smtp_password, &reply).await {
                Ok(()) => {
                    info!(
                        matrix_event_id = %item.matrix_event_id,
                        our_message_id = %reply.our_message_id,
                        attempt = item.attempts + 1,
                        elapsed_ms = t.elapsed().as_millis(),
                        "SMTP retry loop: relay accepted message"
                    );
                    db.mark_route_smtp_accepted(&item.matrix_event_id)
                        .await
                        .ok();
                    round = round.and(Round::Ok);
                }
                Err(e) => {
                    let backoff_secs = (60u64 * (1u64 << (item.attempts as u32).min(10))).min(3600);
                    let next_retry_at = chrono::Utc::now().timestamp() + backoff_secs as i64;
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
                    db.mark_route_failed(&item.matrix_event_id, next_retry_at)
                        .await
                        .ok();
                    round = round.and(Round::Failed(format!("sending a reply by SMTP: {e:#}")));
                }
            }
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

/// The notice that a mail the list never sent back went out unconfirmed, and its
/// transaction ID (one per event: a repeat after a restart posts no second notice).
fn delivery_notice(matrix_event_id: &str, minutes: u64) -> (Message, SendKey) {
    let message = Message::plain(format!(
        "⚠️ Email delivery unconfirmed\n\n📤 The mail server accepted the message for event {}.\n📭 But no copy came back from the mailing list within {} minutes.\n🔁 I did not resend it.",
        matrix_event_id, minutes
    ));
    let key = SendKey::stored(format!("email-delivery-unconfirmed:{matrix_event_id}"));
    (message, key)
}

async fn delivery_confirmation_loop(client: Client, db: Db, timeout_secs: u64, alive: Alive) {
    const NOTICE_LEASE_SECS: i64 = 300;
    // An idle round every minute.
    alive.expect_every(Duration::from_secs(60));
    loop {
        alive.tick();
        match db
            .claim_unconfirmed_delivery(timeout_secs as i64, NOTICE_LEASE_SECS)
            .await
        {
            Ok(Some(notice)) => {
                info!(
                    matrix_event_id = %notice.matrix_event_id,
                    room_id = %notice.room_id,
                    timeout_secs = timeout_secs,
                    "Mailing-list delivery remains unconfirmed: notice claimed"
                );

                match db.delivery_notice_is_active(&notice.matrix_event_id).await {
                    Ok(false) => {
                        info!(
                            matrix_event_id = %notice.matrix_event_id,
                            "Delivery was confirmed after notice scheduling: suppressing notice"
                        );
                        alive.ok();
                        continue;
                    }
                    Err(e) => {
                        warn!(
                            matrix_event_id = %notice.matrix_event_id,
                            error = %e,
                            "Could not re-check delivery state: releasing notice claim"
                        );
                        alive.failed(format!("re-checking a delivery: {e:#}"));
                        db.release_delivery_notice(&notice.matrix_event_id)
                            .await
                            .ok();
                        sleep(Duration::from_secs(60)).await;
                        continue;
                    }
                    Ok(true) => {}
                }

                let room_id = match notice.room_id.parse::<OwnedRoomId>() {
                    Ok(room_id) => room_id,
                    Err(e) => {
                        error!(
                            matrix_event_id = %notice.matrix_event_id,
                            room_id = %notice.room_id,
                            error = %e,
                            "Invalid room ID for delivery notice: parking notice"
                        );
                        alive.gave_up("a delivery notice with an invalid room ID parked");
                        db.mark_delivery_notice_sent(&notice.matrix_event_id)
                            .await
                            .ok();
                        continue;
                    }
                };
                let Some(room) = client.get_room(&room_id) else {
                    warn!(
                        matrix_event_id = %notice.matrix_event_id,
                        room_id = %room_id,
                        "Room unavailable for delivery notice: releasing claim"
                    );
                    alive.failed("the room of a delivery notice is unavailable");
                    db.release_delivery_notice(&notice.matrix_event_id)
                        .await
                        .ok();
                    sleep(Duration::from_secs(60)).await;
                    continue;
                };

                let minutes = timeout_secs.div_ceil(60);
                let (message, key) = delivery_notice(&notice.matrix_event_id, minutes);
                match mxbot_common::send::post(&room, &message, &key).await {
                    Ok(_) => {
                        info!(
                            matrix_event_id = %notice.matrix_event_id,
                            room_id = %room_id,
                            "Final delivery-unconfirmed notice posted; no resend scheduled"
                        );
                        if let Err(e) = db.mark_delivery_notice_sent(&notice.matrix_event_id).await
                        {
                            alive.failed(format!("recording a delivery notice: {e:#}"));
                            warn!(
                                matrix_event_id = %notice.matrix_event_id,
                                error = %e,
                                "Failed to persist delivery notice completion"
                            );
                        } else {
                            alive.ok();
                        }
                    }
                    Err(e) => {
                        warn!(
                            matrix_event_id = %notice.matrix_event_id,
                            room_id = %room_id,
                            error = %e,
                            "Failed to post delivery-unconfirmed notice: releasing claim"
                        );
                        alive.failed(format!("posting a delivery notice: {e:#}"));
                        db.release_delivery_notice(&notice.matrix_event_id)
                            .await
                            .ok();
                    }
                }
            }
            Ok(None) => {
                alive.idle();
                sleep(Duration::from_secs(60)).await;
            }
            Err(e) => {
                error!(error = %e, "Delivery confirmation monitor failed to claim work");
                alive.failed(format!("claiming delivery work: {e:#}"));
                sleep(Duration::from_secs(60)).await;
            }
        }
    }
}

async fn cleanup_loop(db: Db) {
    info!("Cleanup loop: started (interval: 24h)");
    let mut interval = tokio::time::interval(Duration::from_secs(24 * 60 * 60));
    loop {
        interval.tick().await;
        debug!("Cleanup loop: removing thread mappings older than 90 days");
        let cutoff_secs = 90 * 24 * 60 * 60;
        match db.cleanup_old_threads(cutoff_secs).await {
            Ok(n) if n > 0 => info!(deleted = n, "Cleanup loop: removed old thread mappings"),
            Ok(_) => debug!("Cleanup loop: no old thread mappings to remove"),
            Err(e) => error!(error = %e, "Cleanup loop: thread cleanup failed"),
        }
    }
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

    fn parsed_email() -> ParsedEmail {
        let raw = RawEmail {
            uid: 5,
            mailbox: "INBOX".to_owned(),
            raw: b"From: a@example.com\r\nSubject: Hi\r\nMessage-ID: <m5@example.com>\r\n\r\nBody"
                .to_vec(),
        };
        email::parse(&raw, &config::LimitsConfig::default()).unwrap()
    }

    #[tokio::test]
    async fn failed_post_is_done_once_it_is_in_the_retry_queue() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path().join("email-bot.sqlite3")).unwrap();
        assert_eq!(queue_for_retry(&db, &parsed_email()).await, Handled::Done);
        assert_eq!(db.retry_queue_len(), 1);
    }

    #[tokio::test]
    async fn failed_post_that_cannot_be_queued_is_fetched_again() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path().join("email-bot.sqlite3")).unwrap();
        db.break_retry_queue();
        assert_eq!(queue_for_retry(&db, &parsed_email()).await, Handled::Again);
    }

    #[test]
    fn what_a_delivery_notice_sends() {
        let (message, key) = delivery_notice("$ev:example.org", 30);
        assert_eq!(
            message.to_json(None),
            serde_json::json!({"msgtype": "m.text", "body": "⚠️ Email delivery unconfirmed\n\n📤 The mail server accepted the message for event $ev:example.org.\n📭 But no copy came back from the mailing list within 30 minutes.\n🔁 I did not resend it.", "m.mentions": {}})
        );
        let room = mxbot_common::matrix_sdk::ruma::room_id!("!any:example.org");
        assert_eq!(
            key.txn_in(room).as_str(),
            "email-delivery-unconfirmed:$ev:example.org"
        );
    }
}
