-- Emails to post, next to the outbox (mxbot_outbox, migration 1): one row per email, its
-- outbox rows (text and attachments, per room) in the group `dedup_key`. The parsed email
-- stays until all of it went out; Message-ID and thread stay for the threads of later ones.
CREATE TABLE email_posts (
    dedup_key   TEXT PRIMARY KEY,
    message_id  TEXT NOT NULL,
    -- Message-ID of the first email of its thread, if it answers one
    thread_root TEXT,
    mailbox     TEXT NOT NULL,
    subject     TEXT NOT NULL,
    -- the parsed email (JSON), until all of it went out
    payload     TEXT,
    -- taken over from the retry queue below: its tries, when the next was due, and its
    -- transaction IDs (made from the email, the room and the part, as that queue made them)
    legacy      INTEGER NOT NULL DEFAULT 0,
    attempts    INTEGER NOT NULL DEFAULT 0,
    next_try_at INTEGER,
    -- when its outbox rows were made (NULL: not yet, no room to post to then)
    queued_at   INTEGER,
    created_at  INTEGER NOT NULL
);
CREATE INDEX email_posts_message ON email_posts (message_id);
CREATE INDEX email_posts_unqueued ON email_posts (queued_at);
-- the post of an email in a room, by its event (the thread of a later one)
CREATE INDEX mxbot_outbox_event ON mxbot_outbox (event_id);

-- The retry queue's emails move here; their outbox rows are made at the next start, once the
-- bot knows its rooms. Ten tries were the end there: those are not taken. The queue itself
-- stays as it is (an older image would post from it again, with the same transaction IDs).
INSERT INTO email_posts (dedup_key, message_id, thread_root, mailbox, subject, payload, legacy,
        attempts, next_try_at, created_at)
    SELECT 'retry-' || id,
           coalesce(json_extract(payload, '$.message_id'), ''),
           json_extract(payload, '$.thread_root'),
           coalesce(json_extract(payload, '$.mailbox'), ''),
           coalesce(json_extract(payload, '$.subject'), ''),
           payload, 1, attempts, next_retry_at, created_at
    FROM retry_queue
    WHERE attempts < 10 AND json_valid(payload)
    ORDER BY id;
