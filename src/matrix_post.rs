//! What an email says in a room: its message, its files, and the transaction IDs the retry
//! queue sent them with. Sending is the outbox's ([`crate::posts`]).

#[cfg(test)]
use mxbot_common::matrix_sdk::ruma::events::room::MediaSource;
use mxbot_common::matrix_sdk::ruma::{OwnedEventId, OwnedTransactionId};
use mxbot_common::{format::Message, media};
use sha2::{Digest, Sha256};

use crate::email::Attachment;

/// The message of one email (`plain` and `html` from [`format_email`], which escapes what
/// the email says), in the thread of `root` (the thread's first email) when it answers one.
/// It notifies nobody.
pub fn post_message(plain: String, html: String, root: Option<OwnedEventId>) -> Message {
    let message = Message::html(plain, html);
    match root {
        Some(root) => message.thread_reply(&root, &root),
        None => message,
    }
}

/// The same email (Message-ID and text) gets the same base: its dedup key
/// ([`crate::posts`]), and the transaction IDs of the retry queue it replaced. The text is part
/// of it so two different emails with one generated ID (`uid-N`) never collide.
pub fn post_transaction_base(message_id: &str, plain: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(message_id.as_bytes());
    hash.update([0]);
    hash.update(plain.as_bytes());
    hash.finalize()[..16]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// One transaction ID per email, room and part (`post`, `attachment-N`): the retry queue's,
/// kept for the emails taken over from it ([`crate::posts`]).
pub fn transaction_id(base: &str, room_id: &str, part: &str) -> OwnedTransactionId {
    format!("email-{base}-{room_id}-{part}").into()
}

/// The file of an email's attachment: an image as `m.image`, anything else as `m.file`, with
/// its MIME type and size; the file name as body.
pub fn file_of(attachment: &Attachment, mime: mime::Mime) -> media::Attachment {
    media::Attachment::new(attachment.filename.clone(), mime, attachment.data.clone())
}

/// The mxc URI of an upload, plain or encrypted.
#[cfg(test)]
fn media_uri(source: &MediaSource) -> &str {
    match source {
        MediaSource::Plain(uri) => uri.as_str(),
        MediaSource::Encrypted(file) => file.url.as_str(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::config::LimitsConfig;
    use crate::email::ParsedEmail;
    use crate::format::format_email;

    #[test]
    fn transaction_ids_are_stable_per_email_room_and_part() {
        let base = post_transaction_base("abc@example.org", "📧 Hello");
        assert_eq!(base, post_transaction_base("abc@example.org", "📧 Hello"));
        assert_eq!(base.len(), 32);
        // a generated Message-ID shared by two different emails
        assert_ne!(
            post_transaction_base("uid-5", "📧 One"),
            post_transaction_base("uid-5", "📧 Two")
        );
        let room = "!room:example.org";
        assert_eq!(
            transaction_id(&base, room, "post"),
            transaction_id(&base, room, "post")
        );
        assert_ne!(
            transaction_id(&base, room, "post"),
            transaction_id(&base, "!other:example.org", "post")
        );
        assert_ne!(
            transaction_id(&base, room, "post"),
            transaction_id(&base, room, "attachment-0")
        );
    }

    fn content_json(attachment: &Attachment, source: MediaSource) -> serde_json::Value {
        let mime = attachment
            .content_type
            .parse()
            .unwrap_or(mime::APPLICATION_OCTET_STREAM);
        Message::file(Arc::new(file_of(attachment, mime))).to_json(Some(source))
    }

    fn attachment(filename: &str, content_type: &str) -> Attachment {
        Attachment {
            filename: filename.to_owned(),
            content_type: content_type.to_owned(),
            data: vec![7; 1234],
        }
    }

    fn plain() -> MediaSource {
        MediaSource::Plain("mxc://example.org/abc".into())
    }

    #[test]
    fn attachments_in_a_plain_room_look_as_before() {
        assert_eq!(
            content_json(&attachment("photo.jpg", "image/jpeg"), plain()),
            serde_json::json!({
                "msgtype": "m.image",
                "body": "photo.jpg",
                "url": "mxc://example.org/abc",
                "info": { "mimetype": "image/jpeg", "size": 1234 },
                "m.mentions": {}
            })
        );
        // anything else, audio and video too, an m.file (now with its type and size)
        for (name, content_type) in [
            ("minutes.pdf", "application/pdf"),
            ("voice.mp3", "audio/mpeg"),
            ("clip.mp4", "video/mp4"),
            ("odd.bin", "not a mime type"),
        ] {
            assert_eq!(
                content_json(&attachment(name, content_type), plain()),
                serde_json::json!({
                    "msgtype": "m.file",
                    "body": name,
                    "url": "mxc://example.org/abc",
                    "info": {
                        "mimetype": content_type.parse::<mime::Mime>()
                            .map_or("application/octet-stream".to_owned(), |m| m.to_string()),
                        "size": 1234
                    },
                    "m.mentions": {}
                })
            );
        }
    }

    #[test]
    fn attachments_in_an_encrypted_room_carry_the_key_not_a_url() {
        let file = serde_json::from_value(serde_json::json!({
            "url": "mxc://example.org/enc",
            "key": {
                "kty": "oct", "key_ops": ["encrypt", "decrypt"], "alg": "A256CTR",
                "k": "qcHVMSgYg-71CauWBezXI5qkaRb0LuIy-Wx5kIaHMIA", "ext": true
            },
            "iv": "X85+XgHN+HEAAAAAAAAAAA",
            "hashes": { "sha256": "5qG4fFnbbVdlAB1Q72JDKwCagV6Dbkx9uds4rSak37c" },
            "v": "v2"
        }))
        .unwrap();
        let source = MediaSource::Encrypted(Box::new(file));
        assert_eq!(media_uri(&source), "mxc://example.org/enc");
        let content = content_json(&attachment("photo.png", "image/png"), source);
        assert!(content.get("url").is_none(), "{content}");
        assert_eq!(content["file"]["url"], "mxc://example.org/enc");
        assert_eq!(content["msgtype"], "m.image");
        assert_eq!(content["info"]["mimetype"], "image/png");
    }

    /// What the post of an email sends: the content as JSON.
    fn posted(plain: &str, html: &str, root: Option<&str>) -> serde_json::Value {
        let root = root.map(|r| OwnedEventId::try_from(r).unwrap());
        post_message(plain.into(), html.into(), root).to_json(None)
    }

    #[test]
    fn what_an_email_post_sends() {
        use serde_json::json;
        assert_eq!(
            posted("📧 Hi\n👤 A", "📧 <strong>Hi</strong><br>", None),
            json!({"msgtype": "m.text", "body": "📧 Hi\n👤 A", "format": "org.matrix.custom.html",
                   "formatted_body": "📧 <strong>Hi</strong><br>", "m.mentions": {}})
        );
        assert_eq!(
            posted(
                "↩️ Re: Hi",
                "↩️ <strong>Re: Hi</strong>",
                Some("$root:example.org")
            ),
            json!({"msgtype": "m.text", "body": "↩️ Re: Hi", "format": "org.matrix.custom.html",
                   "formatted_body": "↩️ <strong>Re: Hi</strong>",
                   "m.relates_to": {"rel_type": "m.thread", "event_id": "$root:example.org",
                                    "m.in_reply_to": {"event_id": "$root:example.org"}},
                   "m.mentions": {}})
        );
    }

    #[test]
    fn what_an_email_says_is_shown_as_it_is_and_mentions_nobody() {
        let nasty = "@eve:example.org **now** [click](https://evil.example) <b>x</b>";
        let email = ParsedEmail {
            uid: 1,
            mailbox: "INBOX".to_owned(),
            message_id: "id".to_owned(),
            in_reply_to: None,
            references: vec![],
            subject: nasty.to_owned(),
            from_name: Some(nasty.to_owned()),
            from_email: "eve@example.org".to_owned(),
            date: None,
            list_id: None,
            body_plain: Some(nasty.to_owned()),
            body_html: None,
            attachments: vec![],
            thread_root: None,
            bridge_origin: None,
            matrix_event_id: None,
        };
        let (plain, html) = format_email(
            &email,
            &LimitsConfig::default(),
            mxbot_common::clock::Zone::DEFAULT,
        );
        let sent = post_message(plain, html, None).to_json(None);
        let body = sent["body"].as_str().unwrap();
        assert_eq!(body.matches(nasty).count(), 3, "{body}");
        let html = sent["formatted_body"].as_str().unwrap();
        assert!(!html.contains("<a ") && !html.contains("<b>"), "{html}");
        let shown = "@eve:example.org **now** [click](https://evil.example) &lt;b&gt;x&lt;/b&gt;";
        assert_eq!(html.matches(shown).count(), 3, "{html}");
        assert_eq!(sent["m.mentions"], serde_json::json!({}));
    }
}
