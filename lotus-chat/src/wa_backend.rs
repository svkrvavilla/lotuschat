use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use whatsapp_rust::prelude::*;
use whatsapp_rust::download::{DownloadLimits, DownloadParams, MediaType};
use whatsapp_rust::features::{
    GroupCreateOptions, GroupError, GroupParticipantOptions, MediaReuploadRequest,
    ProfilePictureRequest, ProfilePictureTarget, ProfilePictureType, StatusPrivacySetting,
    StatusSendOptions, TextStatusExpiry,
};
use whatsapp_rust::media::{self, AudioOptions, DocumentOptions, ImageOptions, VideoOptions};
use whatsapp_rust::pair_code::PairCodeOptions;
use whatsapp_rust::store::SqliteStore;
use whatsapp_rust::upload::UploadOptions;
use whatsapp_rust::{buffa, AppStateResyncMode, EditRequest, MessageId, MessageRef, RevokeType, WAPatchName};
use whatsapp_rust::types::events as wa_events;
use whatsapp_rust::wacore::proto_helpers::MessageExt;
use whatsapp_rust::wacore::store::DevicePropsOverride;
use whatsapp_rust::wacore::store::device::default_history_sync_config;
use whatsapp_rust::wacore::stanza::groups::GroupNotificationAction;
use whatsapp_rust::wacore::types::call::CallAction;
use whatsapp_rust::waproto::whatsapp as wa;

use crate::chat_db::{
    is_masked_pushname, sanitize_pushname, ChatDb, DbCall, DbChat, DbContact, DbMediaParams,
    DbMessage, DbReaction, DbStatus,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatContact {
    pub jid: String,
    pub name: String,
    #[serde(default)]
    pub address_book_name: Option<String>,
    pub push_name: Option<String>,
    pub avatar_url: Option<String>,
    pub last_message: Option<String>,
    pub timestamp: u64,
    pub unread_count: u32,
    pub is_pinned: bool,
    pub is_online: bool,
    pub is_group: bool,
    pub is_channel: bool,
    #[serde(default)]
    pub archived: bool,
    #[serde(default)]
    pub muted: bool,
    #[serde(default)]
    pub is_self: bool,
    #[serde(default)]
    pub group_meta_failed: bool,
    #[serde(default)]
    pub parent_group_jid: Option<String>,
    #[serde(default)]
    pub is_parent_group: bool,
    #[serde(default)]
    pub is_announcement_group: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallEntry {
    pub id: String,
    pub chat_jid: String,
    pub caller_jid: String,
    pub caller_name: String,
    pub is_video: bool,
    pub direction: String,
    pub outcome: String,
    pub duration_secs: u64,
    pub timestamp: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GlobalMediaItem {
    pub id: String,
    pub chat_jid: String,
    pub chat_name: String,
    pub sender_name: String,
    pub text: String,
    pub timestamp: u64,
    pub media_type: Option<String>,
    pub media_url: Option<String>,
    pub thumbnail_data: Option<String>,
    pub file_name: Option<String>,
    pub file_size: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContactEntry {
    pub jid: String,
    pub name: String,
    pub phone: String,
    pub push_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessageItem {
    pub id: String,
    pub chat_jid: String,
    pub sender_jid: String,
    pub sender_name: String,
    pub text: String,
    pub timestamp: u64,
    pub from_me: bool,
    pub status: String, // "sent", "delivered", "read"
    pub media_type: Option<String>, // "audio", "image", "video", "document", "sticker", "contact", "location"
    pub media_duration: Option<f32>,
    pub thumbnail_data: Option<String>, // Base64 data URL
    pub file_name: Option<String>,
    pub file_size: Option<u64>,
    #[serde(default)]
    pub media_url: Option<String>,
    #[serde(default)]
    pub reactions: Vec<ReactionEntry>,
    #[serde(default)]
    pub starred: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReactionEntry {
    /// "me" for the user's own reactions, else the reactor's JID.
    pub sender: String,
    pub emoji: String,
    pub from_me: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct StatusPost {
    pub sender: String,
    pub name: String,
    pub text: String,
    pub thumbnail: Option<String>,
    pub timestamp: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", content = "payload")]
pub enum WaBackendEvent {
    QrCode { code: String, svg: String },
    PairingCode { code: String },
    PairSuccess,
    MediaReady { chat_jid: String, msg_id: String, media_url: String },
    MessageReaction { chat_jid: String, msg_id: String, emoji: String, sender: String, from_me: bool },
    MessageRevoked { chat_jid: String, msg_id: String },
    MessageEdited { chat_jid: String, msg_id: String, text: String },
    MessageStarred { chat_jid: String, msg_id: String, starred: bool },
    StatusPost { sender: String, name: String, text: String, thumbnail: Option<String>, timestamp: u64 },
    StatusList(Vec<StatusPost>),
    Contacts(Vec<ContactEntry>),
    StarredMessages(Vec<ChatMessageItem>),
    CallsList(Vec<CallEntry>),
    NewCall(CallEntry),
    GlobalMediaList {
        kind: String,
        items: Vec<GlobalMediaItem>,
        photo_count: usize,
        video_count: usize,
    },
    SearchResults { query: String, messages: Vec<ChatMessageItem> },
    HistoryPage { chat_jid: String, added_count: usize, has_more: bool },
    Toast { text: String },
    Connected { phone: Option<String>, push_name: Option<String> },
    Disconnected { reason: String },
    ChatList(Vec<ChatContact>),
    ChatMessages { chat_jid: String, messages: Vec<ChatMessageItem> },
    NewMessage(ChatMessageItem),
    MessageStatus { id: String, status: String },
    Typing { chat_jid: String, is_typing: bool },
    Presence { jid: String, is_online: bool },
    Error(String),
}

pub enum WaCommand {
    SendMessage { to_jid: String, text: String },
    GetChats,
    GetMessages { chat_jid: String },
    GetContacts,
    GetStatuses,
    GetStarredMessages,
    GetCalls,
    GetGlobalMedia { kind: String },
    ResyncAppState,
    SearchMessages { query: String },
    MarkRead { chat_jid: String },
    SendTyping { chat_jid: String, state: String },
    PresenceSubscribe { jid: String },
    PresenceUnsubscribe { jid: String },
    RequestPairCode { phone: String },
    NewChat { phone: String, name: String },
    SendMedia {
        chat_jid: String,
        data_b64: String,
        mime: String,
        file_name: String,
        caption: String,
        kind: String,
        duration: u32,
    },
    SendReaction {
        chat_jid: String,
        msg_id: String,
        from_me: bool,
        sender_jid: String,
        emoji: String,
    },
    SendReply { chat_jid: String, text: String, reply_to_msg_id: String, reply_from_me: bool, reply_sender_jid: String },
    MuteChat { chat_jid: String, muted: bool },
    ArchiveChat { chat_jid: String, archived: bool },
    MarkUnread { chat_jid: String },
    DeleteChatServer { chat_jid: String },
    StarMessage { chat_jid: String, msg_id: String, from_me: bool, sender_jid: String, starred: bool },
    ForwardMessage { to_chat: String, from_chat: String, msg_id: String },
    FetchHistoryPage { chat_jid: String, oldest_id: String, oldest_from_me: bool, oldest_ts: i64 },
    CreatePoll { chat_jid: String, name: String, options_csv: String },
    CreateGroup { name: String, participants_csv: String },
    SetAbout { text: String },
    PostTextStatus { text: String },
    SendSticker { chat_jid: String, data_b64: String },
    ExportChat { chat_jid: String },
    RevokeMessage { chat_jid: String, msg_id: String },
    EditMessage { chat_jid: String, msg_id: String, new_text: String },
    Relink,
}

struct ForwardingHandler {
    event_tx: async_channel::Sender<Arc<wa_events::Event>>,
}

impl wa_events::EventHandler for ForwardingHandler {
    fn handle_event(&self, event: Arc<wa_events::Event>) {
        if let Err(e) = self.event_tx.try_send(event) {
            eprintln!("[Lotus WA] Event channel dropped event (full/closed): {}", e);
        }
    }
}

pub struct WaEngineState {
    pub client: Option<Arc<Client>>,
    pub db: ChatDb,
    pub is_connected: bool,
    pub phone: Option<String>,
    pub push_name: Option<String>,
    pub chats: HashMap<String, ChatContact>,
    pub messages: HashMap<String, Vec<ChatMessageItem>>,
    pub contacts: HashMap<String, DbContact>,
    pub pushnames: HashMap<String, String>,
    pub lid_pn_map: HashMap<String, String>,
    /// Raw ids (phone number and LID) and JIDs that refer to the user's own account.
    pub self_jids: HashSet<String>,
    /// Group JIDs whose metadata lookup permanently failed (403/404/410).
    pub failed_group_lookups: HashSet<String>,
    /// Outstanding on-demand history requests: request_id -> canonical chat_jid.
    pub pending_history_requests: HashMap<String, String>,
    /// Chats already asked from the phone via on-demand history (per session).
    pub on_demand_requested: HashSet<String>,
    /// Raw media-bearing message protos keyed by message id, for downloads.
    pub media_blobs: HashMap<String, Arc<wa::Message>>,
    /// Persisted download parameters per message id (survives restarts).
    pub media_params: HashMap<String, StoredMediaParams>,
    /// Recent status/story posts (most recent first).
    pub statuses: Vec<StatusPost>,
    /// Recent call log entries (most recent first).
    pub calls: Vec<CallEntry>,
    /// Whether this session has already auto-triggered an app-state contact snapshot resync.
    pub auto_resync_attempted: bool,
}

pub struct WaManager {
    pub state: Arc<RwLock<WaEngineState>>,
    pub cmd_tx: async_channel::Sender<WaCommand>,
}

fn get_session_dir() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".lotus_chat")
}

/// True when the JID refers to the user's own account (phone number or LID).
fn is_self_chat(jid: &str, self_jids: &HashSet<String>) -> bool {
    if self_jids.is_empty() {
        return false;
    }
    let raw = raw_user_part(jid);
    !raw.is_empty() && (self_jids.contains(raw) || self_jids.contains(jid))
}

/// Raw CDN fields for one media-bearing message.
#[derive(Debug, Clone)]
pub struct RawMedia {
    pub direct_path: String,
    pub media_key: Vec<u8>,
    pub file_sha256: Vec<u8>,
    pub file_enc_sha256: Vec<u8>,
    pub file_length: u64,
    pub media_type: MediaType,
    pub ext: String,
    pub mime: String,
}

impl RawMedia {
    pub fn to_download_params(&self) -> Result<DownloadParams, String> {
        DownloadParams::encrypted(
            &self.direct_path,
            &self.media_key,
            &self.file_sha256,
            &self.file_enc_sha256,
            self.file_length,
            self.media_type,
        )
        .map_err(|e| e.to_string())
    }
}

/// Persistable copy of a message's media download parameters.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredMediaParams {
    pub direct_path: String,
    pub media_key_b64: String,
    pub file_sha256_b64: String,
    pub file_enc_sha256_b64: String,
    pub file_length: u64,
    pub media_type: String,
    pub ext: String,
}

impl StoredMediaParams {
    pub fn stored_of(raw: &RawMedia) -> Self {
        use base64::Engine;
        Self {
            direct_path: raw.direct_path.clone(),
            media_key_b64: base64::engine::general_purpose::STANDARD.encode(&raw.media_key),
            file_sha256_b64: base64::engine::general_purpose::STANDARD.encode(&raw.file_sha256),
            file_enc_sha256_b64: base64::engine::general_purpose::STANDARD.encode(&raw.file_enc_sha256),
            file_length: raw.file_length,
            media_type: media_type_name_of(&raw.media_type).to_string(),
            ext: raw.ext.clone(),
        }
    }

    pub fn to_download_params(&self) -> Result<DownloadParams, String> {
        use base64::Engine;
        let key = base64::engine::general_purpose::STANDARD
            .decode(&self.media_key_b64)
            .map_err(|e| e.to_string())?;
        let sha = base64::engine::general_purpose::STANDARD
            .decode(&self.file_sha256_b64)
            .map_err(|e| e.to_string())?;
        let enc = base64::engine::general_purpose::STANDARD
            .decode(&self.file_enc_sha256_b64)
            .map_err(|e| e.to_string())?;
        let mt = match self.media_type.as_str() {
            "video" => MediaType::Video,
            "audio" => MediaType::Audio,
            "sticker" => MediaType::Sticker,
            "image" => MediaType::Image,
            _ => MediaType::Document,
        };
        DownloadParams::encrypted(&self.direct_path, &key, &sha, &enc, self.file_length, mt)
            .map_err(|e| e.to_string())
    }

    pub fn to_raw(&self) -> Result<RawMedia, String> {
        use base64::Engine;
        let key = base64::engine::general_purpose::STANDARD
            .decode(&self.media_key_b64)
            .map_err(|e| e.to_string())?;
        let sha = base64::engine::general_purpose::STANDARD
            .decode(&self.file_sha256_b64)
            .map_err(|e| e.to_string())?;
        let enc = base64::engine::general_purpose::STANDARD
            .decode(&self.file_enc_sha256_b64)
            .map_err(|e| e.to_string())?;
        let mt = match self.media_type.as_str() {
            "video" => MediaType::Video,
            "audio" => MediaType::Audio,
            "sticker" => MediaType::Sticker,
            "image" => MediaType::Image,
            _ => MediaType::Document,
        };
        Ok(RawMedia {
            direct_path: self.direct_path.clone(),
            media_key: key,
            file_sha256: sha,
            file_enc_sha256: enc,
            file_length: self.file_length,
            media_type: mt,
            ext: self.ext.clone(),
            mime: String::new(),
        })
    }
}

fn media_type_name_of(mt: &MediaType) -> &'static str {
    match mt {
        MediaType::Image => "image",
        MediaType::Video => "video",
        MediaType::Audio => "audio",
        MediaType::Sticker => "sticker",
        _ => "document",
    }
}

/// Recursively unwrap nested wrapper messages (ephemeral, view_once, device_sent,
/// group_mentioned, bot_invoke, lottie_sticker, associated_child, etc.).
fn unwrap_deep_message(mut current: &wa::Message) -> &wa::Message {
    for _ in 0..8 {
        let next = current
            .device_sent_message
            .as_option()
            .and_then(|w| w.message.as_option())
            .or_else(|| current.ephemeral_message.as_option().and_then(|w| w.message.as_option()))
            .or_else(|| current.view_once_message.as_option().and_then(|w| w.message.as_option()))
            .or_else(|| current.view_once_message_v2.as_option().and_then(|w| w.message.as_option()))
            .or_else(|| {
                current
                    .view_once_message_v2_extension
                    .as_option()
                    .and_then(|w| w.message.as_option())
            })
            .or_else(|| {
                current
                    .document_with_caption_message
                    .as_option()
                    .and_then(|w| w.message.as_option())
            })
            .or_else(|| current.edited_message.as_option().and_then(|w| w.message.as_option()))
            .or_else(|| current.group_mentioned_message.as_option().and_then(|w| w.message.as_option()))
            .or_else(|| current.bot_invoke_message.as_option().and_then(|w| w.message.as_option()))
            .or_else(|| current.lottie_sticker_message.as_option().and_then(|w| w.message.as_option()))
            .or_else(|| current.associated_child_message.as_option().and_then(|w| w.message.as_option()))
            .or_else(|| current.bot_forwarded_message.as_option().and_then(|w| w.message.as_option()));
        if let Some(m) = next {
            current = m;
        } else {
            break;
        }
    }
    current
}

/// Extract raw CDN fields from any media-bearing message.
fn extract_media_raw(base: &wa::Message) -> Option<RawMedia> {
    let base = unwrap_deep_message(base);
    let ext_for = |mime: &str, fallback: &str| -> String {
        let tail = mime.split(';').next().unwrap_or("").rsplit('/').next().unwrap_or("");
        let cleaned: String = tail.chars().filter(|c| c.is_ascii_alphanumeric()).collect();
        if cleaned.is_empty() {
            fallback.to_string()
        } else {
            cleaned.to_string()
        }
    };

    let image_raw = |img: &wa::message::ImageMessage| -> Option<RawMedia> {
        let mime = img.mimetype.as_deref().unwrap_or("image/jpeg").to_string();
        Some(RawMedia {
            direct_path: img.direct_path.as_deref()?.to_string(),
            media_key: img.media_key.as_ref()?.clone(),
            file_sha256: img.file_sha256.as_ref()?.clone(),
            file_enc_sha256: img.file_enc_sha256.as_ref()?.clone(),
            file_length: img.file_length.unwrap_or(0),
            media_type: MediaType::Image,
            ext: ext_for(&mime, "jpg"),
            mime,
        })
    };
    let video_raw = |vid: &wa::message::VideoMessage| -> Option<RawMedia> {
        let mime = vid.mimetype.as_deref().unwrap_or("video/mp4").to_string();
        Some(RawMedia {
            direct_path: vid.direct_path.as_deref()?.to_string(),
            media_key: vid.media_key.as_ref()?.clone(),
            file_sha256: vid.file_sha256.as_ref()?.clone(),
            file_enc_sha256: vid.file_enc_sha256.as_ref()?.clone(),
            file_length: vid.file_length.unwrap_or(0),
            media_type: MediaType::Video,
            ext: ext_for(&mime, "mp4"),
            mime,
        })
    };
    let doc_raw = |doc: &wa::message::DocumentMessage| -> Option<RawMedia> {
        let mime = doc.mimetype.as_deref().unwrap_or("application/octet-stream").to_string();
        let ext = doc
            .file_name
            .as_deref()
            .and_then(|n| n.rsplit('.').next())
            .map(|e| {
                let cleaned: String = e.chars().filter(|c| c.is_ascii_alphanumeric()).collect();
                if cleaned.is_empty() { ext_for(&mime, "bin") } else { cleaned }
            })
            .unwrap_or_else(|| ext_for(&mime, "bin"));
        Some(RawMedia {
            direct_path: doc.direct_path.as_deref()?.to_string(),
            media_key: doc.media_key.as_ref()?.clone(),
            file_sha256: doc.file_sha256.as_ref()?.clone(),
            file_enc_sha256: doc.file_enc_sha256.as_ref()?.clone(),
            file_length: doc.file_length.unwrap_or(0),
            media_type: MediaType::Document,
            ext,
            mime,
        })
    };

    if let Some(img) = base.image_message.as_option() {
        return image_raw(img);
    }
    if let Some(vid) = base.video_message.as_option().or_else(|| base.ptv_message.as_option()) {
        return video_raw(vid);
    }
    if let Some(aud) = base.audio_message.as_option() {
        let mime = aud.mimetype.as_deref().unwrap_or("audio/ogg; codecs=opus").to_string();
        return Some(RawMedia {
            direct_path: aud.direct_path.as_deref()?.to_string(),
            media_key: aud.media_key.as_ref()?.clone(),
            file_sha256: aud.file_sha256.as_ref()?.clone(),
            file_enc_sha256: aud.file_enc_sha256.as_ref()?.clone(),
            file_length: aud.file_length.unwrap_or(0),
            media_type: MediaType::Audio,
            ext: ext_for(&mime, "ogg"),
            mime,
        });
    }
    if let Some(doc) = base.document_message.as_option() {
        return doc_raw(doc);
    }
    if let Some(st) = base.sticker_message.as_option() {
        return Some(RawMedia {
            direct_path: st.direct_path.as_deref()?.to_string(),
            media_key: st.media_key.as_ref()?.clone(),
            file_sha256: st.file_sha256.as_ref()?.clone(),
            file_enc_sha256: st.file_enc_sha256.as_ref()?.clone(),
            file_length: st.file_length.unwrap_or(0),
            media_type: MediaType::Sticker,
            ext: "webp".to_string(),
            mime: "image/webp".to_string(),
        });
    }
    if let Some(im) = base.interactive_message.as_option() {
        if let Some(h) = im.header.as_option() {
            match &h.media {
                Some(wa::message::interactive_message::header::Media::ImageMessage(img)) => return image_raw(img),
                Some(wa::message::interactive_message::header::Media::VideoMessage(vid)) => return video_raw(vid),
                Some(wa::message::interactive_message::header::Media::DocumentMessage(doc)) => return doc_raw(doc),
                _ => {}
            }
        }
    }
    if let Some(bm) = base.buttons_message.as_option() {
        match &bm.header {
            Some(wa::message::buttons_message::Header::ImageMessage(img)) => return image_raw(img),
            Some(wa::message::buttons_message::Header::VideoMessage(vid)) => return video_raw(vid),
            Some(wa::message::buttons_message::Header::DocumentMessage(doc)) => return doc_raw(doc),
            _ => {}
        }
    }
    if let Some(tm) = base.template_message.as_option() {
        let hydrated = tm.hydrated_template.as_option().or_else(|| {
            match &tm.format {
                Some(wa::message::template_message::Format::HydratedFourRowTemplate(h)) => Some(h.as_ref()),
                _ => None,
            }
        });
        if let Some(h) = hydrated {
            match &h.title {
                Some(wa::message::template_message::hydrated_four_row_template::Title::ImageMessage(img)) => return image_raw(img),
                Some(wa::message::template_message::hydrated_four_row_template::Title::VideoMessage(vid)) => return video_raw(vid),
                Some(wa::message::template_message::hydrated_four_row_template::Title::DocumentMessage(doc)) => return doc_raw(doc),
                _ => {}
            }
        }
    }
    None
}

fn sanitize_filename_part(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect()
}

fn ext_from_mime(mime: &str, fallback: &str) -> String {
    let tail = mime.split(';').next().unwrap_or("").rsplit('/').next().unwrap_or("");
    let cleaned: String = tail.chars().filter(|c| c.is_ascii_alphanumeric()).collect();
    if cleaned.is_empty() {
        fallback.to_string()
    } else {
        cleaned.to_string()
    }
}

/// Download, decrypt and cache one media message, then notify the UI.
/// Returns Err when the CDN refuses (e.g. 404/410 expired) so callers can
/// request a re-upload from the phone and retry.
async fn download_and_store(
    client: &Arc<Client>,
    media_dir: &PathBuf,
    chat_jid: &str,
    msg_id: &str,
    params: DownloadParams,
    ext: String,
    state: &Arc<RwLock<WaEngineState>>,
    proxy: &tao::event_loop::EventLoopProxy<crate::UserAppEvent>,
) -> Result<(), String> {
    let filename = format!("{}.{}", sanitize_filename_part(msg_id), ext);
    let path = media_dir.join(&filename);
    if !path.exists() {
        match client.download(&params, DownloadLimits::default()).await {
            Ok(bytes) => {
                if let Err(e) = std::fs::write(&path, &bytes) {
                    return Err(format!("cache write failed: {}", e));
                }
            }
            Err(e) => {
                let msg = format!("{:?}", e);
                return Err(msg);
            }
        }
    }
    let url_rel = format!("media/{}", filename);
    {
        let mut s = state.write().await;
        if let Some(ms) = s.messages.get_mut(chat_jid) {
            for m in ms.iter_mut() {
                if m.id == msg_id {
                    m.media_url = Some(url_rel.clone());
                }
            }
        }
        let _ = s.db.update_message_media_url(chat_jid, msg_id, &url_rel);
    }
    let ev = WaBackendEvent::MediaReady {
        chat_jid: chat_jid.to_string(),
        msg_id: msg_id.to_string(),
        media_url: url_rel,
    };
    let _ = proxy.send_event(crate::UserAppEvent::WaEvent(ev));
    Ok(())
}

/// Generate a small JPEG thumbnail for outgoing images.
fn jpeg_thumbnail(bytes: &[u8]) -> Option<Vec<u8>> {
    let img = image::load_from_memory(bytes).ok()?;
    let thumb = img.resize(96, 96, image::imageops::FilterType::Lanczos3);
    let mut out = std::io::Cursor::new(Vec::new());
    thumb.write_to(&mut out, image::ImageFormat::Jpeg).ok()?;
    Some(out.into_inner())
}

fn build_media_message(
    kind: &str,
    mime: &str,
    file_name: &str,
    caption: &str,
    duration: u32,
    thumb: Option<Vec<u8>>,
    upload: whatsapp_rust::upload::UploadResponse,
) -> wa::Message {
    let cap = caption.trim().to_string();
    match kind {
        "image" => {
            let mut opts = ImageOptions::default();
            if !cap.is_empty() {
                opts = opts.with_caption(cap);
            }
            if let Some(t) = thumb {
                opts = opts.with_jpeg_thumbnail(t);
            }
            media::image_message(upload, opts)
        }
        "video" => {
            let mut opts = VideoOptions::default();
            if !cap.is_empty() {
                opts = opts.with_caption(cap);
            }
            if duration > 0 {
                opts = opts.with_duration_seconds(duration);
            }
            if let Some(t) = thumb {
                opts = opts.with_jpeg_thumbnail(t);
            }
            media::video_message(upload, opts)
        }
        "voice" => {
            let mut opts = AudioOptions::default()
                .with_mimetype(if mime.is_empty() { "audio/mp4".to_string() } else { mime.to_string() })
                .with_ptt(true);
            if duration > 0 {
                opts = opts.with_duration_seconds(duration);
            }
            media::audio_message(upload, opts)
        }
        "audio" => {
            let mut opts = AudioOptions::default().with_mimetype(if mime.is_empty() {
                "audio/ogg; codecs=opus".to_string()
            } else {
                mime.to_string()
            });
            if duration > 0 {
                opts = opts.with_duration_seconds(duration);
            }
            media::audio_message(upload, opts)
        }
        _ => {
            let mut opts = DocumentOptions::default().with_mimetype(if mime.is_empty() {
                "application/octet-stream".to_string()
            } else {
                mime.to_string()
            });
            if !file_name.is_empty() {
                opts = opts.with_title(file_name.to_string());
            }
            if !cap.is_empty() {
                opts = opts.with_caption(cap);
            }
            media::document_message(upload, opts)
        }
    }
}

fn apply_reaction_to_state(
    s: &mut WaEngineState,
    chat_jid: &str,
    target_id: &str,
    sender_key: &str,
    emoji: &str,
) -> Option<String> {
    let mut serialized = None;
    if let Some(ms) = s.messages.get_mut(chat_jid) {
        for m in ms.iter_mut() {
            if m.id == target_id {
                m.reactions.retain(|r| r.sender != sender_key);
                if !emoji.is_empty() {
                    m.reactions.push(ReactionEntry {
                        sender: sender_key.to_string(),
                        emoji: emoji.to_string(),
                        from_me: sender_key == "me",
                    });
                }
                let db_rx: Vec<DbReaction> = m
                    .reactions
                    .iter()
                    .map(|r| DbReaction {
                        sender: r.sender.clone(),
                        emoji: r.emoji.clone(),
                        from_me: r.from_me,
                    })
                    .collect();
                serialized = Some(DbMessage::serialize_reactions(&db_rx));
            }
        }
    }
    serialized
}

fn mark_message_deleted(ms: &mut [ChatMessageItem], target_id: &str) {
    for m in ms.iter_mut() {
        if m.id == target_id {
            m.text = "🚫 This message was deleted".to_string();
            m.media_type = None;
            m.thumbnail_data = None;
            m.media_url = None;
        }
    }
}

/// Fetch and cache the profile/group picture for one chat, then refresh the list.
async fn fetch_avatar(
    client: &Arc<Client>,
    media_dir: &PathBuf,
    jid_str: &str,
    is_group: bool,
    state: &Arc<RwLock<WaEngineState>>,
    proxy: &tao::event_loop::EventLoopProxy<crate::UserAppEvent>,
) {
    if let Ok(jid) = jid_str.parse::<Jid>() {
        let target = if is_group {
            ProfilePictureTarget::Group(&jid)
        } else {
            ProfilePictureTarget::Contact(&jid)
        };
        let request = ProfilePictureRequest::new(target, ProfilePictureType::Preview);
        match client.pictures().lookup(request).await {
            Ok(outcome) => {
                if let Some(pic) = outcome.found() {
                    let fname = format!("avatar_{}.jpg", sanitize_filename_part(jid_str));
                    let path = media_dir.join(&fname);
                    if !path.exists() {
                        let req = whatsapp_rust::wacore::net::HttpRequest::get(&pic.url);
                        match client.http_client().execute(req).await {
                            Ok(resp) if resp.status_code == 200 => {
                                let _ = std::fs::write(&path, &resp.body);
                            }
                            _ => return,
                        }
                    }
                    let url_rel = format!("media/{}", fname);
                    {
                        let mut s = state.write().await;
                        let canonical = canonicalize_jid(jid_str, &s.lid_pn_map);
                        if let Some(c) = s.chats.get_mut(&canonical) {
                            c.avatar_url = Some(url_rel.clone());
                        }
                        let _ = s.db.update_chat_avatar(&canonical, Some(&url_rel));
                        emit_chat_list(proxy, &s.chats);
                    }
                }
            }
            Err(e) => {
                eprintln!("[Lotus WA] Avatar lookup failed for {}: {:?}", jid_str, e);
            }
        }
    }
}

fn media_item_type(kind: &str) -> Option<String> {
    match kind {
        "image" => Some("image".to_string()),
        "video" => Some("video".to_string()),
        "voice" | "audio" => Some("audio".to_string()),
        "document" => Some("document".to_string()),
        _ => None,
    }
}

fn media_label(kind: &str) -> String {
    match kind {
        "image" => "📷 Photo".to_string(),
        "video" => "🎥 Video".to_string(),
        "voice" | "audio" => "🎤 Voice note".to_string(),
        _ => "📄 Document".to_string(),
    }
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn raw_user_part(jid: &str) -> &str {
    let before_at = jid.split('@').next().unwrap_or(jid);
    before_at.split(':').next().unwrap_or(before_at)
}

fn strip_device_suffix(jid: &str) -> String {
    let trimmed = jid.trim();
    if let Some((user, domain)) = trimmed.split_once('@') {
        let base_user = user.split(':').next().unwrap_or(user);
        format!("{}@{}", base_user, domain)
    } else {
        trimmed.split(':').next().unwrap_or(trimmed).to_string()
    }
}

/// Canonicalize `@lid` JIDs (or device-suffixed JIDs) to their `@s.whatsapp.net` phone JID
/// when a mapping exists in `lid_pn_map`.
fn canonicalize_jid(jid: &str, lid_pn_map: &HashMap<String, String>) -> String {
    let clean = strip_device_suffix(jid);
    if clean.is_empty()
        || clean.ends_with("@g.us")
        || clean.ends_with("@newsletter")
        || clean.ends_with("@broadcast")
    {
        return clean;
    }
    if clean.ends_with("@lid") {
        let raw = raw_user_part(&clean);
        if let Some(pn) = lid_pn_map.get(&clean).or_else(|| lid_pn_map.get(raw)) {
            let pn_user = raw_user_part(pn);
            if !pn_user.is_empty() {
                return format!("{}@s.whatsapp.net", pn_user);
            }
        }
        return clean;
    }
    if !clean.contains('@') {
        if let Some(pn) = lid_pn_map.get(&clean) {
            let pn_user = raw_user_part(pn);
            if !pn_user.is_empty() {
                return format!("{}@s.whatsapp.net", pn_user);
            }
        }
    }
    clean
}

fn is_permanent_group_error(err: &GroupError) -> bool {
    matches!(
        err,
        GroupError::Iq(IqError::ServerError {
            code: 403 | 404 | 410,
            ..
        })
    )
}

fn sorted_chat_list(chats: &HashMap<String, ChatContact>) -> Vec<ChatContact> {
    let mut list: Vec<ChatContact> = chats.values().cloned().collect();
    list.sort_by(|a, b| {
        if a.is_pinned != b.is_pinned {
            return b.is_pinned.cmp(&a.is_pinned);
        }
        b.timestamp.cmp(&a.timestamp)
    });
    list
}

fn emit_chat_list(
    proxy: &tao::event_loop::EventLoopProxy<crate::UserAppEvent>,
    chats: &HashMap<String, ChatContact>,
) {
    let list = sorted_chat_list(chats);
    let _ = proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
}

async fn sync_groups_and_communities(
    client: &Arc<Client>,
    state: &Arc<RwLock<WaEngineState>>,
    proxy: &tao::event_loop::EventLoopProxy<crate::UserAppEvent>,
) -> Result<usize, String> {
    let groups = client
        .groups()
        .list_participating()
        .await
        .map_err(|e| e.to_string())?;
    let count = groups.len();
    let mut s = state.write().await;
    let mut updated_chats = Vec::new();
    for g in groups {
        let jid = g.id.to_string();
        let subject = g
            .subject
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .map(str::to_string);
        let is_parent = g.is_parent_group();
        let parent_jid = g.parent_group_jid().map(|j| j.to_string());
        let is_announce = g.is_default_sub_group();

        if let Some(ref subj) = subject {
            s.pushnames.insert(jid.clone(), subj.clone());
        }

        if let Some(chat) = s.chats.get_mut(&jid) {
            let mut changed = false;
            if let Some(ref subj) = subject {
                if chat.name != *subj {
                    chat.name = subj.clone();
                    changed = true;
                }
            }
            if chat.is_parent_group != is_parent {
                chat.is_parent_group = is_parent;
                changed = true;
            }
            if chat.parent_group_jid != parent_jid {
                chat.parent_group_jid = parent_jid.clone();
                changed = true;
            }
            if chat.is_announcement_group != is_announce {
                chat.is_announcement_group = is_announce;
                changed = true;
            }
            if !chat.is_group {
                chat.is_group = true;
                changed = true;
            }
            if changed {
                updated_chats.push(chat_to_db(chat));
            }
        } else {
            let chat = ChatContact {
                jid: jid.clone(),
                name: subject.unwrap_or_else(|| {
                    if is_parent {
                        "Community".to_string()
                    } else {
                        "WhatsApp Group".to_string()
                    }
                }),
                address_book_name: None,
                push_name: None,
                avatar_url: None,
                last_message: None,
                timestamp: 0,
                unread_count: 0,
                is_pinned: false,
                is_online: false,
                is_group: true,
                is_channel: false,
                archived: false,
                muted: false,
                is_self: false,
                group_meta_failed: false,
                parent_group_jid: parent_jid,
                is_parent_group: is_parent,
                is_announcement_group: is_announce,
            };
            updated_chats.push(chat_to_db(&chat));
            s.chats.insert(jid, chat);
        }
    }
    for dc in &updated_chats {
        let _ = s.db.upsert_chat(dc);
    }
    emit_chat_list(proxy, &s.chats);
    Ok(count)
}

async fn perform_app_state_resync(
    client: &Arc<Client>,
    state: &Arc<RwLock<WaEngineState>>,
    proxy: &tao::event_loop::EventLoopProxy<crate::UserAppEvent>,
    emit_toast: bool,
) {
    let res = client
        .resync_app_state(
            [
                WAPatchName::CriticalUnblockLow,
                WAPatchName::Regular,
                WAPatchName::RegularHigh,
                WAPatchName::RegularLow,
            ],
            AppStateResyncMode::Snapshot,
        )
        .await;

    let group_res = sync_groups_and_communities(client, state, proxy).await;

    match res {
        Ok(report) => {
            println!(
                "[Lotus WA] App-state snapshot resync complete: synced={:?}, retryable={:?}, fatal={:?}, groups={:?}",
                report.synced,
                report.retryable,
                report.fatal,
                group_res
            );
            if !report.fatal.is_empty() {
                let _ = proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(
                    format!(
                        "Contact/app-state sync failed for {:?}. Some sync keys may be missing — try Relink Account.",
                        report.fatal
                    ),
                )));
            } else if emit_toast {
                let _ = proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Toast {
                    text: "Synced contacts, groups & communities".to_string(),
                }));
            }
        }
        Err(e) => {
            println!("[Lotus WA] App-state snapshot resync failed: {}", e);
            if emit_toast {
                let _ = proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(
                    format!("Sync failed: {}. Try Relink Account if contacts remain missing.", e),
                )));
            }
        }
    }
}

/// Extract readable text parts from a Meta AI `AIRichResponseMessage` (ZapFast parity).
fn format_rich_response_message(reply: &wa::AIRichResponseMessage) -> String {
    let mut parts = Vec::new();
    for sub in &reply.submessages {
        let mut pieces = Vec::new();
        if let Some(text) = sub
            .message_text
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
        {
            pieces.push(text.to_string());
        }
        if let Some(code) = sub.code_metadata.as_option() {
            let body: String = code
                .code_blocks
                .iter()
                .filter_map(|b| b.code_content.as_deref())
                .collect();
            let trimmed = body.trim();
            if !trimmed.is_empty() {
                pieces.push(format!("```\n{}\n```", trimmed));
            }
        }
        if let Some(table) = sub.table_metadata.as_option() {
            let rows: Vec<String> = table
                .title
                .iter()
                .filter(|t| !t.trim().is_empty())
                .cloned()
                .chain(
                    table
                        .rows
                        .iter()
                        .filter(|r| !r.items.is_empty())
                        .map(|r| r.items.join(" | ")),
                )
                .collect();
            if !rows.is_empty() {
                pieces.push(rows.join("\n"));
            }
        }
        if let Some(latex) = sub
            .latex_metadata
            .as_option()
            .and_then(|l| l.text.as_deref())
            .map(str::trim)
            .filter(|t| !t.is_empty())
        {
            pieces.push(latex.to_string());
        }
        if let Some(img_text) = sub
            .image_metadata
            .as_option()
            .and_then(|i| i.image_text.as_deref())
            .map(str::trim)
            .filter(|t| !t.is_empty())
        {
            pieces.push(img_text.to_string());
        }
        if !pieces.is_empty() {
            parts.push(pieces.join("\n\n"));
        }
    }
    if parts.is_empty() {
        "🤖 Meta AI reply".to_string()
    } else {
        parts.join("\n\n")
    }
}

/// Format a missed call stub entry stored without a `WebMessageInfo.message` body.
fn missed_call_stub_label(stub: wa::web_message_info::StubType) -> Option<&'static str> {
    use wa::web_message_info::StubType;
    match stub {
        StubType::CALL_MISSED_VOICE | StubType::CALL_MISSED_GROUP_VOICE => {
            Some("📞 Missed voice call")
        }
        StubType::CALL_MISSED_VIDEO | StubType::CALL_MISSED_GROUP_VIDEO => {
            Some("📹 Missed video call")
        }
        _ => None,
    }
}

/// Backfill subscribed WhatsApp Channels (names + mute flags) and verified business names.
async fn sync_channels_and_verified_names(
    client: &Arc<Client>,
    state: &Arc<RwLock<WaEngineState>>,
    proxy: &tao::event_loop::EventLoopProxy<crate::UserAppEvent>,
) {
    let now_secs = now_unix_secs();
    let mut updated_any = false;

    // 1. Subscribed Channels (`@newsletter`)
    match client.newsletter().list_subscribed().await {
        Ok(channels) => {
            let mut s = state.write().await;
            let mut chats_to_upsert = Vec::new();
            for ch in channels {
                let raw = ch.jid.to_string();
                let jid = strip_device_suffix(&raw);
                let trimmed_name = ch.name.trim();
                let ch_name = if trimmed_name.is_empty() {
                    None
                } else {
                    Some(trimmed_name.to_string())
                };
                if let Some(ref name) = ch_name {
                    s.pushnames.insert(jid.clone(), name.clone());
                    s.pushnames.insert(raw_user_part(&jid).to_string(), name.clone());
                }
                let entry = s.chats.entry(jid.clone()).or_insert_with(|| ChatContact {
                    jid: jid.clone(),
                    name: ch_name.clone().unwrap_or_else(|| "WhatsApp Channel".to_string()),
                    address_book_name: None,
                    push_name: ch_name.clone(),
                    avatar_url: None,
                    last_message: None,
                    timestamp: 0,
                    unread_count: 0,
                    is_pinned: false,
                    is_online: false,
                    is_group: false,
                    is_channel: true,
                    archived: false,
                    muted: ch.muted.unwrap_or(false),
                    is_self: false,
                    group_meta_failed: false,
                    parent_group_jid: None,
                    is_parent_group: false,
                    is_announcement_group: false,
                });
                let mut changed = !entry.is_channel;
                entry.is_channel = true;
                if let Some(name) = ch_name {
                    if entry.name != name {
                        entry.name = name.clone();
                        entry.push_name = Some(name);
                        changed = true;
                    }
                }
                if let Some(m) = ch.muted {
                    if entry.muted != m {
                        entry.muted = m;
                        changed = true;
                    }
                }
                if changed {
                    chats_to_upsert.push(chat_to_db(entry));
                    updated_any = true;
                }
            }
            if !chats_to_upsert.is_empty() {
                let _ = s.db.upsert_chats(&chats_to_upsert);
            }
            println!("[Lotus WA] Subscribed channels sync updated {} entries", chats_to_upsert.len());
        }
        Err(e) => {
            println!("[Lotus WA] Subscribed channels sync failed: {}", e);
        }
    }

    // 2. Verified business & push names for unnamed 1:1 chats (`@s.whatsapp.net`)
    // Keep this to at most one batch of 50 per connect so WhatsApp usync never hits 429 rate-limit.
    let unnamed_jids: Vec<Jid> = {
        let s = state.read().await;
        let mut candidates: Vec<(String, u64)> = s
            .chats
            .values()
            .filter(|c| {
                !c.is_group
                    && !c.is_channel
                    && !c.is_self
                    && c.jid.ends_with("@s.whatsapp.net")
                    && c.address_book_name.is_none()
                    && looks_like_bare_id(&c.name)
            })
            .map(|c| (c.jid.clone(), c.timestamp))
            .collect();
        candidates.sort_by(|a, b| b.1.cmp(&a.1));
        candidates
            .into_iter()
            .take(50)
            .filter_map(|(j, _)| j.parse::<Jid>().ok())
            .collect()
    };

    if !unnamed_jids.is_empty() {
        let mut resolved_verified = 0usize;
        for chunk in unnamed_jids.chunks(50) {
            match client.contacts().get_user_info(chunk).await {
                Ok(info_map) => {
                    let mut s = state.write().await;
                    let mut contacts_to_upsert = Vec::new();
                    let mut chats_to_upsert = Vec::new();
                    for (jid_key, info) in info_map {
                        if let (Some(lid), Some(pn)) = (&info.lid, &info.pn_jid) {
                            learn_lid_pn_and_merge(&mut s, &lid.to_string(), &pn.to_string());
                        }
                        let raw_str = strip_device_suffix(&jid_key.to_string());
                        let canonical = canonicalize_jid(&raw_str, &s.lid_pn_map);
                        let vname = info
                            .verified_name
                            .as_ref()
                            .and_then(|vn| sanitize_pushname(vn.name.as_deref()))
                            .or_else(|| {
                                info.username
                                    .as_deref()
                                    .and_then(|u| sanitize_pushname(Some(u)))
                            });
                        if let Some(name) = vname {
                            s.pushnames.insert(canonical.clone(), name.clone());
                            s.pushnames.insert(raw_user_part(&canonical).to_string(), name.clone());
                            let c_entry = s.contacts.entry(canonical.clone()).or_insert_with(|| DbContact {
                                jid: canonical.clone(),
                                full_name: None,
                                first_name: None,
                                push_name: None,
                                updated_at: now_secs,
                            });
                            if c_entry.push_name.as_deref() != Some(name.as_str()) {
                                c_entry.push_name = Some(name.clone());
                                c_entry.updated_at = now_secs;
                                contacts_to_upsert.push(c_entry.clone());
                            }
                            backfill_names_for_jid(&mut s, &canonical);
                            if let Some(chat) = s.chats.get(&canonical) {
                                chats_to_upsert.push(chat_to_db(chat));
                            }
                            resolved_verified += 1;
                            updated_any = true;
                        }
                    }
                    if !contacts_to_upsert.is_empty() {
                        let _ = s.db.upsert_contacts(&contacts_to_upsert);
                    }
                    if !chats_to_upsert.is_empty() {
                        let _ = s.db.upsert_chats(&chats_to_upsert);
                    }
                }
                Err(e) => {
                    println!("[Lotus WA] UserInfo verified_name batch failed: {}", e);
                    break;
                }
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(250)).await;
        }
        println!("[Lotus WA] Resolved {} verified business / username contacts", resolved_verified);
    }

    if updated_any {
        let s = state.read().await;
        emit_chat_list(proxy, &s.chats);
        let entries = build_contact_entries(&s);
        let _ = proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Contacts(entries)));
    }
}

fn call_summary_text(is_video: bool, outcome: &str, duration_secs: u64) -> String {
    let kind = if is_video { "Video call" } else { "Voice call" };
    match outcome {
        "missed" => format!("Missed {}", kind.to_lowercase()),
        "rejected" => format!("Declined {}", kind.to_lowercase()),
        "cancelled" => format!("Cancelled {}", kind.to_lowercase()),
        "accepted_elsewhere" => format!("{} answered elsewhere", kind),
        "failed" => format!("Failed {}", kind.to_lowercase()),
        _ => {
            if duration_secs > 0 {
                let mins = duration_secs / 60;
                let secs = duration_secs % 60;
                if mins > 0 {
                    format!("{} ({}m {}s)", kind, mins, secs)
                } else {
                    format!("{} ({}s)", kind, secs)
                }
            } else {
                kind.to_string()
            }
        }
    }
}

fn record_call_entry(
    s: &mut WaEngineState,
    proxy: &tao::event_loop::EventLoopProxy<crate::UserAppEvent>,
    call: CallEntry,
    also_inline_msg: bool,
) {
    let _ = s.db.upsert_call(&call_to_db(&call));
    if let Some(existing) = s.calls.iter_mut().find(|c| c.id == call.id) {
        *existing = call.clone();
    } else {
        s.calls.push(call.clone());
    }
    s.calls.sort_by(|a, b| b.timestamp.cmp(&a.timestamp));
    if s.calls.len() > 500 {
        s.calls.truncate(500);
    }
    if also_inline_msg {
        let _ = proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::NewCall(call.clone())));
    }

    if also_inline_msg {
        let chat_jid = call.chat_jid.clone();
        let text = call_summary_text(call.is_video, &call.outcome, call.duration_secs);
        let msg_id = format!("call_{}", call.id);
        let from_me = call.direction == "outgoing";
        let item = ChatMessageItem {
            id: msg_id.clone(),
            chat_jid: chat_jid.clone(),
            sender_jid: call.caller_jid.clone(),
            sender_name: call.caller_name.clone(),
            text: text.clone(),
            timestamp: call.timestamp,
            from_me,
            status: "read".to_string(),
            media_type: Some("call".to_string()),
            media_duration: if call.duration_secs > 0 {
                Some(call.duration_secs as f32)
            } else {
                None
            },
            thumbnail_data: None,
            file_name: None,
            file_size: None,
            media_url: None,
            reactions: Vec::new(),
            starred: false,
        };
        let list = s.messages.entry(chat_jid.clone()).or_default();
        if let Some(pos) = list.iter().position(|m| m.id == msg_id) {
            list[pos] = item.clone();
        } else {
            list.push(item.clone());
            list.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));
        }
        let _ = s.db.upsert_message(&msg_to_db(&item));

        let is_group = chat_jid.ends_with("@g.us");
        let is_channel = chat_jid.ends_with("@newsletter");
        let is_self = is_self_chat(&chat_jid, &s.self_jids);
        let resolved_name = resolve_chat_display_name(
            &chat_jid,
            None,
            &s.contacts,
            &s.pushnames,
            &s.lid_pn_map,
            &s.self_jids,
            s.push_name.as_deref(),
        );
        let db_chat_opt = {
            let entry = s.chats.entry(chat_jid.clone()).or_insert_with(|| ChatContact {
                jid: chat_jid.clone(),
                name: resolved_name,
                address_book_name: lookup_address_book_name(&chat_jid, &s.contacts, &s.lid_pn_map),
                push_name: None,
                avatar_url: None,
                last_message: Some(text.clone()),
                timestamp: call.timestamp,
                unread_count: 0,
                is_pinned: false,
                is_online: false,
                is_group,
                is_channel,
                archived: false,
                muted: false,
                is_self,
                group_meta_failed: false,
                parent_group_jid: None,
                is_parent_group: false,
                is_announcement_group: false,
            });
            if call.timestamp >= entry.timestamp {
                entry.timestamp = call.timestamp;
                entry.last_message = Some(text);
                Some(chat_to_db(entry))
            } else {
                None
            }
        };
        if let Some(dc) = db_chat_opt {
            let _ = s.db.upsert_chat(&dc);
        }
        let _ = proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::NewMessage(item)));
        emit_chat_list(proxy, &s.chats);
    }
}

fn chat_to_db(c: &ChatContact) -> DbChat {
    DbChat {
        jid: c.jid.clone(),
        name: c.name.clone(),
        address_book_name: c.address_book_name.clone(),
        push_name: sanitize_pushname(c.push_name.as_deref()),
        avatar_url: c.avatar_url.clone(),
        last_message: c.last_message.clone(),
        timestamp: c.timestamp,
        unread_count: c.unread_count,
        is_pinned: c.is_pinned,
        is_online: c.is_online,
        is_group: c.is_group,
        is_channel: c.is_channel,
        archived: c.archived,
        muted: c.muted,
        is_self: c.is_self,
        group_meta_failed: c.group_meta_failed,
        parent_group_jid: c.parent_group_jid.clone(),
        is_parent_group: c.is_parent_group,
        is_announcement_group: c.is_announcement_group,
    }
}

fn db_to_chat(d: DbChat) -> ChatContact {
    let push_name = sanitize_pushname(d.push_name.as_deref());
    let name = if d.address_book_name.is_none() && is_masked_pushname(&d.name) {
        if let Some(ref pn) = push_name {
            pn.clone()
        } else if d.jid.ends_with("@s.whatsapp.net") {
            format_phone_number(raw_user_part(&d.jid))
        } else {
            d.name
        }
    } else {
        d.name
    };
    ChatContact {
        jid: d.jid,
        name,
        address_book_name: d.address_book_name,
        push_name,
        avatar_url: d.avatar_url,
        last_message: d.last_message,
        timestamp: d.timestamp,
        unread_count: d.unread_count,
        is_pinned: d.is_pinned,
        is_online: d.is_online,
        is_group: d.is_group,
        is_channel: d.is_channel,
        archived: d.archived,
        muted: d.muted,
        is_self: d.is_self,
        group_meta_failed: d.group_meta_failed,
        parent_group_jid: d.parent_group_jid,
        is_parent_group: d.is_parent_group,
        is_announcement_group: d.is_announcement_group,
    }
}

fn call_to_db(c: &CallEntry) -> DbCall {
    DbCall {
        id: c.id.clone(),
        chat_jid: c.chat_jid.clone(),
        caller_jid: c.caller_jid.clone(),
        caller_name: c.caller_name.clone(),
        is_video: c.is_video,
        direction: c.direction.clone(),
        outcome: c.outcome.clone(),
        duration_secs: c.duration_secs,
        timestamp: c.timestamp,
    }
}

fn db_to_call(d: DbCall) -> CallEntry {
    CallEntry {
        id: d.id,
        chat_jid: d.chat_jid,
        caller_jid: d.caller_jid,
        caller_name: d.caller_name,
        is_video: d.is_video,
        direction: d.direction,
        outcome: d.outcome,
        duration_secs: d.duration_secs,
        timestamp: d.timestamp,
    }
}

fn msg_to_db(m: &ChatMessageItem) -> DbMessage {
    let reactions: Vec<DbReaction> = m
        .reactions
        .iter()
        .map(|r| DbReaction {
            sender: r.sender.clone(),
            emoji: r.emoji.clone(),
            from_me: r.from_me,
        })
        .collect();
    DbMessage {
        id: m.id.clone(),
        chat_jid: m.chat_jid.clone(),
        sender_jid: m.sender_jid.clone(),
        sender_name: m.sender_name.clone(),
        text: m.text.clone(),
        timestamp: m.timestamp,
        from_me: m.from_me,
        status: m.status.clone(),
        media_type: m.media_type.clone(),
        media_duration: m.media_duration,
        thumbnail_data: m.thumbnail_data.clone(),
        file_name: m.file_name.clone(),
        file_size: m.file_size,
        media_url: m.media_url.clone(),
        starred: m.starred,
        reactions_json: DbMessage::serialize_reactions(&reactions),
        quoted_id: None,
        quoted_sender: None,
        quoted_text: None,
        edited: false,
        revoked: false,
    }
}

fn db_to_msg(d: DbMessage) -> ChatMessageItem {
    let reactions = d
        .parsed_reactions()
        .into_iter()
        .map(|r| ReactionEntry {
            sender: r.sender,
            emoji: r.emoji,
            from_me: r.from_me,
        })
        .collect();
    ChatMessageItem {
        id: d.id,
        chat_jid: d.chat_jid,
        sender_jid: d.sender_jid,
        sender_name: d.sender_name,
        text: d.text,
        timestamp: d.timestamp,
        from_me: d.from_me,
        status: d.status,
        media_type: d.media_type,
        media_duration: d.media_duration,
        thumbnail_data: d.thumbnail_data,
        file_name: d.file_name,
        file_size: d.file_size,
        media_url: d.media_url,
        reactions,
        starred: d.starred,
    }
}

fn db_to_status(d: DbStatus) -> StatusPost {
    StatusPost {
        sender: d.sender_jid,
        name: d.sender_name,
        text: d.text,
        thumbnail: d.thumbnail,
        timestamp: d.timestamp,
    }
}

fn media_params_to_db(msg_id: &str, mp: &StoredMediaParams) -> DbMediaParams {
    DbMediaParams {
        msg_id: msg_id.to_string(),
        direct_path: mp.direct_path.clone(),
        media_key_b64: mp.media_key_b64.clone(),
        file_sha256_b64: mp.file_sha256_b64.clone(),
        file_enc_sha256_b64: mp.file_enc_sha256_b64.clone(),
        file_length: mp.file_length,
        media_type: mp.media_type.clone(),
        ext: mp.ext.clone(),
    }
}

fn db_to_media_params(d: DbMediaParams) -> StoredMediaParams {
    StoredMediaParams {
        direct_path: d.direct_path,
        media_key_b64: d.media_key_b64,
        file_sha256_b64: d.file_sha256_b64,
        file_enc_sha256_b64: d.file_enc_sha256_b64,
        file_length: d.file_length,
        media_type: d.media_type,
        ext: d.ext,
    }
}

fn looks_like_bare_id(name: &str) -> bool {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.contains('@') {
        return true;
    }
    trimmed
        .chars()
        .all(|c| c.is_ascii_digit() || c == '+' || c == '-' || c == ' ' || c == '(' || c == ')')
}

fn merge_two_chat_contacts(from_lid: ChatContact, to_pn: ChatContact) -> ChatContact {
    let name = if !looks_like_bare_id(&to_pn.name) {
        to_pn.name.clone()
    } else if !looks_like_bare_id(&from_lid.name) {
        from_lid.name.clone()
    } else if !to_pn.name.is_empty() {
        to_pn.name.clone()
    } else {
        from_lid.name.clone()
    };

    let (last_message, timestamp) =
        if from_lid.timestamp > to_pn.timestamp && from_lid.last_message.is_some() {
            (from_lid.last_message, from_lid.timestamp)
        } else {
            (
                to_pn.last_message.or(from_lid.last_message),
                to_pn.timestamp.max(from_lid.timestamp),
            )
        };

    ChatContact {
        jid: to_pn.jid,
        name,
        address_book_name: to_pn.address_book_name.or(from_lid.address_book_name),
        push_name: to_pn.push_name.or(from_lid.push_name),
        avatar_url: to_pn.avatar_url.or(from_lid.avatar_url),
        last_message,
        timestamp,
        unread_count: to_pn.unread_count.max(from_lid.unread_count),
        is_pinned: to_pn.is_pinned || from_lid.is_pinned,
        is_online: to_pn.is_online || from_lid.is_online,
        is_group: to_pn.is_group || from_lid.is_group,
        is_channel: to_pn.is_channel || from_lid.is_channel,
        archived: to_pn.archived || from_lid.archived,
        muted: to_pn.muted || from_lid.muted,
        is_self: to_pn.is_self || from_lid.is_self,
        group_meta_failed: to_pn.group_meta_failed || from_lid.group_meta_failed,
        parent_group_jid: to_pn.parent_group_jid.or(from_lid.parent_group_jid),
        is_parent_group: to_pn.is_parent_group || from_lid.is_parent_group,
        is_announcement_group: to_pn.is_announcement_group || from_lid.is_announcement_group,
    }
}

/// Merge an `@lid` chat, its messages, and its contact metadata into its canonical `@s.whatsapp.net` JID.
fn merge_in_memory_lid_into_pn(s: &mut WaEngineState, from_lid: &str, to_pn: &str) -> bool {
    if from_lid.is_empty() || to_pn.is_empty() || from_lid == to_pn {
        return false;
    }
    let mut merged_anything = false;

    if let Some(mut lid_chat) = s.chats.remove(from_lid) {
        merged_anything = true;
        lid_chat.jid = to_pn.to_string();
        if let Some(pn_chat) = s.chats.remove(to_pn) {
            s.chats
                .insert(to_pn.to_string(), merge_two_chat_contacts(lid_chat, pn_chat));
        } else {
            s.chats.insert(to_pn.to_string(), lid_chat);
        }
    }

    if let Some(lid_msgs) = s.messages.remove(from_lid) {
        merged_anything = true;
        let dest = s.messages.entry(to_pn.to_string()).or_default();
        for mut m in lid_msgs {
            m.chat_jid = to_pn.to_string();
            if strip_device_suffix(&m.sender_jid) == from_lid {
                m.sender_jid = to_pn.to_string();
            }
            if let Some(existing) = dest.iter_mut().find(|em| em.id == m.id) {
                existing.starred = existing.starred || m.starred;
                if existing.media_url.is_none() {
                    existing.media_url = m.media_url;
                }
                if existing.reactions.is_empty() && !m.reactions.is_empty() {
                    existing.reactions = m.reactions;
                }
            } else {
                dest.push(m);
            }
        }
        dest.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));
    }

    if let Some(lid_contact) = s.contacts.remove(from_lid) {
        let entry = s.contacts.entry(to_pn.to_string()).or_insert_with(|| DbContact {
            jid: to_pn.to_string(),
            full_name: None,
            first_name: None,
            push_name: None,
            updated_at: 0,
        });
        if entry.full_name.as_deref().unwrap_or("").is_empty() {
            entry.full_name = lid_contact.full_name;
        }
        if entry.first_name.as_deref().unwrap_or("").is_empty() {
            entry.first_name = lid_contact.first_name;
        }
        if entry.push_name.as_deref().unwrap_or("").is_empty() {
            entry.push_name = lid_contact.push_name;
        }
        entry.updated_at = entry.updated_at.max(lid_contact.updated_at);
    }

    if let Some(pname) = s.pushnames.get(from_lid).cloned() {
        s.pushnames.entry(to_pn.to_string()).or_insert(pname);
    }

    if s.on_demand_requested.remove(from_lid) {
        s.on_demand_requested.insert(to_pn.to_string());
    }

    // Re-resolve chat name on target after merge
    let resolved_name = resolve_chat_display_name(
        to_pn,
        None,
        &s.contacts,
        &s.pushnames,
        &s.lid_pn_map,
        &s.self_jids,
        s.push_name.as_deref(),
    );
    if let Some(c) = s.chats.get_mut(to_pn) {
        if !c.is_group && !c.is_channel {
            c.name = resolved_name;
        }
    }

    merged_anything
}

/// Record a `(lid, pn)` pair in `lid_pn_map`, persist it to `ChatDb`, and merge any split chats/messages.
fn learn_lid_pn_and_merge(s: &mut WaEngineState, lid_raw: &str, pn_raw: &str) -> bool {
    let lid_user = raw_user_part(lid_raw.trim());
    let pn_user = raw_user_part(pn_raw.trim());
    if lid_user.is_empty()
        || pn_user.is_empty()
        || lid_user == pn_user
        || !lid_user.chars().all(|c| c.is_ascii_digit())
        || !pn_user.chars().all(|c| c.is_ascii_digit())
    {
        return false;
    }

    let lid_jid = format!("{}@lid", lid_user);
    let pn_jid = format!("{}@s.whatsapp.net", pn_user);

    let already_mapped = s
        .lid_pn_map
        .get(&lid_jid)
        .map(|existing| existing == &pn_jid)
        .unwrap_or(false);

    s.lid_pn_map.insert(lid_jid.clone(), pn_jid.clone());
    s.lid_pn_map.insert(lid_user.to_string(), pn_jid.clone());

    if is_self_chat(&lid_jid, &s.self_jids) || is_self_chat(&pn_jid, &s.self_jids) {
        s.self_jids.insert(lid_jid.clone());
        s.self_jids.insert(lid_user.to_string());
        s.self_jids.insert(pn_jid.clone());
        s.self_jids.insert(pn_user.to_string());
    }

    if !already_mapped {
        let _ = s.db.upsert_lid_pn(&lid_jid, &pn_jid);
    }

    let merged_mem = merge_in_memory_lid_into_pn(s, &lid_jid, &pn_jid);
    let merged_db = if !already_mapped || merged_mem {
        s.db.merge_chat_jid(&lid_jid, &pn_jid)
            .map(|st| st.chat_merged || st.moved_messages > 0 || st.deduplicated_messages > 0)
            .unwrap_or(false)
    } else {
        false
    };

    !already_mapped || merged_mem || merged_db
}

/// Query `lid_pn_mapping` from SQLite `session.db` if present.
fn load_lid_mappings_from_sqlite() -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    let db_path = get_session_dir().join("session.db");
    if !db_path.exists() {
        return pairs;
    }

    if let Ok(output) = std::process::Command::new("/usr/bin/sqlite3")
        .arg(&db_path)
        .arg("-cmd")
        .arg(".mode list")
        .arg("SELECT lid, phone_number FROM lid_pn_mapping;")
        .output()
    {
        if output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            for line in stdout.lines() {
                let parts: Vec<&str> = line.split('|').collect();
                if parts.len() == 2 {
                    let lid_user = raw_user_part(parts[0].trim().trim_matches('\''));
                    let pn_user = raw_user_part(parts[1].trim().trim_matches('\''));
                    if !lid_user.is_empty() && !pn_user.is_empty() {
                        pairs.push((
                            format!("{}@lid", lid_user),
                            format!("{}@s.whatsapp.net", pn_user),
                        ));
                    }
                }
            }
        }
    }
    pairs
}

/// Format raw phone number into clean readable format (e.g. +1 (555) 123-4567)
fn format_phone_number(raw: &str) -> String {
    let cleaned: String = raw.chars().filter(|c| c.is_ascii_digit()).collect();
    if cleaned.starts_with("91") && cleaned.len() == 12 {
        format!("+91 {} {}", &cleaned[2..7], &cleaned[7..])
    } else if cleaned.starts_with('1') && cleaned.len() == 11 {
        format!("+1 ({}) {}-{}", &cleaned[1..4], &cleaned[4..7], &cleaned[7..])
    } else if cleaned.len() >= 10 {
        format!("+{}", cleaned)
    } else if !raw.is_empty() {
        raw.to_string()
    } else {
        "WhatsApp Contact".to_string()
    }
}

fn address_book_name_of(contact: &DbContact) -> Option<String> {
    contact
        .full_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            contact
                .first_name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .map(str::to_string)
}

fn lookup_address_book_name(
    jid: &str,
    contacts: &HashMap<String, DbContact>,
    lid_to_pn: &HashMap<String, String>,
) -> Option<String> {
    let raw_id = raw_user_part(jid);
    if let Some(ab) = contacts
        .get(jid)
        .or_else(|| contacts.get(raw_id))
        .and_then(address_book_name_of)
    {
        return Some(ab);
    }
    if let Some(pn) = lid_to_pn.get(jid).or_else(|| lid_to_pn.get(raw_id)) {
        let pn_jid = format!("{}@s.whatsapp.net", raw_user_part(pn));
        if let Some(ab) = contacts.get(&pn_jid).and_then(address_book_name_of) {
            return Some(ab);
        }
    }
    None
}

fn self_chat_label(self_push_name: Option<&str>) -> String {
    match self_push_name.map(str::trim).filter(|s| !s.is_empty()) {
        Some(name) => format!("{} (You)", name),
        None => "You".to_string(),
    }
}

/// Resolve a clean display name for a contact or chat JID.
/// Precedence for 1:1 contacts:
/// 1. Self-chat -> `"<push_name> (You)"` or `"You"`
/// 2. Address-book `full_name` / `first_name`
/// 3. `explicit_name` (from conversation / sync)
/// 4. Pushname (`contacts.push_name` or `pushnames` map)
/// 5. Formatted phone number (via LID->PN mapping or PN JID)
fn resolve_chat_display_name(
    jid: &str,
    explicit_name: Option<&str>,
    contacts: &HashMap<String, DbContact>,
    pushnames: &HashMap<String, String>,
    lid_to_pn: &HashMap<String, String>,
    self_jids: &HashSet<String>,
    self_push_name: Option<&str>,
) -> String {
    if is_self_chat(jid, self_jids) {
        return self_chat_label(self_push_name);
    }

    let raw_id = raw_user_part(jid);

    if jid.ends_with("@newsletter") {
        if let Some(name) = explicit_name.map(str::trim).filter(|s| !s.is_empty()) {
            return name.to_string();
        }
        if let Some(name) = pushnames
            .get(jid)
            .or_else(|| pushnames.get(raw_id))
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            return name.to_string();
        }
        return "WhatsApp Channel".to_string();
    }

    if jid.ends_with("@g.us") {
        if let Some(name) = explicit_name.map(str::trim).filter(|s| !s.is_empty()) {
            return name.to_string();
        }
        if let Some(name) = pushnames
            .get(jid)
            .or_else(|| pushnames.get(raw_id))
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            return name.to_string();
        }
        return "WhatsApp Group".to_string();
    }

    if jid == "status@broadcast" || jid.ends_with("@broadcast") {
        return "Status Updates".to_string();
    }

    // 1. Address-book contact name (`full_name` > `first_name`)
    if let Some(ab_name) = lookup_address_book_name(jid, contacts, lid_to_pn) {
        return ab_name;
    }

    // 2. Explicit name from conversation proto (ignore masked pushnames like "+91∙∙∙∙∙∙∙∙78")
    if let Some(name) = explicit_name
        .map(str::trim)
        .filter(|s| !s.is_empty() && !is_masked_pushname(s))
    {
        return name.to_string();
    }

    // 3. Pushname lookup (contact record or pushnames map)
    if let Some(pname) = contacts
        .get(jid)
        .and_then(|c| c.push_name.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty() && !is_masked_pushname(s))
    {
        return pname.to_string();
    }

    if let Some(pname) = pushnames
        .get(jid)
        .or_else(|| pushnames.get(raw_id))
        .map(|s| s.trim())
        .filter(|s| !s.is_empty() && !is_masked_pushname(s))
    {
        return pname.to_string();
    }

    // 4. LID mapping lookup (mapped PN pushname > formatted phone)
    if let Some(pn) = lid_to_pn.get(jid).or_else(|| lid_to_pn.get(raw_id)) {
        let pn_raw = raw_user_part(pn);
        let pn_jid = format!("{}@s.whatsapp.net", pn_raw);
        if let Some(pname) = contacts
            .get(&pn_jid)
            .and_then(|c| c.push_name.as_deref())
            .or_else(|| pushnames.get(&pn_jid).map(|s| s.as_str()))
            .or_else(|| pushnames.get(pn_raw).map(|s| s.as_str()))
            .map(str::trim)
            .filter(|s| !s.is_empty() && !is_masked_pushname(s))
        {
            return pname.to_string();
        }
        return format_phone_number(pn_raw);
    }

    // 5. Phone number JID
    if jid.ends_with("@s.whatsapp.net") {
        return format_phone_number(raw_id);
    }

    // Only format as phone if it's purely digits and not a WhatsApp 120363 group/channel prefix
    if raw_id.len() >= 10 && raw_id.chars().all(|c| c.is_ascii_digit()) && !raw_id.starts_with("120363") {
        return format_phone_number(raw_id);
    }

    raw_id.to_string()
}

/// Re-resolve chat and message sender display names for a specific JID after contact/pushname updates.
fn backfill_names_for_jid(s: &mut WaEngineState, target_jid: &str) {
    let canonical = canonicalize_jid(target_jid, &s.lid_pn_map);
    let ab_name = lookup_address_book_name(&canonical, &s.contacts, &s.lid_pn_map);
    let push_name = sanitize_pushname(
        s.contacts
            .get(&canonical)
            .and_then(|c| c.push_name.as_deref())
            .or_else(|| s.pushnames.get(&canonical).map(|v| v.as_str())),
    );
    let resolved = resolve_chat_display_name(
        &canonical,
        None,
        &s.contacts,
        &s.pushnames,
        &s.lid_pn_map,
        &s.self_jids,
        s.push_name.as_deref(),
    );

    if let Some(c) = s.chats.get_mut(&canonical) {
        if !c.is_group && !c.is_channel {
            c.name = resolved.clone();
            if ab_name.is_some() {
                c.address_book_name = ab_name.clone();
            }
            if push_name.is_some() {
                c.push_name = push_name.clone();
            }
            let _ = s.db.update_chat_name_fields(
                &canonical,
                &c.name,
                c.address_book_name.as_deref(),
                c.push_name.as_deref(),
            );
        }
    }

    // Also refresh sender_name on existing messages from this sender (e.g. inside group chats)
    let mut updated_msgs = Vec::new();
    for msgs in s.messages.values_mut() {
        for m in msgs.iter_mut() {
            if !m.from_me && canonicalize_jid(&m.sender_jid, &s.lid_pn_map) == canonical {
                if m.sender_name != resolved {
                    m.sender_name = resolved.clone();
                    updated_msgs.push(msg_to_db(m));
                }
            }
        }
    }
    if !updated_msgs.is_empty() {
        let _ = s.db.upsert_messages(&updated_msgs);
    }
}

fn build_contact_entries(s: &WaEngineState) -> Vec<ContactEntry> {
    let mut seen: HashMap<String, ContactEntry> = HashMap::new();

    // Helper to consider one candidate JID
    let mut consider = |raw_jid: &str,
                        explicit: Option<&str>,
                        push: Option<&str>| {
        let canonical = canonicalize_jid(raw_jid, &s.lid_pn_map);
        if canonical.is_empty()
            || !canonical.contains('@')
            || canonical.ends_with("@g.us")
            || canonical.ends_with("@newsletter")
            || canonical.ends_with("@broadcast")
            || is_self_chat(&canonical, &s.self_jids)
        {
            return;
        }
        // Only expose individual @s.whatsapp.net or unmapped @lid JIDs
        if !canonical.ends_with("@s.whatsapp.net") && !canonical.ends_with("@lid") {
            return;
        }
        let name = resolve_chat_display_name(
            &canonical,
            explicit,
            &s.contacts,
            &s.pushnames,
            &s.lid_pn_map,
            &s.self_jids,
            s.push_name.as_deref(),
        );
        let phone = if canonical.ends_with("@s.whatsapp.net") {
            format_phone_number(raw_user_part(&canonical))
        } else {
            raw_user_part(&canonical).to_string()
        };
        let push_name = sanitize_pushname(push)
            .or_else(|| {
                s.contacts
                    .get(&canonical)
                    .and_then(|c| sanitize_pushname(c.push_name.as_deref()))
            })
            .or_else(|| sanitize_pushname(s.pushnames.get(&canonical).map(|v| v.as_str())));

        seen.entry(canonical.clone())
            .and_modify(|e| {
                if looks_like_bare_id(&e.name) && !looks_like_bare_id(&name) {
                    e.name = name.clone();
                }
                if e.push_name.is_none() {
                    e.push_name = push_name.clone();
                }
            })
            .or_insert(ContactEntry {
                jid: canonical,
                name,
                phone,
                push_name,
            });
    };

    for (jid, contact) in &s.contacts {
        consider(
            jid,
            address_book_name_of(contact).as_deref(),
            contact.push_name.as_deref(),
        );
    }
    for (jid, chat) in &s.chats {
        if !chat.is_group && !chat.is_channel && !chat.is_self {
            consider(jid, Some(&chat.name), chat.push_name.as_deref());
        }
    }

    let mut out: Vec<ContactEntry> = seen.into_values().collect();
    out.sort_by(|a, b| {
        a.name
            .to_lowercase()
            .cmp(&b.name.to_lowercase())
            .then_with(|| a.jid.cmp(&b.jid))
    });
    out
}

/// Extract attachment or link preview thumbnail as Base64 Data URL
fn encode_jpeg_thumb_opt(bytes: Option<&[u8]>) -> Option<String> {
    use base64::Engine;
    bytes.and_then(|b| {
        if !b.is_empty() {
            Some(format!(
                "data:image/jpeg;base64,{}",
                base64::engine::general_purpose::STANDARD.encode(b)
            ))
        } else {
            None
        }
    })
}

fn thumbnail_of(msg: &wa::Message) -> Option<String> {
    let base = unwrap_deep_message(msg);
    if let Some(image) = base.image_message.as_option() {
        return encode_jpeg_thumb_opt(image.jpeg_thumbnail.as_deref());
    }
    if let Some(video) = base.video_message.as_option() {
        return encode_jpeg_thumb_opt(video.jpeg_thumbnail.as_deref());
    }
    if let Some(ptv) = base.ptv_message.as_option() {
        return encode_jpeg_thumb_opt(ptv.jpeg_thumbnail.as_deref());
    }
    if let Some(document) = base.document_message.as_option() {
        return encode_jpeg_thumb_opt(document.jpeg_thumbnail.as_deref());
    }
    if let Some(location) = base.location_message.as_option() {
        return encode_jpeg_thumb_opt(location.jpeg_thumbnail.as_deref());
    }
    if let Some(live_loc) = base.live_location_message.as_option() {
        return encode_jpeg_thumb_opt(live_loc.jpeg_thumbnail.as_deref());
    }
    if let Some(text) = base.extended_text_message.as_option() {
        return encode_jpeg_thumb_opt(text.jpeg_thumbnail.as_deref());
    }
    if let Some(gi) = base.group_invite_message.as_option() {
        return encode_jpeg_thumb_opt(gi.jpeg_thumbnail.as_deref());
    }
    if let Some(ni) = base.newsletter_admin_invite_message.as_option() {
        return encode_jpeg_thumb_opt(ni.jpeg_thumbnail.as_deref());
    }
    if let Some(ord) = base.order_message.as_option() {
        return encode_jpeg_thumb_opt(ord.thumbnail.as_deref());
    }
    if let Some(prod) = base.product_message.as_option() {
        if let Some(p) = prod.product.as_option().and_then(|p| p.product_image.as_option()) {
            return encode_jpeg_thumb_opt(p.jpeg_thumbnail.as_deref());
        }
        if let Some(c) = prod.catalog.as_option().and_then(|c| c.catalog_image.as_option()) {
            return encode_jpeg_thumb_opt(c.jpeg_thumbnail.as_deref());
        }
    }
    if let Some(inter) = base.interactive_message.as_option() {
        if let Some(hdr) = inter.header.as_option() {
            if let Some(media) = hdr.media.as_ref() {
                use wa::message::interactive_message::header::Media;
                match media {
                    Media::ImageMessage(img) => return encode_jpeg_thumb_opt(img.jpeg_thumbnail.as_deref()),
                    Media::VideoMessage(vid) => return encode_jpeg_thumb_opt(vid.jpeg_thumbnail.as_deref()),
                    Media::DocumentMessage(doc) => return encode_jpeg_thumb_opt(doc.jpeg_thumbnail.as_deref()),
                    Media::LocationMessage(loc) => return encode_jpeg_thumb_opt(loc.jpeg_thumbnail.as_deref()),
                    Media::JpegThumbnail(bytes) => return encode_jpeg_thumb_opt(Some(bytes.as_slice())),
                    Media::ProductMessage(prod) => {
                        if let Some(p) = prod.product.as_option().and_then(|p| p.product_image.as_option()) {
                            return encode_jpeg_thumb_opt(p.jpeg_thumbnail.as_deref());
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    if let Some(btn) = base.buttons_message.as_option() {
        if let Some(hdr) = btn.header.as_ref() {
            use wa::message::buttons_message::Header;
            match hdr {
                Header::ImageMessage(img) => return encode_jpeg_thumb_opt(img.jpeg_thumbnail.as_deref()),
                Header::VideoMessage(vid) => return encode_jpeg_thumb_opt(vid.jpeg_thumbnail.as_deref()),
                Header::DocumentMessage(doc) => return encode_jpeg_thumb_opt(doc.jpeg_thumbnail.as_deref()),
                Header::LocationMessage(loc) => return encode_jpeg_thumb_opt(loc.jpeg_thumbnail.as_deref()),
                Header::Text(_) => {}
                _ => {}
            }
        }
    }
    if let Some(tpl) = base.template_message.as_option() {
        let hyd = tpl.hydrated_template.as_option().or_else(|| {
            if let Some(wa::message::template_message::Format::HydratedFourRowTemplate(h)) = tpl.format.as_ref() {
                Some(h)
            } else {
                None
            }
        });
        if let Some(h) = hyd {
            if let Some(title) = h.title.as_ref() {
                use wa::message::template_message::hydrated_four_row_template::Title;
                match title {
                    Title::ImageMessage(img) => return encode_jpeg_thumb_opt(img.jpeg_thumbnail.as_deref()),
                    Title::VideoMessage(vid) => return encode_jpeg_thumb_opt(vid.jpeg_thumbnail.as_deref()),
                    Title::DocumentMessage(doc) => return encode_jpeg_thumb_opt(doc.jpeg_thumbnail.as_deref()),
                    Title::LocationMessage(loc) => return encode_jpeg_thumb_opt(loc.jpeg_thumbnail.as_deref()),
                    Title::HydratedTitleText(_) => {}
                    _ => {}
                }
            }
        }
        if let Some(wa::message::template_message::Format::FourRowTemplate(f)) = tpl.format.as_ref() {
            if let Some(title) = f.title.as_ref() {
                use wa::message::template_message::four_row_template::Title;
                match title {
                    Title::ImageMessage(img) => return encode_jpeg_thumb_opt(img.jpeg_thumbnail.as_deref()),
                    Title::VideoMessage(vid) => return encode_jpeg_thumb_opt(vid.jpeg_thumbnail.as_deref()),
                    Title::DocumentMessage(doc) => return encode_jpeg_thumb_opt(doc.jpeg_thumbnail.as_deref()),
                    Title::LocationMessage(loc) => return encode_jpeg_thumb_opt(loc.jpeg_thumbnail.as_deref()),
                    Title::HighlyStructuredMessage(_) => {}
                    _ => {}
                }
            }
        }
    }
    None
}

fn format_hydrated_template(h: &wa::message::template_message::HydratedFourRowTemplate) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(title) = h.title.as_ref() {
        if let wa::message::template_message::hydrated_four_row_template::Title::HydratedTitleText(t) = title {
            let trimmed = t.trim();
            if !trimmed.is_empty() {
                parts.push(trimmed.to_string());
            }
        }
    }
    if let Some(content) = h.hydrated_content_text.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        parts.push(content.to_string());
    }
    if let Some(footer) = h.hydrated_footer_text.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        parts.push(footer.to_string());
    }
    parts.join("\n")
}

fn format_interactive_message(inter: &wa::message::InteractiveMessage) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(hdr) = inter.header.as_option() {
        if let Some(t) = hdr.title.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            parts.push(t.to_string());
        }
        if let Some(sub) = hdr.subtitle.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            parts.push(sub.to_string());
        }
    }
    if let Some(body) = inter.body.as_option().and_then(|b| b.text.as_deref()).map(str::trim).filter(|s| !s.is_empty()) {
        parts.push(body.to_string());
    }
    if let Some(footer) = inter.footer.as_option().and_then(|f| f.text.as_deref()).map(str::trim).filter(|s| !s.is_empty()) {
        parts.push(footer.to_string());
    }
    if parts.is_empty() {
        if let Some(wa::message::interactive_message::InteractiveMessage::CarouselMessage(c)) = inter.interactive_message.as_ref() {
            if let Some(first) = c.cards.first() {
                return format_interactive_message(first);
            }
        }
    }
    parts.join("\n")
}

fn format_hsm_text(hsm: &wa::message::HighlyStructuredMessage) -> String {
    if let Some(hydrated) = hsm.hydrated_hsm.as_option() {
        let hyd = hydrated.hydrated_template.as_option().or_else(|| {
            if let Some(wa::message::template_message::Format::HydratedFourRowTemplate(h)) = hydrated.format.as_ref() {
                Some(h)
            } else {
                None
            }
        });
        if let Some(h) = hyd {
            let txt = format_hydrated_template(h);
            if !txt.is_empty() {
                return txt;
            }
        }
    }
    let params: Vec<&str> = hsm.params.iter().map(|s| s.trim()).filter(|s| !s.is_empty()).collect();
    if !params.is_empty() {
        return params.join(" ");
    }
    let lp: Vec<&str> = hsm.localizable_params.iter().filter_map(|p| p.default.as_deref()).map(str::trim).filter(|s| !s.is_empty()).collect();
    if !lp.is_empty() {
        return lp.join(" ");
    }
    if let Some(name) = hsm.element_name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        return format!("Template: {}", name.replace('_', " "));
    }
    String::new()
}

fn format_poll_text(poll: &wa::message::PollCreationMessage) -> String {
    let title = poll.name.as_deref().unwrap_or("Poll").trim();
    let opts: Vec<String> = poll
        .options
        .iter()
        .filter_map(|o| o.option_name.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("• {}", s))
        .collect();
    if opts.is_empty() {
        format!("📊 Poll: {}", title)
    } else {
        format!("📊 {}\n{}", title, opts.join("\n"))
    }
}

fn call_result_to_outcome(res: Option<wa::call_log_record::CallResult>) -> &'static str {
    use wa::call_log_record::CallResult;
    match res {
        Some(CallResult::CONNECTED) | None => "connected",
        Some(CallResult::REJECTED) => "rejected",
        Some(CallResult::CANCELLED) => "cancelled",
        Some(CallResult::ACCEPTEDELSEWHERE) => "accepted_elsewhere",
        Some(CallResult::MISSED) | Some(CallResult::ABANDONED) | Some(CallResult::UNAVAILABLE) => "missed",
        Some(CallResult::FAILED) | Some(CallResult::INVALID) => "failed",
        Some(CallResult::ONGOING) | Some(CallResult::UPCOMING) => "ongoing",
        Some(_) => "connected",
    }
}

fn call_log_message_label(cl: &wa::message::CallLogMessage) -> String {
    let is_video = cl.is_video.unwrap_or(false);
    let kind = if is_video { "Video call" } else { "Voice call" };
    use wa::message::call_log_message::CallOutcome;
    let prefix = match cl.call_outcome {
        Some(CallOutcome::MISSED) | Some(CallOutcome::SILENCED_BY_DND) | Some(CallOutcome::SILENCED_UNKNOWN_CALLER) => "Missed",
        Some(CallOutcome::REJECTED) => "Declined",
        Some(CallOutcome::FAILED) => "Failed",
        Some(CallOutcome::ACCEPTED_ELSEWHERE) => "Answered elsewhere",
        Some(CallOutcome::CONNECTED) | Some(CallOutcome::ONGOING) | None => "",
        Some(_) => "",
    };
    let dur = cl.duration_secs.unwrap_or(0);
    if prefix.is_empty() {
        if dur > 0 {
            let mins = dur / 60;
            let secs = dur % 60;
            if mins > 0 {
                format!("{} ({}m {}s)", kind, mins, secs)
            } else {
                format!("{} ({}s)", kind, secs)
            }
        } else {
            kind.to_string()
        }
    } else {
        format!("{} {}", prefix, kind.to_lowercase())
    }
}

/// Parse message content, media, thumbnails, duration, and file metadata
fn parse_message_payload(
    msg: &wa::Message,
) -> (
    String,
    Option<String>,
    Option<f32>,
    Option<String>,
    Option<String>,
    Option<u64>,
) {
    let base = unwrap_deep_message(msg);
    let thumb = thumbnail_of(base);

    if let Some(reply) = base.rich_response_message.as_option() {
        return (format_rich_response_message(reply), None, None, thumb, None, None);
    }

    if let Some(conv) = &base.conversation {
        let trimmed = conv.trim();
        if !trimmed.is_empty() {
            return (trimmed.to_string(), None, None, thumb, None, None);
        }
    }

    if let Some(ext) = base.extended_text_message.as_option() {
        if let Some(ref text) = ext.text {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                return (trimmed.to_string(), None, None, thumb, None, None);
            }
        }
    }

    if let Some(img) = base.image_message.as_option() {
        let caption = img.caption.as_deref().unwrap_or("").trim();
        let text = if caption.is_empty() { "📷 Photo" } else { caption };
        return (
            text.to_string(),
            Some("image".to_string()),
            None,
            thumb,
            None,
            img.file_length,
        );
    }

    if let Some(vid) = base.video_message.as_option() {
        let caption = vid.caption.as_deref().unwrap_or("").trim();
        let dur = vid.seconds.map(|s| s as f32);
        let text = if caption.is_empty() { "🎥 Video" } else { caption };
        return (
            text.to_string(),
            Some("video".to_string()),
            dur,
            thumb,
            None,
            vid.file_length,
        );
    }

    if let Some(ptv) = base.ptv_message.as_option() {
        let caption = ptv.caption.as_deref().unwrap_or("").trim();
        let dur = ptv.seconds.map(|s| s as f32);
        let text = if caption.is_empty() { "🎥 Video note" } else { caption };
        return (
            text.to_string(),
            Some("video".to_string()),
            dur,
            thumb,
            None,
            ptv.file_length,
        );
    }

    if let Some(aud) = base.audio_message.as_option() {
        let dur = aud.seconds.map(|s| s as f32);
        return (
            "🎤 Voice note".to_string(),
            Some("audio".to_string()),
            dur,
            None,
            None,
            aud.file_length,
        );
    }

    if let Some(doc) = base.document_message.as_option() {
        let caption = doc.caption.as_deref().unwrap_or("").trim();
        let title = doc
            .title
            .as_deref()
            .or(doc.file_name.as_deref())
            .unwrap_or("📄 Document")
            .trim();
        let text = if !caption.is_empty() {
            caption
        } else if title.is_empty() {
            "📄 Document"
        } else {
            title
        };
        return (
            text.to_string(),
            Some("document".to_string()),
            None,
            thumb,
            doc.file_name.clone(),
            doc.file_length,
        );
    }

    if base.sticker_message.is_set() {
        return (
            "💟 Sticker".to_string(),
            Some("sticker".to_string()),
            None,
            thumb,
            None,
            None,
        );
    }

    if base.sticker_pack_message.is_set() {
        let name = base
            .sticker_pack_message
            .as_option()
            .and_then(|s| s.name.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Sticker pack");
        return (
            format!("💟 {}", name),
            Some("sticker".to_string()),
            None,
            thumb,
            None,
            None,
        );
    }

    if let Some(c) = base.contact_message.as_option() {
        let name = c.display_name.as_deref().unwrap_or("Contact").trim();
        return (
            format!("👤 {}", name),
            Some("contact".to_string()),
            None,
            None,
            None,
            None,
        );
    }

    if let Some(ca) = base.contacts_array_message.as_option() {
        let name = ca.display_name.as_deref().unwrap_or("").trim();
        let count = ca.contacts.len();
        let text = if !name.is_empty() {
            format!("👥 {} ({} contacts)", name, count.max(1))
        } else {
            format!("👥 {} contacts", count.max(1))
        };
        return (text, Some("contact".to_string()), None, None, None, None);
    }

    if base.location_message.is_set() {
        let name = base
            .location_message
            .as_option()
            .and_then(|l| l.name.as_deref().or(l.address.as_deref()))
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let text = match name {
            Some(n) => format!("📍 {}", n),
            None => "📍 Location".to_string(),
        };
        return (text, Some("location".to_string()), None, thumb, None, None);
    }

    if let Some(ll) = base.live_location_message.as_option() {
        let cap = ll.caption.as_deref().unwrap_or("").trim();
        let text = if cap.is_empty() {
            "📍 Live location".to_string()
        } else {
            format!("📍 {}", cap)
        };
        return (text, Some("location".to_string()), None, thumb, None, None);
    }

    if let Some(tpl) = base.template_message.as_option() {
        let hyd = tpl.hydrated_template.as_option().or_else(|| {
            if let Some(wa::message::template_message::Format::HydratedFourRowTemplate(h)) = tpl.format.as_ref() {
                Some(h)
            } else {
                None
            }
        });
        let (media_type, file_name, file_len) = if let Some(h) = hyd {
            match h.title.as_ref() {
                Some(wa::message::template_message::hydrated_four_row_template::Title::ImageMessage(img)) => {
                    (Some("image".to_string()), None, img.file_length)
                }
                Some(wa::message::template_message::hydrated_four_row_template::Title::VideoMessage(vid)) => {
                    (Some("video".to_string()), None, vid.file_length)
                }
                Some(wa::message::template_message::hydrated_four_row_template::Title::DocumentMessage(doc)) => {
                    (Some("document".to_string()), doc.file_name.clone(), doc.file_length)
                }
                _ => (None, None, None),
            }
        } else {
            (None, None, None)
        };
        let text = if let Some(h) = hyd {
            format_hydrated_template(h)
        } else if let Some(wa::message::template_message::Format::InteractiveMessageTemplate(im)) = tpl.format.as_ref() {
            format_interactive_message(im)
        } else if let Some(wa::message::template_message::Format::FourRowTemplate(f)) = tpl.format.as_ref() {
            let mut parts = Vec::new();
            if let Some(c) = f.content.as_option() {
                let s = format_hsm_text(c);
                if !s.is_empty() {
                    parts.push(s);
                }
            }
            if let Some(ft) = f.footer.as_option() {
                let s = format_hsm_text(ft);
                if !s.is_empty() {
                    parts.push(s);
                }
            }
            parts.join("\n")
        } else {
            String::new()
        };
        let final_text = if text.is_empty() { "Template message".to_string() } else { text };
        return (final_text, media_type, None, thumb, file_name, file_len);
    }

    if let Some(hsm) = base.highly_structured_message.as_option() {
        let text = format_hsm_text(hsm);
        if !text.is_empty() {
            return (text, None, None, thumb, None, None);
        }
    }

    if let Some(inter) = base.interactive_message.as_option() {
        let (media_type, file_name, file_len) = if let Some(hdr) = inter.header.as_option() {
            use wa::message::interactive_message::header::Media;
            match hdr.media.as_ref() {
                Some(Media::ImageMessage(img)) => (Some("image".to_string()), None, img.file_length),
                Some(Media::VideoMessage(vid)) => (Some("video".to_string()), None, vid.file_length),
                Some(Media::DocumentMessage(doc)) => (Some("document".to_string()), doc.file_name.clone(), doc.file_length),
                _ => (None, None, None),
            }
        } else {
            (None, None, None)
        };
        let text = format_interactive_message(inter);
        let final_text = if text.is_empty() { "Interactive message".to_string() } else { text };
        return (final_text, media_type, None, thumb, file_name, file_len);
    }

    if let Some(btn) = base.buttons_message.as_option() {
        use wa::message::buttons_message::Header;
        let (media_type, file_name, file_len, hdr_text) = match btn.header.as_ref() {
            Some(Header::ImageMessage(img)) => (Some("image".to_string()), None, img.file_length, None),
            Some(Header::VideoMessage(vid)) => (Some("video".to_string()), None, vid.file_length, None),
            Some(Header::DocumentMessage(doc)) => (Some("document".to_string()), doc.file_name.clone(), doc.file_length, None),
            Some(Header::Text(t)) => (None, None, None, Some(t.trim().to_string())),
            _ => (None, None, None, None),
        };
        let mut parts = Vec::new();
        if let Some(ht) = hdr_text.filter(|s| !s.is_empty()) {
            parts.push(ht);
        }
        if let Some(c) = btn.content_text.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            parts.push(c.to_string());
        }
        if let Some(f) = btn.footer_text.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            parts.push(f.to_string());
        }
        let text = if parts.is_empty() { "Message".to_string() } else { parts.join("\n") };
        return (text, media_type, None, thumb, file_name, file_len);
    }

    if let Some(list) = base.list_message.as_option() {
        let mut parts = Vec::new();
        if let Some(t) = list.title.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            parts.push(t.to_string());
        }
        if let Some(d) = list.description.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            parts.push(d.to_string());
        }
        if let Some(f) = list.footer_text.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            parts.push(f.to_string());
        }
        let text = if parts.is_empty() { "List message".to_string() } else { parts.join("\n") };
        return (text, None, None, thumb, None, None);
    }

    if let Some(br) = base.buttons_response_message.as_option() {
        let text = match br.response.as_ref() {
            Some(wa::message::buttons_response_message::Response::SelectedDisplayText(t)) => t.trim(),
            _ => br.selected_button_id.as_deref().unwrap_or("Button reply").trim(),
        };
        if !text.is_empty() {
            return (text.to_string(), None, None, None, None, None);
        }
    }

    if let Some(lr) = base.list_response_message.as_option() {
        let text = lr
            .title
            .as_deref()
            .or(lr.description.as_deref())
            .unwrap_or("List reply")
            .trim();
        if !text.is_empty() {
            return (text.to_string(), None, None, None, None, None);
        }
    }

    if let Some(tr) = base.template_button_reply_message.as_option() {
        let text = tr
            .selected_display_text
            .as_deref()
            .or(tr.selected_id.as_deref())
            .unwrap_or("Reply")
            .trim();
        if !text.is_empty() {
            return (text.to_string(), None, None, None, None, None);
        }
    }

    if let Some(ir) = base.interactive_response_message.as_option() {
        if let Some(text) = ir.body.as_option().and_then(|b| b.text.as_deref()).map(str::trim).filter(|s| !s.is_empty()) {
            return (text.to_string(), None, None, None, None, None);
        }
    }

    if let Some(poll) = base
        .poll_creation_message
        .as_option()
        .or_else(|| base.poll_creation_message_v2.as_option())
        .or_else(|| base.poll_creation_message_v3.as_option())
    {
        return (format_poll_text(poll), None, None, None, None, None);
    }

    if let Some(ev) = base.event_message.as_option() {
        let name = ev.name.as_deref().unwrap_or("Event").trim();
        let desc = ev.description.as_deref().unwrap_or("").trim();
        let text = if desc.is_empty() {
            format!("📅 {}", name)
        } else {
            format!("📅 {}\n{}", name, desc)
        };
        return (text, None, None, None, None, None);
    }

    if let Some(gi) = base.group_invite_message.as_option() {
        let gname = gi.group_name.as_deref().unwrap_or("Group").trim();
        let cap = gi.caption.as_deref().unwrap_or("").trim();
        let text = if cap.is_empty() {
            format!("👥 Group invite: {}", gname)
        } else {
            format!("👥 Group invite: {}\n{}", gname, cap)
        };
        return (text, None, None, thumb, None, None);
    }

    if let Some(ni) = base.newsletter_admin_invite_message.as_option() {
        let cname = ni.newsletter_name.as_deref().unwrap_or("Channel").trim();
        return (format!("📢 Channel admin invite: {}", cname), None, None, thumb, None, None);
    }

    if let Some(prod) = base.product_message.as_option() {
        let title = prod
            .product
            .as_option()
            .and_then(|p| p.title.as_deref())
            .or_else(|| prod.catalog.as_option().and_then(|c| c.title.as_deref()))
            .unwrap_or("Product")
            .trim();
        let body = prod.body.as_deref().unwrap_or("").trim();
        let text = if body.is_empty() {
            format!("🛍️ {}", title)
        } else {
            format!("🛍️ {}\n{}", title, body)
        };
        return (text, None, None, thumb, None, None);
    }

    if let Some(ord) = base.order_message.as_option() {
        let title = ord.order_title.as_deref().unwrap_or("Order").trim();
        let items = ord.item_count.unwrap_or(0);
        let msg_txt = ord.message.as_deref().unwrap_or("").trim();
        let text = if msg_txt.is_empty() {
            format!("🧾 {} ({} items)", title, items)
        } else {
            format!("🧾 {} ({} items)\n{}", title, items, msg_txt)
        };
        return (text, None, None, thumb, None, None);
    }

    if let Some(album) = base.album_message.as_option() {
        let imgs = album.expected_image_count.unwrap_or(0);
        let vids = album.expected_video_count.unwrap_or(0);
        let text = format!("🖼️ Album ({} photos, {} videos)", imgs, vids);
        return (text, Some("image".to_string()), None, thumb, None, None);
    }

    if let Some(cl) = base.call_log_messsage.as_option() {
        return (call_log_message_label(cl), Some("call".to_string()), None, None, None, None);
    }

    if base.call.is_set() {
        return ("📞 Call".to_string(), Some("call".to_string()), None, None, None, None);
    }

    ("".to_string(), None, None, None, None, None)
}

fn pkg_app_version() -> wa::device_props::AppVersion {
    let mut parts = env!("CARGO_PKG_VERSION")
        .split('.')
        .filter_map(|p| p.parse::<u32>().ok());
    let mut app_ver = wa::device_props::AppVersion::default();
    app_ver.primary = Some(parts.next().unwrap_or(1));
    app_ver.secondary = Some(parts.next().unwrap_or(0));
    app_ver.tertiary = Some(parts.next().unwrap_or(0));
    app_ver
}

impl WaManager {
    pub fn start(
        app_event_proxy: tao::event_loop::EventLoopProxy<crate::UserAppEvent>,
        media_dir: PathBuf,
    ) -> Self {
        let (cmd_tx, cmd_rx) = async_channel::bounded::<WaCommand>(100);

        let (db, startup_db_err) = match ChatDb::open_default() {
            Ok((db, mig)) => {
                if mig.migrated {
                    println!(
                        "[Lotus DB] Migrated legacy JSON cache -> SQLite ({} chats, {} messages, {} contacts, {} lid_pn)",
                        mig.chats_imported,
                        mig.messages_imported,
                        mig.contacts_imported,
                        mig.lid_pn_imported
                    );
                }
                (db, None)
            }
            Err(err) => {
                eprintln!("[Lotus DB] Failed to open lotus_chat.db: {} — using in-memory fallback", err);
                let mem = ChatDb::open_in_memory().expect("in-memory SQLite ChatDb");
                (mem, Some(err))
            }
        };

        let mut lid_map = db.load_lid_pn_map().unwrap_or_default();
        let sqlite_lids = load_lid_mappings_from_sqlite();
        if !sqlite_lids.is_empty() {
            let _ = db.upsert_lid_pns(&sqlite_lids);
        }
        for (lid_jid, pn_jid) in sqlite_lids {
            let lid_user = raw_user_part(&lid_jid).to_string();
            lid_map.insert(lid_jid, pn_jid.clone());
            lid_map.insert(lid_user, pn_jid);
        }
        // Ensure both `lid@lid` and bare `lid` keys exist for every loaded entry.
        let existing_pairs: Vec<(String, String)> = lid_map
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (k, v) in existing_pairs {
            let lid_user = raw_user_part(&k);
            let pn_user = raw_user_part(&v);
            if !lid_user.is_empty() && !pn_user.is_empty() {
                let pn_jid = format!("{}@s.whatsapp.net", pn_user);
                lid_map.insert(format!("{}@lid", lid_user), pn_jid.clone());
                lid_map.insert(lid_user.to_string(), pn_jid);
            }
        }

        let mut self_set: HashSet<String> = HashSet::new();
        for j in db.load_self_jids().unwrap_or_default() {
            let raw = raw_user_part(&j).to_string();
            if !raw.is_empty() {
                self_set.insert(raw);
            }
            self_set.insert(strip_device_suffix(&j));
        }

        let mut contacts_map: HashMap<String, DbContact> = HashMap::new();
        let mut pushnames_map: HashMap<String, String> = HashMap::new();
        for mut c in db.load_contacts().unwrap_or_default() {
            c.push_name = sanitize_pushname(c.push_name.as_deref());
            let canonical = canonicalize_jid(&c.jid, &lid_map);
            if let Some(ref pn) = c.push_name {
                pushnames_map.insert(canonical.clone(), pn.clone());
                pushnames_map.insert(raw_user_part(&canonical).to_string(), pn.clone());
            }
            contacts_map
                .entry(canonical.clone())
                .and_modify(|existing| {
                    if existing.full_name.as_deref().unwrap_or("").is_empty() {
                        existing.full_name = c.full_name.clone();
                    }
                    if existing.first_name.as_deref().unwrap_or("").is_empty() {
                        existing.first_name = c.first_name.clone();
                    }
                    if existing.push_name.as_deref().unwrap_or("").is_empty() {
                        existing.push_name = c.push_name.clone();
                    }
                    existing.updated_at = existing.updated_at.max(c.updated_at);
                })
                .or_insert_with(|| DbContact {
                    jid: canonical,
                    full_name: c.full_name,
                    first_name: c.first_name,
                    push_name: c.push_name,
                    updated_at: c.updated_at,
                });
        }

        let mut messages_map: HashMap<String, Vec<ChatMessageItem>> = HashMap::new();
        for (chat_jid, db_msgs) in db.load_all_messages().unwrap_or_default() {
            let canonical_chat = canonicalize_jid(&chat_jid, &lid_map);
            let dest = messages_map.entry(canonical_chat.clone()).or_default();
            for dm in db_msgs {
                let mut m = db_to_msg(dm);
                m.chat_jid = canonical_chat.clone();
                m.sender_jid = canonicalize_jid(&m.sender_jid, &lid_map);
                if !dest.iter().any(|existing| existing.id == m.id) {
                    dest.push(m);
                }
            }
        }
        for ms in messages_map.values_mut() {
            ms.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));
        }

        let mut chats_map: HashMap<String, ChatContact> = HashMap::new();
        let mut failed_groups: HashSet<String> = HashSet::new();
        for dc in db.load_chats().unwrap_or_default() {
            if dc.jid == "status@broadcast" || dc.jid.ends_with("@broadcast") {
                continue;
            }
            let mut c = db_to_chat(dc);
            if c.group_meta_failed {
                failed_groups.insert(c.jid.clone());
            }
            if let Some(pn) = c.push_name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                pushnames_map.insert(c.jid.clone(), pn.to_string());
                pushnames_map.insert(raw_user_part(&c.jid).to_string(), pn.to_string());
            }
            c.is_self = c.is_self || is_self_chat(&c.jid, &self_set);

            let canonical = canonicalize_jid(&c.jid, &lid_map);
            if canonical != c.jid && c.jid.ends_with("@lid") {
                let _ = db.merge_chat_jid(&c.jid, &canonical);
            }
            c.jid = canonical.clone();

            let has_messages = messages_map.get(&canonical).map(|m| !m.is_empty()).unwrap_or(false);
            if c.last_message.is_some()
                || c.unread_count > 0
                || c.is_pinned
                || c.is_group
                || c.is_channel
                || c.is_self
                || c.timestamp > 0
                || has_messages
            {
                if let Some(existing) = chats_map.remove(&canonical) {
                    chats_map.insert(canonical, merge_two_chat_contacts(c, existing));
                } else {
                    chats_map.insert(canonical, c);
                }
            }
        }

        // Re-resolve chat display names on startup (address book > pushname > formatted phone; self-chat -> "You")
        for c in chats_map.values_mut() {
            if !c.is_group && !c.is_channel {
                c.name = resolve_chat_display_name(
                    &c.jid,
                    c.address_book_name.as_deref().or(Some(&c.name)).filter(|n| !looks_like_bare_id(n)),
                    &contacts_map,
                    &pushnames_map,
                    &lid_map,
                    &self_set,
                    None,
                );
            }
        }

        let media_params_map: HashMap<String, StoredMediaParams> = db
            .load_media_params()
            .unwrap_or_default()
            .into_iter()
            .map(|(k, v)| (k, db_to_media_params(v)))
            .collect();

        let statuses_vec: Vec<StatusPost> = db
            .load_statuses()
            .unwrap_or_default()
            .into_iter()
            .map(db_to_status)
            .collect();

        let calls_vec: Vec<CallEntry> = db
            .load_calls(500)
            .unwrap_or_default()
            .into_iter()
            .map(db_to_call)
            .collect();

        let state = Arc::new(RwLock::new(WaEngineState {
            client: None,
            db,
            is_connected: false,
            phone: None,
            push_name: None,
            chats: chats_map,
            messages: messages_map,
            contacts: contacts_map,
            pushnames: pushnames_map,
            lid_pn_map: lid_map,
            self_jids: self_set,
            failed_group_lookups: failed_groups,
            pending_history_requests: HashMap::new(),
            on_demand_requested: HashSet::new(),
            media_blobs: HashMap::new(),
            media_params: media_params_map,
            statuses: statuses_vec,
            calls: calls_vec,
            auto_resync_attempted: false,
        }));

        if let Some(err) = startup_db_err {
            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(
                WaBackendEvent::Error(format!("Chat database error: {}", err)),
            ));
        }

        let state_clone = state.clone();

        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("Failed to initialize Tokio runtime for WhatsApp engine");

            rt.block_on(async move {
                let session_dir = get_session_dir();
                let _ = tokio::fs::create_dir_all(&session_dir).await;

                // Outer loop to support fresh re-pairing and Bot re-spawn on Relink
                loop {
                    let db_path = session_dir.join("session.db");
                    println!("[Lotus WA] Initializing session database at {:?}", db_path);

                    let store = match SqliteStore::open(&db_path.to_string_lossy()).await {
                        Ok(s) => s,
                        Err(err) => {
                            eprintln!("[Lotus WA Backend] Error opening session DB: {:?}", err);
                            let event = WaBackendEvent::Error(format!("Session DB error: {}", err));
                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(event));
                            tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;
                            continue;
                        }
                    };

                    let (event_tx, event_rx) = async_channel::unbounded::<Arc<wa_events::Event>>();
                    let handler = ForwardingHandler { event_tx };

                    // Full-history desktop profile aligned with wacore::store::device::DEVICE_PROPS
                    // `win_hybrid` row: requests up to 365 days on fresh pair/relink and enables on-demand PDO.
                    let mut history_cfg = default_history_sync_config();
                    history_cfg.full_sync_days_limit = Some(365);
                    history_cfg.on_demand_ready = Some(true);
                    history_cfg.complete_on_demand_ready = Some(true);
                    let device_props = DevicePropsOverride::new()
                        .with_os("Lotus Chat")
                        .with_version(pkg_app_version())
                        .with_platform_type(wa::device_props::PlatformType::UWP)
                        .with_require_full_sync(true)
                        .with_history_sync_config(history_cfg);

                    let bot_res = Bot::builder()
                        .with_backend(store)
                        .with_device_props(device_props)
                        .with_event_handler(handler)
                        .build()
                        .await;

                    let bot = match bot_res {
                        Ok(b) => b,
                        Err(err) => {
                            eprintln!("[Lotus WA Backend] Failed to build WhatsApp bot: {:?}", err);
                            let event = WaBackendEvent::Error(format!("WA build error: {}", err));
                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(event));
                            tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;
                            continue;
                        }
                    };

                    let handle = bot.spawn();
                    let client = handle.client();

                    {
                        let mut s = state_clone.write().await;
                        s.client = Some(client.clone());

                        // Emit cached active chats immediately so UI renders real history
                        if !s.chats.is_empty() {
                            emit_chat_list(&app_event_proxy, &s.chats);
                        }
                    }

                    let mut should_relink = false;
                    let mut should_respawn = false;
                    let mut chats_dirty = false;
                    let mut contacts_dirty = false;
                    let mut calls_dirty = false;
                    let mut last_dirty_flush = tokio::time::Instant::now();

                    // Inner Event & Command Loop
                    loop {
                        tokio::select! {
                            biased;

                            _ = tokio::time::sleep(tokio::time::Duration::from_millis(200)), if chats_dirty || contacts_dirty || calls_dirty => {
                                let (chat_list, contacts_list, calls_list) = {
                                    let s = state_clone.read().await;
                                    let cl = if chats_dirty { Some(sorted_chat_list(&s.chats)) } else { None };
                                    let ct = if contacts_dirty { Some(build_contact_entries(&s)) } else { None };
                                    let ca = if calls_dirty { Some(s.calls.clone()) } else { None };
                                    (cl, ct, ca)
                                };
                                if let Some(list) = chat_list {
                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
                                }
                                if let Some(clist) = contacts_list {
                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Contacts(clist)));
                                }
                                if let Some(calls) = calls_list {
                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::CallsList(calls)));
                                }
                                chats_dirty = false;
                                contacts_dirty = false;
                                calls_dirty = false;
                                last_dirty_flush = tokio::time::Instant::now();
                            }

                            cmd_res = cmd_rx.recv() => {
                                let Ok(cmd) = cmd_res else { break; };
                                match cmd {
                                    WaCommand::SendMessage { to_jid, text } => {
                                        let canonical_to = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&to_jid, &s.lid_pn_map)
                                        };
                                        match canonical_to.parse::<Jid>() {
                                            Ok(jid) => {
                                                let text_clone = text.clone();
                                                let now = now_unix_secs();

                                                let res = client.send_text(jid, text).await;
                                                match res {
                                                    Ok(send_res) => {
                                                        let msg_id = send_res.message_id.to_string();
                                                        let msg_item = ChatMessageItem {
                                                            id: msg_id.clone(),
                                                            chat_jid: canonical_to.clone(),
                                                            sender_jid: "me".to_string(),
                                                            sender_name: "You".to_string(),
                                                            text: text_clone.clone(),
                                                            timestamp: now,
                                                            from_me: true,
                                                            status: "sent".to_string(),
                                                            media_type: None,
                                                            media_duration: None,
                                                            thumbnail_data: None,
                                                            file_name: None,
                                                            file_size: None,
                                                            media_url: None,
                                                            starred: false,
                                                            reactions: Vec::new(),
                                                        };

                                                        let inserted = {
                                                            let mut s = state_clone.write().await;
                                                            let ms = s.messages.entry(canonical_to.clone()).or_default();
                                                            let is_new = !ms.iter().any(|m| m.id == msg_id);
                                                            if is_new {
                                                                ms.push(msg_item.clone());
                                                            }
                                                            let db_chat_opt = if let Some(c) = s.chats.get_mut(&canonical_to) {
                                                                c.last_message = Some(text_clone.clone());
                                                                c.timestamp = c.timestamp.max(now);
                                                                Some(chat_to_db(c))
                                                            } else {
                                                                None
                                                            };
                                                            if let Some(ref db_chat) = db_chat_opt {
                                                                let _ = s.db.upsert_chat(db_chat);
                                                            } else {
                                                                let _ = s.db.update_chat_last_message(&canonical_to, Some(&text_clone), now);
                                                            }
                                                            let _ = s.db.upsert_message(&msg_to_db(&msg_item));
                                                            is_new
                                                        };

                                                        if inserted {
                                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::NewMessage(msg_item)));
                                                        }
                                                    }
                                                    Err(e) => {
                                                        eprintln!("[Lotus WA] Send failed: {:?}", e);
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Send failed: {}", e))));
                                                    }
                                                }
                                            }
                                            Err(e) => {
                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Invalid recipient JID ({}): {}", canonical_to, e))));
                                            }
                                        }
                                    }

                                    WaCommand::GetChats => {
                                        let s = state_clone.read().await;
                                        emit_chat_list(&app_event_proxy, &s.chats);
                                    }

                                    WaCommand::GetContacts => {
                                        let s = state_clone.read().await;
                                        let contacts = build_contact_entries(&s);
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Contacts(contacts)));
                                    }

                                    WaCommand::GetStatuses => {
                                        let s = state_clone.read().await;
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::StatusList(s.statuses.clone())));
                                    }

                                    WaCommand::GetCalls => {
                                        let s = state_clone.read().await;
                                        let calls = if s.calls.is_empty() {
                                            s.db.load_calls(500)
                                                .unwrap_or_default()
                                                .into_iter()
                                                .map(db_to_call)
                                                .collect()
                                        } else {
                                            s.calls.clone()
                                        };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::CallsList(calls)));
                                    }

                                    WaCommand::GetGlobalMedia { kind } => {
                                        let page = {
                                            let s = state_clone.read().await;
                                            s.db.load_global_media(&kind, 300).unwrap_or_else(|e| {
                                                println!("[Lotus WA] load_global_media({}) failed: {}", kind, e);
                                                crate::chat_db::DbGlobalMediaPage {
                                                    items: Vec::new(),
                                                    photo_count: 0,
                                                    video_count: 0,
                                                }
                                            })
                                        };
                                        let items: Vec<GlobalMediaItem> = page
                                            .items
                                            .into_iter()
                                            .map(|d| GlobalMediaItem {
                                                id: d.id,
                                                chat_jid: d.chat_jid,
                                                chat_name: d.chat_name,
                                                sender_name: d.sender_name,
                                                text: d.text,
                                                timestamp: d.timestamp,
                                                media_type: d.media_type,
                                                media_url: d.media_url,
                                                thumbnail_data: d.thumbnail_data,
                                                file_name: d.file_name,
                                                file_size: d.file_size,
                                            })
                                            .collect();
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(
                                            WaBackendEvent::GlobalMediaList {
                                                kind,
                                                items,
                                                photo_count: page.photo_count,
                                                video_count: page.video_count,
                                            },
                                        ));
                                    }

                                    WaCommand::ResyncAppState => {
                                        let c = client.clone();
                                        let st = state_clone.clone();
                                        let px = app_event_proxy.clone();
                                        tokio::spawn(async move {
                                            perform_app_state_resync(&c, &st, &px, true).await;
                                        });
                                    }

                                    WaCommand::GetStarredMessages => {
                                        let items: Vec<ChatMessageItem> = {
                                            let s = state_clone.read().await;
                                            s.db.load_starred()
                                                .unwrap_or_default()
                                                .into_iter()
                                                .map(|dm| {
                                                    let mut m = db_to_msg(dm);
                                                    m.chat_jid = canonicalize_jid(&m.chat_jid, &s.lid_pn_map);
                                                    if !m.from_me && looks_like_bare_id(&m.sender_name) {
                                                        m.sender_name = resolve_chat_display_name(
                                                            &m.sender_jid,
                                                            None,
                                                            &s.contacts,
                                                            &s.pushnames,
                                                            &s.lid_pn_map,
                                                            &s.self_jids,
                                                            s.push_name.as_deref(),
                                                        );
                                                    }
                                                    m
                                                })
                                                .collect()
                                        };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::StarredMessages(items)));
                                    }

                                    WaCommand::SearchMessages { query } => {
                                        let q = query.trim().to_string();
                                        let items: Vec<ChatMessageItem> = if q.is_empty() {
                                            Vec::new()
                                        } else {
                                            let s = state_clone.read().await;
                                            s.db.search_messages(&q)
                                                .unwrap_or_default()
                                                .into_iter()
                                                .map(|dm| {
                                                    let mut m = db_to_msg(dm);
                                                    m.chat_jid = canonicalize_jid(&m.chat_jid, &s.lid_pn_map);
                                                    if !m.from_me && looks_like_bare_id(&m.sender_name) {
                                                        m.sender_name = resolve_chat_display_name(
                                                            &m.sender_jid,
                                                            None,
                                                            &s.contacts,
                                                            &s.pushnames,
                                                            &s.lid_pn_map,
                                                            &s.self_jids,
                                                            s.push_name.as_deref(),
                                                        );
                                                    }
                                                    m
                                                })
                                                .collect()
                                        };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::SearchResults {
                                            query,
                                            messages: items,
                                        }));
                                    }

                                    WaCommand::GetMessages { chat_jid } => {
                                        let (canonical_chat, msgs, fetch_anchor) = {
                                            let mut s = state_clone.write().await;
                                            let canonical = canonicalize_jid(&chat_jid, &s.lid_pn_map);
                                            let (msgs, is_sparse, oldest_anchor) = {
                                                let all_msgs = s.messages.get(&canonical).map(|v| v.as_slice()).unwrap_or(&[]);
                                                let slice_start = all_msgs.len().saturating_sub(250);
                                                let msgs = all_msgs[slice_start..].to_vec();
                                                let anchor = all_msgs
                                                    .first()
                                                    .map(|oldest| (oldest.id.clone(), oldest.from_me, oldest.timestamp as i64));
                                                (msgs, all_msgs.len() < 3, anchor)
                                            };
                                            // Sparse chat: pull its history from the phone on demand
                                            // using the oldest message anchor (or current Unix seconds if empty,
                                            // per ZapFast/whatsmeow `oldest_msg_timestamp_ms` = seconds).
                                            let anchor = if is_sparse
                                                && !canonical.ends_with("@newsletter")
                                                && !canonical.ends_with("@broadcast")
                                                && s.on_demand_requested.insert(canonical.clone())
                                            {
                                                Some(oldest_anchor.unwrap_or_else(|| {
                                                    (String::new(), false, now_unix_secs() as i64)
                                                }))
                                            } else {
                                                None
                                            };
                                            (canonical, msgs, anchor)
                                        };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatMessages {
                                            chat_jid: canonical_chat.clone(),
                                            messages: msgs,
                                        }));
                                        if let Some((anchor_id, anchor_from_me, anchor_ts)) = fetch_anchor {
                                            println!(
                                                "[Lotus WA] Requesting on-demand history for {} (anchor_id={:?}, ts={})",
                                                canonical_chat, anchor_id, anchor_ts
                                            );
                                            let client = client.clone();
                                            let state_for_req = state_clone.clone();
                                            let jid_for_task = canonical_chat.clone();
                                            tokio::spawn(async move {
                                                if let Ok(jid) = jid_for_task.parse::<Jid>() {
                                                    let req_id = client.generate_message_id();
                                                    let req_id_str = req_id.to_string();
                                                    {
                                                        let mut s = state_for_req.write().await;
                                                        s.pending_history_requests.insert(req_id_str.clone(), jid_for_task.clone());
                                                    }
                                                    if let Err(e) = client
                                                        .fetch_message_history_with_id(&jid, &anchor_id, anchor_from_me, anchor_ts, 50, &req_id)
                                                        .await
                                                    {
                                                        eprintln!("[Lotus WA] On-demand history failed for {}: {:?}", jid_for_task, e);
                                                        let mut s = state_for_req.write().await;
                                                        s.pending_history_requests.remove(&req_id_str);
                                                    }
                                                }
                                            });
                                        }

                                        // Queue downloads for recent media in this chat that
                                        // hasn't been fetched yet.
                                        let media_targets: Vec<(String, RawMedia, String, bool)> = {
                                            let s = state_clone.read().await;
                                            s.messages
                                                .get(&canonical_chat)
                                                .map(|ms| {
                                                    ms.iter()
                                                        .rev()
                                                        .filter(|m| m.media_url.is_none() && m.media_type.is_some())
                                                        .filter_map(|m| {
                                                            if let Some(b) = s.media_blobs.get(&m.id) {
                                                                extract_media_raw(b).map(|raw| {
                                                                    (
                                                                        m.id.clone(),
                                                                        raw,
                                                                        m.sender_jid.clone(),
                                                                        m.from_me,
                                                                    )
                                                                })
                                                            } else if let Some(sp) = s.media_params.get(&m.id) {
                                                                sp.to_raw().ok().map(|raw| {
                                                                    (
                                                                        m.id.clone(),
                                                                        raw,
                                                                        m.sender_jid.clone(),
                                                                        m.from_me,
                                                                    )
                                                                })
                                                            } else {
                                                                None
                                                            }
                                                        })
                                                        .take(10)
                                                        .collect()
                                                })
                                                .unwrap_or_default()
                                        };
                                        for (mid, raw, dl_sender, dl_from_me) in media_targets {
                                            let dl_client = client.clone();
                                            let dl_state = state_clone.clone();
                                            let dl_proxy = app_event_proxy.clone();
                                            let dl_dir = media_dir.clone();
                                            let dl_chat = canonical_chat.clone();
                                            tokio::spawn(async move {
                                                let params = match raw.to_download_params() {
                                                    Ok(p) => p,
                                                    Err(e) => {
                                                        eprintln!("[Lotus WA] Bad media params for {}: {}", mid, e);
                                                        return;
                                                    }
                                                };
                                                if let Err(e) = download_and_store(
                                                    &dl_client,
                                                    &dl_dir,
                                                    &dl_chat,
                                                    &mid,
                                                    params,
                                                    raw.ext.clone(),
                                                    &dl_state,
                                                    &dl_proxy,
                                                )
                                                .await
                                                {
                                                    if e.contains("404") || e.contains("410") {
                                                        if raw.media_key.len() == 32 {
                                                            if let (Ok(chat), Ok(mid)) = (
                                                                dl_chat.parse::<Jid>(),
                                                                MessageId::new(&mid),
                                                            ) {
                                                                let sender = if dl_from_me {
                                                                    None
                                                                } else {
                                                                    dl_sender.parse::<Jid>().ok()
                                                                };
                                                                let mid_str = mid.as_str().to_string();
                                                                if let Ok(target) = MessageRef::new(&chat, mid, sender.as_ref(), dl_from_me) {
                                                                    let mut key = [0u8; 32];
                                                                    key.copy_from_slice(&raw.media_key);
                                                                    let req = MediaReuploadRequest { target, media_key: &key };
                                                                    if dl_client.media_reupload().request(&req).await.is_ok() {
                                                                        if let Ok(p2) = raw.to_download_params() {
                                                                            let _ = download_and_store(
                                                                                &dl_client,
                                                                                &dl_dir,
                                                                                &dl_chat,
                                                                                mid_str.as_str(),
                                                                                p2,
                                                                                raw.ext.clone(),
                                                                                &dl_state,
                                                                                &dl_proxy,
                                                                            )
                                                                            .await;
                                                                        }
                                                                    }
                                                                }
                                                            }
                                                        }
                                                    } else {
                                                        eprintln!("[Lotus WA] Media download failed for {}: {}", mid, e);
                                                    }
                                                }
                                            });
                                        }

                                        // Fetch the avatar for this chat if we don't have it yet.
                                        let wants_avatar = {
                                            let s = state_clone.read().await;
                                            s.chats
                                                .get(&canonical_chat)
                                                .map(|c| c.avatar_url.is_none())
                                                .unwrap_or(false)
                                        };
                                        if wants_avatar && !canonical_chat.ends_with("@newsletter") && !canonical_chat.ends_with("@broadcast") {
                                            let av_client = client.clone();
                                            let av_state = state_clone.clone();
                                            let av_proxy = app_event_proxy.clone();
                                            let av_dir = media_dir.clone();
                                            let av_jid = canonical_chat.clone();
                                            let av_group = canonical_chat.ends_with("@g.us");
                                            tokio::spawn(async move {
                                                fetch_avatar(&av_client, &av_dir, &av_jid, av_group, &av_state, &av_proxy).await;
                                            });
                                        }
                                    }

                                    WaCommand::MarkRead { chat_jid } => {
                                        let (canonical_chat, by_sender) = {
                                            let s = state_clone.read().await;
                                            let cjid = canonicalize_jid(&chat_jid, &s.lid_pn_map);
                                            let mut by_sender: HashMap<String, Vec<String>> = HashMap::new();
                                            if let Some(ms) = s.messages.get(&cjid) {
                                                for m in ms {
                                                    if !m.from_me && !m.id.is_empty() && m.status != "read" {
                                                        by_sender.entry(m.sender_jid.clone()).or_default().push(m.id.clone());
                                                    }
                                                }
                                            }
                                            (cjid, by_sender)
                                        };
                                        if let Ok(jid) = canonical_chat.parse::<Jid>() {
                                            let is_group = canonical_chat.ends_with("@g.us");
                                            for (sender, ids) in by_sender {
                                                let refs: Vec<&str> = ids.iter().map(|s| s.as_str()).collect();
                                                let sender_jid = if is_group { sender.parse::<Jid>().ok() } else { None };
                                                if let Err(e) = client.mark_as_read(&jid, sender_jid.as_ref(), &refs).await {
                                                    eprintln!("[Lotus WA] Failed to send read receipt: {:?}", e);
                                                }
                                            }

                                            // Sync read state across the user's own devices (app-state action).
                                            if let Err(e) = client.chat_actions().mark_chat_as_read(&jid, true, None).await {
                                                eprintln!("[Lotus WA] Failed to sync chat read state: {:?}", e);
                                            }

                                            {
                                                let mut s = state_clone.write().await;
                                                let mut updated_ids = Vec::new();
                                                if let Some(ms) = s.messages.get_mut(&canonical_chat) {
                                                    for m in ms.iter_mut() {
                                                        if !m.from_me && m.status != "read" {
                                                            m.status = "read".to_string();
                                                            updated_ids.push(m.id.clone());
                                                        }
                                                    }
                                                }
                                                if let Some(c) = s.chats.get_mut(&canonical_chat) {
                                                    c.unread_count = 0;
                                                }
                                                let _ = s.db.update_chat_unread(&canonical_chat, 0);
                                                for id in updated_ids {
                                                    let _ = s.db.update_message_status_in_chat(&canonical_chat, &id, "read");
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::SendTyping { chat_jid, state } => {
                                        let canonical_chat = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&chat_jid, &s.lid_pn_map)
                                        };
                                        if !canonical_chat.ends_with("@newsletter") && !canonical_chat.ends_with("@broadcast") {
                                            if let Ok(jid) = canonical_chat.parse::<Jid>() {
                                                let res = match state.as_str() {
                                                    "recording" => client.chatstate().send_recording(&jid).await,
                                                    "typing" => client.chatstate().send_composing(&jid).await,
                                                    _ => client.chatstate().send_paused(&jid).await,
                                                };
                                                if let Err(e) = res {
                                                    eprintln!("[Lotus WA] Failed to send chat state: {:?}", e);
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::PresenceSubscribe { jid } => {
                                        let canonical_jid = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&jid, &s.lid_pn_map)
                                        };
                                        if let Ok(j) = canonical_jid.parse::<Jid>() {
                                            if let Err(e) = client.presence().subscribe(j).await {
                                                eprintln!("[Lotus WA] Presence subscribe failed: {:?}", e);
                                            }
                                        }
                                    }

                                    WaCommand::PresenceUnsubscribe { jid } => {
                                        let canonical_jid = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&jid, &s.lid_pn_map)
                                        };
                                        if let Ok(j) = canonical_jid.parse::<Jid>() {
                                            if let Err(e) = client.presence().unsubscribe(&j).await {
                                                eprintln!("[Lotus WA] Presence unsubscribe failed: {:?}", e);
                                            }
                                        }
                                    }

                                    WaCommand::RequestPairCode { phone } => {
                                        let digits: String = phone.chars().filter(|c| c.is_ascii_digit()).collect();
                                        if digits.len() < 8 {
                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error("Enter your full number incl. country code, e.g. 15551234567.".to_string())));
                                        } else {
                                            let options = PairCodeOptions {
                                                phone_number: digits,
                                                show_push_notification: true,
                                                custom_code: None,
                                                ..Default::default()
                                            };
                                            match client.pair_with_code(options).await {
                                                Ok(code) => {
                                                    println!("[Lotus WA] Pairing code generated for phone entry");
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::PairingCode { code }));
                                                }
                                                Err(e) => {
                                                    eprintln!("[Lotus WA] Pair code request failed: {:?}", e);
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Pairing code failed: {e}"))));
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::SendMedia { chat_jid, data_b64, mime, file_name, caption, kind, duration } => {
                                        use base64::Engine;
                                        let canonical_chat = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&chat_jid, &s.lid_pn_map)
                                        };
                                        match (
                                            canonical_chat.parse::<Jid>(),
                                            base64::engine::general_purpose::STANDARD.decode(&data_b64),
                                        ) {
                                            (Ok(jid), Ok(bytes)) => {
                                                let size = bytes.len() as u64;
                                                let media_type = match kind.as_str() {
                                                    "image" => MediaType::Image,
                                                    "video" => MediaType::Video,
                                                    "audio" | "voice" => MediaType::Audio,
                                                    _ => MediaType::Document,
                                                };
                                                match client.upload(bytes, media_type, UploadOptions::default()).await {
                                                    Ok(upload) => {
                                                        let up_direct = upload.direct_path.clone();
                                                        let up_key = upload.media_key;
                                                        let up_sha = upload.file_sha256;
                                                        let up_enc = upload.file_enc_sha256;
                                                        let up_len = upload.file_length;
                                                        let up_mt = media_type_name_of(&media_type).to_string();
                                                        let up_ext = ext_from_mime(
                                                            &mime,
                                                            match kind.as_str() {
                                                                "image" => "jpg",
                                                                "video" => "mp4",
                                                                "voice" | "audio" => "m4a",
                                                                _ => "bin",
                                                            },
                                                        );
                                                        let thumb = if kind == "image" {
                                                            let raw = base64::engine::general_purpose::STANDARD
                                                                .decode(&data_b64)
                                                                .unwrap_or_default();
                                                            jpeg_thumbnail(&raw)
                                                        } else {
                                                            None
                                                        };
                                                        let msg = build_media_message(&kind, &mime, &file_name, &caption, duration, thumb, upload);
                                                        match client.send_message(jid, msg.clone()).await {
                                                            Ok(send_res) => {
                                                                let msg_id = send_res.message_id.to_string();
                                                                let now = SystemTime::now()
                                                                    .duration_since(UNIX_EPOCH)
                                                                    .unwrap_or_default()
                                                                    .as_secs();
                                                                let item = ChatMessageItem {
                                                                    id: msg_id.clone(),
                                                                    chat_jid: canonical_chat.clone(),
                                                                    sender_jid: "me".to_string(),
                                                                    sender_name: "You".to_string(),
                                                                    text: if caption.trim().is_empty() { media_label(&kind) } else { caption.clone() },
                                                                    timestamp: now,
                                                                    from_me: true,
                                                                    status: "sent".to_string(),
                                                                    media_type: media_item_type(&kind),
                                                                    media_duration: if matches!(kind.as_str(), "voice" | "audio" | "video") {
                                                                        Some(duration as f32)
                                                                    } else {
                                                                        None
                                                                    },
                                                                    thumbnail_data: None,
                                                                    file_name: if kind == "document" { Some(file_name.clone()) } else { None },
                                                                    file_size: Some(size),
                                                                    media_url: None,
                                                                    starred: false,
                                                                    reactions: Vec::new(),
                                                                };

                                                                {
                                                                    let mut s = state_clone.write().await;
                                                                    s.media_blobs.insert(msg_id.clone(), Arc::new(msg.clone()));
                                                                    let mp = StoredMediaParams {
                                                                        direct_path: up_direct,
                                                                        media_key_b64: base64::engine::general_purpose::STANDARD.encode(up_key),
                                                                        file_sha256_b64: base64::engine::general_purpose::STANDARD.encode(up_sha),
                                                                        file_enc_sha256_b64: base64::engine::general_purpose::STANDARD.encode(up_enc),
                                                                        file_length: up_len,
                                                                        media_type: up_mt,
                                                                        ext: up_ext,
                                                                    };
                                                                    let _ = s.db.upsert_media_params(&media_params_to_db(&msg_id, &mp));
                                                                    s.media_params.insert(msg_id.clone(), mp);
                                                                    let entry = s.messages.entry(canonical_chat.clone()).or_default();
                                                                    if !entry.iter().any(|m| m.id == item.id) {
                                                                        entry.push(item.clone());
                                                                    }
                                                                    let _ = s.db.upsert_message(&msg_to_db(&item));
                                                                    if let Some(c) = s.chats.get_mut(&canonical_chat) {
                                                                        c.last_message = Some(item.text.clone());
                                                                        c.timestamp = now;
                                                                    }
                                                                    let _ = s.db.update_chat_last_message(&canonical_chat, Some(&item.text), now);
                                                                }
                                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::NewMessage(item)));
                                                                println!("[Lotus WA] Media sent to {} ({})", canonical_chat, kind);
                                                            }
                                                            Err(e) => {
                                                                eprintln!("[Lotus WA] Media send failed: {:?}", e);
                                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Failed to send {}: {}", kind, e))));
                                                            }
                                                        }
                                                    }
                                                    Err(e) => {
                                                        eprintln!("[Lotus WA] Media upload failed: {:?}", e);
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Upload failed: {}", e))));
                                                    }
                                                }
                                            }
                                            (jid_err, data_err) => {
                                                eprintln!("[Lotus WA] SendMedia bad request: jid={:?} data={:?}", jid_err.err(), data_err.err());
                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error("Could not process the attachment.".to_string())));
                                            }
                                        }
                                    }

                                    WaCommand::SendReaction { chat_jid, msg_id, from_me, sender_jid, emoji } => {
                                        let canonical_chat = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&chat_jid, &s.lid_pn_map)
                                        };
                                        if let Ok(chat) = canonical_chat.parse::<Jid>() {
                                            if let Ok(mid) = MessageId::new(&msg_id) {
                                                let sender = if from_me { None } else { sender_jid.parse::<Jid>().ok() };
                                                match MessageRef::new(&chat, mid, sender.as_ref(), from_me) {
                                                    Ok(target) => match client.send_reaction(&target, &emoji).await {
                                                        Ok(_) => {
                                                            let reactor = if from_me { "me".to_string() } else { sender_jid.clone() };
                                                            let mut s = state_clone.write().await;
                                                            if let Some(reactions_json) = apply_reaction_to_state(&mut s, &canonical_chat, &msg_id, &reactor, &emoji) {
                                                                let _ = s.db.update_message_reactions(&canonical_chat, &msg_id, &reactions_json);
                                                            }
                                                            drop(s);
                                                            let ev = WaBackendEvent::MessageReaction { chat_jid: canonical_chat, msg_id, emoji, sender: reactor, from_me };
                                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                                        }
                                                        Err(e) => {
                                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Reaction failed: {}", e))));
                                                        }
                                                    },
                                                    Err(e) => {
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Reaction target invalid: {}", e))));
                                                    }
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::PostTextStatus { text } => {
                                        let (recipients, self_sender, self_name) = {
                                            let s = state_clone.read().await;
                                            let mut v: Vec<(String, u64)> = s
                                                .chats
                                                .values()
                                                .filter(|c| !c.is_group && !c.is_channel && !c.jid.ends_with("@broadcast"))
                                                .filter(|c| !is_self_chat(&c.jid, &s.self_jids))
                                                .map(|c| (c.jid.clone(), c.timestamp))
                                                .collect();
                                            v.sort_by(|a, b| b.1.cmp(&a.1));
                                            let recips = v.into_iter()
                                                .take(30)
                                                .filter_map(|(j, _)| j.parse::<Jid>().ok())
                                                .collect::<Vec<_>>();
                                            let ss = s.phone.as_deref()
                                                .map(|p| format!("{}@s.whatsapp.net", raw_user_part(p)))
                                                .unwrap_or_else(|| "me".to_string());
                                            let sn = self_chat_label(s.push_name.as_deref());
                                            (recips, ss, sn)
                                        };
                                        if recipients.is_empty() {
                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(
                                                "No contacts to share the status with yet".to_string(),
                                            )));
                                        } else {
                                            let options = StatusSendOptions::default().with_privacy(StatusPrivacySetting::AllowList);
                                            match client
                                                .status()
                                                .send_text(
                                                    &text,
                                                    0xFF075E54,
                                                    wa::message::extended_text_message::FontType::System,
                                                    &recipients,
                                                    options,
                                                )
                                                .await
                                            {
                                                Ok(_) => {
                                                    let now = SystemTime::now()
                                                        .duration_since(UNIX_EPOCH)
                                                        .unwrap_or_default()
                                                        .as_secs();
                                                    let post = StatusPost {
                                                        sender: self_sender.clone(),
                                                        name: self_name.clone(),
                                                        text: text.clone(),
                                                        thumbnail: None,
                                                        timestamp: now,
                                                    };
                                                    {
                                                        let mut s = state_clone.write().await;
                                                        let _ = s.db.upsert_status(&DbStatus {
                                                            id: format!("status-self-{}", post.timestamp),
                                                            sender_jid: post.sender.clone(),
                                                            sender_name: post.name.clone(),
                                                            text: post.text.clone(),
                                                            thumbnail: None,
                                                            timestamp: post.timestamp,
                                                        });
                                                        s.statuses.insert(0, post.clone());
                                                        if s.statuses.len() > 80 {
                                                            s.statuses.truncate(80);
                                                        }
                                                    }
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::StatusPost {
                                                        sender: post.sender,
                                                        name: post.name,
                                                        text: post.text,
                                                        thumbnail: post.thumbnail,
                                                        timestamp: post.timestamp,
                                                    }));
                                                    println!("[Lotus WA] Text status posted to {} recipients", recipients.len());
                                                    let ev = WaBackendEvent::Toast {
                                                        text: format!("Status posted to {} contacts", recipients.len()),
                                                    };
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                                }
                                                Err(e) => {
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Status post failed: {}", e))));
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::SendSticker { chat_jid, data_b64 } => {
                                        use base64::Engine;
                                        let canonical_chat = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&chat_jid, &s.lid_pn_map)
                                        };
                                        match (
                                            canonical_chat.parse::<Jid>(),
                                            base64::engine::general_purpose::STANDARD.decode(&data_b64),
                                        ) {
                                            (Ok(jid), Ok(bytes)) => {
                                                let webp = image::load_from_memory(&bytes).ok().and_then(|img| {
                                                    let resized = img.resize(512, 512, image::imageops::FilterType::Lanczos3);
                                                    let mut out = std::io::Cursor::new(Vec::new());
                                                    resized
                                                        .write_to(&mut out, image::ImageFormat::WebP)
                                                        .ok()
                                                        .map(|_| out.into_inner())
                                                });
                                                match webp {
                                                    Some(webp_bytes) => {
                                                        match client.upload(webp_bytes, MediaType::Sticker, UploadOptions::default()).await {
                                                            Ok(upload) => {
                                                                let mut proto = wa::Message::default();
                                                                proto.sticker_message = buffa::MessageField::some({
                                                                    let mut st = wa::message::StickerMessage::default();
                                                                    st.url = Some(upload.url);
                                                                    st.direct_path = Some(upload.direct_path);
                                                                    st.media_key = Some(upload.media_key.to_vec());
                                                                    st.file_sha256 = Some(upload.file_sha256.to_vec());
                                                                    st.file_enc_sha256 = Some(upload.file_enc_sha256.to_vec());
                                                                    st.file_length = Some(upload.file_length);
                                                                    st.media_key_timestamp = Some(upload.media_key_timestamp);
                                                                    st.mimetype = Some("image/webp".to_string());
                                                                    st.is_animated = Some(false);
                                                                    st
                                                                });
                                                                match client.send_message(jid, proto.clone()).await {
                                                                    Ok(send_res) => {
                                                                        let msg_id = send_res.message_id.to_string();
                                                                        let now = SystemTime::now()
                                                                            .duration_since(UNIX_EPOCH)
                                                                            .unwrap_or_default()
                                                                            .as_secs();
                                                                        let item = ChatMessageItem {
                                                                            id: msg_id.clone(),
                                                                            chat_jid: canonical_chat.clone(),
                                                                            sender_jid: "me".to_string(),
                                                                            sender_name: "You".to_string(),
                                                                            text: "💟 Sticker".to_string(),
                                                                            timestamp: now,
                                                                            from_me: true,
                                                                            status: "sent".to_string(),
                                                                            media_type: Some("sticker".to_string()),
                                                                            media_duration: None,
                                                                            thumbnail_data: None,
                                                                            file_name: None,
                                                                            file_size: None,
                                                                            media_url: None,
                                                                            reactions: Vec::new(),
                                                                            starred: false,
                                                                        };
                                                                        {
                                                                            let mut s = state_clone.write().await;
                                                                            s.media_blobs.insert(msg_id.clone(), Arc::new(proto));
                                                                            let entry = s.messages.entry(canonical_chat.clone()).or_default();
                                                                            if !entry.iter().any(|m| m.id == item.id) {
                                                                                entry.push(item.clone());
                                                                            }
                                                                            let _ = s.db.upsert_message(&msg_to_db(&item));
                                                                            if let Some(c) = s.chats.get_mut(&canonical_chat) {
                                                                                c.last_message = Some(item.text.clone());
                                                                                c.timestamp = now;
                                                                            }
                                                                            let _ = s.db.update_chat_last_message(&canonical_chat, Some(&item.text), now);
                                                                        }
                                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::NewMessage(item)));
                                                                    }
                                                                    Err(e) => {
                                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Sticker send failed: {}", e))));
                                                                    }
                                                                }
                                                            }
                                                            Err(e) => {
                                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Sticker upload failed: {}", e))));
                                                            }
                                                        }
                                                    }
                                                    None => {
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(
                                                            "Sticker conversion failed — attach a PNG or JPEG".to_string(),
                                                        )));
                                                    }
                                                }
                                            }
                                            _ => {
                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(
                                                    "Could not read the sticker image".to_string(),
                                                )));
                                            }
                                        }
                                    }

                                    WaCommand::ExportChat { chat_jid } => {
                                        let (canonical_chat, name, msgs) = {
                                            let s = state_clone.read().await;
                                            let cjid = canonicalize_jid(&chat_jid, &s.lid_pn_map);
                                            let name = s
                                                .chats
                                                .get(&cjid)
                                                .map(|c| c.name.clone())
                                                .unwrap_or_else(|| cjid.clone());
                                            let msgs = s.messages.get(&cjid).cloned().unwrap_or_default();
                                            (cjid, name, msgs)
                                        };
                                        let mut out = format!(
                                            "Lotus Chat export\nChat: {}\nJID: {}\nMessages: {}\n\n",
                                            name,
                                            canonical_chat,
                                            msgs.len()
                                        );
                                        for m in &msgs {
                                            let who = if m.from_me { "Me".to_string() } else { m.sender_name.clone() };
                                            out.push_str(&format!("[{}] {}: {}\n", m.timestamp, who, m.text));
                                        }
                                        let filename = format!("Lotus-Chat-{}.txt", sanitize_filename_part(&name));
                                        let dir = dirs::download_dir().unwrap_or_else(|| {
                                            dirs::home_dir().unwrap_or_else(|| PathBuf::from("."))
                                        });
                                        let path = dir.join(&filename);
                                        match std::fs::write(&path, out) {
                                            Ok(_) => {
                                                let ev = WaBackendEvent::Toast {
                                                    text: format!("Exported to {}", path.display()),
                                                };
                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                            }
                                            Err(e) => {
                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Export failed: {}", e))));
                                            }
                                        }
                                    }

                                    WaCommand::RevokeMessage { chat_jid, msg_id } => {
                                        let canonical_chat = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&chat_jid, &s.lid_pn_map)
                                        };
                                        match canonical_chat.parse::<Jid>() {
                                            Ok(chat) => {
                                                match client
                                                    .revoke_message_raw(chat, msg_id.clone(), RevokeType::Sender)
                                                    .await
                                                {
                                                    Ok(_) => {
                                                        {
                                                            let mut s = state_clone.write().await;
                                                            if let Some(ms) = s.messages.get_mut(&canonical_chat) {
                                                                mark_message_deleted(ms, &msg_id);
                                                            }
                                                            let _ = s.db.update_message_revoked(&canonical_chat, &msg_id);
                                                        }
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::MessageRevoked { chat_jid: canonical_chat, msg_id }));
                                                    }
                                                    Err(e) => {
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Delete failed: {}", e))));
                                                    }
                                                }
                                            }
                                            Err(e) => {
                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Invalid chat: {}", e))));
                                            }
                                        }
                                    }

                                    WaCommand::EditMessage { chat_jid, msg_id, new_text } => {
                                        let canonical_chat = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&chat_jid, &s.lid_pn_map)
                                        };
                                        if let (Ok(chat), Ok(mid)) = (canonical_chat.parse::<Jid>(), MessageId::new(&msg_id)) {
                                            if let Ok(target) = MessageRef::new(&chat, mid, None, true) {
                                                let mut content = wa::Message::default();
                                                content.conversation = Some(new_text.clone());
                                                match client.edit_message(EditRequest::new(target, content)).await {
                                                    Ok(_) => {
                                                        {
                                                            let mut s = state_clone.write().await;
                                                            if let Some(ms) = s.messages.get_mut(&canonical_chat) {
                                                                for m in ms.iter_mut() {
                                                                    if m.id == msg_id {
                                                                        m.text = new_text.clone();
                                                                    }
                                                                }
                                                            }
                                                            let _ = s.db.update_message_edited(&canonical_chat, &msg_id, &new_text);
                                                        }
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::MessageEdited { chat_jid: canonical_chat, msg_id, text: new_text }));
                                                    }
                                                    Err(e) => {
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Edit failed: {}", e))));
                                                    }
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::SendReply { chat_jid, text, reply_to_msg_id, reply_from_me, reply_sender_jid } => {
                                        let (canonical_chat, orig, orig_sender) = {
                                            let s = state_clone.read().await;
                                            let cjid = canonicalize_jid(&chat_jid, &s.lid_pn_map);
                                            let orig = s
                                                .media_blobs
                                                .get(&reply_to_msg_id)
                                                .map(|b| (**b).clone())
                                                .or_else(|| {
                                                    s.messages.get(&cjid).and_then(|ms| {
                                                        ms.iter().find(|m| m.id == reply_to_msg_id).map(|m| {
                                                            let mut q = wa::Message::default();
                                                            q.conversation = Some(m.text.clone());
                                                            q
                                                        })
                                                    })
                                                });
                                            let sender = s
                                                .messages
                                                .get(&cjid)
                                                .and_then(|ms| ms.iter().find(|m| m.id == reply_to_msg_id))
                                                .map(|m| m.sender_jid.clone());
                                            (cjid, orig, sender)
                                        };
                                        if let Ok(jid) = canonical_chat.parse::<Jid>() {
                                            if let Some(quoted) = orig {
                                                let mut ctx = wa::ContextInfo::default();
                                                ctx.stanza_id = Some(reply_to_msg_id.clone());
                                                ctx.participant = if reply_from_me {
                                                    client.pn().map(|p| p.to_string())
                                                } else {
                                                    Some(reply_sender_jid.clone()).filter(|x| !x.is_empty()).or(orig_sender)
                                                };
                                                ctx.remote_jid = Some(canonical_chat.clone());
                                                ctx.quoted_message = buffa::MessageField::some(quoted);
                                                let mut ext = wa::message::ExtendedTextMessage::default();
                                                ext.text = Some(text.clone());
                                                ext.context_info = buffa::MessageField::some(ctx);
                                                let mut m = wa::Message::default();
                                                m.extended_text_message = buffa::MessageField::some(ext);
                                                match client.send_message(jid, m).await {
                                                    Ok(send_res) => {
                                                        let msg_id = send_res.message_id.to_string();
                                                        let now = SystemTime::now()
                                                            .duration_since(UNIX_EPOCH)
                                                            .unwrap_or_default()
                                                            .as_secs();
                                                        let item = ChatMessageItem {
                                                            id: msg_id.clone(),
                                                            chat_jid: canonical_chat.clone(),
                                                            sender_jid: "me".to_string(),
                                                            sender_name: "You".to_string(),
                                                            text: text.clone(),
                                                            timestamp: now,
                                                            from_me: true,
                                                            status: "sent".to_string(),
                                                            media_type: None,
                                                            media_duration: None,
                                                            thumbnail_data: None,
                                                            file_name: None,
                                                            file_size: None,
                                                            media_url: None,
                                                            reactions: Vec::new(),
                                                            starred: false,
                                                        };
                                                        {
                                                            let mut s = state_clone.write().await;
                                                            let entry = s.messages.entry(canonical_chat.clone()).or_default();
                                                            if !entry.iter().any(|m| m.id == item.id) {
                                                                entry.push(item.clone());
                                                            }
                                                            let _ = s.db.upsert_message(&msg_to_db(&item));
                                                            if let Some(c) = s.chats.get_mut(&canonical_chat) {
                                                                c.last_message = Some(item.text.clone());
                                                                c.timestamp = now;
                                                            }
                                                            let _ = s.db.update_chat_last_message(&canonical_chat, Some(&item.text), now);
                                                        }
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::NewMessage(item)));
                                                    }
                                                    Err(e) => {
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Reply failed: {}", e))));
                                                    }
                                                }
                                            } else {
                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error("Reply target not found".to_string())));
                                            }
                                        }
                                    }

                                    WaCommand::MuteChat { chat_jid, muted } => {
                                        let canonical_chat = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&chat_jid, &s.lid_pn_map)
                                        };
                                        if let Ok(jid) = canonical_chat.parse::<Jid>() {
                                            let res = if muted {
                                                client.chat_actions().mute_chat(&jid).await
                                            } else {
                                                client.chat_actions().unmute_chat(&jid).await
                                            };
                                            match res {
                                                Ok(_) => {
                                                    let mut s = state_clone.write().await;
                                                    if let Some(c) = s.chats.get_mut(&canonical_chat) {
                                                        c.muted = muted;
                                                    }
                                                    let _ = s.db.update_chat_muted(&canonical_chat, muted);
                                                    emit_chat_list(&app_event_proxy, &s.chats);
                                                }
                                                Err(e) => {
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Mute failed: {}", e))));
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::ArchiveChat { chat_jid, archived } => {
                                        let canonical_chat = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&chat_jid, &s.lid_pn_map)
                                        };
                                        if let Ok(jid) = canonical_chat.parse::<Jid>() {
                                            let res = if archived {
                                                client.chat_actions().archive_chat(&jid, None).await
                                            } else {
                                                client.chat_actions().unarchive_chat(&jid, None).await
                                            };
                                            match res {
                                                Ok(_) => {
                                                    let mut s = state_clone.write().await;
                                                    if let Some(c) = s.chats.get_mut(&canonical_chat) {
                                                        c.archived = archived;
                                                    }
                                                    let _ = s.db.update_chat_archived(&canonical_chat, archived);
                                                    emit_chat_list(&app_event_proxy, &s.chats);
                                                }
                                                Err(e) => {
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Archive failed: {}", e))));
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::MarkUnread { chat_jid } => {
                                        let canonical_chat = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&chat_jid, &s.lid_pn_map)
                                        };
                                        if let Ok(jid) = canonical_chat.parse::<Jid>() {
                                            match client.chat_actions().mark_chat_as_read(&jid, false, None).await {
                                                Ok(_) => {
                                                    let mut s = state_clone.write().await;
                                                    let mut new_unread = 1u32;
                                                    if let Some(c) = s.chats.get_mut(&canonical_chat) {
                                                        c.unread_count = c.unread_count.max(1);
                                                        new_unread = c.unread_count;
                                                    }
                                                    let _ = s.db.update_chat_unread(&canonical_chat, new_unread);
                                                    emit_chat_list(&app_event_proxy, &s.chats);
                                                }
                                                Err(e) => {
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Mark unread failed: {}", e))));
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::DeleteChatServer { chat_jid } => {
                                        let canonical_chat = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&chat_jid, &s.lid_pn_map)
                                        };
                                        if let Ok(jid) = canonical_chat.parse::<Jid>() {
                                            match client.chat_actions().delete_chat(&jid, false, None).await {
                                                Ok(_) => {
                                                    let mut s = state_clone.write().await;
                                                    s.chats.remove(&canonical_chat);
                                                    s.messages.remove(&canonical_chat);
                                                    let _ = s.db.delete_chat(&canonical_chat);
                                                    emit_chat_list(&app_event_proxy, &s.chats);
                                                }
                                                Err(e) => {
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Delete chat failed: {}", e))));
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::StarMessage { chat_jid, msg_id, from_me, sender_jid, starred } => {
                                        let canonical_chat = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&chat_jid, &s.lid_pn_map)
                                        };
                                        if let Ok(chat) = canonical_chat.parse::<Jid>() {
                                            if let Ok(mid) = MessageId::new(&msg_id) {
                                                let sender = if from_me { None } else { sender_jid.parse::<Jid>().ok() };
                                                if let Ok(target) = MessageRef::new(&chat, mid, sender.as_ref(), from_me) {
                                                    let res = if starred {
                                                        client.chat_actions().star_message(&target).await
                                                    } else {
                                                        client.chat_actions().unstar_message(&target).await
                                                    };
                                                    match res {
                                                        Ok(_) => {
                                                            let mut s = state_clone.write().await;
                                                            if let Some(ms) = s.messages.get_mut(&canonical_chat) {
                                                                for m in ms.iter_mut() {
                                                                    if m.id == msg_id {
                                                                        m.starred = starred;
                                                                    }
                                                                }
                                                            }
                                                            let _ = s.db.update_message_starred(&canonical_chat, &msg_id, starred);
                                                            drop(s);
                                                            let ev = WaBackendEvent::MessageStarred { chat_jid: canonical_chat, msg_id, starred };
                                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                                        }
                                                        Err(e) => {
                                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Star failed: {}", e))));
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::ForwardMessage { to_chat, from_chat, msg_id } => {
                                        let (canonical_to, canonical_from) = {
                                            let s = state_clone.read().await;
                                            (
                                                canonicalize_jid(&to_chat, &s.lid_pn_map),
                                                canonicalize_jid(&from_chat, &s.lid_pn_map),
                                            )
                                        };
                                        if let Ok(to) = canonical_to.parse::<Jid>() {
                                            let msg = {
                                                let s = state_clone.read().await;
                                                s.media_blobs.get(&msg_id).map(|b| (**b).clone()).or_else(|| {
                                                    s.messages.get(&canonical_from).and_then(|ms| {
                                                        ms.iter().find(|m| m.id == msg_id).map(|m| {
                                                            let mut q = wa::Message::default();
                                                            q.conversation = Some(m.text.clone());
                                                            q
                                                        })
                                                    })
                                                })
                                            };
                                            if let Some(m) = msg {
                                                match client.forward_message(to, &m).await {
                                                    Ok(_) => {
                                                        println!("[Lotus WA] Forwarded {} to {}", msg_id, canonical_to);
                                                    }
                                                    Err(e) => {
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Forward failed: {}", e))));
                                                    }
                                                }
                                            } else {
                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error("Forward target not found".to_string())));
                                            }
                                        }
                                    }

                                    WaCommand::FetchHistoryPage { chat_jid, oldest_id, oldest_from_me, oldest_ts } => {
                                        let (canonical_chat, local_page) = {
                                            let s = state_clone.read().await;
                                            let canonical = canonicalize_jid(&chat_jid, &s.lid_pn_map);
                                            let local = s.messages.get(&canonical).and_then(|all| {
                                                let idx = all.iter().position(|m| m.id == oldest_id)?;
                                                if idx > 0 {
                                                    let new_start = idx.saturating_sub(250);
                                                    Some((all[new_start..].to_vec(), idx - new_start))
                                                } else {
                                                    None
                                                }
                                            });
                                            (canonical, local)
                                        };
                                        if let Some((expanded_msgs, added)) = local_page {
                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatMessages {
                                                chat_jid: canonical_chat.clone(),
                                                messages: expanded_msgs,
                                            }));
                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::HistoryPage {
                                                chat_jid: canonical_chat,
                                                added_count: added,
                                                has_more: true,
                                            }));
                                        } else if let Ok(jid) = canonical_chat.parse::<Jid>() {
                                            let req_id = client.generate_message_id();
                                            let req_id_str = req_id.to_string();
                                            {
                                                let mut s = state_clone.write().await;
                                                s.pending_history_requests.insert(req_id_str.clone(), canonical_chat.clone());
                                            }
                                            // Protocol field `oldest_msg_timestamp_ms` expects Unix seconds.
                                            let anchor_ts = if oldest_ts > 10_000_000_000 {
                                                oldest_ts / 1000
                                            } else if oldest_ts <= 0 {
                                                now_unix_secs() as i64
                                            } else {
                                                oldest_ts
                                            };
                                            println!("[Lotus WA] Fetching history page for {} before {} (ts={}, req={})", canonical_chat, oldest_id, anchor_ts, req_id_str);
                                            if let Err(e) = client
                                                .fetch_message_history_with_id(&jid, &oldest_id, oldest_from_me, anchor_ts, 50, &req_id)
                                                .await
                                            {
                                                eprintln!("[Lotus WA] History page fetch failed: {:?}", e);
                                                let mut s = state_clone.write().await;
                                                s.pending_history_requests.remove(&req_id_str);
                                                drop(s);
                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::HistoryPage {
                                                    chat_jid: canonical_chat,
                                                    added_count: 0,
                                                    has_more: false,
                                                }));
                                            }
                                        }
                                    }

                                    WaCommand::CreatePoll { chat_jid, name, options_csv } => {
                                        let canonical_chat = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&chat_jid, &s.lid_pn_map)
                                        };
                                        if let Ok(jid) = canonical_chat.parse::<Jid>() {
                                            let options: Vec<String> = options_csv
                                                .split('|')
                                                .map(|x| x.trim().to_string())
                                                .filter(|x| !x.is_empty())
                                                .collect();
                                            if options.len() < 2 {
                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error("A poll needs at least two options.".to_string())));
                                            } else {
                                                match client.polls().create(jid, &name, &options, 1).await {
                                                    Ok(_) => {
                                                        let now = SystemTime::now()
                                                            .duration_since(UNIX_EPOCH)
                                                            .unwrap_or_default()
                                                            .as_secs();
                                                        let item = ChatMessageItem {
                                                            id: format!("poll-{}", now),
                                                            chat_jid: canonical_chat.clone(),
                                                            sender_jid: "me".to_string(),
                                                            sender_name: "You".to_string(),
                                                            text: format!("📊 Poll: {}", name),
                                                            timestamp: now,
                                                            from_me: true,
                                                            status: "sent".to_string(),
                                                            media_type: None,
                                                            media_duration: None,
                                                            thumbnail_data: None,
                                                            file_name: None,
                                                            file_size: None,
                                                            media_url: None,
                                                            reactions: Vec::new(),
                                                            starred: false,
                                                        };
                                                        {
                                                            let mut s = state_clone.write().await;
                                                            let entry = s.messages.entry(canonical_chat.clone()).or_default();
                                                            if !entry.iter().any(|m| m.id == item.id) {
                                                                entry.push(item.clone());
                                                            }
                                                            let _ = s.db.upsert_message(&msg_to_db(&item));
                                                            if let Some(c) = s.chats.get_mut(&canonical_chat) {
                                                                c.last_message = Some(item.text.clone());
                                                                c.timestamp = now;
                                                            }
                                                            let _ = s.db.update_chat_last_message(&canonical_chat, Some(&item.text), now);
                                                        }
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::NewMessage(item)));
                                                    }
                                                    Err(e) => {
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Poll failed: {}", e))));
                                                    }
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::CreateGroup { name, participants_csv } => {
                                        let participants: Vec<GroupParticipantOptions> = participants_csv
                                            .split(',')
                                            .map(|p| p.trim().to_string())
                                            .filter(|p| p.len() >= 8)
                                            .filter_map(|p| p.parse::<Jid>().ok())
                                            .map(|jid| GroupParticipantOptions::builder().jid(jid).build())
                                            .collect();
                                        if participants.is_empty() {
                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error("Add at least one member phone number.".to_string())));
                                        } else {
                                            match client
                                                .groups()
                                                .create_group(GroupCreateOptions::builder().subject(name.clone()).participants(participants).build())
                                                .await
                                            {
                                                Ok(result) => {
                                                    let gid = strip_device_suffix(&result.metadata.id.to_string());
                                                    let subject = result.metadata.subject.clone().unwrap_or_else(|| name.clone());
                                                    let now = SystemTime::now()
                                                        .duration_since(UNIX_EPOCH)
                                                        .unwrap_or_default()
                                                        .as_secs();
                                                    {
                                                        let mut s = state_clone.write().await;
                                                        let chat = s.chats.entry(gid.clone()).or_insert_with(|| ChatContact {
                                                            jid: gid.clone(),
                                                            name: subject.clone(),
                                                            address_book_name: None,
                                                            push_name: Some(subject.clone()),
                                                            avatar_url: None,
                                                            last_message: None,
                                                            timestamp: now,
                                                            unread_count: 0,
                                                            is_pinned: false,
                                                            is_online: false,
                                                            is_group: true,
                                                            is_channel: false,
                                                            archived: false,
                                                            muted: false,
                                                            is_self: false,
                                                            group_meta_failed: false,
                                                            parent_group_jid: None,
                                                            is_parent_group: false,
                                                            is_announcement_group: false,
                                                        }).clone();
                                                        s.pushnames.insert(gid.clone(), subject);
                                                        let _ = s.db.upsert_chat(&chat_to_db(&chat));
                                                        emit_chat_list(&app_event_proxy, &s.chats);
                                                    }
                                                    println!("[Lotus WA] Group created: {}", gid);
                                                }
                                                Err(e) => {
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Group creation failed: {}", e))));
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::SetAbout { text } => {
                                        match client.profile().set_text_status(&text, None, TextStatusExpiry::Never).await {
                                            Ok(_) => {
                                                println!("[Lotus WA] About text updated");
                                            }
                                            Err(e) => {
                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("About update failed: {}", e))));
                                            }
                                        }
                                    }

                                    WaCommand::NewChat { phone, name } => {
                                        let digits: String = phone.chars().filter(|c| c.is_ascii_digit()).collect();
                                        let jid_str = format!("{}@s.whatsapp.net", digits);
                                        if digits.len() < 8 {
                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error("Enter the full number incl. country code, e.g. 15551234567.".to_string())));
                                        } else if let Ok(jid) = jid_str.parse::<Jid>() {
                                            match client.contacts().is_on_whatsapp(&[jid.clone()]).await {
                                                Ok(results) => {
                                                    let registered = results.first().map(|r| r.is_registered).unwrap_or(false);
                                                    if registered {
                                                        let now = SystemTime::now()
                                                            .duration_since(UNIX_EPOCH)
                                                            .unwrap_or_default()
                                                            .as_secs();
                                                        {
                                                            let mut s = state_clone.write().await;
                                                            let canonical_chat = canonicalize_jid(&jid_str, &s.lid_pn_map);
                                                            let trimmed = name.trim().to_string();
                                                            let ab_name = if trimmed.is_empty() { None } else { Some(trimmed.clone()) };
                                                            if let Some(ref ab) = ab_name {
                                                                let contact_db = {
                                                                    let entry = s.contacts.entry(canonical_chat.clone()).or_insert_with(|| DbContact {
                                                                        jid: canonical_chat.clone(),
                                                                        full_name: None,
                                                                        first_name: None,
                                                                        push_name: None,
                                                                        updated_at: now,
                                                                    });
                                                                    entry.full_name = Some(ab.clone());
                                                                    entry.updated_at = now;
                                                                    entry.clone()
                                                                };
                                                                let _ = s.db.upsert_contact(&contact_db);
                                                            }
                                                            let is_self = is_self_chat(&canonical_chat, &s.self_jids);
                                                            let display = resolve_chat_display_name(
                                                                &canonical_chat,
                                                                ab_name.as_deref(),
                                                                &s.contacts,
                                                                &s.pushnames,
                                                                &s.lid_pn_map,
                                                                &s.self_jids,
                                                                s.push_name.as_deref(),
                                                            );
                                                            let chat = {
                                                                let entry = s.chats.entry(canonical_chat.clone()).or_insert_with(|| ChatContact {
                                                                    jid: canonical_chat.clone(),
                                                                    name: display.clone(),
                                                                    address_book_name: ab_name.clone(),
                                                                    push_name: None,
                                                                    avatar_url: None,
                                                                    archived: false,
                                                                    muted: false,
                                                                    last_message: None,
                                                                    timestamp: now,
                                                                    unread_count: 0,
                                                                    is_pinned: false,
                                                                    is_online: false,
                                                                    is_group: false,
                                                                    is_channel: false,
                                                                    is_self,
                                                                    group_meta_failed: false,
                                                                    parent_group_jid: None,
                                                                    is_parent_group: false,
                                                                    is_announcement_group: false,
                                                                });
                                                                if ab_name.is_some() {
                                                                    entry.address_book_name = ab_name;
                                                                    entry.name = display;
                                                                }
                                                                entry.clone()
                                                            };
                                                            let _ = s.db.upsert_chat(&chat_to_db(&chat));
                                                            emit_chat_list(&app_event_proxy, &s.chats);
                                                        }
                                                        println!("[Lotus WA] New chat created with {}", jid_str);
                                                    } else {
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("{} is not registered on WhatsApp", digits))));
                                                    }
                                                }
                                                Err(e) => {
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Number lookup failed: {}", e))));
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::Relink => {
                                        println!("[Lotus WA] Relink initiated: aborting current session to start fresh pairing...");
                                        should_relink = true;
                                        break;
                                    }
                                }
                            }

                            ev_res = event_rx.recv() => {
                                let Ok(wa_ev) = ev_res else { break; };
                                use wa_events::Event as E;
                                match &*wa_ev {
                                    E::PairingQrCode(qr) => {
                                        println!("[Lotus WA] Pairing QR Code generated");
                                        let qr_str = qr.code.clone();
                                        let svg = match qrcode::QrCode::new(&qr_str) {
                                            Ok(c) => c.render::<qrcode::render::svg::Color>()
                                                .min_dimensions(260, 260)
                                                .dark_color(qrcode::render::svg::Color("#000000"))
                                                .light_color(qrcode::render::svg::Color("#ffffff"))
                                                .build(),
                                            Err(_) => "".to_string(),
                                        };

                                        let ev = WaBackendEvent::QrCode {
                                            code: qr_str,
                                            svg,
                                        };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::PairSuccess(_) => {
                                        println!("[Lotus WA] Device pair success event received!");
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::PairSuccess));
                                    }

                                    E::Connected(_) => {
                                        let pn = client.pn();
                                        let pn_str = pn.as_ref().map(|j| strip_device_suffix(&j.to_string()));
                                        let lid = client.lid();
                                        let lid_str = lid.as_ref().map(|j| strip_device_suffix(&j.to_string()));
                                        let raw_push = client.push_name();
                                        let name = if raw_push.trim().is_empty() { None } else { Some(raw_push) };
                                        println!("[Lotus WA] Connected as {:?} ({:?})", name, pn_str);
                                        let need_auto_resync = {
                                            let mut s = state_clone.write().await;
                                            s.is_connected = true;
                                            s.phone = pn_str.clone();
                                            if name.is_some() {
                                                s.push_name = name.clone();
                                            }
                                            // Track our own JIDs so self-chats are labeled "<push_name> (You)" / "You"
                                            if let Some(ref full) = pn_str {
                                                let raw = raw_user_part(full).to_string();
                                                s.self_jids.insert(full.clone());
                                                if !raw.is_empty() {
                                                    s.self_jids.insert(raw);
                                                }
                                            }
                                            if let Some(ref full) = lid_str {
                                                let raw = raw_user_part(full).to_string();
                                                s.self_jids.insert(full.clone());
                                                if !raw.is_empty() {
                                                    s.self_jids.insert(raw);
                                                }
                                            }
                                            let self_list: Vec<String> = s.self_jids.iter().cloned().collect();
                                            let _ = s.db.set_self_jids(&self_list);

                                            if let (Some(ref l), Some(ref p)) = (&lid_str, &pn_str) {
                                                learn_lid_pn_and_merge(&mut s, l, p);
                                            }

                                            // Update any existing self-chat label & is_self flag
                                            let self_label = self_chat_label(s.push_name.as_deref());
                                            let self_jids_copy: Vec<String> = s
                                                .chats
                                                .keys()
                                                .filter(|j| is_self_chat(j, &s.self_jids))
                                                .cloned()
                                                .collect();
                                            for sj in self_jids_copy {
                                                if let Some(c) = s.chats.get_mut(&sj) {
                                                    c.is_self = true;
                                                    c.name = self_label.clone();
                                                    let db_c = chat_to_db(c);
                                                    let _ = s.db.upsert_chat(&db_c);
                                                }
                                            }
                                            emit_chat_list(&app_event_proxy, &s.chats);

                                            let has_any_ab = s.contacts.values().any(|c| address_book_name_of(c).is_some());
                                            let has_any_pin_or_archive = s.chats.values().any(|c| c.is_pinned || c.archived);
                                            if !s.auto_resync_attempted
                                                && !s.chats.is_empty()
                                                && (!has_any_ab || !has_any_pin_or_archive)
                                            {
                                                s.auto_resync_attempted = true;
                                                true
                                            } else {
                                                false
                                            }
                                        };

                                        // Sync participating groups & communities, channels, and verified business names after connect
                                        let gc_client = client.clone();
                                        let gc_state = state_clone.clone();
                                        let gc_proxy = app_event_proxy.clone();
                                        tokio::spawn(async move {
                                            tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
                                            if let Err(e) = sync_groups_and_communities(&gc_client, &gc_state, &gc_proxy).await {
                                                println!("[Lotus WA] Participating groups sync failed: {}", e);
                                            }
                                            sync_channels_and_verified_names(&gc_client, &gc_state, &gc_proxy).await;
                                            if need_auto_resync {
                                                println!("[Lotus WA] No address-book names cached yet; running one-time app-state snapshot resync...");
                                                perform_app_state_resync(&gc_client, &gc_state, &gc_proxy, false).await;
                                            }
                                            // Polite serial background prefetch for top sparse recent chats (ZapFast prefetch parity)
                                            tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;
                                            let sparse_targets: Vec<String> = {
                                                let mut s = gc_state.write().await;
                                                if !s.is_connected {
                                                    Vec::new()
                                                } else {
                                                    let mut list: Vec<(String, u64)> = s
                                                        .chats
                                                        .values()
                                                        .filter(|c| {
                                                            !c.is_channel
                                                                && !c.is_parent_group
                                                                && !c.archived
                                                                && s.messages.get(&c.jid).map(|v| v.is_empty()).unwrap_or(true)
                                                                && !s.on_demand_requested.contains(&c.jid)
                                                        })
                                                        .map(|c| (c.jid.clone(), c.timestamp))
                                                        .collect();
                                                    list.sort_by(|a, b| b.1.cmp(&a.1));
                                                    list.truncate(12);
                                                    for (j, _) in &list {
                                                        s.on_demand_requested.insert(j.clone());
                                                    }
                                                    list.into_iter().map(|(j, _)| j).collect()
                                                }
                                            };
                                            println!("[Lotus WA] Background sparse prefetch queued {} chats", sparse_targets.len());
                                            for target_jid_str in sparse_targets {
                                                {
                                                    let s = gc_state.read().await;
                                                    if !s.is_connected {
                                                        break;
                                                    }
                                                    if s.messages.get(&target_jid_str).map(|v| !v.is_empty()).unwrap_or(false) {
                                                        continue;
                                                    }
                                                }
                                                if let Ok(jid) = target_jid_str.parse::<Jid>() {
                                                    let req_id = gc_client.generate_message_id();
                                                    let req_id_str = req_id.to_string();
                                                    {
                                                        let mut s = gc_state.write().await;
                                                        s.pending_history_requests.insert(req_id_str.clone(), target_jid_str.clone());
                                                    }
                                                    let ts = now_unix_secs() as i64;
                                                    println!("[Lotus WA] Background sparse prefetch requesting {} (ts={}, req={})", target_jid_str, ts, req_id_str);
                                                    if let Err(e) = gc_client
                                                        .fetch_message_history_with_id(&jid, "", false, ts, 30, &req_id)
                                                        .await
                                                    {
                                                        println!("[Lotus WA] Background sparse prefetch error for {}: {}", target_jid_str, e);
                                                        let mut s = gc_state.write().await;
                                                        s.pending_history_requests.remove(&req_id_str);
                                                        break;
                                                    }
                                                }
                                                tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;
                                            }
                                        });

                                        // Backfill group names & community hierarchy from metadata (rate-limited, most recent
                                        // first), skipping permanently failed lookups (403/404/410).
                                        let bf_client = client.clone();
                                        let bf_state = state_clone.clone();
                                        let bf_proxy = app_event_proxy.clone();
                                        tokio::spawn(async move {
                                            tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
                                            let groups: Vec<String> = {
                                                let s = bf_state.read().await;
                                                let mut g: Vec<(String, u64)> = s
                                                    .chats
                                                    .values()
                                                    .filter(|c| {
                                                        c.is_group
                                                            && !c.group_meta_failed
                                                            && !s.failed_group_lookups.contains(&c.jid)
                                                    })
                                                    .map(|c| (c.jid.clone(), c.timestamp))
                                                    .collect();
                                                g.sort_by(|a, b| b.1.cmp(&a.1));
                                                g.into_iter().take(40).map(|(j, _)| j).collect()
                                            };
                                            let mut bf_updated = 0usize;
                                            for gid in groups {
                                                if let Ok(jid) = gid.parse::<Jid>() {
                                                    match bf_client.groups().fetch_metadata(&jid).await {
                                                        Ok(meta) => {
                                                            let mut s = bf_state.write().await;
                                                            let parent_jid = meta.parent_group_jid.as_ref().map(|j| j.to_string());
                                                            let is_parent = meta.is_parent_group;
                                                            let is_announce = meta.is_default_sub_group;
                                                            if let Some(c) = s.chats.get_mut(&gid) {
                                                                c.is_parent_group = is_parent;
                                                                c.parent_group_jid = parent_jid.clone();
                                                                c.is_announcement_group = is_announce;
                                                            }
                                                            let _ = s.db.update_chat_community(
                                                                &gid,
                                                                parent_jid.as_deref(),
                                                                is_parent,
                                                                is_announce,
                                                            );
                                                            if let Some(subject) = meta.subject.as_deref() {
                                                                let subject = subject.trim();
                                                                if !subject.is_empty() {
                                                                    s.pushnames.insert(gid.clone(), subject.to_string());
                                                                    let updated_fields = s.chats.get_mut(&gid).map(|c| {
                                                                        c.name = subject.to_string();
                                                                        c.push_name = Some(subject.to_string());
                                                                        (c.name.clone(), c.address_book_name.clone(), c.push_name.clone())
                                                                    });
                                                                    if let Some((cname, ab, push)) = updated_fields {
                                                                        let _ = s.db.update_chat_name_fields(
                                                                            &gid,
                                                                            &cname,
                                                                            ab.as_deref(),
                                                                            push.as_deref(),
                                                                        );
                                                                    }
                                                                }
                                                            }
                                                            bf_updated += 1;
                                                            if bf_updated % 8 == 0 {
                                                                emit_chat_list(&bf_proxy, &s.chats);
                                                            }
                                                        }
                                                        Err(e) => {
                                                            if is_permanent_group_error(&e) {
                                                                eprintln!("[Lotus WA] Group metadata permanently unavailable for {}: {:?} — suppressing future retries", gid, e);
                                                                let mut s = bf_state.write().await;
                                                                s.failed_group_lookups.insert(gid.clone());
                                                                if let Some(c) = s.chats.get_mut(&gid) {
                                                                    c.group_meta_failed = true;
                                                                }
                                                                let _ = s.db.update_chat_group_meta_failed(&gid, true);
                                                            } else {
                                                                eprintln!("[Lotus WA] Group metadata fetch failed for {}: {:?}", gid, e);
                                                            }
                                                        }
                                                    }
                                                    tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
                                                }
                                            }
                                            if bf_updated > 0 {
                                                let s = bf_state.read().await;
                                                emit_chat_list(&bf_proxy, &s.chats);
                                            }
                                            println!("[Lotus WA] Group metadata backfill complete");
                                        });

                                        // Avatar backfill: profile/group pictures for recent chats.
                                        let av_client = client.clone();
                                        let av_state = state_clone.clone();
                                        let av_proxy = app_event_proxy.clone();
                                        let av_dir = media_dir.clone();
                                        tokio::spawn(async move {
                                            tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;
                                            let targets: Vec<(String, bool)> = {
                                                let s = av_state.read().await;
                                                let mut v: Vec<(String, u64, bool)> = s
                                                    .chats
                                                    .values()
                                                    .filter(|c| {
                                                        c.avatar_url.is_none()
                                                            && !c.jid.ends_with("@newsletter")
                                                            && !c.jid.ends_with("@broadcast")
                                                    })
                                                    .map(|c| (c.jid.clone(), c.timestamp, c.is_group))
                                                    .collect();
                                                v.sort_by(|a, b| b.1.cmp(&a.1));
                                                v.into_iter().take(30).map(|(j, _, g)| (j, g)).collect()
                                            };
                                            for (jid_str, is_group) in targets {
                                                fetch_avatar(&av_client, &av_dir, &jid_str, is_group, &av_state, &av_proxy).await;
                                                tokio::time::sleep(tokio::time::Duration::from_millis(1500)).await;
                                            }
                                            println!("[Lotus WA] Avatar backfill complete");
                                        });
                                        let ev = WaBackendEvent::Connected { phone: pn_str, push_name: name };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::Disconnected(d) => {
                                        let reason = d.reason.to_string();
                                        println!("[Lotus WA] Disconnected: {}", reason);
                                        {
                                            let mut s = state_clone.write().await;
                                            s.is_connected = false;
                                        }
                                        let ev = WaBackendEvent::Disconnected { reason };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    // Incremental Streaming HistorySync Reader
                                    E::HistorySync(lazy) => {
                                        let req_session_id = lazy.peer_data_request_session_id().map(|s| s.to_string());
                                        println!("[Lotus WA] HistorySync received! sync_type: {:?}, req_id: {:?}", lazy.sync_type(), req_session_id);
                                        let mut s = state_clone.write().await;

                                        let mut stream = lazy.stream();
                                        let mut conv_count = 0usize;
                                        let mut msg_count = 0usize;
                                        let mut added_for_page = 0usize;
                                        let now_secs = SystemTime::now()
                                            .duration_since(UNIX_EPOCH)
                                            .unwrap_or_default()
                                            .as_secs();

                                        // Step 1: Collect conversations from stream first
                                        let mut raw_convs = Vec::new();
                                        while let Ok(Some(conv)) = stream.next_conversation() {
                                            raw_convs.push(conv);
                                        }

                                        let mut contacts_to_upsert: HashMap<String, DbContact> = HashMap::new();
                                        let mut chats_to_upsert: HashMap<String, DbChat> = HashMap::new();
                                        let mut msgs_to_upsert: Vec<DbMessage> = Vec::new();
                                        let mut media_to_upsert: Vec<DbMediaParams> = Vec::new();

                                        // Step 2: Ingest remainder for LID mappings & pushnames before name resolution
                                        let mut calls_to_upsert: Vec<DbCall> = Vec::new();
                                        if let Ok(remainder) = stream.remainder() {
                                            for m in &remainder.phone_number_to_lid_mappings {
                                                if let (Some(lid), Some(pn)) = (&m.lid_jid, &m.pn_jid) {
                                                    learn_lid_pn_and_merge(&mut s, lid, pn);
                                                }
                                            }
                                            for p in &remainder.pushnames {
                                                if let (Some(id), Some(pname)) = (&p.id, &p.pushname) {
                                                    if let Some(trimmed) = sanitize_pushname(Some(pname.as_str())) {
                                                        let cjid = canonicalize_jid(id, &s.lid_pn_map);
                                                        s.pushnames.insert(cjid.clone(), trimmed.clone());
                                                        s.pushnames.insert(raw_user_part(&cjid).to_string(), trimmed.clone());
                                                        if cjid.ends_with("@s.whatsapp.net") || cjid.ends_with("@lid") {
                                                            let c_entry = s.contacts.entry(cjid.clone()).or_insert_with(|| DbContact {
                                                                jid: cjid.clone(),
                                                                full_name: None,
                                                                first_name: None,
                                                                push_name: None,
                                                                updated_at: now_secs,
                                                            });
                                                            if c_entry.push_name.as_deref() != Some(trimmed.as_str()) {
                                                                c_entry.push_name = Some(trimmed);
                                                                c_entry.updated_at = now_secs;
                                                                contacts_to_upsert.insert(cjid.clone(), c_entry.clone());
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                            for rec in &remainder.call_log_records {
                                                let ts = rec.start_time.unwrap_or(0).max(0) as u64;
                                                let raw_creator = rec.call_creator_jid.as_deref().unwrap_or("");
                                                let caller_jid = if raw_creator.is_empty() {
                                                    rec.participants
                                                        .first()
                                                        .and_then(|p| p.user_jid.as_deref())
                                                        .map(|j| canonicalize_jid(j, &s.lid_pn_map))
                                                        .unwrap_or_default()
                                                } else {
                                                    canonicalize_jid(raw_creator, &s.lid_pn_map)
                                                };
                                                let group_jid = rec.group_jid.as_deref().filter(|g| !g.is_empty());
                                                let is_outgoing = !raw_creator.is_empty() && is_self_chat(&caller_jid, &s.self_jids);
                                                let peer_jid = if let Some(gj) = group_jid {
                                                    canonicalize_jid(gj, &s.lid_pn_map)
                                                } else if is_outgoing {
                                                    rec.participants
                                                        .iter()
                                                        .filter_map(|p| p.user_jid.as_deref())
                                                        .map(|j| canonicalize_jid(j, &s.lid_pn_map))
                                                        .find(|j| !is_self_chat(j, &s.self_jids))
                                                        .unwrap_or_else(|| caller_jid.clone())
                                                } else {
                                                    caller_jid.clone()
                                                };
                                                if peer_jid.is_empty() {
                                                    continue;
                                                }
                                                let call_id = rec
                                                    .call_id
                                                    .as_deref()
                                                    .filter(|c| !c.is_empty())
                                                    .map(str::to_string)
                                                    .unwrap_or_else(|| format!("hist_{}_{}", peer_jid, ts));
                                                let outcome = call_result_to_outcome(rec.call_result);
                                                let caller_name = resolve_chat_display_name(
                                                    &peer_jid,
                                                    None,
                                                    &s.contacts,
                                                    &s.pushnames,
                                                    &s.lid_pn_map,
                                                    &s.self_jids,
                                                    s.push_name.as_deref(),
                                                );
                                                let entry = CallEntry {
                                                    id: call_id,
                                                    chat_jid: peer_jid,
                                                    caller_jid,
                                                    caller_name,
                                                    is_video: rec.is_video.unwrap_or(false),
                                                    direction: if is_outgoing { "outgoing".to_string() } else { "incoming".to_string() },
                                                    outcome: outcome.to_string(),
                                                    duration_secs: rec.duration.unwrap_or(0).max(0) as u64,
                                                    timestamp: ts,
                                                };
                                                calls_to_upsert.push(call_to_db(&entry));
                                                if let Some(existing) = s.calls.iter_mut().find(|c| c.id == entry.id) {
                                                    *existing = entry;
                                                } else {
                                                    s.calls.push(entry);
                                                }
                                            }
                                            if !calls_to_upsert.is_empty() {
                                                s.calls.sort_by(|a, b| b.timestamp.cmp(&a.timestamp));
                                                if s.calls.len() > 500 {
                                                    s.calls.truncate(500);
                                                }
                                                let _ = s.db.upsert_calls(&calls_to_upsert);
                                            }
                                        }

                                        // Also learn any conv-level pn_jid / lid_jid pairs before building chats
                                        for conv in &raw_convs {
                                            match (conv.lid_jid.as_deref(), conv.pn_jid.as_deref()) {
                                                (Some(l), Some(p)) => {
                                                    learn_lid_pn_and_merge(&mut s, l, p);
                                                }
                                                (None, Some(p)) if conv.id.ends_with("@lid") => {
                                                    learn_lid_pn_and_merge(&mut s, &conv.id, p);
                                                }
                                                (Some(l), None) if conv.id.ends_with("@s.whatsapp.net") => {
                                                    learn_lid_pn_and_merge(&mut s, l, &conv.id);
                                                }
                                                _ => {}
                                            }
                                        }

                                        // Step 3: Process all conversations with canonical JIDs & resolved contacts
                                        for conv in raw_convs {
                                            let chat_jid = canonicalize_jid(&conv.id, &s.lid_pn_map);
                                            if chat_jid.is_empty()
                                                || chat_jid == "status@broadcast"
                                                || chat_jid.ends_with("@broadcast")
                                            {
                                                continue;
                                            }

                                            let is_self = is_self_chat(&chat_jid, &s.self_jids);
                                            let is_group = chat_jid.ends_with("@g.us");
                                            let is_channel = chat_jid.ends_with("@newsletter");

                                            let explicit_name_owned = conv
                                                .name
                                                .as_deref()
                                                .and_then(|n| sanitize_pushname(Some(n)))
                                                .or_else(|| {
                                                    conv.display_name
                                                        .as_deref()
                                                        .and_then(|n| sanitize_pushname(Some(n)))
                                                })
                                                .or_else(|| {
                                                    conv.username
                                                        .as_deref()
                                                        .and_then(|n| sanitize_pushname(Some(n)))
                                                });
                                            let explicit_name = explicit_name_owned.as_deref();
                                            if let Some(trimmed) = explicit_name {
                                                if is_group || is_channel || !is_masked_pushname(trimmed) {
                                                    s.pushnames.insert(chat_jid.clone(), trimmed.to_string());
                                                    s.pushnames.insert(raw_user_part(&chat_jid).to_string(), trimmed.to_string());
                                                }
                                            }

                                            let name = resolve_chat_display_name(
                                                &chat_jid,
                                                explicit_name,
                                                &s.contacts,
                                                &s.pushnames,
                                                &s.lid_pn_map,
                                                &s.self_jids,
                                                s.push_name.as_deref(),
                                            );

                                            let timestamp = conv.last_msg_timestamp
                                                .or(conv.conversation_timestamp)
                                                .unwrap_or(0);
                                            let is_pinned = conv.pinned.unwrap_or(0) > 0;
                                            let archived = conv.archived.unwrap_or(false);
                                            let muted = conv.mute_end_time.map(|m| m > 0).unwrap_or(false);

                                            let mut chat_messages: Vec<ChatMessageItem> = Vec::new();

                                            for sync_msg in &conv.messages {
                                                if let Some(web_msg) = sync_msg.message.as_option() {
                                                    let from_me = web_msg.key.from_me.unwrap_or(false);
                                                    let msg_id = web_msg.key.id.clone().unwrap_or_default();
                                                    if msg_id.is_empty() {
                                                        continue;
                                                    }
                                                    let msg_ts = web_msg.message_timestamp.unwrap_or(timestamp);

                                                    let raw_sender = web_msg.participant.clone()
                                                        .or_else(|| web_msg.key.remote_jid.clone())
                                                        .unwrap_or_else(|| chat_jid.clone());
                                                    let sender_jid = if from_me {
                                                        "me".to_string()
                                                    } else {
                                                        canonicalize_jid(&raw_sender, &s.lid_pn_map)
                                                    };

                                                    let sender_name = if from_me {
                                                        "You".to_string()
                                                    } else {
                                                        if let Some(pn) = web_msg.push_name.as_deref() {
                                                            let trimmed = pn.trim();
                                                            if !trimmed.is_empty() {
                                                                s.pushnames.insert(sender_jid.clone(), trimmed.to_string());
                                                                s.pushnames.insert(raw_user_part(&sender_jid).to_string(), trimmed.to_string());
                                                                if !is_group && !is_channel {
                                                                    s.pushnames.insert(chat_jid.clone(), trimmed.to_string());
                                                                }
                                                                if sender_jid.ends_with("@s.whatsapp.net") || sender_jid.ends_with("@lid") {
                                                                    let c_entry = s.contacts.entry(sender_jid.clone()).or_insert_with(|| DbContact {
                                                                        jid: sender_jid.clone(),
                                                                        full_name: None,
                                                                        first_name: None,
                                                                        push_name: None,
                                                                        updated_at: now_secs,
                                                                    });
                                                                    if c_entry.push_name.as_deref() != Some(trimmed) {
                                                                        c_entry.push_name = Some(trimmed.to_string());
                                                                        c_entry.updated_at = now_secs;
                                                                        contacts_to_upsert.insert(sender_jid.clone(), c_entry.clone());
                                                                    }
                                                                }
                                                            }
                                                        }
                                                        resolve_chat_display_name(
                                                            &sender_jid,
                                                            web_msg.push_name.as_deref(),
                                                            &s.contacts,
                                                            &s.pushnames,
                                                            &s.lid_pn_map,
                                                            &s.self_jids,
                                                            s.push_name.as_deref(),
                                                        )
                                                    };

                                                    if let Some(raw_msg) = web_msg.message.as_option() {
                                                        let base = raw_msg.get_base_message();
                                                        let (text, media_type, media_duration, thumbnail_data, file_name, file_size) = parse_message_payload(base);

                                                        if media_type.is_some() {
                                                            s.media_blobs.insert(msg_id.clone(), Arc::new(base.clone()));
                                                            if let Some(raw) = extract_media_raw(&base) {
                                                                let mp = StoredMediaParams::stored_of(&raw);
                                                                media_to_upsert.push(media_params_to_db(&msg_id, &mp));
                                                                s.media_params.insert(msg_id.clone(), mp);
                                                            }
                                                        }

                                                        if text.trim().is_empty() && media_type.is_none() && thumbnail_data.is_none() {
                                                            continue;
                                                        }

                                                        chat_messages.push(ChatMessageItem {
                                                            id: msg_id,
                                                            chat_jid: chat_jid.clone(),
                                                            sender_jid,
                                                            sender_name,
                                                            text,
                                                            timestamp: msg_ts,
                                                            from_me,
                                                            status: "delivered".to_string(),
                                                            media_type,
                                                            media_duration,
                                                            thumbnail_data,
                                                            file_name,
                                                            file_size,
                                                            media_url: None,
                                                            starred: false,
                                                            reactions: Vec::new(),
                                                        });
                                                        msg_count += 1;
                                                    } else if let Some(stub_label) = web_msg
                                                        .message_stub_type
                                                        .and_then(missed_call_stub_label)
                                                    {
                                                        chat_messages.push(ChatMessageItem {
                                                            id: msg_id,
                                                            chat_jid: chat_jid.clone(),
                                                            sender_jid,
                                                            sender_name,
                                                            text: stub_label.to_string(),
                                                            timestamp: msg_ts,
                                                            from_me,
                                                            status: "delivered".to_string(),
                                                            media_type: Some("call".to_string()),
                                                            media_duration: None,
                                                            thumbnail_data: None,
                                                            file_name: None,
                                                            file_size: None,
                                                            media_url: None,
                                                            starred: false,
                                                            reactions: Vec::new(),
                                                        });
                                                        msg_count += 1;
                                                    }
                                                }
                                            }

                                            chat_messages.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));
                                            let last_snippet = chat_messages.last().map(|m| m.text.clone());

                                            if !chat_messages.is_empty() {
                                                let existing = s.messages.entry(chat_jid.clone()).or_default();
                                                for mut m in chat_messages {
                                                    if let Some(prev) = existing.iter_mut().find(|em| em.id == m.id) {
                                                        // Preserve local starred, downloaded media_url, and reactions
                                                        m.starred = prev.starred || m.starred;
                                                        if prev.media_url.is_some() {
                                                            m.media_url = prev.media_url.clone();
                                                        }
                                                        if !prev.reactions.is_empty() && m.reactions.is_empty() {
                                                            m.reactions = prev.reactions.clone();
                                                        }
                                                        *prev = m.clone();
                                                        msgs_to_upsert.push(msg_to_db(&m));
                                                    } else {
                                                        msgs_to_upsert.push(msg_to_db(&m));
                                                        existing.push(m);
                                                        added_for_page += 1;
                                                    }
                                                }
                                                existing.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));
                                                if req_session_id.is_some() || (conv_count <= 10 && added_for_page > 0) {
                                                    let total_len = existing.len();
                                                    let start_idx = total_len.saturating_sub(250);
                                                    let ev = WaBackendEvent::ChatMessages {
                                                        chat_jid: chat_jid.clone(),
                                                        messages: existing[start_idx..].to_vec(),
                                                    };
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                                }
                                            }

                                            let conv_marked_unread = conv.marked_as_unread == Some(true);
                                            let conv_unread = match (conv.unread_count, conv_marked_unread) {
                                                (Some(u), true) => Some(u.max(1)),
                                                (Some(u), false) => Some(u),
                                                (None, true) => Some(1),
                                                (None, false) => None,
                                            };
                                            let has_activity = last_snippet.is_some()
                                                || timestamp > 0
                                                || conv_unread.unwrap_or(0) > 0
                                                || is_pinned
                                                || is_group
                                                || is_channel
                                                || is_self;
                                            if has_activity {
                                                let last_msg_from_store = s.messages.get(&chat_jid).and_then(|ms| ms.last()).map(|m| m.text.clone());
                                                let ab_name = lookup_address_book_name(&chat_jid, &s.contacts, &s.lid_pn_map);
                                                let contact_push = s.contacts
                                                    .get(&chat_jid)
                                                    .and_then(|c| c.push_name.clone())
                                                    .or_else(|| s.pushnames.get(&chat_jid).cloned());

                                                let is_parent_group = conv.is_parent_group.unwrap_or(false);
                                                let parent_group_jid = conv
                                                    .parent_group_id
                                                    .as_deref()
                                                    .map(str::trim)
                                                    .filter(|v| !v.is_empty())
                                                    .map(|v| canonicalize_jid(v, &s.lid_pn_map));
                                                let is_announcement_group = conv.is_default_subgroup.unwrap_or(false);

                                                let merged_chat = if let Some(prev) = s.chats.get(&chat_jid).cloned() {
                                                    let use_new_ts = timestamp >= prev.timestamp;
                                                    let final_ts = prev.timestamp.max(timestamp);
                                                    let final_last = if use_new_ts {
                                                        last_snippet.or(last_msg_from_store).or(prev.last_message)
                                                    } else {
                                                        prev.last_message.or(last_snippet).or(last_msg_from_store)
                                                    };
                                                    let merged_name = if !looks_like_bare_id(&name) {
                                                        name
                                                    } else if !looks_like_bare_id(&prev.name) {
                                                        prev.name
                                                    } else {
                                                        name
                                                    };
                                                    // On-demand PDO chunks carry no authoritative live unread count;
                                                    // preserve existing unread unless an initial/recent snapshot supplied it.
                                                    let merged_unread = if req_session_id.is_some() {
                                                        prev.unread_count
                                                    } else {
                                                        conv_unread.unwrap_or(prev.unread_count)
                                                    };
                                                    ChatContact {
                                                        jid: chat_jid.clone(),
                                                        name: merged_name,
                                                        address_book_name: ab_name.or(prev.address_book_name),
                                                        push_name: contact_push.or(prev.push_name),
                                                        avatar_url: prev.avatar_url,
                                                        archived: conv.archived.unwrap_or(prev.archived),
                                                        muted: conv.mute_end_time.map(|m| m > 0).unwrap_or(prev.muted),
                                                        last_message: final_last,
                                                        timestamp: final_ts,
                                                        unread_count: merged_unread,
                                                        is_pinned: conv.pinned.map(|p| p > 0).unwrap_or(prev.is_pinned),
                                                        is_online: prev.is_online,
                                                        is_group: is_group || prev.is_group,
                                                        is_channel: is_channel || prev.is_channel,
                                                        is_self: is_self || prev.is_self,
                                                        group_meta_failed: prev.group_meta_failed,
                                                        parent_group_jid: parent_group_jid.or(prev.parent_group_jid),
                                                        is_parent_group: is_parent_group || prev.is_parent_group,
                                                        is_announcement_group: is_announcement_group || prev.is_announcement_group,
                                                    }
                                                } else {
                                                    ChatContact {
                                                        jid: chat_jid.clone(),
                                                        name,
                                                        address_book_name: ab_name,
                                                        push_name: contact_push,
                                                        avatar_url: None,
                                                        archived,
                                                        muted,
                                                        last_message: last_snippet.or(last_msg_from_store),
                                                        timestamp,
                                                        unread_count: conv_unread.unwrap_or(0),
                                                        is_pinned,
                                                        is_online: false,
                                                        is_group,
                                                        is_channel,
                                                        is_self,
                                                        group_meta_failed: false,
                                                        parent_group_jid,
                                                        is_parent_group,
                                                        is_announcement_group,
                                                    }
                                                };
                                                chats_to_upsert.insert(chat_jid.clone(), chat_to_db(&merged_chat));
                                                s.chats.insert(chat_jid, merged_chat);
                                                conv_count += 1;
                                            }
                                        }

                                        if !contacts_to_upsert.is_empty() {
                                            let batch: Vec<DbContact> = contacts_to_upsert.into_values().collect();
                                            let _ = s.db.upsert_contacts(&batch);
                                        }
                                        if !chats_to_upsert.is_empty() {
                                            let batch: Vec<DbChat> = chats_to_upsert.into_values().collect();
                                            let _ = s.db.upsert_chats(&batch);
                                        }
                                        if !msgs_to_upsert.is_empty() {
                                            let _ = s.db.upsert_messages(&msgs_to_upsert);
                                        }
                                        for mp in &media_to_upsert {
                                            let _ = s.db.upsert_media_params(mp);
                                        }

                                        if let Some(ref sid) = req_session_id {
                                            if let Some(target_chat) = s.pending_history_requests.remove(sid) {
                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::HistoryPage {
                                                    chat_jid: target_chat,
                                                    added_count: added_for_page,
                                                    has_more: added_for_page > 0,
                                                }));
                                            }
                                        }

                                        println!(
                                            "[Lotus WA] HistorySync processed: {} active chats, {} messages synced (sync_type: {:?})",
                                            conv_count, msg_count, lazy.sync_type()
                                        );

                                        chats_dirty = true;
                                        contacts_dirty = true;
                                        if !calls_to_upsert.is_empty() {
                                            calls_dirty = true;
                                        }
                                    }

                                    // Real-Time Inbound Messages
                                    E::Messages(batch) => {
                                        for inbound in batch.messages.iter() {
                                            let raw_chat = strip_device_suffix(&inbound.info.source.chat.to_string());
                                            let raw_sender = strip_device_suffix(&inbound.info.source.sender.to_string());

                                            // Gather any LID <-> PN pairs from message source alt fields or whatsapp-rust store before locking.
                                            let mut lid_pn_hints: Vec<(String, String)> = Vec::new();
                                            let sender_alt = inbound.info.source.sender_alt.as_ref().map(|j| strip_device_suffix(&j.to_string()));
                                            let recipient_alt = inbound.info.source.recipient_alt.as_ref().map(|j| strip_device_suffix(&j.to_string()));

                                            if !inbound.info.source.is_group {
                                                if raw_chat.ends_with("@lid") {
                                                    if let Some(ref ra) = recipient_alt {
                                                        if ra.ends_with("@s.whatsapp.net") {
                                                            lid_pn_hints.push((raw_chat.clone(), ra.clone()));
                                                        }
                                                    } else if !inbound.info.source.is_from_me {
                                                        if let Some(ref sa) = sender_alt {
                                                            if sa.ends_with("@s.whatsapp.net") {
                                                                lid_pn_hints.push((raw_chat.clone(), sa.clone()));
                                                            }
                                                        } else if raw_sender.ends_with("@s.whatsapp.net") {
                                                            lid_pn_hints.push((raw_chat.clone(), raw_sender.clone()));
                                                        }
                                                    }
                                                } else if raw_chat.ends_with("@s.whatsapp.net") {
                                                    if let Some(ref ra) = recipient_alt {
                                                        if ra.ends_with("@lid") {
                                                            lid_pn_hints.push((ra.clone(), raw_chat.clone()));
                                                        }
                                                    } else if !inbound.info.source.is_from_me {
                                                        if let Some(ref sa) = sender_alt {
                                                            if sa.ends_with("@lid") {
                                                                lid_pn_hints.push((sa.clone(), raw_chat.clone()));
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                            if raw_sender.ends_with("@lid") {
                                                if let Some(ref sa) = sender_alt {
                                                    if sa.ends_with("@s.whatsapp.net") {
                                                        lid_pn_hints.push((raw_sender.clone(), sa.clone()));
                                                    }
                                                }
                                            }

                                            // Fallback: query whatsapp-rust LID-PN cache/DB if chat or sender is still an unmapped @lid
                                            if raw_chat.ends_with("@lid")
                                                && !lid_pn_hints.iter().any(|(l, _)| l == &raw_chat)
                                            {
                                                let already_known = {
                                                    let s = state_clone.read().await;
                                                    s.lid_pn_map.contains_key(&raw_chat)
                                                };
                                                if !already_known {
                                                    if let Ok(Some(entry)) = client.get_lid_pn_entry(&inbound.info.source.chat).await {
                                                        lid_pn_hints.push((
                                                            format!("{}@lid", entry.lid),
                                                            format!("{}@s.whatsapp.net", entry.phone_number),
                                                        ));
                                                    }
                                                }
                                            }
                                            if raw_sender.ends_with("@lid")
                                                && !lid_pn_hints.iter().any(|(l, _)| l == &raw_sender)
                                            {
                                                let already_known = {
                                                    let s = state_clone.read().await;
                                                    s.lid_pn_map.contains_key(&raw_sender)
                                                };
                                                if !already_known {
                                                    if let Ok(Some(entry)) = client.get_lid_pn_entry(&inbound.info.source.sender).await {
                                                        lid_pn_hints.push((
                                                            format!("{}@lid", entry.lid),
                                                            format!("{}@s.whatsapp.net", entry.phone_number),
                                                        ));
                                                    }
                                                }
                                            }

                                            // Status posts land on status@broadcast — collect and persist them
                                            if raw_chat == "status@broadcast" {
                                                let (t, _, _, thumb, _, _) = parse_message_payload(&inbound.message.get_base_message());
                                                if !t.trim().is_empty() || thumb.is_some() {
                                                    let ts = inbound.info.timestamp.timestamp() as u64;
                                                    let post = {
                                                        let mut s = state_clone.write().await;
                                                        for (l, p) in &lid_pn_hints {
                                                            learn_lid_pn_and_merge(&mut s, l, p);
                                                        }
                                                        let sender = canonicalize_jid(&raw_sender, &s.lid_pn_map);
                                                        let fallback_push = inbound.info.push_name.trim();
                                                        let name = resolve_chat_display_name(
                                                            &sender,
                                                            if fallback_push.is_empty() { None } else { Some(fallback_push) },
                                                            &s.contacts,
                                                            &s.pushnames,
                                                            &s.lid_pn_map,
                                                            &s.self_jids,
                                                            s.push_name.as_deref(),
                                                        );
                                                        let post = StatusPost {
                                                            sender: sender.clone(),
                                                            name: name.clone(),
                                                            text: t.clone(),
                                                            thumbnail: thumb.clone(),
                                                            timestamp: ts,
                                                        };
                                                        let _ = s.db.upsert_status(&DbStatus {
                                                            id: inbound.info.id.to_string(),
                                                            sender_jid: sender,
                                                            sender_name: name,
                                                            text: t,
                                                            thumbnail: thumb,
                                                            timestamp: ts,
                                                        });
                                                        s.statuses.insert(0, post.clone());
                                                        if s.statuses.len() > 100 {
                                                            s.statuses.truncate(100);
                                                        }
                                                        post
                                                    };
                                                    let ev = WaBackendEvent::StatusPost {
                                                        sender: post.sender,
                                                        name: post.name,
                                                        text: post.text,
                                                        thumbnail: post.thumbnail,
                                                        timestamp: post.timestamp,
                                                    };
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                                }
                                                continue;
                                            }

                                            // Filter out non-status @broadcast traffic (keep self-chat!)
                                            if raw_chat.ends_with("@broadcast") {
                                                continue;
                                            }

                                            let base = inbound.message.get_base_message();

                                            // Standalone protocol envelopes: reactions, revokes, edits.
                                            if let Some(rm) = base.reaction_message.as_option() {
                                                if let Some(target_id) = rm.key.id.as_deref() {
                                                    let emoji = rm.text.clone().unwrap_or_default();
                                                    let reactor_from_me = inbound.info.source.is_from_me;
                                                    let target = target_id.to_string();
                                                    let (chat_jid, reactor) = {
                                                        let mut s = state_clone.write().await;
                                                        for (l, p) in &lid_pn_hints {
                                                            learn_lid_pn_and_merge(&mut s, l, p);
                                                        }
                                                        let cjid = canonicalize_jid(&raw_chat, &s.lid_pn_map);
                                                        let r = if reactor_from_me {
                                                            "me".to_string()
                                                        } else {
                                                            canonicalize_jid(&raw_sender, &s.lid_pn_map)
                                                        };
                                                        if let Some(reactions_json) = apply_reaction_to_state(&mut s, &cjid, &target, &r, &emoji) {
                                                            let _ = s.db.update_message_reactions(&cjid, &target, &reactions_json);
                                                        }
                                                        (cjid, r)
                                                    };
                                                    let ev = WaBackendEvent::MessageReaction {
                                                        chat_jid,
                                                        msg_id: target,
                                                        emoji,
                                                        sender: reactor,
                                                        from_me: reactor_from_me,
                                                    };
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                                    continue;
                                                }
                                            }
                                            if let Some(pm) = base.protocol_message.as_option() {
                                                let is_revoke = matches!(pm.r#type, Some(wa::message::protocol_message::Type::Revoke));
                                                let is_edit = matches!(pm.r#type, Some(wa::message::protocol_message::Type::MessageEdit));
                                                if is_revoke || is_edit {
                                                    let target_id = pm
                                                        .key
                                                        .as_option()
                                                        .and_then(|k| k.id.clone())
                                                        .unwrap_or_default();
                                                    if !target_id.is_empty() {
                                                        let mut edited_text_out: Option<String> = None;
                                                        let (chat_jid, msgs) = {
                                                            let mut s = state_clone.write().await;
                                                            for (l, p) in &lid_pn_hints {
                                                                learn_lid_pn_and_merge(&mut s, l, p);
                                                            }
                                                            let cjid = canonicalize_jid(&raw_chat, &s.lid_pn_map);
                                                            if let Some(ms) = s.messages.get_mut(&cjid) {
                                                                if is_revoke {
                                                                    mark_message_deleted(ms, &target_id);
                                                                    let _ = s.db.update_message_revoked(&cjid, &target_id);
                                                                } else if let Some(edited) = pm.edited_message.as_option() {
                                                                    let new_text = edited.conversation.clone().unwrap_or_default();
                                                                    if !new_text.trim().is_empty() {
                                                                        for m in ms.iter_mut() {
                                                                            if m.id == target_id {
                                                                                m.text = new_text.clone();
                                                                            }
                                                                        }
                                                                        let _ = s.db.update_message_edited(&cjid, &target_id, &new_text);
                                                                        edited_text_out = Some(new_text);
                                                                    }
                                                                }
                                                            }
                                                            let msgs = s.messages.get(&cjid).cloned().unwrap_or_default();
                                                            (cjid, msgs)
                                                        };
                                                        if is_revoke {
                                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(
                                                                WaBackendEvent::MessageRevoked {
                                                                    chat_jid: chat_jid.clone(),
                                                                    msg_id: target_id,
                                                                },
                                                            ));
                                                        } else if let Some(new_text) = edited_text_out {
                                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(
                                                                WaBackendEvent::MessageEdited {
                                                                    chat_jid: chat_jid.clone(),
                                                                    msg_id: target_id,
                                                                    text: new_text,
                                                                },
                                                            ));
                                                        }
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(
                                                            WaBackendEvent::ChatMessages {
                                                                chat_jid,
                                                                messages: msgs,
                                                            },
                                                        ));
                                                        continue;
                                                    }
                                                }
                                            }

                                            let (text, media_type, media_duration, thumbnail_data, file_name, file_size) = parse_message_payload(base);
                                            if text.trim().is_empty() && media_type.is_none() && thumbnail_data.is_none() {
                                                continue;
                                            }

                                            let from_me = inbound.info.source.is_from_me;
                                            let timestamp = inbound.info.timestamp.timestamp() as u64;
                                            let id = inbound.info.id.to_string();
                                            let now_secs = SystemTime::now()
                                                .duration_since(UNIX_EPOCH)
                                                .unwrap_or_default()
                                                .as_secs();

                                            let mut s = state_clone.write().await;

                                            let mut merged_any = false;
                                            for (l, p) in &lid_pn_hints {
                                                if learn_lid_pn_and_merge(&mut s, l, p) {
                                                    merged_any = true;
                                                }
                                            }

                                            let chat_jid = canonicalize_jid(&raw_chat, &s.lid_pn_map);
                                            let sender_jid = if from_me {
                                                "me".to_string()
                                            } else {
                                                canonicalize_jid(&raw_sender, &s.lid_pn_map)
                                            };

                                            // Skip duplicates (the same message can arrive live and via a late sync)
                                            if s.messages.get(&chat_jid).is_some_and(|ms| ms.iter().any(|m| m.id == id)) {
                                                if merged_any {
                                                    emit_chat_list(&app_event_proxy, &s.chats);
                                                }
                                                continue;
                                            }

                                            if !from_me {
                                                let push_candidate = sanitize_pushname(Some(inbound.info.push_name.as_str()))
                                                    .or_else(|| {
                                                        inbound
                                                            .info
                                                            .verified_name
                                                            .as_ref()
                                                            .and_then(|vn| sanitize_pushname(vn.name.as_deref()))
                                                    });
                                                if let Some(pn) = push_candidate {
                                                    s.pushnames.insert(sender_jid.clone(), pn.clone());
                                                    s.pushnames.insert(raw_user_part(&sender_jid).to_string(), pn.clone());
                                                    if !chat_jid.ends_with("@g.us") && !chat_jid.ends_with("@newsletter") {
                                                        s.pushnames.insert(chat_jid.clone(), pn.clone());
                                                    }
                                                    if sender_jid.ends_with("@s.whatsapp.net") || sender_jid.ends_with("@lid") {
                                                        let updated_contact = {
                                                            let c_entry = s.contacts.entry(sender_jid.clone()).or_insert_with(|| DbContact {
                                                                jid: sender_jid.clone(),
                                                                full_name: None,
                                                                first_name: None,
                                                                push_name: None,
                                                                updated_at: now_secs,
                                                            });
                                                            if c_entry.push_name.as_deref() != Some(pn.as_str()) {
                                                                c_entry.push_name = Some(pn);
                                                                c_entry.updated_at = now_secs;
                                                                Some(c_entry.clone())
                                                            } else {
                                                                None
                                                            }
                                                        };
                                                        if let Some(ref uc) = updated_contact {
                                                            let _ = s.db.upsert_contact(uc);
                                                        }
                                                    }
                                                }
                                            }

                                            let explicit_sender_push = sanitize_pushname(Some(inbound.info.push_name.as_str()))
                                                .or_else(|| {
                                                    inbound
                                                        .info
                                                        .verified_name
                                                        .as_ref()
                                                        .and_then(|vn| sanitize_pushname(vn.name.as_deref()))
                                                });
                                            let sender_name = if from_me {
                                                "You".to_string()
                                            } else {
                                                resolve_chat_display_name(
                                                    &sender_jid,
                                                    explicit_sender_push.as_deref(),
                                                    &s.contacts,
                                                    &s.pushnames,
                                                    &s.lid_pn_map,
                                                    &s.self_jids,
                                                    s.push_name.as_deref(),
                                                )
                                            };

                                            let explicit_chat_biz = if !from_me
                                                && !chat_jid.ends_with("@g.us")
                                                && !chat_jid.ends_with("@newsletter")
                                            {
                                                inbound
                                                    .info
                                                    .verified_name
                                                    .as_ref()
                                                    .and_then(|vn| sanitize_pushname(vn.name.as_deref()))
                                            } else {
                                                None
                                            };
                                            let chat_name = resolve_chat_display_name(
                                                &chat_jid,
                                                explicit_chat_biz.as_deref(),
                                                &s.contacts,
                                                &s.pushnames,
                                                &s.lid_pn_map,
                                                &s.self_jids,
                                                s.push_name.as_deref(),
                                            );

                                            let has_media = media_type.is_some();
                                            let msg_item = ChatMessageItem {
                                                id: id.clone(),
                                                chat_jid: chat_jid.clone(),
                                                sender_jid: sender_jid.clone(),
                                                sender_name: sender_name.clone(),
                                                text: text.clone(),
                                                timestamp,
                                                from_me,
                                                status: "delivered".to_string(),
                                                media_type,
                                                media_duration,
                                                thumbnail_data,
                                                file_name,
                                                file_size,
                                                media_url: None,
                                                starred: false,
                                                reactions: Vec::new(),
                                            };

                                            s.messages.entry(chat_jid.clone()).or_default().push(msg_item.clone());
                                            let _ = s.db.upsert_message(&msg_to_db(&msg_item));

                                            if has_media {
                                                s.media_blobs.insert(id.clone(), Arc::new(base.clone()));
                                                if let Some(raw) = extract_media_raw(&base) {
                                                    let mp = StoredMediaParams::stored_of(&raw);
                                                    let _ = s.db.upsert_media_params(&media_params_to_db(&id, &mp));
                                                    s.media_params.insert(id.clone(), mp);
                                                    if let Ok(p) = raw.to_download_params() {
                                                        let dl_client = client.clone();
                                                        let dl_state = state_clone.clone();
                                                        let dl_proxy = app_event_proxy.clone();
                                                        let dl_dir = media_dir.clone();
                                                        let dl_chat = chat_jid.clone();
                                                        let dl_id = id.clone();
                                                        let dl_ext = raw.ext.clone();
                                                        let dl_sender = sender_jid.clone();
                                                        let dl_from_me = from_me;
                                                        tokio::spawn(async move {
                                                            if let Err(e) = download_and_store(
                                                                &dl_client,
                                                                &dl_dir,
                                                                &dl_chat,
                                                                &dl_id,
                                                                match raw.to_download_params() {
                                                                    Ok(p2) => p2,
                                                                    Err(e2) => {
                                                                        eprintln!("[Lotus WA] Bad media params on retry: {}", e2);
                                                                        return;
                                                                    }
                                                                },
                                                                dl_ext.clone(),
                                                                &dl_state,
                                                                &dl_proxy,
                                                            )
                                                            .await
                                                            {
                                                                // CDN lost the media — ask the phone to
                                                                // re-upload, then try once more.
                                                                if e.contains("404") || e.contains("410") {
                                                                    if raw.media_key.len() == 32 {
                                                                        if let (Ok(chat), Ok(mid)) = (
                                                                            dl_chat.parse::<Jid>(),
                                                                            MessageId::new(&dl_id),
                                                                        ) {
                                                                            let sender = if dl_from_me {
                                                                                None
                                                                            } else {
                                                                                dl_sender.parse::<Jid>().ok()
                                                                            };
                                                                            if let Ok(target) = MessageRef::new(&chat, mid, sender.as_ref(), dl_from_me) {
                                                                                let mut key = [0u8; 32];
                                                                                key.copy_from_slice(&raw.media_key);
                                                                                let req = MediaReuploadRequest { target, media_key: &key };
                                                                                match dl_client.media_reupload().request(&req).await {
                                                                                    Ok(_) => {
                                                                                        let _ = download_and_store(
                                                                                            &dl_client,
                                                                                            &dl_dir,
                                                                                            &dl_chat,
                                                                                            &dl_id,
                                                                                            p,
                                                                                            dl_ext,
                                                                                            &dl_state,
                                                                                            &dl_proxy,
                                                                                        )
                                                                                        .await;
                                                                                    }
                                                                                    Err(e2) => {
                                                                                        eprintln!("[Lotus WA] Media re-upload request failed: {:?}", e2);
                                                                                    }
                                                                                }
                                                                            }
                                                                        }
                                                                    }
                                                                } else {
                                                                    eprintln!("[Lotus WA] Media download failed for {}: {}", dl_id, e);
                                                                }
                                                            }
                                                        });
                                                    }
                                                }
                                            }

                                            let is_group = chat_jid.ends_with("@g.us");
                                            let is_channel = chat_jid.ends_with("@newsletter");
                                            let is_self = is_self_chat(&chat_jid, &s.self_jids);
                                            let ab_name = lookup_address_book_name(&chat_jid, &s.contacts, &s.lid_pn_map);
                                            let contact_push = s.contacts
                                                .get(&chat_jid)
                                                .and_then(|c| c.push_name.clone())
                                                .or_else(|| s.pushnames.get(&chat_jid).cloned());

                                            let entry = s.chats.entry(chat_jid.clone()).or_insert_with(|| ChatContact {
                                                jid: chat_jid.clone(),
                                                name: chat_name.clone(),
                                                address_book_name: ab_name.clone(),
                                                push_name: contact_push.clone(),
                                                avatar_url: None,
                                                archived: false,
                                                muted: false,
                                                last_message: Some(text.clone()),
                                                timestamp,
                                                unread_count: 0,
                                                is_pinned: false,
                                                is_online: false,
                                                is_group,
                                                is_channel,
                                                is_self,
                                                group_meta_failed: false,
                                                parent_group_jid: None,
                                                is_parent_group: false,
                                                is_announcement_group: false,
                                            });

                                            if !is_group && !is_channel {
                                                entry.name = chat_name;
                                            }
                                            if ab_name.is_some() {
                                                entry.address_book_name = ab_name;
                                            }
                                            if contact_push.is_some() {
                                                entry.push_name = contact_push;
                                            }
                                            entry.is_self = entry.is_self || is_self;
                                            entry.last_message = Some(msg_item.text.clone());
                                            entry.timestamp = entry.timestamp.max(timestamp);

                                            // Count incoming messages (including offline backlog while closed)
                                            // as unread; deduplication by `id` above prevents double-counting,
                                            // and `unavailable_request_id` skips on-demand history placeholder replies.
                                            if !from_me && inbound.info.unavailable_request_id.is_none() {
                                                entry.unread_count += 1;
                                            }
                                            let db_chat = chat_to_db(entry);
                                            let _ = s.db.upsert_chat(&db_chat);

                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::NewMessage(msg_item)));
                                            emit_chat_list(&app_event_proxy, &s.chats);
                                        }
                                    }

                                    E::Receipt(r) => {
                                        let status = match r.r#type {
                                            whatsapp_rust::types::presence::ReceiptType::Read => "read",
                                            _ => "delivered",
                                        };
                                        {
                                            let mut s = state_clone.write().await;
                                            for id in &r.message_ids {
                                                let id_str = id.to_string();
                                                for msgs in s.messages.values_mut() {
                                                    for m in msgs.iter_mut() {
                                                        if m.id == id_str && (status == "read" || m.status != "read") {
                                                            m.status = status.to_string();
                                                        }
                                                    }
                                                }
                                                let _ = s.db.update_message_status(&id_str, status);
                                            }
                                        }
                                        for id in &r.message_ids {
                                            let ev = WaBackendEvent::MessageStatus {
                                                id: id.to_string(),
                                                status: status.to_string(),
                                            };
                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                        }
                                    }

                                    E::ChatPresence(p) => {
                                        let is_typing = matches!(
                                            p.state,
                                            whatsapp_rust::types::presence::ChatActivity::Typing
                                                | whatsapp_rust::types::presence::ChatActivity::RecordingAudio
                                        );
                                        let chat_jid = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&p.source.chat.to_string(), &s.lid_pn_map)
                                        };
                                        let ev = WaBackendEvent::Typing {
                                            chat_jid,
                                            is_typing,
                                        };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::Presence(p) => {
                                        let is_online = p.status != whatsapp_rust::types::presence::PresenceStatus::Unavailable;
                                        let jid = {
                                            let s = state_clone.read().await;
                                            canonicalize_jid(&p.from.to_string(), &s.lid_pn_map)
                                        };
                                        let ev = WaBackendEvent::Presence {
                                            jid,
                                            is_online,
                                        };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::ServerAck(a) => {
                                        // Single tick: server accepted the outgoing message stanza.
                                        if a.class.as_deref() == Some("message") {
                                            let status = if a.error.is_some() { "failed" } else { "sent" };
                                            {
                                                let mut s = state_clone.write().await;
                                                let mut should_update_db = false;
                                                for msgs in s.messages.values_mut() {
                                                    for m in msgs.iter_mut() {
                                                        if m.id == a.id && m.status != "read" && m.status != "delivered" {
                                                            m.status = status.to_string();
                                                            should_update_db = true;
                                                        }
                                                    }
                                                }
                                                if should_update_db {
                                                    let _ = s.db.update_message_status(&a.id, status);
                                                }
                                            }
                                            let ev = WaBackendEvent::MessageStatus {
                                                id: a.id.clone(),
                                                status: status.to_string(),
                                            };
                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                        }
                                    }

                                    E::PairError(e) => {
                                        let ev = WaBackendEvent::Error(format!("Pairing failed: {}", e.error));
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::PairingCode(pc) => {
                                        let ev = WaBackendEvent::PairingCode { code: pc.code.clone() };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::PairingCodeError(e) => {
                                        let ev = WaBackendEvent::Error(format!("Pairing code error: {}", e.error));
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::PairingQrCodesExhausted(_) => {
                                        let ev = WaBackendEvent::Error("QR batch expired — reconnecting for a fresh code…".to_string());
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                        // The server stops rotating refs at UNPAIRED_IDLE and keeps
                                        // the socket up without ever sending a new QR — respawn the
                                        // bot to get a fresh batch.
                                        should_respawn = true;
                                        break;
                                    }

                                    E::QrScannedWithoutMultidevice(_) => {
                                        let ev = WaBackendEvent::Error("Phone scanned the QR but multi-device is disabled — enable 'Linked Devices' in WhatsApp and try again.".to_string());
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::ClientOutdated(_) => {
                                        let ev = WaBackendEvent::Error("WhatsApp protocol version is outdated — the whatsapp-rust library needs an update.".to_string());
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::TemporaryBan(b) => {
                                        let extra = b.message.clone().map(|m| format!(": {m}")).unwrap_or_default();
                                        let ev = WaBackendEvent::Error(format!("Account temporarily banned for {:?}{extra}", b.expire));
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::ConnectFailure(f) => {
                                        let extra = f.message.clone().map(|m| format!(": {m}")).unwrap_or_default();
                                        let ev = WaBackendEvent::Error(format!("Connection failed ({:?}){extra}", f.reason));
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::StreamError(e) => {
                                        let ev = WaBackendEvent::Error(format!("Stream error (code {}) — reconnecting…", e.code));
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::LoggedOut(l) => {
                                        {
                                            let mut s = state_clone.write().await;
                                            s.is_connected = false;
                                        }
                                        let ev = WaBackendEvent::Error(format!("Logged out by WhatsApp ({:?}) — re-link your account.", l.reason));
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::PinUpdate(p) => {
                                        let pinned = p.action.pinned.unwrap_or(false);
                                        let mut s = state_clone.write().await;
                                        let jid = canonicalize_jid(&p.jid.to_string(), &s.lid_pn_map);
                                        if let Some(c) = s.chats.get_mut(&jid) {
                                            c.is_pinned = pinned;
                                        }
                                        let _ = s.db.update_chat_pinned(&jid, pinned);
                                        chats_dirty = true;
                                    }

                                    E::MarkChatAsReadUpdate(m) => {
                                        let read = m.action.read.unwrap_or(true);
                                        let mut s = state_clone.write().await;
                                        let jid = canonicalize_jid(&m.jid.to_string(), &s.lid_pn_map);
                                        if read {
                                            if let Some(c) = s.chats.get_mut(&jid) {
                                                c.unread_count = 0;
                                            }
                                            let _ = s.db.update_chat_unread(&jid, 0);
                                            let mut read_ids = Vec::new();
                                            if let Some(ms) = s.messages.get_mut(&jid) {
                                                for msg in ms.iter_mut() {
                                                    if !msg.from_me && msg.status != "read" {
                                                        msg.status = "read".to_string();
                                                        read_ids.push(msg.id.clone());
                                                    }
                                                }
                                            }
                                            for id in read_ids {
                                                let _ = s.db.update_message_status_in_chat(&jid, &id, "read");
                                            }
                                            chats_dirty = true;
                                        } else {
                                            let new_unread = if let Some(c) = s.chats.get_mut(&jid) {
                                                c.unread_count = c.unread_count.max(1);
                                                c.unread_count
                                            } else {
                                                1
                                            };
                                            let _ = s.db.update_chat_unread(&jid, new_unread);
                                            chats_dirty = true;
                                        }
                                    }

                                    E::DeleteMessageForMeUpdate(d) => {
                                        let mid = d.message_id.clone();
                                        let mut s = state_clone.write().await;
                                        let jid = canonicalize_jid(&d.chat_jid.to_string(), &s.lid_pn_map);
                                        if let Some(ms) = s.messages.get_mut(&jid) {
                                            mark_message_deleted(ms, &mid);
                                        }
                                        let _ = s.db.update_message_revoked(&jid, &mid);
                                    }

                                    E::StarUpdate(st) => {
                                        let starred = st.action.starred.unwrap_or(true);
                                        let mid = st.message_id.clone();
                                        let jid = {
                                            let mut s = state_clone.write().await;
                                            let cjid = canonicalize_jid(&st.chat_jid.to_string(), &s.lid_pn_map);
                                            if let Some(ms) = s.messages.get_mut(&cjid) {
                                                for m in ms.iter_mut() {
                                                    if m.id == mid {
                                                        m.starred = starred;
                                                    }
                                                }
                                            }
                                            let _ = s.db.update_message_starred(&cjid, &mid, starred);
                                            cjid
                                        };
                                        let ev = WaBackendEvent::MessageStarred { chat_jid: jid, msg_id: mid, starred };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::MuteUpdate(m) => {
                                        let muted = m.action.muted.unwrap_or(false);
                                        let mut s = state_clone.write().await;
                                        let jid = canonicalize_jid(&m.jid.to_string(), &s.lid_pn_map);
                                        if let Some(c) = s.chats.get_mut(&jid) {
                                            c.muted = muted;
                                        }
                                        let _ = s.db.update_chat_muted(&jid, muted);
                                        chats_dirty = true;
                                    }

                                    E::ArchiveUpdate(a) => {
                                        let archived = a.action.archived.unwrap_or(false);
                                        let mut s = state_clone.write().await;
                                        let jid = canonicalize_jid(&a.jid.to_string(), &s.lid_pn_map);
                                        if let Some(c) = s.chats.get_mut(&jid) {
                                            c.archived = archived;
                                        }
                                        let _ = s.db.update_chat_archived(&jid, archived);
                                        chats_dirty = true;
                                    }

                                    E::DeleteChatUpdate(d) => {
                                        let mut s = state_clone.write().await;
                                        let jid = canonicalize_jid(&d.jid.to_string(), &s.lid_pn_map);
                                        s.chats.remove(&jid);
                                        s.messages.remove(&jid);
                                        let _ = s.db.delete_chat(&jid);
                                        chats_dirty = true;
                                    }

                                    E::ClearChatUpdate(c) => {
                                        let jid = {
                                            let mut s = state_clone.write().await;
                                            let jid = canonicalize_jid(&c.jid.to_string(), &s.lid_pn_map);
                                            s.messages.remove(&jid);
                                            if let Some(chat) = s.chats.get_mut(&jid) {
                                                chat.last_message = None;
                                                chat.unread_count = 0;
                                            }
                                            let _ = s.db.clear_chat_messages(&jid);
                                            jid
                                        };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(
                                            WaBackendEvent::ChatMessages {
                                                chat_jid: jid,
                                                messages: Vec::new(),
                                            },
                                        ));
                                        chats_dirty = true;
                                    }

                                    E::ContactUpdate(cu) => {
                                        let raw_jid = strip_device_suffix(&cu.jid.to_string());
                                        let ts = cu.timestamp.timestamp().max(0) as u64;
                                        let full_name = cu.action.full_name.as_deref().map(str::trim).filter(|v| !v.is_empty()).map(str::to_string);
                                        let first_name = cu.action.first_name.as_deref().map(str::trim).filter(|v| !v.is_empty()).map(str::to_string);

                                        let mut s = state_clone.write().await;
                                        match (cu.action.lid_jid.as_deref(), cu.action.pn_jid.as_deref()) {
                                            (Some(l), Some(p)) => {
                                                learn_lid_pn_and_merge(&mut s, l, p);
                                            }
                                            (None, Some(p)) if raw_jid.ends_with("@lid") => {
                                                learn_lid_pn_and_merge(&mut s, &raw_jid, p);
                                            }
                                            (Some(l), None) if raw_jid.ends_with("@s.whatsapp.net") => {
                                                learn_lid_pn_and_merge(&mut s, l, &raw_jid);
                                            }
                                            _ => {}
                                        }
                                        let canonical = canonicalize_jid(&raw_jid, &s.lid_pn_map);
                                        let entry = s.contacts.entry(canonical.clone()).or_insert_with(|| DbContact {
                                            jid: canonical.clone(),
                                            full_name: None,
                                            first_name: None,
                                            push_name: None,
                                            updated_at: ts,
                                        });
                                        entry.full_name = full_name;
                                        entry.first_name = first_name;
                                        entry.updated_at = ts;
                                        let db_contact = entry.clone();
                                        let _ = s.db.upsert_contact(&db_contact);

                                        backfill_names_for_jid(&mut s, &canonical);
                                        chats_dirty = true;
                                        contacts_dirty = true;
                                    }

                                    E::ContactRemoved(cr) => {
                                        let raw_jid = strip_device_suffix(&cr.jid.to_string());
                                        let ts = cr.timestamp.timestamp().max(0) as u64;
                                        let mut s = state_clone.write().await;
                                        let canonical = canonicalize_jid(&raw_jid, &s.lid_pn_map);
                                        if let Some(entry) = s.contacts.get_mut(&canonical) {
                                            entry.full_name = None;
                                            entry.first_name = None;
                                            entry.updated_at = ts;
                                            let db_contact = entry.clone();
                                            let _ = s.db.upsert_contact(&db_contact);
                                        }
                                        if let Some(c) = s.chats.get_mut(&canonical) {
                                            c.address_book_name = None;
                                        }
                                        backfill_names_for_jid(&mut s, &canonical);
                                        chats_dirty = true;
                                        contacts_dirty = true;
                                    }

                                    E::ContactUpdated(cu) => {
                                        let raw_jid = strip_device_suffix(&cu.jid.to_string());
                                        let mut s = state_clone.write().await;
                                        let canonical = canonicalize_jid(&raw_jid, &s.lid_pn_map);
                                        backfill_names_for_jid(&mut s, &canonical);
                                        chats_dirty = true;
                                        contacts_dirty = true;
                                    }

                                    E::ContactNumberChanged(nc) => {
                                        let old_jid = strip_device_suffix(&nc.old_jid.to_string());
                                        let new_jid = strip_device_suffix(&nc.new_jid.to_string());
                                        let old_lid = nc.old_lid.as_ref().map(|j| strip_device_suffix(&j.to_string()));
                                        let new_lid = nc.new_lid.as_ref().map(|j| strip_device_suffix(&j.to_string()));
                                        let mut s = state_clone.write().await;
                                        let mut changed = false;
                                        if let Some(ref l) = old_lid {
                                            if old_jid.ends_with("@s.whatsapp.net") {
                                                changed |= learn_lid_pn_and_merge(&mut s, l, &old_jid);
                                            }
                                            if new_jid.ends_with("@s.whatsapp.net") {
                                                changed |= learn_lid_pn_and_merge(&mut s, l, &new_jid);
                                            }
                                        }
                                        if let Some(ref l) = new_lid {
                                            if new_jid.ends_with("@s.whatsapp.net") {
                                                changed |= learn_lid_pn_and_merge(&mut s, l, &new_jid);
                                            }
                                        }
                                        if changed {
                                            chats_dirty = true;
                                            contacts_dirty = true;
                                        }
                                    }

                                    E::SelfPushNameUpdated(sp) => {
                                        let trimmed = sp.new_name.trim().to_string();
                                        let new_push = if trimmed.is_empty() { None } else { Some(trimmed) };
                                        let (phone, push_name_out) = {
                                            let mut s = state_clone.write().await;
                                            s.push_name = new_push.clone();
                                            let label = self_chat_label(s.push_name.as_deref());
                                            let self_keys: Vec<String> = s
                                                .chats
                                                .keys()
                                                .filter(|j| is_self_chat(j, &s.self_jids))
                                                .cloned()
                                                .collect();
                                            for sj in self_keys {
                                                let updated_fields = s.chats.get_mut(&sj).map(|c| {
                                                    c.is_self = true;
                                                    c.name = label.clone();
                                                    (c.name.clone(), c.address_book_name.clone(), c.push_name.clone())
                                                });
                                                if let Some((cname, ab, push)) = updated_fields {
                                                    let _ = s.db.update_chat_name_fields(
                                                        &sj,
                                                        &cname,
                                                        ab.as_deref(),
                                                        push.as_deref(),
                                                    );
                                                }
                                            }
                                            chats_dirty = true;
                                            (s.phone.clone(), s.push_name.clone())
                                        };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(
                                            WaBackendEvent::Connected {
                                                phone,
                                                push_name: push_name_out,
                                            },
                                        ));
                                    }

                                    E::RetiredPushNameUpdate(_) => {
                                        println!("[Lotus WA] RetiredPushNameUpdate received");
                                    }

                                    E::GroupUpdate(g) => {
                                        let gid = strip_device_suffix(&g.group_jid.to_string());
                                        let mut s = state_clone.write().await;
                                        if let (Some(part), Some(part_pn)) = (g.participant.as_ref(), g.participant_pn.as_ref()) {
                                            let p_str = strip_device_suffix(&part.to_string());
                                            let pn_str = strip_device_suffix(&part_pn.to_string());
                                            if p_str.ends_with("@lid") && pn_str.ends_with("@s.whatsapp.net") {
                                                learn_lid_pn_and_merge(&mut s, &p_str, &pn_str);
                                            }
                                        }
                                        if let GroupNotificationAction::Subject { subject, .. } = &*g.action {
                                            let subj = subject.trim().to_string();
                                            if !subj.is_empty() {
                                                s.pushnames.insert(gid.clone(), subj.clone());
                                                let updated_fields = s.chats.get_mut(&gid).map(|c| {
                                                    c.name = subj.clone();
                                                    c.push_name = Some(subj);
                                                    (c.name.clone(), c.address_book_name.clone(), c.push_name.clone())
                                                });
                                                if let Some((cname, ab, push)) = updated_fields {
                                                    let _ = s.db.update_chat_name_fields(
                                                        &gid,
                                                        &cname,
                                                        ab.as_deref(),
                                                        push.as_deref(),
                                                    );
                                                }
                                                chats_dirty = true;
                                            }
                                        }
                                    }

                                    E::IncomingCall(ic) => {
                                        let ts = ic
                                            .timestamp
                                            .map(|t| t.timestamp().max(0) as u64)
                                            .unwrap_or_else(now_unix_secs);
                                        let from_raw = strip_device_suffix(&ic.from.to_string());
                                        let notify_push = sanitize_pushname(ic.notify.as_deref());
                                        let mut s = state_clone.write().await;

                                        match &ic.action {
                                            CallAction::Offer {
                                                call_id,
                                                call_creator,
                                                caller_pn,
                                                is_video,
                                                group_jid,
                                                ..
                                            } => {
                                                let creator_str = strip_device_suffix(&call_creator.to_string());
                                                if let Some(pn_j) = caller_pn.as_ref() {
                                                    let pn_str = strip_device_suffix(&pn_j.to_string());
                                                    if creator_str.ends_with("@lid") && pn_str.ends_with("@s.whatsapp.net") {
                                                        learn_lid_pn_and_merge(&mut s, &creator_str, &pn_str);
                                                    } else if from_raw.ends_with("@lid") && pn_str.ends_with("@s.whatsapp.net") {
                                                        learn_lid_pn_and_merge(&mut s, &from_raw, &pn_str);
                                                    }
                                                }
                                                let caller_jid = canonicalize_jid(&creator_str, &s.lid_pn_map);
                                                let chat_jid = group_jid
                                                    .as_ref()
                                                    .map(|g| canonicalize_jid(&strip_device_suffix(&g.to_string()), &s.lid_pn_map))
                                                    .unwrap_or_else(|| caller_jid.clone());
                                                if let Some(ref pn) = notify_push {
                                                    s.pushnames.insert(caller_jid.clone(), pn.clone());
                                                }
                                                let caller_name = resolve_chat_display_name(
                                                    &caller_jid,
                                                    notify_push.as_deref(),
                                                    &s.contacts,
                                                    &s.pushnames,
                                                    &s.lid_pn_map,
                                                    &s.self_jids,
                                                    s.push_name.as_deref(),
                                                );
                                                let entry = CallEntry {
                                                    id: call_id.clone(),
                                                    chat_jid,
                                                    caller_jid,
                                                    caller_name: caller_name.clone(),
                                                    is_video: *is_video,
                                                    direction: "incoming".to_string(),
                                                    outcome: "ongoing".to_string(),
                                                    duration_secs: 0,
                                                    timestamp: ts,
                                                };
                                                record_call_entry(&mut s, &app_event_proxy, entry, true);
                                                let kind = if *is_video { "video" } else { "voice" };
                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(
                                                    WaBackendEvent::Toast {
                                                        text: format!(
                                                            "Incoming {} call from {} (answer on your phone — VoIP audio not supported in desktop companion)",
                                                            kind, caller_name
                                                        ),
                                                    },
                                                ));
                                            }
                                            CallAction::OfferNotice {
                                                call_id,
                                                call_creator,
                                                is_video,
                                                ..
                                            } => {
                                                let caller_jid = canonicalize_jid(&strip_device_suffix(&call_creator.to_string()), &s.lid_pn_map);
                                                let chat_jid = canonicalize_jid(&from_raw, &s.lid_pn_map);
                                                let caller_name = resolve_chat_display_name(
                                                    &caller_jid,
                                                    notify_push.as_deref(),
                                                    &s.contacts,
                                                    &s.pushnames,
                                                    &s.lid_pn_map,
                                                    &s.self_jids,
                                                    s.push_name.as_deref(),
                                                );
                                                let entry = CallEntry {
                                                    id: call_id.clone(),
                                                    chat_jid,
                                                    caller_jid,
                                                    caller_name,
                                                    is_video: *is_video,
                                                    direction: "incoming".to_string(),
                                                    outcome: "ongoing".to_string(),
                                                    duration_secs: 0,
                                                    timestamp: ts,
                                                };
                                                record_call_entry(&mut s, &app_event_proxy, entry, true);
                                            }
                                            CallAction::Terminate {
                                                call_id,
                                                call_creator,
                                                reason,
                                                duration,
                                                ..
                                            } => {
                                                let outcome = match reason.as_deref() {
                                                    Some("accepted_elsewhere") => "accepted_elsewhere",
                                                    Some("rejected_elsewhere") | Some("rejected") => "rejected",
                                                    Some("timeout") => "missed",
                                                    _ if duration.unwrap_or(0) > 0 => "connected",
                                                    _ => "missed",
                                                };
                                                let prev = s.calls.iter().find(|c| c.id == *call_id).cloned();
                                                let caller_jid = prev
                                                    .as_ref()
                                                    .map(|c| c.caller_jid.clone())
                                                    .unwrap_or_else(|| canonicalize_jid(&strip_device_suffix(&call_creator.to_string()), &s.lid_pn_map));
                                                let chat_jid = prev
                                                    .as_ref()
                                                    .map(|c| c.chat_jid.clone())
                                                    .unwrap_or_else(|| canonicalize_jid(&from_raw, &s.lid_pn_map));
                                                let caller_name = prev
                                                    .as_ref()
                                                    .map(|c| c.caller_name.clone())
                                                    .unwrap_or_else(|| {
                                                        resolve_chat_display_name(
                                                            &caller_jid,
                                                            notify_push.as_deref(),
                                                            &s.contacts,
                                                            &s.pushnames,
                                                            &s.lid_pn_map,
                                                            &s.self_jids,
                                                            s.push_name.as_deref(),
                                                        )
                                                    });
                                                let entry = CallEntry {
                                                    id: call_id.clone(),
                                                    chat_jid,
                                                    caller_jid,
                                                    caller_name,
                                                    is_video: prev.as_ref().map(|c| c.is_video).unwrap_or(false),
                                                    direction: prev.as_ref().map(|c| c.direction.clone()).unwrap_or_else(|| "incoming".to_string()),
                                                    outcome: outcome.to_string(),
                                                    duration_secs: duration.unwrap_or(0) as u64,
                                                    timestamp: prev.as_ref().map(|c| c.timestamp).unwrap_or(ts),
                                                };
                                                record_call_entry(&mut s, &app_event_proxy, entry, true);
                                            }
                                            _ => {}
                                        }
                                    }

                                    E::MissedCall(mc) => {
                                        let ts = mc.timestamp.timestamp().max(0) as u64;
                                        let mut s = state_clone.write().await;
                                        let prev = s.calls.iter().find(|c| c.id == mc.call_id).cloned();
                                        let caller_jid = canonicalize_jid(&strip_device_suffix(&mc.from.to_string()), &s.lid_pn_map);
                                        let chat_jid = prev
                                            .as_ref()
                                            .map(|c| c.chat_jid.clone())
                                            .unwrap_or_else(|| caller_jid.clone());
                                        let caller_name = prev
                                            .as_ref()
                                            .map(|c| c.caller_name.clone())
                                            .unwrap_or_else(|| {
                                                resolve_chat_display_name(
                                                    &caller_jid,
                                                    None,
                                                    &s.contacts,
                                                    &s.pushnames,
                                                    &s.lid_pn_map,
                                                    &s.self_jids,
                                                    s.push_name.as_deref(),
                                                )
                                            });
                                        let entry = CallEntry {
                                            id: mc.call_id.clone(),
                                            chat_jid,
                                            caller_jid,
                                            caller_name,
                                            is_video: prev.as_ref().map(|c| c.is_video).unwrap_or(false),
                                            direction: "incoming".to_string(),
                                            outcome: "missed".to_string(),
                                            duration_secs: 0,
                                            timestamp: prev.as_ref().map(|c| c.timestamp).unwrap_or(ts),
                                        };
                                        record_call_entry(&mut s, &app_event_proxy, entry, true);
                                    }

                                    E::CallEndedElsewhere(ce) => {
                                        let ts = ce.timestamp.timestamp().max(0) as u64;
                                        let outcome = match ce.outcome {
                                            whatsapp_rust::wacore::types::call::ElsewhereOutcome::Accepted => "accepted_elsewhere",
                                            whatsapp_rust::wacore::types::call::ElsewhereOutcome::Rejected => "rejected",
                                            _ => "accepted_elsewhere",
                                        };
                                        let mut s = state_clone.write().await;
                                        let prev = s.calls.iter().find(|c| c.id == ce.call_id).cloned();
                                        let caller_jid = canonicalize_jid(&strip_device_suffix(&ce.from.to_string()), &s.lid_pn_map);
                                        let chat_jid = prev
                                            .as_ref()
                                            .map(|c| c.chat_jid.clone())
                                            .unwrap_or_else(|| caller_jid.clone());
                                        let caller_name = prev
                                            .as_ref()
                                            .map(|c| c.caller_name.clone())
                                            .unwrap_or_else(|| {
                                                resolve_chat_display_name(
                                                    &caller_jid,
                                                    None,
                                                    &s.contacts,
                                                    &s.pushnames,
                                                    &s.lid_pn_map,
                                                    &s.self_jids,
                                                    s.push_name.as_deref(),
                                                )
                                            });
                                        let entry = CallEntry {
                                            id: ce.call_id.clone(),
                                            chat_jid,
                                            caller_jid,
                                            caller_name,
                                            is_video: prev.as_ref().map(|c| c.is_video).unwrap_or(false),
                                            direction: "incoming".to_string(),
                                            outcome: outcome.to_string(),
                                            duration_secs: 0,
                                            timestamp: prev.as_ref().map(|c| c.timestamp).unwrap_or(ts),
                                        };
                                        record_call_entry(&mut s, &app_event_proxy, entry, true);
                                    }

                                    E::CallLogSync(cs) => {
                                        let mut s = state_clone.write().await;
                                        let rec = &cs.record;
                                        let caller_jid = canonicalize_jid(&strip_device_suffix(&cs.call_creator_jid.to_string()), &s.lid_pn_map);
                                        let group_jid = rec.group_jid.as_deref().filter(|g| !g.is_empty());
                                        let peer_jid = if let Some(gj) = group_jid {
                                            canonicalize_jid(gj, &s.lid_pn_map)
                                        } else if cs.from_me {
                                            rec.participants
                                                .iter()
                                                .filter_map(|p| p.user_jid.as_deref())
                                                .map(|j| canonicalize_jid(j, &s.lid_pn_map))
                                                .find(|j| !is_self_chat(j, &s.self_jids))
                                                .unwrap_or_else(|| caller_jid.clone())
                                        } else {
                                            caller_jid.clone()
                                        };
                                        let ts = rec
                                            .start_time
                                            .filter(|t| *t > 0)
                                            .map(|t| t as u64)
                                            .unwrap_or_else(|| cs.timestamp.timestamp().max(0) as u64);
                                        let outcome = call_result_to_outcome(rec.call_result);
                                        let caller_name = resolve_chat_display_name(
                                            &peer_jid,
                                            None,
                                            &s.contacts,
                                            &s.pushnames,
                                            &s.lid_pn_map,
                                            &s.self_jids,
                                            s.push_name.as_deref(),
                                        );
                                        let entry = CallEntry {
                                            id: cs.call_id.clone(),
                                            chat_jid: peer_jid,
                                            caller_jid,
                                            caller_name,
                                            is_video: rec.is_video.unwrap_or(false),
                                            direction: if cs.from_me { "outgoing".to_string() } else { "incoming".to_string() },
                                            outcome: outcome.to_string(),
                                            duration_secs: rec.duration.unwrap_or(0).max(0) as u64,
                                            timestamp: ts,
                                        };
                                        record_call_entry(&mut s, &app_event_proxy, entry, false);
                                        calls_dirty = true;
                                        chats_dirty = true;
                                    }

                                    E::CallLogHistory(ch) => {
                                        let mut s = state_clone.write().await;
                                        let rec = &ch.record;
                                        let is_outgoing = ch.from_me.unwrap_or(false);
                                        let caller_jid = ch
                                            .call_creator_jid
                                            .as_ref()
                                            .map(|j| canonicalize_jid(&strip_device_suffix(&j.to_string()), &s.lid_pn_map))
                                            .or_else(|| {
                                                rec.participants
                                                    .first()
                                                    .and_then(|p| p.user_jid.as_deref())
                                                    .map(|j| canonicalize_jid(j, &s.lid_pn_map))
                                            })
                                            .unwrap_or_default();
                                        let group_jid = rec.group_jid.as_deref().filter(|g| !g.is_empty());
                                        let peer_jid = if let Some(gj) = group_jid {
                                            canonicalize_jid(gj, &s.lid_pn_map)
                                        } else if is_outgoing {
                                            rec.participants
                                                .iter()
                                                .filter_map(|p| p.user_jid.as_deref())
                                                .map(|j| canonicalize_jid(j, &s.lid_pn_map))
                                                .find(|j| !is_self_chat(j, &s.self_jids))
                                                .unwrap_or_else(|| caller_jid.clone())
                                        } else {
                                            caller_jid.clone()
                                        };
                                        if peer_jid.is_empty() {
                                            continue;
                                        }
                                        let ts = ch
                                            .timestamp
                                            .map(|t| t.timestamp().max(0) as u64)
                                            .unwrap_or_else(|| rec.start_time.unwrap_or(0).max(0) as u64);
                                        let call_id = rec
                                            .call_id
                                            .as_deref()
                                            .filter(|c| !c.is_empty())
                                            .map(str::to_string)
                                            .unwrap_or_else(|| format!("hist_{}_{}", peer_jid, ts));
                                        let outcome = call_result_to_outcome(rec.call_result);
                                        let caller_name = resolve_chat_display_name(
                                            &peer_jid,
                                            None,
                                            &s.contacts,
                                            &s.pushnames,
                                            &s.lid_pn_map,
                                            &s.self_jids,
                                            s.push_name.as_deref(),
                                        );
                                        let entry = CallEntry {
                                            id: call_id,
                                            chat_jid: peer_jid,
                                            caller_jid,
                                            caller_name,
                                            is_video: rec.is_video.unwrap_or(false),
                                            direction: if is_outgoing { "outgoing".to_string() } else { "incoming".to_string() },
                                            outcome: outcome.to_string(),
                                            duration_secs: rec.duration.unwrap_or(0).max(0) as u64,
                                            timestamp: ts,
                                        };
                                        record_call_entry(&mut s, &app_event_proxy, entry, false);
                                        calls_dirty = true;
                                        chats_dirty = true;
                                    }

                                    E::UndecryptableMessage(u) => {
                                        let raw_chat = strip_device_suffix(&u.info.source.chat.to_string());
                                        let raw_sender = strip_device_suffix(&u.info.source.sender.to_string());
                                        if raw_chat == "status@broadcast" || raw_chat.ends_with("@broadcast") {
                                            continue;
                                        }
                                        let id = u.info.id.to_string();
                                        let ts = u.info.timestamp.timestamp().max(0) as u64;
                                        let from_me = u.info.source.is_from_me;
                                        let mut s = state_clone.write().await;
                                        let chat_jid = canonicalize_jid(&raw_chat, &s.lid_pn_map);
                                        if s.messages.get(&chat_jid).is_some_and(|ms| ms.iter().any(|m| m.id == id)) {
                                            continue;
                                        }
                                        let sender_jid = if from_me {
                                            "me".to_string()
                                        } else {
                                            canonicalize_jid(&raw_sender, &s.lid_pn_map)
                                        };
                                        let push_cand = sanitize_pushname(Some(u.info.push_name.as_str()));
                                        let sender_name = if from_me {
                                            "You".to_string()
                                        } else {
                                            resolve_chat_display_name(
                                                &sender_jid,
                                                push_cand.as_deref(),
                                                &s.contacts,
                                                &s.pushnames,
                                                &s.lid_pn_map,
                                                &s.self_jids,
                                                s.push_name.as_deref(),
                                            )
                                        };
                                        let chat_name = resolve_chat_display_name(
                                            &chat_jid,
                                            None,
                                            &s.contacts,
                                            &s.pushnames,
                                            &s.lid_pn_map,
                                            &s.self_jids,
                                            s.push_name.as_deref(),
                                        );
                                        let text = if u.is_unavailable {
                                            "⏳ Waiting for this message. Check your phone.".to_string()
                                        } else {
                                            "🔒 Unable to decrypt message (session retry requested)".to_string()
                                        };
                                        let msg_item = ChatMessageItem {
                                            id: id.clone(),
                                            chat_jid: chat_jid.clone(),
                                            sender_jid,
                                            sender_name,
                                            text: text.clone(),
                                            timestamp: ts,
                                            from_me,
                                            status: "delivered".to_string(),
                                            media_type: None,
                                            media_duration: None,
                                            thumbnail_data: None,
                                            file_name: None,
                                            file_size: None,
                                            media_url: None,
                                            reactions: Vec::new(),
                                            starred: false,
                                        };
                                        let list = s.messages.entry(chat_jid.clone()).or_default();
                                        list.push(msg_item.clone());
                                        list.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));
                                        let _ = s.db.upsert_message(&msg_to_db(&msg_item));

                                        let is_group = chat_jid.ends_with("@g.us");
                                        let is_channel = chat_jid.ends_with("@newsletter");
                                        let is_self = is_self_chat(&chat_jid, &s.self_jids);
                                        let ab_name = lookup_address_book_name(&chat_jid, &s.contacts, &s.lid_pn_map);
                                        let entry = s.chats.entry(chat_jid.clone()).or_insert_with(|| ChatContact {
                                            jid: chat_jid.clone(),
                                            name: chat_name,
                                            address_book_name: ab_name,
                                            push_name: None,
                                            avatar_url: None,
                                            last_message: Some(text.clone()),
                                            timestamp: ts,
                                            unread_count: 0,
                                            is_pinned: false,
                                            is_online: false,
                                            is_group,
                                            is_channel,
                                            archived: false,
                                            muted: false,
                                            is_self,
                                            group_meta_failed: false,
                                            parent_group_jid: None,
                                            is_parent_group: false,
                                            is_announcement_group: false,
                                        });
                                        entry.last_message = Some(text);
                                        entry.timestamp = entry.timestamp.max(ts);
                                        if !from_me && u.info.unavailable_request_id.is_none() {
                                            entry.unread_count += 1;
                                        }
                                        let dc = chat_to_db(entry);
                                        let _ = s.db.upsert_chat(&dc);
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::NewMessage(msg_item)));
                                        emit_chat_list(&app_event_proxy, &s.chats);
                                    }

                                    E::OfflineSyncPreview(p) => {
                                        println!(
                                            "[Lotus WA] OfflineSyncPreview: total={}, app_data_changes={}",
                                            p.total, p.app_data_changes
                                        );
                                    }

                                    E::OfflineSyncCompleted(c) => {
                                        println!("[Lotus WA] OfflineSyncCompleted: count={}", c.count);
                                        chats_dirty = true;
                                    }

                                    E::OfflineSyncInterrupted(i) => {
                                        println!("[Lotus WA] OfflineSyncInterrupted: total={}", i.total);
                                    }

                                    _ => {}
                                }

                                if (chats_dirty || contacts_dirty || calls_dirty)
                                    && (event_rx.is_empty()
                                        || last_dirty_flush.elapsed()
                                            >= tokio::time::Duration::from_millis(300))
                                {
                                    let (chat_list, contacts_list, calls_list) = {
                                        let s = state_clone.read().await;
                                        let cl = if chats_dirty { Some(sorted_chat_list(&s.chats)) } else { None };
                                        let ct = if contacts_dirty { Some(build_contact_entries(&s)) } else { None };
                                        let ca = if calls_dirty { Some(s.calls.clone()) } else { None };
                                        (cl, ct, ca)
                                    };
                                    if let Some(list) = chat_list {
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
                                    }
                                    if let Some(clist) = contacts_list {
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Contacts(clist)));
                                    }
                                    if let Some(calls) = calls_list {
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::CallsList(calls)));
                                    }
                                    chats_dirty = false;
                                    contacts_dirty = false;
                                    calls_dirty = false;
                                    last_dirty_flush = tokio::time::Instant::now();
                                }
                            }
                        }
                    }

                    // Bot abort and fresh session cleanup
                    handle.abort();

                    if should_relink {
                        println!("[Lotus WA] Cleaning up old session files for fresh registration...");
                        let _ = tokio::fs::remove_file(session_dir.join("session.db")).await;
                        let _ = tokio::fs::remove_file(session_dir.join("session.db-wal")).await;
                        let _ = tokio::fs::remove_file(session_dir.join("session.db-shm")).await;
                        // Keep lotus_chat.db: it keeps the UI populated while the fresh
                        // session re-syncs, and merges/updates once HistorySync lands.

                        {
                            let mut s = state_clone.write().await;
                            s.is_connected = false;
                            s.phone = None;
                            s.push_name = None;
                            s.chats.clear();
                            s.messages.clear();
                            s.pushnames.clear();
                        }

                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Disconnected {
                            reason: "Pairing fresh device".to_string(),
                        }));
                        tokio::time::sleep(tokio::time::Duration::from_millis(600)).await;
                        // Next iteration of outer loop will spawn a fresh Bot and emit QrCode!
                    } else if should_respawn {
                        println!("[Lotus WA] Pairing refs exhausted — respawning bot for a fresh QR batch...");
                        tokio::time::sleep(tokio::time::Duration::from_millis(1000)).await;
                        // Keep session files: the identity is fine, only the QR refs ran out.
                    } else {
                        break;
                    }
                }
            });
        });

        Self {
            state,
            cmd_tx,
        }
    }
}
