use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use whatsapp_rust::prelude::*;
use whatsapp_rust::download::{DownloadLimits, DownloadParams, MediaType};
use whatsapp_rust::features::{
    GroupCreateOptions, GroupParticipantOptions, MediaReuploadRequest, ProfilePictureRequest,
    ProfilePictureTarget, ProfilePictureType, StatusPrivacySetting, StatusSendOptions,
    TextStatusExpiry,
};
use whatsapp_rust::media::{self, AudioOptions, DocumentOptions, ImageOptions, VideoOptions};
use whatsapp_rust::pair_code::PairCodeOptions;
use whatsapp_rust::store::SqliteStore;
use whatsapp_rust::upload::UploadOptions;
use whatsapp_rust::{buffa, EditRequest, MessageId, MessageRef, RevokeType};
use whatsapp_rust::types::events as wa_events;
use whatsapp_rust::wacore::proto_helpers::MessageExt;
use whatsapp_rust::wacore::store::DevicePropsOverride;
use whatsapp_rust::wacore::store::device::default_history_sync_config;
use whatsapp_rust::waproto::whatsapp as wa;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatContact {
    pub jid: String,
    pub name: String,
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

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SavedChatState {
    pub chats: Vec<ChatContact>,
    pub messages: HashMap<String, Vec<ChatMessageItem>>,
    pub pushnames: HashMap<String, String>,
    pub lid_pn_map: HashMap<String, String>,
    #[serde(default)]
    pub self_jids: Vec<String>,
    #[serde(default)]
    pub media_params: HashMap<String, StoredMediaParams>,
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
        let _ = self.event_tx.try_send(event);
    }
}

pub struct WaEngineState {
    pub client: Option<Arc<Client>>,
    pub is_connected: bool,
    pub phone: Option<String>,
    pub push_name: Option<String>,
    pub chats: HashMap<String, ChatContact>,
    pub messages: HashMap<String, Vec<ChatMessageItem>>,
    pub pushnames: HashMap<String, String>,
    pub lid_pn_map: HashMap<String, String>,
    /// Raw ids (phone number and LID) that refer to the user's own account.
    pub self_jids: HashSet<String>,
    /// Chats already asked from the phone via on-demand history (per session).
    pub on_demand_requested: HashSet<String>,
    /// Raw media-bearing message protos keyed by message id, for downloads.
    pub media_blobs: HashMap<String, Arc<wa::Message>>,
    /// Persisted download parameters per message id (survives restarts).
    pub media_params: HashMap<String, StoredMediaParams>,
    /// Recent status/story posts (most recent first, session-scoped).
    pub statuses: Vec<StatusPost>,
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

fn get_cache_file() -> PathBuf {
    get_session_dir().join("chats_cache.json")
}

/// True when the JID refers to the user's own account (phone number or LID).
fn is_self_chat(jid: &str, self_jids: &HashSet<String>) -> bool {
    if self_jids.is_empty() {
        return false;
    }
    let raw = jid.split('@').next().unwrap_or(jid);
    !raw.is_empty() && self_jids.contains(raw)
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

/// Extract raw CDN fields from any media-bearing message.
fn extract_media_raw(base: &wa::Message) -> Option<RawMedia> {
    let ext_for = |mime: &str, fallback: &str| -> String {
        let tail = mime.split(';').next().unwrap_or("").rsplit('/').next().unwrap_or("");
        let cleaned: String = tail.chars().filter(|c| c.is_ascii_alphanumeric()).collect();
        if cleaned.is_empty() {
            fallback.to_string()
        } else {
            cleaned.to_string()
        }
    };

    if let Some(img) = base.image_message.as_option() {
        let mime = img.mimetype.as_deref().unwrap_or("image/jpeg").to_string();
        return Some(RawMedia {
            direct_path: img.direct_path.as_deref()?.to_string(),
            media_key: img.media_key.as_ref()?.clone(),
            file_sha256: img.file_sha256.as_ref()?.clone(),
            file_enc_sha256: img.file_enc_sha256.as_ref()?.clone(),
            file_length: img.file_length.unwrap_or(0),
            media_type: MediaType::Image,
            ext: ext_for(&mime, "jpg"),
            mime,
        });
    }
    if let Some(vid) = base.video_message.as_option() {
        let mime = vid.mimetype.as_deref().unwrap_or("video/mp4").to_string();
        return Some(RawMedia {
            direct_path: vid.direct_path.as_deref()?.to_string(),
            media_key: vid.media_key.as_ref()?.clone(),
            file_sha256: vid.file_sha256.as_ref()?.clone(),
            file_enc_sha256: vid.file_enc_sha256.as_ref()?.clone(),
            file_length: vid.file_length.unwrap_or(0),
            media_type: MediaType::Video,
            ext: ext_for(&mime, "mp4"),
            mime,
        });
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
        return Some(RawMedia {
            direct_path: doc.direct_path.as_deref()?.to_string(),
            media_key: doc.media_key.as_ref()?.clone(),
            file_sha256: doc.file_sha256.as_ref()?.clone(),
            file_enc_sha256: doc.file_enc_sha256.as_ref()?.clone(),
            file_length: doc.file_length.unwrap_or(0),
            media_type: MediaType::Document,
            ext,
            mime,
        });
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
    {
        let mut s = state.write().await;
        if let Some(ms) = s.messages.get_mut(chat_jid) {
            for m in ms.iter_mut() {
                if m.id == msg_id {
                    m.media_url = Some(format!("media/{}", filename));
                }
            }
        }
    }
    let ev = WaBackendEvent::MediaReady {
        chat_jid: chat_jid.to_string(),
        msg_id: msg_id.to_string(),
        media_url: format!("media/{}", filename),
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

fn apply_reaction_to_state(s: &mut WaEngineState, chat_jid: &str, target_id: &str, sender_key: &str, emoji: &str) {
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
            }
        }
    }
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
                        if let Some(c) = s.chats.get_mut(jid_str) {
                            c.avatar_url = Some(url_rel.clone());
                        }
                        save_disk_cache(&s);
                        let mut list: Vec<ChatContact> = s.chats.values().cloned().collect();
                        list.sort_by(|a, b| {
                            if a.is_pinned != b.is_pinned {
                                return b.is_pinned.cmp(&a.is_pinned);
                            }
                            b.timestamp.cmp(&a.timestamp)
                        });
                        let _ = proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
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

fn load_disk_cache() -> SavedChatState {
    let cache_path = get_cache_file();
    if cache_path.exists() {
        if let Ok(data) = std::fs::read_to_string(&cache_path) {
            if let Ok(mut parsed) = serde_json::from_str::<SavedChatState>(&data) {
                let self_set: HashSet<String> = parsed.self_jids.iter().cloned().collect();
                // Strictly exclude status@broadcast, own chats, and all dead 0-message contact dumps
                parsed.chats.retain(|c| {
                    if c.jid == "status@broadcast"
                        || c.jid.ends_with("@broadcast")
                        || is_self_chat(&c.jid, &self_set)
                    {
                        return false;
                    }
                    let has_messages = parsed.messages.get(&c.jid).map(|m| !m.is_empty()).unwrap_or(false);
                    c.last_message.is_some() || c.unread_count > 0 || c.is_pinned || c.is_group || c.is_channel || c.timestamp > 0 || has_messages
                });
                return parsed;
            }
        }
    }
    SavedChatState::default()
}

fn save_disk_cache(state: &WaEngineState) {
    let cache_path = get_cache_file();
    // Only save real active conversations
    let clean_chats: Vec<ChatContact> = state
        .chats
        .values()
        .filter(|c| {
            c.jid != "status@broadcast"
                && !c.jid.ends_with("@broadcast")
                && !is_self_chat(&c.jid, &state.self_jids)
                && (c.last_message.is_some()
                    || c.unread_count > 0
                    || c.is_pinned
                    || c.is_group
                    || c.is_channel
                    || c.timestamp > 0
                    || state.messages.get(&c.jid).map(|m| !m.is_empty()).unwrap_or(false))
        })
        .cloned()
        .collect();

    let to_save = SavedChatState {
        chats: clean_chats,
        messages: state.messages.clone(),
        pushnames: state.pushnames.clone(),
        lid_pn_map: state.lid_pn_map.clone(),
        self_jids: state.self_jids.iter().cloned().collect(),
        media_params: state.media_params.clone(),
    };
    if let Ok(json) = serde_json::to_string_pretty(&to_save) {
        let _ = std::fs::write(cache_path, json);
    }
}

/// Query lid_pn_mapping from SQLite session.db if present
fn load_lid_mappings_from_sqlite() -> HashMap<String, String> {
    let mut map = HashMap::new();
    let db_path = get_session_dir().join("session.db");
    if !db_path.exists() {
        return map;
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
                    let lid = parts[0].trim().trim_matches('\'').to_string();
                    let pn = parts[1].trim().trim_matches('\'').to_string();
                    if !lid.is_empty() && !pn.is_empty() {
                        map.insert(lid.clone(), pn.clone());
                        map.insert(format!("{}@lid", lid), format!("{}@s.whatsapp.net", pn));
                    }
                }
            }
        }
    }
    map
}

/// Format raw phone number into clean readable format (e.g. +91 91216 69562)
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

/// Resolve a clean display name for a contact JID
fn resolve_display_name(
    jid: &str,
    explicit_name: Option<&str>,
    pushnames: &HashMap<String, String>,
    lid_to_pn: &HashMap<String, String>,
) -> String {
    // 1. Explicit name from conversation proto
    if let Some(name) = explicit_name {
        let trimmed = name.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }

    // 2. Direct pushname lookup
    if let Some(pname) = pushnames.get(jid) {
        let trimmed = pname.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }

    let raw_id = jid.split('@').next().unwrap_or(jid);

    if let Some(pname) = pushnames.get(raw_id) {
        let trimmed = pname.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }

    // 3. Channels / Newsletters
    if jid.ends_with("@newsletter") {
        return "WhatsApp Channel".to_string();
    }

    // 4. Groups
    if jid.ends_with("@g.us") {
        return "WhatsApp Group".to_string();
    }

    // 5. Broadcast (Status updates)
    if jid == "status@broadcast" || jid.ends_with("@broadcast") {
        return "Status Updates".to_string();
    }

    // 6. LID mapping lookup
    if let Some(pn) = lid_to_pn.get(jid).or_else(|| lid_to_pn.get(raw_id)) {
        let pn_raw = pn.split('@').next().unwrap_or(pn);
        if let Some(pname) = pushnames.get(pn).or_else(|| pushnames.get(pn_raw)) {
            let trimmed = pname.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        return format_phone_number(pn_raw);
    }

    // 7. Phone number JID
    if jid.ends_with("@s.whatsapp.net") {
        return format_phone_number(raw_id);
    }

    // Only format as phone if it's purely digits and not a WhatsApp 120363 group/channel prefix
    if raw_id.len() >= 10 && raw_id.chars().all(|c| c.is_ascii_digit()) && !raw_id.starts_with("120363") {
        return format_phone_number(raw_id);
    }

    raw_id.to_string()
}

/// Extract attachment or link preview thumbnail as Base64 Data URL
fn thumbnail_of(base: &wa::Message) -> Option<String> {
    use base64::Engine;
    let bytes = if let Some(image) = base.image_message.as_option() {
        image.jpeg_thumbnail.as_ref()
    } else if let Some(video) = base.video_message.as_option() {
        video.jpeg_thumbnail.as_ref()
    } else if let Some(document) = base.document_message.as_option() {
        document.jpeg_thumbnail.as_ref()
    } else if let Some(location) = base.location_message.as_option() {
        location.jpeg_thumbnail.as_ref()
    } else if let Some(text) = base.extended_text_message.as_option() {
        text.jpeg_thumbnail.as_ref()
    } else {
        None
    };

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

/// Parse message content, media, thumbnails, duration, and file metadata
fn parse_message_payload(
    base: &wa::Message,
) -> (
    String,
    Option<String>,
    Option<f32>,
    Option<String>,
    Option<String>,
    Option<u64>,
) {
    let thumb = thumbnail_of(base);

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
        let title = doc
            .title
            .as_deref()
            .or(doc.file_name.as_deref())
            .unwrap_or("📄 Document")
            .trim();
        let text = if title.is_empty() { "📄 Document" } else { title };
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

    if base.location_message.is_set() {
        return (
            "📍 Location".to_string(),
            Some("location".to_string()),
            None,
            thumb,
            None,
            None,
        );
    }

    ("".to_string(), None, None, None, None, None)
}

impl WaManager {
    pub fn start(
        app_event_proxy: tao::event_loop::EventLoopProxy<crate::UserAppEvent>,
        media_dir: PathBuf,
    ) -> Self {
        let (cmd_tx, cmd_rx) = async_channel::bounded::<WaCommand>(100);

        // Load disk cache and sqlite mappings on startup
        let cached = load_disk_cache();
        let mut lid_map = load_lid_mappings_from_sqlite();
        for (k, v) in cached.lid_pn_map {
            lid_map.insert(k, v);
        }
        let self_set: HashSet<String> = cached.self_jids.iter().cloned().collect();

        // Only retain real conversations (exclude status@broadcast, own chats, and 0-message numbers)
        let mut chats_map = HashMap::new();
        for c in cached.chats {
            if c.jid == "status@broadcast"
                || c.jid.ends_with("@broadcast")
                || is_self_chat(&c.jid, &self_set)
            {
                continue;
            }
            let has_messages = cached.messages.get(&c.jid).map(|m| !m.is_empty()).unwrap_or(false);
            if c.last_message.is_some() || c.unread_count > 0 || c.is_pinned || c.is_group || c.is_channel || c.timestamp > 0 || has_messages {
                // Cached unread is untrustworthy (historically inflated by
                // offline backfill) — start clean; sync payloads re-send the
                // phone's real counts.
                let mut c = c;
                c.unread_count = 0;
                chats_map.insert(c.jid.clone(), c);
            }
        }

        let state = Arc::new(RwLock::new(WaEngineState {
            client: None,
            is_connected: false,
            phone: None,
            push_name: None,
            chats: chats_map,
            messages: cached.messages,
            pushnames: cached.pushnames,
            lid_pn_map: lid_map,
            self_jids: self_set,
            on_demand_requested: HashSet::new(),
            media_blobs: HashMap::new(),
            media_params: cached.media_params,
            statuses: Vec::new(),
        }));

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

                    let (event_tx, event_rx) = async_channel::bounded::<Arc<wa_events::Event>>(2000);
                    let handler = ForwardingHandler { event_tx };

                    let mut history_config = default_history_sync_config();
                    history_config.full_sync_days_limit = Some(365);
                    history_config.full_sync_size_mb_limit = Some(1024);
                    history_config.storage_quota_mb = Some(2048);
                    history_config.on_demand_ready = Some(true);
                    history_config.complete_on_demand_ready = Some(true);

                    let mut app_ver = wa::device_props::AppVersion::default();
                    app_ver.primary = Some(2);
                    app_ver.secondary = Some(24);
                    app_ver.tertiary = Some(44);

                    let device_props = DevicePropsOverride::new()
                        .with_os("macOS")
                        .with_version(app_ver)
                        .with_platform_type(wa::device_props::PlatformType::DESKTOP)
                        .with_require_full_sync(true)
                        .with_history_sync_config(history_config);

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
                            let mut list: Vec<ChatContact> = s.chats.values().cloned().collect();
                            list.sort_by(|a, b| {
                                if a.is_pinned != b.is_pinned {
                                    return b.is_pinned.cmp(&a.is_pinned);
                                }
                                b.timestamp.cmp(&a.timestamp)
                            });
                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
                        }
                    }

                    let mut should_relink = false;
                    let mut should_respawn = false;

                    // Inner Event & Command Loop
                    loop {
                        tokio::select! {
                            cmd_res = cmd_rx.recv() => {
                                let Ok(cmd) = cmd_res else { break; };
                                match cmd {
                                    WaCommand::SendMessage { to_jid, text } => {
                                        if let Ok(jid) = to_jid.parse::<Jid>() {
                                            let text_clone = text.clone();
                                            let to_jid_str = to_jid.clone();
                                            let now = SystemTime::now()
                                                .duration_since(UNIX_EPOCH)
                                                .unwrap_or_default()
                                                .as_secs();

                                            let res = client.send_text(jid, text).await;
                                            match res {
                                                Ok(send_res) => {
                                                    let msg_id = send_res.message_id.to_string();
                                                    let msg_item = ChatMessageItem {
                                                        id: msg_id.clone(),
                                                        chat_jid: to_jid_str.clone(),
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

                                                    {
                                                        let mut s = state_clone.write().await;
                                                        s.messages.entry(to_jid_str.clone()).or_default().push(msg_item.clone());
                                                        if let Some(c) = s.chats.get_mut(&to_jid_str) {
                                                            c.last_message = Some(text_clone);
                                                            c.timestamp = now;
                                                        }
                                                        save_disk_cache(&s);
                                                    }

                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::NewMessage(msg_item)));
                                                }
                                                Err(e) => {
                                                    eprintln!("[Lotus WA] Send failed: {:?}", e);
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::GetChats => {
                                        let s = state_clone.read().await;
                                        let mut list: Vec<ChatContact> = s.chats.values().cloned().collect();
                                        list.sort_by(|a, b| {
                                            if a.is_pinned != b.is_pinned {
                                                return b.is_pinned.cmp(&a.is_pinned);
                                            }
                                            b.timestamp.cmp(&a.timestamp)
                                        });
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
                                    }

                                    WaCommand::GetMessages { chat_jid } => {
                                        let (msgs, should_fetch) = {
                                            let mut s = state_clone.write().await;
                                            let msgs = s.messages.get(&chat_jid).cloned().unwrap_or_default();
                                            // Sparse chat: pull its history from the phone on demand
                                            // (once per chat per session to stay inside rate limits).
                                            let should_fetch = msgs.len() < 3
                                                && !chat_jid.ends_with("@newsletter")
                                                && s.on_demand_requested.insert(chat_jid.clone());
                                            (msgs, should_fetch)
                                        };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatMessages {
                                            chat_jid: chat_jid.clone(),
                                            messages: msgs,
                                        }));
                                        if should_fetch {
                                            println!("[Lotus WA] Requesting on-demand history for {}", chat_jid);
                                            let client = client.clone();
                                            let jid_for_task = chat_jid.clone();
                                            tokio::spawn(async move {
                                                if let Ok(jid) = jid_for_task.parse::<Jid>() {
                                                    if let Err(e) = client.fetch_message_history(&jid, "", false, 0, 50).await {
                                                        eprintln!("[Lotus WA] On-demand history failed for {}: {:?}", jid_for_task, e);
                                                    }
                                                }
                                            });
                                        }

                                        // Queue downloads for recent media in this chat that
                                        // hasn't been fetched yet.
                                        let media_targets: Vec<(String, RawMedia, String, bool)> = {
                                            let s = state_clone.read().await;
                                            s.messages
                                                .get(&chat_jid)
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
                                            let dl_chat = chat_jid.clone();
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
                                                        // CDN lost the media — ask the phone to
                                                        // re-upload, then try once more.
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
                                                .get(&chat_jid)
                                                .map(|c| c.avatar_url.is_none())
                                                .unwrap_or(false)
                                        };
                                        if wants_avatar && !chat_jid.ends_with("@newsletter") && !chat_jid.ends_with("@broadcast") {
                                            let av_client = client.clone();
                                            let av_state = state_clone.clone();
                                            let av_proxy = app_event_proxy.clone();
                                            let av_dir = media_dir.clone();
                                            let av_jid = chat_jid.clone();
                                            let av_group = chat_jid.ends_with("@g.us");
                                            tokio::spawn(async move {
                                                fetch_avatar(&av_client, &av_dir, &av_jid, av_group, &av_state, &av_proxy).await;
                                            });
                                        }
                                    }

                                    WaCommand::MarkRead { chat_jid } => {
                                        if let Ok(jid) = chat_jid.parse::<Jid>() {
                                            // Collect unread incoming message ids, grouped by sender
                                            // (group read receipts must carry the sender as participant).
                                            let mut by_sender: HashMap<String, Vec<String>> = HashMap::new();
                                            {
                                                let s = state_clone.read().await;
                                                if let Some(ms) = s.messages.get(&chat_jid) {
                                                    for m in ms {
                                                        if !m.from_me && !m.id.is_empty() && m.status != "read" {
                                                            by_sender.entry(m.sender_jid.clone()).or_default().push(m.id.clone());
                                                        }
                                                    }
                                                }
                                            }

                                            let is_group = chat_jid.ends_with("@g.us");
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
                                                if let Some(ms) = s.messages.get_mut(&chat_jid) {
                                                    for m in ms.iter_mut() {
                                                        if !m.from_me {
                                                            m.status = "read".to_string();
                                                        }
                                                    }
                                                }
                                                if let Some(c) = s.chats.get_mut(&chat_jid) {
                                                    c.unread_count = 0;
                                                }
                                                save_disk_cache(&s);
                                            }
                                        }
                                    }

                                    WaCommand::SendTyping { chat_jid, state } => {
                                        if !chat_jid.ends_with("@newsletter") && !chat_jid.ends_with("@broadcast") {
                                            if let Ok(jid) = chat_jid.parse::<Jid>() {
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
                                        if let Ok(j) = jid.parse::<Jid>() {
                                            if let Err(e) = client.presence().subscribe(j).await {
                                                eprintln!("[Lotus WA] Presence subscribe failed: {:?}", e);
                                            }
                                        }
                                    }

                                    WaCommand::PresenceUnsubscribe { jid } => {
                                        if let Ok(j) = jid.parse::<Jid>() {
                                            if let Err(e) = client.presence().unsubscribe(&j).await {
                                                eprintln!("[Lotus WA] Presence unsubscribe failed: {:?}", e);
                                            }
                                        }
                                    }

                                    WaCommand::RequestPairCode { phone } => {
                                        let digits: String = phone.chars().filter(|c| c.is_ascii_digit()).collect();
                                        if digits.len() < 8 {
                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error("Enter your full number incl. country code, e.g. 919121669562.".to_string())));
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
                                        match (
                                            chat_jid.parse::<Jid>(),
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
                                                                    chat_jid: chat_jid.clone(),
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
                                                                    s.media_params.insert(
                                                                        msg_id.clone(),
                                                                        StoredMediaParams {
                                                                            direct_path: up_direct,
                                                                            media_key_b64: base64::engine::general_purpose::STANDARD.encode(up_key),
                                                                            file_sha256_b64: base64::engine::general_purpose::STANDARD.encode(up_sha),
                                                                            file_enc_sha256_b64: base64::engine::general_purpose::STANDARD.encode(up_enc),
                                                                            file_length: up_len,
                                                                            media_type: up_mt,
                                                                            ext: up_ext,
                                                                        },
                                                                    );
                                                                    s.messages.entry(chat_jid.clone()).or_default().push(item.clone());
                                                                    if let Some(c) = s.chats.get_mut(&chat_jid) {
                                                                        c.last_message = Some(item.text.clone());
                                                                        c.timestamp = now;
                                                                    }
                                                                    save_disk_cache(&s);
                                                                }
                                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::NewMessage(item)));
                                                                println!("[Lotus WA] Media sent to {} ({})", chat_jid, kind);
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
                                        if let Ok(chat) = chat_jid.parse::<Jid>() {
                                            if let Ok(mid) = MessageId::new(&msg_id) {
                                                let sender = if from_me { None } else { sender_jid.parse::<Jid>().ok() };
                                                match MessageRef::new(&chat, mid, sender.as_ref(), from_me) {
                                                    Ok(target) => match client.send_reaction(&target, &emoji).await {
                                                        Ok(_) => {
                                                            let reactor = if from_me { "me".to_string() } else { sender_jid.clone() };
                                                            let mut s = state_clone.write().await;
                                                            apply_reaction_to_state(&mut s, &chat_jid, &msg_id, &reactor, &emoji);
                                                            save_disk_cache(&s);
                                                            drop(s);
                                                            let ev = WaBackendEvent::MessageReaction { chat_jid, msg_id, emoji, sender: reactor, from_me };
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
                                        let recipients: Vec<Jid> = {
                                            let s = state_clone.read().await;
                                            let mut v: Vec<(String, u64)> = s
                                                .chats
                                                .values()
                                                .filter(|c| !c.is_group && !c.is_channel && !c.jid.ends_with("@broadcast"))
                                                .filter(|c| !is_self_chat(&c.jid, &s.self_jids))
                                                .map(|c| (c.jid.clone(), c.timestamp))
                                                .collect();
                                            v.sort_by(|a, b| b.1.cmp(&a.1));
                                            v.into_iter()
                                                .take(30)
                                                .filter_map(|(j, _)| j.parse::<Jid>().ok())
                                                .collect()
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
                                        match (
                                            chat_jid.parse::<Jid>(),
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
                                                                            chat_jid: chat_jid.clone(),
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
                                                                            s.messages.entry(chat_jid.clone()).or_default().push(item.clone());
                                                                            if let Some(c) = s.chats.get_mut(&chat_jid) {
                                                                                c.last_message = Some(item.text.clone());
                                                                                c.timestamp = now;
                                                                            }
                                                                            save_disk_cache(&s);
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
                                        let (name, msgs) = {
                                            let s = state_clone.read().await;
                                            let name = s
                                                .chats
                                                .get(&chat_jid)
                                                .map(|c| c.name.clone())
                                                .unwrap_or_else(|| chat_jid.clone());
                                            let msgs = s.messages.get(&chat_jid).cloned().unwrap_or_default();
                                            (name, msgs)
                                        };
                                        let mut out = format!(
                                            "Lotus Chat export\nChat: {}\nJID: {}\nMessages: {}\n\n",
                                            name,
                                            chat_jid,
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
                                        match chat_jid.parse::<Jid>() {
                                            Ok(chat) => {
                                                match client
                                                    .revoke_message_raw(chat, msg_id.clone(), RevokeType::Sender)
                                                    .await
                                                {
                                                    Ok(_) => {
                                                        {
                                                            let mut s = state_clone.write().await;
                                                            if let Some(ms) = s.messages.get_mut(&chat_jid) {
                                                                mark_message_deleted(ms, &msg_id);
                                                            }
                                                            save_disk_cache(&s);
                                                        }
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::MessageRevoked { chat_jid, msg_id }));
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
                                        if let (Ok(chat), Ok(mid)) = (chat_jid.parse::<Jid>(), MessageId::new(&msg_id)) {
                                            if let Ok(target) = MessageRef::new(&chat, mid, None, true) {
                                                let mut content = wa::Message::default();
                                                content.conversation = Some(new_text.clone());
                                                match client.edit_message(EditRequest::new(target, content)).await {
                                                    Ok(_) => {
                                                        {
                                                            let mut s = state_clone.write().await;
                                                            if let Some(ms) = s.messages.get_mut(&chat_jid) {
                                                                for m in ms.iter_mut() {
                                                                    if m.id == msg_id {
                                                                        m.text = new_text.clone();
                                                                    }
                                                                }
                                                            }
                                                            save_disk_cache(&s);
                                                        }
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::MessageEdited { chat_jid, msg_id, text: new_text }));
                                                    }
                                                    Err(e) => {
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Edit failed: {}", e))));
                                                    }
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::SendReply { chat_jid, text, reply_to_msg_id, reply_from_me, reply_sender_jid } => {
                                        if let Ok(jid) = chat_jid.parse::<Jid>() {
                                            let (orig, orig_sender) = {
                                                let s = state_clone.read().await;
                                                let orig = s
                                                    .media_blobs
                                                    .get(&reply_to_msg_id)
                                                    .map(|b| (**b).clone())
                                                    .or_else(|| {
                                                        s.messages.get(&chat_jid).and_then(|ms| {
                                                            ms.iter().find(|m| m.id == reply_to_msg_id).map(|m| {
                                                                let mut q = wa::Message::default();
                                                                q.conversation = Some(m.text.clone());
                                                                q
                                                            })
                                                        })
                                                    });
                                                let sender = s
                                                    .messages
                                                    .get(&chat_jid)
                                                    .and_then(|ms| ms.iter().find(|m| m.id == reply_to_msg_id))
                                                    .map(|m| m.sender_jid.clone());
                                                (orig, sender)
                                            };
                                            if let Some(quoted) = orig {
                                                let mut ctx = wa::ContextInfo::default();
                                                ctx.stanza_id = Some(reply_to_msg_id.clone());
                                                ctx.participant = if reply_from_me {
                                                    client.pn().map(|p| p.to_string())
                                                } else {
                                                    Some(reply_sender_jid.clone()).filter(|x| !x.is_empty()).or(orig_sender)
                                                };
                                                ctx.remote_jid = Some(chat_jid.clone());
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
                                                            chat_jid: chat_jid.clone(),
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
                                                            s.messages.entry(chat_jid.clone()).or_default().push(item.clone());
                                                            if let Some(c) = s.chats.get_mut(&chat_jid) {
                                                                c.last_message = Some(item.text.clone());
                                                                c.timestamp = now;
                                                            }
                                                            save_disk_cache(&s);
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
                                        if let Ok(jid) = chat_jid.parse::<Jid>() {
                                            let res = if muted {
                                                client.chat_actions().mute_chat(&jid).await
                                            } else {
                                                client.chat_actions().unmute_chat(&jid).await
                                            };
                                            match res {
                                                Ok(_) => {
                                                    let mut s = state_clone.write().await;
                                                    if let Some(c) = s.chats.get_mut(&chat_jid) {
                                                        c.muted = muted;
                                                    }
                                                    save_disk_cache(&s);
                                                }
                                                Err(e) => {
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Mute failed: {}", e))));
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::ArchiveChat { chat_jid, archived } => {
                                        if let Ok(jid) = chat_jid.parse::<Jid>() {
                                            let res = if archived {
                                                client.chat_actions().archive_chat(&jid, None).await
                                            } else {
                                                client.chat_actions().unarchive_chat(&jid, None).await
                                            };
                                            match res {
                                                Ok(_) => {
                                                    let mut s = state_clone.write().await;
                                                    if let Some(c) = s.chats.get_mut(&chat_jid) {
                                                        c.archived = archived;
                                                    }
                                                    save_disk_cache(&s);
                                                    let mut list: Vec<ChatContact> = s.chats.values().cloned().collect();
                                                    list.sort_by(|a, b| {
                                                        if a.is_pinned != b.is_pinned {
                                                            return b.is_pinned.cmp(&a.is_pinned);
                                                        }
                                                        b.timestamp.cmp(&a.timestamp)
                                                    });
                                                    drop(s);
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
                                                }
                                                Err(e) => {
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Archive failed: {}", e))));
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::MarkUnread { chat_jid } => {
                                        if let Ok(jid) = chat_jid.parse::<Jid>() {
                                            match client.chat_actions().mark_chat_as_read(&jid, false, None).await {
                                                Ok(_) => {
                                                    let mut s = state_clone.write().await;
                                                    if let Some(c) = s.chats.get_mut(&chat_jid) {
                                                        c.unread_count = c.unread_count.max(1);
                                                    }
                                                    save_disk_cache(&s);
                                                    let mut list: Vec<ChatContact> = s.chats.values().cloned().collect();
                                                    list.sort_by(|a, b| {
                                                        if a.is_pinned != b.is_pinned {
                                                            return b.is_pinned.cmp(&a.is_pinned);
                                                        }
                                                        b.timestamp.cmp(&a.timestamp)
                                                    });
                                                    drop(s);
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
                                                }
                                                Err(e) => {
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Mark unread failed: {}", e))));
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::DeleteChatServer { chat_jid } => {
                                        if let Ok(jid) = chat_jid.parse::<Jid>() {
                                            match client.chat_actions().delete_chat(&jid, false, None).await {
                                                Ok(_) => {
                                                    let mut s = state_clone.write().await;
                                                    s.chats.remove(&chat_jid);
                                                    s.messages.remove(&chat_jid);
                                                    s.media_params.retain(|_, _| true);
                                                    save_disk_cache(&s);
                                                    let mut list: Vec<ChatContact> = s.chats.values().cloned().collect();
                                                    list.sort_by(|a, b| {
                                                        if a.is_pinned != b.is_pinned {
                                                            return b.is_pinned.cmp(&a.is_pinned);
                                                        }
                                                        b.timestamp.cmp(&a.timestamp)
                                                    });
                                                    drop(s);
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
                                                }
                                                Err(e) => {
                                                    let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error(format!("Delete chat failed: {}", e))));
                                                }
                                            }
                                        }
                                    }

                                    WaCommand::StarMessage { chat_jid, msg_id, from_me, sender_jid, starred } => {
                                        if let Ok(chat) = chat_jid.parse::<Jid>() {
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
                                                            if let Some(ms) = s.messages.get_mut(&chat_jid) {
                                                                for m in ms.iter_mut() {
                                                                    if m.id == msg_id {
                                                                        m.starred = starred;
                                                                    }
                                                                }
                                                            }
                                                            save_disk_cache(&s);
                                                            drop(s);
                                                            let ev = WaBackendEvent::MessageStarred { chat_jid, msg_id, starred };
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
                                        if let Ok(to) = to_chat.parse::<Jid>() {
                                            let msg = {
                                                let s = state_clone.read().await;
                                                s.media_blobs.get(&msg_id).map(|b| (**b).clone()).or_else(|| {
                                                    s.messages.get(&from_chat).and_then(|ms| {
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
                                                        println!("[Lotus WA] Forwarded {} to {}", msg_id, to_chat);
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
                                        if let Ok(jid) = chat_jid.parse::<Jid>() {
                                            println!("[Lotus WA] Fetching history page for {} before {}", chat_jid, oldest_id);
                                            if let Err(e) = client
                                                .fetch_message_history(&jid, &oldest_id, oldest_from_me, oldest_ts, 50)
                                                .await
                                            {
                                                eprintln!("[Lotus WA] History page fetch failed: {:?}", e);
                                            }
                                        }
                                    }

                                    WaCommand::CreatePoll { chat_jid, name, options_csv } => {
                                        if let Ok(jid) = chat_jid.parse::<Jid>() {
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
                                                            chat_jid: chat_jid.clone(),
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
                                                            s.messages.entry(chat_jid.clone()).or_default().push(item.clone());
                                                            if let Some(c) = s.chats.get_mut(&chat_jid) {
                                                                c.last_message = Some(item.text.clone());
                                                                c.timestamp = now;
                                                            }
                                                            save_disk_cache(&s);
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
                                                    let gid = result.metadata.id.to_string();
                                                    let subject = result.metadata.subject.clone().unwrap_or_else(|| name.clone());
                                                    let now = SystemTime::now()
                                                        .duration_since(UNIX_EPOCH)
                                                        .unwrap_or_default()
                                                        .as_secs();
                                                    {
                                                        let mut s = state_clone.write().await;
                                                        s.chats.entry(gid.clone()).or_insert_with(|| ChatContact {
                                                            jid: gid.clone(),
                                                            name: subject.clone(),
                                                            push_name: None,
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
                                                        });
                                                        s.pushnames.insert(gid.clone(), subject);
                                                        save_disk_cache(&s);
                                                        let mut list: Vec<ChatContact> = s.chats.values().cloned().collect();
                                                        list.sort_by(|a, b| {
                                                            if a.is_pinned != b.is_pinned {
                                                                return b.is_pinned.cmp(&a.is_pinned);
                                                            }
                                                            b.timestamp.cmp(&a.timestamp)
                                                        });
                                                        drop(s);
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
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
                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::Error("Enter the full number incl. country code, e.g. 919121669562.".to_string())));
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
                                                            let display = {
                                                                let n = name.trim();
                                                                if n.is_empty() {
                                                                    format_phone_number(&digits)
                                                                } else {
                                                                    n.to_string()
                                                                }
                                                            };
                                                            s.chats.entry(jid_str.clone()).or_insert_with(|| ChatContact {
                                                                jid: jid_str.clone(),
                                                                name: display,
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
                                                            });
                                                            save_disk_cache(&s);
                                                            let mut list: Vec<ChatContact> = s.chats.values().cloned().collect();
                                                            list.sort_by(|a, b| {
                                                                if a.is_pinned != b.is_pinned {
                                                                    return b.is_pinned.cmp(&a.is_pinned);
                                                                }
                                                                b.timestamp.cmp(&a.timestamp)
                                                            });
                                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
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
                                        let pn_str = pn.as_ref().map(|j| j.to_string());
                                        let name = Some(client.push_name());
                                        println!("[Lotus WA] Connected as {:?} ({:?})", name, pn_str);
                                        {
                                            let mut s = state_clone.write().await;
                                            s.is_connected = true;
                                            s.phone = pn_str.clone();
                                            s.push_name = name.clone();
                                            // Track our own JIDs so self-chats are filtered dynamically
                                            if let Some(p) = client.pn() {
                                                let full = p.to_string();
                                                let raw = full.split('@').next().unwrap_or(&full).to_string();
                                                s.self_jids.insert(full);
                                                s.self_jids.insert(raw);
                                            }
                                            if let Some(l) = client.lid() {
                                                let full = l.to_string();
                                                let raw = full.split('@').next().unwrap_or(&full).to_string();
                                                s.self_jids.insert(full);
                                                s.self_jids.insert(raw);
                                            }
                                            save_disk_cache(&s);
                                        }

                                        // Backfill group names from metadata (rate-limited, most recent
                                        // first) so group chats show real subjects instead of JIDs.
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
                                                    .filter(|c| c.is_group)
                                                    .map(|c| (c.jid.clone(), c.timestamp))
                                                    .collect();
                                                g.sort_by(|a, b| b.1.cmp(&a.1));
                                                g.into_iter().take(40).map(|(j, _)| j).collect()
                                            };
                                            for gid in groups {
                                                if let Ok(jid) = gid.parse::<Jid>() {
                                                    match bf_client.groups().fetch_metadata(&jid).await {
                                                        Ok(meta) => {
                                                            let list = {
                                                                let mut s = bf_state.write().await;
                                                                if let Some(subject) = meta.subject.as_deref() {
                                                                    let subject = subject.trim();
                                                                    if !subject.is_empty() {
                                                                        if let Some(c) = s.chats.get_mut(&gid) {
                                                                            c.name = subject.to_string();
                                                                        }
                                                                        s.pushnames.insert(gid.clone(), subject.to_string());
                                                                    }
                                                                }
                                                                let mut list: Vec<ChatContact> = s.chats.values().cloned().collect();
                                                                list.sort_by(|a, b| {
                                                                    if a.is_pinned != b.is_pinned {
                                                                        return b.is_pinned.cmp(&a.is_pinned);
                                                                    }
                                                                    b.timestamp.cmp(&a.timestamp)
                                                                });
                                                                list
                                                            };
                                                            let _ = bf_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
                                                        }
                                                        Err(e) => {
                                                            eprintln!("[Lotus WA] Group metadata fetch failed for {}: {:?}", gid, e);
                                                        }
                                                    }
                                                    tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
                                                }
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
                                        println!("[Lotus WA] HistorySync received! sync_type: {:?}", lazy.sync_type());
                                        let mut s = state_clone.write().await;

                                        let mut stream = lazy.stream();
                                        let mut conv_count = 0;
                                        let mut msg_count = 0;

                                        // Step 1: Collect conversations from stream first
                                        let mut raw_convs = Vec::new();
                                        while let Ok(Some(conv)) = stream.next_conversation() {
                                            raw_convs.push(conv);
                                        }

                                        // Step 2: Ingest remainder for pushnames & LID mappings before name resolution
                                        if let Ok(remainder) = stream.remainder() {
                                            for p in &remainder.pushnames {
                                                if let (Some(id), Some(pname)) = (&p.id, &p.pushname) {
                                                    let trimmed = pname.trim();
                                                    if !trimmed.is_empty() {
                                                        s.pushnames.insert(id.clone(), trimmed.to_string());
                                                        let raw = id.split('@').next().unwrap_or(id);
                                                        s.pushnames.insert(raw.to_string(), trimmed.to_string());
                                                    }
                                                }
                                            }
                                            for m in &remainder.phone_number_to_lid_mappings {
                                                if let (Some(lid), Some(pn)) = (&m.lid_jid, &m.pn_jid) {
                                                    s.lid_pn_map.insert(lid.clone(), pn.clone());
                                                    let lid_raw = lid.split('@').next().unwrap_or(lid);
                                                    let pn_raw = pn.split('@').next().unwrap_or(pn);
                                                    s.lid_pn_map.insert(lid_raw.to_string(), pn_raw.to_string());
                                                    s.lid_pn_map.insert(format!("{}@lid", lid_raw), format!("{}@s.whatsapp.net", pn_raw));
                                                }
                                            }
                                        }

                                        // Step 3: Process all conversations with resolved contacts
                                        for conv in raw_convs {
                                            let chat_jid = conv.id.clone();
                                            if chat_jid.is_empty()
                                                || chat_jid == "status@broadcast"
                                                || chat_jid.ends_with("@broadcast")
                                                || is_self_chat(&chat_jid, &s.self_jids)
                                            {
                                                continue;
                                            }

                                            let is_group = chat_jid.ends_with("@g.us");
                                            let is_channel = chat_jid.ends_with("@newsletter");

                                            let explicit_name = conv.name.as_deref().or(conv.display_name.as_deref());
                                            if let Some(n) = explicit_name {
                                                let trimmed = n.trim();
                                                if !trimmed.is_empty() {
                                                    s.pushnames.insert(chat_jid.clone(), trimmed.to_string());
                                                    let raw = chat_jid.split('@').next().unwrap_or(&chat_jid);
                                                    s.pushnames.insert(raw.to_string(), trimmed.to_string());
                                                }
                                            }

                                            let name = resolve_display_name(
                                                &chat_jid,
                                                explicit_name,
                                                &s.pushnames,
                                                &s.lid_pn_map,
                                            );

                                            let timestamp = conv.last_msg_timestamp
                                                .or(conv.conversation_timestamp)
                                                .unwrap_or(0);
                                            let unread = conv.unread_count.unwrap_or(0);
                                            let is_pinned = conv.pinned.unwrap_or(0) > 0;

                                            let mut chat_messages: Vec<ChatMessageItem> = Vec::new();

                                            for sync_msg in &conv.messages {
                                                if let Some(web_msg) = sync_msg.message.as_option() {
                                                    let from_me = web_msg.key.from_me.unwrap_or(false);
                                                    let msg_id = web_msg.key.id.clone().unwrap_or_default();
                                                    let msg_ts = web_msg.message_timestamp.unwrap_or(timestamp);

                                                    let sender_jid = web_msg.participant.clone()
                                                        .or_else(|| web_msg.key.remote_jid.clone())
                                                        .unwrap_or_else(|| chat_jid.clone());

                                                    let sender_name = if from_me {
                                                        "You".to_string()
                                                    } else {
                                                        // Remember pushnames from history so chat names
                                                        // resolve later (store under the sender JID and,
                                                        // for DMs, the chat JID — they can differ via
                                                        // LID addressing).
                                                        if let Some(pn) = web_msg.push_name.as_deref() {
                                                            if !pn.trim().is_empty() {
                                                                let trimmed = pn.trim().to_string();
                                                                s.pushnames.insert(sender_jid.clone(), trimmed.clone());
                                                                s.pushnames.insert(sender_jid.split('@').next().unwrap_or(&sender_jid).to_string(), trimmed.clone());
                                                                if !chat_jid.ends_with("@g.us") && !chat_jid.ends_with("@newsletter") {
                                                                    s.pushnames.insert(chat_jid.clone(), trimmed.clone());
                                                                }
                                                            }
                                                        }
                                                        resolve_display_name(
                                                            &sender_jid,
                                                            web_msg.push_name.as_deref(),
                                                            &s.pushnames,
                                                            &s.lid_pn_map,
                                                        )
                                                    };

                                                    if let Some(raw_msg) = web_msg.message.as_option() {
                                                        let base = raw_msg.get_base_message();
                                                        let (text, media_type, media_duration, thumbnail_data, file_name, file_size) = parse_message_payload(base);

                                                        if media_type.is_some() {
                                                            s.media_blobs
                                                                .insert(msg_id.clone(), Arc::new(base.clone()));
                                                            if let Some(raw) = extract_media_raw(&base) {
                                                                s.media_params
                                                                    .insert(msg_id.clone(), StoredMediaParams::stored_of(&raw));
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
                                                    }
                                                }
                                            }

                                            chat_messages.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));
                                            let last_snippet = chat_messages.last().map(|m| m.text.clone());

                                            if !chat_messages.is_empty() {
                                                let existing = s.messages.entry(chat_jid.clone()).or_default();
                                                existing.extend(chat_messages);
                                                existing.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));
                                                existing.dedup_by(|a, b| a.id == b.id);
                                                // Push the merged history to the UI so open chats
                                                // refresh as soon as their payloads land.
                                                let ev = WaBackendEvent::ChatMessages {
                                                    chat_jid: chat_jid.clone(),
                                                    messages: existing.clone(),
                                                };
                                                let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                            }

                                            // Retain any active conversation that has activity
                                            if last_snippet.is_some() || timestamp > 0 || unread > 0 || is_pinned || is_group || is_channel {
                                                let last_msg = last_snippet.or_else(|| {
                                                    s.messages.get(&chat_jid).and_then(|ms| ms.last()).map(|m| m.text.clone())
                                                });

                                                let contact = ChatContact {
                                                    jid: chat_jid.clone(),
                                                    name,
                                                    push_name: None,
                                                    avatar_url: None,
                                                    archived: false,
                                                    muted: false,
                                                    last_message: last_msg,
                                                    timestamp,
                                                    unread_count: unread,
                                                    is_pinned,
                                                    is_online: false,
                                                    is_group,
                                                    is_channel,
                                                };
                                                s.chats.insert(chat_jid, contact);
                                                conv_count += 1;
                                            }
                                        }

                                        println!(
                                            "[Lotus WA] HistorySync processed: {} active chats, {} messages synced (sync_type: {:?})",
                                            conv_count, msg_count, lazy.sync_type()
                                        );

                                        save_disk_cache(&s);

                                        let mut list: Vec<ChatContact> = s.chats.values().cloned().collect();
                                        list.sort_by(|a, b| {
                                            if a.is_pinned != b.is_pinned {
                                                return b.is_pinned.cmp(&a.is_pinned);
                                            }
                                            b.timestamp.cmp(&a.timestamp)
                                        });
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
                                    }

                                    // Real-Time Inbound Messages
                                    E::Messages(batch) => {
                                        for inbound in batch.messages.iter() {
                                            let chat_jid = inbound.info.source.chat.to_string();

                                            // Status posts land on status@broadcast — collect them
                                            if chat_jid == "status@broadcast" {
                                                let (t, _, _, thumb, _, _) = parse_message_payload(&inbound.message.get_base_message());
                                                if !t.trim().is_empty() || thumb.is_some() {
                                                    let sender = inbound.info.source.sender.to_string();
                                                    let name = inbound.info.push_name.trim().to_string();
                                                    let ts = inbound.info.timestamp.timestamp() as u64;
                                                    let post = StatusPost {
                                                        sender: sender.clone(),
                                                        name: name,
                                                        text: t,
                                                        thumbnail: thumb,
                                                        timestamp: ts,
                                                    };
                                                    {
                                                        let mut s = state_clone.write().await;
                                                        s.statuses.insert(0, post.clone());
                                                        if s.statuses.len() > 100 {
                                                            s.statuses.truncate(100);
                                                        }
                                                    }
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
                                            // Filter out other broadcast traffic and own chats
                                            {
                                                let s = state_clone.read().await;
                                                if chat_jid.ends_with("@broadcast")
                                                    || is_self_chat(&chat_jid, &s.self_jids)
                                                {
                                                    continue;
                                                }
                                            }

                                            let base = inbound.message.get_base_message();

                                            // Standalone protocol envelopes: reactions, revokes, edits.
                                            if let Some(rm) = base.reaction_message.as_option() {
                                                if let Some(target_id) = rm.key.id.as_deref() {
                                                    let emoji = rm.text.clone().unwrap_or_default();
                                                    let reactor_from_me = inbound.info.source.is_from_me;
                                                    let reactor = if reactor_from_me {
                                                        "me".to_string()
                                                    } else {
                                                        inbound.info.source.sender.to_string()
                                                    };
                                                    let target = target_id.to_string();
                                                    let mut s = state_clone.write().await;
                                                    apply_reaction_to_state(&mut s, &chat_jid, &target, &reactor, &emoji);
                                                    save_disk_cache(&s);
                                                    drop(s);
                                                    let ev = WaBackendEvent::MessageReaction {
                                                        chat_jid: chat_jid.clone(),
                                                        msg_id: target,
                                                        emoji,
                                                        sender: reactor.clone(),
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
                                                        {
                                                            let mut s = state_clone.write().await;
                                                            if let Some(ms) = s.messages.get_mut(&chat_jid) {
                                                                if is_revoke {
                                                                    mark_message_deleted(ms, &target_id);
                                                                } else if let Some(edited) = pm.edited_message.as_option() {
                                                                    let new_text = edited.conversation.clone().unwrap_or_default();
                                                                    if !new_text.trim().is_empty() {
                                                                        for m in ms.iter_mut() {
                                                                            if m.id == target_id {
                                                                                m.text = new_text.clone();
                                                                            }
                                                                        }
                                                                    }
                                                                }
                                                            }
                                                            save_disk_cache(&s);
                                                        }
                                                        let msgs = state_clone
                                                            .read()
                                                            .await
                                                            .messages
                                                            .get(&chat_jid)
                                                            .cloned()
                                                            .unwrap_or_default();
                                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(
                                                            WaBackendEvent::ChatMessages {
                                                                chat_jid: chat_jid.clone(),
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

                                            let sender_jid = inbound.info.source.sender.to_string();
                                            let from_me = inbound.info.source.is_from_me;
                                            let timestamp = inbound.info.timestamp.timestamp() as u64;
                                            let id = inbound.info.id.to_string();

                                            let mut s = state_clone.write().await;

                                            // Skip duplicates (the same message can arrive live and via a late sync)
                                            if s.messages.get(&chat_jid).is_some_and(|ms| ms.iter().any(|m| m.id == id)) {
                                                continue;
                                            }

                                            if !inbound.info.push_name.is_empty() {
                                                let pn = inbound.info.push_name.trim().to_string();
                                                if !pn.is_empty() {
                                                    s.pushnames.insert(sender_jid.clone(), pn.clone());
                                                    s.pushnames.insert(sender_jid.split('@').next().unwrap_or(&sender_jid).to_string(), pn.clone());
                                                    if !chat_jid.ends_with("@g.us") && !chat_jid.ends_with("@newsletter") {
                                                        // DM counterpart: keep the name reachable from the
                                                        // chat JID too (LID vs phone-number addressing).
                                                        s.pushnames.insert(chat_jid.clone(), pn);
                                                    }
                                                }
                                            }

                                            let sender_name = if from_me {
                                                "You".to_string()
                                            } else {
                                                resolve_display_name(
                                                    &sender_jid,
                                                    if !inbound.info.push_name.is_empty() { Some(&inbound.info.push_name) } else { None },
                                                    &s.pushnames,
                                                    &s.lid_pn_map,
                                                )
                                            };

                                            let chat_name = resolve_display_name(
                                                &chat_jid,
                                                None,
                                                &s.pushnames,
                                                &s.lid_pn_map,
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
                                            if has_media {
                                                s.media_blobs.insert(id.clone(), Arc::new(base.clone()));
                                                if let Some(raw) = extract_media_raw(&base) {
                                                    s.media_params.insert(id.clone(), StoredMediaParams::stored_of(&raw));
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

                                            let entry = s.chats.entry(chat_jid.clone()).or_insert_with(|| ChatContact {
                                                jid: chat_jid.clone(),
                                                name: chat_name,
                                                push_name: Some(sender_name.clone()),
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
                                            });

                                            entry.last_message = Some(msg_item.text.clone());
                                            entry.timestamp = timestamp;
                                            // Only live messages (last 2 minutes) count as unread;
                                            // offline/history backfill must not inflate the badge.
                                            let is_recent = SystemTime::now()
                                                .duration_since(UNIX_EPOCH)
                                                .unwrap_or_default()
                                                .as_secs()
                                                .saturating_sub(timestamp)
                                                < 120;
                                            if !from_me && is_recent {
                                                entry.unread_count += 1;
                                            }

                                            save_disk_cache(&s);
                                            let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::NewMessage(msg_item)));
                                        }
                                    }

                                    E::Receipt(r) => {
                                        let status = match r.r#type {
                                            whatsapp_rust::types::presence::ReceiptType::Read => "read",
                                            _ => "delivered",
                                        };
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
                                        let ev = WaBackendEvent::Typing {
                                            chat_jid: p.source.chat.to_string(),
                                            is_typing,
                                        };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::Presence(p) => {
                                        let is_online = p.status != whatsapp_rust::types::presence::PresenceStatus::Unavailable;
                                        let ev = WaBackendEvent::Presence {
                                            jid: p.from.to_string(),
                                            is_online,
                                        };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::ServerAck(a) => {
                                        // Single tick: server accepted the outgoing message stanza.
                                        if a.class.as_deref() == Some("message") {
                                            let status = if a.error.is_some() { "failed" } else { "sent" };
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
                                        let jid = p.jid.to_string();
                                        let mut s = state_clone.write().await;
                                        if let Some(c) = s.chats.get_mut(&jid) {
                                            c.is_pinned = pinned;
                                        }
                                        save_disk_cache(&s);
                                        let mut list: Vec<ChatContact> = s.chats.values().cloned().collect();
                                        list.sort_by(|a, b| {
                                            if a.is_pinned != b.is_pinned {
                                                return b.is_pinned.cmp(&a.is_pinned);
                                            }
                                            b.timestamp.cmp(&a.timestamp)
                                        });
                                        drop(s);
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
                                    }

                                    E::MarkChatAsReadUpdate(m) => {
                                        let read = m.action.read.unwrap_or(true);
                                        let jid = m.jid.to_string();
                                        let mut s = state_clone.write().await;
                                        if read {
                                            if let Some(c) = s.chats.get_mut(&jid) {
                                                c.unread_count = 0;
                                            }
                                            if let Some(ms) = s.messages.get_mut(&jid) {
                                                for msg in ms.iter_mut() {
                                                    if !msg.from_me {
                                                        msg.status = "read".to_string();
                                                    }
                                                }
                                            }
                                            save_disk_cache(&s);
                                        }
                                    }

                                    E::DeleteMessageForMeUpdate(d) => {
                                        let jid = d.chat_jid.to_string();
                                        let mid = d.message_id.clone();
                                        let mut s = state_clone.write().await;
                                        if let Some(ms) = s.messages.get_mut(&jid) {
                                            mark_message_deleted(ms, &mid);
                                        }
                                        save_disk_cache(&s);
                                        drop(s);
                                    }

                                    E::StarUpdate(st) => {
                                        let starred = st.action.starred.unwrap_or(true);
                                        let jid = st.chat_jid.to_string();
                                        let mid = st.message_id.clone();
                                        let mut s = state_clone.write().await;
                                        if let Some(ms) = s.messages.get_mut(&jid) {
                                            for m in ms.iter_mut() {
                                                if m.id == mid {
                                                    m.starred = starred;
                                                }
                                            }
                                        }
                                        save_disk_cache(&s);
                                        drop(s);
                                        let ev = WaBackendEvent::MessageStarred { chat_jid: jid, msg_id: mid, starred };
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(ev));
                                    }

                                    E::MuteUpdate(m) => {
                                        let muted = m.action.muted.unwrap_or(false);
                                        let jid = m.jid.to_string();
                                        let mut s = state_clone.write().await;
                                        if let Some(c) = s.chats.get_mut(&jid) {
                                            c.muted = muted;
                                        }
                                        save_disk_cache(&s);
                                    }

                                    E::ArchiveUpdate(a) => {
                                        let archived = a.action.archived.unwrap_or(false);
                                        let jid = a.jid.to_string();
                                        let mut s = state_clone.write().await;
                                        if let Some(c) = s.chats.get_mut(&jid) {
                                            c.archived = archived;
                                        }
                                        save_disk_cache(&s);
                                        let mut list: Vec<ChatContact> = s.chats.values().cloned().collect();
                                        list.sort_by(|a, b| {
                                            if a.is_pinned != b.is_pinned {
                                                return b.is_pinned.cmp(&a.is_pinned);
                                            }
                                            b.timestamp.cmp(&a.timestamp)
                                        });
                                        drop(s);
                                        let _ = app_event_proxy.send_event(crate::UserAppEvent::WaEvent(WaBackendEvent::ChatList(list)));
                                    }

                                    _ => {}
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
                        // Keep chats_cache.json: it keeps the UI populated while the fresh
                        // session re-syncs, and is overwritten once HistorySync lands.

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
