use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

fn default_reactions_json() -> String {
    "[]".to_string()
}

/// Returns true when a pushname or display name is empty or contains WhatsApp's
/// masked phone-number bullets (`∙` U+2219 or `•` U+2022, e.g. `+91∙∙∙∙∙∙∙∙78`).
pub fn is_masked_pushname(s: &str) -> bool {
    let trimmed = s.trim();
    trimmed.is_empty() || trimmed.contains('∙') || trimmed.contains('•')
}

/// Returns `None` if `s` is empty or a masked phone pushname (`∙` / `•`).
pub fn sanitize_pushname(s: Option<&str>) -> Option<String> {
    s.map(str::trim)
        .filter(|t| !is_masked_pushname(t))
        .map(str::to_string)
}

fn fallback_name_from_jid(jid: &str) -> String {
    jid.split('@').next().unwrap_or(jid).to_string()
}

/// Reaction entry stored on a message (serialized as JSON in `messages.reactions_json`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DbReaction {
    pub sender: String,
    pub emoji: String,
    pub from_me: bool,
}

/// Persistent representation of a chat row in `chats`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DbChat {
    pub jid: String,
    pub name: String,
    #[serde(default)]
    pub address_book_name: Option<String>,
    #[serde(default)]
    pub push_name: Option<String>,
    #[serde(default)]
    pub avatar_url: Option<String>,
    #[serde(default)]
    pub last_message: Option<String>,
    #[serde(default)]
    pub timestamp: u64,
    #[serde(default)]
    pub unread_count: u32,
    #[serde(default)]
    pub is_pinned: bool,
    #[serde(default)]
    pub is_online: bool,
    #[serde(default)]
    pub is_group: bool,
    #[serde(default)]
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

/// Persistent representation of a message row in `messages`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DbMessage {
    pub id: String,
    pub chat_jid: String,
    pub sender_jid: String,
    pub sender_name: String,
    pub text: String,
    pub timestamp: u64,
    pub from_me: bool,
    pub status: String,
    #[serde(default)]
    pub media_type: Option<String>,
    #[serde(default)]
    pub media_duration: Option<f32>,
    #[serde(default)]
    pub thumbnail_data: Option<String>,
    #[serde(default)]
    pub file_name: Option<String>,
    #[serde(default)]
    pub file_size: Option<u64>,
    #[serde(default)]
    pub media_url: Option<String>,
    #[serde(default)]
    pub starred: bool,
    #[serde(default = "default_reactions_json")]
    pub reactions_json: String,
    #[serde(default)]
    pub quoted_id: Option<String>,
    #[serde(default)]
    pub quoted_sender: Option<String>,
    #[serde(default)]
    pub quoted_text: Option<String>,
    #[serde(default)]
    pub edited: bool,
    #[serde(default)]
    pub revoked: bool,
}

impl DbMessage {
    pub fn parsed_reactions(&self) -> Vec<DbReaction> {
        serde_json::from_str(&self.reactions_json).unwrap_or_default()
    }

    pub fn serialize_reactions(reactions: &[DbReaction]) -> String {
        serde_json::to_string(reactions).unwrap_or_else(|_| "[]".to_string())
    }
}

/// Persistent representation of a contact row in `contacts`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DbContact {
    pub jid: String,
    #[serde(default)]
    pub full_name: Option<String>,
    #[serde(default)]
    pub first_name: Option<String>,
    #[serde(default)]
    pub push_name: Option<String>,
    #[serde(default)]
    pub updated_at: u64,
}

/// Persistent representation of a status/story post in `statuses`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DbStatus {
    pub id: String,
    pub sender_jid: String,
    pub sender_name: String,
    pub text: String,
    #[serde(default)]
    pub thumbnail: Option<String>,
    pub timestamp: u64,
}

/// Persistent representation of a voice/video call record in `calls`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DbCall {
    pub id: String,
    pub chat_jid: String,
    pub caller_jid: String,
    pub caller_name: String,
    #[serde(default)]
    pub is_video: bool,
    #[serde(default)]
    pub direction: String,
    #[serde(default)]
    pub outcome: String,
    #[serde(default)]
    pub duration_secs: u64,
    #[serde(default)]
    pub timestamp: u64,
}

/// One media / link / document item returned by `ChatDb::load_global_media`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DbGlobalMediaItem {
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

/// Paginated global media result with aggregate photo and video counts.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DbGlobalMediaPage {
    pub items: Vec<DbGlobalMediaItem>,
    pub photo_count: usize,
    pub video_count: usize,
}

/// Persistent copy of media CDN download parameters in `media_params`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DbMediaParams {
    pub msg_id: String,
    pub direct_path: String,
    pub media_key_b64: String,
    pub file_sha256_b64: String,
    pub file_enc_sha256_b64: String,
    pub file_length: u64,
    pub media_type: String,
    pub ext: String,
}

/// Summary returned by `migrate_from_json_if_needed`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MigrationStats {
    pub migrated: bool,
    pub chats_imported: usize,
    pub messages_imported: usize,
    pub contacts_imported: usize,
    pub lid_pn_imported: usize,
    pub media_params_imported: usize,
}

/// Summary returned by `merge_chat_jid`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MergeStats {
    pub chat_merged: bool,
    pub moved_messages: usize,
    pub deduplicated_messages: usize,
}

/// Thread-safe handle to `~/.lotus_chat/lotus_chat.db`.
#[derive(Clone)]
pub struct ChatDb {
    conn: Arc<Mutex<Connection>>,
}

// Legacy JSON deserialization structs for one-time migration from `chats_cache.json`.
#[derive(Debug, Deserialize, Default)]
struct LegacySavedChatState {
    #[serde(default)]
    chats: Vec<LegacyChat>,
    #[serde(default)]
    messages: HashMap<String, Vec<LegacyMessage>>,
    #[serde(default)]
    pushnames: HashMap<String, String>,
    #[serde(default)]
    lid_pn_map: HashMap<String, String>,
    #[serde(default)]
    self_jids: Vec<String>,
    #[serde(default)]
    media_params: HashMap<String, LegacyMediaParams>,
}

#[derive(Debug, Deserialize)]
struct LegacyChat {
    jid: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    address_book_name: Option<String>,
    #[serde(default)]
    push_name: Option<String>,
    #[serde(default)]
    avatar_url: Option<String>,
    #[serde(default)]
    last_message: Option<String>,
    #[serde(default)]
    timestamp: u64,
    #[serde(default)]
    unread_count: u32,
    #[serde(default)]
    is_pinned: bool,
    #[serde(default)]
    is_online: bool,
    #[serde(default)]
    is_group: bool,
    #[serde(default)]
    is_channel: bool,
    #[serde(default)]
    archived: bool,
    #[serde(default)]
    muted: bool,
    #[serde(default)]
    is_self: bool,
    #[serde(default)]
    group_meta_failed: bool,
    #[serde(default)]
    parent_group_jid: Option<String>,
    #[serde(default)]
    is_parent_group: bool,
    #[serde(default)]
    is_announcement_group: bool,
}

#[derive(Debug, Deserialize)]
struct LegacyMessage {
    id: String,
    chat_jid: String,
    #[serde(default)]
    sender_jid: String,
    #[serde(default)]
    sender_name: String,
    #[serde(default)]
    text: String,
    #[serde(default)]
    timestamp: u64,
    #[serde(default)]
    from_me: bool,
    #[serde(default)]
    status: String,
    #[serde(default)]
    media_type: Option<String>,
    #[serde(default)]
    media_duration: Option<f32>,
    #[serde(default)]
    thumbnail_data: Option<String>,
    #[serde(default)]
    file_name: Option<String>,
    #[serde(default)]
    file_size: Option<u64>,
    #[serde(default)]
    media_url: Option<String>,
    #[serde(default)]
    reactions: Vec<DbReaction>,
    #[serde(default)]
    starred: bool,
    #[serde(default)]
    quoted_id: Option<String>,
    #[serde(default)]
    quoted_sender: Option<String>,
    #[serde(default)]
    quoted_text: Option<String>,
    #[serde(default)]
    edited: bool,
    #[serde(default)]
    revoked: bool,
}

#[derive(Debug, Deserialize)]
struct LegacyMediaParams {
    direct_path: String,
    media_key_b64: String,
    file_sha256_b64: String,
    file_enc_sha256_b64: String,
    file_length: u64,
    media_type: String,
    #[serde(default)]
    ext: String,
}

fn db_err<E: std::fmt::Display>(err: E) -> String {
    err.to_string()
}

pub fn default_session_dir() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".lotus_chat")
}

impl ChatDb {
    /// Open (or create) the SQLite database at `db_path`, configure WAL, and initialize schema.
    pub fn open<P: AsRef<Path>>(db_path: P) -> Result<Self, String> {
        let path = db_path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(db_err)?;
            }
        }
        let conn = Connection::open(path).map_err(db_err)?;
        configure_connection(&conn, true)?;
        init_schema(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Open an isolated in-memory database (primarily for tests).
    pub fn open_in_memory() -> Result<Self, String> {
        let conn = Connection::open_in_memory().map_err(db_err)?;
        configure_connection(&conn, false)?;
        init_schema(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Open `~/.lotus_chat/lotus_chat.db` and run one-time migration from `chats_cache.json` if needed.
    pub fn open_default() -> Result<(Self, MigrationStats), String> {
        let dir = default_session_dir();
        let db_path = dir.join("lotus_chat.db");
        let json_path = dir.join("chats_cache.json");
        let db = Self::open(&db_path)?;
        let stats = db.migrate_from_json_if_needed(&json_path)?;
        Ok((db, stats))
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Connection>, String> {
        self.conn
            .lock()
            .map_err(|_| "ChatDb mutex poisoned".to_string())
    }

    /// One-time migration from `chats_cache.json`.
    /// Runs ONLY when `json_path` exists and `chats` currently has 0 rows.
    /// Renames `chats_cache.json` -> `chats_cache.json.migrated` ONLY after the SQLite transaction commits cleanly.
    pub fn migrate_from_json_if_needed<P: AsRef<Path>>(
        &self,
        json_path: P,
    ) -> Result<MigrationStats, String> {
        let json_path = json_path.as_ref();
        if !json_path.exists() {
            return Ok(MigrationStats::default());
        }

        let mut conn = self.lock()?;
        let existing_chats: i64 = conn
            .query_row("SELECT COUNT(*) FROM chats", [], |r| r.get(0))
            .map_err(db_err)?;
        if existing_chats > 0 {
            return Ok(MigrationStats::default());
        }

        let raw = std::fs::read_to_string(json_path).map_err(db_err)?;
        let parsed: LegacySavedChatState = serde_json::from_str(&raw).map_err(db_err)?;

        let self_raw_set: HashSet<String> = parsed
            .self_jids
            .iter()
            .map(|j| j.split('@').next().unwrap_or(j).to_string())
            .filter(|s| !s.is_empty())
            .collect();

        let tx = conn.transaction().map_err(db_err)?;
        let mut stats = MigrationStats {
            migrated: true,
            ..Default::default()
        };

        for c in &parsed.chats {
            if c.jid == "status@broadcast" || c.jid.ends_with("@broadcast") {
                continue;
            }
            let raw_jid = c.jid.split('@').next().unwrap_or(&c.jid);
            let is_self = c.is_self || (!raw_jid.is_empty() && self_raw_set.contains(raw_jid));
            let push_name = sanitize_pushname(c.push_name.as_deref()).or_else(|| {
                parsed
                    .pushnames
                    .get(&c.jid)
                    .or_else(|| parsed.pushnames.get(raw_jid))
                    .and_then(|s| sanitize_pushname(Some(s)))
            });
            let clean_name = if is_masked_pushname(&c.name) {
                sanitize_pushname(c.address_book_name.as_deref())
                    .or_else(|| push_name.clone())
                    .unwrap_or_else(|| fallback_name_from_jid(&c.jid))
            } else {
                c.name.clone()
            };
            let chat = DbChat {
                jid: c.jid.clone(),
                name: clean_name,
                address_book_name: c.address_book_name.clone(),
                push_name,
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
                is_self,
                group_meta_failed: c.group_meta_failed,
                parent_group_jid: c.parent_group_jid.clone(),
                is_parent_group: c.is_parent_group,
                is_announcement_group: c.is_announcement_group,
            };
            upsert_chat_tx(&tx, &chat)?;
            stats.chats_imported += 1;
        }

        for (map_chat_jid, msgs) in &parsed.messages {
            for m in msgs {
                let effective_chat = if m.chat_jid.is_empty() {
                    map_chat_jid.clone()
                } else {
                    m.chat_jid.clone()
                };
                if effective_chat == "status@broadcast" || effective_chat.ends_with("@broadcast") {
                    continue;
                }
                let reactions_json = DbMessage::serialize_reactions(&m.reactions);
                let clean_sender_name = if is_masked_pushname(&m.sender_name) {
                    if m.sender_jid.is_empty() {
                        fallback_name_from_jid(&effective_chat)
                    } else {
                        fallback_name_from_jid(&m.sender_jid)
                    }
                } else {
                    m.sender_name.clone()
                };
                let msg = DbMessage {
                    id: m.id.clone(),
                    chat_jid: effective_chat,
                    sender_jid: m.sender_jid.clone(),
                    sender_name: clean_sender_name,
                    text: m.text.clone(),
                    timestamp: m.timestamp,
                    from_me: m.from_me,
                    status: if m.status.is_empty() {
                        "sent".to_string()
                    } else {
                        m.status.clone()
                    },
                    media_type: m.media_type.clone(),
                    media_duration: m.media_duration,
                    thumbnail_data: m.thumbnail_data.clone(),
                    file_name: m.file_name.clone(),
                    file_size: m.file_size,
                    media_url: m.media_url.clone(),
                    starred: m.starred,
                    reactions_json,
                    quoted_id: m.quoted_id.clone(),
                    quoted_sender: m.quoted_sender.clone(),
                    quoted_text: m.quoted_text.clone(),
                    edited: m.edited,
                    revoked: m.revoked,
                };
                upsert_message_tx(&tx, &msg)?;
                stats.messages_imported += 1;
            }
        }

        let qualified_prefixes: HashSet<&str> = parsed
            .pushnames
            .keys()
            .filter_map(|k| k.split_once('@').map(|(raw, _)| raw))
            .collect();

        for (jid, pname) in &parsed.pushnames {
            let Some(clean_pname) = sanitize_pushname(Some(pname)) else {
                continue;
            };
            if jid.is_empty() {
                continue;
            }
            if !jid.contains('@') && qualified_prefixes.contains(jid.as_str()) {
                continue;
            }
            let contact = DbContact {
                jid: jid.clone(),
                full_name: None,
                first_name: None,
                push_name: Some(clean_pname),
                updated_at: 0,
            };
            upsert_contact_tx(&tx, &contact)?;
            stats.contacts_imported += 1;
        }

        for (lid, pn) in &parsed.lid_pn_map {
            if lid.is_empty() || pn.is_empty() {
                continue;
            }
            upsert_lid_pn_tx(&tx, lid, pn)?;
            stats.lid_pn_imported += 1;
        }

        for (msg_id, mp) in &parsed.media_params {
            let entry = DbMediaParams {
                msg_id: msg_id.clone(),
                direct_path: mp.direct_path.clone(),
                media_key_b64: mp.media_key_b64.clone(),
                file_sha256_b64: mp.file_sha256_b64.clone(),
                file_enc_sha256_b64: mp.file_enc_sha256_b64.clone(),
                file_length: mp.file_length,
                media_type: mp.media_type.clone(),
                ext: mp.ext.clone(),
            };
            upsert_media_params_tx(&tx, &entry)?;
            stats.media_params_imported += 1;
        }

        if !parsed.self_jids.is_empty() {
            let self_json = serde_json::to_string(&parsed.self_jids).map_err(db_err)?;
            tx.execute(
                "INSERT INTO kv_meta (key, value) VALUES ('self_jids', ?1)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![self_json],
            )
            .map_err(db_err)?;
        }

        tx.commit().map_err(db_err)?;

        // Rename ONLY after the SQLite transaction commits cleanly.
        let file_name = json_path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| "chats_cache.json".to_string());
        let migrated_path = json_path.with_file_name(format!("{}.migrated", file_name));
        std::fs::rename(json_path, migrated_path).map_err(db_err)?;

        Ok(stats)
    }

    // -------------------------------------------------------------------------
    // Chats CRUD
    // -------------------------------------------------------------------------

    pub fn upsert_chat(&self, chat: &DbChat) -> Result<(), String> {
        let mut conn = self.lock()?;
        let tx = conn.transaction().map_err(db_err)?;
        upsert_chat_tx(&tx, chat)?;
        tx.commit().map_err(db_err)
    }

    pub fn upsert_chats(&self, chats: &[DbChat]) -> Result<(), String> {
        if chats.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction().map_err(db_err)?;
        for c in chats {
            upsert_chat_tx(&tx, c)?;
        }
        tx.commit().map_err(db_err)
    }

    pub fn get_chat(&self, jid: &str) -> Result<Option<DbChat>, String> {
        let conn = self.lock()?;
        conn.query_row(
            "SELECT jid, name, address_book_name, push_name, avatar_url, last_message,
                    timestamp, unread_count, is_pinned, is_online, is_group, is_channel,
                    archived, muted, is_self, group_meta_failed,
                    parent_group_jid, is_parent_group, is_announcement_group
             FROM chats WHERE jid = ?1",
            params![jid],
            row_to_chat,
        )
        .optional()
        .map_err(db_err)
    }

    pub fn load_chats(&self) -> Result<Vec<DbChat>, String> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare_cached(
                "SELECT jid, name, address_book_name, push_name, avatar_url, last_message,
                        timestamp, unread_count, is_pinned, is_online, is_group, is_channel,
                        archived, muted, is_self, group_meta_failed,
                        parent_group_jid, is_parent_group, is_announcement_group
                 FROM chats
                 ORDER BY is_pinned DESC, timestamp DESC",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map([], row_to_chat)
            .map_err(db_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(db_err)
    }

    pub fn delete_chat(&self, jid: &str) -> Result<(), String> {
        let mut conn = self.lock()?;
        let tx = conn.transaction().map_err(db_err)?;
        tx.execute("DELETE FROM messages WHERE chat_jid = ?1", params![jid])
            .map_err(db_err)?;
        tx.execute("DELETE FROM chats WHERE jid = ?1", params![jid])
            .map_err(db_err)?;
        tx.commit().map_err(db_err)
    }

    pub fn clear_chat_messages(&self, jid: &str) -> Result<(), String> {
        let mut conn = self.lock()?;
        let tx = conn.transaction().map_err(db_err)?;
        tx.execute("DELETE FROM messages WHERE chat_jid = ?1", params![jid])
            .map_err(db_err)?;
        tx.execute(
            "UPDATE chats SET last_message = NULL, unread_count = 0 WHERE jid = ?1",
            params![jid],
        )
        .map_err(db_err)?;
        tx.commit().map_err(db_err)
    }

    pub fn update_chat_unread(&self, jid: &str, unread_count: u32) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE chats SET unread_count = ?2 WHERE jid = ?1",
            params![jid, unread_count as i64],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_chat_pinned(&self, jid: &str, is_pinned: bool) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE chats SET is_pinned = ?2 WHERE jid = ?1",
            params![jid, is_pinned as i64],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_chat_archived(&self, jid: &str, archived: bool) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE chats SET archived = ?2 WHERE jid = ?1",
            params![jid, archived as i64],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_chat_muted(&self, jid: &str, muted: bool) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE chats SET muted = ?2 WHERE jid = ?1",
            params![jid, muted as i64],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_chat_online(&self, jid: &str, is_online: bool) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE chats SET is_online = ?2 WHERE jid = ?1",
            params![jid, is_online as i64],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_chat_avatar(&self, jid: &str, avatar_url: Option<&str>) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE chats SET avatar_url = ?2 WHERE jid = ?1",
            params![jid, avatar_url],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_chat_group_meta_failed(&self, jid: &str, failed: bool) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE chats SET group_meta_failed = ?2 WHERE jid = ?1",
            params![jid, failed as i64],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_chat_name_fields(
        &self,
        jid: &str,
        name: &str,
        address_book_name: Option<&str>,
        push_name: Option<&str>,
    ) -> Result<(), String> {
        let conn = self.lock()?;
        let clean_push = sanitize_pushname(push_name);
        let clean_name = if is_masked_pushname(name) {
            sanitize_pushname(address_book_name)
                .or_else(|| clean_push.clone())
                .unwrap_or_else(|| fallback_name_from_jid(jid))
        } else {
            name.to_string()
        };
        conn.execute(
            "UPDATE chats
             SET name = ?2,
                 address_book_name = COALESCE(?3, address_book_name),
                 push_name = COALESCE(?4, push_name)
             WHERE jid = ?1",
            params![jid, clean_name, address_book_name, clean_push],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_chat_community(
        &self,
        jid: &str,
        parent_group_jid: Option<&str>,
        is_parent_group: bool,
        is_announcement_group: bool,
    ) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE chats
             SET parent_group_jid = ?2,
                 is_parent_group = ?3,
                 is_announcement_group = ?4
             WHERE jid = ?1",
            params![
                jid,
                parent_group_jid,
                is_parent_group as i64,
                is_announcement_group as i64
            ],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_chat_last_message(
        &self,
        jid: &str,
        last_message: Option<&str>,
        timestamp: u64,
    ) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE chats
             SET last_message = COALESCE(?2, last_message),
                 timestamp = MAX(timestamp, ?3)
             WHERE jid = ?1",
            params![jid, last_message, timestamp as i64],
        )
        .map_err(db_err)?;
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Messages CRUD
    // -------------------------------------------------------------------------

    pub fn upsert_message(&self, msg: &DbMessage) -> Result<(), String> {
        let mut conn = self.lock()?;
        let tx = conn.transaction().map_err(db_err)?;
        upsert_message_tx(&tx, msg)?;
        tx.commit().map_err(db_err)
    }

    pub fn upsert_messages(&self, msgs: &[DbMessage]) -> Result<(), String> {
        if msgs.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction().map_err(db_err)?;
        for m in msgs {
            upsert_message_tx(&tx, m)?;
        }
        tx.commit().map_err(db_err)
    }

    /// Load up to `limit` messages for `chat_jid` starting `offset` from the newest message,
    /// returned in chronological ascending order (`timestamp ASC`).
    pub fn load_messages(
        &self,
        chat_jid: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<DbMessage>, String> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare_cached(
                "SELECT id, chat_jid, sender_jid, sender_name, text, timestamp, from_me, status,
                        media_type, media_duration, thumbnail_data, file_name, file_size,
                        media_url, starred, reactions_json, quoted_id, quoted_sender, quoted_text,
                        edited, revoked
                 FROM (
                     SELECT rowid AS _rid, id, chat_jid, sender_jid, sender_name, text, timestamp,
                            from_me, status, media_type, media_duration, thumbnail_data, file_name,
                            file_size, media_url, starred, reactions_json, quoted_id, quoted_sender,
                            quoted_text, edited, revoked
                     FROM messages
                     WHERE chat_jid = ?1
                     ORDER BY timestamp DESC, rowid DESC
                     LIMIT ?2 OFFSET ?3
                 )
                 ORDER BY timestamp ASC, _rid ASC",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map(params![chat_jid, limit as i64, offset as i64], row_to_message)
            .map_err(db_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(db_err)
    }

    /// Load all messages grouped by `chat_jid` in chronological order.
    pub fn load_all_messages(&self) -> Result<HashMap<String, Vec<DbMessage>>, String> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare_cached(
                "SELECT id, chat_jid, sender_jid, sender_name, text, timestamp, from_me, status,
                        media_type, media_duration, thumbnail_data, file_name, file_size,
                        media_url, starred, reactions_json, quoted_id, quoted_sender, quoted_text,
                        edited, revoked
                 FROM messages
                 ORDER BY chat_jid ASC, timestamp ASC, rowid ASC",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map([], row_to_message)
            .map_err(db_err)?;
        let mut grouped: HashMap<String, Vec<DbMessage>> = HashMap::new();
        for r in rows {
            let msg = r.map_err(db_err)?;
            grouped.entry(msg.chat_jid.clone()).or_default().push(msg);
        }
        Ok(grouped)
    }

    pub fn load_starred(&self) -> Result<Vec<DbMessage>, String> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare_cached(
                "SELECT id, chat_jid, sender_jid, sender_name, text, timestamp, from_me, status,
                        media_type, media_duration, thumbnail_data, file_name, file_size,
                        media_url, starred, reactions_json, quoted_id, quoted_sender, quoted_text,
                        edited, revoked
                 FROM messages
                 WHERE starred = 1
                 ORDER BY timestamp DESC",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map([], row_to_message)
            .map_err(db_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(db_err)
    }

    /// Load global media items (`"media"`, `"photos"`, `"videos"`, `"links"`, `"docs"`) across
    /// all non-revoked messages, along with total `photo_count` and `video_count`.
    pub fn load_global_media(
        &self,
        kind: &str,
        limit: usize,
    ) -> Result<DbGlobalMediaPage, String> {
        let conn = self.lock()?;
        let (photo_count, video_count): (usize, usize) = conn
            .query_row(
                "SELECT
                    COALESCE(SUM(CASE WHEN media_type = 'image' THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN media_type IN ('video', 'ptv', 'gif') THEN 1 ELSE 0 END), 0)
                 FROM messages
                 WHERE revoked = 0",
                [],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?.max(0) as usize,
                        r.get::<_, i64>(1)?.max(0) as usize,
                    ))
                },
            )
            .map_err(db_err)?;

        if limit == 0 {
            return Ok(DbGlobalMediaPage {
                items: Vec::new(),
                photo_count,
                video_count,
            });
        }

        let normalized_kind = kind.trim().to_ascii_lowercase();
        let filter_sql = match normalized_kind.as_str() {
            "photos" | "images" => "m.revoked = 0 AND m.media_type = 'image'",
            "videos" => "m.revoked = 0 AND m.media_type IN ('video', 'ptv', 'gif')",
            "links" => {
                "m.revoked = 0 AND (LOWER(m.text) LIKE '%http://%' OR LOWER(m.text) LIKE '%https://%' OR LOWER(m.text) LIKE '%www.%')"
            }
            "docs" | "documents" => {
                "m.revoked = 0 AND (m.media_type = 'document' OR (m.media_type IS NULL AND m.file_name IS NOT NULL AND m.file_name != ''))"
            }
            _ => "m.revoked = 0 AND m.media_type IN ('image', 'video', 'ptv', 'gif')",
        };

        let sql = format!(
            "SELECT m.id, m.chat_jid,
                    COALESCE(NULLIF(c.name, ''), m.chat_jid) AS chat_name,
                    m.sender_name, m.text, m.timestamp, m.media_type, m.media_url,
                    m.thumbnail_data, m.file_name, m.file_size
             FROM messages m
             LEFT JOIN chats c ON c.jid = m.chat_jid
             WHERE {}
             ORDER BY m.timestamp DESC, m.rowid DESC
             LIMIT ?1",
            filter_sql
        );
        let mut stmt = conn.prepare(&sql).map_err(db_err)?;
        let rows = stmt
            .query_map(params![limit as i64], |r| {
                Ok(DbGlobalMediaItem {
                    id: r.get(0)?,
                    chat_jid: r.get(1)?,
                    chat_name: r.get(2)?,
                    sender_name: r.get(3)?,
                    text: r.get(4)?,
                    timestamp: r.get::<_, i64>(5)?.max(0) as u64,
                    media_type: r.get(6)?,
                    media_url: r.get(7)?,
                    thumbnail_data: r.get(8)?,
                    file_name: r.get(9)?,
                    file_size: r.get::<_, Option<i64>>(10)?.map(|v| v.max(0) as u64),
                })
            })
            .map_err(db_err)?;
        let items = rows.collect::<Result<Vec<_>, _>>().map_err(db_err)?;

        Ok(DbGlobalMediaPage {
            items,
            photo_count,
            video_count,
        })
    }

    pub fn update_message_status(&self, id: &str, status: &str) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE messages SET status = ?2 WHERE id = ?1",
            params![id, status],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_message_status_in_chat(
        &self,
        chat_jid: &str,
        id: &str,
        status: &str,
    ) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE messages SET status = ?3 WHERE chat_jid = ?1 AND id = ?2",
            params![chat_jid, id, status],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_message_media_url(
        &self,
        chat_jid: &str,
        id: &str,
        media_url: &str,
    ) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE messages SET media_url = ?3 WHERE chat_jid = ?1 AND id = ?2",
            params![chat_jid, id, media_url],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_message_starred(
        &self,
        chat_jid: &str,
        id: &str,
        starred: bool,
    ) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE messages SET starred = ?3 WHERE chat_jid = ?1 AND id = ?2",
            params![chat_jid, id, starred as i64],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_message_reactions(
        &self,
        chat_jid: &str,
        id: &str,
        reactions_json: &str,
    ) -> Result<(), String> {
        let conn = self.lock()?;
        let normalized = if reactions_json.trim().is_empty() {
            "[]"
        } else {
            reactions_json
        };
        conn.execute(
            "UPDATE messages SET reactions_json = ?3 WHERE chat_jid = ?1 AND id = ?2",
            params![chat_jid, id, normalized],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_message_edited(
        &self,
        chat_jid: &str,
        id: &str,
        new_text: &str,
    ) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE messages SET text = ?3, edited = 1 WHERE chat_jid = ?1 AND id = ?2",
            params![chat_jid, id, new_text],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn update_message_revoked(&self, chat_jid: &str, id: &str) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE messages
             SET text = 'This message was deleted',
                 revoked = 1,
                 media_type = NULL,
                 media_url = NULL,
                 thumbnail_data = NULL,
                 file_name = NULL
             WHERE chat_jid = ?1 AND id = ?2",
            params![chat_jid, id],
        )
        .map_err(db_err)?;
        Ok(())
    }

    /// Full-text search across `messages_fts` (`sender_name`, `text`, `file_name`), falling back
    /// to `LIKE` for punctuation or mid-word substrings. Returns up to 100 newest matches.
    pub fn search_messages(&self, query: &str) -> Result<Vec<DbMessage>, String> {
        self.search_messages_limit(query, 100)
    }

    pub fn search_messages_limit(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<Vec<DbMessage>, String> {
        let trimmed = query.trim();
        if trimmed.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }

        let conn = self.lock()?;

        if let Some(fts_expr) = build_fts5_query(trimmed) {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT m.id, m.chat_jid, m.sender_jid, m.sender_name, m.text, m.timestamp,
                            m.from_me, m.status, m.media_type, m.media_duration, m.thumbnail_data,
                            m.file_name, m.file_size, m.media_url, m.starred, m.reactions_json,
                            m.quoted_id, m.quoted_sender, m.quoted_text, m.edited, m.revoked
                     FROM messages_fts f
                     JOIN messages m ON m.rowid = f.rowid
                     WHERE messages_fts MATCH ?1
                     ORDER BY m.timestamp DESC
                     LIMIT ?2",
                )
                .map_err(db_err)?;
            let rows = stmt
                .query_map(params![fts_expr, limit as i64], row_to_message)
                .map_err(db_err)?;
            let results = rows.collect::<Result<Vec<_>, _>>().map_err(db_err)?;
            if !results.is_empty() {
                return Ok(results);
            }
        }

        // Fallback for mid-word substrings or punctuation-only queries.
        let escaped = escape_like(trimmed);
        let pattern = format!("%{}%", escaped);
        let mut stmt = conn
            .prepare_cached(
                "SELECT id, chat_jid, sender_jid, sender_name, text, timestamp, from_me, status,
                        media_type, media_duration, thumbnail_data, file_name, file_size,
                        media_url, starred, reactions_json, quoted_id, quoted_sender, quoted_text,
                        edited, revoked
                 FROM messages
                 WHERE text LIKE ?1 ESCAPE '\\'
                    OR sender_name LIKE ?1 ESCAPE '\\'
                    OR COALESCE(file_name, '') LIKE ?1 ESCAPE '\\'
                 ORDER BY timestamp DESC
                 LIMIT ?2",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map(params![pattern, limit as i64], row_to_message)
            .map_err(db_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(db_err)
    }

    // -------------------------------------------------------------------------
    // Contacts CRUD
    // -------------------------------------------------------------------------

    pub fn upsert_contact(&self, contact: &DbContact) -> Result<(), String> {
        let mut conn = self.lock()?;
        let tx = conn.transaction().map_err(db_err)?;
        upsert_contact_tx(&tx, contact)?;
        tx.commit().map_err(db_err)
    }

    pub fn upsert_contacts(&self, contacts: &[DbContact]) -> Result<(), String> {
        if contacts.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction().map_err(db_err)?;
        for c in contacts {
            upsert_contact_tx(&tx, c)?;
        }
        tx.commit().map_err(db_err)
    }

    pub fn get_contact(&self, jid: &str) -> Result<Option<DbContact>, String> {
        let conn = self.lock()?;
        conn.query_row(
            "SELECT jid, full_name, first_name, push_name, updated_at
             FROM contacts WHERE jid = ?1",
            params![jid],
            row_to_contact,
        )
        .optional()
        .map_err(db_err)
    }

    pub fn load_contacts(&self) -> Result<Vec<DbContact>, String> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare_cached(
                "SELECT jid, full_name, first_name, push_name, updated_at
                 FROM contacts
                 ORDER BY COALESCE(full_name, first_name, push_name, jid) COLLATE NOCASE ASC",
            )
            .map_err(db_err)?;
        let rows = stmt.query_map([], row_to_contact).map_err(db_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(db_err)
    }

    // -------------------------------------------------------------------------
    // LID <-> PN Mapping & Chat Merge
    // -------------------------------------------------------------------------

    pub fn upsert_lid_pn(&self, lid: &str, pn: &str) -> Result<(), String> {
        let mut conn = self.lock()?;
        let tx = conn.transaction().map_err(db_err)?;
        upsert_lid_pn_tx(&tx, lid, pn)?;
        tx.commit().map_err(db_err)
    }

    pub fn upsert_lid_pns(&self, entries: &[(String, String)]) -> Result<(), String> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction().map_err(db_err)?;
        for (lid, pn) in entries {
            if !lid.is_empty() && !pn.is_empty() {
                upsert_lid_pn_tx(&tx, lid, pn)?;
            }
        }
        tx.commit().map_err(db_err)
    }

    pub fn load_lid_pn_map(&self) -> Result<HashMap<String, String>, String> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare_cached("SELECT lid, pn FROM lid_pn_map")
            .map_err(db_err)?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(db_err)?;
        let mut map = HashMap::new();
        for row in rows {
            let (lid, pn) = row.map_err(db_err)?;
            map.insert(lid, pn);
        }
        Ok(map)
    }

    pub fn resolve_pn(&self, jid: &str) -> Result<Option<String>, String> {
        let conn = self.lock()?;
        conn.query_row(
            "SELECT pn FROM lid_pn_map WHERE lid = ?1",
            params![jid],
            |r| r.get(0),
        )
        .optional()
        .map_err(db_err)
    }

    /// Atomically merge a split `@lid` chat and its messages into the canonical `to_pn` JID.
    /// Deduplicates messages sharing the same `id` while preserving `starred`, `media_url`,
    /// `edited`, and `revoked` flags, and records the `(from_lid, to_pn)` mapping.
    pub fn merge_chat_jid(&self, from_lid: &str, to_pn: &str) -> Result<MergeStats, String> {
        if from_lid.is_empty() || to_pn.is_empty() || from_lid == to_pn {
            return Ok(MergeStats::default());
        }

        let mut conn = self.lock()?;
        let tx = conn.transaction().map_err(db_err)?;
        let mut stats = MergeStats::default();

        let from_chat = get_chat_tx(&tx, from_lid)?;
        let to_chat = get_chat_tx(&tx, to_pn)?;

        match (from_chat, to_chat) {
            (Some(fc), Some(tc)) => {
                let merged = merge_two_chats(fc, tc);
                tx.execute("DELETE FROM chats WHERE jid = ?1", params![from_lid])
                    .map_err(db_err)?;
                upsert_chat_tx(&tx, &merged)?;
                stats.chat_merged = true;
            }
            (Some(mut fc), None) => {
                fc.jid = to_pn.to_string();
                tx.execute("DELETE FROM chats WHERE jid = ?1", params![from_lid])
                    .map_err(db_err)?;
                upsert_chat_tx(&tx, &fc)?;
                stats.chat_merged = true;
            }
            (None, _) => {}
        }

        // Move non-conflicting messages from `from_lid` to `to_pn`.
        let moved = tx
            .execute(
                "UPDATE OR IGNORE messages SET chat_jid = ?2 WHERE chat_jid = ?1",
                params![from_lid, to_pn],
            )
            .map_err(db_err)?;
        stats.moved_messages = moved;

        // Preserve local flags/urls/reactions on any conflicting `(id, to_pn)` rows before removing leftovers.
        tx.execute(
            "UPDATE messages
             SET starred = MAX(
                     starred,
                     COALESCE((SELECT l.starred FROM messages l WHERE l.id = messages.id AND l.chat_jid = ?1), 0)
                 ),
                 media_url = COALESCE(
                     NULLIF(media_url, ''),
                     (SELECT l.media_url FROM messages l WHERE l.id = messages.id AND l.chat_jid = ?1)
                 ),
                 reactions_json = CASE
                     WHEN reactions_json = '' OR reactions_json = '[]' THEN COALESCE(
                         NULLIF((SELECT l.reactions_json FROM messages l WHERE l.id = messages.id AND l.chat_jid = ?1), ''),
                         '[]'
                     )
                     ELSE reactions_json
                 END,
                 edited = MAX(
                     edited,
                     COALESCE((SELECT l.edited FROM messages l WHERE l.id = messages.id AND l.chat_jid = ?1), 0)
                 ),
                 revoked = MAX(
                     revoked,
                     COALESCE((SELECT l.revoked FROM messages l WHERE l.id = messages.id AND l.chat_jid = ?1), 0)
                 )
             WHERE chat_jid = ?2
               AND EXISTS (SELECT 1 FROM messages l WHERE l.id = messages.id AND l.chat_jid = ?1)",
            params![from_lid, to_pn],
        )
        .map_err(db_err)?;

        let deduped = tx
            .execute("DELETE FROM messages WHERE chat_jid = ?1", params![from_lid])
            .map_err(db_err)?;
        stats.deduplicated_messages = deduped;

        // Canonicalize sender_jid references and call records.
        tx.execute(
            "UPDATE messages SET sender_jid = ?2 WHERE sender_jid = ?1",
            params![from_lid, to_pn],
        )
        .map_err(db_err)?;
        tx.execute(
            "UPDATE calls SET chat_jid = ?2 WHERE chat_jid = ?1",
            params![from_lid, to_pn],
        )
        .map_err(db_err)?;
        tx.execute(
            "UPDATE calls SET caller_jid = ?2 WHERE caller_jid = ?1",
            params![from_lid, to_pn],
        )
        .map_err(db_err)?;

        upsert_lid_pn_tx(&tx, from_lid, to_pn)?;

        tx.commit().map_err(db_err)?;
        Ok(stats)
    }

    // -------------------------------------------------------------------------
    // Calls CRUD
    // -------------------------------------------------------------------------

    pub fn upsert_call(&self, call: &DbCall) -> Result<(), String> {
        let mut conn = self.lock()?;
        let tx = conn.transaction().map_err(db_err)?;
        upsert_call_tx(&tx, call)?;
        tx.commit().map_err(db_err)
    }

    pub fn upsert_calls(&self, calls: &[DbCall]) -> Result<(), String> {
        if calls.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction().map_err(db_err)?;
        for c in calls {
            upsert_call_tx(&tx, c)?;
        }
        tx.commit().map_err(db_err)
    }

    pub fn load_calls(&self, limit: usize) -> Result<Vec<DbCall>, String> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare_cached(
                "SELECT id, chat_jid, caller_jid, caller_name, is_video, direction,
                        outcome, duration_secs, timestamp
                 FROM calls
                 ORDER BY timestamp DESC, rowid DESC
                 LIMIT ?1",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map(params![limit as i64], |r| {
                Ok(DbCall {
                    id: r.get(0)?,
                    chat_jid: r.get(1)?,
                    caller_jid: r.get(2)?,
                    caller_name: r.get(3)?,
                    is_video: r.get::<_, i64>(4)? != 0,
                    direction: r.get(5)?,
                    outcome: r.get(6)?,
                    duration_secs: r.get::<_, i64>(7)?.max(0) as u64,
                    timestamp: r.get::<_, i64>(8)?.max(0) as u64,
                })
            })
            .map_err(db_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(db_err)
    }

    // -------------------------------------------------------------------------
    // Statuses CRUD
    // -------------------------------------------------------------------------

    pub fn upsert_status(&self, status: &DbStatus) -> Result<(), String> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO statuses (id, sender_jid, sender_name, text, thumbnail, timestamp)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(id) DO UPDATE SET
                 sender_jid = excluded.sender_jid,
                 sender_name = CASE WHEN excluded.sender_name != '' THEN excluded.sender_name ELSE statuses.sender_name END,
                 text = excluded.text,
                 thumbnail = COALESCE(excluded.thumbnail, statuses.thumbnail),
                 timestamp = MAX(statuses.timestamp, excluded.timestamp)",
            params![
                status.id,
                status.sender_jid,
                status.sender_name,
                status.text,
                status.thumbnail,
                status.timestamp as i64
            ],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn load_statuses(&self) -> Result<Vec<DbStatus>, String> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare_cached(
                "SELECT id, sender_jid, sender_name, text, thumbnail, timestamp
                 FROM statuses
                 ORDER BY timestamp DESC",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map([], |r| {
                Ok(DbStatus {
                    id: r.get(0)?,
                    sender_jid: r.get(1)?,
                    sender_name: r.get(2)?,
                    text: r.get(3)?,
                    thumbnail: r.get(4)?,
                    timestamp: r.get::<_, i64>(5)?.max(0) as u64,
                })
            })
            .map_err(db_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(db_err)
    }

    // -------------------------------------------------------------------------
    // Media Params & Self-JIDs Metadata
    // -------------------------------------------------------------------------

    pub fn upsert_media_params(&self, mp: &DbMediaParams) -> Result<(), String> {
        let mut conn = self.lock()?;
        let tx = conn.transaction().map_err(db_err)?;
        upsert_media_params_tx(&tx, mp)?;
        tx.commit().map_err(db_err)
    }

    pub fn load_media_params(&self) -> Result<HashMap<String, DbMediaParams>, String> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare_cached(
                "SELECT msg_id, direct_path, media_key_b64, file_sha256_b64,
                        file_enc_sha256_b64, file_length, media_type, ext
                 FROM media_params",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map([], |r| {
                Ok(DbMediaParams {
                    msg_id: r.get(0)?,
                    direct_path: r.get(1)?,
                    media_key_b64: r.get(2)?,
                    file_sha256_b64: r.get(3)?,
                    file_enc_sha256_b64: r.get(4)?,
                    file_length: r.get::<_, i64>(5)?.max(0) as u64,
                    media_type: r.get(6)?,
                    ext: r.get(7)?,
                })
            })
            .map_err(db_err)?;
        let mut out = HashMap::new();
        for r in rows {
            let item = r.map_err(db_err)?;
            out.insert(item.msg_id.clone(), item);
        }
        Ok(out)
    }

    pub fn set_self_jids(&self, jids: &[String]) -> Result<(), String> {
        let conn = self.lock()?;
        let json = serde_json::to_string(jids).map_err(db_err)?;
        conn.execute(
            "INSERT INTO kv_meta (key, value) VALUES ('self_jids', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![json],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn load_self_jids(&self) -> Result<Vec<String>, String> {
        let conn = self.lock()?;
        let val: Option<String> = conn
            .query_row(
                "SELECT value FROM kv_meta WHERE key = 'self_jids'",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(db_err)?;
        match val {
            Some(json) => Ok(serde_json::from_str(&json).unwrap_or_default()),
            None => Ok(Vec::new()),
        }
    }
}

// -----------------------------------------------------------------------------
// Schema & Internal SQL Helpers
// -----------------------------------------------------------------------------

fn configure_connection(conn: &Connection, enable_wal: bool) -> Result<(), String> {
    if enable_wal {
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA busy_timeout = 5000;
             PRAGMA temp_store = MEMORY;",
        )
        .map_err(db_err)
    } else {
        conn.execute_batch(
            "PRAGMA busy_timeout = 5000;
             PRAGMA temp_store = MEMORY;",
        )
        .map_err(db_err)
    }
}

fn init_schema(conn: &Connection) -> Result<(), String> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS chats (
            jid TEXT PRIMARY KEY,
            name TEXT NOT NULL DEFAULT '',
            address_book_name TEXT,
            push_name TEXT,
            avatar_url TEXT,
            last_message TEXT,
            timestamp INTEGER NOT NULL DEFAULT 0,
            unread_count INTEGER NOT NULL DEFAULT 0,
            is_pinned INTEGER NOT NULL DEFAULT 0,
            is_online INTEGER NOT NULL DEFAULT 0,
            is_group INTEGER NOT NULL DEFAULT 0,
            is_channel INTEGER NOT NULL DEFAULT 0,
            archived INTEGER NOT NULL DEFAULT 0,
            muted INTEGER NOT NULL DEFAULT 0,
            is_self INTEGER NOT NULL DEFAULT 0,
            group_meta_failed INTEGER NOT NULL DEFAULT 0,
            parent_group_jid TEXT,
            is_parent_group INTEGER NOT NULL DEFAULT 0,
            is_announcement_group INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_chats_sort ON chats(is_pinned DESC, timestamp DESC);

        CREATE TABLE IF NOT EXISTS messages (
            id TEXT NOT NULL,
            chat_jid TEXT NOT NULL,
            sender_jid TEXT NOT NULL DEFAULT '',
            sender_name TEXT NOT NULL DEFAULT '',
            text TEXT NOT NULL DEFAULT '',
            timestamp INTEGER NOT NULL DEFAULT 0,
            from_me INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'sent',
            media_type TEXT,
            media_duration REAL,
            thumbnail_data TEXT,
            file_name TEXT,
            file_size INTEGER,
            media_url TEXT,
            starred INTEGER NOT NULL DEFAULT 0,
            reactions_json TEXT NOT NULL DEFAULT '[]',
            quoted_id TEXT,
            quoted_sender TEXT,
            quoted_text TEXT,
            edited INTEGER NOT NULL DEFAULT 0,
            revoked INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (id, chat_jid)
        );
        CREATE INDEX IF NOT EXISTS idx_messages_chat_ts ON messages(chat_jid, timestamp);
        CREATE INDEX IF NOT EXISTS idx_messages_starred ON messages(starred, timestamp DESC) WHERE starred = 1;

        CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
            sender_name,
            text,
            file_name,
            content='messages',
            content_rowid='rowid',
            tokenize='unicode61'
        );

        CREATE TRIGGER IF NOT EXISTS messages_ai AFTER INSERT ON messages BEGIN
            INSERT INTO messages_fts(rowid, sender_name, text, file_name)
            VALUES (new.rowid, new.sender_name, new.text, COALESCE(new.file_name, ''));
        END;

        CREATE TRIGGER IF NOT EXISTS messages_ad AFTER DELETE ON messages BEGIN
            INSERT INTO messages_fts(messages_fts, rowid, sender_name, text, file_name)
            VALUES ('delete', old.rowid, old.sender_name, old.text, COALESCE(old.file_name, ''));
        END;

        CREATE TRIGGER IF NOT EXISTS messages_au AFTER UPDATE ON messages BEGIN
            INSERT INTO messages_fts(messages_fts, rowid, sender_name, text, file_name)
            VALUES ('delete', old.rowid, old.sender_name, old.text, COALESCE(old.file_name, ''));
            INSERT INTO messages_fts(rowid, sender_name, text, file_name)
            VALUES (new.rowid, new.sender_name, new.text, COALESCE(new.file_name, ''));
        END;

        CREATE TABLE IF NOT EXISTS contacts (
            jid TEXT PRIMARY KEY,
            full_name TEXT,
            first_name TEXT,
            push_name TEXT,
            updated_at INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS lid_pn_map (
            lid TEXT PRIMARY KEY,
            pn TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_lid_pn_pn ON lid_pn_map(pn);

        CREATE TABLE IF NOT EXISTS statuses (
            id TEXT PRIMARY KEY,
            sender_jid TEXT NOT NULL,
            sender_name TEXT NOT NULL DEFAULT '',
            text TEXT NOT NULL DEFAULT '',
            thumbnail TEXT,
            timestamp INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_statuses_ts ON statuses(timestamp DESC);

        CREATE TABLE IF NOT EXISTS calls (
            id TEXT PRIMARY KEY,
            chat_jid TEXT NOT NULL DEFAULT '',
            caller_jid TEXT NOT NULL DEFAULT '',
            caller_name TEXT NOT NULL DEFAULT '',
            is_video INTEGER NOT NULL DEFAULT 0,
            direction TEXT NOT NULL DEFAULT 'incoming',
            outcome TEXT NOT NULL DEFAULT 'missed',
            duration_secs INTEGER NOT NULL DEFAULT 0,
            timestamp INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_calls_ts ON calls(timestamp DESC);

        CREATE TABLE IF NOT EXISTS media_params (
            msg_id TEXT PRIMARY KEY,
            direct_path TEXT NOT NULL,
            media_key_b64 TEXT NOT NULL,
            file_sha256_b64 TEXT NOT NULL,
            file_enc_sha256_b64 TEXT NOT NULL,
            file_length INTEGER NOT NULL DEFAULT 0,
            media_type TEXT NOT NULL,
            ext TEXT NOT NULL DEFAULT ''
        );

        CREATE TABLE IF NOT EXISTS kv_meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );",
    )
    .map_err(db_err)?;

    // Safe ALTER TABLE migrations for pre-existing `chats` tables.
    let mut existing_cols = HashSet::new();
    {
        let mut stmt = conn
            .prepare("PRAGMA table_info(chats)")
            .map_err(db_err)?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(1))
            .map_err(db_err)?;
        for col in rows {
            existing_cols.insert(col.map_err(db_err)?);
        }
    }
    if !existing_cols.contains("parent_group_jid") {
        conn.execute("ALTER TABLE chats ADD COLUMN parent_group_jid TEXT", [])
            .map_err(db_err)?;
    }
    if !existing_cols.contains("is_parent_group") {
        conn.execute(
            "ALTER TABLE chats ADD COLUMN is_parent_group INTEGER NOT NULL DEFAULT 0",
            [],
        )
        .map_err(db_err)?;
    }
    if !existing_cols.contains("is_announcement_group") {
        conn.execute(
            "ALTER TABLE chats ADD COLUMN is_announcement_group INTEGER NOT NULL DEFAULT 0",
            [],
        )
        .map_err(db_err)?;
    }

    // Clean any legacy masked phone pushnames (`∙` / `•`, e.g. `+91∙∙∙∙∙∙∙∙78`).
    conn.execute_batch(
        "UPDATE contacts SET push_name = NULL
         WHERE push_name LIKE '%∙%' OR push_name LIKE '%•%';
         UPDATE chats SET push_name = NULL
         WHERE push_name LIKE '%∙%' OR push_name LIKE '%•%';
         UPDATE chats
         SET name = COALESCE(
             NULLIF(address_book_name, ''),
             NULLIF(push_name, ''),
             CASE
                 WHEN instr(jid, '@') > 1 THEN substr(jid, 1, instr(jid, '@') - 1)
                 ELSE jid
             END
         )
         WHERE name LIKE '%∙%' OR name LIKE '%•%';",
    )
    .map_err(db_err)
}

fn upsert_chat_tx(tx: &Transaction<'_>, chat: &DbChat) -> Result<(), String> {
    let clean_push = sanitize_pushname(chat.push_name.as_deref());
    let clean_name = if is_masked_pushname(&chat.name) {
        sanitize_pushname(chat.address_book_name.as_deref())
            .or_else(|| clean_push.clone())
            .unwrap_or_else(|| fallback_name_from_jid(&chat.jid))
    } else {
        chat.name.clone()
    };
    let mut stmt = tx
        .prepare_cached(
            "INSERT INTO chats (
                jid, name, address_book_name, push_name, avatar_url, last_message,
                timestamp, unread_count, is_pinned, is_online, is_group, is_channel,
                archived, muted, is_self, group_meta_failed,
                parent_group_jid, is_parent_group, is_announcement_group
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6,
                ?7, ?8, ?9, ?10, ?11, ?12,
                ?13, ?14, ?15, ?16,
                ?17, ?18, ?19
             )
             ON CONFLICT(jid) DO UPDATE SET
                name = CASE WHEN excluded.name != '' THEN excluded.name ELSE chats.name END,
                address_book_name = COALESCE(excluded.address_book_name, chats.address_book_name),
                push_name = COALESCE(excluded.push_name, chats.push_name),
                avatar_url = COALESCE(excluded.avatar_url, chats.avatar_url),
                last_message = COALESCE(excluded.last_message, chats.last_message),
                timestamp = excluded.timestamp,
                unread_count = excluded.unread_count,
                is_pinned = excluded.is_pinned,
                is_online = excluded.is_online,
                is_group = excluded.is_group,
                is_channel = excluded.is_channel,
                archived = excluded.archived,
                muted = excluded.muted,
                is_self = MAX(chats.is_self, excluded.is_self),
                group_meta_failed = MAX(chats.group_meta_failed, excluded.group_meta_failed),
                parent_group_jid = COALESCE(NULLIF(excluded.parent_group_jid, ''), chats.parent_group_jid),
                is_parent_group = MAX(chats.is_parent_group, excluded.is_parent_group),
                is_announcement_group = MAX(chats.is_announcement_group, excluded.is_announcement_group)",
        )
        .map_err(db_err)?;
    stmt.execute(params![
        chat.jid,
        clean_name,
        chat.address_book_name,
        clean_push,
        chat.avatar_url,
        chat.last_message,
        chat.timestamp as i64,
        chat.unread_count as i64,
        chat.is_pinned as i64,
        chat.is_online as i64,
        chat.is_group as i64,
        chat.is_channel as i64,
        chat.archived as i64,
        chat.muted as i64,
        chat.is_self as i64,
        chat.group_meta_failed as i64,
        chat.parent_group_jid,
        chat.is_parent_group as i64,
        chat.is_announcement_group as i64,
    ])
    .map_err(db_err)?;
    Ok(())
}

fn upsert_message_tx(tx: &Transaction<'_>, msg: &DbMessage) -> Result<(), String> {
    let reactions_json = if msg.reactions_json.trim().is_empty() {
        "[]"
    } else {
        &msg.reactions_json
    };
    let mut stmt = tx
        .prepare_cached(
            "INSERT INTO messages (
                id, chat_jid, sender_jid, sender_name, text, timestamp, from_me, status,
                media_type, media_duration, thumbnail_data, file_name, file_size, media_url,
                starred, reactions_json, quoted_id, quoted_sender, quoted_text, edited, revoked
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8,
                ?9, ?10, ?11, ?12, ?13, ?14,
                ?15, ?16, ?17, ?18, ?19, ?20, ?21
             )
             ON CONFLICT(id, chat_jid) DO UPDATE SET
                sender_jid = CASE WHEN excluded.sender_jid != '' THEN excluded.sender_jid ELSE messages.sender_jid END,
                sender_name = CASE WHEN excluded.sender_name != '' THEN excluded.sender_name ELSE messages.sender_name END,
                text = CASE
                    WHEN messages.revoked = 1 THEN messages.text
                    WHEN messages.edited = 1 AND excluded.edited = 0 THEN messages.text
                    ELSE excluded.text
                END,
                timestamp = MAX(messages.timestamp, excluded.timestamp),
                from_me = excluded.from_me,
                status = CASE WHEN excluded.status != '' THEN excluded.status ELSE messages.status END,
                media_type = CASE WHEN messages.revoked = 1 THEN NULL ELSE COALESCE(excluded.media_type, messages.media_type) END,
                media_duration = COALESCE(excluded.media_duration, messages.media_duration),
                thumbnail_data = CASE WHEN messages.revoked = 1 THEN NULL ELSE COALESCE(NULLIF(excluded.thumbnail_data, ''), messages.thumbnail_data) END,
                file_name = CASE WHEN messages.revoked = 1 THEN NULL ELSE COALESCE(excluded.file_name, messages.file_name) END,
                file_size = COALESCE(excluded.file_size, messages.file_size),
                media_url = CASE WHEN messages.revoked = 1 THEN NULL ELSE COALESCE(NULLIF(excluded.media_url, ''), messages.media_url) END,
                starred = MAX(messages.starred, excluded.starred),
                reactions_json = CASE
                    WHEN excluded.reactions_json != '[]' AND excluded.reactions_json != '' THEN excluded.reactions_json
                    ELSE messages.reactions_json
                END,
                quoted_id = COALESCE(excluded.quoted_id, messages.quoted_id),
                quoted_sender = COALESCE(excluded.quoted_sender, messages.quoted_sender),
                quoted_text = COALESCE(excluded.quoted_text, messages.quoted_text),
                edited = MAX(messages.edited, excluded.edited),
                revoked = MAX(messages.revoked, excluded.revoked)",
        )
        .map_err(db_err)?;
    stmt.execute(params![
        msg.id,
        msg.chat_jid,
        msg.sender_jid,
        msg.sender_name,
        msg.text,
        msg.timestamp as i64,
        msg.from_me as i64,
        msg.status,
        msg.media_type,
        msg.media_duration.map(|d| d as f64),
        msg.thumbnail_data,
        msg.file_name,
        msg.file_size.map(|s| s as i64),
        msg.media_url,
        msg.starred as i64,
        reactions_json,
        msg.quoted_id,
        msg.quoted_sender,
        msg.quoted_text,
        msg.edited as i64,
        msg.revoked as i64,
    ])
    .map_err(db_err)?;
    Ok(())
}

fn upsert_contact_tx(tx: &Transaction<'_>, contact: &DbContact) -> Result<(), String> {
    let clean_push = sanitize_pushname(contact.push_name.as_deref());
    let mut stmt = tx
        .prepare_cached(
            "INSERT INTO contacts (jid, full_name, first_name, push_name, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(jid) DO UPDATE SET
                 full_name = COALESCE(NULLIF(excluded.full_name, ''), contacts.full_name),
                 first_name = COALESCE(NULLIF(excluded.first_name, ''), contacts.first_name),
                 push_name = COALESCE(NULLIF(excluded.push_name, ''), contacts.push_name),
                 updated_at = MAX(contacts.updated_at, excluded.updated_at)",
        )
        .map_err(db_err)?;
    stmt.execute(params![
        contact.jid,
        contact.full_name,
        contact.first_name,
        clean_push,
        contact.updated_at as i64,
    ])
    .map_err(db_err)?;
    Ok(())
}

fn upsert_call_tx(tx: &Transaction<'_>, call: &DbCall) -> Result<(), String> {
    let mut stmt = tx
        .prepare_cached(
            "INSERT INTO calls (
                id, chat_jid, caller_jid, caller_name, is_video, direction,
                outcome, duration_secs, timestamp
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(id) DO UPDATE SET
                chat_jid = CASE WHEN excluded.chat_jid != '' THEN excluded.chat_jid ELSE calls.chat_jid END,
                caller_jid = CASE WHEN excluded.caller_jid != '' THEN excluded.caller_jid ELSE calls.caller_jid END,
                caller_name = CASE WHEN excluded.caller_name != '' THEN excluded.caller_name ELSE calls.caller_name END,
                is_video = excluded.is_video,
                direction = CASE WHEN excluded.direction != '' THEN excluded.direction ELSE calls.direction END,
                outcome = CASE WHEN excluded.outcome != '' THEN excluded.outcome ELSE calls.outcome END,
                duration_secs = MAX(calls.duration_secs, excluded.duration_secs),
                timestamp = MAX(calls.timestamp, excluded.timestamp)",
        )
        .map_err(db_err)?;
    stmt.execute(params![
        call.id,
        call.chat_jid,
        call.caller_jid,
        call.caller_name,
        call.is_video as i64,
        call.direction,
        call.outcome,
        call.duration_secs as i64,
        call.timestamp as i64,
    ])
    .map_err(db_err)?;
    Ok(())
}

fn upsert_lid_pn_tx(tx: &Transaction<'_>, lid: &str, pn: &str) -> Result<(), String> {
    let mut stmt = tx
        .prepare_cached(
            "INSERT INTO lid_pn_map (lid, pn) VALUES (?1, ?2)
             ON CONFLICT(lid) DO UPDATE SET pn = excluded.pn",
        )
        .map_err(db_err)?;
    stmt.execute(params![lid, pn]).map_err(db_err)?;
    Ok(())
}

fn upsert_media_params_tx(tx: &Transaction<'_>, mp: &DbMediaParams) -> Result<(), String> {
    let mut stmt = tx
        .prepare_cached(
            "INSERT INTO media_params (
                msg_id, direct_path, media_key_b64, file_sha256_b64,
                file_enc_sha256_b64, file_length, media_type, ext
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(msg_id) DO UPDATE SET
                direct_path = excluded.direct_path,
                media_key_b64 = excluded.media_key_b64,
                file_sha256_b64 = excluded.file_sha256_b64,
                file_enc_sha256_b64 = excluded.file_enc_sha256_b64,
                file_length = excluded.file_length,
                media_type = excluded.media_type,
                ext = excluded.ext",
        )
        .map_err(db_err)?;
    stmt.execute(params![
        mp.msg_id,
        mp.direct_path,
        mp.media_key_b64,
        mp.file_sha256_b64,
        mp.file_enc_sha256_b64,
        mp.file_length as i64,
        mp.media_type,
        mp.ext,
    ])
    .map_err(db_err)?;
    Ok(())
}

fn get_chat_tx(tx: &Transaction<'_>, jid: &str) -> Result<Option<DbChat>, String> {
    tx.query_row(
        "SELECT jid, name, address_book_name, push_name, avatar_url, last_message,
                timestamp, unread_count, is_pinned, is_online, is_group, is_channel,
                archived, muted, is_self, group_meta_failed,
                parent_group_jid, is_parent_group, is_announcement_group
         FROM chats WHERE jid = ?1",
        params![jid],
        row_to_chat,
    )
    .optional()
    .map_err(db_err)
}

fn looks_like_bare_id(name: &str) -> bool {
    let trimmed = name.trim();
    if trimmed.is_empty() || is_masked_pushname(trimmed) {
        return true;
    }
    if trimmed.contains('@') {
        return true;
    }
    trimmed
        .chars()
        .all(|c| c.is_ascii_digit() || c == '+' || c == '-' || c == ' ')
}

fn merge_two_chats(from_lid: DbChat, to_pn: DbChat) -> DbChat {
    let name = if !looks_like_bare_id(&to_pn.name) {
        to_pn.name.clone()
    } else if !looks_like_bare_id(&from_lid.name) {
        from_lid.name.clone()
    } else if !to_pn.name.is_empty() && !is_masked_pushname(&to_pn.name) {
        to_pn.name.clone()
    } else if !from_lid.name.is_empty() && !is_masked_pushname(&from_lid.name) {
        from_lid.name.clone()
    } else {
        fallback_name_from_jid(&to_pn.jid)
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

    DbChat {
        jid: to_pn.jid,
        name,
        address_book_name: to_pn.address_book_name.or(from_lid.address_book_name),
        push_name: sanitize_pushname(to_pn.push_name.as_deref())
            .or_else(|| sanitize_pushname(from_lid.push_name.as_deref())),
        avatar_url: to_pn.avatar_url.or(from_lid.avatar_url),
        last_message,
        timestamp,
        unread_count: to_pn.unread_count.saturating_add(from_lid.unread_count),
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

fn row_to_chat(r: &Row<'_>) -> rusqlite::Result<DbChat> {
    let jid: String = r.get(0)?;
    let raw_name: String = r.get(1)?;
    let address_book_name: Option<String> = r.get(2)?;
    let raw_push: Option<String> = r.get(3)?;
    let push_name = sanitize_pushname(raw_push.as_deref());
    let name = if is_masked_pushname(&raw_name) {
        sanitize_pushname(address_book_name.as_deref())
            .or_else(|| push_name.clone())
            .unwrap_or_else(|| fallback_name_from_jid(&jid))
    } else {
        raw_name
    };
    Ok(DbChat {
        jid,
        name,
        address_book_name,
        push_name,
        avatar_url: r.get(4)?,
        last_message: r.get(5)?,
        timestamp: r.get::<_, i64>(6)?.max(0) as u64,
        unread_count: r.get::<_, i64>(7)?.max(0) as u32,
        is_pinned: r.get::<_, i64>(8)? != 0,
        is_online: r.get::<_, i64>(9)? != 0,
        is_group: r.get::<_, i64>(10)? != 0,
        is_channel: r.get::<_, i64>(11)? != 0,
        archived: r.get::<_, i64>(12)? != 0,
        muted: r.get::<_, i64>(13)? != 0,
        is_self: r.get::<_, i64>(14)? != 0,
        group_meta_failed: r.get::<_, i64>(15)? != 0,
        parent_group_jid: r.get(16)?,
        is_parent_group: r.get::<_, i64>(17)? != 0,
        is_announcement_group: r.get::<_, i64>(18)? != 0,
    })
}

fn row_to_message(r: &Row<'_>) -> rusqlite::Result<DbMessage> {
    Ok(DbMessage {
        id: r.get(0)?,
        chat_jid: r.get(1)?,
        sender_jid: r.get(2)?,
        sender_name: r.get(3)?,
        text: r.get(4)?,
        timestamp: r.get::<_, i64>(5)?.max(0) as u64,
        from_me: r.get::<_, i64>(6)? != 0,
        status: r.get(7)?,
        media_type: r.get(8)?,
        media_duration: r.get::<_, Option<f64>>(9)?.map(|v| v as f32),
        thumbnail_data: r.get(10)?,
        file_name: r.get(11)?,
        file_size: r.get::<_, Option<i64>>(12)?.map(|v| v.max(0) as u64),
        media_url: r.get(13)?,
        starred: r.get::<_, i64>(14)? != 0,
        reactions_json: r.get(15)?,
        quoted_id: r.get(16)?,
        quoted_sender: r.get(17)?,
        quoted_text: r.get(18)?,
        edited: r.get::<_, i64>(19)? != 0,
        revoked: r.get::<_, i64>(20)? != 0,
    })
}

fn row_to_contact(r: &Row<'_>) -> rusqlite::Result<DbContact> {
    let raw_push: Option<String> = r.get(3)?;
    Ok(DbContact {
        jid: r.get(0)?,
        full_name: r.get(1)?,
        first_name: r.get(2)?,
        push_name: sanitize_pushname(raw_push.as_deref()),
        updated_at: r.get::<_, i64>(4)?.max(0) as u64,
    })
}

fn build_fts5_query(input: &str) -> Option<String> {
    let mut tokens = Vec::new();
    for raw in input.split_whitespace() {
        let has_alnum = raw.chars().any(|c| c.is_alphanumeric());
        if !has_alnum {
            continue;
        }
        let escaped = raw.replace('"', "\"\"");
        tokens.push(format!("\"{}\"*", escaped));
    }
    if tokens.is_empty() {
        None
    } else {
        Some(tokens.join(" "))
    }
}

fn escape_like(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for c in input.chars() {
        match c {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn unique_temp_dir(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "lotus_chat_db_test_{}_{}_{}",
            label,
            std::process::id(),
            nanos
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn sample_chat(jid: &str, name: &str, ts: u64) -> DbChat {
        DbChat {
            jid: jid.to_string(),
            name: name.to_string(),
            address_book_name: None,
            push_name: None,
            avatar_url: None,
            last_message: Some("hey".to_string()),
            timestamp: ts,
            unread_count: 0,
            is_pinned: false,
            is_online: false,
            is_group: false,
            is_channel: false,
            archived: false,
            muted: false,
            is_self: false,
            group_meta_failed: false,
            parent_group_jid: None,
            is_parent_group: false,
            is_announcement_group: false,
        }
    }

    fn sample_msg(id: &str, chat_jid: &str, text: &str, ts: u64) -> DbMessage {
        DbMessage {
            id: id.to_string(),
            chat_jid: chat_jid.to_string(),
            sender_jid: chat_jid.to_string(),
            sender_name: "Tester".to_string(),
            text: text.to_string(),
            timestamp: ts,
            from_me: false,
            status: "delivered".to_string(),
            media_type: None,
            media_duration: None,
            thumbnail_data: None,
            file_name: None,
            file_size: None,
            media_url: None,
            starred: false,
            reactions_json: "[]".to_string(),
            quoted_id: None,
            quoted_sender: None,
            quoted_text: None,
            edited: false,
            revoked: false,
        }
    }

    #[test]
    fn test_crud_chats_messages_contacts_statuses() {
        let db = ChatDb::open_in_memory().unwrap();

        let mut c1 = sample_chat("15551234567@s.whatsapp.net", "Alice", 100);
        c1.unread_count = 3;
        let mut c2 = sample_chat("15559876543@s.whatsapp.net", "Bob", 50);
        c2.is_pinned = true;
        db.upsert_chats(&[c1.clone(), c2.clone()]).unwrap();

        // Pinned comes first regardless of timestamp.
        let chats = db.load_chats().unwrap();
        assert_eq!(chats.len(), 2);
        assert_eq!(chats[0].jid, c2.jid);
        assert_eq!(chats[1].jid, c1.jid);
        assert_eq!(chats[1].unread_count, 3);

        // Chat flag updates.
        db.update_chat_archived(&c1.jid, true).unwrap();
        db.update_chat_muted(&c1.jid, true).unwrap();
        db.update_chat_group_meta_failed(&c1.jid, true).unwrap();
        let fetched = db.get_chat(&c1.jid).unwrap().unwrap();
        assert!(fetched.archived);
        assert!(fetched.muted);
        assert!(fetched.group_meta_failed);

        // Messages pagination (newest 2 at offset 0 -> chronological ASC; offset 2 -> oldest).
        let msgs: Vec<DbMessage> = (1..=5)
            .map(|i| sample_msg(&format!("m{}", i), &c1.jid, &format!("msg {}", i), i * 10))
            .collect();
        db.upsert_messages(&msgs).unwrap();

        let page0 = db.load_messages(&c1.jid, 2, 0).unwrap();
        assert_eq!(page0.len(), 2);
        assert_eq!(page0[0].id, "m4");
        assert_eq!(page0[1].id, "m5");

        let page1 = db.load_messages(&c1.jid, 2, 2).unwrap();
        assert_eq!(page1.len(), 2);
        assert_eq!(page1[0].id, "m2");
        assert_eq!(page1[1].id, "m3");

        // Message mutations.
        db.update_message_status("m5", "read").unwrap();
        db.update_message_media_url(&c1.jid, "m5", "/media/m5.jpg")
            .unwrap();
        db.update_message_reactions(&c1.jid, "m5", r#"[{"sender":"me","emoji":"🔥","from_me":true}]"#)
            .unwrap();
        db.update_message_edited(&c1.jid, "m4", "msg 4 edited")
            .unwrap();
        db.update_message_revoked(&c1.jid, "m3").unwrap();

        let after = db.load_messages(&c1.jid, 10, 0).unwrap();
        let m3 = after.iter().find(|m| m.id == "m3").unwrap();
        let m4 = after.iter().find(|m| m.id == "m4").unwrap();
        let m5 = after.iter().find(|m| m.id == "m5").unwrap();
        assert!(m3.revoked);
        assert_eq!(m3.text, "This message was deleted");
        assert!(m4.edited);
        assert_eq!(m4.text, "msg 4 edited");
        assert_eq!(m5.status, "read");
        assert_eq!(m5.media_url.as_deref(), Some("/media/m5.jpg"));
        assert_eq!(m5.parsed_reactions().len(), 1);

        // Contacts upsert preserves existing address-book name when pushname-only arrives.
        db.upsert_contact(&DbContact {
            jid: c1.jid.clone(),
            full_name: Some("Alice Wonder".to_string()),
            first_name: Some("Alice".to_string()),
            push_name: None,
            updated_at: 10,
        })
        .unwrap();
        db.upsert_contact(&DbContact {
            jid: c1.jid.clone(),
            full_name: None,
            first_name: None,
            push_name: Some("Ally".to_string()),
            updated_at: 20,
        })
        .unwrap();
        let contacts = db.load_contacts().unwrap();
        assert_eq!(contacts.len(), 1);
        assert_eq!(contacts[0].full_name.as_deref(), Some("Alice Wonder"));
        assert_eq!(contacts[0].push_name.as_deref(), Some("Ally"));

        // Statuses.
        db.upsert_status(&DbStatus {
            id: "s1".to_string(),
            sender_jid: c1.jid.clone(),
            sender_name: "Alice".to_string(),
            text: "Hello status".to_string(),
            thumbnail: None,
            timestamp: 999,
        })
        .unwrap();
        let statuses = db.load_statuses().unwrap();
        assert_eq!(statuses.len(), 1);
        assert_eq!(statuses[0].text, "Hello status");
    }

    #[test]
    fn test_lid_pn_merge_deduplicates_and_preserves_flags() {
        let db = ChatDb::open_in_memory().unwrap();
        let lid = "999888777@lid";
        let pn = "15551234567@s.whatsapp.net";

        let mut lid_chat = sample_chat(lid, "Alice", 200);
        lid_chat.unread_count = 2;
        lid_chat.last_message = Some("newest from lid".to_string());

        let mut pn_chat = sample_chat(pn, "15551234567", 100);
        pn_chat.unread_count = 1;
        pn_chat.is_pinned = true;

        db.upsert_chats(&[lid_chat, pn_chat]).unwrap();

        let mut lid_m1 = sample_msg("dup1", lid, "hello", 100);
        lid_m1.starred = true;
        lid_m1.media_url = Some("/media/dup1.png".to_string());
        lid_m1.reactions_json = r#"[{"sender":"me","emoji":"👍","from_me":true}]"#.to_string();
        let lid_m2 = sample_msg("only_lid", lid, "from lid", 200);
        let pn_m1 = sample_msg("dup1", pn, "hello", 100);
        let pn_m2 = sample_msg("only_pn", pn, "from pn", 150);

        db.upsert_messages(&[lid_m1, lid_m2, pn_m1, pn_m2]).unwrap();

        let stats = db.merge_chat_jid(lid, pn).unwrap();
        assert!(stats.chat_merged);
        assert_eq!(stats.moved_messages, 1);
        assert_eq!(stats.deduplicated_messages, 1);

        let chats = db.load_chats().unwrap();
        assert_eq!(chats.len(), 1);
        assert_eq!(chats[0].jid, pn);
        assert_eq!(chats[0].name, "Alice");
        assert_eq!(chats[0].unread_count, 3);
        assert!(chats[0].is_pinned);
        assert_eq!(chats[0].last_message.as_deref(), Some("newest from lid"));

        let msgs = db.load_messages(pn, 50, 0).unwrap();
        assert_eq!(msgs.len(), 3);
        let dup = msgs.iter().find(|m| m.id == "dup1").unwrap();
        assert!(dup.starred);
        assert_eq!(dup.media_url.as_deref(), Some("/media/dup1.png"));
        assert_eq!(dup.parsed_reactions().len(), 1);
        assert_eq!(dup.parsed_reactions()[0].emoji, "👍");
        assert_eq!(db.resolve_pn(lid).unwrap().as_deref(), Some(pn));
    }

    #[test]
    fn test_starred_and_fts_search() {
        let db = ChatDb::open_in_memory().unwrap();
        let jid = "15550001111@s.whatsapp.net";
        db.upsert_chat(&sample_chat(jid, "Dev", 300)).unwrap();

        let mut m1 = sample_msg("1", jid, "Quarterly budget spreadsheet attached", 100);
        m1.file_name = Some("Q4_budget.xlsx".to_string());
        m1.starred = true;

        let mut m2 = sample_msg("2", jid, "Lunch at 12:30?", 200);
        m2.sender_name = "Carlos".to_string();

        let mut m3 = sample_msg("3", jid, "Updated quarterly forecast", 300);
        m3.starred = false;

        db.upsert_messages(&[m1, m2, m3]).unwrap();

        // Starred query.
        let starred = db.load_starred().unwrap();
        assert_eq!(starred.len(), 1);
        assert_eq!(starred[0].id, "1");

        db.update_message_starred(jid, "3", true).unwrap();
        let starred2 = db.load_starred().unwrap();
        assert_eq!(starred2.len(), 2);
        assert_eq!(starred2[0].id, "3");

        // FTS5 prefix / multi-term / file_name / sender_name search.
        let res_quarter = db.search_messages("quarter").unwrap();
        assert_eq!(res_quarter.len(), 2);

        let res_file = db.search_messages("Q4_budget").unwrap();
        assert_eq!(res_file.len(), 1);
        assert_eq!(res_file[0].id, "1");

        let res_sender = db.search_messages("Carlos").unwrap();
        assert_eq!(res_sender.len(), 1);
        assert_eq!(res_sender[0].id, "2");

        // Edited text updates FTS index via trigger.
        db.update_message_edited(jid, "2", "Dinner at 19:00?").unwrap();
        assert!(db.search_messages("Lunch").unwrap().is_empty());
        assert_eq!(db.search_messages("Dinner").unwrap().len(), 1);

        // Punctuation / special chars should never error.
        let _ = db.search_messages("12:30? (test) \"quote\"").unwrap();
        assert!(db.search_messages("   ").unwrap().is_empty());
    }

    #[test]
    fn test_one_time_json_migration_and_rename() {
        let dir = unique_temp_dir("migrate");
        let db_path = dir.join("lotus_chat.db");
        let json_path = dir.join("chats_cache.json");

        let legacy_json = serde_json::json!({
            "chats": [
                {
                    "jid": "15551112222@s.whatsapp.net",
                    "name": "Maya",
                    "push_name": "Maya P",
                    "avatar_url": null,
                    "last_message": "See you soon",
                    "timestamp": 1700000100u64,
                    "unread_count": 4,
                    "is_pinned": true,
                    "is_online": false,
                    "is_group": false,
                    "is_channel": false,
                    "archived": true,
                    "muted": true
                }
            ],
            "messages": {
                "15551112222@s.whatsapp.net": [
                    {
                        "id": "MSG-1",
                        "chat_jid": "15551112222@s.whatsapp.net",
                        "sender_jid": "15551112222@s.whatsapp.net",
                        "sender_name": "Maya",
                        "text": "See you soon",
                        "timestamp": 1700000100u64,
                        "from_me": false,
                        "status": "read",
                        "media_type": "image",
                        "media_duration": null,
                        "thumbnail_data": null,
                        "file_name": null,
                        "file_size": 1234,
                        "media_url": "/media/pic.jpg",
                        "reactions": [{"sender": "me", "emoji": "❤️", "from_me": true}],
                        "starred": true
                    }
                ]
            },
            "pushnames": {
                "15551112222@s.whatsapp.net": "Maya P"
            },
            "lid_pn_map": {
                "123456@lid": "15551112222@s.whatsapp.net"
            },
            "self_jids": ["15559990000"],
            "media_params": {}
        });
        std::fs::write(&json_path, serde_json::to_string_pretty(&legacy_json).unwrap()).unwrap();

        let db = ChatDb::open(&db_path).unwrap();
        let stats = db.migrate_from_json_if_needed(&json_path).unwrap();
        assert!(stats.migrated);
        assert_eq!(stats.chats_imported, 1);
        assert_eq!(stats.messages_imported, 1);
        assert_eq!(stats.contacts_imported, 1);
        assert_eq!(stats.lid_pn_imported, 1);

        // Original JSON must be renamed to .migrated after commit.
        assert!(!json_path.exists());
        assert!(dir.join("chats_cache.json.migrated").exists());

        // Verify imported data preserved unread_count, archived, muted, media_url, reactions, starred.
        let chats = db.load_chats().unwrap();
        assert_eq!(chats.len(), 1);
        assert_eq!(chats[0].unread_count, 4);
        assert!(chats[0].archived);
        assert!(chats[0].muted);
        assert!(chats[0].is_pinned);

        let msgs = db.load_messages("15551112222@s.whatsapp.net", 10, 0).unwrap();
        assert_eq!(msgs.len(), 1);
        assert!(msgs[0].starred);
        assert_eq!(msgs[0].media_url.as_deref(), Some("/media/pic.jpg"));
        assert_eq!(msgs[0].parsed_reactions().len(), 1);
        assert_eq!(
            db.resolve_pn("123456@lid").unwrap().as_deref(),
            Some("15551112222@s.whatsapp.net")
        );
        assert_eq!(db.load_self_jids().unwrap(), vec!["15559990000"]);

        // Re-running migration is a no-op.
        let stats2 = db.migrate_from_json_if_needed(&json_path).unwrap();
        assert!(!stats2.migrated);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_failed_migration_keeps_json_and_search_fallback_and_delete() {
        let dir = unique_temp_dir("fail_mig");
        let db_path = dir.join("lotus_chat.db");
        let json_path = dir.join("chats_cache.json");
        std::fs::write(&json_path, "{ not valid json").unwrap();

        let db = ChatDb::open(&db_path).unwrap();
        assert!(db.migrate_from_json_if_needed(&json_path).is_err());
        assert!(json_path.exists(), "invalid JSON must not be renamed");
        assert!(!dir.join("chats_cache.json.migrated").exists());

        // Mid-word substring fallback & delete_chat.
        let jid = "15553334444@s.whatsapp.net";
        db.upsert_chat(&sample_chat(jid, "Zoe", 50)).unwrap();
        db.upsert_message(&sample_msg("m1", jid, "supercalifragilistic", 50))
            .unwrap();
        assert_eq!(db.search_messages("califragi").unwrap().len(), 1);

        db.upsert_media_params(&DbMediaParams {
            msg_id: "m1".to_string(),
            direct_path: "/v/123".to_string(),
            media_key_b64: "abc".to_string(),
            file_sha256_b64: "def".to_string(),
            file_enc_sha256_b64: "ghi".to_string(),
            file_length: 42,
            media_type: "image".to_string(),
            ext: "jpg".to_string(),
        })
        .unwrap();
        assert_eq!(db.load_media_params().unwrap().len(), 1);

        db.delete_chat(jid).unwrap();
        assert!(db.load_chats().unwrap().is_empty());
        assert!(db.load_messages(jid, 10, 0).unwrap().is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_calls_crud_and_lid_merge() {
        let db = ChatDb::open_in_memory().unwrap();
        let lid = "777666555@lid";
        let pn = "15552223333@s.whatsapp.net";

        let call1 = DbCall {
            id: "call-1".to_string(),
            chat_jid: lid.to_string(),
            caller_jid: lid.to_string(),
            caller_name: "Pralay".to_string(),
            is_video: false,
            direction: "incoming".to_string(),
            outcome: "missed".to_string(),
            duration_secs: 0,
            timestamp: 100,
        };
        let call2 = DbCall {
            id: "call-2".to_string(),
            chat_jid: pn.to_string(),
            caller_jid: pn.to_string(),
            caller_name: "Pralay".to_string(),
            is_video: true,
            direction: "outgoing".to_string(),
            outcome: "answered".to_string(),
            duration_secs: 95,
            timestamp: 200,
        };
        db.upsert_calls(&[call1.clone(), call2.clone()]).unwrap();

        let calls = db.load_calls(10).unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].id, "call-2");
        assert!(calls[0].is_video);
        assert_eq!(calls[1].id, "call-1");
        assert_eq!(calls[1].outcome, "missed");

        // Update existing call outcome/duration.
        let mut updated = call1.clone();
        updated.outcome = "answered".to_string();
        updated.duration_secs = 42;
        db.upsert_call(&updated).unwrap();
        let limited = db.load_calls(1).unwrap();
        assert_eq!(limited.len(), 1);
        assert_eq!(limited[0].id, "call-2");

        // merge_chat_jid canonicalizes call chat_jid and caller_jid.
        db.merge_chat_jid(lid, pn).unwrap();
        let merged_calls = db.load_calls(10).unwrap();
        assert!(merged_calls.iter().all(|c| c.chat_jid == pn && c.caller_jid == pn));
        let c1_after = merged_calls.iter().find(|c| c.id == "call-1").unwrap();
        assert_eq!(c1_after.outcome, "answered");
        assert_eq!(c1_after.duration_secs, 42);
    }

    #[test]
    fn test_community_columns_and_alter_table_migration() {
        let dir = unique_temp_dir("community_alter");
        let db_path = dir.join("legacy_chats.db");

        // Simulate an older lotus_chat.db without community columns or `calls` table.
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE chats (
                    jid TEXT PRIMARY KEY,
                    name TEXT NOT NULL DEFAULT '',
                    address_book_name TEXT,
                    push_name TEXT,
                    avatar_url TEXT,
                    last_message TEXT,
                    timestamp INTEGER NOT NULL DEFAULT 0,
                    unread_count INTEGER NOT NULL DEFAULT 0,
                    is_pinned INTEGER NOT NULL DEFAULT 0,
                    is_online INTEGER NOT NULL DEFAULT 0,
                    is_group INTEGER NOT NULL DEFAULT 0,
                    is_channel INTEGER NOT NULL DEFAULT 0,
                    archived INTEGER NOT NULL DEFAULT 0,
                    muted INTEGER NOT NULL DEFAULT 0,
                    is_self INTEGER NOT NULL DEFAULT 0,
                    group_meta_failed INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE contacts (
                    jid TEXT PRIMARY KEY,
                    full_name TEXT,
                    first_name TEXT,
                    push_name TEXT,
                    updated_at INTEGER NOT NULL DEFAULT 0
                );
                INSERT INTO chats (jid, name, push_name, is_group)
                VALUES ('120363001@g.us', '+91∙∙∙∙∙∙∙∙78', '+91∙∙∙∙∙∙∙∙78', 1);",
            )
            .unwrap();
        }

        // Opening with ChatDb::open should safely ALTER TABLE and clean masked names.
        let db = ChatDb::open(&db_path).unwrap();
        let legacy_chat = db.get_chat("120363001@g.us").unwrap().unwrap();
        assert_eq!(legacy_chat.name, "120363001");
        assert_eq!(legacy_chat.push_name, None);
        assert_eq!(legacy_chat.parent_group_jid, None);
        assert!(!legacy_chat.is_parent_group);
        assert!(!legacy_chat.is_announcement_group);

        // Upsert community parent + announcement + subgroup.
        let mut parent = sample_chat("comm-parent@g.us", "Engineering Community", 500);
        parent.is_group = true;
        parent.is_parent_group = true;

        let mut ann = sample_chat("comm-ann@g.us", "Announcements", 450);
        ann.is_group = true;
        ann.parent_group_jid = Some(parent.jid.clone());
        ann.is_announcement_group = true;

        let mut sub = sample_chat("comm-sub@g.us", "Backend Squad", 400);
        sub.is_group = true;
        db.upsert_chats(&[parent.clone(), ann.clone(), sub.clone()])
            .unwrap();
        db.update_chat_community(&sub.jid, Some(&parent.jid), false, false)
            .unwrap();

        let chats = db.load_chats().unwrap();
        let loaded_parent = chats.iter().find(|c| c.jid == parent.jid).unwrap();
        let loaded_ann = chats.iter().find(|c| c.jid == ann.jid).unwrap();
        let loaded_sub = chats.iter().find(|c| c.jid == sub.jid).unwrap();
        assert!(loaded_parent.is_parent_group);
        assert_eq!(loaded_ann.parent_group_jid.as_deref(), Some(parent.jid.as_str()));
        assert!(loaded_ann.is_announcement_group);
        assert_eq!(loaded_sub.parent_group_jid.as_deref(), Some(parent.jid.as_str()));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_load_global_media_filters_and_counts() {
        let db = ChatDb::open_in_memory().unwrap();
        let chat_a = "15551110001@s.whatsapp.net";
        let chat_b = "15551110002@s.whatsapp.net";
        db.upsert_chats(&[
            sample_chat(chat_a, "Alice", 500),
            sample_chat(chat_b, "Design Group", 400),
        ])
        .unwrap();

        let mut img = sample_msg("img1", chat_a, "", 100);
        img.media_type = Some("image".to_string());
        img.media_url = Some("/media/img1.jpg".to_string());

        let mut vid = sample_msg("vid1", chat_b, "Demo", 200);
        vid.media_type = Some("video".to_string());
        vid.media_url = Some("/media/vid1.mp4".to_string());

        let mut ptv = sample_msg("ptv1", chat_a, "", 250);
        ptv.media_type = Some("ptv".to_string());

        let mut revoked_img = sample_msg("img_rev", chat_a, "", 260);
        revoked_img.media_type = Some("image".to_string());
        revoked_img.revoked = true;

        let link = sample_msg("lnk1", chat_b, "Check https://example.com/docs today", 300);

        let mut doc = sample_msg("doc1", chat_a, "", 400);
        doc.media_type = Some("document".to_string());
        doc.file_name = Some("Spec.pdf".to_string());
        doc.file_size = Some(2048);

        let mut audio = sample_msg("aud1", chat_a, "", 450);
        audio.media_type = Some("audio".to_string());

        db.upsert_messages(&[img, vid, ptv, revoked_img, link, doc, audio])
            .unwrap();

        let media_page = db.load_global_media("media", 50).unwrap();
        assert_eq!(media_page.photo_count, 1);
        assert_eq!(media_page.video_count, 2);
        assert_eq!(media_page.items.len(), 3);
        assert_eq!(media_page.items[0].id, "ptv1");
        assert_eq!(media_page.items[0].chat_name, "Alice");
        assert_eq!(media_page.items[1].id, "vid1");
        assert_eq!(media_page.items[1].chat_name, "Design Group");

        let photos_only = db.load_global_media("photos", 50).unwrap();
        assert_eq!(photos_only.items.len(), 1);
        assert_eq!(photos_only.items[0].id, "img1");

        let links_page = db.load_global_media("links", 50).unwrap();
        assert_eq!(links_page.items.len(), 1);
        assert_eq!(links_page.items[0].id, "lnk1");
        assert_eq!(links_page.photo_count, 1);
        assert_eq!(links_page.video_count, 2);

        let docs_page = db.load_global_media("docs", 50).unwrap();
        assert_eq!(docs_page.items.len(), 1);
        assert_eq!(docs_page.items[0].id, "doc1");
        assert_eq!(docs_page.items[0].file_name.as_deref(), Some("Spec.pdf"));
    }

    #[test]
    fn test_masked_pushname_stripped_on_migration_upsert_and_open() {
        let dir = unique_temp_dir("masked_pn");
        let db_path = dir.join("lotus_chat.db");
        let json_path = dir.join("chats_cache.json");

        let legacy_json = serde_json::json!({
            "chats": [
                {
                    "jid": "919876543210@s.whatsapp.net",
                    "name": "+91∙∙∙∙∙∙∙∙10",
                    "push_name": "+91∙∙∙∙∙∙∙∙10",
                    "timestamp": 1700000200u64
                },
                {
                    "jid": "15554443333@s.whatsapp.net",
                    "name": "Neha",
                    "push_name": "Neha K",
                    "timestamp": 1700000100u64
                }
            ],
            "messages": {},
            "pushnames": {
                "919876543210@s.whatsapp.net": "+91∙∙∙∙∙∙∙∙10",
                "919811122233@s.whatsapp.net": "+91••••••••33",
                "15554443333@s.whatsapp.net": "Neha K"
            },
            "lid_pn_map": {},
            "self_jids": []
        });
        std::fs::write(&json_path, serde_json::to_string(&legacy_json).unwrap()).unwrap();

        let db = ChatDb::open(&db_path).unwrap();
        let stats = db.migrate_from_json_if_needed(&json_path).unwrap();
        assert!(stats.migrated);
        // Only the non-masked pushname should be imported into contacts.
        assert_eq!(stats.contacts_imported, 1);

        let chats = db.load_chats().unwrap();
        let masked_chat = chats
            .iter()
            .find(|c| c.jid == "919876543210@s.whatsapp.net")
            .unwrap();
        assert_eq!(masked_chat.name, "919876543210");
        assert_eq!(masked_chat.push_name, None);

        // Direct upsert with masked pushname must ignore the masked value.
        db.upsert_contact(&DbContact {
            jid: "15554443333@s.whatsapp.net".to_string(),
            full_name: None,
            first_name: None,
            push_name: Some("+1••••••••33".to_string()),
            updated_at: 50,
        })
        .unwrap();
        let neha = db.get_contact("15554443333@s.whatsapp.net").unwrap().unwrap();
        assert_eq!(neha.push_name.as_deref(), Some("Neha K"));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
