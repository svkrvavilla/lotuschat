# Lotus Chat — Audit: what's broken, what's missing

Audit date: 2026-11-11 · Scope: `lotus-chat/` (Rust core), `index.html`, `panel.html`, `build_app.sh`, vs. reference repos `oxidezap/whatsapp-rust` (pinned rev), `oxidezap/client`, `crmne/zapfast`, `whiskeysockets/Baileys`.

---

## 0. TL;DR

Your protocol core is real and working: `cargo check` is clean, and QR pairing → connect → text send/receive → HistorySync → live messages is wired end-to-end. The IPC bridge is sound too (wry 0.57 does inject `window.ipc.postMessage`; I verified it in the wry source).

The app **feels** like it regressed because of four compounding problems:

1. **Chat history persistence is one JSON file that is currently missing.** `~/.lotus_chat/chats_cache.json` does not exist right now (the Relink flow deletes it). On restart with an existing session, WhatsApp does not re-push a full HistorySync for an already-registered device → the UI starts empty until a new message arrives. This is almost certainly the "regress" you're seeing.
2. **Everything beyond text is a local mock.** Attachments, voice notes, new chats, and calls in `index.html` never touch WhatsApp — they write to localStorage or change a label. Sending to a mock chat silently no-ops in Rust.
3. **All failure events are dropped.** The UI handles 8 of ~50 backend events; `Error`, `PairError`, `PairingQrCodesExhausted`, `ClientOutdated`, `TemporaryBan`, `ConnectFailure`, `StreamError`, `LoggedOut` are all swallowed → failures are invisible and the QR modal can sit forever with no explanation.
4. **UI state cannot survive a relaunch.** The local HTTP server binds `127.0.0.1:0` (ephemeral port) → the webview origin changes every launch → localStorage (`lotus_chat_conversations_v3`, theme, profile) resets each run. The Rust-side settings channel (`save-settings`) is never called by any HTML, so that persistence is dead too.

## 1. Verified working

| Area | Status |
|---|---|
| Build | `cargo check` clean (toolchain 1.98.0 per `rust-toolchain.toml`). Only warning: `block v0.1.6` future-incompat (harmless today). |
| Pairing flow | `PairingQrCode` → SVG render → `PairSuccess` → `Connected` chain implemented in `wa_backend.rs`; Relink deletes session + cache and re-spawns the bot. |
| Text messaging | `send-message` IPC → `client.send_text` → local echo + cache update; inbound `E::Messages` → UI `NewMessage`. |
| History sync | Streaming reader ingests conversations, pushnames, LID↔PN mappings; names resolved via pushname → LID map → phone fallback. |
| IPC bridge | wry 0.57 injects `window.ipc` when an ipc_handler is set (verified in wry source, `wkwebview/mod.rs` ~line 639); init script's `ipcRenderer` shim and `__lotus_emit_event` dispatch match; serde `tag = "type", content = "payload"` matches the JS `switch (event.type)`. |

## 2. What's wrong (bugs, with evidence)

### A. Invisible failures — biggest cause of "feels dead/regressed"

1. **UI drops the `Error` event.** `WaBackendEvent::Error` is emitted on SQLite open failure and bot build failure (`wa_backend.rs`), but `index.html`'s `wa_event` switch (line ~3056) handles only `QrCode, PairSuccess, Connected, Disconnected, ChatList, ChatMessages, NewMessage, Typing`. `panel.html` same. DB errors → blank UI, zero feedback.
2. **Backend swallows ~40 of ~50 library events** — the `match` in `wa_backend.rs` ends with `_ => {}`. Unhandled but critical: `PairError`, `PairingCodeError`, `PairingQrCodesExhausted`, `QrScannedWithoutMultidevice`, `ClientOutdated`, `LoggedOut`, `TemporaryBan`, `ConnectFailure`, `StreamError`, `ServerAck`, `UndecryptableMessage`, `GroupUpdate`, `PictureUpdate`, `IncomingCall`, `MissedCall`, `MarkChatAsReadUpdate`, `DeleteMessageForMeUpdate`. Pairing failures of any kind leave the modal stuck on "Waiting for QR".
3. **Sending to a fake chat fails silently.** New-chat modal creates ids like `chat-1720…` (`index.html` ~2807); `WaCommand::SendMessage` does `if let Ok(jid) = to_jid.parse::<Jid>()` with no else branch (`wa_backend.rs` ~584) → the message vanishes without an error toast.
4. **Ticks are hardcoded.** Every from-me bubble renders blue double-ticks regardless of reality (`index.html` 2421). The backend emits `MessageStatus` (from `E::Receipt`) and never `ServerAck`, but the UI handles neither.

### B. State & persistence bugs

5. **Ephemeral port breaks localStorage.** `server.rs` line ~18: `Server::http("127.0.0.1:0")` → random port each launch → origin `http://127.0.0.1:<port>` changes → `STORAGE_KEY_CHATS` / profile / theme (`index.html` 1970–71, 2917) never survive a restart. Fix: fixed port + token, or persist via IPC into Rust.
6. **Rust settings channel is dead.** `save-settings` appears in `main.rs` but zero times in both HTML files. `window_size` is loaded once and never updated on resize; theme never persisted.
7. **`set-badge` never sent by the UI** (grep: zero hits) → the dock-badge / tray-tooltip code in `main.rs` is unreachable dead code.
8. **`chats_cache.json` is the only chat persistence, and it's missing right now.** `~/.lotus_chat/` contains only `session.db*` (all touched today 10:06 — rebuild/relink). The library's SQLite store is protocol state (Signal sessions, keys, receipts), not a user-facing chat DB. After any restart where WhatsApp doesn't push HistorySync, the chat list is empty. This is the single most likely cause of the regression you're seeing.
9. **Unread double-count.** `wa_backend.rs` ~962: `or_insert_with` sets `unread_count: if from_me {0} else {1}`, then ~972: `if !from_me { entry.unread_count += 1 }` → a first incoming message in a brand-new chat shows unread = 2.
10. **No dedup on the live path.** `E::Messages` pushes without dedup; only the HistorySync merge path dedups by id (`dedup_by(|a, b| a.id == b.id)`). Late sync + live delivery can duplicate bubbles.

### C. Correctness / robustness

11. **Hardcoded self-LID `"124760277123144"`** in 5 places (`wa_backend.rs` 123, 146, 460, 752, 893). Breaks on any other account or after re-pairing. Use `client.pn()` / `client.lid()` instead.
12. **Blocking the event loop.** `client.send_text(...).await` runs inline in the `tokio::select!` command arm (`wa_backend.rs` ~586) — a slow send stalls QR updates and inbound messages. The `E::HistorySync` arm holds the state write-lock across the entire sync including synchronous `save_disk_cache` disk I/O.
13. **HTTP server never checks its session token** and sends `Access-Control-Allow-Origin: *` (server.rs). The token is generated, injected, and then never verified — any local process can fetch the app resources. Low risk (static files only), but the token is dead weight as designed.
14. **No version control.** No `.git` anywhere in the project — you can't bisect or roll back a regression. `git init` + commit the current state is a 2-minute fix.

## 3. What's missing (vs. your reference repos)

Cross-checked against the Baileys capability checklist ([README](https://github.com/whiskeysockets/Baileys)) and the two Rust clients (full comparison tables: [research/whatsapp-client-audit/notes-oxidezap-client-vs-zapfast.md](research/whatsapp-client-audit/notes-oxidezap-client-vs-zapfast.md)). Every API name below is verified against the pinned `whatsapp-rust` checkout in `~/.cargo/git/checkouts/whatsapp-rust-6e26428647c827f3/e634d24`.

### P0 — make text feel like WhatsApp (small, pure wins)

| Gap | Library API to use |
|---|---|
| Mark chat as read (ticks on the phone, unread sync) | `client.chat_actions().mark_chat_as_read(...)` — `features/chat_actions.rs:647` |
| Send typing indicator (currently receive-only) | `client.chatstate().send_composing / send_recording / send_paused` — `features/chatstate.rs:38–46` |
| Presence subscribe when a chat is open (currently `is_online` is always false) | `client.presence().subscribe / unsubscribe / set_available` — `features/presence.rs:135/176/115` |
| Real delivery/read ticks | Handle `ServerAck` + `Receipt` events; render per-status ticks instead of hardcoded blue ✓✓ |
| Error & pairing-failure surfacing | Forward `Error` + `PairError`/`TemporaryBan`/`ClientOutdated`/`ConnectFailure`/`StreamError` to a UI error state |

### P1 — make media real

| Gap | Library API to use |
|---|---|
| Media download (today you only render `jpeg_thumbnail` base64; real images/videos/docs never display) | `client.download()` / `download_to_writer()` — `src/download.rs:957/1009` |
| Media send (attach button is a mock; photo/doc never leaves the app) | `client.upload()` / `upload_stream()` — `src/upload.rs:427/491`, then `client.send_message()` with an image/video/audio/document message — `src/plugins/mod.rs:1599` |
| Voice notes send (recorded locally, never sent) | Encode OGG/Opus (zapfast does it in Rust: `src/voice.rs`; the recorded webm/opus from MediaRecorder needs conversion), then upload path above; also send played receipts |
| Expired-media recovery | `client.media_reupload().request(...)` — `features/media_reupload.rs:252` |

### P2 — identity, groups, history

| Gap | Library API to use |
|---|---|
| Profile pictures (`avatar_url` is always `None`) | `client.pictures().lookup(jid)` — `features/pictures.rs:53`; handle `PictureUpdate` |
| Real group names/participants (groups show "WhatsApp Group" until a message arrives) | `client.groups().fetch_metadata(jid)` — `features/groups.rs:1689`; handle `GroupUpdate` |
| Start a chat by phone number (new-chat modal is a mock) | `client.contacts().is_on_whatsapp(jid)` / `get_user_info` — `features/contacts.rs:143/224` |
| Scroll-up history (GetMessages only reads the in-memory cache) | `client.fetch_message_history(...)` — on-demand chunks, `src/pdo.rs:795` |
| Cross-device chat-state sync | Handle `MarkChatAsReadUpdate`, `PinUpdate`, `MuteUpdate`, `ArchiveUpdate`, `DeleteMessageForMeUpdate` |

### P3 — platform & extras

| Gap | Library API |
|---|---|
| macOS notifications (none today) | local notification center + wire the existing `set-badge` path |
| Logout (Relink only deletes files, never unregisters server-side) | `client.logout()` — `src/client/lifecycle.rs:1655` |
| Pairing code (link without QR) | `PairingCode` event / `src/pair_code.rs` |
| Reactions / edit / delete-for-everyone | `client.reaction()` — `features/reaction.rs:22`; `edit_message` — `src/client/messaging.rs:230`; `revoke_message` — `src/send/actions.rs:30` |
| Calls | The library ships a full voip stack (`IncomingCall`/`MissedCall`/`CallEndedElsewhere` events, `src/client/voip.rs`) — **your `Cargo.toml` does not enable the `voip` feature**. zapfast (voice+video 1:1) and oxidezap/client (1:1 voice+video, desktop+browser) are both built on it |
| Stickers/polls/newsletters/star/mute/archive/pin | `stickers.rs`, `polls.rs:69`, `newsletter.rs`, `chat_actions.rs` (archive/pin/mute/star) — all present in the pin |

## 4. Dependency notes

- Your pin `rev = e634d245…` is **exactly the rev `crmne/zapfast` pins today** ([zapfast Cargo.toml](https://github.com/crmne/zapfast/blob/main/Cargo.toml)), including the voip relay stack. Good choice.
- Upstream HEAD is [Jun 22, 2026 (`302d478`)](https://github.com/oxidezap/whatsapp-rust/commits/main) — a handful of perf/fix commits after your pin, including one breaking change (`#893` typed errors replacing `anyhow` in public APIs). Staying pinned is fine; revisit when zapfast moves.
- Features: you enable `sqlite-storage, tokio-transport, tokio-runtime, ureq-client, tokio-native`. zapfast adds `voip` (needed only when you tackle calls).

## 5. Suggested fix order

1. **Wiring pass (hours, no protocol risk):** handle `Error` + pairing-failure events in both HTMLs; real ticks from `ServerAck`/`Receipt`; `mark_chat_as_read` on open; `chatstate` send on typing; `presence().subscribe` on chat open; remove the hardcoded LID.
2. **Persistence pass:** fixed local port (or move persistence to Rust via IPC), fix unread double-count, dedup live messages, stop deleting `chats_cache.json` on relink before a successful re-pair, persist window size/theme through `save-settings`.
3. **Media receive** (download + render) → **media send** (upload + composer) → voice notes with played receipts.
4. **Pictures, group metadata, new-chat-by-number, on-demand history.**
5. **Notifications, badge, logout, calls (`voip`).**

`git init` first — with no VCS, every "fix" is a fresh regression risk.

## 6. Evidence index

- Local audit artifacts: [research/whatsapp-client-audit/notes-oxidezap-client-vs-zapfast.md](research/whatsapp-client-audit/notes-oxidezap-client-vs-zapfast.md)
- Baileys capability checklist: [github.com/whiskeysockets/Baileys](https://github.com/whiskeysockets/Baileys) (guide: baileys.wiki)
- oxidezap/client architecture: [docs/architecture.md](https://github.com/oxidezap/client/blob/main/docs/architecture.md), [docs/message-coverage.md](https://github.com/oxidezap/client/blob/main/docs/message-coverage.md), [docs/cli.md](https://github.com/oxidezap/client/blob/main/docs/cli.md)
- zapfast: [README](https://raw.githubusercontent.com/crmne/zapfast/main/README.md), [Cargo.toml](https://github.com/crmne/zapfast/blob/main/Cargo.toml), [AGENTS.md](https://github.com/crmne/zapfast/blob/main/AGENTS.md), [releases](https://github.com/crmne/zapfast/releases)
- whatsapp-rust upstream: [commits](https://github.com/oxidezap/whatsapp-rust/commits/main), [pinned commit](https://github.com/oxidezap/whatsapp-rust/commit/e634d245f71d66e2ae55f79ef714c4ca01615ed8)
