# Working notes — reference-client research: oxidezap/client vs crmne/zapfast

Research date: 2026-11-11. Method: GitHub web pages (repo pages, tree listings, raw files, docs/, releases, commit history). Purpose: feature checklist for the audit of the custom macOS WhatsApp client (Rust core on `oxidezap/whatsapp-rust` + HTML UI in wry/tao), which currently has QR pairing, text send/receive, HistorySync chat list, and receive-only typing/presence/receipts.

All evidence below was fetched live on 2026-11-11 unless noted. Evidence tiers: [1] repo source/docs on main (highest), [2] release notes (official), [3] README (official but marketing-facing; see provenance caveat for zapfast).

---

## A) oxidezap/client — https://github.com/oxidezap/client

### What it is
- Unofficial WhatsApp client in **Rust**, built on **whatsapp-rust** (same org: `oxidezap`). MIT. Not Tauri/Electron — its own multi-process design. README: "The WhatsApp connection lives in one background process, `oxidezapd` … `oxidezap` is the GPUI desktop window; it owns no session and starts the daemon when none is running." [1] https://github.com/oxidezap/client
- Architecture: daemon `oxidezapd` holds the session, owns the store (one SQLite file: device identity + Signal state + chat history), shows a tray icon, serves front ends over per-user local transport (Unix socket / Windows named pipe). Front ends: GPUI desktop window, CLI, and a **web front end** (same GUI compiled to WASM via trunk; WebGL default / WebGPU opt-in; page can run the whole client in-browser or attach to a daemon over a token-guarded loopback WebSocket bridge `--web`). [1] README + https://github.com/oxidezap/client/blob/main/docs/architecture.md
- Status (README): "Early. Pairing, chats with durable history, media, plugins and 1:1 voice and video calls work, on the desktop and in a browser."

### Repo structure [1]
- Root: `crates/` (workspace), `docs/` (30 docs + `investigations/`, `measurements/`), `examples/` (plugin examples `autoreply/`, `template/`), `xtask/` (web build, bundle checks, gh-pages publisher), `packaging/` (e.g. `packaging/linux/install-desktop.sh`).
- `crates/` listing (https://github.com/oxidezap/client/tree/main/crates): `audio`, `chat-store`, `cli`, `core`, `daemon`, `gui`, `ipc`, `logging`, `platform`, `plugin-abi`, `plugin-host`, `plugin-sdk`, `session`, `video`, `wire` — 15 crates.
- README crate table: `oxidezap-core` (domain types + daemon wire format), `oxidezap-audio` (capture/playback/Opus/waveforms), `oxidezap-video` (camera capture + H.264 encoding for calls), `oxidezap-chat-store` (SQLite history materialized from event stream, FTS5 search), `oxidezap-session` (connection, event stream, sends, store hydration), `oxidezap-ipc` (daemon↔front-end protocol), `oxidezap-daemon` (`oxidezapd`), `oxidezap-wire` (DTOs for scriptable front ends), `oxidezap-cli`, `oxidezap-gui` (GPUI + video decode, builds to WASM), `oxidezap-plugin-abi`/`-host`/`plugin` (wasm plugin system).
- Key docs: `architecture.md`, `roadmap.md`, `cli.md`, `message-coverage.md`, `plugin-abi.md`, `group-membership.md`, `media-recovery.md`, `mute-policy.md`, `multi-account-todo.md`, `call-performance.md`, `web.md`.

### Feature coverage (end-to-end), with evidence
| Feature | Status | Evidence |
|---|---|---|
| Pairing | QR + phone-number pairing code | README; cli.md: "`auth` prints the QR or the pairing code… `auth --phone <number>` asks the primary device for a phone-number pairing code" |
| Text send | Yes (reply-to, enqueue) | cli.md examples: `oxidezap-cli send text --to … --reply-to … --enqueue` |
| Media send | Yes; caption modal, re-encode of formats the recipient can't draw; known gaps (no crop/kind override, no jpegThumbnail poster, no downscale) | roadmap.md "Attachment editing still lacks cropping and a kind override…"; README "media" in status |
| Media receive/download | Yes; lazy media cache/download guards, cached-only offline access | message-coverage.md: "Business attachments are lazy and use the existing media cache/download guards, including cached-only access while offline" |
| Voice notes | Yes — record + send (Opus/OGG, waveforms), playback | architecture.md (oxidezap-audio: "capture, playback, Opus encoding, waveforms"); README web section: "A page records and sends voice notes wherever the browser has an Opus encoder" |
| Read receipts | Yes — receipts materialized in store; mark-read is an exposed action | architecture.md: chat-store "materializes the library's event stream into chats, messages, receipts and an FTS5 search index"; README plugin section: plugin may "send, mark read, show a typing indicator" |
| Typing indicators | Yes (send-side action exists; plugin capability gates it) | README Plugins section (same quote) |
| Presence | Not documented in sources read — 待证 (check crates/session or GUI) | — |
| Profile pictures | Yes — avatar-byte cache in GUI; CLI `profile` with `picture_status` (found/not_found/not_authorized/unchanged), fresh-URL lookup | cli.md "Profiles" section |
| Groups | Yes — create/invite via CLI; membership doc; announcement/locked handled | cli.md: `groups create`, `groups invite`; docs/group-membership.md; message-coverage.md group invites noted as textual projection only |
| Notifications | Tray icon only (daemon); desktop notifications not evidenced — 待证 | README Layout section |
| Calls | Yes — 1:1 voice AND video, desktop + browser (RTCPeerConnection, WebAudio, getUserMedia; relay in library `voip`); **group calls drawn but disabled** | README Status + "What a page cannot do" + Known limitations; cli.md: "calls, cameras and the codec rest on the library's `voip` feature"; `calls list` |
| Multi-session/multi-account | Partially — named profiles (`accounts add/use/remove`), "Each daemon can hold several local WhatsApp accounts"; multi-account V2 tracked in docs/multi-account-todo.md; one session per user | cli.md Accounts section; roadmap.md header |
| Polls | Send + vote via CLI; "Live tallies are not decrypted" in CLI | cli.md Limits: `poll list`, `poll vote` |
| Channels/newsletters | Join via CLI (`channels join --jid 123@newsletter`); channel message types/preview docs exist | cli.md; docs/channel-message-types.md, channel-previews.md |
| Business messages | Display-only projection (templates, interactive, lists, carousel bounded) | message-coverage.md |
| Message types displayed | "text, photos, video/video notes, audio/voice notes, stickers, documents, contacts, supported poll creations and system notices"; location/products/events/group invites/albums via textual placeholders | message-coverage.md |
| Search | FTS5 full-text | README crate table |
| Plugins | .wasm sandbox (no WASI), capability approvals (send/mark-read/typing gated) | README + architecture.md |
| i18n | English + Portuguese catalogs | architecture.md "UI languages" |

### UI
- GPUI desktop window (`oxidezap`), rem-scaled responsive layout, themes via gpui-component, fullscreen media viewer, QR pairing screen. Web front end = same crate to wasm32. CLI (`oxidezap-cli`): human tables / `--json` envelopes / `--events` NDJSON stream / `--read-only` / shell completion / `mcp` usage-spec for MCP hosts. [1] README, architecture.md, cli.md.

### Beyond a basic text-only client
- Media pipeline: buffered `Client::upload` (browser-compatible single HTTP method), media cache, lazy downloads; known web gap: CDN CORS preflight for uploads unverified (roadmap.md).
- Media decode/re-encode: photo re-encode for unsupported formats; animated GIF/WebP flattened to JPEG (roadmap: "An animated picture arrives as its first frame"); video decode in GUI incl. B-frame presentation-order indexing (`demux::Timeline`, roadmap).
- Calls stack: `oxidezap-audio` (cpal; Opus), `oxidezap-video` (nokhwa + OpenH264; getUserMedia + VideoEncoder on web, annexb), session `relay/` call transport, `whatsapp/calls/`.
- Durability/reconnect: store hydration from SQLite (OPFS on web), tab handover restarts session "a second or two of reconnecting, with nothing lost"; `SHUTDOWN_GRACE`; `exec::breathe` yielding (roadmap).
- Event-stream materialization into SQLite (chats/messages/receipts) with schema+migrations — architecture.md notes chat-store was "Extracted from whatsapp-rust".

---

## B) crmne/zapfast — https://github.com/crmne/zapfast

### What it is
- **"WhatsApp, native and fast."** WhatsApp client in **Rust with egui** (eframe/egui 0.36.2 via crmne forks) + **fastframe** framework; no browser engine. Companion-device link via whatsapp-rust. Linux/macOS/Windows; MIT; site zapfast.rocks; sibling of Spotifast; formerly FastsApp (renamed v0.13.0). Current version **0.21.1** (Cargo.toml). [1] https://raw.githubusercontent.com/crmne/zapfast/main/README.md + https://github.com/crmne/zapfast/blob/main/Cargo.toml
- Performance claim: opens <1s, ~200 MB idle RAM vs 1.13 GB for WhatsApp Web (README; older long README said 150 MB).

### ⚠ README provenance (important evidence-quality note)
- The repo page github.com/crmne/zapfast rendered during this research served an **older, long README** (pre-Oct-2026) whose "What it does not do yet" still listed "Calls … and group administration". That list is **stale**: commit `31eab01` "Shorten the README and point to zapfast.rocks" (Oct 4, 2026) and `9a7b2d8` "Restyle the README like Spotifast's…" (Oct 13, 2026) replaced it. Current main README (raw, verified): short, feature table pointing to zapfast.rocks. Calls shipped in **v0.20.0** release notes: "ZapFast 0.20.0 makes and answers WhatsApp calls: voice and video, one-to-one and, as an experiment, in groups." [1] https://github.com/crmne/zapfast/commits/main/README.md ; [2] https://github.com/crmne/zapfast/releases
- The old long README (as rendered) remains a useful 0.19-era feature inventory; its stale claims are superseded by releases v0.20.0/v0.20.1/v0.21.0/v0.21.1 and AGENTS.md.

### Repo structure [1]
- Single crate (not a workspace): `src/lib.rs` + `src/main.rs`, ~60 modules: subdirs `app/`, `archive/`, `audio/`, `backend/`, `call_audio/`, `demo/`, `ui/`; top-level modules include `account.rs`, `app_lock.rs`, `archive.rs`, `audio.rs`, `backend.rs`, `bidi.rs`, `calls.rs`, `call_audio.rs`, `call_diag.rs`, `call_tones.rs`, `camera.rs`, `emoji.rs`, `group_admin.rs`, `image_cache.rs`, `image_preview.rs`, `lottie.rs`, `markup.rs`, `mentions.rs`, `model.rs`, `new_group.rs`, `notify.rs`, `privacy.rs`, `proxy.rs`, `qr.rs`, `settings.rs`, `sticker_meta.rs`, `sticker_search.rs`, `theme.rs`, `timestretch.rs`, `transcript.rs`, `transport.rs`, `updates.rs`, `video.rs`, `video_rate.rs`, `voice.rs`, `wallpaper.rs` (https://github.com/crmne/zapfast/tree/main/src).
- Root also: `assets/` (i18n catalogs, icons, sounds), `contrib/omarchy/`, `docs/` (screenshots), `packaging/` (incl. `flatpak/`), `scripts/` (`render-demo.py`), `examples/` (`aec_replay.rs`), `tests/`, `AGENTS.md`, `CONTRIBUTING.md`, `DEMO.md`, `PACKAGING.md`, `rust-toolchain.toml`, `native-packages.yaml`.
- whatsapp-rust pinned to git rev `e634d245f71d66e2ae55f79ef714c4ca01615ed8`, features `["sqlite-storage","tokio-transport","tokio-runtime","ureq-client","tokio-native","voip"]` — Cargo.toml comments enumerate carried upstream PRs (pairing #1440, snapshot replay #1507, mute state #1537, favorite stickers #1538, favorite chats #1544, media re-upload #1648/#1653/#1659, typed send/edit/picture/poll APIs #1614/#1626/#1630/#1640, video pacing/FEC/recovery #1726–#1790, native relay RTC stack #1847).

### Feature coverage (end-to-end), with evidence
| Feature | Status | Evidence |
|---|---|---|
| Pairing | QR + phone-number code linking; recent history copied after link | README; old README "Links to your phone" |
| Text send | Formatted text (bold/italic/strike/code/lists/quotes), Enter/Shift+Enter, drafts, emoji autocomplete `:name`, `@` mentions | current README table; old README "Send messages" |
| Replies/reactions/edits/forwards/delete | All; delete-for-me syncs both ways via `chat_actions().delete_message_for_me` + `DeleteMessageForMeUpdate`, offline queue + barriers | AGENTS.md; v0.20.0 notes |
| Media send | Paste/drop/picker; staged in composer; captions; full-size review before send; progress + cancel; crop/rotate; pictures-as-documents; view-once photos; albums; motion photos | old README; v0.21.0 notes ("progress and cancel for attachments… full-size review"); AGENTS.md motion photo |
| Media receive/download | Auto-download ≤64 MB or on click (no limit on manual); photos/stickers/GIFs/voice/audio/locations/contacts/polls/link previews inline; videos+documents open in desktop apps; **expired media → `client.media_reupload().request(..)`** then one retry, else "No longer on WhatsApp's servers"; download deadline scales with size | old README "View attachments"; AGENTS.md 403/404/410 re-upload |
| In-app video playback | Yes since v0.21.x — "Play voice messages, videos, round video messages, GIFs, and animated stickers in place"; `src/video.rs` mp4 demux + openh264 + AAC (symphonia) + speed cycling w/ pitch-keeping timestretch | current README table; AGENTS.md `src/video.rs` |
| Voice notes | Play, seek, record, reply-with, send; 1x/1.5x/2x speed keeping pitch; loudness normalization; OGG/Opus in-process (`src/voice.rs`: ogg+opus+waveform+resampler); played receipts ("MarkPlayed" once per incoming voice message; works even with read receipts off) | old README "Voice messages"; AGENTS.md; v0.20.1 fix note |
| Read receipts | Full: per-recipient group ticks (gray=received-all, blue=read-all via `archive::receipts` least-advanced aggregation), cross-device read sync (`regular_low` app-state queue, one at a time, backoff 30s–15min, resume after reconnect), replies from other devices clear unread, privacy check before receipts in direct chats | old README "Read state across devices" + "Conversations"; AGENTS.md group delivery + read_sync |
| Typing indicators | Receive + send own typing; "Someone recording a voice message shows as recording, not typing"; excludes own linked devices | old README "Chats"/"Presence"; v0.21.0 #726 |
| Presence | Online, last-seen; clock badge for disappearing timers | old README "Presence" |
| Profile pictures | Downloaded (ureq), shown in chats/groups/notifications; full-size viewer (v0.21.0 #640); disk-cache fallback while refreshing (#661) | old README; v0.21.0 notes; AGENTS.md (Backend owns "profile pictures") |
| Groups | Members, sender names + sender pictures; create group (`groups().create_group`); full admin: add/remove/promote/demote participants, invite link get/reset, permissions (announce, locked, member-add, membership approval); announcement groups read-only for non-admins; rename/photo gated by admin role | AGENTS.md group_admin sections; v0.20.0 notes "group invite links and group management"; old README "Groups" |
| Notifications | Desktop notifications with chat picture, muted chats don't notify, click opens announced message, reading chat withdraws them, per-account naming, hidden window doesn't read; tray with unread badge; `src/notify.rs` + fastframe-notifications | old README "Desktop notifications"; current README Contributing note; v0.21.0 #731 |
| Calls | Voice 1:1 (stable), video 1:1 (alpha: 720p/25fps openh264, XOR FEC, rate adaptation 480–720p from RTCP/REMB), group calls experimental (`calls::GROUP_CALLS_ENABLED` since 0.20; own video freezes every few seconds — #592), call links joined via `voip().call_link`; ETSI ringback/ringtone synthesis; AEC3 echo cancellation + noise suppression + AGC2 (sonora/sonora-aec3, all-Rust); Calls page + call history filed as messages | v0.20.0/v0.21.1 release notes; AGENTS.md calls section (huge) |
| Multi-session / multi-account | Several WhatsApp numbers in one window/process; per-account folders `state/accounts/<id>/`, `cache/accounts/<id>/`; account switcher via avatar; hidden accounts don't send receipts | current README "Several numbers"; AGENTS.md architecture; commit 4ba39c6 (#334, Oct 3 2026) |
| Polls | Create (2–12 answers), vote, withdraw; decryption via `Client::polls()`; encrypted votes retained; phone-history backfill for missing baselines w/ backoff 30s–15min | old README "Polls"; AGENTS.md polls section |
| Stickers/GIF/emoji | Picker + search, recent/favorite stickers (synced both ways via `FavoriteStickerUpdate`/`schemas::FAVORITE_STICKER`), `.wastickers`/signal.art pack import incl. animated (WebP, Lottie rasterizer), GIF search (GIPHY key) | old README; AGENTS.md |
| Disappearing messages | Timers on outgoing incl. replies/attachments/edits/forwards; phone-side changes survive late history; on/off + timer UI (v0.21.0 #531) | old README; v0.21.0 notes |
| Privacy/locks | Locked chats behind code; app lock (PBKDF2 verifier); LID/privacy-id ↔ phone-number canonical chat mapping | current README; AGENTS.md |
| Storage | SQLCipher-encrypted archive (`archive.db`, key in OS keyring), raw protobuf kept per message (media keys live in it), plaintext migration; `session.db` device store; attachments/avatars in cache | old README "Local storage"; AGENTS.md archive section |
| Export | Chat export as text or ZIP with attachments (v0.21.0 #664) | current README table; release notes |
| Themes/i18n | Light/dark/system/JSON palettes, Omarchy follow; 11 languages incl. zh-Hans/zh-Hant, RTL (Hebrew/Arabic) via bidi run reordering | current README; old README |
| Explicitly not done | Channels/communities/newsletters, status posts (per old README; current README defers gap list to zapfast.rocks/what-is-zapfast/) | old README "What it does not do yet" (calls/group-admin items there are stale) |

### UI
- egui/eframe single window: navigation rail (Chats, Calls, Starred, Archived, Locked, Settings, account switcher), chat list with chips (unread/private/group/favorites) + search, conversation pane with bubbles/reactions/albums, composer with attachment strip, emoji/GIF/sticker panel, chat info side panel, full-window media viewer, Calls page, Settings; macOS traffic-lights integration; demo mode (`--demo`, `--demo-tour`) with sample chats and screenshot/tour tooling. [1] AGENTS.md architecture + README Developing.

### Beyond a basic text-only client (zapfast)
- Media pipeline: download with size-scaled deadlines, 403/404/410 → `media_reupload()` phone re-upload, sticker pace limiting, motion-photo child clips, non-MP4 videos sent as documents.
- Media decryption: attachment keys retained in raw protobuf rows of the encrypted archive.
- Reconnection/sync recovery: `fastframe-power` sleep/wake reconnect (Linux/Windows), self-healing dead socket (#764), app-state conflict recovery via whatsapp-rust (fresh snapshot request), serialized private-read queue with 30s–15min backoff that resumes after reconnect, pending delete-for-me retries, group metadata rate-limit backoff (2 per 5s tick, 30s doubling ×7).
- Audio stack: fastframe-audio (PipeWire direct on Linux), rodio decode/mix, opus+ogg voice codec, timestretch for playback speed, call AEC3 chain.
- Video: in-message mp4/openh264 decode, camera capture (linuxvideo/nokhwa) + openh264 encode, `video_rate.rs` congestion control.
- Receipt aggregation: per-recipient least-advanced group ticks, never promote from one reader, trust phone aggregate for history.
- History: on-demand older history from phone (`Client::fetch_message_history`, ON_DEMAND chunks), archive paged first, gap repair (`ReloadHistory`).

---

## Cross-cutting: what both do that the audited app (text-only) does not
1. Media send/receive end-to-end: upload to CDN, download w/ cache, decryption with per-message media keys (zapfast keeps raw protobuf for keys; oxidezap uses library media paths), re-upload on expiry (zapfast `media_reupload`).
2. Voice notes: record (Opus/OGG), waveform, playback (+speed), played receipts.
3. Read-receipt **send** logic incl. cross-device sync and group per-recipient aggregation (audited app is receive-only).
4. Typing **send** (both) and presence display.
5. Notifications with avatars/mute rules/click-through; tray + unread badge.
6. Calls (oxidezap 1:1 voice+video incl. web; zapfast 1:1 + experimental group, AEC3, rate adaptation) — all on whatsapp-rust's `voip` feature.
7. Durable encrypted stores (SQLCipher / SQLite+OPFS) with migrations, FTS search (oxidezap), export (zapfast).
8. Reconnection/session-survival logic (daemon survival, tab handover, wake reconnect, sync-recovery queues with backoff).
9. Group administration beyond membership display (zapfull admin surface; oxidezap create/invite).
10. Polls, stickers, disappearing timers, view-once, business-template projection, multi-account.

## 待证 (not located; would need code-level checks)
- oxidezap/client: presence UI, desktop (non-tray) notifications, media re-upload handling, group admin depth (beyond create/invite) — check `crates/session/src/whatsapp/`, `crates/gui/src/`, `docs/media-recovery.md`.
- zapfast: whether status ("stories") reception exists at all (old README says no).
- Whether github.com's rendered README discrepancy was a fetch-cache artifact vs. a non-main default branch (raw main + commit history were used as authority).

## Source URLs
- https://github.com/oxidezap/client (README)
- https://github.com/oxidezap/client/tree/main/crates (crate listing)
- https://github.com/oxidezap/client/tree/main/docs (docs listing)
- https://github.com/oxidezap/client/blob/main/docs/architecture.md
- https://github.com/oxidezap/client/blob/main/docs/message-coverage.md
- https://github.com/oxidezap/client/blob/main/docs/roadmap.md
- https://github.com/oxidezap/client/blob/main/docs/cli.md
- https://github.com/oxidezap/client/tree/main/examples
- https://github.com/crmne/zapfast (repo page; note: rendered an older README revision during this run)
- https://raw.githubusercontent.com/crmne/zapfast/main/README.md (current README)
- https://github.com/crmne/zapfast/commits/main/README.md (README provenance)
- https://github.com/crmne/zapfast/tree/main/src (module listing)
- https://github.com/crmne/zapfast/blob/main/Cargo.toml (deps, whatsapp-rust pin + features)
- https://github.com/crmne/zapfast/blob/main/AGENTS.md (architecture + feature internals)
- https://github.com/crmne/zapfast/releases (v0.20.0, v0.20.1, v0.21.0, v0.21.1 notes)
