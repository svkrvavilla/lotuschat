# Lotus Chat

A native macOS WhatsApp desktop client built with **Rust** (`tao`, `wry`, and `whatsapp-rust`) featuring a VisionOS-inspired Liquid Glass interface and SQLite persistence.

---

## Features

* **Native Multi-Device WhatsApp Engine (`wa_backend.rs`)**: QR code and phone-number pairing, real-time messaging, media uploads/downloads, reactions, replies, polls, groups, statuses, stickers, and chat export.
* **SQLite Local Persistence & Search (`chat_db.rs`)**: Fast local storage with FTS5 full-text message search and LID/phone mapping.
* **Menu Bar Quick-Chat Panel (`panel.html`)**: Instant floating quick-reply dropdown from the macOS menu bar with unread badges and one-click expansion to the main window (`index.html`).

---

## Building & Running

```bash
cd lotus-chat
cargo test
```

Package the macOS application bundle:
```bash
./build_app.sh
```
