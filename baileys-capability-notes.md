# Baileys Capability Checklist — Working Notes (for Lotus Chat audit)

Date: 2026-11-11. Researcher run on https://github.com/whiskeysockets/Baileys (whiskeysockets/Baileys, current main).

## Evidence base (important caveat)

- Repo README (https://github.com/whiskeysockets/Baileys) is minimal: describes Baileys as "a WebSockets-based TypeScript library for interacting with the WhatsApp Web API", notes 7.0.0 breaking changes (https://whiskey.so/migrate-latest), and states "The new guide is posted at https://baileys.wiki".
- The repo's `docs/` folder contains ONLY generated TypeDoc site files (`.nojekyll`, `404.html`, `index.html`), verified via GitHub API `contents/docs`. There are no hand-written markdown docs in the repo.
- Therefore the guide = https://baileys.wiki (Mintlify-hosted), and its API Reference section mirrors the TypeDoc build. All pages below were fetched and read on 2026-11-11. Wiki sitemap confirms page list (https://baileys.wiki/sitemap.xml, https://baileys.wiki/llms.txt).

## Checklist by group (method names + evidence URL)

### 1. Messaging
- All sends via `sock.sendMessage(jid, content, options?)`; `AnyMessageContent`: text, quote/reply (`quoted`), mentions, forward (`forward`), location, contacts (vCard), reaction (send/remove via empty text), pin message (type 1/0), polls (+ `toAnnouncementGroup`), link previews (optional dep), disappearing messages / `ephemeralExpiration`. → https://baileys.wiki/messaging/sending-messages
- Media: `WAMediaUpload` = Buffer | {url} | {stream} for image/video/audio/document/sticker; GIFs as mp4 + `gifPlayback`; `ptv` video notes; `viewOnce`; auto thumbnails via jimp/sharp/ffmpeg. Download: `downloadMediaMessage(msg,'stream'|'buffer',…,{reuploadRequest})`. Expired media re-upload: `sock.updateMediaMessage(msg)`. → https://baileys.wiki/messaging/media-messages
- Edits: `edit` field + new content; delete for everyone: `delete` + key. → https://baileys.wiki/messaging/message-actions
- Retries: `getMessage` SocketConfig callback (re-encrypt/resend; "This message took a while" otherwise), `sendRetryRequest`, `messageRetryManager` (RetryCounter/RetryStatistics/RetryReason in API ref). → https://baileys.wiki/concepts/data-store + makeWASocket API ref
- Sticker sending is a first-class `AnyMessageContent` type (media-messages page: WAMediaUpload works "across image, video, audio, document, and sticker messages").

### 2. Presence & receipts
- Read receipts: `sock.readMessages(keys)` — per-key, cannot mark whole chat at once (message-actions page); receiving receipts via `messages.update` with `update.status` 1=sent 2=received 3=read 4=played. → https://baileys.wiki/messaging/message-actions + https://baileys.wiki/concepts/events
- Typing/composing: `sock.sendPresenceUpdate('composing'|'recording'|'paused'|'available'|'unavailable', jid)`; expires ~10s, must re-send. → https://baileys.wiki/features/presence
- Subscribe: `sock.presenceSubscribe(jid)` → `presence.update` event with per-participant lastKnownPresence + lastSeen. → https://baileys.wiki/features/presence
- Privacy toggles incl. `updateReadReceiptsPrivacy('all'|'none')`. → https://baileys.wiki/features/privacy

### 3. Chats
- Persistence: library is stateless, no built-in store (`makeInMemoryStore` removed in v7); you build chat list from `messaging-history.set` (chats/contacts/messages, isLatest, progress), then `chats.upsert/update/delete`, `contacts.upsert/update`. `chats.update` carries unread-count changes. → https://baileys.wiki/concepts/data-store + https://baileys.wiki/concepts/events
- `sock.chatModify(mod, jid)`: archive, mute (ms/null), markRead true/false, clear (delete-for-me), delete chat, pin, star. Warning: malformed update can log out all devices. → https://baileys.wiki/messaging/chat-management
- History on demand: `sock.fetchMessageHistory(50, oldestKey, ts)` → `messaging-history.set`; `syncFullHistory` + desktop browser preset for full history. → https://baileys.wiki/advanced/history-sync

### 4. Contacts & profiles
- `sock.profilePictureUrl(jid, 'image'?)` (low/high res), `sock.fetchStatus(jid)`, `sock.getBusinessProfile(jid)`, `sock.onWhatsApp(jid)` (existence/LID), `sock.updateProfileName/Status/Picture`, `sock.removeProfilePicture`. → https://baileys.wiki/messaging/chat-management
- Statuses/stories: send via `sock.sendMessage` with `broadcast: true`, `statusJidList`, `backgroundColor`, `font`. → https://baileys.wiki/features/broadcasts-stories
- Contacts write: `addOrEditContact`, labels (`addChatLabel`/`addMessageLabel`) — makeWASocket API ref.

### 5. Groups
- `groupCreate`, `groupParticipantsUpdate` (add/remove/promote/demote), `groupUpdateSubject`, `groupUpdateDescription`, `groupSettingUpdate` (announcement/locked/…), `groupLeave`, `groupInviteCode`, `groupRevokeInvite`, `groupAcceptInvite`, `groupGetInviteInfo`, `groupAcceptInviteV4`, `groupMetadata`, `groupFetchAllParticipating`, join-request list/approve (`groupRequestParticipantsList/Update`), `groupToggleEphemeral`, `groupMemberAddMode`, `cachedGroupMetadata` hook. Events: `groups.upsert/update`, `group-participants.update`. → https://baileys.wiki/features/groups
- Communities also supported (`communityCreate`, `communityLinkGroup`, etc.) — makeWASocket API ref.

### 6. Channels / newsletters
- No guide page; API surface in TypeDoc (makeWASocket return, https://baileys.wiki/api-reference/functions/makeWASocket): `newsletterCreate`, `newsletterFollow`/`newsletterUnfollow`, `subscribeNewsletterUpdates`, `newsletterMetadata`, `newsletterFetchMessages`, `newsletterMute`/`newsletterUnmute`, `newsletterReactMessage`, `newsletterUpdate(Name|Description|Picture)`, `newsletterRemovePicture`, `newsletterSubscribers`, `newsletterAdminCount`, `newsletterChangeOwner`, `newsletterDemote`. Types: `NewsletterMetadata`, `NewsletterCreateResponse`, `NewsletterUpdate`, `NewsletterViewRole`; helpers `encodeNewsletterMessage`, `isJidNewsletter`.

### 7. Calls
- `call` event with `WACallEvent[]` (status offer/accept/reject/timeout), `sock.rejectCall(id, from)`, `sock.createCallLink('video'|'audio')`. → https://baileys.wiki/advanced/calls

### 8. Session management
- QR (connection.update `qr` field; `printQRInTerminal` deprecated) → https://baileys.wiki/authentication/qr-code; pairing code `sock.requestPairingCode(phone)` → https://baileys.wiki/authentication/pairing-code; session persistence `useMultiFileAuthState` (dev-only) / custom `AuthenticationState`, `makeCacheableSignalKeyStore`, `sock.logout()`, `DisconnectReason.loggedOut` reconnect logic → https://baileys.wiki/authentication/session-management + https://baileys.wiki/concepts/events.

## Known limitations (documented)
1. Calls: "Baileys cannot accept or carry voice/video calls. Rejecting is the only supported action for incoming calls." → https://baileys.wiki/advanced/calls
2. Read receipts must be sent per message key, not per chat → message-actions.
3. Stateless: no built-in chat/message/contact store; `makeInMemoryStore` removed in v7 → data-store.
4. Broadcast lists must be created in the mobile app first; cannot be created via API (chatModify delete supported) → broadcasts-stories.
5. Link previews require optional dependency; GIFs not natively supported (mp4 workaround); audio needs ffmpeg/opus conversion → media-messages / sending-messages.
6. Media expires on WhatsApp servers; re-upload via `updateMediaMessage` → media-messages.
7. Malformed `chatModify` can force logout on all devices → chat-management.
8. Group sends trigger participant-list fetches → rate limit/ban risk without `cachedGroupMetadata` → FAQ.
9. Unofficial library, ToS/ban risk, no Mobile API; LID migration mandatory in 7.x → README + https://baileys.wiki/faq.

## Gap vs Lotus Chat app (shared context: app has QR pairing, text send/receive, HistorySync chat list, receive-only typing/presence/receipts)
Missing vs this checklist: media send/download + stickers; edits; deletes; reactions; message pin; polls; read-receipt sending (readMessages); typing/composing send (sendPresenceUpdate); presence subscribe; chat pin/mute/archive/star/markRead; unread counts beyond HistorySync; profile pictures/business profiles/status text; stories; group metadata/participants/invites; newsletters; call events (offer/reject); logout; retry handling (getMessage).

## 待证 / follow-ups
- Newsletter methods are documented only in the TypeDoc API reference, not the guide — behavior details (e.g., required params) would need source inspection in src/ (e.g. src/Socket/newsletter.ts) or Example/ folder.
- Status/stories receive side (viewing others' statuses) is not covered by a guide page; likely via `status@broadcast` JID handling — unverified.
