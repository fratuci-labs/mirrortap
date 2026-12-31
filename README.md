# mirrortap

**`mirrortap`** is an independent, open-source, **strictly read-only (*Read-Only by Design*)** multichannel messaging gateway written in 100% pure Go (`CGO_ENABLED=0`) — distributed as a single portable binary for **Linux, macOS, Windows**, and as an **Android APK** running the same Go core in a local `ForegroundService`.

It passively taps messaging/chat events from multiple platforms and forwards them in a unified JSON format to any HTTP Webhook endpoint, with optional **speech-to-text audio transcription** (two-phase async or sync), **strict zero-media webhook output**, **pure-regex password & credential redaction**, and **ephemeral local audio relay**.

> **Disclaimer, Account Ban Risk & Limitation of Liability ([DISCLAIMER.md](DISCLAIMER.md))**
>
> `mirrortap` is an independent, unofficial open-source utility provided **"AS IS"** with **no affiliation, partnership, or endorsement** from Meta Platforms/WhatsApp, Telegram, Discord, Slack, or any e-mail provider.
>
> - **Account Ban Risk**: Unofficial multi-device / userbot connectors (such as WhatsApp QR/PairPhone and Telegram MTProto) may violate platform Terms of Service and **can result in temporary suspension or permanent banning of your account or phone number**.
> - **Zero Liability**: **The authors, maintainers, and contributors assume NO responsibility or liability whatsoever for account bans, number blocks, service interruptions, or any direct, indirect, financial, or operational damages or losses.** You use this software strictly at your own sole risk and are solely responsible for legal, privacy, and platform ToS compliance.
> - **PT-BR**: *Os autores e colaboradores não se responsabilizam por banimentos/bloqueios de contas ou números, nem por quaisquer prejuízos ou danos diretos/indiretos decorrentes do uso deste software. O uso ocorre integralmente por conta e risco do usuário. Leia [DISCLAIMER.md](DISCLAIMER.md).*

---

## Key Features

- **100% Go (`CGO_ENABLED=0`)**: Single portable binary powered by `modernc.org/sqlite` (pure-Go SQLite WAL), pure-Go WebSockets, pure-Go IMAP4rev1, embedded fallback root CAs, and optional dynamic DNS (`--dns-file` for Android/containers).
- **Read-Only by Design**: Zero write/send/reply/mark-read/presence/edit/delete code paths across all 5 drivers.
- **5 Passive Channels** (with independent **direct 1:1** vs. **all/selected groups** routing & read-only group discovery):
  1. **WhatsApp** (`whatsapp`): Multi-device via `go.mau.fi/whatsmeow`, pairing via QR Code or 8-digit `PairPhone` code, reconnect supervisor, LID↔PN canonicalization, edit decryption, revocations, configurable history sync (`-1` realtime-only by default).
  2. **Telegram** (`telegram`): MTProto via `gotd/td` (captures all 1:1 chats & groups), QR Code or phone login + 2FA SRP, SQLite session storage, offline catch-up via `updates.getDifference` + persisted `pts`.
  3. **Discord** (`discord`): Pure-Go Gateway v10 WebSocket (`IDENTIFY` / `RESUME` with persisted `session_id` + `seq`) and passive REST polling (`?after=<snowflake>`).
  4. **Slack** (`slack`): Pure-Go Socket Mode WebSocket (`apps.connections.open`) and passive REST polling (`conversations.history?oldest=<ts>`).
  5. **E-mail IMAP** (`imap`): Pure-Go IMAP4rev1 using **exclusively `EXAMINE` + `BODY.PEEK[]`** (never alters `\Seen`), RFC 6154 `\Sent` auto-discovery, Modified UTF-7 & RFC 2047 decoding (UTF-8 / ISO-8859-1 / Windows-1252), and initial history sync cursor seeding.
- **Configurable Privacy & Audio Pipeline** (all toggleable globally and per-channel):
  - **Local Offline Whisper (On-Demand Model Download) + Two-Phase Async Transcription**:
    - Built-in `whisper_local` provider downloads **`small-q5_1`** (`ggml-small-q5_1.bin`, ~181 MB) + **Silero VAD** (`ggml-silero-v5.1.2.bin`, 0.9 MB) strictly **on demand** with SHA-256 verification whenever local transcription is enabled (APK/binary stays compact — zero model baked in!).
    - Automatically hibernates `whisper-server` after 5 minutes of inactivity to release RAM. On Android, an internal loopback bridge decodes OGG/Opus via NDK `libmirrortap_opusdec.so` (with `MediaExtractor`+`MediaCodec` fallback) and manages NDK `libwhisper_server.so`.
    - Also supports `openai_compatible` HTTP APIs (OpenAI / Groq / faster-whisper) and custom `command` CLIs.
    - Emits `message.created` immediately with `transcription.status: "pending"` (zero real-time latency), then emits a correlated `message.transcribed` event pointing back via `target_message_id` + original `occurred_at`. Also supports `sync` mode.
  - **Voice-Only In-RAM Base64 (`send_voice_base64: true`, `voice_only: true`, 5 MiB cap)**: By default, captures **strictly native protocol voice notes / PTT** (`<= 5 MiB`) directly in RAM, emits `"is_voice": true`, `"audio_base64"`, and `"audio_mime"` in the webhook JSON, and immediately zeroes the audio buffer in memory — **zero temporary audio files ever touch disk** (non-PTT `.mp3`/`.wav` attachments are never downloaded).
  - **Zero-Media Webhook Output (`zero_media.enabled: true`)**: When enabled, downloads zero audio bytes and guarantees zero media blobs/URLs leave the webhook (and optionally strips `attachments`).
  - **Pure-Regex Password & Credential Redaction (`redaction`)**: Linear-time Go RE2 regexes (ReDoS-proof) masking passwords (PT/EN), URL credentials, `Authorization`/Bearer headers, JWTs, PEM private keys, AWS/GCP/OpenAI/Anthropic/Stripe/GitHub/GitLab/Slack/Discord/Telegram/Azure API keys, `.env` lines, optional OTP/2FA codes, plus custom user regex rules.
- **Zero-Message-Persistence Delivery by Default**:
  - `delivery.mode: "passthrough"` *(default)*: 100% RAM stateless pass-through with short in-memory retries (1s/2s/4s) and immediate RAM buffer zeroing — **zero message content is ever written to SQLite** (`mirrortap.sqlite` persists strictly protocol sessions, cursors, and settings).
  - `delivery.mode: "outbox"` *(optional)*: Deduplicated SQLite outbox with exponential backoff + jitter; **deletes rows immediately after HTTP 2xx** (`delete_on_delivery: true`).
- **Local Mini-UI (`127.0.0.1:8787`)**: Embedded 2-tab web UI (**Entrada** for channels/pairing/direct-vs-selected-groups filters; **Saída** for destination webhook, delivery mode, zero-media, on-demand Whisper models, regex redaction tester, and outbox/errors). Refuses non-loopback bind unless `--allow-remote` is explicitly passed.
- **Android App (`android/`)**: Native Kotlin + Jetpack Compose wrapper running `libmirrortap.so`, NDK `libwhisper_server.so`, and NDK `libmirrortap_opusdec.so` inside a `ForegroundService` (`dataSync`) with live DNS sync across Wi-Fi/cellular transitions, on-demand Whisper model downloads, and an embedded loopback-locked WebView.

---

## Quick Start

```bash
# 1. Build (100% Go, CGO_ENABLED=0)
make build

# 2. Run with local Mini-UI at http://127.0.0.1:8787
./bin/mirrortap \
  --webhook-url https://your-endpoint.example.com/webhook \
  --webhook-secret my-shared-secret

# Or run from a YAML/JSON config file
cp configs/mirrortap.example.yaml mirrortap.yaml
./bin/mirrortap --config mirrortap.yaml
```

### Build Tags (Optional Lean Binaries)

By default, all 5 drivers are compiled in. To exclude unused connectors, pass any combination of opt-out build tags:

- `no_whatsapp`
- `no_telegram`
- `no_discord`
- `no_slack`
- `no_imap`

```bash
# Example: WhatsApp only
CGO_ENABLED=0 go build -tags "no_telegram no_discord no_slack no_imap" -o bin/mirrortap-lean ./cmd/mirrortap
```

### Cross-Compilation (Linux, macOS, Windows & Android)

```bash
make test         # CGO_ENABLED=0 go test -v ./...
make build-all    # Linux/macOS/Windows amd64 + arm64 binaries in dist/
make macos-app    # Native universal macOS MirrorTap.app (.dmg & .zip) in dist/
make android-test # Android Kotlin unit tests
make android-apk  # Builds arm64-v8a & x86_64 Go + NDK Whisper/Opus libs + Android APK in dist/
```

---

## Unified Webhook JSON Contract

### Standard Message Event (`message.created`, `message.edited`, `message.deleted`)

```json
{
  "channel_type": "whatsapp",
  "channel_id": "ch_main",
  "event_type": "message.created",
  "message_id": "3EB0ABC123",
  "target_message_id": "",
  "thread_id": "5511999990000@s.whatsapp.net",
  "is_group": false,
  "subject": "",
  "direction": "inbound",
  "sender_id": "5511999990000",
  "sender_name": "Contact Name",
  "body_text": "Message text or media caption",
  "occurred_at": "2026-12-31T12:00:00Z",
  "is_voice": true,
  "audio_base64": "T2dnUwACAAAAAAAA...",
  "audio_mime": "audio/ogg; codecs=opus",
  "attachments": [
    {
      "kind": "audio",
      "mime_type": "audio/ogg; codecs=opus",
      "file_name": "voice.ogg",
      "size_bytes": 18432,
      "duration_seconds": 12,
      "is_voice": true
    }
  ]
}
```
*(Non-voice audio attachments like `.mp3` files and voice notes `> 5 MiB` are never downloaded and omit `audio_base64` / `audio_mime`. When `zero_media.enabled: true` or `send_voice_base64: false`, `audio_base64` and `audio_mime` are also omitted.)*

### Asynchronous Audio Transcription Event (`message.transcribed`)

When `transcription.enabled: true` and `transcription.dispatch_mode: "async"`, `mirrortap` delivers `message.created` immediately (with `"transcription": {"status": "pending", ...}`) and then delivers the correlated transcript once ready:

```json
{
  "channel_type": "whatsapp",
  "channel_id": "ch_main",
  "event_type": "message.transcribed",
  "message_id": "3EB0ABC123:transcript",
  "target_message_id": "3EB0ABC123",
  "thread_id": "5511999990000@s.whatsapp.net",
  "is_group": false,
  "subject": "",
  "direction": "inbound",
  "sender_id": "5511999990000",
  "sender_name": "Contact Name",
  "body_text": "Transcribed voice message text.",
  "transcript": "Transcribed voice message text.",
  "occurred_at": "2026-12-31T12:00:00Z",
  "transcribed_at": "2026-12-31T12:00:04Z",
  "transcription": {
    "status": "completed",
    "language": "pt",
    "mime_type": "audio/ogg; codecs=opus",
    "duration_seconds": 12,
    "provider": "openai_compatible",
    "model": "whisper-1"
  }
}
```

### HTTP Delivery Headers

Every outgoing `POST` includes:

- `Content-Type: application/json`
- `X-Hub-Signature-256: sha256=<hmac-sha256-hex-of-raw-body>` *(when `webhook.secret` is set)*
- `Authorization: Bearer <webhook-secret>` *(enabled by default; disable with `send_bearer_auth: false`)*
- `Idempotency-Key: <channel_id>:<message_id>:<event_type>`

---

## Verifying `X-Hub-Signature-256`

### Go
```go
mac := hmac.New(sha256.New, []byte(secret))
mac.Write(rawBody)
expected := "sha256=" + hex.EncodeToString(mac.Sum(nil))
valid := hmac.Equal([]byte(strings.ToLower(r.Header.Get("X-Hub-Signature-256"))), []byte(expected))
```

### Node.js
```js
import crypto from "node:crypto";

export function verifyMirrorTap(rawBody, headerSig, secret) {
  const expected = "sha256=" + crypto.createHmac("sha256", secret).update(rawBody).digest("hex");
  const a = Buffer.from((headerSig || "").toLowerCase());
  const b = Buffer.from(expected);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}
```

### Python
```python
import hashlib, hmac

def verify_mirrortap(raw_body: bytes, header_sig: str, secret: str) -> bool:
    expected = "sha256=" + hmac.new(secret.encode(), raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest((header_sig or "").lower(), expected)
```

---

## Environment Variables (`MIRRORTAP_*`)

| Variable | Description | Default |
|---|---|---|
| `MIRRORTAP_LISTEN` | HTTP listen address | `127.0.0.1:8787` |
| `MIRRORTAP_ALLOW_REMOTE` | Allow non-loopback bind | `false` |
| `MIRRORTAP_NO_UI` | Disable local web UI | `false` |
| `MIRRORTAP_DATA_DIR` | Directory for SQLite sessions/cursors/outbox | `./data` |
| `MIRRORTAP_WEBHOOK_URL` | Global destination webhook URL | *(empty)* |
| `MIRRORTAP_WEBHOOK_SECRET` | Shared secret for HMAC-SHA256 & Bearer | *(empty)* |
| `MIRRORTAP_DELIVERY_MODE` | `passthrough` (RAM-only) or `outbox` | `passthrough` |
| `MIRRORTAP_SEND_VOICE_BASE64` | Send native PTT voice notes inline in RAM via `audio_base64` | `true` |
| `MIRRORTAP_VOICE_ONLY` | Restrict audio binary capture strictly to native PTT/voice notes | `true` |
| `MIRRORTAP_MEDIA_MAX_MB` | Maximum voice-note byte cap in MiB | `5` |
| `MIRRORTAP_ENABLE_AUDIO_RELAY` | Optional legacy temporary `/media/<id>` relay | `false` |
| `MIRRORTAP_ZERO_MEDIA_OUTPUT` | Force zero media blobs/URLs in webhook JSON | `false` |
| `MIRRORTAP_TRANSCRIPTION_ENABLED` | Enable audio speech-to-text | `false` |
| `MIRRORTAP_TRANSCRIPTION_PROVIDER` | `whisper_local`, `openai_compatible`, or `command` | `whisper_local` |
| `MIRRORTAP_WHISPER_MODEL_DIR` | Directory for on-demand downloaded GGML models | `<data_dir>/models` |
| `MIRRORTAP_WHISPER_IDLE_SEC` | Seconds before local `whisper-server` hibernates RAM | `300` |
| `MIRRORTAP_TRANSCRIPTION_ENDPOINT` | OpenAI-compatible STT URL | OpenAI Whisper URL |
| `MIRRORTAP_TRANSCRIPTION_API_KEY` | STT API key | *(empty)* |
| `MIRRORTAP_REDACT_SECRETS` | Pure-regex password/credential redaction | `true` |
| `MIRRORTAP_REDACT_OTP` | Also mask contextual 2FA/OTP codes | `false` |
| `MIRRORTAP_TELEGRAM_API_ID` | Telegram MTProto App ID | `0` |
| `MIRRORTAP_TELEGRAM_API_HASH` | Telegram MTProto App Hash | *(empty)* |
| `MIRRORTAP_DNS_SERVERS` | Custom DNS servers (comma-separated) | *(system)* |
| `MIRRORTAP_DNS_FILE` | Dynamic DNS file watched by mtime | *(empty)* |

---

## License

MIT License — see [LICENSE](LICENSE).
