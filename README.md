# 🇰🇷 HaruSori — AI Korean Tutor Bot for Uzbek Learners

[![CI](https://github.com/ymukhsin/korean-ai-tutor-bot/actions/workflows/ci.yml/badge.svg)](https://github.com/ymukhsin/korean-ai-tutor-bot/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.11.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Telegram](https://img.shields.io/badge/Telegram-Bot-26A5E4?logo=telegram&logoColor=white)](https://core.telegram.org/bots)

**HaruSori** is an AI-powered Telegram Korean tutor for Uzbek-speaking learners. Users send Korean text, textbook screenshots, PDFs, or Korean voice notes to get natural Uzbek explanations, grammar breakdowns, native rewrites, and Korean pronunciation audio — plus on-demand and daily **08:30 KST** dual-voice Korean podcasts (Beginner 1B–2A / Intermediate 2B–3A), **TOPIK II** quiz polls, and personal vocabulary drills.

Built with **python-telegram-bot** (`21.10` with `job-queue`), **Google GenAI** (5-model Gemini Flash rotation + native multi-speaker audio), **edge-tts** (Korean pronunciation & podcast voice fallback), and **PostgreSQL (Neon)** via **psycopg**.

---

## ✨ Key Features

### 3-Layer Navigation UX

1. **Layer 1 — Core `/` Menu (6 commands):**

   | Command | Menu description |
   | --- | --- |
   | `/start` | Asosiy menyuni ochish |
   | `/podcast` | 2 kishilik koreyscha podkast |
   | `/quiz` | TOPIK II test savoli |
   | `/tts` | Koreyscha matn yoki rasm talaffuzi |
   | `/drill` | So'zlar ro'yxatidan shaxsiy test |
   | `/help` | Qisqa yo'riqnoma |

   `/stop`, `/resume` and `/cancel` remain registered as silent aliases (not shown in the menu); `/stats` and `/broadcast` stay hidden and admin-only.

2. **Layer 2 — Persistent Bottom Keyboard (`ReplyKeyboardMarkup`)** — 5 always-visible buttons: `🎧 Podcast`, `📝 Quiz`, `🔊 Pronunciation`, `📚 Drill`, `⚙️ Settings`. Button taps are routed at the very top of the text/photo handler (before any pending input state, cooldown, or Gemini call), so labels are never sent to the model. `/start` sends the welcome with the share button, then `"👇 Quyidagi tugmalardan foydalaning:"` with the persistent keyboard.

3. **Layer 3 — Inline Action Buttons:**
   - `⚙️ Settings` — daily-lessons toggle (`settings:toggle_daily`) and podcast level selector (`settings:level:beginner` / `settings:level:intermediate`); changes are saved to `subscribers` and the keyboard updates in place.
   - `❌ Bekor qilish` (`action:cancel`) on the `/tts` and `/drill` waiting prompts.
   - `🐢 0.8x sekinroq` (`slowtts:<token>`) under `/tts` and explanation voice notes — zero Gemini cost; re-synthesizes with `ko-KR-SunHiNeural`, `rate="-20%"`, `pitch="+0Hz"`. Tokens are cached in RAM for 1 hour (`SLOW_TTS_CACHE`, max 300 entries, 300-char Korean text cap).
   - `🔄 Keyingi savol` (`quiz:next`) under every TOPIK quiz poll.
   - `🎙 Xato so'zlarni tinglash` (`drill:listen_missed`) above the finish button on `/drill` results when there are missed words — sends a new voice message with the missed words (`ko-KR-SunHiNeural`, `rate="-10%"`) without touching the results message.

### Learning Features

- **Text & Screenshot Analysis:** Send any Korean sentence or lesson screenshot to receive an Uzbek translation, grammar breakdown (e.g., `-거든요`, `-는 바람에`, `-다 보면`), 3–5 vocabulary items, and a background Korean pronunciation voice note (`ko-KR-HyunsuMultilingualNeural`). Plain-text queries (`<= 500` chars) are cached in memory for 1 hour (`EXPLAIN_CACHE`, max 200 entries).
- **Voice Coach:** Send a Korean `.ogg` voice message (up to `3 MB`) for transcription, Uzbek feedback on grammar/particles/pronunciation, a natural native Korean rewrite, and shadowing audio.
- **Pronunciation (`/tts`):** Text, photo (OCR via Gemini Vision with Hangul validation, 300-char cap), or interactive mode (send a message or photo after `/tts`, cancel via the inline button or `/cancel`).
- **Personal Drill (`/drill`):** Send a vocabulary list as text, photo, or PDF (up to 8 MB, 5 pages, 6000 chars extracted); Gemini extracts up to 60 words with Uzbek translations and extra distractors. Each round has up to 20 questions with 2×2 `A/B/C/D` inline answer buttons; wrong answers are collected for a missed-word retry round, and finish buttons end the session.
- **Dual-Voice Korean Podcast (`/podcast` & 08:30 KST Daily Drop):**
  - **Two Levels:** `Beginner` (SNU 1B–2A, short easy sentences, slower voices) and `Intermediate` (SNU 2B–3A). The user's level is saved in `subscribers.podcast_level` (default `intermediate`) and set from the `⚙️ Settings` keyboard; `/podcast beginner` / `/podcast intermediate` also work directly.
  - **25 Curated Real-Life Scenarios:** Rotates across 25 topics (`PODCAST_TOPICS`) while avoiding the last 10 generated topics (`RECENT_PODCAST_TOPICS`).
  - **Pure-Korean & Register Guard:** Enforces pure Hangul dialogue (`해요체` with `선희 씨` / `인준 씨`) and strips accidental non-whitelisted Latin tokens before synthesis.
  - **Hybrid Audio Engine:** Uses Gemini native multi-speaker TTS (`gemini-3.1-flash-tts-preview` → `gemini-2.5-flash-preview-tts`, 24 kHz mono WAV) with automatic fallback to `edge-tts`: one fixed voice per host (`ko-KR-HyunsuMultilingualNeural` for InJoon, `ko-KR-SunHiNeural` for SunHi), **one edge-tts call per whole turn** with steady pitch (`+0Hz`), slower rates for Beginner (`-12%` / `-10%`) vs Intermediate (`-2%` / `+0%`), ~350 ms silent MP3 turn gaps, and Korean connector prosody (`format_korean_prosody`).
  - **Single-Flight Coalesced Cache:** Shares the latest episode per level for 60 minutes (`PODCAST_CACHE` + per-level `PODCAST_LOCKS`) across simultaneous new listeners while generating fresh episodes for repeat listeners (`heard_users` tracking).
  - **Audio-First Delivery:** Sends audio first with dynamic episode metadata, attaching the full caption when `<= 1024` chars or placing the transcript below the audio when longer.
- **TOPIK II Quiz Polls (`/quiz` & Daily Drop):** Generates 4-option intermediate TOPIK II multiple-choice questions with Uzbek explanations, validates 4 distinct options, and sends anonymous Telegram quiz polls. Poll questions never contain HTML; target words/phrases are wrapped in Korean corner brackets `「...」` (`다음 「 」 안의 부분과 의미가 비슷한 것을 고르십시오.`), and a safety guard converts any stray `<u>` markers and strips all HTML tags before `send_poll`.
- **5-Model Rotation & Burst Pacing:** Round-robins `LITE_MODELS` (`gemini-3.5-flash-lite`, `gemini-3.1-flash-lite`) followed by `FLASH_BACKUP_MODELS` (`gemini-3.6-flash`, `gemini-3.5-flash`, `gemini-3.8-flash`) with a `10 s` timeout per model, global `0.85 s` request pacing (`GEMINI_PACE_LOCK`), and 2-pass rate-limit retry.
- **Resilience & Auto-Healing:**
  - Early HTTP health server startup before DB initialization, with a 30-second event-loop heartbeat (`LAST_HEARTBEAT`) returning `503 STALLED` on `/health` if stalled `> 120 s`.
  - Neon cold-start retry wrapper in `db.py` (`connect_timeout=10`, up to 5 attempts with capped linear backoff); every DB call is offloaded with `asyncio.to_thread`.
  - Non-blocking `/start` subscriber upsert, Telegram `RetryAfter` handling, `MEDIA_SEMAPHORE(4)`, `AUDIO_SEMAPHORE(3)` (acquired in exactly one layer — `_synthesize_edge_mp3` — with a 30 s timeout around every edge-tts stream), per-user cooldowns (`2.5 s` general, `15.0 s` `/podcast`), and a separate bounded `ACTION_COOLDOWN` for inline buttons. Callback handlers always answer the query before slow work and catch `BadRequest` on `"Message is not modified"`.
  - Zero-drop polling recovery (`drop_pending_updates=False`). The crash-restart loop rebuilds a fresh event loop, fresh asyncio primitives and a fresh `Application` on every attempt (`run_polling` closes its loop on exit and a shut-down `Application` cannot be reused).
- **Support & Admin Tools:** Links `@harusori_support_bot` in `/start` and `/help`; provides hidden admin-only `/stats` and `/broadcast` commands gated by `ADMIN_ID` (with startup ping on boot).

---

## 🏗️ System Architecture & Tech Stack

- **Runtime:** Python `3.11.11`
- **Bot Framework:** `python-telegram-bot[job-queue]==21.10` (long polling + `APScheduler` job queue)
- **LLM & Multi-Speaker TTS:** `google-genai>=1.0.0` (`gemini-3.5-flash-lite`, `gemini-3.1-flash-lite`, `gemini-3.6-flash`, `gemini-3.5-flash`, `gemini-3.8-flash`, `gemini-3.1-flash-tts-preview`, `gemini-2.5-flash-preview-tts`)
- **Fallback & Voice Note TTS:** `edge-tts>=7.0.0` (`ko-KR-HyunsuMultilingualNeural`, `ko-KR-SunHiNeural`)
- **PDF Drill Extraction:** `pypdf>=4.0.0` (5 pages, 6000 chars, 8 MB limit)
- **Database:** `psycopg[binary]>=3.2.0` on PostgreSQL (Neon)
- **Config:** `python-dotenv>=1.0.0`

```mermaid
flowchart LR
    TG["Telegram Users & Admin"] <-->|Long Polling / Bot API| BOT["bot.py\n(PTB 21.10 + JobQueue)"]
    RENDER["Render Health Check\nGET / HEAD /health"] --> HTTP["HealthHandler\nHTTPServer ($PORT)"]
    HTTP -.->|Monitors LAST_HEARTBEAT| BOT

    BOT -->|Text / Vision / Quiz / Podcast Script / Drill JSON\n5-Model Rotation + Pacing| GEMINI["Google Gemini API"]
    BOT -->|Primary Podcast WAV\n24kHz Multi-Speaker| GEMINI_TTS["Gemini TTS\n3.1 / 2.5 Preview"]
    BOT -->|Voice Notes, 0.8x, Drill Audio & Fallback MP3\nOne edge-tts call per turn, +0Hz pitch\nAUDIO_SEMAPHORE=3| EDGE["edge-tts\nHyunsu / SunHi"]
    BOT -->|Thread-Offloaded + Retry Wrapper| DB["db.py -> Neon PostgreSQL\n(subscribers + podcast_level)"]
```

---

## 📁 Project Structure

```text
.
├── .github/
│   └── workflows/
│       └── ci.yml           # Byte-compilation, .env tracking guard, requirements check
├── .gitattributes           # Git line-ending / diff attributes
├── .gitignore               # Ignores .env, __pycache__, venvs, *.mp3, *.ogg, credential files
├── .python-version          # Pinned Python 3.11.11
├── README.md                # Project documentation
├── bot.py                   # Entry point, Telegram handlers, menu/callbacks, Gemini/TTS pipelines, caches, health server
├── db.py                    # Neon PostgreSQL connection & retry-wrapped subscriber/settings CRUD
├── requirements.txt         # Pinned Python dependencies
└── send_reminder.py         # Optional Gmail reminder helper (DPAPI-stored app password)
```

---

## 🕹️ Commands & Endpoints Reference

### Telegram Commands, Menu Buttons & Message Flows

| Command / Button / Input | Access | Behavior |
| --- | --- | --- |
| `/start` | Public | Subscribes chat asynchronously, sends welcome with share button, then the persistent bottom keyboard |
| `/help` | Public | Short guide: "Koreyscha matn, rasm yoki ovozli xabar yuboring — darhol yordam beraman!" + `@harusori_support_bot` |
| `/podcast [beginner\|intermediate]` | Public | Asks for level via inline buttons (or uses the argument); `15 s` cooldown; serves a cached unheard level-keyed episode or generates a fresh topic-rotated dual-voice podcast |
| `/quiz` | Public | `2.5 s` cooldown; generates and sends a TOPIK II quiz poll with `🔄 Keyingi savol` |
| `/tts [text]` | Public | Pronunciation of text, or waits for text/photo input (with `❌ Bekor qilish` button); 300-char cap, Hangul validation |
| `/drill` | Public | Waits for a text/photo/PDF word list (with `❌ Bekor qilish` button); up to 60 words, 20 per round, A/B/C/D buttons, missed-word retry + listen + finish |
| `/cancel` | Public | Silent alias: clears pending `/tts` / `/drill` input and replies "❌ Bekor qilindi." |
| `/stop` | Public | Silent alias: sets `subscribed = FALSE` in PostgreSQL to pause 08:30 KST daily drops (upsert-safe) |
| `/resume` | Public | Silent alias: sets `subscribed = TRUE` in PostgreSQL to re-enable daily drops |
| `/settings` | Public | Opens the `⚙️ Settings` screen: daily-lessons toggle and Beginner / Intermediate podcast level |
| `/stats` | Admin (`ADMIN_ID`) | Shows active subscriber count, process RSS RAM (MB), and current KST time (or prints caller ID if `ADMIN_ID=0`) |
| `/broadcast` | Admin (`ADMIN_ID`) | Sends HTML text or copies the replied message to all active subscribers |
| Bottom buttons | Public | `🎧 Podcast`, `📝 Quiz`, `🔊 Pronunciation`, `📚 Drill`, `⚙️ Settings` — routed before pending states, cooldown, or Gemini |
| Korean Text / Photo | Public | `2.5 s` cooldown; analyzes text/image via Gemini (`EXPLAIN_CACHE` for plain text) + background pronunciation voice with `🐢 0.8x` button |
| Korean Voice (`.ogg`) | Public | `2.5 s` cooldown, `3 MB` limit; transcribes, coaches in Uzbek, and sends native shadowing voice |

### Scheduled Jobs, Callbacks & HTTP Health Endpoints

- **Heartbeat Job (`heartbeat_job`):** Runs every `30 s` (first run after `5 s`) to refresh `LAST_HEARTBEAT`.
- **Daily Broadcast (`daily_broadcast_job`):** Runs daily at `08:30 KST` (`UTC+9`). Loads `(chat_id, podcast_level)` via `get_active_subscribers_with_level()`, groups subscribers by level, and prepares every needed level podcast (`force_refresh=True`) plus **one shared TOPIK II quiz** concurrently (`asyncio.gather(..., return_exceptions=True)`), then delivers with bounded fan-out (4 concurrent chats) and `0.1 s` pacing; a failing level or quiz never blocks the rest.
- **Callback handlers:** `podcast:(beginner|intermediate)`, `quiz:next`, `drill:*`, `settings:*`, `action:cancel`, `slowtts:[a-f0-9]+` — all answer the callback before slow work.
- **Health Server (`HealthHandler` on `0.0.0.0:$PORT`):**
  - `GET /health` / `HEAD /health`: Returns `200 OK` if heartbeat age `<= 120 s`, or `503 STALLED` if `> 120 s`.
  - Any other `GET` / `HEAD` path (e.g. `/`): Returns `200 OK`.

---

## 🗄️ Database Schema

`db.py` initializes the `subscribers` table and adds the level column automatically on startup via `init_db()`:

| Column | Type | Constraints / Default |
| --- | --- | --- |
| `chat_id` | `BIGINT` | `PRIMARY KEY` |
| `first_name` | `TEXT` | Nullable (stored as `""` if `None`) |
| `subscribed` | `BOOLEAN` | `NOT NULL DEFAULT TRUE` |
| `podcast_level` | `TEXT` | `NOT NULL DEFAULT 'intermediate'` (`beginner` / `intermediate`) |
| `joined_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` |

`db.py` helpers (all wrapped in the retry wrapper): `init_db`, `upsert_subscriber`, `set_subscription` (upsert-safe, never overwrites `first_name`), `get_subscriber_settings`, `set_podcast_level`, `get_active_subscribers`, `get_active_subscribers_with_level`.

---

## 🚀 Environment Variables & Local Setup

### Environment Variables

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `TELEGRAM_BOT_TOKEN` | Yes | — | Telegram bot token from [@BotFather](https://t.me/BotFather) |
| `GEMINI_API_KEY` | Yes | — | Google GenAI API key |
| `DATABASE_URL` | Yes | — | PostgreSQL connection string (e.g. Neon) |
| `ADMIN_ID` | No | `0` | Numeric Telegram user ID for `/stats`, `/broadcast`, and startup pings |
| `PORT` | No | `10000` | Port for the background HTTP health server |

### Run Locally

1. Create and activate a Python `3.11.11` virtual environment, then install dependencies:
   ```bash
   python -m venv .venv
   source .venv/bin/activate        # Windows PowerShell: .venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```
2. Create a local `.env` file (never commit `.env` — CI blocks it):
   ```env
   TELEGRAM_BOT_TOKEN=your_telegram_bot_token
   GEMINI_API_KEY=your_gemini_api_key
   DATABASE_URL=postgresql://user:password@host/dbname?sslmode=require
   ADMIN_ID=123456789
   PORT=10000
   ```
3. Start the bot:
   ```bash
   python bot.py
   ```

### Deploy on Render

- **Runtime:** Python `3.11.11` (from `.python-version`)
- **Build Command:** `pip install -r requirements.txt`
- **Start Command:** `python bot.py`
- **Health Check Path:** `/health`

---

## 🧪 CI Checks

`.github/workflows/ci.yml` runs on pushes and pull requests to `main`:

```bash
python3 -m compileall -q . -x '(\.git|venv)'
test -s requirements.txt
git ls-files --error-unmatch .env   # Must exit non-zero (.env must stay untracked)
```
