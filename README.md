# 🇰🇷 HaruSori — AI Korean Tutor Bot for Uzbek Learners

[![CI](https://github.com/ymukhsin/korean-ai-tutor-bot/actions/workflows/ci.yml/badge.svg)](https://github.com/ymukhsin/korean-ai-tutor-bot/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.11.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Telegram](https://img.shields.io/badge/Telegram-Bot-26A5E4?logo=telegram&logoColor=white)](https://core.telegram.org/bots)

**HaruSori** is an AI-powered Telegram Korean tutor designed for intermediate Uzbek-speaking learners (**SNU 2B–3A** level). Users can send Korean text, textbook screenshots, or Korean voice notes to receive natural Uzbek explanations, grammar breakdowns, native rewrites, and Korean pronunciation audio — plus on-demand and daily **08:30 KST** dual-voice Korean podcasts and **TOPIK II** quiz polls.

Built with **python-telegram-bot** (`21.10` with `job-queue`), **Google GenAI** (5-model Gemini Flash rotation + native multi-speaker audio), **edge-tts** (Korean prosody-tuned fallback & voice notes), and **PostgreSQL (Neon)** via **psycopg**.

---

## ✨ Key Features

- **Text & Screenshot Analysis:** Send any Korean sentence or lesson screenshot to receive an Uzbek translation, intermediate grammar breakdown (e.g., `-거든요`, `-는 바람에`, `-다 보면`), 3–5 vocabulary items, and a background Korean pronunciation voice note (`ko-KR-HyunsuMultilingualNeural`). Plain-text queries (`<= 500` chars) are cached in memory for 1 hour (`EXPLAIN_CACHE`, max 200 entries).
- **Voice Coach:** Send a Korean `.ogg` voice message (up to `3 MB`) for transcription, Uzbek feedback on grammar/particles/pronunciation, a natural native Korean rewrite, and shadowing audio.
- **Dual-Voice Korean Podcast (`/podcast` & 08:30 KST Daily Drop):**
  - **25 Curated Real-Life Scenarios:** Rotates across 25 SNU 2B–3A topics (`PODCAST_TOPICS`) while avoiding the last 10 generated topics (`RECENT_PODCAST_TOPICS`).
  - **Pure-Korean & Register Guard:** Enforces pure Hangul dialogue (`해요체` with `선희 씨` / `인준 씨`) and strips accidental non-whitelisted Latin tokens before synthesis.
  - **Hybrid Audio Engine:** Uses Gemini native multi-speaker TTS (`gemini-3.1-flash-tts-preview` → `gemini-2.5-flash-preview-tts`, 24 kHz mono WAV) with automatic fallback to `edge-tts` (`ko-KR-HyunsuMultilingualNeural` for InJoon and `ko-KR-SunHiNeural` for SunHi, single call per full turn with ~350 ms silent MP3 turn gaps and Korean connector prosody).
  - **Single-Flight Coalesced Cache:** Shares the latest episode for 60 minutes (`PODCAST_CACHE` + `PODCAST_LOCK`) across simultaneous new listeners while generating fresh episodes for repeat listeners (`heard_users` tracking).
  - **Audio-First Delivery:** Sends audio first with dynamic episode metadata, attaching the full caption when `<= 1024` chars or placing the transcript below the audio when longer.
- **TOPIK II Quiz Polls (`/quiz` & Daily Drop):** Generates 4-option intermediate TOPIK II multiple-choice questions with Uzbek explanations, validates 4 distinct options, and sends anonymous Telegram quiz polls.
- **5-Model Rotation & Burst Pacing:** Round-robins `LITE_MODELS` (`gemini-3.5-flash-lite`, `gemini-3.1-flash-lite`) followed by `FLASH_BACKUP_MODELS` (`gemini-3.6-flash`, `gemini-3.5-flash`, `gemini-3.8-flash`) with a `10 s` timeout per model, global `0.85 s` request pacing (`GEMINI_PACE_LOCK`), and 2-pass rate-limit retry.
- **Resilience & Auto-Healing:**
  - Early HTTP health server startup before DB initialization, with a 30-second event-loop heartbeat (`LAST_HEARTBEAT`) returning `503 STALLED` on `/health` if stalled `> 120 s`.
  - Neon cold-start retry wrapper in `db.py` (`connect_timeout=10`, up to 5 attempts with capped linear backoff).
  - Non-blocking `/start` subscriber upsert, Telegram `RetryAfter` handling, `MEDIA_SEMAPHORE(4)`, `AUDIO_SEMAPHORE(3)`, per-user cooldowns (`2.5 s` general, `15.0 s` `/podcast`), and zero-drop polling recovery (`drop_pending_updates=False`).
- **Support & Admin Tools:** Links `@harusori_support_bot` in `/start` and `/help`; provides hidden admin-only `/stats` and `/broadcast` commands gated by `ADMIN_ID` (with startup ping on boot).

---

## 🏗️ System Architecture & Tech Stack

- **Runtime:** Python `3.11.11`
- **Bot Framework:** `python-telegram-bot[job-queue]==21.10` (long polling + `APScheduler` job queue)
- **LLM & Multi-Speaker TTS:** `google-genai>=1.0.0` (`gemini-3.5-flash-lite`, `gemini-3.1-flash-lite`, `gemini-3.6-flash`, `gemini-3.5-flash`, `gemini-3.8-flash`, `gemini-3.1-flash-tts-preview`, `gemini-2.5-flash-preview-tts`)
- **Fallback & Voice Note TTS:** `edge-tts>=7.0.0` (`ko-KR-HyunsuMultilingualNeural`, `ko-KR-SunHiNeural`)
- **Database:** `psycopg[binary]>=3.2.0` on PostgreSQL (Neon)
- **Config:** `python-dotenv>=1.0.0`

```mermaid
flowchart LR
    TG["Telegram Users & Admin"] <-->|Long Polling / Bot API| BOT["bot.py\n(PTB 21.10 + JobQueue)"]
    RENDER["Render Health Check\nGET / HEAD /health"] --> HTTP["HealthHandler\nHTTPServer ($PORT)"]
    HTTP -.->|Monitors LAST_HEARTBEAT| BOT

    BOT -->|Text / Vision / Quiz / Podcast Script\n5-Model Rotation + Pacing| GEMINI["Google Gemini API"]
    BOT -->|Primary Podcast WAV\n24kHz Multi-Speaker| GEMINI_TTS["Gemini TTS\n3.1 / 2.5 Preview"]
    BOT -->|Voice Notes & Fallback MP3\nAUDIO_SEMAPHORE=3| EDGE["edge-tts"]
    BOT -->|Thread-Offloaded + Retry Wrapper| DB["db.py -> Neon PostgreSQL\n(subscribers)"]
```

---

## 📁 Project Structure

```text
.
├── .github/
│   └── workflows/
│       └── ci.yml           # Byte-compilation, .env tracking guard, requirements check
├── .gitattributes           # Git line-ending / diff attributes
├── .gitignore               # Ignores .env, __pycache__, venvs, *.mp3, *.ogg
├── .python-version          # Pinned Python 3.11.11
├── README.md                # Project documentation
├── bot.py                   # Entry point, Telegram handlers, Gemini/TTS pipelines, caches, health server
├── db.py                    # Neon PostgreSQL connection & retry-wrapped subscriber CRUD
└── requirements.txt         # Pinned Python dependencies
```

---

## 🕹️ Commands & Endpoints Reference

### Telegram Commands & Message Flows

| Command / Input | Access | Behavior |
| --- | --- | --- |
| `/start` | Public | Subscribes chat asynchronously, sends welcome guide, share button, and `@harusori_support_bot` |
| `/help` | Public | Sends usage guide, command list, and `@harusori_support_bot` |
| `/podcast` | Public | `15 s` cooldown; serves cached unheard episode or generates a fresh topic-rotated dual-voice podcast |
| `/quiz` | Public | `2.5 s` cooldown; generates and sends a TOPIK II quiz poll |
| `/stop` | Public | Sets `subscribed = FALSE` in PostgreSQL to pause 08:30 KST daily drops |
| `/resume` | Public | Sets `subscribed = TRUE` in PostgreSQL to re-enable daily drops |
| `/stats` | Admin (`ADMIN_ID`) | Shows active subscriber count, process RSS RAM (MB), and current KST time (or prints caller ID if `ADMIN_ID=0`) |
| `/broadcast` | Admin (`ADMIN_ID`) | Sends HTML text or copies the replied message to all active subscribers |
| Korean Text / Photo | Public | `2.5 s` cooldown; analyzes text/image via Gemini (`EXPLAIN_CACHE` for plain text) + background pronunciation voice |
| Korean Voice (`.ogg`) | Public | `2.5 s` cooldown, `3 MB` limit; transcribes, coaches in Uzbek, and sends native shadowing voice |

### Scheduled Jobs & HTTP Health Endpoints

- **Heartbeat Job (`heartbeat_job`):** Runs every `30 s` (first run after `5 s`) to refresh `LAST_HEARTBEAT`.
- **Daily Broadcast (`daily_broadcast_job`):** Runs daily at `08:30 KST` (`UTC+9`), generating a fresh podcast (`force_refresh=True`) and a TOPIK II quiz poll for all active subscribers.
- **Health Server (`HealthHandler` on `0.0.0.0:$PORT`):**
  - `GET /health` / `HEAD /health`: Returns `200 OK` if heartbeat age `<= 120 s`, or `503 STALLED` if `> 120 s`.
  - Any other `GET` / `HEAD` path (e.g. `/`): Returns `200 OK`.

---

## 🗄️ Database Schema

`db.py` initializes the `subscribers` table automatically on startup via `init_db()`:

| Column | Type | Constraints / Default |
| --- | --- | --- |
| `chat_id` | `BIGINT` | `PRIMARY KEY` |
| `first_name` | `TEXT` | Nullable (stored as `""` if `None`) |
| `subscribed` | `BOOLEAN` | `NOT NULL DEFAULT TRUE` |
| `joined_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` |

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
