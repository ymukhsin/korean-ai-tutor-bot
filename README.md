# 🇰🇷 HaruSori — AI Korean Tutor Bot for Uzbek Learners

[![CI](https://github.com/ymukhsin/korean-ai-tutor-bot/actions/workflows/ci.yml/badge.svg)](https://github.com/ymukhsin/korean-ai-tutor-bot/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.11.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Telegram](https://img.shields.io/badge/Telegram-Bot-26A5E4?logo=telegram&logoColor=white)](https://core.telegram.org/bots)

A Telegram tutor that teaches Korean **through Uzbek**. Send Korean text or a lesson screenshot and get a translation, an intermediate grammar breakdown, and a pronunciation voice note. Send a voice message and get speaking feedback with a native-sounding rewrite. Every morning at **08:30 KST** the bot also delivers a two-voice podcast and a TOPIK II quiz to every active subscriber.

Built with **python-telegram-bot** polling, **Gemini Flash** with automatic model fallback, **edge-tts** for Korean voices, and **PostgreSQL (Neon)** for subscriptions.

---

## ✨ Key Features

- **Text & Screenshot Analysis:** Any Korean sentence, book page, or textbook screenshot is translated into natural Uzbek, with intermediate grammar patterns (`-거든요`, `-는 바람에`, `-다 보면`), 3–5 new words, and a Korean pronunciation voice note.
- **Voice Coach:** Send a Korean voice message — the bot transcribes what it heard, explains grammar, particle, and pronunciation mistakes in Uzbek, then rewrites it the way a young native speaker would say it and sends shadowing audio.
- **Daily Dual-Voice Podcast (08:30 KST):** A 3–4 exchange InJoon / SunHi conversation at SNU 2B–3A level, rendered as one MP3 with per-line emotional prosody, plus the Uzbek transcript and key vocabulary.
- **TOPIK II Quiz:** One realistic multiple-choice question per day, sent as a native Telegram quiz poll with an Uzbek explanation. Duplicate options trigger an automatic regeneration.
- **Subscriptions:** `/start` subscribes, `/stop` pauses the daily drops, `/resume` turns them back on — state is persisted per `chat_id` in PostgreSQL.
- **Model Fallback Chain:** Every generation walks `gemini-3.5-flash-lite → gemini-3.5-flash → gemini-3.8-flash` with a **10 s timeout per model**, so one slow model never blocks the reply.
- **Resource Guards:** A 4-slot media semaphore, a 3 MB voice cap, a 2.5 s per-user cooldown, and all blocking DB/TTS work offloaded with `asyncio.to_thread` to keep the event loop responsive.
- **Admin Tools:** `/stats` (subscriber count, RAM, schedule) and `/broadcast` (text or reply-copy to all subscribers), both hidden from the public command menu and restricted to `ADMIN_ID`.
- **Render-Ready:** A background HTTP health endpoint on `$PORT` (GET/HEAD `200 OK`) plus infinite polling retries for unattended deployment.

---

## 🕹️ Commands

| Command | What it does |
| --- | --- |
| `/start` | Subscribe + personalized onboarding with a share button |
| `/help` | Full usage guide |
| `/podcast` | Generate a fresh two-voice Korean podcast now |
| `/quiz` | Generate a fresh TOPIK II question now |
| `/stop` | Pause the daily podcast and quiz |
| `/resume` | Re-enable the daily drops |
| `/stats` | Admin-only: subscribers, RAM, and schedule |
| `/broadcast` | Admin-only: announcement to every active subscriber |

`/stats` and `/broadcast` are intentionally **not registered** in the Telegram command menu — they exist only for the admin and silently ignore everyone else.

---

## 🏗️ System Architecture

```text
                    ┌──────────────────────────────┐
   Telegram ◄──────►│  python-telegram-bot 21.10   │
   (users, admin)   │  long polling + job queue    │
                    └──────────────┬───────────────┘
                                   │
              ┌────────────────────┼────────────────────┐
              ▼                    ▼                    ▼
      ┌───────────────┐   ┌─────────────────┐   ┌───────────────┐
      │  Gemini API   │   │    edge-tts     │   │  PostgreSQL   │
      │ flash-lite →  │   │ ko-KR SunHi /   │   │  (Neon)       │
      │ flash → 3.8   │   │ Hyunsu / InJoon │   │  subscribers  │
      └───────────────┘   └─────────────────┘   └───────────────┘
```

- **Models:** every call is wrapped in `generate_with_fallback()` — it tries each model in the chain with a 10-second timeout and keeps the last error.
- **Audio:** `edge-tts` synthesizes per-line dialogue with emotion-derived speech rates; the podcast is stitched in memory and uploaded once.
- **Jobs:** `job_queue.run_daily(08:30 KST)` broadcasts to active subscribers only — per-recipient failures are logged and skipped.

---

## 📁 Project Structure

```text
.
├── bot.py                     # Handlers, Gemini pipeline, voice synthesis, daily jobs, health server
├── db.py                      # PostgreSQL subscriber store (Neon)
├── requirements.txt           # Python dependencies
├── .python-version            # 3.11.11 (matches Render)
├── .github/workflows/ci.yml   # compileall + committed-.env guard + requirements check
├── .gitignore                 # .env, caches, generated audio
└── README.md                  # This guide
```

---

## 🚀 Quick Start

### Prerequisites

- **Python 3.11.11** — the version pinned in `.python-version` and the one Render builds against.
- A **Telegram bot token** from [@BotFather](https://t.me/BotFather).
- A **Gemini API key** from [Google AI Studio](https://aistudio.google.com/apikey).
- A **PostgreSQL** database — the free [Neon](https://neon.tech) tier is what the deployment targets. No manual migration is needed; the table is created on boot.

### Install

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

Create a local `.env` (it is git-ignored and CI refuses to let it be committed):

```env
TELEGRAM_BOT_TOKEN=123456:ABC...
GEMINI_API_KEY=...
DATABASE_URL=postgresql://user:pass@host/db
ADMIN_ID=123456789          # optional, enables /stats and /broadcast
PORT=10000                  # optional, health server port
```

Then run:

```bash
python bot.py
```

| Variable | Required | Purpose |
| --- | --- | --- |
| `TELEGRAM_BOT_TOKEN` | ✅ | BotFather token |
| `GEMINI_API_KEY` | ✅ | Google GenAI key |
| `DATABASE_URL` | ✅ | PostgreSQL connection string (Neon) |
| `ADMIN_ID` | — | Numeric Telegram ID for admin commands. Unset → `/stats` replies with your ID so you can configure it |
| `PORT` | — | Health server port (default `10000`, the Render convention) |

### Deploy on Render

1. Create a **Web Service** from this repo and select **Python 3.11.11**.
2. Build command: `pip install -r requirements.txt` — start command: `python bot.py`.
3. Add the environment variables above and point the health check at `/`.
4. The bot creates the `subscribers` table on boot, so no manual migration is needed.

---

## 🗄️ Database

`db.py` keeps a single table, created automatically at startup:

| Column | Type | Notes |
| --- | --- | --- |
| `chat_id` | `BIGINT` | Primary key |
| `first_name` | `TEXT` | Telegram display name |
| `subscribed` | `BOOLEAN` | `TRUE` by default; flipped by `/stop` and `/resume` |
| `joined_at` | `TIMESTAMPTZ` | Defaults to `NOW()` |

---

## 🧪 CI

`.github/workflows/ci.yml` runs on every push and pull request to `main`:

- byte-compiles every module with `python3 -m compileall`;
- fails if `.env` was ever committed;
- confirms `requirements.txt` exists and is non-empty.

Reproduce all three checks locally before pushing:

```bash
python3 -m compileall -q . -x '(\.git|venv)'   # byte-compile every module
test -s requirements.txt                       # dependencies are present
git ls-files --error-unmatch .env              # must FAIL: .env stays untracked
```

The last command is *supposed* to exit non-zero on a healthy checkout — it only
succeeds if `.env` has been committed, which is exactly what CI rejects.

---

## 🗺️ Roadmap

- [x] **v1.0:** Multi-user Korean tutor — text/photo analysis, voice coach, daily podcast, TOPIK quiz, and Neon-backed subscriptions.
- [x] **v1.1:** Model fallback chain, media semaphore, voice size cap, and emotion-aware dual-voice podcast.
- [x] **v1.2:** Admin `/stats` and `/broadcast`, polished onboarding, CI, and Render health checks.
- [ ] **Planned:** Webhook deployment mode for faster cold starts, spaced-repetition vocabulary review from podcast key vocab, and a lightweight usage analytics dashboard.
