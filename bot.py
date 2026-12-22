import asyncio
from collections import deque
from datetime import datetime, time as dt_time, timedelta, timezone
import gc
import html
import io
import json
import logging
import os
import random
import re
import tempfile
import threading
import time
import uuid
import wave
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Literal
from urllib.parse import quote

import edge_tts
from dotenv import load_dotenv
from google import genai
from google.genai import types
from pydantic import BaseModel
from telegram import (
    BotCommand,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    ReplyKeyboardMarkup,
    Update,
)
from telegram.constants import ParseMode
from telegram.error import BadRequest, RetryAfter
from telegram.ext import (
    Application,
    ApplicationHandlerStop,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

from db import (
    get_active_subscribers,
    get_active_subscribers_with_level,
    get_subscriber_settings,
    init_db,
    set_podcast_level,
    set_subscription,
    upsert_subscriber,
)


load_dotenv()

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)

TELEGRAM_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"]
ADMIN_ID = int(os.environ.get("ADMIN_ID") or 0)

LITE_MODELS = ["gemini-3.5-flash-lite", "gemini-3.1-flash-lite"]
FLASH_BACKUP_MODELS = ["gemini-3.6-flash", "gemini-3.5-flash", "gemini-3.8-flash"]
FAST_MODELS = LITE_MODELS + FLASH_BACKUP_MODELS
TTS_MODELS = ["gemini-3.1-flash-tts-preview", "gemini-2.5-flash-preview-tts"]
MODEL_TIMEOUT_SECONDS = 10.0
TTS_TIMEOUT_SECONDS = 35.0

GEMINI_PACE_LOCK = asyncio.Lock()
GEMINI_MIN_INTERVAL = 0.85
_last_gemini_call = 0.0
_lite_rr_index = 0

class TTLCache:
    def __init__(self, maxsize: int, ttl: float) -> None:
        self.maxsize = maxsize
        self.ttl = ttl
        self._store: dict[str, tuple[float, object]] = {}

    def _purge_expired(self, now: float) -> None:
        expired = [k for k, (expires_at, _) in self._store.items() if now >= expires_at]
        for k in expired:
            self._store.pop(k, None)

    def __contains__(self, key: str) -> bool:
        return self.get(key) is not None

    def get(self, key: str, default=None):
        now = time.monotonic()
        entry = self._store.get(key)
        if entry is None:
            return default
        expires_at, value = entry
        if now >= expires_at:
            self._store.pop(key, None)
            return default
        return value

    def __getitem__(self, key: str):
        value = self.get(key)
        if value is None and key not in self._store:
            raise KeyError(key)
        return value

    def __setitem__(self, key: str, value) -> None:
        now = time.monotonic()
        self._purge_expired(now)
        if key not in self._store and len(self._store) >= self.maxsize:
            self._store.pop(next(iter(self._store)), None)
        self._store[key] = (now + self.ttl, value)


EXPLAIN_CACHE: dict[str, tuple[float, str, str]] = {}
CACHE_TTL_SECONDS = 3600.0
CACHE_MAX_ITEMS = 200
# One lock per level: generating a beginner episode no longer blocks an
# intermediate request (and the daily broadcast can build both in parallel).
PODCAST_LOCKS: dict[str, asyncio.Lock] = {
    "beginner": asyncio.Lock(),
    "intermediate": asyncio.Lock(),
}
PODCAST_CACHE = TTLCache(maxsize=4, ttl=3600)  # 60-minute level-keyed podcast cache
RECENT_PODCAST_TOPICS: deque[str] = deque(maxlen=10)
PODCAST_USER_COOLDOWN: dict[int, float] = {}
PODCAST_COOLDOWN_SECONDS = 15.0
PODCAST_TOPICS = [
    "Buying or selling secondhand furniture on Karrot Market (당근마켓) and meeting at a subway exit",
    "Visiting a Korean pharmacy (약국) to explain seasonal allergy and cold symptoms",
    "Searching for a studio apartment (원룸) in Seoul and comparing 보증금 and 관리비",
    "Navigating strict Korean apartment recycling and food waste rules (분리수거 / 음식물 쓰레기)",
    "Booking last-minute KTX tickets for a weekend food trip to Jeonju or Busan",
    "Ordering late-night Korean delivery food (배달 앱) and arguing playfully over who pays (더치페이)",
    "Preparing for a Korean part-time job or internship interview (면접) and practicing self-introductions",
    "Going to a Korean sauna (찜질방) for the first time, eating smoked eggs and sikhye",
    "Singing at a coin karaoke (코인노래방) to relieve stress after midterm exams",
    "Cheering at a Korean baseball game (야구장) while eating chimaek (치맥)",
    "Returning or exchanging a wrong online delivery package (택배 반품) at a convenience store",
    "Visiting a Korean hair salon (미용실) and trying to explain the exact haircut style you want",
    "Studying at a 24-hour Korean study cafe (스터디카페) and whisper-etiquette rules",
    "Hiking Bukhansan on a Sunday morning and eating pajeon and makgeolli at the base",
    "Getting confused by Seoul subway express lines and transfer gates (환승) during rush hour",
    "Attending a friend's Korean wedding (결혼식) and figuring out how much congratulatory money (축의금) to give",
    "Joining a weekend Han River running crew (러닝크루) and buying running gear",
    "Cooking kimchi jjigae at home for the first time and realizing a key ingredient is missing",
    "Comparing viral Korean convenience store (편의점) snack and drink combinations",
    "Dealing with noisy upstairs neighbors (층간소음) politely in a Korean villa",
    "Choosing thoughtful gifts for Parents' Day (어버이날) or Chuseok on a student budget",
    "Opening a Korean bank account and setting up mobile banking authentication (인증서)",
    "Debating the ending of a trending Korean drama or movie without spoiling it",
    "Losing a wireless earbud on the bus and calling the lost-and-found center (분실물 센터)",
    "Planning a surprise birthday party at a photobooth (인생네컷) and cake shop",
]
LAST_HEARTBEAT = time.monotonic()

# Edge TTS voices: one fixed voice per podcast host, so every sentence in a
# turn is spoken by exactly the same voice.
VOICE_MALE_PRIMARY = "ko-KR-HyunsuMultilingualNeural"  # InJoon
VOICE_FEMALE_PRIMARY = "ko-KR-SunHiNeural"  # SunHi

# (voice, rate, pitch) per level & speaker — applied once to a whole turn, never per sentence.
EDGE_PODCAST_VOICE_CONFIG = {
    "beginner": {
        True: (VOICE_MALE_PRIMARY, "-12%", "+0Hz"),   # InJoon (slower for 1B-2A)
        False: (VOICE_FEMALE_PRIMARY, "-10%", "+0Hz"),  # SunHi (slower for 1B-2A)
    },
    "intermediate": {
        True: (VOICE_MALE_PRIMARY, "-2%", "+0Hz"),   # InJoon
        False: (VOICE_FEMALE_PRIMARY, "+0%", "+0Hz"),  # SunHi
    },
}
PODCAST_LEVEL_BADGE = {
    "beginner": "[Beginner 1B–2A]",
    "intermediate": "[Intermediate 2B–3A]",
}

COOLDOWN_SECONDS = 2.5
KST = timezone(timedelta(hours=9))

# --- Layer 2: persistent bottom menu (ReplyKeyboardMarkup) -----------------
BTN_PODCAST = "🎧 Podcast"
BTN_QUIZ = "📝 Quiz"
BTN_TTS = "🔊 Pronunciation"
BTN_DRILL = "📚 Drill"
BTN_SETTINGS = "⚙️ Settings"
MENU_BUTTONS = {BTN_PODCAST, BTN_QUIZ, BTN_TTS, BTN_DRILL, BTN_SETTINGS}
MAIN_MENU_KB = ReplyKeyboardMarkup(
    [
        [BTN_PODCAST, BTN_QUIZ],
        [BTN_TTS, BTN_DRILL],
        [BTN_SETTINGS],
    ],
    resize_keyboard=True,
    is_persistent=True,
)

# Inline "❌ Bekor qilish" keyboard attached to waiting prompts.
CANCEL_INLINE_KB = InlineKeyboardMarkup(
    [[InlineKeyboardButton("❌ Bekor qilish", callback_data="action:cancel")]]
)

SETTINGS_TEXT = (
    "⚙️ <b>Sozlamalar</b>\n\n"
    "Kunlik darslarni yoqing/o'chiring va podkast darajasini tanlang."
)

# Separate bounded cooldown store for inline actions so tapping a slow button
# right after /tts is not blocked by `user_last_request`.
ACTION_COOLDOWN: dict[tuple[int, str], float] = {}
ACTION_COOLDOWN_MAX_ENTRIES = 500

# Bounded RAM cache for 0.8x re-renders: token -> (created_at, korean_text)
SLOW_TTS_CACHE: dict[str, tuple[float, str]] = {}
SLOW_TTS_TTL_SECONDS = 3600.0
SLOW_TTS_MAX_ENTRIES = 300
SLOW_TTS_MAX_CHARS = 300

client = genai.Client(api_key=GEMINI_API_KEY)
user_last_request: dict[int, float] = {}
MEDIA_SEMAPHORE = asyncio.Semaphore(4)
AUDIO_SEMAPHORE = asyncio.Semaphore(3)  # Cap concurrent edge-tts streams
MAX_VOICE_BYTES = 3 * 1024 * 1024  # 3 MB (~10 mins of OGG audio)
MAX_DRILL_WORDS = 60
DRILL_ROUND_SIZE = 20
MAX_DRILL_PDF_BYTES = 8 * 1024 * 1024  # 8 MB
MAX_DRILL_PDF_PAGES = 5
MAX_DRILL_PDF_CHARS = 6000
FALLBACK_UZ_DISTRACTORS = ["vaqt", "kitob", "uy", "yo'l", "suv", "ovqat", "do'st", "maktab"]

DRILL_EXTRACT_PROMPT = (
    "Extract up to 60 unique Korean vocabulary words or short phrases from the provided input "
    "(skip duplicates, page numbers, and headers).\n"
    "For each item, keep the user's Uzbek translation if already provided; otherwise write the "
    "most natural, concise Uzbek translation.\n"
    "Also include 3 to 6 realistic extra Uzbek distractors in `extra_distractors`.\n"
    "Return ONLY this exact JSON object with no markdown fences and no extra commentary:\n"
    '{"words": [{"ko": "...", "uz": "..."}], "extra_distractors": ["...", "...", "..."]}'
)

EmotionType = Literal["excited", "surprised", "curious", "empathetic", "casual"]


class DialogueExchange(BaseModel):
    injoon_korean: str
    injoon_uzbek: str
    injoon_emotion: EmotionType
    sunhi_korean: str
    sunhi_uzbek: str
    sunhi_emotion: EmotionType


class MorningPodcast(BaseModel):
    title_uz: str
    exchanges: list[DialogueExchange]
    key_vocab_uz: list[str]


class TopikQuiz(BaseModel):
    question: str
    options: list[str]
    correct_index: int
    explanation_uz: str


EXPLAIN_PROMPT = """
You are a sharp, friendly Korean-to-Uzbek language tutor for intermediate learners (SNU 2B–3A level).
Analyze the user's Korean text or screenshot and reply concisely in natural, grammatically accurate, modern Uzbek:

1. **Tarjima:** Natural Uzbek translation of the Korean text.
2. **Grammatika va Iboralar:** Break down key intermediate grammar patterns (e.g., -거든요, -는 바람에, -다 보면, -티가 나다) and real-life nuances.
3. **Yangi So'zlar:** List 3–5 useful Korean words/expressions from the text with Uzbek meanings.

Formatting rules:
- Do NOT use `###` headings or `---` divider lines.
- Keep explanations punchy and easy to scan on mobile.
- At the very end, output a single line starting with `TTS_TEXT:` containing ONLY the clean Korean sentence(s) to pronounce aloud (no Uzbek, no markdown, no labels).
"""

VOICE_COACH_PROMPT = """
You are a supportive Korean speaking coach explaining in natural, grammatically accurate, modern Uzbek.
Listen carefully to the user's Korean voice message and provide:

1. **Siz aytgan gap (Transkripsiya):** Write down exactly what you heard in Korean.
2. **Tahlil va Maslahat:** In Uzbek, point out any grammar/particle mistakes, awkward phrasing, or pronunciation slips—and praise what sounded natural.
3. **Tabiiy koreyscha variant:** Rewrite what they wanted to express the way a 20-something native Korean speaker would naturally say it in daily life.

Formatting rules:
- Do NOT use `###` headings or `---` divider lines.
- Keep it concise and actionable.
- At the very end, output a single line starting with `TTS_TEXT:` containing ONLY the natural native Korean rewrite so the user can listen and shadow it (no Uzbek, no markdown).
"""


class HealthHandler(BaseHTTPRequestHandler):
    def _respond(self, include_body: bool) -> None:
        if self.path == "/health" and (time.monotonic() - LAST_HEARTBEAT) > 120:
            status, body = 503, b"STALLED"
        else:
            status, body = 200, b"OK"
        self.send_response(status)
        self.end_headers()
        if include_body:
            self.wfile.write(body)

    def do_GET(self):
        self._respond(include_body=True)

    def do_HEAD(self):
        self._respond(include_body=False)

    def log_message(self, format, *args):
        return


async def heartbeat_job(context: ContextTypes.DEFAULT_TYPE) -> None:
    global LAST_HEARTBEAT
    LAST_HEARTBEAT = time.monotonic()


def start_health_server() -> None:
    port = int(os.environ.get("PORT", 10000))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    logger.info("Health server listening on port %s", port)
    server.serve_forever()


def get_memory_mb() -> float:
    try:
        import resource

        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    except Exception:
        return 0.0


def check_cooldown(
    user_id: int,
    store: dict[int, float] | None = None,
    cooldown: float = COOLDOWN_SECONDS,
) -> float:
    if store is None:
        store = user_last_request
    now = time.monotonic()
    if len(store) > 500:
        expired = [uid for uid, ts in store.items() if now - ts > 60.0]
        for uid in expired:
            store.pop(uid, None)
    last = store.get(user_id, 0.0)
    remaining = cooldown - (now - last)
    if remaining > 0:
        return remaining
    store[user_id] = now
    return 0.0


def check_action_cooldown(user_id: int, action: str, cooldown: float) -> float:
    """Bounded per-(user, action) cooldown for inline button handlers."""
    now = time.monotonic()
    if len(ACTION_COOLDOWN) > ACTION_COOLDOWN_MAX_ENTRIES:
        expired = [key for key, ts in ACTION_COOLDOWN.items() if now - ts > 120.0]
        for key in expired:
            ACTION_COOLDOWN.pop(key, None)
        while len(ACTION_COOLDOWN) > ACTION_COOLDOWN_MAX_ENTRIES:
            ACTION_COOLDOWN.pop(next(iter(ACTION_COOLDOWN)), None)

    key = (user_id, action)
    last = ACTION_COOLDOWN.get(key, 0.0)
    remaining = cooldown - (now - last)
    if remaining > 0:
        return remaining
    ACTION_COOLDOWN[key] = now
    return 0.0


def _prune_slow_tts_cache(now: float) -> None:
    expired = [tok for tok, (created_at, _) in SLOW_TTS_CACHE.items() if now - created_at > SLOW_TTS_TTL_SECONDS]
    for tok in expired:
        SLOW_TTS_CACHE.pop(tok, None)


def register_slow_tts(tts_text: str) -> str | None:
    """Store Korean TTS text under a short token for the 0.8x inline button."""
    text = (tts_text or "").strip()[:SLOW_TTS_MAX_CHARS]
    if not text or not re.search(r"[가-힣]", text):
        return None
    now = time.monotonic()
    _prune_slow_tts_cache(now)
    while len(SLOW_TTS_CACHE) >= SLOW_TTS_MAX_ENTRIES:
        SLOW_TTS_CACHE.pop(next(iter(SLOW_TTS_CACHE)), None)
    token = uuid.uuid4().hex[:8]
    SLOW_TTS_CACHE[token] = (now, text)
    return token


def get_slow_tts(token: str) -> str | None:
    entry = SLOW_TTS_CACHE.get(token)
    if entry is None:
        return None
    created_at, text = entry
    if time.monotonic() - created_at > SLOW_TTS_TTL_SECONDS:
        SLOW_TTS_CACHE.pop(token, None)
        return None
    return text


def slow_tts_keyboard(tts_text: str) -> InlineKeyboardMarkup | None:
    """Inline '🐢 0.8x sekinroq' keyboard for an audio reply (None if not Korean)."""
    token = register_slow_tts(tts_text)
    if not token:
        return None
    return InlineKeyboardMarkup(
        [[InlineKeyboardButton("🐢 0.8x sekinroq", callback_data=f"slowtts:{token}")]]
    )


async def _safe_answer(query, text: str = "", show_alert: bool = False) -> None:
    """answer() the callback query first so buttons never spin, swallowing BadRequest."""
    try:
        await query.answer(text, show_alert=show_alert)
    except BadRequest:
        pass


SILENT_MP3_GAP = (b"\xff\xfb\x90\x00" + b"\x00" * 413) * 13
CONNECTOR_PROSODY_RE = re.compile(
    r"(는데|지만|거든요|잖아요|더라고요|사실|요즘|그래서)\s+(?=[가-힣A-Za-z0-9\"'“‘(])"
)


def format_korean_prosody(text: str) -> str:
    cleaned = re.sub(r"\[[^\]]*\]", " ", text)
    cleaned = re.sub(r"([.?!])\s*(?:\.{2,}|…)+", r"\1", cleaned)
    cleaned = re.sub(r"(?:\.{2,}|…)+\s*$", ".", cleaned)
    cleaned = cleaned.replace("~", " ").replace("…", ", ").replace("...", ", ")
    cleaned = CONNECTOR_PROSODY_RE.sub(r"\1, ", cleaned)
    cleaned = re.sub(r"\s+([,.?!])", r"\1", cleaned)
    cleaned = re.sub(r",{2,}", ",", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned


def clean_for_tts(text: str) -> str:
    cleaned = re.sub(r"^(InJoon|SunHi|인준|선희)\s*:\s*", "", text.strip(), flags=re.I)
    cleaned = re.sub(r"^(헐|휴|야|에이|아이고)[!?,.\s]+", "", cleaned)
    return format_korean_prosody(cleaned)


def to_safe_html(text: str) -> str:
    cleaned = re.sub(r"(?m)^\s*---+\s*$", "", text)
    escaped = html.escape(cleaned)
    escaped = re.sub(r"(?m)^#{1,4}\s+(.+)$", r"<b>\1</b>", escaped)
    escaped = re.sub(r'(?m)^&gt;\s*["“]?(.+?)["”]?\s*$', r"<i>“\1”</i>", escaped)
    escaped = re.sub(r"(?m)^(\s*)[\*\-]\s+", r"\1• ", escaped)
    escaped = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", escaped)
    escaped = re.sub(r"(?<!\*)\*(?!\*)(.+?)(?<!\*)\*(?!\*)", r"<i>\1</i>", escaped)
    escaped = re.sub(r"`([^`]+)`", r"<code>\1</code>", escaped)
    escaped = re.sub(r"\n{3,}", "\n\n", escaped)
    return escaped.strip()


async def safe_edit_html(message, raw_text: str) -> None:
    formatted = to_safe_html(raw_text)[:4000]
    try:
        await message.edit_text(formatted, parse_mode=ParseMode.HTML)
    except Exception:
        await message.edit_text(raw_text[:4000])


def get_rotated_models(models: list[str]) -> list[str]:
    global _lite_rr_index
    if models is not FAST_MODELS or len(LITE_MODELS) <= 1:
        return models
    idx = _lite_rr_index % len(LITE_MODELS)
    _lite_rr_index += 1
    return LITE_MODELS[idx:] + LITE_MODELS[:idx] + FLASH_BACKUP_MODELS


async def _pace_gemini_call() -> None:
    global _last_gemini_call
    async with GEMINI_PACE_LOCK:
        now = time.monotonic()
        wait_for = GEMINI_MIN_INTERVAL - (now - _last_gemini_call)
        if wait_for > 0:
            await asyncio.sleep(wait_for)
        _last_gemini_call = time.monotonic()


async def generate_with_fallback(
    contents,
    system_instruction: str,
    models: list[str] = FAST_MODELS,
    response_schema=None,
    temperature: float = 0.35,
    max_output_tokens: int | None = 900,
):
    config_kwargs = {
        "system_instruction": system_instruction,
        "temperature": temperature,
    }
    if max_output_tokens is not None:
        config_kwargs["max_output_tokens"] = max_output_tokens
    if response_schema is not None:
        config_kwargs["response_mime_type"] = "application/json"
        config_kwargs["response_schema"] = response_schema

    config = types.GenerateContentConfig(**config_kwargs)
    last_err = None

    for attempt_pass in range(2):
        hit_rate_limit = False
        for model_name in get_rotated_models(models):
            try:
                await _pace_gemini_call()

                return await asyncio.wait_for(
                    client.aio.models.generate_content(
                        model=model_name,
                        contents=contents,
                        config=config,
                    ),
                    timeout=MODEL_TIMEOUT_SECONDS,
                )
            except Exception as exc:
                last_err = exc
                err_text = str(exc)
                is_rate_limit = "429" in err_text or "RESOURCE_EXHAUSTED" in err_text
                if is_rate_limit:
                    hit_rate_limit = True
                logger.warning(
                    "Model %s skipped on pass %d (%s), trying next...",
                    model_name,
                    attempt_pass + 1,
                    type(exc).__name__,
                )
                if is_rate_limit:
                    await asyncio.sleep(1.0)

        if attempt_pass == 0 and hit_rate_limit:
            logger.warning("All models hit rate limits on pass 1; waiting 3.0s before pass 2...")
            await asyncio.sleep(3.0)
        else:
            break

    raise RuntimeError(f"Barcha modellar band: {last_err}")


async def synthesize_korean(text: str, voice: str = VOICE_MALE_PRIMARY) -> str:
    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".mp3")
    tmp.close()
    try:
        spoken_text = format_korean_prosody(clean_for_tts(text))[:600]
        audio = await _synthesize_edge_mp3(spoken_text, voice, rate="-4%", pitch="+0Hz", timeout=30.0)
        if not audio:
            raise RuntimeError("edge-tts returned empty audio")
        with open(tmp.name, "wb") as audio_file:
            audio_file.write(audio)
        return tmp.name
    except Exception:
        if os.path.exists(tmp.name):
            os.remove(tmp.name)
        raise


async def send_voice_background(bot, chat_id: int, tts_text: str, caption: str) -> None:
    audio_path = None
    try:
        audio_path = await synthesize_korean(tts_text)
        slow_kb = slow_tts_keyboard(tts_text)
        with open(audio_path, "rb") as audio_file:
            await bot.send_voice(
                chat_id=chat_id,
                voice=audio_file,
                caption=caption,
                reply_markup=slow_kb,
            )
    except Exception as exc:
        logger.warning("Background TTS voice delivery failed: %s", exc)
    finally:
        if audio_path and os.path.exists(audio_path):
            os.remove(audio_path)


async def _synthesize_edge_mp3(
    text: str,
    voice: str,
    rate: str,
    pitch: str = "+0Hz",
    timeout: float = 30.0,
) -> bytes:
    """Single layer for AUDIO_SEMAPHORE + a 30s wait_for around edge-tts.

    Every caller (podcast turns, /tts, 0.8x slow button, drill listen button)
    goes through here so the semaphore is acquired exactly once and a stalled
    stream can never hold it forever.
    """
    async with AUDIO_SEMAPHORE:
        buf = io.BytesIO()

        async def _consume() -> None:
            communicate = edge_tts.Communicate(text, voice, rate=rate, pitch=pitch)
            async for chunk in communicate.stream():
                if chunk["type"] == "audio":
                    buf.write(chunk["data"])

        await asyncio.wait_for(_consume(), timeout=timeout)
        return buf.getvalue()


async def _render_edge_audio(
    text: str,
    voice: str,
    rate: str,
    pitch: str = "+0Hz",
) -> bytes:
    for attempt in range(2):
        try:
            data = await _synthesize_edge_mp3(text, voice, rate, pitch, timeout=30.0)
            if data:
                return data
            logger.warning("Edge voice %s returned empty audio (attempt %d).", voice, attempt + 1)
        except Exception as exc:
            logger.warning(
                "Edge voice %s failed (attempt %d/2): %s", voice, attempt + 1, exc
            )
    return b""


async def _render_edge_turn(
    clean_line: str,
    is_male: bool,
    level: str = "intermediate",
) -> bytes:
    """Synthesize an entire host turn with one voice in a single edge-tts call."""
    turn_text = clean_line.strip()
    if not turn_text:
        return b""

    level_cfg = EDGE_PODCAST_VOICE_CONFIG.get(level, EDGE_PODCAST_VOICE_CONFIG["intermediate"])
    voice, rate, pitch = level_cfg[is_male]
    return await _render_edge_audio(turn_text, voice, rate, pitch)


def _build_gemini_podcast_script(exchanges: list[DialogueExchange]) -> str:
    script_lines = []
    for turn in exchanges:
        for speaker, raw_line in (
            ("InJoon", turn.injoon_korean),
            ("SunHi", turn.sunhi_korean),
        ):
            line = re.sub(r"^(InJoon|SunHi|인준|선희)\s*:\s*", "", raw_line.strip(), flags=re.I)
            line = re.sub(r"\[[^\]]*\]", " ", line)
            line = line.replace("~", " ").replace("…", ", ").replace("...", ", ")
            line = re.sub(r"\s+([,.?!])", r"\1", line)
            line = re.sub(r"\s+", " ", line).strip()
            if line:
                script_lines.append(f"{speaker}: {line}")
    if not script_lines:
        return ""
    header = (
        "Read this Korean conversation warmly and naturally like two 20-something friends in Seoul, "
        "with clear rising pitch at the end of every question (?):\n\n"
    )
    return header + "\n".join(script_lines)


async def _synthesize_gemini_podcast_wav(exchanges: list[DialogueExchange]) -> bytes:
    script = _build_gemini_podcast_script(exchanges)
    if not script:
        raise ValueError("Podkast skripti bo'sh.")

    speech_config = types.SpeechConfig(
        multi_speaker_voice_config=types.MultiSpeakerVoiceConfig(
            speaker_voice_configs=[
                types.SpeakerVoiceConfig(
                    speaker="InJoon",
                    voice_config=types.VoiceConfig(
                        prebuilt_voice_config=types.PrebuiltVoiceConfig(voice_name="Puck")
                    ),
                ),
                types.SpeakerVoiceConfig(
                    speaker="SunHi",
                    voice_config=types.VoiceConfig(
                        prebuilt_voice_config=types.PrebuiltVoiceConfig(voice_name="Aoede")
                    ),
                ),
            ]
        )
    )
    tts_config = types.GenerateContentConfig(
        response_modalities=["AUDIO"],
        speech_config=speech_config,
    )

    last_err = None
    for model_name in TTS_MODELS:
        try:
            await _pace_gemini_call()
            response = await asyncio.wait_for(
                client.aio.models.generate_content(
                    model=model_name,
                    contents=script,
                    config=tts_config,
                ),
                timeout=TTS_TIMEOUT_SECONDS,
            )
            pcm_data = response.candidates[0].content.parts[0].inline_data.data
            if not pcm_data:
                raise ValueError(f"Empty audio payload from {model_name}")

            wav_buf = io.BytesIO()
            with wave.open(wav_buf, "wb") as wf:
                wf.setnchannels(1)
                wf.setsampwidth(2)
                wf.setframerate(24000)
                wf.writeframes(pcm_data)
            return wav_buf.getvalue()
        except Exception as exc:
            last_err = exc
            logger.warning("Gemini TTS model %s failed (%s), trying next...", model_name, exc)

    raise RuntimeError(f"Gemini TTS unavailable: {last_err}")


async def synthesize_podcast_audio(
    exchanges: list[DialogueExchange],
    level: str = "intermediate",
) -> tuple[bytes, str]:
    try:
        wav_bytes = await _synthesize_gemini_podcast_wav(exchanges)
        return wav_bytes, "harusori_podcast.wav"
    except Exception as exc:
        logger.warning("Gemini multi-speaker TTS failed (%s); falling back to edge-tts.", exc)

    turn_tasks = []
    for turn in exchanges:
        for is_male, raw_line in (
            (True, turn.injoon_korean),
            (False, turn.sunhi_korean),
        ):
            clean_line = format_korean_prosody(clean_for_tts(raw_line))
            if clean_line:
                turn_tasks.append(_render_edge_turn(clean_line, is_male, level))

    chunks = await asyncio.gather(*turn_tasks)
    mp3_bytes = SILENT_MP3_GAP.join(chunk for chunk in chunks if chunk)
    if not mp3_bytes:
        raise ValueError("Podkast audiosi yaratilmadi.")

    return mp3_bytes, "harusori_podcast.mp3"


def format_podcast_html(podcast: MorningPodcast) -> str:
    lines = [f"🎧 <b>Kunlik Koreyscha Podkast: {html.escape(podcast.title_uz)}</b>\n"]
    for turn in podcast.exchanges:
        ij_kr = re.sub(r"^(InJoon|인준)\s*:\s*", "", turn.injoon_korean.strip(), flags=re.I)
        ij_kr = re.sub(r"\s+", " ", re.sub(r"\[[^\]]*\]", "", ij_kr)).strip()
        ij_uz = re.sub(r"^(InJoon|Injun)\s*:\s*", "", turn.injoon_uzbek.strip(), flags=re.I)
        sh_kr = re.sub(r"^(SunHi|선희)\s*:\s*", "", turn.sunhi_korean.strip(), flags=re.I)
        sh_kr = re.sub(r"\s+", " ", re.sub(r"\[[^\]]*\]", "", sh_kr)).strip()
        sh_uz = re.sub(r"^(SunHi|Sunhi)\s*:\s*", "", turn.sunhi_uzbek.strip(), flags=re.I)

        if ij_kr:
            lines.append(
                f"👨 <b>InJoon:</b> {html.escape(ij_kr)}\n"
                f"<i>{html.escape(ij_uz)}</i>\n"
            )
        if sh_kr:
            lines.append(
                f"👩 <b>SunHi:</b> {html.escape(sh_kr)}\n"
                f"<i>{html.escape(sh_uz)}</i>\n"
            )

    if podcast.key_vocab_uz:
        lines.append("📚 <b>Yangi so'zlar va iboralar:</b>")
        for item in podcast.key_vocab_uz[:5]:
            lines.append(f"• {html.escape(item.strip())}")

    return "\n".join(lines).strip()[:4000]


def parse_reply_and_tts(raw_text: str) -> tuple[str, str]:
    tts_line = ""
    body_lines = []
    for line in raw_text.strip().splitlines():
        if line.strip().startswith("TTS_TEXT:"):
            tts_line = line.split("TTS_TEXT:", 1)[1].strip()
        else:
            body_lines.append(line)
    return "\n".join(body_lines).strip(), tts_line


async def _with_retry_after(call_fn):
    try:
        return await call_fn()
    except RetryAfter as exc:
        wait_sec = min(float(exc.retry_after) + 0.5, 30.0)
        logger.warning("Telegram RetryAfter hit; sleeping %.1fs before retry...", wait_sec)
        await asyncio.sleep(wait_sec)
        return await call_fn()


ALLOWED_KOREAN_LINE_LATIN = {"KTX", "SNS", "AI", "TOPIK", "PC"}
_NON_KOREAN_TOKEN_RE = re.compile(r"\[[^\]]*\]|([A-Za-z]+(?:-[A-Za-z]+)*)")


def _sanitize_korean_dialogue_line(text: str) -> str:
    stripped = re.sub(r"^(InJoon|SunHi|인준|선희)\s*:\s*", "", text.strip(), flags=re.I)

    def _replace_latin(match: re.Match) -> str:
        word = match.group(1)
        if word is None:
            return match.group(0)
        if word.upper() in ALLOWED_KOREAN_LINE_LATIN:
            return word
        logger.warning("Stripped accidental non-Korean token %r from podcast line", word)
        return ""

    cleaned = _NON_KOREAN_TOKEN_RE.sub(_replace_latin, stripped)
    cleaned = re.sub(r"\s+([,.?!])", r"\1", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned


def _sanitize_podcast_dialogue(podcast: MorningPodcast) -> None:
    for turn in podcast.exchanges:
        turn.injoon_korean = _sanitize_korean_dialogue_line(turn.injoon_korean)
        turn.sunhi_korean = _sanitize_korean_dialogue_line(turn.sunhi_korean)


async def get_or_create_podcast(
    user_id: int | None = None,
    force_refresh: bool = False,
    level: str = "intermediate",
) -> tuple[bytes, str, str, str]:
    level = "beginner" if level == "beginner" else "intermediate"
    cached = None if force_refresh else PODCAST_CACHE.get(level)
    if cached is not None and (user_id is None or user_id not in cached["heard_users"]):
        if user_id is not None:
            cached["heard_users"].add(user_id)
        return (
            cached["audio_bytes"],
            cached["filename"],
            cached["caption"],
            cached["title_uz"],
        )

    async with PODCAST_LOCKS[level]:
        cached = None if force_refresh else PODCAST_CACHE.get(level)
        if cached is not None and (user_id is None or user_id not in cached["heard_users"]):
            if user_id is not None:
                cached["heard_users"].add(user_id)
            return (
                cached["audio_bytes"],
                cached["filename"],
                cached["caption"],
                cached["title_uz"],
            )

        available = [t for t in PODCAST_TOPICS if t not in RECENT_PODCAST_TOPICS] or PODCAST_TOPICS
        topic = random.choice(available)
        RECENT_PODCAST_TOPICS.append(topic)

        if level == "beginner":
            level_spec = (
                "a short, easy SNU 1B–2A beginner Korean conversation (4 to 6 exchanges, short clear sentences, "
                "basic everyday vocabulary, and simple grammar like `-고`, `-아서/어서`, `-을 수 있다`, `-고 싶다`, `-(으)세요`; "
                "do NOT use advanced idioms or `-거든요` / `-더라고요`)"
            )
        else:
            level_spec = (
                "a lively, natural 3-to-4 exchange (6-to-8 line) SNU 2B–3A intermediate Korean conversation "
                "using natural conversational reactions ('진짜요?', '그러게요', '아, 맞아요', '어머, 정말요?') "
                "and expressive conversational endings (`-거든요`, `-잖아요`, `-더라고요`, `-네요`, `-나 봐요`, `-ㄹ까요?`)"
            )

        prompt = (
            f"Create {level_spec} between two 20-something Seoul friends: InJoon (male) and SunHi (female), "
            f"specifically centered on this scenario:\n"
            f"TOPIC: {topic}\n\n"
            "STRICT LANGUAGE & REGISTER RULES:\n"
            "1. `injoon_korean` and `sunhi_korean` MUST contain 100% pure Korean Hangul (only standard numerals/acronyms like KTX, SNS, AI, TOPIK, PC방, 7시 are allowed — NEVER mix Uzbek, English, or any Latin words like 'chiptasi' into the Korean lines).\n"
            "2. Keep ONE consistent polite speech register (`해요체`: `-아/어요`, `-세요`, etc.) throughout the entire conversation and have them address each other strictly as `선희 씨` and `인준 씨` (NEVER mix casual `선희야` or `인준아` with `-요` endings).\n"
            "3. Every single Korean word or expression listed in `key_vocab_uz` MUST actually appear verbatim (or in conjugated form) inside `injoon_korean` or `sunhi_korean`.\n"
            "4. Write clean, grammatically accurate, typo-free Uzbek translations in `title_uz`, `injoon_uzbek`, `sunhi_uzbek`, and `key_vocab_uz` (for example, write `Shunday-a.`, never `Shundau-ya.`).\n"
            "5. Include a playful disagreement, unexpected surprise, or funny twist directly tied to the topic, and avoid generic 'how is the weather / let's go to a cafe' filler unless the topic specifically calls for it.\n"
            "6. For questions, prefer unmistakable Korean question endings (`-나요?`, `-은가요?`, `-을까요?`, `-죠?`, `-어때요?`) over ambiguous `-아/어요?` endings whenever natural. NEVER use single-syllable comic interjections (헐, 휴, 에이, 야), `[bracket]` tags, or '~' / '...' symbols.\n"
            "7. Provide 4 key vocabulary items formatted as `koreyscha — o'zbekcha ma'nosi`."
        )
        res = await generate_with_fallback(
            contents=prompt,
            system_instruction="You are a Korean curriculum creator for Uzbek learners writing pure Korean dialogue and clean, typo-free Uzbek.",
            models=FAST_MODELS,
            response_schema=MorningPodcast,
            temperature=0.85,
            max_output_tokens=1100,
        )
        podcast = MorningPodcast.model_validate_json(res.text)
        _sanitize_podcast_dialogue(podcast)
        badge = PODCAST_LEVEL_BADGE[level]
        raw_title = podcast.title_uz.strip()
        title_uz = raw_title if raw_title.startswith(badge) else f"{badge} {raw_title}"
        podcast.title_uz = title_uz
        audio_bytes, filename = await synthesize_podcast_audio(podcast.exchanges, level=level)
        caption = format_podcast_html(podcast)
        PODCAST_CACHE[level] = {
            "id": uuid.uuid4().hex[:8],
            "audio_bytes": audio_bytes,
            "filename": filename,
            "caption": caption,
            "title_uz": title_uz,
            "heard_users": {user_id} if user_id is not None else set(),
        }
        await asyncio.to_thread(gc.collect)  # keep the GC pause off the event loop
        return audio_bytes, filename, caption, title_uz


async def _send_podcast_to_chat(
    bot,
    chat_id: int,
    audio_bytes: bytes,
    filename: str,
    caption: str,
    title_uz: str,
) -> None:
    audio_title = (title_uz or "Korean Dialogue Podcast")[:64]
    performer = "HaruSori (InJoon & SunHi)"
    if len(caption) <= 1024:
        await _with_retry_after(
            lambda: bot.send_audio(
                chat_id=chat_id,
                audio=io.BytesIO(audio_bytes),
                filename=filename,
                title=audio_title,
                performer=performer,
                caption=caption,
                parse_mode=ParseMode.HTML,
            )
        )
        return

    short_caption = (
        f"🎧 <b>{html.escape(title_uz)}</b>\n"
        "<i>Avval tinglang, so'ng pastdagi matnni tekshiring 👇</i>"
    )
    await _with_retry_after(
        lambda: bot.send_audio(
            chat_id=chat_id,
            audio=io.BytesIO(audio_bytes),
            filename=filename,
            title=audio_title,
            performer=performer,
            caption=short_caption[:1024],
            parse_mode=ParseMode.HTML,
        )
    )
    try:
        await _with_retry_after(
            lambda: bot.send_message(
                chat_id=chat_id,
                text=caption,
                parse_mode=ParseMode.HTML,
            )
        )
    except BadRequest:
        # A 4000-char slice can cut an HTML tag/entity in half; resend the
        # transcript as plain text so the drop still lands.
        plain = html.unescape(re.sub(r"<[^>]+>", "", caption))
        await _with_retry_after(
            lambda: bot.send_message(chat_id=chat_id, text=plain[:4096])
        )


async def build_topik_quiz() -> TopikQuiz:
    prompt = (
        "Generate one realistic TOPIK II (intermediate level, questions 1–20 style) multiple-choice question "
        "testing Korean vocabulary, grammar nuance, or short-passage comprehension. "
        "FORMAT RULES: NEVER use HTML tags (<u>, <b>, <i>, etc.) anywhere in the question — Telegram poll "
        "questions render HTML as literal text. Whenever the question asks about the meaning or a synonym of a "
        "specific word or phrase, wrap that target word/phrase in Korean corner brackets 「...」 "
        "(e.g. 「불평하지」, 「힘을 합친」) and phrase the instruction as "
        "`다음 「 」 안의 부분과 의미가 비슷한 것을 고르십시오.` (never `밑줄 친 부분`). "
        "Provide 4 DISTINCT, non-identical Korean options (each under 70 characters), the 0-based correct_index, "
        "and a crisp Uzbek explanation under 160 characters explaining why the answer is right."
    )
    last_err = None
    for model_list in (FAST_MODELS, ["gemini-3.5-flash", "gemini-3.8-flash"]):
        try:
            res = await generate_with_fallback(
                contents=prompt,
                system_instruction="You are a TOPIK II exam item writer. Every option must be unique.",
                models=model_list,
                response_schema=TopikQuiz,
                temperature=0.65,
                max_output_tokens=450,
            )
            quiz = TopikQuiz.model_validate_json(res.text)
            cleaned = [opt.strip()[:100] for opt in quiz.options if opt.strip()]
            if len(cleaned) == 4 and len(set(cleaned)) == 4 and 0 <= quiz.correct_index < 4:
                quiz.options = cleaned
                return quiz
            last_err = ValueError(f"Duplicate quiz options returned: {cleaned}")
            logger.warning("Retrying quiz generation due to duplicate options: %s", cleaned)
        except Exception as exc:
            last_err = exc

    raise RuntimeError(f"TOPIK savoli yaratilmadi: {last_err}")


def _sanitize_poll_question(text: str) -> str:
    """Telegram poll questions are plain text (no HTML parse_mode).

    Convert any leftover <u>...</u> markers into 「...」, then strip every
    remaining HTML tag so nothing renders as literal markup.
    """
    cleaned = text.replace("<u>", "「").replace("</u>", "」")
    cleaned = re.sub(r"<[^>]+>", "", cleaned)
    return cleaned.strip()


async def send_quiz_to_chat(bot, chat_id: int, quiz: TopikQuiz) -> None:
    options = [opt.strip()[:100] for opt in quiz.options if opt.strip()][:4]
    if len(options) < 2:
        raise ValueError("TOPIK savoli variantlari yetarli emas.")
    correct_id = max(0, min(quiz.correct_index, len(options) - 1))
    question = _sanitize_poll_question(f"📝 TOPIK Mashqi:\n{quiz.question}")[:300]
    await bot.send_poll(
        chat_id=chat_id,
        question=question,
        options=options,
        type="quiz",
        correct_option_id=correct_id,
        explanation=quiz.explanation_uz.strip()[:200],
        is_anonymous=True,
        reply_markup=InlineKeyboardMarkup(
            [[InlineKeyboardButton("🔄 Keyingi savol", callback_data="quiz:next")]]
        ),
    )


async def daily_broadcast_job(context: ContextTypes.DEFAULT_TYPE) -> None:
    try:
        rows = await asyncio.to_thread(get_active_subscribers_with_level)
    except Exception as exc:
        logger.warning("Failed to load subscribers for daily broadcast: %s", exc)
        return
    if not rows:
        logger.info("No active subscribers for daily broadcast.")
        return

    by_level: dict[str, list[int]] = {"beginner": [], "intermediate": []}
    for chat_id, level in rows:
        by_level["beginner" if level == "beginner" else "intermediate"].append(chat_id)

    total = len(rows)
    levels = [lvl for lvl in ("beginner", "intermediate") if by_level[lvl]]
    logger.info(
        "Starting daily broadcast to %d subscribers (%s)...", total, ", ".join(levels)
    )

    # Prepare everything concurrently: both level podcasts and the shared quiz
    # (one quiz serves every subscriber) are independent, so they overlap
    # instead of running back-to-back. return_exceptions=True keeps one
    # failing piece from cancelling the others.
    jobs = [
        get_or_create_podcast(user_id=None, force_refresh=True, level=lvl)
        for lvl in levels
    ]
    jobs.append(build_topik_quiz())
    results: list = await asyncio.gather(*jobs, return_exceptions=True)

    packs: dict[str, tuple[bytes, str, str, str]] = {}
    for lvl, result in zip(levels, results[: len(levels)]):
        if isinstance(result, BaseException):
            logger.error("Daily broadcast podcast failed for level %s: %s", lvl, result)
        else:
            packs[lvl] = result

    quiz_result = results[-1]
    quiz: TopikQuiz | None = None
    if isinstance(quiz_result, BaseException):
        logger.error("Daily broadcast quiz failed: %s", quiz_result)
    else:
        quiz = quiz_result

    for level in levels:
        pack = packs.get(level)
        if pack is None:
            continue
        audio_bytes, filename, caption_html, title_uz = pack
        chat_ids = by_level[level]

        # Bounded fan-out: up to 4 chats at once so a big subscriber list
        # finishes much faster while staying well under Telegram flood limits.
        deliver_sem = asyncio.Semaphore(4)

        async def _deliver(chat_id: int, quiz_item: TopikQuiz | None) -> None:
            async with deliver_sem:
                try:
                    await _send_podcast_to_chat(
                        context.bot,
                        chat_id,
                        audio_bytes,
                        filename,
                        caption_html,
                        title_uz,
                    )
                    if quiz_item is not None:
                        await _with_retry_after(
                            lambda: send_quiz_to_chat(context.bot, chat_id, quiz_item)
                        )
                    await asyncio.sleep(0.1)
                except Exception as user_exc:
                    logger.warning("Failed sending daily drop to %s: %s", chat_id, user_exc)

        await asyncio.gather(*(_deliver(chat_id, quiz) for chat_id in chat_ids))


async def _safe_upsert_subscriber(chat_id: int, first_name: str | None) -> None:
    try:
        await asyncio.to_thread(upsert_subscriber, chat_id, first_name)
    except Exception as exc:
        logger.warning("Background subscriber upsert failed for %s: %s", chat_id, exc)


async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    asyncio.create_task(_safe_upsert_subscriber(update.effective_chat.id, user.first_name))

    bot_username = context.bot.username or "HaruSoriBot"
    share_text = (
        "HaruSori — koreys tilini o'rganish uchun bepul AI murabbiy!\n\n"
        "- 📸 Skrinshot, matn yoki rasm → tahlil va talaffuz audiosi\n"
        "- 🎧 Kunlik 2 kishilik podkast (Beginner / Intermediate)\n"
        "- 📚 Daftar, rasm yoki PDF dagi so'zlardan shaxsiy test (/drill)\n"
        "- 🎙 Talaffuz tekshiruvi va TOPIK II mashqlari\n\n"
        "Hech qanday to'lovsiz, 24/7 ishlaydi — hoziroq sinab ko'ring!"
    )
    share_url = (
        f"https://t.me/share/url?url={quote(f'https://t.me/{bot_username}', safe='')}"
        f"&text={quote(share_text, safe='')}"
    )
    share_inline_keyboard = InlineKeyboardMarkup(
        [[InlineKeyboardButton("📲 Do'stlarga ulashish", url=share_url)]]
    )

    msg = (
        f"Assalomu alaykum, <b>{html.escape(user.first_name or 'do‘stim')}</b>! 👋\n\n"
        "<b>HaruSori</b> — koreys tilini o'rganish uchun sizning shaxsiy AI murabbiyingiz.\n\n"
        "🚀 <b>Hoziroq sinab ko'ring:</b>\n"
        "• <b>Koreyscha matn yoki skrinshot yuboring</b> — o'zbekcha tarjima, grammatika tahlili va talaffuz audiosi.\n"
        "• <b>Koreyscha ovozli xabar yuboring</b> — nutqingizni tekshirib, tabiiy koreyscha variant beraman.\n"
        "• <b>Har kuni 08:30 da (KST)</b> — InJoon va SunHi bilan 2 kishilik podkast hamda TOPIK II testi.\n\n"
        "📍 <b>Quyida doimiy menyu:</b> 🎧 Podcast · 📝 Quiz · 🔊 Pronunciation · 📚 Drill · ⚙️ Settings\n"
        "🔒 <b>Maxfiylik:</b> yuborgan matn, rasm va ovozlaringiz faqat javob tayyorlash uchun ishlatiladi.\n\n"
        "💬 <b>Savol, taklif yoki xatolik bo'lsa:</b> @harusori_support_bot"
    )
    # Telegram allows only ONE reply_markup per message, so the share button
    # goes on the welcome text and the persistent bottom keyboard follows.
    await update.message.reply_text(
        msg,
        parse_mode=ParseMode.HTML,
        reply_markup=share_inline_keyboard,
    )
    await update.message.reply_text(
        "👇 Quyidagi tugmalardan foydalaning:",
        reply_markup=MAIN_MENU_KB,
    )


async def settings_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat_id = update.effective_chat.id
    message = update.message or (
        update.callback_query.message if update.callback_query else None
    )
    if message is None:
        return
    try:
        settings = await asyncio.to_thread(get_subscriber_settings, chat_id)
    except Exception as exc:
        logger.warning("Failed to load settings for %s: %s", chat_id, exc)
        await message.reply_text(
            "⚠️ Sozlamalarni yuklab bo'lmadi. Iltimos, birozdan so'ng qayta urinib ko'ring."
        )
        return
    reply_markup = _build_settings_keyboard(settings["subscribed"], settings["podcast_level"])
    await message.reply_text(SETTINGS_TEXT, parse_mode=ParseMode.HTML, reply_markup=reply_markup)


def _build_settings_keyboard(subscribed: bool, level: str) -> InlineKeyboardMarkup:
    daily_label = (
        "🔔 Kunlik darslar: YOQILGAN" if subscribed else "🔕 Kunlik darslar: O'CHIRILGAN"
    )
    beginner_label = "✅ Beginner" if level == "beginner" else "Beginner"
    intermediate_label = "✅ Intermediate" if level == "intermediate" else "Intermediate"
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton(daily_label, callback_data="settings:toggle_daily")],
            [
                InlineKeyboardButton(beginner_label, callback_data="settings:level:beginner"),
                InlineKeyboardButton(intermediate_label, callback_data="settings:level:intermediate"),
            ],
        ]
    )


async def settings_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    chat_id = update.effective_chat.id
    data = query.data or ""

    if data == "settings:toggle_daily":
        await _safe_answer(query, "⏳ Saqlanmoqda...")
        try:
            current = await asyncio.to_thread(get_subscriber_settings, chat_id)
            new_state = not current["subscribed"]
            await asyncio.to_thread(set_subscription, chat_id, new_state)
            settings = {
                "subscribed": new_state,
                "podcast_level": current["podcast_level"],
            }
        except Exception as exc:
            logger.warning("Failed to toggle daily subscription for %s: %s", chat_id, exc)
            await query.message.reply_text(
                "⚠️ Sozlamani o'zgartirib bo'lmadi. Iltimos, qayta urinib ko'ring."
            )
            return
        await _safe_edit_markup(
            query,
            SETTINGS_TEXT,
            reply_markup=_build_settings_keyboard(
                settings["subscribed"], settings["podcast_level"]
            ),
        )
        return

    if data.startswith("settings:level:"):
        level = data.split(":", 2)[2]
        if level not in ("beginner", "intermediate"):
            await _safe_answer(query, "⚠️ Noto'g'ri daraja.")
            return
        await _safe_answer(query, "⏳ Saqlanmoqda...")
        try:
            await asyncio.to_thread(set_podcast_level, chat_id, level)
            settings = await asyncio.to_thread(get_subscriber_settings, chat_id)
        except Exception as exc:
            logger.warning("Failed to set podcast level for %s: %s", chat_id, exc)
            await query.message.reply_text(
                "⚠️ Sozlamani o'zgartirib bo'lmadi. Iltimos, qayta urinib ko'ring."
            )
            return
        await _safe_edit_markup(
            query,
            SETTINGS_TEXT,
            reply_markup=_build_settings_keyboard(
                settings["subscribed"], settings["podcast_level"]
            ),
        )
        return

    await _safe_answer(query)
    try:
        settings = await asyncio.to_thread(get_subscriber_settings, chat_id)
    except Exception as exc:
        logger.warning("Failed to reload settings for %s: %s", chat_id, exc)
        return
    await _safe_edit_markup(
        query,
        SETTINGS_TEXT,
        reply_markup=_build_settings_keyboard(
            settings["subscribed"], settings["podcast_level"]
        ),
    )


async def _safe_edit_markup(
    query,
    text: str,
    reply_markup: InlineKeyboardMarkup | None = None,
) -> None:
    """edit_message_text that ignores 'Message is not modified' BadRequest."""
    try:
        await query.edit_message_text(
            text,
            parse_mode=ParseMode.HTML,
            reply_markup=reply_markup,
        )
    except BadRequest as exc:
        if "Message is not modified" not in str(exc):
            logger.warning("Settings message edit failed: %s", exc)


async def action_cancel_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    context.user_data["awaiting_tts"] = False
    context.user_data["awaiting_drill"] = False
    await _safe_answer(query)
    try:
        await query.edit_message_text(
            "❌ Bekor qilindi.",
            reply_markup=None,
        )
    except BadRequest as exc:
        if "Message is not modified" not in str(exc):
            logger.warning("Cancel message edit failed: %s", exc)


async def slowtts_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    data = query.data or ""
    token = data.split(":", 1)[1] if ":" in data else ""
    user_id = query.from_user.id
    chat_id = update.effective_chat.id

    text = get_slow_tts(token) if re.fullmatch(r"[a-f0-9]+", token) else None
    if not text:
        await _safe_answer(query, "⚠️ Audio eskirgan. Matnni qaytadan yuboring.")
        return

    wait = check_action_cooldown(user_id, "slowtts", 3.0)
    if wait > 0:
        await _safe_answer(query, f"⏳ Biroz kuting ({wait:.1f} soniya)...")
        return

    await _safe_answer(query, "🐢 0.8x audio tayyorlanmoqda...")
    try:
        audio = await _synthesize_edge_mp3(
            format_korean_prosody(clean_for_tts(text))[:SLOW_TTS_MAX_CHARS],
            VOICE_FEMALE_PRIMARY,
            rate="-20%",
            pitch="+0Hz",
            timeout=30.0,
        )
        if not audio:
            raise RuntimeError("empty audio")
        await context.bot.send_voice(
            chat_id=chat_id,
            voice=io.BytesIO(audio),
            caption=f"🐢 0.8x · {text}"[:1024],
        )
    except Exception as exc:
        logger.warning("Slow TTS failed for %s: %s", chat_id, exc)
        try:
            await context.bot.send_message(
                chat_id=chat_id,
                text="⚠️ 0.8x audio yaratib bo'lmadi. Iltimos, qayta urinib ko'ring.",
            )
        except Exception:
            pass


async def quiz_next_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    user_id = query.from_user.id
    chat_id = update.effective_chat.id

    wait = check_action_cooldown(user_id, "quiz", 5.0)
    if wait > 0:
        await _safe_answer(query, f"⏳ Biroz kuting ({wait:.1f} soniya)...")
        return

    await _safe_answer(query, "⏳ Yangi savol tuzilmoqda...")
    status = None
    try:
        status = await context.bot.send_message(
            chat_id=chat_id,
            text="📝 Yangi TOPIK savoli tuzilmoqda...",
        )
        quiz = await build_topik_quiz()
        await send_quiz_to_chat(context.bot, chat_id, quiz)
        try:
            await status.delete()
        except Exception:
            pass
    except Exception as exc:
        logger.exception("Quiz next callback failed")
        if status is not None:
            try:
                await status.edit_text(f"Xatolik yuz berdi: {exc}")
            except Exception:
                pass


async def drill_listen_missed_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    user_id = query.from_user.id
    chat_id = update.effective_chat.id
    last_missed = context.user_data.get("last_missed") or []
    if not last_missed:
        await _safe_answer(query, "⚠️ So'zlar topilmadi. Qaytadan /drill yuboring.")
        return

    wait = check_action_cooldown(user_id, "drill_tts", 5.0)
    if wait > 0:
        await _safe_answer(query, f"⏳ Biroz kuting ({wait:.1f} soniya)...")
        return

    await _safe_answer(query, "🎙 Audio tayyorlanmoqda...")

    words: list[tuple[str, str]] = []
    total_len = 0
    for item in last_missed:
        ko = str(item.get("ko") or "").strip()
        uz = str(item.get("uz") or "").strip()
        if not ko:
            continue
        add_len = len(ko) + (1 if words else 0)
        if total_len + add_len > 300:
            break
        words.append((ko, uz))
        total_len += add_len

    if not words:
        await context.bot.send_message(
            chat_id=chat_id,
            text="⚠️ Tinglash uchun so'z topilmadi.",
        )
        return

    spoken = ", ".join(ko for ko, _ in words)
    caption_parts = [f"🎙 <b>Xato so'zlar ({len(words)} ta):</b>"]
    for ko, uz in words:
        caption_parts.append(f"• {html.escape(ko)} — {html.escape(uz)}")
    caption = "\n".join(caption_parts)[:1024]

    try:
        audio = await _synthesize_edge_mp3(
            format_korean_prosody(spoken)[:300],
            VOICE_FEMALE_PRIMARY,
            rate="-10%",
            pitch="+0Hz",
            timeout=30.0,
        )
        if not audio:
            raise RuntimeError("empty audio")
        await context.bot.send_voice(
            chat_id=chat_id,
            voice=io.BytesIO(audio),
            caption=caption,
            parse_mode=ParseMode.HTML,
        )
    except Exception as exc:
        logger.warning("Drill listen-missed TTS failed for %s: %s", chat_id, exc)
        await context.bot.send_message(
            chat_id=chat_id,
            text="⚠️ Audio yaratib bo'lmadi. Iltimos, qayta urinib ko'ring.",
        )

async def broadcast_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if ADMIN_ID == 0 or update.effective_user.id != ADMIN_ID:
        return

    replied = update.message.reply_to_message
    raw_text = (update.message.text or "").partition(" ")[2].strip()

    if not replied and not raw_text:
        await update.message.reply_text(
            "📢 <b>Admin Broadcast qo'llanmasi:</b>\n\n"
            "• Istalgan xabarga (matn, rasm, audio) <b>reply</b> qilib <code>/broadcast</code> yozing, yoki\n"
            "• <code>/broadcast Yangilik matni...</code> ko'rinishida yuboring.",
            parse_mode=ParseMode.HTML,
        )
        return

    subscribers = await asyncio.to_thread(get_active_subscribers)
    if not subscribers:
        await update.message.reply_text("Faol obunachilar topilmadi.")
        return

    status = await update.message.reply_text(
        f"📢 {len(subscribers)} ta obunachiga xabar yuborilmoqda..."
    )
    sent = 0
    failed = 0

    for chat_id in subscribers:
        try:
            if replied:
                await context.bot.copy_message(
                    chat_id=chat_id,
                    from_chat_id=update.effective_chat.id,
                    message_id=replied.message_id,
                )
            else:
                await context.bot.send_message(
                    chat_id=chat_id,
                    text=to_safe_html(raw_text),
                    parse_mode=ParseMode.HTML,
                )
            sent += 1
            await asyncio.sleep(0.1)
        except Exception as exc:
            failed += 1
            logger.warning("Broadcast failed for %s: %s", chat_id, exc)

    await status.edit_text(
        f"✅ <b>Broadcast yakunlandi!</b>\n\n"
        f"📨 <b>Yuborildi:</b> {sent} ta\n"
        f"⚠️ <b>Yetib bormadi:</b> {failed} ta",
        parse_mode=ParseMode.HTML,
    )


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    msg = (
        "Koreyscha matn, rasm yoki ovozli xabar yuboring — darhol yordam beraman!\n\n"
        "Yoki pastdagi tugmalardan foydalaning: Podcast · Quiz · Drill · Pronunciation · Settings.\n\n"
        "💬 <b>Savol va aloqa:</b> @harusori_support_bot"
    )
    await update.message.reply_text(msg, parse_mode=ParseMode.HTML)


async def stats_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user_id = update.effective_user.id
    if ADMIN_ID == 0:
        await update.message.reply_text(
            f"🔑 Sizning Telegram ID: <code>{user_id}</code>\n"
            "Uni Render → <b>Environment</b> bo'limiga <code>ADMIN_ID</code> nomi bilan qo'shing.",
            parse_mode=ParseMode.HTML,
        )
        return

    if user_id != ADMIN_ID:
        return

    subscribers = await asyncio.to_thread(get_active_subscribers)
    ram_mb = get_memory_mb()
    now_kst = datetime.now(KST).strftime("%Y-%m-%d %H:%M KST")

    msg = (
        "📊 <b>HaruSori Admin Statistikasi</b>\n\n"
        f"👥 <b>Faol obunachilar:</b> {len(subscribers)} ta\n"
        f"🧠 <b>Server RAM:</b> {ram_mb:.1f} MB / 512 MB\n"
        "⏰ <b>Kunlik dars vaqti:</b> 08:30 KST\n"
        f"🕒 <b>Hozirgi vaqt:</b> {now_kst}"
    )
    await update.message.reply_text(msg, parse_mode=ParseMode.HTML)


async def stop_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await asyncio.to_thread(set_subscription, update.effective_chat.id, False)
    await update.message.reply_text(
        "Kunlik podkast va testlar to'xtatildi. Qayta yoqish uchun /resume yozing."
    )


async def resume_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    await asyncio.to_thread(upsert_subscriber, update.effective_chat.id, user.first_name)
    await update.message.reply_text("Kunlik podkast va testlar qayta yoqildi! 🔥")


PODCAST_BEGINNER_ARGS = {"1b", "2a", "easy", "beginner"}
PODCAST_INTERMEDIATE_ARGS = {"3a", "hard", "intermediate"}


async def _deliver_podcast(
    bot,
    chat_id: int,
    user_id: int,
    level: str,
    status_msg,
) -> None:
    try:
        audio_bytes, filename, caption_html, title_uz = await get_or_create_podcast(
            user_id=user_id, force_refresh=False, level=level
        )
        await _send_podcast_to_chat(
            bot,
            chat_id,
            audio_bytes,
            filename,
            caption_html,
            title_uz,
        )
        try:
            await status_msg.delete()
        except Exception:
            pass
    except RetryAfter as exc:
        logger.warning("Podcast delivery hit Telegram RetryAfter: %ss", exc.retry_after)
        try:
            await status_msg.edit_text(
                f"Telegram cheklovi tufayli biroz kuting ({exc.retry_after} soniya) va qayta urining."
            )
        except Exception:
            pass
    except Exception as exc:
        logger.exception("Podcast delivery failed")
        try:
            await status_msg.edit_text(f"Xatolik yuz berdi: {exc}")
        except Exception:
            pass


async def podcast_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user_id = update.effective_user.id
    args = context.args or []
    arg = args[0].strip().lower() if args else ""

    if arg in PODCAST_BEGINNER_ARGS:
        level = "beginner"
    elif arg in PODCAST_INTERMEDIATE_ARGS:
        level = "intermediate"
    else:
        keyboard = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("🟢 Beginner (1B–2A)", callback_data="podcast:beginner"),
                    InlineKeyboardButton("🔵 Intermediate (2B–3A)", callback_data="podcast:intermediate"),
                ]
            ]
        )
        await update.message.reply_text(
            "🎧 <b>Koreyscha Podkast darajasini tanlang:</b>",
            parse_mode=ParseMode.HTML,
            reply_markup=keyboard,
        )
        return

    wait = check_cooldown(
        user_id,
        store=PODCAST_USER_COOLDOWN,
        cooldown=PODCAST_COOLDOWN_SECONDS,
    )
    if wait > 0:
        await update.message.reply_text(
            f"⏳ Yangi podkast olish uchun biroz kuting ({wait:.0f} soniya)..."
        )
        return

    status = await update.message.reply_text("⏳ Podkast tayyorlanmoqda...")
    await _deliver_podcast(
        context.bot,
        update.effective_chat.id,
        user_id,
        level,
        status,
    )


async def podcast_level_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    await query.answer()

    user_id = query.from_user.id
    level = query.data.split(":", 1)[1]
    wait = check_cooldown(
        user_id,
        store=PODCAST_USER_COOLDOWN,
        cooldown=PODCAST_COOLDOWN_SECONDS,
    )
    if wait > 0:
        await query.message.reply_text(
            f"⏳ Yangi podkast olish uchun biroz kuting ({wait:.0f} soniya)..."
        )
        return

    try:
        status = await query.edit_message_text("⏳ Podkast tayyorlanmoqda...")
    except Exception:
        status = await query.message.reply_text("⏳ Podkast tayyorlanmoqda...")

    await _deliver_podcast(
        context.bot,
        query.message.chat_id,
        user_id,
        level,
        status,
    )


async def _clear_awaiting_states(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    cmd = (update.message.text or "").split()[0].split("@")[0].lower() if update.message else ""
    if cmd != "/tts" and context.user_data.get("awaiting_tts"):
        context.user_data["awaiting_tts"] = False
    if cmd != "/drill" and context.user_data.get("awaiting_drill"):
        context.user_data["awaiting_drill"] = False


async def cancel_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    context.user_data["awaiting_tts"] = False
    context.user_data["awaiting_drill"] = False
    await update.message.reply_text("❌ Bekor qilindi.")


def _parse_drill_json(raw_text: str) -> tuple[list[dict[str, str]], list[str]]:
    cleaned = raw_text.strip()
    cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned, flags=re.I)
    cleaned = re.sub(r"\s*```$", "", cleaned)
    data = json.loads(cleaned)
    if not isinstance(data, dict):
        raise ValueError("Invalid JSON root object")

    words: list[dict[str, str]] = []
    seen_ko: set[str] = set()
    raw_words = data.get("words")
    if isinstance(raw_words, list):
        for entry in raw_words:
            if not isinstance(entry, dict):
                continue
            ko = str(entry.get("ko") or "").strip()
            uz = str(entry.get("uz") or "").strip()
            if not ko or not uz or not re.search(r"[가-힣]", ko):
                continue
            key = ko.lower()
            if key in seen_ko:
                continue
            seen_ko.add(key)
            words.append({"ko": ko, "uz": uz})
            if len(words) >= MAX_DRILL_WORDS:
                break

    distractors: list[str] = []
    seen_dist: set[str] = set()
    raw_dist = data.get("extra_distractors")
    if isinstance(raw_dist, list):
        for item in raw_dist:
            text = str(item or "").strip()
            if not text:
                continue
            key = text.lower()
            if key in seen_dist:
                continue
            seen_dist.add(key)
            distractors.append(text)

    return words, distractors


def _build_drill_questions(
    source_words: list[dict[str, str]],
    all_words: list[dict[str, str]],
    extra_distractors: list[str],
) -> list[dict]:
    pool = list(source_words)
    random.shuffle(pool)
    selected = pool[: min(len(pool), DRILL_ROUND_SIZE)]

    questions: list[dict] = []
    for item in selected:
        ko = item["ko"]
        correct_uz = item["uz"]
        used_uz = {correct_uz.strip().lower()}
        wrong_options: list[str] = []

        other_words = [w["uz"].strip() for w in all_words if w["uz"].strip()]
        random.shuffle(other_words)
        for cand in other_words:
            if cand.lower() not in used_uz:
                used_uz.add(cand.lower())
                wrong_options.append(cand)
                if len(wrong_options) >= 3:
                    break

        if len(wrong_options) < 3:
            dist_pool = [d.strip() for d in extra_distractors if d.strip()]
            random.shuffle(dist_pool)
            for cand in dist_pool:
                if cand.lower() not in used_uz:
                    used_uz.add(cand.lower())
                    wrong_options.append(cand)
                    if len(wrong_options) >= 3:
                        break

        if len(wrong_options) < 3:
            fb_pool = list(FALLBACK_UZ_DISTRACTORS)
            random.shuffle(fb_pool)
            for cand in fb_pool:
                if cand.lower() not in used_uz:
                    used_uz.add(cand.lower())
                    wrong_options.append(cand)
                    if len(wrong_options) >= 3:
                        break

        placeholder_idx = 1
        while len(wrong_options) < 3:
            cand = f"variant {placeholder_idx}"
            placeholder_idx += 1
            if cand.lower() not in used_uz:
                used_uz.add(cand.lower())
                wrong_options.append(cand)

        options = wrong_options[:3] + [correct_uz]
        random.shuffle(options)
        questions.append(
            {
                "ko": ko,
                "correct_uz": correct_uz,
                "options": options,
                "correct_idx": options.index(correct_uz),
            }
        )

    return questions


def _format_drill_preview(words: list[dict[str, str]]) -> tuple[str, InlineKeyboardMarkup]:
    total_found = len(words)
    lines = [f"📋 <b>Topilgan so'zlar ({total_found} ta):</b>"]
    for idx, w in enumerate(words[:DRILL_ROUND_SIZE], start=1):
        lines.append(f"{idx}. {html.escape(w['ko'])} — {html.escape(w['uz'])}")
    if total_found > DRILL_ROUND_SIZE:
        lines.append(
            f"\n<i>...va yana {total_found - DRILL_ROUND_SIZE} ta so'z. "
            f"Har bir raundda tasodifiy {DRILL_ROUND_SIZE} tasi beriladi.</i>"
        )
    text = "\n".join(lines)[:3900]
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    f"✅ Testni boshlash ({min(total_found, DRILL_ROUND_SIZE)} ta savol)",
                    callback_data="drill:start",
                )
            ],
            [InlineKeyboardButton("❌ Bekor qilish", callback_data="drill:cancel")],
        ]
    )
    return text, keyboard


def _render_drill_question(session: dict) -> tuple[str, InlineKeyboardMarkup]:
    idx = session["index"]
    questions = session["questions"]
    total = len(questions)
    q = questions[idx]
    opts = q["options"]
    text = (
        f"📝 <b>Savol {idx + 1}/{total}</b>\n\n"
        f"<b>「{html.escape(q['ko'])}」</b> so'zining tarjimasi qaysi?\n\n"
        f"<b>A)</b> {html.escape(opts[0])}\n"
        f"<b>B)</b> {html.escape(opts[1])}\n"
        f"<b>C)</b> {html.escape(opts[2])}\n"
        f"<b>D)</b> {html.escape(opts[3])}"
    )
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("A", callback_data=f"drill:ans:{idx}:0"),
                InlineKeyboardButton("B", callback_data=f"drill:ans:{idx}:1"),
            ],
            [
                InlineKeyboardButton("C", callback_data=f"drill:ans:{idx}:2"),
                InlineKeyboardButton("D", callback_data=f"drill:ans:{idx}:3"),
            ],
            [InlineKeyboardButton("⏹ Mashqni tugatish", callback_data="drill:finish")],
        ]
    )
    return text, keyboard


async def _safe_edit_drill(query, text: str, reply_markup: InlineKeyboardMarkup | None = None) -> None:
    try:
        await query.edit_message_text(
            text,
            parse_mode=ParseMode.HTML,
            reply_markup=reply_markup,
        )
    except BadRequest as exc:
        if "Message is not modified" not in str(exc):
            raise


async def _process_drill_input(
    status_msg,
    context: ContextTypes.DEFAULT_TYPE,
    contents,
) -> None:
    try:
        async with MEDIA_SEMAPHORE:
            response = await generate_with_fallback(
                contents=contents,
                system_instruction="You extract Korean vocabulary and Uzbek translations into strict JSON only.",
                models=FAST_MODELS,
                temperature=0.2,
                max_output_tokens=None,
            )

        words, distractors = _parse_drill_json(response.text or "")
        if not words:
            await status_msg.edit_text(
                "⚠️ Koreyscha so'zlar topilmadi. Iltimos, aniqroq ro'yxat, rasm yoki PDF yuboring."
            )
            return

        context.user_data["drill_words"] = words
        context.user_data["drill_distractors"] = distractors
        preview_text, keyboard = _format_drill_preview(words)
        await status_msg.edit_text(
            preview_text,
            parse_mode=ParseMode.HTML,
            reply_markup=keyboard,
        )
    except Exception as exc:
        logger.exception("Error processing drill input")
        await status_msg.edit_text(f"⚠️ So'zlarni ajratishda xatolik yuz berdi: {exc}")


async def drill_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    context.user_data["awaiting_drill"] = True
    context.user_data["awaiting_tts"] = False
    await update.message.reply_text(
        "📚 Koreyscha so'zlar ro'yxatini matn, rasm (foto) yoki PDF ko'rinishida yuboring — "
        "tarjimalarini topib, test tuzib beraman! (60 tagacha so'z qabul qilinadi, har bir raundda 20 tagacha savol.)\n\n"
        "Bekor qilish uchun /cancel yuboring.",
        reply_markup=CANCEL_INLINE_KB,
    )


def _extract_pdf_text_sync(pdf_bytes: bytes) -> str:
    from pypdf import PdfReader

    reader = PdfReader(io.BytesIO(pdf_bytes))
    chunks: list[str] = []
    for page in reader.pages[:MAX_DRILL_PDF_PAGES]:
        chunks.append(page.extract_text() or "")
    return "\n".join(chunks)[:MAX_DRILL_PDF_CHARS]


async def handle_drill_pdf(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.message
    if message is None:
        return
    if not context.user_data.pop("awaiting_drill", False):
        await message.reply_text(
            "📄 PDF dan test tuzish uchun avval /drill buyrug'ini yuboring, keyin PDF ni jo'nating."
        )
        return

    wait = check_cooldown(update.effective_user.id)
    if wait > 0:
        await message.reply_text(f"Biroz kuting ({wait:.1f} soniya)...")
        return

    doc = message.document
    if not doc:
        return
    if doc.file_size and doc.file_size > MAX_DRILL_PDF_BYTES:
        await update.message.reply_text(
            "⚠️ PDF fayl juda katta (maksimal 8 MB). Iltimos, kichikroq fayl yoki skrinshot yuboring."
        )
        return

    status_msg = await update.message.reply_text("⏳ So'zlar ajratilmoqda va tarjima qilinmoqda...")
    try:
        tg_file = await doc.get_file()
        pdf_bytes = bytes(await tg_file.download_as_bytearray())
        if len(pdf_bytes) > MAX_DRILL_PDF_BYTES:
            await status_msg.edit_text(
                "⚠️ PDF fayl juda katta (maksimal 8 MB). Iltimos, kichikroq fayl yoki skrinshot yuboring."
            )
            return

        extracted_text = await asyncio.to_thread(_extract_pdf_text_sync, pdf_bytes)
        if len(re.findall(r"[가-힣]", extracted_text)) < 10:
            await status_msg.edit_text(
                "⚠️ Bu PDF skanerlangan/rasm ko'rinishida bo'lishi mumkin. "
                "Iltimos, sahifaning skrinshotini yoki rasmini (foto) yuboring."
            )
            return

        await _process_drill_input(
            status_msg,
            context,
            [DRILL_EXTRACT_PROMPT, extracted_text],
        )
    except Exception as exc:
        logger.exception("Error processing drill PDF")
        await status_msg.edit_text(f"⚠️ PDF o'qishda xatolik yuz berdi: {exc}")


async def drill_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    data = query.data or ""

    if data == "drill:listen_missed":
        await drill_listen_missed_callback(update, context)
        return

    if data == "drill:cancel":
        for key in ("active_drill", "drill_words", "drill_distractors", "last_missed"):
            context.user_data.pop(key, None)
        await query.answer()
        await _safe_edit_drill(query, "❌ Mashq bekor qilindi.")
        return

    if data == "drill:finish":
        for key in ("active_drill", "drill_words", "drill_distractors", "last_missed"):
            context.user_data.pop(key, None)
        await query.answer("✅ Mashq tugatildi!")
        suffix = "\n\n✅ <i>Mashq tugatildi. Yangi test uchun /drill yuboring.</i>"
        current_text = (
            query.message.text_html
            if query.message and query.message.text_html
            else html.escape((query.message.text or "") if query.message else "")
        )
        if "Mashq tugatildi. Yangi test uchun /drill yuboring." not in current_text:
            max_base = 4096 - len(suffix)
            if len(current_text) > max_base:
                current_text = current_text[:max_base]
            current_text = f"{current_text}{suffix}"
        await _safe_edit_drill(query, current_text, reply_markup=None)
        return

    if data in ("drill:start", "drill:retry_missed"):
        all_words = context.user_data.get("drill_words")
        if not all_words:
            await query.answer("⚠️ Sessiya tugadi. Qaytadan /drill yuboring.", show_alert=False)
            return

        if data == "drill:retry_missed":
            source_words = context.user_data.get("last_missed") or []
            if not source_words:
                await query.answer("⚠️ Sessiya tugadi. Qaytadan /drill yuboring.", show_alert=False)
                return
        else:
            source_words = all_words

        extra_distractors = context.user_data.get("drill_distractors") or []
        questions = _build_drill_questions(source_words, all_words, extra_distractors)
        session = {"questions": questions, "index": 0, "score": 0, "missed": []}
        context.user_data["active_drill"] = session
        await query.answer()
        q_text, keyboard = _render_drill_question(session)
        await _safe_edit_drill(query, q_text, reply_markup=keyboard)
        return

    match = re.match(r"^drill:ans:(\d+):(\d+)$", data)
    if not match:
        await query.answer()
        return

    session = context.user_data.get("active_drill")
    if not session:
        await query.answer("⚠️ Sessiya tugadi. Qaytadan /drill yuboring.", show_alert=False)
        return

    q_idx = int(match.group(1))
    opt_idx = int(match.group(2))
    if q_idx != session["index"]:
        await query.answer()
        return

    q = session["questions"][q_idx]
    if opt_idx == q["correct_idx"]:
        session["score"] += 1
        toast = "✅ To'g'ri!"
    else:
        session["missed"].append({"ko": q["ko"], "uz": q["correct_uz"]})
        toast = f"❌ Xato! To'g'ri: {q['correct_uz']}"

    await query.answer(toast[:190], show_alert=False)
    session["index"] += 1

    if session["index"] < len(session["questions"]):
        q_text, keyboard = _render_drill_question(session)
        await _safe_edit_drill(query, q_text, reply_markup=keyboard)
        return

    missed = session["missed"]
    score = session["score"]
    total = len(session["questions"])
    pct = round((score / total) * 100) if total else 0
    context.user_data["last_missed"] = missed

    summary_lines = [f"🎉 <b>Natija: {score}/{total} ({pct}%)</b>"]
    if missed:
        summary_lines.append(f"\n❌ <b>Xato qilingan so'zlar ({len(missed)} ta):</b>")
        for item in missed:
            line = f"• {html.escape(item['ko'])} — {html.escape(item['uz'])}"
            if len("\n".join(summary_lines)) + len(line) + 1 > 3900:
                summary_lines.append("<i>...va boshqa so'zlar</i>")
                break
            summary_lines.append(line)

    buttons = []
    if missed:
        buttons.append(
            [
                InlineKeyboardButton(
                    f"🔁 Xatolarni qayta ishlash ({len(missed)} ta)",
                    callback_data="drill:retry_missed",
                )
            ]
        )
        buttons.append(
            [
                InlineKeyboardButton(
                    "🎙 Xato so'zlarni tinglash",
                    callback_data="drill:listen_missed",
                )
            ]
        )
    buttons.append([InlineKeyboardButton("🔄 Yana mashq qilish", callback_data="drill:start")])
    buttons.append([InlineKeyboardButton("✅ Mashqni tugatish", callback_data="drill:finish")])
    await _safe_edit_drill(
        query,
        "\n".join(summary_lines),
        reply_markup=InlineKeyboardMarkup(buttons),
    )


async def _send_tts_voice(message, user_id: int, text: str, no_hangul_msg: str) -> None:
    if not re.search(r"[가-힣]", text):
        await message.reply_text(no_hangul_msg, parse_mode=ParseMode.HTML)
        return

    wait = check_cooldown(user_id)
    if wait > 0:
        await message.reply_text(f"Biroz kuting ({wait:.1f} soniya)...")
        return

    spoken = text.strip()[:300]
    audio_path = None
    try:
        audio_path = await synthesize_korean(spoken)
        slow_kb = slow_tts_keyboard(spoken)
        with open(audio_path, "rb") as audio_file:
            await message.reply_voice(
                voice=audio_file,
                caption=f"🔊 {spoken}"[:1024],
                reply_markup=slow_kb,
            )
    except Exception as exc:
        logger.exception("TTS command failed")
        await message.reply_text(f"Talaffuz yaratishda xatolik: {exc}")
    finally:
        if audio_path and os.path.exists(audio_path):
            os.remove(audio_path)


async def _prompt_tts_input(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.message
    if message is None:
        return
    context.user_data["awaiting_tts"] = True
    context.user_data["awaiting_drill"] = False
    await message.reply_text(
        "🎙 Koreyscha so'z, gap yoki rasm yuboring — men uni ovozga aylantirib beraman!\n\n"
        "Bekor qilish uchun /cancel yuboring.",
        reply_markup=CANCEL_INLINE_KB,
    )


async def tts_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.message
    if message is None:
        return
    text = " ".join(context.args or []).strip()
    if not text:
        # Only a real /tts command may carry inline text; never treat other
        # message text (e.g. a menu button label) as Korean input.
        raw = (message.text or "").strip()
        if raw.lower().startswith("/tts"):
            text = raw.partition(" ")[2].strip()
    if not text:
        await _prompt_tts_input(update, context)
        return

    context.user_data["awaiting_tts"] = False
    context.user_data["awaiting_drill"] = False
    await _send_tts_voice(
        update.message,
        update.effective_user.id,
        text,
        "⚠️ Iltimos, koreyscha so'z yoki gap yuboring. Masalan:\n"
        "<code>/tts 오늘 날씨가 정말 좋네요</code>",
    )


async def handle_tts_photo(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if context.user_data.pop("awaiting_drill", False):
        wait = check_cooldown(update.effective_user.id)
        if wait > 0:
            await update.message.reply_text(f"Biroz kuting ({wait:.1f} soniya)...")
            raise ApplicationHandlerStop

        status_msg = await update.message.reply_text("⏳ So'zlar ajratilmoqda va tarjima qilinmoqda...")
        try:
            tg_file = await update.message.photo[-1].get_file()
            img_bytes = bytes(await tg_file.download_as_bytearray())
            await _process_drill_input(
                status_msg,
                context,
                [types.Part.from_bytes(data=img_bytes, mime_type="image/jpeg"), DRILL_EXTRACT_PROMPT],
            )
        except Exception as exc:
            logger.exception("Error downloading drill photo")
            await status_msg.edit_text(f"⚠️ Rasmni o'qishda xatolik yuz berdi: {exc}")
        raise ApplicationHandlerStop

    caption = (update.message.caption or "").strip()
    is_caption_tts = bool(re.match(r"^/tts(?:@\w+)?(?:\s|$)", caption, flags=re.I))
    is_awaiting = bool(context.user_data.pop("awaiting_tts", False))
    if not is_awaiting and not is_caption_tts:
        return

    wait = check_cooldown(update.effective_user.id)
    if wait > 0:
        await update.message.reply_text(f"Biroz kuting ({wait:.1f} soniya)...")
        raise ApplicationHandlerStop

    status_msg = await update.message.reply_text("🔍 Rasmdagi koreyscha matn o'qilmoqda...")
    audio_path = None
    try:
        async with MEDIA_SEMAPHORE:
            tg_file = await update.message.photo[-1].get_file()
            img_bytes = bytes(await tg_file.download_as_bytearray())
            contents = [
                types.Part.from_bytes(data=img_bytes, mime_type="image/jpeg"),
                "Extract only the visible Korean Hangul text from this image accurately. "
                "Return ONLY the Korean text with no extra explanation, no romanization, and no translation.",
            ]
            response = await generate_with_fallback(
                contents=contents,
                system_instruction="You are a precise Korean OCR extractor. Return ONLY the Korean text.",
                models=FAST_MODELS,
                temperature=0.1,
                max_output_tokens=400,
            )

        extracted_text = (response.text or "").strip()
        if not re.search(r"[가-힣]", extracted_text):
            await status_msg.edit_text("⚠️ Rasmda koreyscha matn topilmadi.")
            raise ApplicationHandlerStop

        spoken = extracted_text[:300]
        audio_path = await synthesize_korean(spoken)
        slow_kb = slow_tts_keyboard(spoken)
        with open(audio_path, "rb") as audio_file:
            await update.message.reply_voice(
                voice=audio_file,
                caption=f"🔊 {spoken}"[:1024],
                reply_markup=slow_kb,
            )
        try:
            await status_msg.delete()
        except Exception:
            pass
    except ApplicationHandlerStop:
        raise
    except Exception as exc:
        logger.exception("Error processing TTS photo")
        await status_msg.edit_text(f"Rasmni ovozga aylantirishda xatolik: {exc}")
    finally:
        if audio_path and os.path.exists(audio_path):
            os.remove(audio_path)

    raise ApplicationHandlerStop


async def quiz_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    wait = check_cooldown(update.effective_user.id)
    if wait > 0:
        await update.message.reply_text(f"Biroz kuting ({wait:.1f} soniya)...")
        return

    status = await update.message.reply_text("📝 TOPIK savoli tuzilmoqda...")
    try:
        quiz = await build_topik_quiz()
        await send_quiz_to_chat(context.bot, update.effective_chat.id, quiz)
        await status.delete()
    except Exception as exc:
        logger.exception("Quiz command failed")
        await status.edit_text(f"Xatolik yuz berdi: {exc}")


async def handle_text_or_photo(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return

    # Layer 2 persistent menu buttons: route BEFORE awaiting_* states, cooldown
    # and Gemini chat so button labels are never sent to the model.
    btn_text = (update.message.text or "").strip()
    if not update.message.photo and btn_text in MENU_BUTTONS:
        context.user_data["awaiting_tts"] = False
        context.user_data["awaiting_drill"] = False
        if btn_text == BTN_PODCAST:
            await podcast_cmd(update, context)
        elif btn_text == BTN_QUIZ:
            await quiz_cmd(update, context)
        elif btn_text == BTN_TTS:
            await _prompt_tts_input(update, context)
        elif btn_text == BTN_DRILL:
            await drill_cmd(update, context)
        elif btn_text == BTN_SETTINGS:
            await settings_cmd(update, context)
        return

    if not update.message.photo and update.message.text and context.user_data.pop("awaiting_drill", False):
        wait = check_cooldown(update.effective_user.id)
        if wait > 0:
            await update.message.reply_text(f"Biroz kuting ({wait:.1f} soniya)...")
            return
        status_msg = await update.message.reply_text("⏳ So'zlar ajratilmoqda va tarjima qilinmoqda...")
        await _process_drill_input(
            status_msg,
            context,
            [DRILL_EXTRACT_PROMPT, update.message.text.strip()],
        )
        return

    if not update.message.photo and update.message.text and context.user_data.pop("awaiting_tts", False):
        await _send_tts_voice(
            update.message,
            update.effective_user.id,
            update.message.text.strip(),
            "⚠️ Iltimos, koreyscha so'z yoki gap yuboring. Masalan:\n"
            "<code>/tts 오늘 날씨가 정말 좋네요</code>",
        )
        return

    wait = check_cooldown(update.effective_user.id)
    if wait > 0:
        await update.message.reply_text(f"Biroz kuting ({wait:.1f} soniya)...")
        return

    status_msg = await update.message.reply_text("⚡ Tahlil qilinmoqda...")

    try:
        cache_key = None
        if not update.message.photo and update.message.text:
            plain_text = update.message.text.strip()
            if plain_text and len(plain_text) <= 500:
                cache_key = plain_text.lower()
                cached = EXPLAIN_CACHE.get(cache_key)
                if cached is not None:
                    cached_at, cached_explanation, cached_tts = cached
                    if time.monotonic() - cached_at <= CACHE_TTL_SECONDS:
                        await safe_edit_html(status_msg, cached_explanation)
                        if cached_tts:
                            asyncio.create_task(
                                send_voice_background(
                                    context.bot,
                                    update.effective_chat.id,
                                    cached_tts,
                                    "Talaffuz (ko-KR)",
                                )
                            )
                        return
                    EXPLAIN_CACHE.pop(cache_key, None)

        async with MEDIA_SEMAPHORE:
            contents = []
            if update.message.photo:
                photos = update.message.photo
                photo = photos[-2] if len(photos) >= 2 else photos[-1]
                tg_file = await context.bot.get_file(photo.file_id)
                img_bytes = bytes(await tg_file.download_as_bytearray())
                contents.append(types.Part.from_bytes(data=img_bytes, mime_type="image/jpeg"))
                caption = update.message.caption or "Ushbu rasmdagi koreyscha matnni tahlil qiling."
                contents.append(caption)
            elif update.message.text:
                contents.append(update.message.text)

            response = await generate_with_fallback(
                contents=contents,
                system_instruction=EXPLAIN_PROMPT,
                models=FAST_MODELS,
                temperature=0.3,
                max_output_tokens=750,
            )

        explanation, tts_text = parse_reply_and_tts(response.text or "")
        if cache_key and explanation:
            if cache_key not in EXPLAIN_CACHE and len(EXPLAIN_CACHE) >= CACHE_MAX_ITEMS:
                EXPLAIN_CACHE.pop(next(iter(EXPLAIN_CACHE)), None)
            EXPLAIN_CACHE[cache_key] = (time.monotonic(), explanation, tts_text)

        await safe_edit_html(status_msg, explanation)

        if tts_text:
            asyncio.create_task(
                send_voice_background(
                    context.bot,
                    update.effective_chat.id,
                    tts_text,
                    "Talaffuz (ko-KR)",
                )
            )

    except Exception as exc:
        logger.exception("Error processing text/photo")
        await status_msg.edit_text(f"Xatolik yuz berdi: {exc}")


async def handle_voice(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    wait = check_cooldown(update.effective_user.id)
    if wait > 0:
        await update.message.reply_text(f"Biroz kuting ({wait:.1f} soniya)...")
        return

    voice = update.message.voice
    if voice.file_size and voice.file_size > MAX_VOICE_BYTES:
        await update.message.reply_text("Ovozli xabar juda uzun (maksimal 3 MB / ~10 daqiqa).")
        return

    status_msg = await update.message.reply_text("🎙 Tinglanmoqda...")

    try:
        async with MEDIA_SEMAPHORE:
            tg_file = await context.bot.get_file(voice.file_id)
            audio_bytes = bytes(await tg_file.download_as_bytearray())

            contents = [
                types.Part.from_bytes(data=audio_bytes, mime_type="audio/ogg"),
                "Foydalanuvchining koreyscha nutqini tahlil qiling va tabiiy koreyscha variantni bering.",
            ]

            response = await generate_with_fallback(
                contents=contents,
                system_instruction=VOICE_COACH_PROMPT,
                models=FAST_MODELS,
                temperature=0.3,
                max_output_tokens=750,
            )

        feedback, tts_text = parse_reply_and_tts(response.text or "")
        await safe_edit_html(status_msg, feedback)

        if tts_text:
            asyncio.create_task(
                send_voice_background(
                    context.bot,
                    update.effective_chat.id,
                    tts_text,
                    "Tabiiy talaffuz (Shadowing uchun)",
                )
            )

    except Exception as exc:
        logger.exception("Error processing voice message")
        await status_msg.edit_text(f"Ovozni tahlil qilishda xatolik: {exc}")


async def post_init(application: Application) -> None:
    commands = [
        BotCommand("start", "Asosiy menyuni ochish"),
        BotCommand("podcast", "2 kishilik koreyscha podkast"),
        BotCommand("quiz", "TOPIK II test savoli"),
        BotCommand("tts", "Koreyscha matn yoki rasm talaffuzi"),
        BotCommand("drill", "So'zlar ro'yxatidan shaxsiy test"),
        BotCommand("help", "Qisqa yo'riqnoma"),
    ]
    try:
        await application.bot.set_my_commands(commands)
        logger.info("Telegram slash command menu registered.")
    except Exception as exc:
        logger.warning("Failed to register Telegram slash command menu: %s", exc)

    if ADMIN_ID != 0:
        try:
            await application.bot.send_message(
                chat_id=ADMIN_ID,
                text="🟢 HaruSori ishga tushdi!",
            )
        except Exception as exc:
            logger.warning("Failed to send startup admin ping: %s", exc)


def _reset_async_primitives() -> None:
    """Rebuild loop-bound asyncio primitives for a fresh event loop."""
    global GEMINI_PACE_LOCK, PODCAST_LOCKS, MEDIA_SEMAPHORE, AUDIO_SEMAPHORE
    GEMINI_PACE_LOCK = asyncio.Lock()
    PODCAST_LOCKS = {"beginner": asyncio.Lock(), "intermediate": asyncio.Lock()}
    MEDIA_SEMAPHORE = asyncio.Semaphore(4)
    AUDIO_SEMAPHORE = asyncio.Semaphore(3)


def _build_application() -> Application:
    app = (
        Application.builder()
        .token(TELEGRAM_TOKEN)
        .post_init(post_init)
        .connect_timeout(15.0)
        .read_timeout(30.0)
        .write_timeout(30.0)
        .build()
    )

    app.job_queue.run_repeating(heartbeat_job, interval=30, first=5)
    app.job_queue.run_daily(
        daily_broadcast_job,
        time=dt_time(hour=8, minute=30, tzinfo=KST),
        name="morning_korean_drop",
    )

    app.add_handler(
        MessageHandler(filters.COMMAND, _clear_awaiting_states),
        group=-1,
    )
    app.add_handler(MessageHandler(filters.PHOTO, handle_tts_photo), group=-1)

    app.add_handler(CommandHandler("start", start_cmd))
    app.add_handler(CommandHandler("broadcast", broadcast_cmd))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("stats", stats_cmd))
    app.add_handler(CommandHandler("stop", stop_cmd))
    app.add_handler(CommandHandler("resume", resume_cmd))
    app.add_handler(CommandHandler("podcast", podcast_cmd))
    app.add_handler(
        CallbackQueryHandler(podcast_level_callback, pattern=r"^podcast:(beginner|intermediate)$")
    )
    app.add_handler(CommandHandler("quiz", quiz_cmd))
    app.add_handler(CallbackQueryHandler(quiz_next_callback, pattern=r"^quiz:next$"))
    app.add_handler(CommandHandler("tts", tts_cmd))
    app.add_handler(CommandHandler("drill", drill_cmd))
    app.add_handler(CallbackQueryHandler(drill_callback, pattern=r"^drill:"))
    app.add_handler(CommandHandler("cancel", cancel_cmd))
    app.add_handler(CommandHandler("settings", settings_cmd))
    app.add_handler(CallbackQueryHandler(settings_callback, pattern=r"^settings:"))
    app.add_handler(CallbackQueryHandler(action_cancel_callback, pattern=r"^action:cancel$"))
    app.add_handler(CallbackQueryHandler(slowtts_callback, pattern=r"^slowtts:[a-f0-9]+$"))
    app.add_handler(MessageHandler(filters.Document.PDF, handle_drill_pdf))
    app.add_handler(MessageHandler(filters.VOICE, handle_voice))
    app.add_handler(
        MessageHandler((filters.TEXT | filters.PHOTO) & ~filters.COMMAND, handle_text_or_photo)
    )
    return app


def main() -> None:
    threading.Thread(target=start_health_server, daemon=True).start()

    init_db()
    logger.info("Neon database initialized.")

    while True:
        try:
            # run_polling() closes its event loop on exit and a shut-down
            # Application/Updater cannot be restarted, so every attempt needs
            # a brand-new loop, fresh loop-bound primitives and a new app.
            asyncio.set_event_loop(asyncio.new_event_loop())
            _reset_async_primitives()
            app = _build_application()
            logger.info("HaruSori bot polling started.")
            app.run_polling(drop_pending_updates=False, bootstrap_retries=-1)
            break
        except Exception:
            logger.exception("Polling crashed unexpectedly; restarting in 5 seconds...")
            time.sleep(5)


if __name__ == "__main__":
    main()
