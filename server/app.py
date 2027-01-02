import asyncio
import base64
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
import fcntl
import gzip
import hashlib
import hmac
import html
import http.client
import inspect
import ipaddress
import json
import os
import re
import secrets
import shutil
import socket
import ssl
import struct
import subprocess
import tempfile
import threading
import time
import traceback
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional
from urllib.parse import parse_qs, quote, unquote, urljoin, urlparse

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response, StreamingResponse
from pyrogram import Client, enums, filters
from pyrogram.errors import FloodWait, MessageNotModified
from pyrogram.types import (
    BotCommand,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    User,
)

try:
    import tgcrypto  # noqa: F401
    TGCRYPTO_OK = True
except Exception:
    TGCRYPTO_OK = False

try:
    from cryptography.hazmat.primitives import hashes as crypto_hashes
    from cryptography.hazmat.primitives import serialization as crypto_ser
    from cryptography.hazmat.primitives.asymmetric import ec as crypto_ec
    from cryptography.hazmat.primitives.asymmetric import padding as crypto_pad
    from cryptography.hazmat.primitives.asymmetric import rsa as crypto_rsa
    CRYPTO_LIB_OK = True
except Exception:
    CRYPTO_LIB_OK = False

# =============================================================================
# ENVIRONMENT & CORE CONFIGURATION
# =============================================================================
BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
API_ID = int(os.getenv("TELEGRAM_API_ID", "6"))
API_HASH = os.getenv("TELEGRAM_API_HASH", "eb06d4abfb49dc3eeb1aeb98ae0f581e")
ENV_OWNER_ID = int(os.getenv("TELEGRAM_OWNER_ID", "0") or 0)
WORKER_SHARED_SECRET = os.getenv("WORKER_SHARED_SECRET", "").strip()

ALLOWED_ORIGINS = [
    o.strip().rstrip("/")
    for o in os.getenv("ALLOWED_ORIGINS", "https://ystream.pages.dev").split(",")
    if o.strip().startswith("https://")
] or ["https://ystream.pages.dev"]

LIVE_TARGET_DELAY_SEC = max(5, min(60, int(os.getenv("LIVE_TARGET_DELAY_SEC", "20") or 20)))
FORCE_PROXY_LIVE = os.getenv("FORCE_PROXY_LIVE", "false").strip().lower() in ("1", "true", "yes", "on")
MIN_APP_VERSION = max(0, int(os.getenv("MIN_APP_VERSION", "13") or 13))

if not BOT_TOKEN:
    raise RuntimeError("TELEGRAM_BOT_TOKEN missing")

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
BACKUP_DIR = DATA_DIR / "backups"
CACHE_DIR = Path("/tmp/yplay_chunks")
INGEST_DIR = Path("/tmp/yplay_ingest")
SUB_STORE_DIR = DATA_DIR / "subs"

LIBRARY_FILE = DATA_DIR / "yplay_library.json"
PLUSTV_CACHE_FILE = DATA_DIR / "plustv_cache.json"
DEVICES_FILE = DATA_DIR / "devices.json"
PENDING_OTPS_FILE = DATA_DIR / "pending_otps.json"
REVOKED_TOKENS_FILE = DATA_DIR / "revoked_tokens.json"
PROGRESS_FILE = DATA_DIR / "device_progress.json"
DIALOG_STATE_FILE = DATA_DIR / "dialog_state.json"
OWNER_FILE = DATA_DIR / "owner.json"
STATE_FILE = DATA_DIR / "system_state.json"
HEALTH_FILE = DATA_DIR / "channel_health.json"
AUDIT_LOG_FILE = DATA_DIR / "audit.log"
SECRET_FILE = DATA_DIR / "master_secret.key"
FILE_LOCK_PATH = DATA_DIR / ".ystream_store.lock"
SESSION_FILE = DATA_DIR / "ystream_bot"

# Ephemeral per-process token solely for internal 127.0.0.1 ffmpeg/ffprobe calls
INTERNAL_LOOPBACK_TOKEN = secrets.token_urlsafe(24)

# +PlusTV & Resolver Config
PLUSTV_API_URL = os.getenv("PLUSTV_API_URL", "https://api.npoint.io/3564a6de494bfc2d5d00").strip()
PLUSTV_JIO_APIS = (
    "https://plustvapi.streamxyess.workers.dev/?id=",
    "https://geolive.streamxlive.workers.dev/?id=",
)
CATEGORY_ORDER = (
    "Entertainment",
    "Movies",
    "Kids",
    "Sports",
    "Infotainment",
    "Music",
    "News",
    "Lifestyle",
    "Devotional",
    "General",
)
PLUSTV_PALETTE = (
    "#d92323", "#c2410c", "#6d28d9", "#be185d", "#0f766e",
    "#1d4ed8", "#047857", "#7e22ce", "#0369a1", "#b91c1c",
)
PLUSTV_UA = "PlusTV/1.0"
JIO_UA = (
    "Mozilla/5.0 (Linux; Android 15; Pixel 9) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/150.0.0.0 Mobile Safari/537.36"
)
SUNNXT_UA = "Mozilla/5.0 (Linux; Android 13; SunNXT) AppleWebKit/537.36"
SUNNXT_REFERER = "https://www.sunnxt.com/"
SUNNXT_ORIGIN = "https://www.sunnxt.com"
TIVIMATE_UA = "TiviMate/5.1.0 (Linux; Android 11)"
TIVIMATE_SHORT_UA = "TiviMate/5.1.0"

PLUSTV_CACHE_TTL = 1800
PLUSTV_RESOLVE_CACHE_TTL = 240
PLUSTV_JIO_RACE_TIMEOUT = 4.5
LIVE_REFRESH_JIO_SEC = 300
LIVE_REFRESH_OTHER_SEC = 4500
LIVE_PROXY_CHUNK_SIZE = 65536
LIVE_PROXY_QUEUE_MAX = 48
LIVE_MANIFEST_MAX_BYTES = 4 * 1024 * 1024
LIVE_POOL_MAX_PER_ORIGIN = 8
LIVE_POOL_IDLE_TTL = 25.0
MIN_FEED_RAW_COUNT = 20
MIN_FEED_CLEAN_COUNT = 15

# Auth, OTP, Tickets & Logs
OTP_TTL_SEC = 300               # 5-minute UTC expiry
OTP_MAX_ATTEMPTS = 5
PENDING_OTP_KEEP_SEC = 1800
CHALLENGE_TTL_SEC = 120
LIVE_TICKET_TTL_SEC = 120       # Short-lived live HLS proxy ticket (~2 min)
YPLAY_TICKET_TTL_SEC = 21600    # Long-lived YPlay VOD Range ticket (6h)
IP_THROTTLE_WINDOW_SEC = 300
IP_THROTTLE_MAX_HITS = 25
IP_FAIL_MAX_HITS = 12
DIALOG_TTL_SEC = 600
SESSION_COOKIE_NAME = "ystream_session"
SESSION_COOKIE_MAX_AGE = 34560000  # ~400 days (browser cap; silently refreshed on boot)
ANOMALY_ALERT_COOLDOWN_SEC = 900
AUDIT_MAX_BYTES = 512 * 1024


def detect_mem_cache_blocks() -> int:
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                total_mb = int(line.split()[1]) // 1024
                if total_mb >= 3500:
                    return 192
                if total_mb >= 1800:
                    return 96
                return 64
    except Exception:
        pass
    return 64


IST_TZ = timezone(timedelta(hours=5, minutes=30))
CHUNK_SIZE = 1024 * 1024
HTTP_READ_SIZE = 131072
HTTP_QUEUE_MAX = 32
FFMPEG_READ_SIZE = 65536
MAX_CACHE_BYTES = int(1.5 * 1024 * 1024 * 1024)
MIN_FREE_DISK_BYTES = 400 * 1024 * 1024
MAX_MEM_BLOCKS = detect_mem_cache_blocks()
MAX_CONCURRENT_TRANSMISSIONS = 6
MAX_TG_STORE_BYTES = 2000 * 1024 * 1024
MAX_EXT_SUB_BYTES = 2 * 1024 * 1024   # Hard 2 MB subtitle cap (safe for WebView)
MAX_CONCURRENT_PLAY_PROCS = 3
DEVICE_ONLINE_TTL = 45
CACHE_PRUNE_COOLDOWN = 60.0
START_TIME = time.time()

NATIVE_AUDIO_CODECS = {"aac", "mp3", "opus", "vorbis", "flac"}
REMUX_NEEDED_EXTS = (".mkv", ".avi", ".ts", ".m2ts", ".flv", ".wmv")
SURROUND_HINT_RE = re.compile(r"\b(ac3|dd5\.1|ddp|eac3|dts|truehd|atmos)\b", re.IGNORECASE)
VIDEO_EXTS = (".mp4", ".mkv", ".webm", ".mov", ".avi", ".m4v", ".ts")
SUB_EXTS = (".srt", ".vtt")
FASTSTART_EXTS = (".mp4", ".m4v", ".mov")
EXPIRED_HTTP_CODES = {401, 403, 404, 405, 410, 416, 451}

LANG_NAMES = {
    "tam": "Tamil", "ta": "Tamil", "tamil": "Tamil",
    "hin": "Hindi", "hi": "Hindi", "hindi": "Hindi",
    "tel": "Telugu", "te": "Telugu", "telugu": "Telugu",
    "mal": "Malayalam", "ml": "Malayalam", "malayalam": "Malayalam",
    "kan": "Kannada", "kn": "Kannada", "kannada": "Kannada",
    "eng": "English", "en": "English", "english": "English",
    "jpn": "Japanese", "jap": "Japanese", "ja": "Japanese",
    "kor": "Korean", "ko": "Korean",
    "spa": "Spanish", "es": "Spanish",
    "fre": "French", "fra": "French", "fr": "French",
}

for d in (DATA_DIR, BACKUP_DIR, CACHE_DIR, INGEST_DIR, SUB_STORE_DIR):
    d.mkdir(parents=True, exist_ok=True)
try:
    os.chmod(DATA_DIR, 0o700)
except Exception:
    pass

# =============================================================================
# APP, CORS, PYROGRAM CLIENT & GLOBAL LOCKS
# =============================================================================
app = FastAPI(title="YStream Server v13")
app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["GET", "POST", "HEAD", "OPTIONS"],
    allow_headers=[
        "Authorization", "Content-Type", "Range", "If-Range", "If-None-Match",
        "Last-Event-ID", "X-YStream-App", "X-YStream-Ticket", "Cache-Control",
    ],
    expose_headers=[
        "Content-Length", "Content-Range", "Accept-Ranges",
        "Content-Type", "Date", "ETag", "Retry-After",
    ],
)

_client_kwargs = {
    "name": str(SESSION_FILE),
    "api_id": API_ID,
    "api_hash": API_HASH,
    "bot_token": BOT_TOKEN,
    "workdir": str(DATA_DIR),
    "workers": 8,
}
if "max_concurrent_transmissions" in inspect.signature(Client.__init__).parameters:
    _client_kwargs["max_concurrent_transmissions"] = MAX_CONCURRENT_TRANSMISSIONS
tg_client = Client(**_client_kwargs)

_JSON_LOCK = threading.RLock()
_AUTH_LOCK = threading.RLock()
_LIVE_LOCK = threading.RLock()
_PROXY_LOCK = threading.Lock()
_AUDIT_LOCK = threading.Lock()
_ADMIN_OP_LOCK = asyncio.Lock()

_DISK_WRITE_POOL = ThreadPoolExecutor(max_workers=1)
_LIVE_API_POOL = ThreadPoolExecutor(max_workers=10)
_HEALTH_SCAN_POOL = ThreadPoolExecutor(max_workers=4)  # Bounded concurrency
_SSL_CTX = ssl.create_default_context()

active_play_procs: OrderedDict[str, asyncio.subprocess.Process] = OrderedDict()
ACTIVE_PROXY_RESPS: set = set()
play_proc_lock = asyncio.Lock()
prewarm_sem = asyncio.Semaphore(1)
ingest_sem = asyncio.Semaphore(1)
msg_refresh_lock = asyncio.Lock()
live_sync_lock = asyncio.Lock()
health_scan_lock = asyncio.Lock()
msg_cache: dict[str, Message] = {}
MEM_BLOCK_CACHE: OrderedDict[tuple[str, int], bytes] = OrderedDict()
prewarm_tasks: dict[str, asyncio.Task] = {}
ingest_jobs: dict[str, dict] = {}
state_subscribers: dict[asyncio.Queue, str] = {}   # queue -> device_id ("" for unassoc)
SSE_RECENT_EVENTS: OrderedDict[int, str] = OrderedDict()
SSE_EVENT_SEQ: int = 0
bulk_upload_buffers: dict[int, dict] = {}

# Live TV (+PlusTV) in-memory state
PLUSTV_CHANNELS: list[dict] = []          # Filtered, merged, category-ordered channels
PLUSTV_RAW_MAP: dict[str, dict] = {}      # channel_id/uid -> variant dict for resolver
PLUSTV_META: dict = {"last_sync": 0.0, "source": "none", "last_error": "", "sig": "", "raw_count": 0}
CHANNEL_HEALTH: dict[str, dict] = {}
QUARANTINED_UIDS: set[str] = set()
LIVE_SESSIONS: dict[str, dict] = {}
LIVE_RESOLVE_CACHE: dict[str, dict] = {}
_HOST_SAFE_CACHE: dict[str, tuple[bool, float]] = {}

AUTH_CHALLENGES: dict[str, dict] = {}     # challenge_id -> {nonce, otp_id, expires_at}
IP_THROTTLE: dict[str, dict] = {}         # ip -> {hits: [...], fails: [...]}
ANOMALY_ALERT_TS: dict[str, float] = {}   # device_id -> last alert ts

LAST_SYSTEM_UPDATE: float = time.time()
LAST_CACHE_PRUNE: float = 0.0
LAST_DISK_CHECK: float = 0.0
DISK_FREE_LOW: bool = False
LAST_PROGRESS_FLUSH: float = time.time()
LAST_DEVICES_FLUSH: float = time.time()
ACTIVE_STREAMS_COUNT: int = 0
ACTIVE_ITEM_IDS: dict[str, int] = {}
LAST_KNOWN_TUNNEL: str = ""
LAST_DIAG: dict = {
    "tgcrypto": TGCRYPTO_OK,
    "crypto_lib": CRYPTO_LIB_OK,
    "max_concurrent_transmissions": _client_kwargs.get("max_concurrent_transmissions", 1),
    "item_id": "",
    "avg_mbps": 0.0,
    "last_error": "",
    "updated_at": 0,
}


# =============================================================================
# CROSS-PROCESS FILE LOCKING, ATOMIC WRITES, BACKUPS & AUDIT LOG
# =============================================================================
@contextmanager
def cross_process_lock():
    FILE_LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(FILE_LOCK_PATH, "a+") as lf:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            try:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)
            except Exception:
                pass


def read_json(path: Path, default):
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        bak = path.with_suffix(path.suffix + ".bak")
        if bak.exists():
            try:
                return json.loads(bak.read_text(encoding="utf-8"))
            except Exception:
                pass
        return default


def write_json(path: Path, data, secure: bool = False, backup: bool = True):
    global LAST_SYSTEM_UPDATE
    with _JSON_LOCK:
        with cross_process_lock():
            if backup and path.exists():
                bak = path.with_suffix(path.suffix + ".bak")
                try:
                    shutil.copy2(path, bak)
                    if secure:
                        os.chmod(bak, 0o600)
                except Exception:
                    pass
            tmp = path.with_suffix(f".{os.getpid()}.{threading.get_ident()}.tmp")
            raw = json.dumps(data, indent=2, ensure_ascii=False)
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(raw)
                f.flush()
                os.fsync(f.fileno())
            if secure:
                try:
                    os.chmod(tmp, 0o600)
                except Exception:
                    pass
            os.replace(tmp, path)
            LAST_SYSTEM_UPDATE = time.time()


def audit_log(event: str, **fields):
    """Rotated JSONL audit log strictly stripped of tokens, OTPs, cookies, and tickets."""
    banned = {"token", "session_token", "token_hash", "otp", "otp_hmac", "cookie", "ticket", "signature", "secret", "password"}
    safe_fields = {
        k: truncate_text(str(v), 120)
        for k, v in fields.items()
        if str(k).lower() not in banned
    }
    entry = {"ts": int(time.time()), "event": str(event)[:40], **safe_fields}
    line = json.dumps(entry, ensure_ascii=False) + "\n"
    with _AUDIT_LOCK:
        try:
            if AUDIT_LOG_FILE.exists() and AUDIT_LOG_FILE.stat().st_size >= AUDIT_MAX_BYTES:
                rotated = AUDIT_LOG_FILE.with_suffix(".log.1")
                os.replace(AUDIT_LOG_FILE, rotated)
                try:
                    os.chmod(rotated, 0o600)
                except Exception:
                    pass
            fd = os.open(str(AUDIT_LOG_FILE), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            with os.fdopen(fd, "a", encoding="utf-8") as f:
                f.write(line)
        except Exception:
            pass


def _load_or_create_master_secret() -> bytes:
    env_sec = os.getenv("YSTREAM_MASTER_SECRET", "").strip()
    if len(env_sec) >= 24:
        return env_sec.encode("utf-8")
    if SECRET_FILE.exists():
        try:
            existing = SECRET_FILE.read_text(encoding="utf-8").strip()
            if len(existing) >= 32:
                try:
                    os.chmod(SECRET_FILE, 0o600)
                except Exception:
                    pass
                return existing.encode("utf-8")
        except Exception:
            pass
    generated = secrets.token_urlsafe(48)
    fd = os.open(str(SECRET_FILE), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(generated)
        f.flush()
        os.fsync(f.fileno())
    return generated.encode("utf-8")


MASTER_SECRET: bytes = _load_or_create_master_secret()


def utc_ms() -> int:
    return int(time.time() * 1000)


def sha256_hex(val: str) -> str:
    return hashlib.sha256(str(val or "").encode("utf-8")).hexdigest()


def hmac_hex(val: str, purpose: str = "otp") -> str:
    msg = f"{purpose}:{val}".encode("utf-8")
    return hmac.new(MASTER_SECRET, msg, hashlib.sha256).hexdigest()


def _b64u_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _b64u_decode(s: str) -> bytes:
    clean = str(s or "").strip()
    return base64.urlsafe_b64decode((clean + ("=" * (-len(clean) % 4))).encode("ascii"))


# =============================================================================
# FORMATTING & SYSTEM HELPERS
# =============================================================================
def fmt_uptime(sec: float) -> str:
    s = int(max(0, sec))
    d, s = divmod(s, 86400)
    h, s = divmod(s, 3600)
    m, s = divmod(s, 60)
    if d > 0:
        return f"{d}d {h}h {m}m"
    return f"{h}h {m}m" if h > 0 else f"{m}m {s}s"


def fmt_ago(ts: float) -> str:
    if not ts or ts <= 0:
        return "Never"
    diff = int(max(0, time.time() - ts))
    if diff < 10:
        return "Just now"
    if diff < 60:
        return f"{diff}s ago"
    if diff < 3600:
        return f"{diff // 60}m ago"
    if diff < 86400:
        return f"{diff // 3600}h ago"
    return datetime.fromtimestamp(ts, tz=IST_TZ).strftime("%d %b %I:%M %p")


def fmt_ist_full(ts: float) -> str:
    return "Unknown" if (not ts or ts <= 0) else datetime.fromtimestamp(ts, tz=IST_TZ).strftime("%d %b %Y, %I:%M:%S %p IST")


def fmt_clock_now() -> str:
    return datetime.now(IST_TZ).strftime("%I:%M:%S %p IST")


def truncate_text(text: str, max_len: int) -> str:
    s = re.sub(r"\s+", " ", str(text or "")).strip()
    return s if len(s) <= max_len else s[: max(1, max_len - 2)].rstrip() + ".."


def fmt_bytes(size: int) -> str:
    if not size or size <= 0:
        return "0 MB"
    gb = size / (1024 * 1024 * 1024)
    return f"{gb:.2f} GB" if gb >= 1.0 else f"{size / (1024 * 1024):.1f} MB"


def sanitize_filename_for_disk(name: str) -> str:
    base = os.path.basename(str(name or "").replace("\\", "/")).strip()
    base = re.sub(r"[^a-zA-Z0-9._() -]", "_", base)
    stem, ext = os.path.splitext(base)
    if ext.lower() not in VIDEO_EXTS:
        ext = ".mp4"
    return f"{(stem.strip(' .') or f'Movie_{int(time.time())}')[:110]}{ext}"


def render_progress_bar(pct: int, width: int = 12) -> str:
    filled = int(round((max(0, min(100, int(pct))) / 100.0) * width))
    return ("█" * filled) + ("░" * (width - filled))


def build_ingest_table_html(title: str, size_bytes: int, stage: str, pct: int, note: str = "") -> str:
    p = max(0, min(100, int(pct)))
    rows = [
        "Field   Details",
        "--------------------------------------",
        f"File    {truncate_text(title, 29)}",
        f"Size    {fmt_bytes(size_bytes) if size_bytes > 0 else 'Streaming'}",
        f"Stage   {stage}",
        f"Prog    [{render_progress_bar(p, 12)}] {p}%",
    ]
    out = f"<pre>{html.escape(chr(10).join(rows))}</pre>"
    return f"{out}\n{note}" if note else out


def item_requires_remux(title: str, audio_codec: str = "") -> bool:
    low = str(title or "").lower()
    ac = str(audio_codec or "").lower()
    return bool(
        low.endswith(REMUX_NEEDED_EXTS)
        or (ac and ac not in NATIVE_AUDIO_CODECS)
        or bool(SURROUND_HINT_RE.search(low))
    )


def get_active_tunnel_url() -> str:
    global LAST_KNOWN_TUNNEL
    for cmd in (
        ["journalctl", "-u", "ystream-tunnel", "-n", "500", "--no-pager"],
        ["sudo", "-n", "journalctl", "-u", "ystream-tunnel", "-n", "500", "--no-pager"],
    ):
        try:
            out = subprocess.check_output(cmd, text=True, stderr=subprocess.DEVNULL, timeout=3)
            matches = re.findall(r"https://[a-zA-Z0-9-]+\.trycloudflare\.com", out)
            if matches:
                LAST_KNOWN_TUNNEL = matches[-1]
                return LAST_KNOWN_TUNNEL
        except Exception:
            pass
    return LAST_KNOWN_TUNNEL


def get_sys_stats() -> dict:
    mem_used_mb, mem_total_mb = 0, 0
    try:
        info = {}
        for line in Path("/proc/meminfo").read_text().splitlines():
            k, v = line.split(":", 1)
            info[k.strip()] = int(v.strip().split()[0])
        total_kb = info.get("MemTotal", 0)
        avail_kb = info.get("MemAvailable", info.get("MemFree", 0))
        mem_total_mb = total_kb // 1024
        mem_used_mb = max(0, (total_kb - avail_kb) // 1024)
    except Exception:
        pass
    disk_used_gb, disk_total_gb = 0.0, 0.0
    try:
        du = shutil.disk_usage("/")
        disk_total_gb = du.total / (1024 ** 3)
        disk_used_gb = du.used / (1024 ** 3)
    except Exception:
        pass
    return {
        "mem_used_mb": mem_used_mb,
        "mem_total_mb": mem_total_mb,
        "disk_used_gb": disk_used_gb,
        "disk_total_gb": disk_total_gb,
    }


# =============================================================================
# STARTUP SCHEMA MIGRATION & PERSISTENT STORES
# =============================================================================
def _migrate_device_record(did: str, rec: dict) -> Optional[dict]:
    if not isinstance(rec, dict):
        return None
    clean_id = re.sub(r"[^a-zA-Z0-9_-]", "", str(rec.get("device_id") or did or ""))[:64]
    if len(clean_id) < 6:
        return None
    # Legacy auto-registered entries without token_hash stay non-authenticated until OTP verified
    status = str(rec.get("status") or ("active" if rec.get("token_hash") else "revoked")).lower()
    if status not in ("active", "revoked"):
        status = "revoked"
    ctype = str(rec.get("client_type") or "").lower()
    if ctype not in ("web", "app"):
        ctype = "app" if clean_id.startswith(("app_", "tv_")) else "web"
    return {
        "device_id": clean_id,
        "name": truncate_text(rec.get("name") or rec.get("client_model") or "Device", 40),
        "client_type": ctype,
        "device_model": truncate_text(rec.get("device_model") or rec.get("client_model") or "", 64),
        "user_agent": str(rec.get("user_agent") or "")[:240],
        "token_hash": str(rec.get("token_hash") or ""),
        "pubkey_hash": str(rec.get("pubkey_hash") or ""),
        "key_backend": str(rec.get("key_backend") or ""),
        "status": status,
        "created_at": int(rec.get("created_at") or time.time()),
        "last_seen": float(rec.get("last_seen") or 0.0),
        "last_ip": str(rec.get("last_ip") or "")[:64],
        "last_city": str(rec.get("last_city") or "")[:64],
        "last_country": str(rec.get("last_country") or "")[:16],
        "explicit_offline": bool(rec.get("explicit_offline", False)),
        "activity": str(rec.get("activity") or "idle") if str(rec.get("activity") or "") in ("live", "yplay", "idle") else "idle",
        "media_num": max(0, int(rec.get("media_num") or 0)),
        "playing": truncate_text(rec.get("playing") or "", 64),
        "revoked_at": int(rec.get("revoked_at") or 0),
    }


def init_stores():
    if PLUSTV_CACHE_FILE.exists():
        try:
            cached = json.loads(PLUSTV_CACHE_FILE.read_text(encoding="utf-8"))
            if isinstance(cached, list) and len(cached) >= MIN_FEED_CLEAN_COUNT:
                with _LIVE_LOCK:
                    PLUSTV_CHANNELS.clear()
                    PLUSTV_CHANNELS.extend([c for c in cached if isinstance(c, dict) and c.get("uid")])
                    PLUSTV_META["source"] = "cache"
                    PLUSTV_META["last_sync"] = PLUSTV_CACHE_FILE.stat().st_mtime
        except Exception:
            pass

    devs_raw = read_json(DEVICES_FILE, {})
    clean_devs: dict[str, dict] = {}
    if isinstance(devs_raw, dict):
        for k, v in devs_raw.items():
            m = _migrate_device_record(k, v)
            if m and m.get("token_hash"):
                clean_devs[m["device_id"]] = m
    write_json(DEVICES_FILE, clean_devs, secure=True, backup=True)

    pending_raw = read_json(PENDING_OTPS_FILE, {})
    if not isinstance(pending_raw, dict):
        write_json(PENDING_OTPS_FILE, {}, secure=True, backup=False)

    rev_raw = read_json(REVOKED_TOKENS_FILE, [])
    if not isinstance(rev_raw, list):
        write_json(REVOKED_TOKENS_FILE, [], secure=True, backup=True)

    lib = read_json(LIBRARY_FILE, [])
    if not isinstance(lib, list):
        write_json(LIBRARY_FILE, [], backup=True)
    else:
        clean_lib, changed = [], False
        for x in lib:
            if not isinstance(x, dict):
                changed = True
                continue
            if not isinstance(x.get("external_subs"), list):
                x["external_subs"] = []
                changed = True
            stype = x.get("source_type", "telegram")
            if stype == "telegram":
                x.setdefault("source_type", "telegram")
                if x.get("ingest_state") or x.get("ingest_progress"):
                    x["ingest_state"], x["ingest_progress"] = "", 0
                    changed = True
                clean_lib.append(x)
            elif stype == "http" and x.get("source_url"):
                x["ingest_state"], x["ingest_progress"] = "direct", 0
                clean_lib.append(x)
            else:
                changed = True
        if changed or len(clean_lib) != len(lib):
            write_json(LIBRARY_FILE, clean_lib, backup=True)

    if not isinstance(read_json(PROGRESS_FILE, {}), dict):
        write_json(PROGRESS_FILE, {}, backup=True)
    if not isinstance(read_json(DIALOG_STATE_FILE, {}), dict):
        write_json(DIALOG_STATE_FILE, {}, backup=False)
    if not isinstance(read_json(HEALTH_FILE, {}), dict):
        write_json(HEALTH_FILE, {"health": {}, "quarantined": []}, backup=False)


init_stores()

DEVICES_MEM: dict[str, dict] = read_json(DEVICES_FILE, {}) or {}
PENDING_OTPS_MEM: dict[str, dict] = read_json(PENDING_OTPS_FILE, {}) or {}
REVOKED_TOKEN_HASHES: set[str] = set(str(x) for x in (read_json(REVOKED_TOKENS_FILE, []) or []) if isinstance(x, str) and x)
_raw_prog = read_json(PROGRESS_FILE, {})
PROGRESS_MEM: dict[str, dict] = _raw_prog if isinstance(_raw_prog, dict) else {}
_raw_dlg = read_json(DIALOG_STATE_FILE, {})
bot_dialog_state: dict[str, dict] = {str(k): v for k, v in (_raw_dlg if isinstance(_raw_dlg, dict) else {}).items() if isinstance(v, dict)}
_raw_health = read_json(HEALTH_FILE, {"health": {}, "quarantined": []})
if isinstance(_raw_health, dict):
    CHANNEL_HEALTH.update(_raw_health.get("health") if isinstance(_raw_health.get("health"), dict) else {})
    QUARANTINED_UIDS.update(str(u) for u in (_raw_health.get("quarantined") or []) if isinstance(u, str))

_raw_state = read_json(STATE_FILE, {"maintenance": False, "stopped": False, "state_version": 1})
if not isinstance(_raw_state, dict):
    _raw_state = {"maintenance": False, "stopped": False, "state_version": 1}
SYSTEM_STOPPED: bool = bool(_raw_state.get("maintenance", _raw_state.get("stopped", False)))
STATE_VERSION: int = max(1, int(_raw_state.get("state_version") or 1))
write_json(STATE_FILE, {"maintenance": SYSTEM_STOPPED, "stopped": SYSTEM_STOPPED, "state_version": STATE_VERSION, "updated_at": int(time.time())}, secure=True, backup=True)


def save_health_store():
    write_json(HEALTH_FILE, {"health": dict(CHANNEL_HEALTH), "quarantined": sorted(QUARANTINED_UIDS)}, backup=False)


def get_dialog_state(uid: int) -> Optional[dict]:
    st = bot_dialog_state.get(str(uid))
    if not isinstance(st, dict):
        return None
    ts = float(st.get("ts") or 0.0)
    if ts > 0 and (time.time() - ts) > DIALOG_TTL_SEC:
        clear_dialog_state(uid)
        return None
    return st


def set_dialog_state(uid: int, payload: dict):
    d = dict(payload)
    d["ts"] = time.time()
    bot_dialog_state[str(uid)] = d
    write_json(DIALOG_STATE_FILE, bot_dialog_state, backup=False)


def clear_dialog_state(uid: int):
    if bot_dialog_state.pop(str(uid), None) is not None:
        write_json(DIALOG_STATE_FILE, bot_dialog_state, backup=False)


def flush_devices_to_disk(force: bool = False):
    global LAST_DEVICES_FLUSH
    now = time.time()
    if force or (now - LAST_DEVICES_FLUSH) >= 25.0:
        LAST_DEVICES_FLUSH = now
        with _AUTH_LOCK:
            snap = {k: dict(v) for k, v in DEVICES_MEM.items()}
        write_json(DEVICES_FILE, snap, secure=True, backup=True)


def flush_progress_to_disk(force: bool = False):
    global LAST_PROGRESS_FLUSH
    now = time.time()
    if force or (now - LAST_PROGRESS_FLUSH) >= 15.0:
        LAST_PROGRESS_FLUSH = now
        write_json(PROGRESS_FILE, {k: dict(v) for k, v in PROGRESS_MEM.items() if isinstance(v, dict)}, backup=True)


def state_dict_public() -> dict:
    return {
        "maintenance": SYSTEM_STOPPED,
        "stopped": SYSTEM_STOPPED,
        "state_version": STATE_VERSION,
        "min_app_version": MIN_APP_VERSION,
        "live_target_delay_sec": LIVE_TARGET_DELAY_SEC,
        "force_proxy_live": FORCE_PROXY_LIVE,
        "server_utc_ms": utc_ms(),
    }


# =============================================================================
# ACTIVE PROXY TRACKER, SSE BROADCASTER & MAINTENANCE MODE (/shutdown, /resume)
# =============================================================================
def register_proxy_resp(resp):
    with _PROXY_LOCK:
        ACTIVE_PROXY_RESPS.add(resp)


def unregister_proxy_resp(resp):
    with _PROXY_LOCK:
        ACTIVE_PROXY_RESPS.discard(resp)


def close_all_active_proxies():
    with _PROXY_LOCK:
        conns = list(ACTIVE_PROXY_RESPS)
        ACTIVE_PROXY_RESPS.clear()
    for r in conns:
        try:
            r.close()
        except Exception:
            pass


def broadcast_event(event_type: str = "state", extra: Optional[dict] = None, target_device_id: str = ""):
    global SSE_EVENT_SEQ
    SSE_EVENT_SEQ += 1
    ev_id = SSE_EVENT_SEQ
    data = {
        "type": event_type,
        "maintenance": SYSTEM_STOPPED,
        "stopped": SYSTEM_STOPPED,
        "state_version": STATE_VERSION,
        "min_app_version": MIN_APP_VERSION,
        "server_utc_ms": utc_ms(),
    }
    if extra:
        data.update(extra)
    payload = json.dumps(data)
    if not target_device_id:
        SSE_RECENT_EVENTS[ev_id] = payload
        while len(SSE_RECENT_EVENTS) > 40:
            SSE_RECENT_EVENTS.popitem(last=False)
    for q, dev_id in list(state_subscribers.items()):
        if target_device_id and dev_id != target_device_id:
            continue
        if q.full():
            try:
                q.get_nowait()
            except Exception:
                pass
        try:
            q.put_nowait((ev_id, payload))
        except Exception:
            pass


def set_system_stopped(stopped: bool):
    global SYSTEM_STOPPED, STATE_VERSION, LAST_SYSTEM_UPDATE
    SYSTEM_STOPPED = bool(stopped)
    STATE_VERSION += 1
    LAST_SYSTEM_UPDATE = time.time()
    write_json(
        STATE_FILE,
        {"maintenance": SYSTEM_STOPPED, "stopped": SYSTEM_STOPPED, "state_version": STATE_VERSION, "updated_at": int(time.time())},
        secure=True,
        backup=True,
    )
    broadcast_event("state")
    if SYSTEM_STOPPED:
        close_all_active_proxies()
    audit_log("maintenance_toggle", maintenance=SYSTEM_STOPPED, state_version=STATE_VERSION)


# =============================================================================
# OWNER AUTH (FAIL-CLOSED) & TELEGRAM SAFE HELPERS
# =============================================================================
def get_owner_id() -> int:
    if ENV_OWNER_ID > 0:
        return ENV_OWNER_ID
    data = read_json(OWNER_FILE, {"owner_id": 0})
    try:
        return int(data.get("owner_id") or 0) if isinstance(data, dict) else 0
    except Exception:
        return 0


def authorize_user(user: Optional[User]) -> bool:
    """Strict admin check: fails closed if neither TELEGRAM_OWNER_ID nor owner.json is set."""
    if not user or getattr(user, "is_bot", False):
        return False
    owner = get_owner_id()
    if owner <= 0:
        audit_log("bot_auth_fail_closed", attempted_uid=int(user.id))
        return False
    return int(user.id) == owner


async def safe_edit_message(msg: Message, text: str, reply_markup: Optional[InlineKeyboardMarkup] = None):
    for attempt in range(2):
        try:
            await msg.edit_text(text, parse_mode=enums.ParseMode.HTML, reply_markup=reply_markup, disable_web_page_preview=True)
            return
        except MessageNotModified:
            return
        except FloodWait as fw:
            if attempt == 0 and int(fw.value) <= 10:
                await asyncio.sleep(int(fw.value) + 1)
                continue
            return
        except Exception as exc:
            print(f"[Edit message error] {exc}")
            return


async def safe_send_message(chat_id: int, text: str, reply_markup: Optional[InlineKeyboardMarkup] = None):
    for attempt in range(2):
        try:
            return await tg_client.send_message(chat_id, text, parse_mode=enums.ParseMode.HTML, reply_markup=reply_markup, disable_web_page_preview=True)
        except FloodWait as fw:
            if attempt == 0 and int(fw.value) <= 10:
                await asyncio.sleep(int(fw.value) + 1)
                continue
            return None
        except Exception as exc:
            print(f"[Send message error] {exc}")
            return None


async def notify_owner(text: str, reply_markup: Optional[InlineKeyboardMarkup] = None):
    owner = get_owner_id()
    if owner <= 0 or not tg_client.is_connected:
        return
    await safe_send_message(owner, text, reply_markup=reply_markup)


# =============================================================================
# OTP STORE, KEYSTORE SIGNATURE VERIFIER, SESSION TOKENS & STREAM TICKETS
# =============================================================================
def get_client_ip(request: Request) -> str:
    ip = (request.headers.get("x-ystream-client-ip") or request.headers.get("cf-connecting-ip") or "").strip()
    if ip:
        return ip[:64]
    if request.client and request.client.host:
        return str(request.client.host)[:64]
    return ""


def get_client_geo(request: Request) -> tuple[str, str, str]:
    ip = get_client_ip(request)
    city = (request.headers.get("x-ystream-client-city") or request.headers.get("cf-ipcity") or "").strip()[:64]
    country = (request.headers.get("x-ystream-client-country") or request.headers.get("cf-ipcountry") or "").strip()[:16]
    return ip, city, country


def is_valid_internal_loopback(request: Request) -> bool:
    host = request.client.host if request.client else ""
    if host not in ("127.0.0.1", "::1"):
        return False
    if request.headers.get("cf-connecting-ip") or request.headers.get("x-ystream-client-ip") or request.headers.get("x-forwarded-for"):
        return False
    tok = request.query_params.get("_internal") or request.headers.get("x-ystream-internal") or ""
    return bool(tok) and hmac.compare_digest(tok, INTERNAL_LOOPBACK_TOKEN)


def verify_worker_secret(request: Request) -> bool:
    if not WORKER_SHARED_SECRET:
        return True
    if is_valid_internal_loopback(request):
        return True
    got = (request.headers.get("x-ystream-worker-secret") or "").strip()
    return bool(got) and hmac.compare_digest(got, WORKER_SHARED_SECRET)


def _check_and_bump_ip_throttle(ip: str, is_fail: bool = False) -> bool:
    """Soft NAT-safe throttle; returns True if request is allowed."""
    if not ip:
        return True
    now = time.time()
    with _AUTH_LOCK:
        entry = IP_THROTTLE.setdefault(ip, {"hits": [], "fails": []})
        entry["hits"] = [t for t in entry["hits"] if (now - t) < IP_THROTTLE_WINDOW_SEC]
        entry["fails"] = [t for t in entry["fails"] if (now - t) < IP_THROTTLE_WINDOW_SEC]
        if len(entry["hits"]) >= IP_THROTTLE_MAX_HITS or len(entry["fails"]) >= IP_FAIL_MAX_HITS:
            return False
        entry["hits"].append(now)
        if is_fail:
            entry["fails"].append(now)
        return True


def _record_ip_fail(ip: str):
    if not ip:
        return
    now = time.time()
    with _AUTH_LOCK:
        entry = IP_THROTTLE.setdefault(ip, {"hits": [], "fails": []})
        entry["fails"] = [t for t in entry["fails"] if (now - t) < IP_THROTTLE_WINDOW_SEC]
        entry["fails"].append(now)


def cleanup_expired_pending_otps():
    now = time.time()
    changed = False
    with _AUTH_LOCK:
        for oid in list(PENDING_OTPS_MEM.keys()):
            row = PENDING_OTPS_MEM[oid]
            if not isinstance(row, dict) or (now - float(row.get("expires_at") or 0)) > PENDING_OTP_KEEP_SEC:
                PENDING_OTPS_MEM.pop(oid, None)
                changed = True
        for cid in list(AUTH_CHALLENGES.keys()):
            if float(AUTH_CHALLENGES[cid].get("expires_at") or 0) <= now:
                AUTH_CHALLENGES.pop(cid, None)
        if changed:
            write_json(PENDING_OTPS_FILE, PENDING_OTPS_MEM, secure=True, backup=False)


def create_pending_otp(entered_name: str) -> tuple[str, str, int]:
    """Create a fresh unique 6-digit OTP in pending_otps (invalidating earlier unused OTP for same name)."""
    clean_name = truncate_text(re.sub(r"[\r\n\t]+", " ", str(entered_name or "")).strip(), 40) or "New Device"
    now = int(time.time())
    expires_at = now + OTP_TTL_SEC

    with _AUTH_LOCK:
        cleanup_expired_pending_otps()
        active_hmacs = {
            r.get("otp_hmac")
            for r in PENDING_OTPS_MEM.values()
            if isinstance(r, dict) and not r.get("used") and not r.get("locked") and float(r.get("expires_at") or 0) > now
        }
        # Invalidate any previous unused OTP with the same pending label
        for r in PENDING_OTPS_MEM.values():
            if (
                isinstance(r, dict)
                and not r.get("used")
                and str(r.get("name") or "").strip().lower() == clean_name.lower()
            ):
                r["used"] = True
                r["replaced"] = True
                r["used_at"] = now

        otp_code = ""
        otp_h = ""
        for _ in range(30):
            cand = f"{secrets.randbelow(1_000_000):06d}"
            cand_h = hmac_hex(cand, purpose="otp")
            if cand_h not in active_hmacs:
                otp_code, otp_h = cand, cand_h
                break
        if not otp_code:
            raise RuntimeError("Could not allocate unique OTP")

        otp_id = "otp_" + secrets.token_hex(6)
        PENDING_OTPS_MEM[otp_id] = {
            "otp_id": otp_id,
            "name": clean_name,
            "otp_hmac": otp_h,
            "created_at": now,
            "expires_at": expires_at,
            "used": False,
            "locked": False,
            "attempts": 0,
            "max_attempts": OTP_MAX_ATTEMPTS,
        }
        write_json(PENDING_OTPS_FILE, PENDING_OTPS_MEM, secure=True, backup=False)

    audit_log("otp_created", otp_id=otp_id, name=clean_name)
    return otp_id, otp_code, expires_at


def _find_otp_match_locked(clean_otp: str) -> tuple[Optional[str], Optional[dict]]:
    cand_h = hmac_hex(clean_otp, purpose="otp")
    best_id, best_row = None, None
    best_ts = -1
    for oid, row in PENDING_OTPS_MEM.items():
        if not isinstance(row, dict):
            continue
        if hmac.compare_digest(str(row.get("otp_hmac") or ""), cand_h):
            cts = int(row.get("created_at") or 0)
            if cts > best_ts:
                best_id, best_row, best_ts = oid, row, cts
    return best_id, best_row


def create_auth_challenge_for_otp(raw_otp: str, client_ip: str) -> tuple[bool, int, dict]:
    if not _check_and_bump_ip_throttle(client_ip):
        return False, 429, {"ok": False, "code": "RATE_LIMITED", "detail": "Too many attempts. Wait a minute."}
    clean = re.sub(r"[^0-9]", "", str(raw_otp or ""))
    if len(clean) != 6:
        _record_ip_fail(client_ip)
        return False, 401, {"ok": False, "code": "OTP_INVALID", "detail": "Enter a 6-digit OTP."}

    now = time.time()
    with _AUTH_LOCK:
        cleanup_expired_pending_otps()
        oid, row = _find_otp_match_locked(clean)
        if not row or not oid:
            _record_ip_fail(client_ip)
            return False, 401, {"ok": False, "code": "OTP_INVALID", "detail": "Invalid OTP code."}
        if row.get("locked"):
            return False, 403, {"ok": False, "code": "OTP_LOCKED", "detail": "Too many failed attempts. Request a new OTP."}
        if row.get("used"):
            return False, 401, {"ok": False, "code": "OTP_USED", "detail": "OTP already used. Request a new OTP."}
        if float(row.get("expires_at") or 0) <= now:
            return False, 401, {"ok": False, "code": "OTP_EXPIRED", "detail": "OTP expired. Request a new OTP."}

        cid = "ch_" + secrets.token_hex(12)
        nonce = secrets.token_urlsafe(32)
        AUTH_CHALLENGES[cid] = {
            "nonce": nonce,
            "otp_id": oid,
            "expires_at": min(now + CHALLENGE_TTL_SEC, float(row["expires_at"])),
        }
        return True, 200, {
            "ok": True,
            "challenge_id": cid,
            "nonce": nonce,
            "expires_at_ms": int(float(row["expires_at"]) * 1000),
            "server_utc_ms": utc_ms(),
        }


def _der_to_pem_pub(der_bytes: bytes) -> str:
    b64 = base64.b64encode(der_bytes).decode("ascii")
    lines = [b64[i : i + 64] for i in range(0, len(b64), 64)]
    return "-----BEGIN PUBLIC KEY-----\n" + "\n".join(lines) + "\n-----END PUBLIC KEY-----\n"


def verify_device_signature(pub_b64: str, sig_b64: str, nonce: str, algorithm: str) -> tuple[bool, str]:
    try:
        pub_der = base64.b64decode(str(pub_b64 or "").strip(), validate=True)
        sig_raw = base64.b64decode(str(sig_b64 or "").strip(), validate=True)
        msg = str(nonce or "").encode("utf-8")
        if len(pub_der) < 32 or len(pub_der) > 2048 or len(sig_raw) < 32 or len(sig_raw) > 1024 or not msg:
            return False, ""
    except Exception:
        return False, ""

    alg = str(algorithm or "").strip()
    if CRYPTO_LIB_OK:
        try:
            pub = crypto_ser.load_der_public_key(pub_der)
            if alg == "SHA256withECDSA" and isinstance(pub, crypto_ec.EllipticCurvePublicKey):
                pub.verify(sig_raw, msg, crypto_ec.ECDSA(crypto_hashes.SHA256()))
                return True, sha256_hex(pub_b64)
            if alg == "SHA256withRSA" and isinstance(pub, crypto_rsa.RSAPublicKey):
                pub.verify(sig_raw, msg, crypto_pad.PKCS1v15(), crypto_hashes.SHA256())
                return True, sha256_hex(pub_b64)
        except Exception:
            return False, ""

    # Fallback via system openssl (zero hand-rolled crypto math)
    if alg in ("SHA256withECDSA", "SHA256withRSA"):
        try:
            with tempfile.TemporaryDirectory() as td:
                pub_p = Path(td) / "pub.pem"
                sig_p = Path(td) / "sig.bin"
                msg_p = Path(td) / "msg.bin"
                pub_p.write_text(_der_to_pem_pub(pub_der), encoding="ascii")
                sig_p.write_bytes(sig_raw)
                msg_p.write_bytes(msg)
                res = subprocess.run(
                    ["openssl", "dgst", "-sha256", "-verify", str(pub_p), "-signature", str(sig_p), str(msg_p)],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=3,
                )
                if res.returncode == 0:
                    return True, sha256_hex(pub_b64)
        except Exception:
            pass
    return False, ""


def consume_otp_and_register_device(
    raw_otp: str,
    requested_type: str,
    device_model: str,
    user_agent: str,
    ip: str,
    city: str,
    country: str,
    app_version_code: int = 0,
    challenge_id: str = "",
    nonce: str = "",
    public_key: str = "",
    signature: str = "",
    algorithm: str = "",
    key_backend: str = "",
) -> tuple[bool, int, dict, str]:
    """Atomic OTP consume + optional Android Keystore proof check + duplicate-device guard."""
    if not _check_and_bump_ip_throttle(ip):
        return False, 429, {"ok": False, "code": "RATE_LIMITED", "detail": "Too many attempts. Wait a minute."}, ""

    clean_otp = re.sub(r"[^0-9]", "", str(raw_otp or ""))
    if len(clean_otp) != 6:
        _record_ip_fail(ip)
        return False, 401, {"ok": False, "code": "OTP_INVALID", "detail": "Enter a 6-digit OTP."}, ""

    now = time.time()
    req_is_app = str(requested_type or "").lower() == "app"

    if req_is_app and MIN_APP_VERSION > 0 and app_version_code > 0 and app_version_code < MIN_APP_VERSION:
        return False, 426, {"ok": False, "code": "UPDATE_REQUIRED", "detail": f"Update app to v{MIN_APP_VERSION}+."}, ""

    with _AUTH_LOCK:
        cleanup_expired_pending_otps()
        oid, row = _find_otp_match_locked(clean_otp)
        if not row or not oid:
            _record_ip_fail(ip)
            # If there is a single active pending OTP, bump its counter for clear attempts_left UX
            active_rows = [
                r for r in PENDING_OTPS_MEM.values()
                if isinstance(r, dict) and not r.get("used") and not r.get("locked") and float(r.get("expires_at") or 0) > now
            ]
            attempts_left = None
            if len(active_rows) == 1:
                ar = active_rows[0]
                ar["attempts"] = int(ar.get("attempts") or 0) + 1
                left = max(0, int(ar.get("max_attempts") or OTP_MAX_ATTEMPTS) - int(ar["attempts"]))
                if left == 0:
                    ar["locked"] = True
                attempts_left = left
                write_json(PENDING_OTPS_FILE, PENDING_OTPS_MEM, secure=True, backup=False)
            payload = {"ok": False, "code": "OTP_INVALID", "detail": "Wrong OTP code."}
            if attempts_left is not None:
                payload["attempts_left"] = attempts_left
            return False, 401, payload, ""

        if row.get("locked"):
            return False, 403, {"ok": False, "code": "OTP_LOCKED", "detail": "Too many failed attempts. Request a new OTP."}, ""
        if row.get("used"):
            return False, 401, {"ok": False, "code": "OTP_USED", "detail": "OTP already used. Request a new OTP."}, ""
        if float(row.get("expires_at") or 0) <= now:
            return False, 401, {"ok": False, "code": "OTP_EXPIRED", "detail": "OTP expired. Request a new OTP."}, ""

        client_type = "web"
        pubkey_hash = ""
        if req_is_app or (challenge_id and signature and public_key):
            ch = AUTH_CHALLENGES.pop(str(challenge_id or ""), None)
            if not ch or ch.get("otp_id") != oid or float(ch.get("expires_at") or 0) <= now or not hmac.compare_digest(str(ch.get("nonce") or ""), str(nonce or "")):
                row["attempts"] = int(row.get("attempts") or 0) + 1
                if int(row["attempts"]) >= int(row.get("max_attempts") or OTP_MAX_ATTEMPTS):
                    row["locked"] = True
                write_json(PENDING_OTPS_FILE, PENDING_OTPS_MEM, secure=True, backup=False)
                return False, 401, {"ok": False, "code": "INVALID_PROOF", "detail": "App verification challenge expired or invalid."}, ""
            sig_ok, pk_h = verify_device_signature(public_key, signature, nonce, algorithm)
            if not sig_ok:
                row["attempts"] = int(row.get("attempts") or 0) + 1
                if int(row["attempts"]) >= int(row.get("max_attempts") or OTP_MAX_ATTEMPTS):
                    row["locked"] = True
                write_json(PENDING_OTPS_FILE, PENDING_OTPS_MEM, secure=True, backup=False)
                return False, 401, {"ok": False, "code": "INVALID_PROOF", "detail": "Invalid device signature."}, ""
            client_type = "app"
            pubkey_hash = pk_h

        # Atomic consume
        row["used"] = True
        row["used_at"] = int(now)
        write_json(PENDING_OTPS_FILE, PENDING_OTPS_MEM, secure=True, backup=False)

        raw_token = secrets.token_urlsafe(32)
        new_tok_hash = sha256_hex(raw_token)
        dev_name = str(row.get("name") or "Device").strip()
        model_clean = truncate_text(device_model or ("Android App" if client_type == "app" else "Web Browser"), 60)

        # Duplicate-device guard on Android APK Keystore public key
        matched_dev = None
        if client_type == "app" and pubkey_hash:
            for d in DEVICES_MEM.values():
                if isinstance(d, dict) and d.get("pubkey_hash") == pubkey_hash:
                    matched_dev = d
                    break

        if matched_dev is not None:
            old_hash = str(matched_dev.get("token_hash") or "")
            if old_hash and old_hash != new_tok_hash:
                REVOKED_TOKEN_HASHES.add(old_hash)
                write_json(REVOKED_TOKENS_FILE, sorted(REVOKED_TOKEN_HASHES), secure=True, backup=True)
            # Refresh active record OR re-activate revoked device with a BRAND-NEW session_token (old hash stays dead)
            matched_dev.update({
                "name": dev_name,
                "client_type": "app",
                "device_model": model_clean,
                "user_agent": str(user_agent or "")[:240],
                "token_hash": new_tok_hash,
                "key_backend": str(key_backend or "keystore")[:24],
                "status": "active",
                "revoked_at": 0,
                "last_seen": now,
                "last_ip": ip[:64],
                "last_city": city[:64],
                "last_country": country[:16],
                "explicit_offline": False,
            })
            if not matched_dev.get("created_at"):
                matched_dev["created_at"] = int(now)
            dev_rec = dict(matched_dev)
            did = matched_dev["device_id"]
        else:
            prefix = "app_" if client_type == "app" else "web_"
            did = prefix + secrets.token_hex(8)
            dev_rec = {
                "device_id": did,
                "name": dev_name,
                "client_type": client_type,
                "device_model": model_clean,
                "user_agent": str(user_agent or "")[:240],
                "token_hash": new_tok_hash,
                "pubkey_hash": pubkey_hash,
                "key_backend": str(key_backend or "")[:24],
                "status": "active",
                "created_at": int(now),
                "last_seen": now,
                "last_ip": ip[:64],
                "last_city": city[:64],
                "last_country": country[:16],
                "explicit_offline": False,
                "activity": "idle",
                "media_num": 0,
                "playing": "",
                "revoked_at": 0,
            }
            DEVICES_MEM[did] = dev_rec

        write_json(DEVICES_FILE, DEVICES_MEM, secure=True, backup=True)

    audit_log("device_verified", device_id=did, name=dev_name, client_type=client_type, ip=ip, city=city)
    return True, 200, {
        "ok": True,
        "device_id": did,
        "name": dev_name,
        "client_type": client_type,
        "session_token": raw_token,
        "server_utc_ms": utc_ms(),
    }, raw_token


def extract_token_from_request(request: Request) -> str:
    auth_hdr = (request.headers.get("authorization") or "").strip()
    if auth_hdr.lower().startswith("bearer "):
        return auth_hdr[7:].strip()
    ck = (request.cookies.get(SESSION_COOKIE_NAME) or "").strip()
    return ck


def issue_stream_ticket(kind: str, device_id: str, token_hash: str, target_id: str, ttl_sec: int) -> str:
    exp = int(time.time()) + max(30, int(ttl_sec))
    payload = f"{kind}|{device_id}|{token_hash[:16]}|{target_id}|{exp}"
    sig = hmac.new(MASTER_SECRET, f"ticket:{payload}".encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    return _b64u_encode(f"{payload}|{sig}".encode("utf-8"))


def verify_stream_ticket(ticket: str, expected_kind: str, expected_target: str = "") -> Optional[dict]:
    if not ticket:
        return None
    try:
        decoded = _b64u_decode(ticket).decode("utf-8")
        parts = decoded.split("|")
        if len(parts) != 6:
            return None
        kind, did, th16, target_id, exp_s, sig = parts
        if kind != expected_kind:
            return None
        if int(exp_s) < int(time.time()):
            return None
        if expected_target and target_id != "*" and target_id != expected_target:
            return None
        payload = f"{kind}|{did}|{th16}|{target_id}|{exp_s}"
        want_sig = hmac.new(MASTER_SECRET, f"ticket:{payload}".encode("utf-8"), hashlib.sha256).hexdigest()[:32]
        if not hmac.compare_digest(sig, want_sig):
            return None
    except Exception:
        return None

    with _AUTH_LOCK:
        rec = DEVICES_MEM.get(did)
        if not isinstance(rec, dict) or rec.get("status") != "active":
            return None
        cur_hash = str(rec.get("token_hash") or "")
        if not cur_hash or cur_hash in REVOKED_TOKEN_HASHES or not cur_hash.startswith(th16):
            return None
        return dict(rec)


def authenticate_request(
    request: Request,
    require_app: bool = False,
    allow_ticket_kind: str = "",
    ticket_target: str = "",
) -> tuple[Optional[dict], int, str]:
    """Verify opaque SHA-256 session token (header/cookie) or valid stream ticket."""
    raw_tok = extract_token_from_request(request)
    if raw_tok:
        tok_h = sha256_hex(raw_tok)
        with _AUTH_LOCK:
            if tok_h in REVOKED_TOKEN_HASHES:
                return None, 401, "REVOKED"
            for rec in DEVICES_MEM.values():
                if isinstance(rec, dict) and hmac.compare_digest(str(rec.get("token_hash") or ""), tok_h):
                    if rec.get("status") != "active":
                        return None, 401, "REVOKED"
                    if require_app and rec.get("client_type") != "app":
                        return None, 403, "APP_ONLY"
                    return dict(rec), 200, ""
        return None, 401, "INVALID_SESSION"

    if allow_ticket_kind:
        t_val = (request.headers.get("x-ystream-ticket") or request.query_params.get("ticket") or "").strip()
        if t_val:
            rec = verify_stream_ticket(t_val, allow_ticket_kind, ticket_target)
            if rec:
                if require_app and rec.get("client_type") != "app":
                    return None, 403, "APP_ONLY"
                return rec, 200, ""
            return None, 401, "TICKET_INVALID"

    return None, 401, "UNAUTHENTICATED"


def _is_same_origin_proxy(request: Request) -> bool:
    fwd_host = (request.headers.get("x-forwarded-host") or "").lower().split(":")[0]
    return fwd_host.endswith(".pages.dev")


def set_session_cookie(response: Response, token: str, request: Request) -> bool:
    same_origin = _is_same_origin_proxy(request)
    response.set_cookie(
        key=SESSION_COOKIE_NAME,
        value=token,
        max_age=SESSION_COOKIE_MAX_AGE,
        path="/",
        secure=True,
        httponly=True,
        samesite="lax" if same_origin else "none",
    )
    return same_origin


def clear_session_cookie(response: Response, request: Request):
    same_origin = _is_same_origin_proxy(request)
    response.delete_cookie(
        key=SESSION_COOKIE_NAME,
        path="/",
        secure=True,
        httponly=True,
        samesite="lax" if same_origin else "none",
    )


def revoke_device_by_id(device_id: str, reason: str = "revoked") -> Optional[dict]:
    did = str(device_id or "").strip()
    if not did:
        return None
    with _AUTH_LOCK:
        rec = DEVICES_MEM.get(did)
        if not isinstance(rec, dict):
            return None
        old_hash = str(rec.get("token_hash") or "")
        if old_hash:
            REVOKED_TOKEN_HASHES.add(old_hash)
            write_json(REVOKED_TOKENS_FILE, sorted(REVOKED_TOKEN_HASHES), secure=True, backup=True)
        rec["status"] = "revoked"
        rec["revoked_at"] = int(time.time())
        rec["explicit_offline"] = True
        snap = dict(rec)
        write_json(DEVICES_FILE, DEVICES_MEM, secure=True, backup=True)
    broadcast_event("revoked", {"reason": "Device access was revoked."}, target_device_id=did)
    close_all_active_proxies()
    audit_log("device_revoked", device_id=did, name=snap.get("name", ""), reason=reason)
    return snap


def check_ip_ua_anomaly(rec: dict, ip: str, ua: str) -> Optional[str]:
    did = str(rec.get("device_id") or "")
    prev_ip = str(rec.get("last_ip") or "")
    prev_ua = str(rec.get("user_agent") or "")
    if not did or not ip or not prev_ip:
        return None
    now = time.time()
    if (now - ANOMALY_ALERT_TS.get(did, 0.0)) < ANOMALY_ALERT_COOLDOWN_SEC:
        return None
    # Alert only on abrupt IP prefix + major browser/OS UA jump
    prev_p = prev_ip.split(".")[:2] if "." in prev_ip else [prev_ip[:12]]
    cur_p = ip.split(".")[:2] if "." in ip else [ip[:12]]
    ua_changed = bool(prev_ua and ua and prev_ua.split(" ")[0] != ua.split(" ")[0])
    if prev_p != cur_p and ua_changed:
        ANOMALY_ALERT_TS[did] = now
        return f"IP/UA jump: {prev_ip} -> {ip}"
    return None


def record_auth_heartbeat(did: str, ip: str, city: str, country: str, ua: str, model: str, activity: str, playing: str, num: int) -> Optional[str]:
    anomaly = None
    with _AUTH_LOCK:
        rec = DEVICES_MEM.get(did)
        if not isinstance(rec, dict) or rec.get("status") != "active":
            return None
        anomaly = check_ip_ua_anomaly(rec, ip, ua)
        rec["last_seen"] = time.time()
        rec["explicit_offline"] = False
        if ip:
            rec["last_ip"] = ip[:64]
        if city:
            rec["last_city"] = city[:64]
        if country:
            rec["last_country"] = country[:16]
        if ua:
            rec["user_agent"] = ua[:240]
        if model:
            rec["device_model"] = truncate_text(model, 60)
        if activity in ("live", "yplay", "idle"):
            rec["activity"] = activity
        rec["playing"] = truncate_text(playing or "", 64)
        rec["media_num"] = max(0, int(num or 0))
    return anomaly


def mark_device_offline_now(device_id: str) -> bool:
    did = str(device_id or "").strip()
    with _AUTH_LOCK:
        rec = DEVICES_MEM.get(did)
        if not isinstance(rec, dict):
            return False
        rec["explicit_offline"] = True
        rec["last_seen"] = time.time()
    flush_devices_to_disk(force=True)
    return True


def get_devices_ordered(active_only: bool = True) -> list[dict]:
    now = time.time()
    with _AUTH_LOCK:
        raw = [dict(v) for v in DEVICES_MEM.values() if isinstance(v, dict)]
    if active_only:
        raw = [d for d in raw if d.get("status") == "active"]
    raw.sort(key=lambda d: (0 if d.get("status") == "active" else 1, int(d.get("created_at") or 0), d.get("device_id", "")))
    for idx, d in enumerate(raw, start=1):
        d["num"] = idx
        d["is_online"] = (
            d.get("status") == "active"
            and not bool(d.get("explicit_offline", False))
            and (now - float(d.get("last_seen") or 0.0)) <= DEVICE_ONLINE_TTL
        )
    return raw


def count_online_devices() -> int:
    return sum(1 for d in get_devices_ordered(active_only=True) if d.get("is_online"))


def build_device_dashboard_text() -> tuple[str, InlineKeyboardMarkup]:
    devices = get_devices_ordered(active_only=True)
    online_cnt = sum(1 for d in devices if d.get("is_online"))
    with _AUTH_LOCK:
        cleanup_expired_pending_otps()
        now = time.time()
        pending_cnt = sum(
            1 for r in PENDING_OTPS_MEM.values()
            if isinstance(r, dict) and not r.get("used") and not r.get("locked") and float(r.get("expires_at") or 0) > now
        )
    lines = [
        "<b>📱 Device Access</b>",
        f"Active: <code>{len(devices)}</code>  |  Online: <code>{online_cnt}</code>  |  Pending OTPs: <code>{pending_cnt}</code>\n",
    ]
    if not devices:
        lines.append("<i>No verified devices yet. Tap Add to generate a 6-digit OTP.</i>")
    else:
        rows = ["No. | Name            | Type | St | Last", "----+-----------------+------+----+----------"]
        for d in devices:
            tag = "App" if d.get("client_type") == "app" else "Web"
            st = "🟢" if d.get("is_online") else "⚪"
            rows.append(
                f"{str(d['num']).ljust(3)} | "
                f"{truncate_text(d.get('name') or 'Device', 15).ljust(15)} | "
                f"{tag.ljust(4)} | {st} | {truncate_text(fmt_ago(d.get('last_seen', 0)), 9)}"
            )
        lines.append(f"<pre>{html.escape(chr(10).join(rows))}</pre>")

    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("➕ Add", callback_data="dev:add"),
            InlineKeyboardButton("📋 Activity", callback_data="dev:activity"),
            InlineKeyboardButton("🗑 Remove", callback_data="dev:remove"),
        ],
        [InlineKeyboardButton("🔄 Refresh", callback_data="dev:refresh")],
    ])
    return "\n".join(lines), kb


def build_device_detail_view(device_id: str) -> tuple[str, InlineKeyboardMarkup]:
    dev = next((d for d in get_devices_ordered(active_only=False) if d.get("device_id") == device_id), None)
    if not dev:
        return "Device not found.", InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data="dev:refresh")]])
    tag = "App" if dev.get("client_type") == "app" else "Web"
    act = dev.get("activity") or "idle"
    loc_bits = [b for b in (dev.get("last_city"), dev.get("last_country")) if b]
    loc_str = ", ".join(loc_bits) if loc_bits else "Unknown"
    lines = [
        f"Name        : {dev.get('name')}",
        f"Type        : [{tag}]",
        f"Device      : {dev.get('device_model') or 'Unknown'}",
        f"Status      : {'Online 🟢' if dev.get('is_online') else ('Revoked 🔴' if dev.get('status') == 'revoked' else 'Offline ⚪')}",
        f"Activity    : {act.upper()} {('- ' + dev.get('playing')) if dev.get('playing') else ''}",
        f"Last IP/Geo : {dev.get('last_ip') or 'Unknown'} ({loc_str})",
        f"Last Active : {fmt_ist_full(float(dev.get('last_seen') or 0))}",
        f"Paired On   : {fmt_ist_full(float(dev.get('created_at') or 0))}",
    ]
    btns = []
    if dev.get("status") == "active":
        btns.append([InlineKeyboardButton(f"🚫 Revoke {truncate_text(dev.get('name') or 'Device', 20)}", callback_data=f"dev:rev_ask:{device_id}")])
    btns.append([InlineKeyboardButton("⬅️ Back to Devices", callback_data="dev:refresh")])
    return f"<b>📱 Device Details</b>\n<pre>{html.escape(chr(10).join(lines))}</pre>", InlineKeyboardMarkup(btns)
# === PASTE PART 4B RIGHT BELOW THIS LINE ===

# =============================================================================
# SSRF-SAFE DNS-PINNED KEEP-ALIVE POOL (PREVENTS DNS REBINDING & PRIVATE IPs)
# =============================================================================
def _unwrap_ip(ip_obj):
    if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.ipv4_mapped is not None:
        return ip_obj.ipv4_mapped
    return ip_obj


def _is_global_ip_str(addr: str) -> bool:
    try:
        clean = str(addr or "").split("%", 1)[0].strip("[]")
        ip_obj = _unwrap_ip(ipaddress.ip_address(clean))
        if not ip_obj.is_global:
            return False
        if ip_obj.is_private or ip_obj.is_loopback or ip_obj.is_link_local or ip_obj.is_multicast or ip_obj.is_reserved or ip_obj.is_unspecified:
            return False
        return True
    except Exception:
        return False


def _resolve_and_validate_url(url: str) -> tuple[bool, str, str]:
    """Validate URL scheme + resolve DNS and verify all IPs are public; return (ok, connect_ip, err)."""
    try:
        parsed = urlparse(str(url or "").strip())
        if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname:
            return False, "", "Only http/https URLs allowed"
        if parsed.username or parsed.password:
            return False, "", "Credentials in URL blocked"
        host = parsed.hostname.lower().strip("[]").rstrip(".")
        if host in ("localhost", "127.0.0.1", "::1", "0.0.0.0") or host.endswith((".local", ".localhost", ".internal")):
            return False, "", "Blocked host"
        if "." not in host and ":" not in host:
            return False, "", "Invalid hostname"

        # Literal IP address check
        try:
            ip_obj = _unwrap_ip(ipaddress.ip_address(host))
            if not _is_global_ip_str(str(ip_obj)):
                return False, "", "Private or reserved IP blocked"
            return True, str(ip_obj), ""
        except ValueError:
            pass

        port = parsed.port or (443 if parsed.scheme.lower() == "https" else 80)
        infos = socket.getaddrinfo(host, port, proto=socket.IPPROTO_TCP)
        if not infos:
            return False, "", "DNS resolution failed"
        first_ip = ""
        for info in infos:
            addr = info[4][0].split("%", 1)[0]
            if not _is_global_ip_str(addr):
                return False, "", "Resolved to private or reserved IP"
            if not first_ip:
                first_ip = addr
        now = time.monotonic()
        if len(_HOST_SAFE_CACHE) > 512:
            _HOST_SAFE_CACHE.clear()
        _HOST_SAFE_CACHE[host] = (True, now)
        return True, first_ip, ""
    except Exception:
        return False, "", "URL validation failed"


def _is_safe_public_url(url: str) -> bool:
    ok, _, _ = _resolve_and_validate_url(url)
    return ok


class _PinnedHTTPConnection(http.client.HTTPConnection):
    def __init__(self, host: str, port: int, connect_ip: str, timeout: float = 6.0):
        super().__init__(host, port, timeout=timeout)
        self._connect_ip = connect_ip

    def connect(self):
        sock = socket.create_connection((self._connect_ip, self.port), self.timeout, self.source_address)
        if self._tunnel_host:
            self.sock = sock
            self._tunnel()
        self.sock = sock


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, host: str, port: int, connect_ip: str, timeout: float = 6.0, context=None):
        super().__init__(host, port, timeout=timeout, context=context)
        self._connect_ip = connect_ip

    def connect(self):
        sock = socket.create_connection((self._connect_ip, self.port), self.timeout, self.source_address)
        if self._tunnel_host:
            self.sock = sock
            self._tunnel()
        sni = self._tunnel_host if self._tunnel_host else self.host.strip("[]")
        self.sock = self._context.wrap_socket(sock, server_hostname=sni)


class _KeepAlivePool:
    def __init__(self, max_per_origin: int = LIVE_POOL_MAX_PER_ORIGIN, idle_ttl: float = LIVE_POOL_IDLE_TTL):
        self._max = max_per_origin
        self._ttl = idle_ttl
        self._lock = threading.Lock()
        self._pools: dict[tuple[str, str, int, str], list[tuple[http.client.HTTPConnection, float]]] = {}

    def checkout(self, key: tuple[str, str, int, str], timeout: float) -> tuple[http.client.HTTPConnection, bool]:
        scheme, host, port, connect_ip = key
        now = time.monotonic()
        stale: list[http.client.HTTPConnection] = []
        chosen: Optional[http.client.HTTPConnection] = None
        with self._lock:
            bucket = self._pools.get(key)
            if bucket:
                while bucket:
                    conn, ts = bucket.pop()
                    if (now - ts) <= self._ttl and conn.sock is not None:
                        chosen = conn
                        break
                    stale.append(conn)
        for s_conn in stale:
            try:
                s_conn.close()
            except Exception:
                pass
        if chosen is not None:
            chosen.timeout = timeout
            try:
                if chosen.sock is not None:
                    chosen.sock.settimeout(timeout)
            except Exception:
                pass
            return chosen, True
        if scheme == "https":
            return _PinnedHTTPSConnection(host, port, connect_ip, timeout=timeout, context=_SSL_CTX), False
        return _PinnedHTTPConnection(host, port, connect_ip, timeout=timeout), False

    def checkin(self, key: tuple[str, str, int, str], conn: http.client.HTTPConnection):
        if conn is None or conn.sock is None:
            return
        now = time.monotonic()
        drop = False
        with self._lock:
            bucket = self._pools.setdefault(key, [])
            if len(bucket) >= self._max:
                drop = True
            else:
                bucket.append((conn, now))
        if drop:
            try:
                conn.close()
            except Exception:
                pass

    def close_all(self):
        with self._lock:
            all_conns = [c for bucket in self._pools.values() for c, _ in bucket]
            self._pools.clear()
        for c in all_conns:
            try:
                c.close()
            except Exception:
                pass


_LIVE_CONN_POOL = _KeepAlivePool()


def _origin_key(parsed, connect_ip: str) -> tuple[str, str, int, str]:
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").strip("[]")
    port = parsed.port or (443 if scheme == "https" else 80)
    return (scheme, host, port, connect_ip)


def _host_header_val(parsed) -> str:
    host = (parsed.hostname or "").strip("[]")
    host_fmt = f"[{host}]" if ":" in host else host
    port = parsed.port
    default_p = 443 if parsed.scheme.lower() == "https" else 80
    return f"{host_fmt}:{port}" if (port and port != default_p) else host_fmt


def _merge_raw_queries(base_q: str, req_q: str, strip_keys: tuple[str, ...] = ("ticket", "_internal")) -> str:
    order: list[str] = []
    kv_map: dict[str, str] = {}
    strip_low = {k.lower() for k in strip_keys}
    for src in (base_q, req_q):
        clean_src = str(src or "").strip().lstrip("?")
        if not clean_src:
            continue
        for part in clean_src.split("&"):
            if not part:
                continue
            key = part.split("=", 1)[0]
            if key.lower() in strip_low:
                continue
            if key not in kv_map:
                order.append(key)
            kv_map[key] = part
    return "&".join(kv_map[k] for k in order)


def _split_pipe_url(raw_url: str) -> tuple[str, dict]:
    raw = str(raw_url or "").strip()
    if "|" not in raw:
        return raw, {}
    base, tail = raw.split("|", 1)
    base = base.strip()
    extra: dict = {}
    if "drmscheme=" in tail.lower() and base.endswith("?"):
        base = base[:-1]
    for part in tail.split("&"):
        if "=" not in part:
            continue
        k, v = part.split("=", 1)
        lk = k.strip().lower()
        val = unquote(v.strip())
        if not val:
            continue
        if lk == "cookie":
            extra["cookie"] = val
        elif lk in ("user-agent", "ua"):
            extra["user_agent"] = val
        elif lk == "referer":
            extra["referer"] = val
        elif lk == "origin":
            extra["origin"] = val
        elif lk == "drmlicense":
            extra["drm_license"] = val
    return base, extra


def _extract_hdnea(url: str) -> str:
    s = str(url or "")
    idx = s.rfind("__hdnea__=")
    return "" if idx < 0 else s[idx:].split("&", 1)[0].split("|", 1)[0].strip()


def _normalize_cookie_val(raw_ck) -> str:
    s = str(raw_ck or "").strip()
    if not s or s.lower() == "null":
        return ""
    if s.lower().startswith("cookie:"):
        s = s.split(":", 1)[1].strip()
    return s


def _merge_cookie_strings(base_ck: str, new_ck: str) -> str:
    merged: dict[str, str] = {}
    for src in (base_ck, new_ck):
        for part in str(src or "").split(";"):
            part = part.strip()
            if "=" in part:
                k, v = part.split("=", 1)
                k = k.strip()
                if k and k.lower() not in ("path", "domain", "expires", "max-age", "samesite", "secure", "httponly"):
                    merged[k] = v.strip()
    return "; ".join(f"{k}={v}" for k, v in merged.items())


def _absorb_set_cookies(cookie_str: str, resp_headers) -> str:
    if not resp_headers:
        return cookie_str
    try:
        items = resp_headers.get_all("Set-Cookie") or []
    except Exception:
        sc = resp_headers.get("Set-Cookie")
        items = [sc] if sc else []
    merged = cookie_str
    for sc in items:
        first = str(sc or "").split(";", 1)[0].strip()
        if "=" in first:
            merged = _merge_cookie_strings(merged, first)
    return merged


def _build_live_headers(url: str, session: Optional[dict] = None, default_cookie: str = "") -> dict[str, str]:
    low = str(url or "").lower()
    sess = session or {}
    ck = _normalize_cookie_val(sess.get("cookie") or default_cookie)
    custom_ua = str(sess.get("user_agent") or "").strip()
    custom_ref = str(sess.get("referer") or "").strip()
    custom_orig = str(sess.get("origin") or "").strip()

    headers: dict[str, str] = {
        "Accept": "*/*",
        "Accept-Encoding": "identity",
        "Connection": "keep-alive",
    }
    if "jio.com" in low or sess.get("is_jio"):
        headers["User-Agent"] = custom_ua or JIO_UA
        if ck:
            headers["Cookie"] = ck
    elif "sunnxt.com" in low or sess.get("is_sunnxt"):
        headers["User-Agent"] = custom_ua or SUNNXT_UA
        headers["Referer"] = custom_ref or SUNNXT_REFERER
        headers["Origin"] = custom_orig or SUNNXT_ORIGIN
        if ck:
            headers["Cookie"] = ck
    else:
        headers["User-Agent"] = custom_ua or TIVIMATE_UA
        if ck:
            headers["Cookie"] = ck
    if custom_ref and "Referer" not in headers:
        headers["Referer"] = custom_ref
    if custom_orig and "Origin" not in headers:
        headers["Origin"] = custom_orig
    return headers


def _pool_request_open(
    url: str,
    headers: dict[str, str],
    timeout: float = 6.0,
    method: str = "GET",
    body: Optional[bytes] = None,
    max_redirects: int = 4,
):
    cur_url = str(url or "").strip()
    cookie_str = headers.get("Cookie", "")
    req_method = method.upper()
    req_body = body

    for _ in range(max_redirects + 1):
        ok, connect_ip, err = _resolve_and_validate_url(cur_url)
        if not ok:
            raise ValueError(err or "Unsafe upstream URL")
        parsed = urlparse(cur_url)
        key = _origin_key(parsed, connect_ip)
        path_q = parsed.path or "/"
        if parsed.query:
            path_q = f"{path_q}?{parsed.query}"

        send_hdrs = {k: v for k, v in headers.items() if k.lower() != "host"}
        send_hdrs["Host"] = _host_header_val(parsed)
        if cookie_str:
            send_hdrs["Cookie"] = cookie_str
        else:
            send_hdrs.pop("Cookie", None)
        if req_body is not None and "Content-Length" not in send_hdrs:
            send_hdrs["Content-Length"] = str(len(req_body))

        resp, conn = None, None
        for attempt in range(2):
            conn, reused = _LIVE_CONN_POOL.checkout(key, timeout=timeout)
            try:
                conn.request(req_method, path_q, body=req_body, headers=send_hdrs)
                resp = conn.getresponse()
                break
            except (TimeoutError, socket.timeout):
                try:
                    conn.close()
                except Exception:
                    pass
                raise
            except (
                http.client.RemoteDisconnected,
                http.client.BadStatusLine,
                http.client.CannotSendRequest,
                BrokenPipeError,
                ConnectionResetError,
                ConnectionAbortedError,
                OSError,
            ):
                try:
                    conn.close()
                except Exception:
                    pass
                if reused and attempt == 0:
                    continue
                raise

        if resp is None or conn is None:
            raise RuntimeError("No upstream response")

        cookie_str = _absorb_set_cookies(cookie_str, resp.headers)
        hd = _extract_hdnea(cur_url)
        if hd and "__hdnea__=" not in cookie_str.lower():
            cookie_str = _merge_cookie_strings(cookie_str, hd)

        status = int(resp.status)
        if status in (301, 302, 303, 307, 308):
            loc = resp.getheader("Location")
            try:
                resp.read(4096)
            except Exception:
                pass
            if not resp.will_close:
                _LIVE_CONN_POOL.checkin(key, conn)
            else:
                try:
                    conn.close()
                except Exception:
                    pass
            if not loc:
                raise RuntimeError(f"HTTP {status} redirect without Location")
            next_url = urljoin(cur_url, loc.strip())
            loc_hd = _extract_hdnea(next_url)
            if loc_hd:
                cookie_str = _merge_cookie_strings(cookie_str, loc_hd)
            if status == 303 and req_method != "HEAD":
                req_method = "GET"
                req_body = None
            cur_url = next_url
            continue

        return resp, conn, key, cur_url, cookie_str

    raise RuntimeError("Too many redirects")


def _pool_release(key, conn, resp, clean_eof: bool):
    try:
        if clean_eof and resp is not None and not getattr(resp, "will_close", True):
            resp.close()
            _LIVE_CONN_POOL.checkin(key, conn)
            return
    except Exception:
        pass
    try:
        if resp is not None:
            resp.close()
    except Exception:
        pass
    try:
        if conn is not None:
            conn.close()
    except Exception:
        pass


def _pool_fetch_all(
    url: str,
    headers: dict[str, str],
    timeout: float = 6.0,
    method: str = "GET",
    body: Optional[bytes] = None,
    max_bytes: int = LIVE_MANIFEST_MAX_BYTES,
) -> tuple[int, bytes, dict[str, str], str, str]:
    resp, conn, key, final_u, ck = _pool_request_open(url, headers, timeout=timeout, method=method, body=body)
    clean_eof = False
    try:
        raw = b"" if method.upper() == "HEAD" else resp.read(max_bytes + 1)
        if len(raw) <= max_bytes:
            clean_eof = True
        else:
            raw = raw[:max_bytes]
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        enc = hdrs.get("content-encoding", "").lower()
        if raw and ("gzip" in enc or raw.startswith(b"\x1f\x8b")):
            try:
                raw = gzip.decompress(raw)
                hdrs.pop("content-encoding", None)
            except Exception:
                pass
        return int(resp.status), raw, hdrs, final_u, ck
    finally:
        _pool_release(key, conn, resp, clean_eof)


# =============================================================================
# CLEARKEY, STRICT TAMIL/ENGLISH FILTER, EXACT MERGE & CATEGORY-WISE ORDER
# =============================================================================
def _hex_clean(val: str) -> str:
    return re.sub(r"[^0-9a-fA-F]", "", str(val or "")).lower()


def _b64u_to_hex(val: str) -> str:
    try:
        return _b64u_decode(val).hex().lower()
    except Exception:
        return ""


def _parse_clearkey_map(all_keys: str = "", key_id: str = "", key: str = "") -> dict[str, str]:
    out: dict[str, str] = {}
    ak = str(all_keys or "").strip()
    if ak and ak.lower() != "null" and ak != "0000:0000" and not ak.lower().startswith("http"):
        for pair in ak.split(","):
            kv = pair.strip().split(":", 1)
            if len(kv) != 2:
                continue
            kid_h, k_h = _hex_clean(kv[0]), _hex_clean(kv[1])
            if len(kid_h) >= 16 and len(k_h) >= 16 and len(kid_h) % 2 == 0 and len(k_h) % 2 == 0 and kid_h != "0000" and k_h != "0000":
                out[kid_h] = k_h
    if not out:
        raw_kid = str(key_id or "").strip()
        if ":" in raw_kid:
            return _parse_clearkey_map(raw_kid, "", "")
        kid_h, k_h = _hex_clean(raw_kid), _hex_clean(key)
        if len(kid_h) >= 16 and len(k_h) >= 16 and len(kid_h) % 2 == 0 and len(k_h) % 2 == 0 and kid_h != "0000" and k_h != "0000":
            out[kid_h] = k_h
    return out


def _parse_key_payload_text(raw_text: str) -> dict[str, str]:
    txt = str(raw_text or "").lstrip("\ufeff").strip()
    if not txt:
        return {}
    if txt.startswith("{") or txt.startswith("["):
        try:
            obj = json.JSONDecoder(strict=False).raw_decode(txt, 0)[0]
            if isinstance(obj, dict):
                if isinstance(obj.get("keys"), list):
                    out: dict[str, str] = {}
                    for entry in obj["keys"]:
                        if not isinstance(entry, dict):
                            continue
                        kid_h = _b64u_to_hex(str(entry.get("kid") or ""))
                        k_h = _b64u_to_hex(str(entry.get("k") or ""))
                        if kid_h and k_h:
                            out[kid_h] = k_h
                    if out:
                        return out
                kid_val = str(obj.get("keyId") or obj.get("key_id") or obj.get("kid") or "").strip()
                k_val = str(obj.get("key") or obj.get("k") or "").strip()
                if kid_val and k_val:
                    return _parse_clearkey_map("", kid_val, k_val)
                out_map: dict[str, str] = {}
                for mk, mv in obj.items():
                    kh, vh = _hex_clean(mk), _hex_clean(mv)
                    if len(kh) >= 16 and len(vh) >= 16 and len(kh) % 2 == 0 and len(vh) % 2 == 0:
                        out_map[kh] = vh
                if out_map:
                    return out_map
            elif isinstance(obj, list):
                ck, _ = _parse_any_clearkeys(obj)
                if ck:
                    return ck
        except Exception:
            pass
    return _parse_clearkey_map(txt.replace("\n", ","), "", "")


def _parse_any_clearkeys(val) -> tuple[dict[str, str], str]:
    if not val:
        return {}, ""
    if isinstance(val, dict):
        if isinstance(val.get("keys"), list):
            return _parse_key_payload_text(json.dumps(val)), ""
        out = {}
        for k, v in val.items():
            kh, vh = _hex_clean(k), _hex_clean(v)
            if len(kh) >= 16 and len(vh) >= 16 and len(kh) % 2 == 0 and len(vh) % 2 == 0:
                out[kh] = vh
        return out, ""
    if isinstance(val, list):
        out = {}
        for item in val:
            if isinstance(item, dict):
                kid_raw = str(item.get("kid") or item.get("keyId") or item.get("key_id") or "").strip()
                k_raw = str(item.get("k") or item.get("key") or "").strip()
                if kid_raw and k_raw:
                    kh_hex, kk_hex = _hex_clean(kid_raw), _hex_clean(k_raw)
                    if re.fullmatch(r"[0-9a-fA-F-]+", kid_raw) and len(kh_hex) == 32 and kk_hex and len(kk_hex) % 2 == 0:
                        out[kh_hex] = kk_hex
                    else:
                        kh, vv = _b64u_to_hex(kid_raw), _b64u_to_hex(k_raw)
                        if kh and vv:
                            out[kh] = vv
            elif isinstance(item, str) and ":" in item:
                out.update(_parse_clearkey_map(item, "", ""))
        return out, ""
    s = str(val).strip()
    if not s or s.lower() == "null" or s == "0000:0000":
        return {}, ""
    if s.lower().startswith("http"):
        return {}, s
    if s.startswith("{") or s.startswith("["):
        return _parse_key_payload_text(s), ""
    return _parse_clearkey_map(s, "", ""), ""


def _extract_json_objects(raw_text: str) -> list:
    txt = str(raw_text or "").lstrip("\ufeff").strip()
    if not txt:
        return []
    dec = json.JSONDecoder(strict=False)
    objs: list[dict] = []
    pos, n = 0, len(txt)
    while pos < n:
        next_obj = txt.find("{", pos)
        next_arr = txt.find("[", pos)
        starts = [i for i in (next_obj, next_arr) if i >= 0]
        if not starts:
            break
        idx = min(starts)
        try:
            val, end_idx = dec.raw_decode(txt, idx)
        except Exception:
            pos = idx + 1
            continue
        if isinstance(val, list):
            objs.extend([el for el in val if isinstance(el, dict)])
        elif isinstance(val, dict):
            objs.append(val)
        pos = max(end_idx, idx + 1)
        for cand in objs:
            inner = cand.get("data") if isinstance(cand.get("data"), dict) else cand
            if inner.get("mpd_url") or inner.get("ready_to_use_link") or inner.get("url"):
                return objs
    return objs


def _fetch_key_url_clearkeys_sync(key_url: str) -> dict[str, str]:
    u = str(key_url or "").strip()
    if not u.lower().startswith(("http://", "https://")) or not _is_safe_public_url(u):
        return {}
    try:
        status, raw, _, _, _ = _pool_fetch_all(
            u, {"User-Agent": TIVIMATE_SHORT_UA, "Accept": "*/*", "Connection": "keep-alive"}, timeout=3.5, max_bytes=65536
        )
        if 200 <= status < 400:
            return _parse_key_payload_text(raw.decode("utf-8", errors="ignore"))
    except Exception:
        pass
    return {}


MULTI_AUDIO_ALLOWLIST_IDS = {
    "554", "1373", "1374", "1391", "1392", "1226", "545", "544", "548",
    "816", "1079", "3436", "559", "815", "821", "575", "463", "3444", "568",
    "3453", "541", "1335", "1406", "1332", "1404", "286", "566", "567", "3451",
    "146", "1471", "574", "479", "3458", "571", "164",
    "1106", "1142", "1109", "1141", "1389", "460", "1123", "461", "1114", "1998",
    "162", "514", "891", "523", "155", "525", "875", "1294", "204", "1375", "872",
}
BLOCKED_GENRE_RE = re.compile(r"\b(hindi|telugu|kannada|malayalam|marathi|gujarati|punjabi|bengali|bangla|odia|oriya|assamese|bhojpuri|urdu|haryanvi|rajasthani)\b", re.I)
BLOCKED_NAME_LANG_RE = re.compile(r"\b(hindi|hin|telugu|tel|kannada|kan|malayalam|malyalam|mal|marathi|mar|gujarati|guj|punjabi|pun|bengali|bangla|ben|odia|oriya|assamese|bhojpuri|urdu|haryanvi|rajasthani|bharat\s*varsh|maharashtra|karnataka|keralam|kerala|gujarat|bangla|uttar\s*pradesh|madhya\s*pradesh|bihar|jharkhand|rajasthan|punjab|haryana|assam|guwahati|odisha)\b", re.I)
TAMIL_POSITIVE_RE = re.compile(r"\b(tamil|tam|sun\s*tv|suntv|sun\s*music|sun\s*life|sun\s*news|ktv|adithya|chutti|star\s*vijay|vijay\s*tv|vijay\s*super|vijay\s*takkar|vijay\s*music|zee\s*tamil|zee\s*thirai|colors\s*tamil|kalaignar|isaiaruvi|murasu|sirippoli|seithigal|chithiram|jaya\s*tv|jaya\s*plus|jaya\s*max|j\s*movies|raj\s*tv|raj\s*digital|raj\s*musix|raj\s*news|polimer|puthiya\s*thal|thanthi|thanti|news\s*18\s*tamil|news18\s*tamil|news\s*7\s*tamil|news7\s*tamil|news\s*tamil|vendhar|makkal|vasanth|captain\s*tv|mega\s*tv|mega\s*24|mega\s*musiq|sathiyam|malar\s*tv|win\s*tv|mk\s*tv|mk\s*six|mk\s*tunes|dd\s*tamil|dd5?\s*podhigai|podhigai|7s\s*music|peppers\s*tv|imayam|angel\s*tv|madha\s*tv|matha\s*tv|nambikkai|malaimurasu|tamilan|moon\s*tv|vanavil|vaanavil|velicham|velukkudi|sony\s*vizha|puthu\s*yugam|tunes\s*6|news\s*j|madhimugam|svbc|grace\s*tv|jothi\s*tv|radhekrishna|m\s*nadu|maya\s*tv|amv|travelxp\s*tamil|pogo\s*tamil|sonic\s*tamil|nick\s*tamil|sony\s*yay\s*tamil|discovery\s*kids\s*tamil|discovery\s*tamil|d\s*tamil|animal\s*planet.*tamil|history.*tamil|cn.*tamil|cartoon\s*network\s*tamil|star\s*sports.*tamil|sony\s*ten\s*4\s*tamil|sony\s*sports\s*ten\s*4\s*tamil)\b", re.I)
ENGLISH_EXACT_RE = re.compile(r"\b(english\s*movies|star\s*movies|sony\s*pix|movies\s*now|mn\+|mnx|romedy\s*now|colors\s*infinity|disney\s*international|lionsgate|cnn|bbc|wion|firstpost|times\s*now(?!\s*navbharat)|mirror\s*now|india\s*today|ndtv\s*24x7|news\s*x|channel\s*news\s*asia|abc\s*australia|abc\s*news|euro\s*news|nhk\s*world|dw|rt\s*tv|tv5\s*monde|red\s*bull|eurosport|pickleball|lancs\s*tv|awsn|all\s*women|esg\s*tv|wild\s*earth|gusto\s*tv|ftv\s*hd|foodxp|good\s*times|animax|hooplakidz|power\s*kids|sony\s*bbc\s*earth|nat\s*geo|national\s*geographic|travelxp\s*hd|jio\s*sports|jio\s*events|jiogames|brio\s*tv)\b", re.I)
TEST_FEED_RE = re.compile(r"^(test\d*|plustest\d*)", re.I)
DEVOTIONAL_RE = re.compile(r"\b(angel|madha|matha|nambikkai|svbc|grace|jothi|radhekrishna|velukkudi|aaseervatham|bhakti|aastha|spiritual|sankara)\b", re.I)

SOURCE_PRIORITY = {
    "SunNXT": 1, "JioTV": 2, "Sony LIV": 3, "Times OTT": 4, "TangoTV": 5,
    "CloudFront": 6, "Wiseplayout": 7, "Tata Play": 8, "OTT Live": 9, "Dangal": 10, "Unite8": 11,
}


def _detect_source_label(raw_url: str, raw_cat: str) -> str:
    u = str(raw_url or "").lower()
    c = str(raw_cat or "").lower()
    if any(k in u for k in ("jio.com", "jiotvpl", "jiotv", "plustvapi", "geolive")) or "jiotv" in c:
        return "JioTV"
    if "sunnxt.com" in u or "sunnxt" in c:
        return "SunNXT"
    if "sonylifetime.streamxlivenow.workers.dev" in u or "sony liv" in c or "sonyliv" in c:
        return "Sony LIV"
    if "tangotv.in" in u:
        return "TangoTV"
    if "times-ott-live.akamaized.net" in u:
        return "Times OTT"
    if "live-dangal" in u:
        return "Dangal"
    if "ottlive.co.in" in u:
        return "OTT Live"
    if "wiseplayout.com" in u:
        return "Wiseplayout"
    if "vlive.in" in u or "tataplay" in c or "tata play" in c:
        return "Tata Play"
    if "cloudfront.net" in u:
        return "CloudFront"
    if "ranapkz.site" in u:
        return "Unite8"
    return "Live TV"


def _sanitize_feed_url(raw_url: str) -> str:
    s = str(raw_url or "").strip()
    if not s or s.lower() == "null":
        return ""
    s = s.replace("b pk-tv", "bpk-tv")
    base = s.split("|", 1)[0].strip()
    parsed = urlparse(base)
    if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname or "." not in parsed.hostname:
        return ""
    return s


def _has_tamil_or_english_audio(obj: dict, name: str, raw_id: str, url: str, genre: str) -> bool:
    raw_lang = str(obj.get("language") or obj.get("lang") or "").strip().lower()
    raw_audios = obj.get("audio_langs") or obj.get("audio_tracks") or obj.get("audios") or []
    audio_tags = " ".join(
        (x if isinstance(x, str) else str((x or {}).get("lang") or (x or {}).get("language") or (x or {}).get("label") or ""))
        for x in raw_audios
    ).lower() if isinstance(raw_audios, list) else ""
    url_low = str(url or "").lower()
    g_low = str(genre or "").lower()

    if raw_id in MULTI_AUDIO_ALLOWLIST_IDS:
        if not BLOCKED_GENRE_RE.search(g_low) or "_bts" in url_low:
            return True
    if re.search(r"\b(tamil|tam|ta)\b", audio_tags) or "tamil" in g_low:
        if raw_id in ("1255", "646"):
            return False
        return True
    if TAMIL_POSITIVE_RE.search(name) and not BLOCKED_GENRE_RE.search(g_low) and not BLOCKED_NAME_LANG_RE.search(name):
        return True
    if BLOCKED_GENRE_RE.search(g_low) or BLOCKED_NAME_LANG_RE.search(name):
        return False
    if "english" in g_low or ENGLISH_EXACT_RE.search(name) or re.search(r"\b(eng|english)\b", audio_tags):
        return True
    if re.search(r"(hin|hindi|tel|telugu|kan|kannada|mal|malayalam|ben|bengali|mar|marathi|guj|gujarati|pun|punjabi|odia|bhojpuri)(?:_|\b)", url_low):
        return False
    if BLOCKED_GENRE_RE.search(raw_lang):
        return False
    return bool(re.search(r"\b(english|eng|en)\b", raw_lang) and g_low == "english")


def _normalize_category(raw_genre: str, name: str) -> str:
    g = str(raw_genre or "").strip().lower()
    n = str(name or "").strip().lower()
    gn = f"{g} {n}"
    if DEVOTIONAL_RE.search(n) or re.search(r"devotion|spiritual|religion", g):
        return "Devotional"
    if re.search(r"kid|cartoon|nick|disney|hungama|pogo|sonic|chutti|animax|hoopla", gn):
        return "Kids"
    if re.search(r"sport|ten\s*\d|eurosport|pickleball|red\s*bull|esg|awsn|jiogames|lancs", gn):
        return "Sports"
    if re.search(r"news|seithigal|thanthi|polimer\s*news|puthiya\s*thal|cnn|bbc|wion|firstpost|times\s*now|mirror\s*now|ndtv|abc\s*news|euro\s*news|nhk|tv5|\bdw\b|\brt\b", gn):
        return "News"
    if re.search(r"music|isaiaruvi|sun\s*music|raj\s*musix|jaya\s*max|peppers|7s\s*music|tunes\s*6", gn):
        return "Music"
    if re.search(r"movie|cinema|ktv|thirai|j\s*movies|raj\s*digital|movies\s*now|mn\+|mnx|romedy|pix|star\s*movies|lionsgate", gn):
        return "Movies"
    if re.search(r"infotainment|discovery|nat\s*geo|national\s*geo|animal\s*planet|history|bbc\s*earth|wild\s*earth", gn):
        return "Infotainment"
    if re.search(r"lifestyle|tlc|travelxp|foodxp|ftv|good\s*times|gusto", gn):
        return "Lifestyle"
    if re.search(r"entertainment|sun\s*tv|star\s*vijay|zee\s*tamil|colors\s*tamil|kalaignar|jaya\s*tv|raj\s*tv|adithya|polimer\s*tv|vendhar|makkal|vasanth|dd\s*tamil|podhigai|puthu\s*yugam|sony\s*vizha|thanthi\s*one|colors\s*infinity|disney\s*international", gn):
        return "Entertainment"
    return "General"


def _compute_merge_key(raw_name: str) -> str:
    """Strip ONLY quality/provider tokens — NEVER Music/News/Movies/Comedy/KTV/Gold/Action/Plus/Lite/numbers."""
    s = str(raw_name or "").lower()
    s = re.sub(r"\b(sunnxt|jiotv|jio\s*tv|sony\s*liv|sonyliv|streamx|fhd|uhd|4k|2k|hd\+|hd|sd|dolby\s*vision|dolby\s*atmos|dolby|atmos|vision|english|eng|hindi|hin)\b", " ", s, flags=re.I)
    s = re.sub(r"[|\-:()]+", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s.replace(" ", "")


def _compute_display_name(raw_name: str) -> str:
    s = str(raw_name or "").strip()
    s = re.sub(r"^(sunnxt|jiotv|sony\s*liv|sonyliv)\s*[\-|:]?\s*", "", s, flags=re.I)
    s = re.sub(r"\s*[\-|:]\s*(dolby\s*vision|dolby\s*atmos|dolby|atmos|streamx)\s*$", "", s, flags=re.I)
    s = re.sub(r"\s+(dolby\s*vision|dolby\s*atmos|dolby|atmos)\s*$", "", s, flags=re.I)
    return re.sub(r"\s+", " ", s).strip() or str(raw_name or "").strip()


def _is_hd_variant(name: str, url: str) -> bool:
    s = f"{name or ''} {url or ''}".lower()
    return bool(re.search(r"\b(fhd|uhd|4k|hd\+|hd)\b", s) or any(t in s for t in ("_hd_", "hd_bts", "hd_mob", "hdb_in")))


def _score_source_variant(v: dict) -> float:
    h = CHANNEL_HEALTH.get(v.get("healthKey", ""))
    penalty = 0.0
    if isinstance(h, dict) and int(h.get("fails") or 0) > 0:
        if (time.time() - float(h.get("last_fail") or 0.0)) < 1800:
            penalty = min(500.0, int(h["fails"]) * 50.0)
    hd_bonus = -18.0 if v.get("isHd") else 0.0
    bts_bonus = -12.0 if v.get("isBts") else 0.0
    prio = float(SOURCE_PRIORITY.get(v.get("source") or "", 20))
    lat = min(20.0, float((h or {}).get("latency_ms") or 0.0) / 250.0)
    return prio + hd_bonus + bts_bonus + lat + penalty


def _category_sort_key(cat: str) -> tuple[int, str]:
    try:
        return (CATEGORY_ORDER.index(cat), cat.lower())
    except ValueError:
        return (len(CATEGORY_ORDER), cat.lower())


def _normalize_plustv_list(raw_data) -> tuple[list[dict], dict[str, dict]]:
    if isinstance(raw_data, list):
        channels = raw_data
    elif isinstance(raw_data, dict):
        channels = raw_data.get("channels") or raw_data.get("data") or raw_data.get("list") or []
    else:
        return [], {}
    if not isinstance(channels, list) or len(channels) < MIN_FEED_RAW_COUNT:
        return [], {}

    groups: dict[str, dict] = {}
    seen_variant: set[str] = set()
    raw_map: dict[str, dict] = {}

    for idx, ch in enumerate(channels):
        if not isinstance(ch, dict):
            continue
        raw_name = str(ch.get("name") or ch.get("channel_name") or ch.get("title") or "").strip()
        if not raw_name or TEST_FEED_RE.search(raw_name):
            continue
        url = _sanitize_feed_url(ch.get("url") or ch.get("channel_url") or ch.get("mpd_url") or ch.get("stream_url") or ch.get("ready_to_use_link") or "")
        if not url:
            continue
        raw_id = str(ch.get("id") or ch.get("channel_id") or ch.get("chno") or "").strip()
        raw_cat = str(ch.get("channel_genre") or ch.get("cat") or ch.get("category") or "").strip()
        if not _has_tamil_or_english_audio(ch, raw_name, raw_id, url, raw_cat):
            continue

        source = _detect_source_label(url, raw_cat)
        base_url_low = url.split("|", 1)[0].split("?", 1)[0].strip().lower()
        v_key = f"{source}|{raw_id}|{base_url_low}"
        if v_key in seen_variant:
            continue
        seen_variant.add(v_key)

        merge_key = _compute_merge_key(raw_name)
        if not merge_key:
            continue

        key_id = str(ch.get("keyId") or ch.get("key_id") or "").strip()
        key = str(ch.get("key") or "").strip()
        all_keys = str(ch.get("all_keys") or "").strip()
        cookie = str(ch.get("cookie") or "").strip()
        key_url = str(ch.get("key_url") or ch.get("license_url") or "").strip()
        for kname in ("key_id", "key", "all_keys", "cookie", "key_url"):
            pass
        clean_u, _ = _split_pipe_url(url)
        low_u = clean_u.lower()
        is_hd = _is_hd_variant(raw_name, url)
        is_bts = "_bts" in low_u
        has_drm = bool(
            (key_id and key and key_id.lower() != "null" and key.lower() != "null" and key_id != "0000")
            or (all_keys and all_keys.lower() != "null" and all_keys != "0000:0000")
            or key_url.lower().startswith("http")
            or key_id.lower().startswith("http")
        )
        is_mpd = (".mpd" in low_u) or ("workers.dev" in low_u) or ("/mpd/" in low_u)
        ch_type = "dash-clearkey" if (is_mpd and has_drm) else ("dash" if is_mpd else "hls")

        variant = {
            "id": raw_id or f"v_{idx}",
            "raw_id": raw_id,
            "name": raw_name,
            "source": source,
            "sourceLabel": f"{source}{' HD' if is_hd else ''}",
            "url": url,
            "logo": str(ch.get("logo") or ch.get("channel_logo") or "").strip(),
            "keyId": "" if key_id.lower() == "null" else key_id,
            "key": "" if key.lower() == "null" else key,
            "all_keys": "" if all_keys.lower() == "null" else all_keys,
            "cookie": "" if cookie.lower() == "null" else cookie,
            "key_url": "" if key_url.lower() == "null" else key_url,
            "type": ch_type,
            "has_drm": has_drm,
            "is_jio": bool(raw_id) and ("jio.com" in low_u or "jiotvpl" in low_u),
            "isHd": is_hd,
            "isBts": is_bts,
            "healthKey": f"{source}:{raw_id or base_url_low[-28:]}",
            "cat": _normalize_category(raw_cat, raw_name),
        }
        if raw_id:
            raw_map[raw_id] = variant

        is_tam = bool(raw_id in MULTI_AUDIO_ALLOWLIST_IDS or "tamil" in raw_name.lower() or "tamil" in raw_cat.lower() or TAMIL_POSITIVE_RE.search(raw_name))
        uid = f"ch_{merge_key}"
        if uid not in groups:
            groups[uid] = {
                "uid": uid,
                "mergeKey": merge_key,
                "name": _compute_display_name(raw_name),
                "cat": variant["cat"],
                "logo": variant["logo"],
                "isTamil": is_tam,
                "sources": [variant],
            }
        else:
            g = groups[uid]
            g["sources"].append(variant)
            if is_tam:
                g["isTamil"] = True
            if not g["logo"] and variant["logo"]:
                g["logo"] = variant["logo"]
            if variant["isHd"] and not re.search(r"\bhd\b", g["name"], re.I):
                g["name"] = _compute_display_name(raw_name)
            if g["cat"] == "General" and variant["cat"] != "General":
                g["cat"] = variant["cat"]

    merged: list[dict] = []
    for g in groups.values():
        g["sources"].sort(key=lambda v: (_score_source_variant(v), v["sourceLabel"]))
        primary = g["sources"][0]
        entry = {
            "uid": g["uid"],
            "id": primary["raw_id"] or g["uid"],
            "primaryId": primary["raw_id"],
            "name": g["name"],
            "cat": g["cat"],
            "logo": g["logo"],
            "isTamil": g["isTamil"],
            "source": primary["source"],
            "type": primary["type"],
            "has_drm": primary["has_drm"],
            "is_jio": primary["is_jio"],
            "sources": g["sources"],
            "short": re.sub(r"[^A-Za-z0-9]", "", g["name"]).upper()[:4] or "TV",
        }
        raw_map[g["uid"]] = primary
        merged.append(entry)

    merged.sort(key=lambda c: (_category_sort_key(c["cat"]), c["name"].lower(), c["uid"]))
    for num, c in enumerate(merged, start=1):
        c["num"] = num
        c["bg"] = PLUSTV_PALETTE[num % len(PLUSTV_PALETTE)]

    if len(merged) < MIN_FEED_CLEAN_COUNT:
        return [], {}
    return merged, raw_map


def _fetch_plustv_api_sync() -> tuple[list[dict], dict[str, dict], int]:
    sep = "&" if "?" in PLUSTV_API_URL else "?"
    api_url = f"{PLUSTV_API_URL}{sep}v={int(time.time() * 1000)}"
    status, raw, _, _, _ = _pool_fetch_all(
        api_url,
        {"User-Agent": PLUSTV_UA, "Accept": "application/json", "Cache-Control": "no-cache", "Connection": "keep-alive"},
        timeout=12.0,
        max_bytes=8 * 1024 * 1024,
    )
    if status < 200 or status >= 400:
        raise RuntimeError(f"HTTP {status}")
    txt = raw.decode("utf-8", errors="ignore").lstrip("\ufeff").strip()
    if txt.startswith("[") and txt.rfind("]") > 0:
        txt = txt[: txt.rfind("]") + 1]
    data = json.JSONDecoder(strict=False).raw_decode(txt, 0)[0]
    raw_cnt = len(data) if isinstance(data, list) else len((data or {}).get("channels") or [])
    channels, raw_map = _normalize_plustv_list(data)
    if not channels:
        raise RuntimeError(f"Feed sanity check failed (raw={raw_cnt}, clean=0)")
    return channels, raw_map, raw_cnt


async def sync_plustv_channels(force: bool = False) -> bool:
    async with live_sync_lock:
        now = time.time()
        with _LIVE_LOCK:
            has_data = bool(PLUSTV_CHANNELS)
            last_sync = float(PLUSTV_META.get("last_sync") or 0.0)
            src = PLUSTV_META.get("source", "none")
        if not force and has_data and src == "api" and (now - last_sync) < PLUSTV_CACHE_TTL:
            return True
        try:
            channels, raw_map, raw_cnt = await asyncio.to_thread(_fetch_plustv_api_sync)
            sig = hashlib.sha1(
                json.dumps([[c["uid"], c["name"], c["cat"], len(c.get("sources") or [])] for c in channels], ensure_ascii=False).encode("utf-8")
            ).hexdigest()
            with _LIVE_LOCK:
                old_sig = PLUSTV_META.get("sig", "")
                PLUSTV_CHANNELS.clear()
                PLUSTV_CHANNELS.extend(channels)
                PLUSTV_RAW_MAP.clear()
                PLUSTV_RAW_MAP.update(raw_map)
                PLUSTV_META.update({"last_sync": time.time(), "source": "api", "last_error": "", "sig": sig, "raw_count": raw_cnt})
                if force:
                    LIVE_RESOLVE_CACHE.clear()
            await asyncio.to_thread(write_json, PLUSTV_CACHE_FILE, channels)
            if sig != old_sig or force:
                broadcast_event("channels")
            return True
        except Exception as exc:
            with _LIVE_LOCK:
                PLUSTV_META["last_error"] = str(exc)[:160]
            print(f"[PlusTV sync guard] kept cached channels ({exc})")
            return has_data


def get_plustv_channels_view(include_quarantined: bool = False) -> tuple[list[dict], list[str]]:
    with _LIVE_LOCK:
        raw_list = list(PLUSTV_CHANNELS)
    cats: list[str] = []
    seen_cats: set[str] = set()
    public_list: list[dict] = []
    for c in raw_list:
        uid = c.get("uid") or c.get("id")
        if not include_quarantined and uid in QUARANTINED_UIDS:
            continue
        cat = c.get("cat") or "General"
        if cat not in seen_cats:
            seen_cats.add(cat)
            cats.append(cat)
        public_list.append({
            "num": c["num"],
            "uid": uid,
            "id": c.get("id") or uid,
            "primaryId": c.get("primaryId") or "",
            "short": c.get("short") or "TV",
            "bg": c.get("bg") or "#1d4ed8",
            "name": c["name"],
            "cat": cat,
            "channel_genre": cat,
            "isTamil": bool(c.get("isTamil")),
            "source": c.get("source") or "Live TV",
            "logo": c.get("logo") or "",
            "type": c.get("type") or "hls",
            "has_drm": bool(c.get("has_drm")),
            "is_jio": bool(c.get("is_jio")),
            "sources": c.get("sources") or [],
        })
    cats.sort(key=_category_sort_key)
    return public_list, cats


def _find_plustv_channel(ref: str) -> Optional[dict]:
    ref_s = str(ref or "").strip()
    if not ref_s:
        return None
    with _LIVE_LOCK:
        if ref_s in PLUSTV_RAW_MAP:
            return dict(PLUSTV_RAW_MAP[ref_s])
        for c in PLUSTV_CHANNELS:
            if c.get("uid") == ref_s or c.get("id") == ref_s or c.get("primaryId") == ref_s:
                srcs = c.get("sources") or []
                return dict(srcs[0]) if srcs else dict(c)
            for s in c.get("sources") or []:
                if str(s.get("raw_id") or "") == ref_s or str(s.get("id") or "") == ref_s:
                    return dict(s)
        if ref_s.isdigit():
            target_n = int(ref_s)
            for c in PLUSTV_CHANNELS:
                if int(c.get("num") or 0) == target_n:
                    srcs = c.get("sources") or []
                    return dict(srcs[0]) if srcs else dict(c)
    return None


def _call_one_jio_api(api_base: str, raw_id: str) -> tuple[Optional[dict], bool, str]:
    api_url = f"{api_base}{quote(raw_id, safe='')}"
    host = urlparse(api_base).hostname or api_base
    try:
        status, raw, _, _, _ = _pool_fetch_all(
            api_url,
            {"User-Agent": JIO_UA, "Accept": "application/json", "Connection": "keep-alive"},
            timeout=PLUSTV_JIO_RACE_TIMEOUT,
            max_bytes=524288,
        )
        if status < 200 or status >= 400:
            return None, False, f"{host}: HTTP {status}"
        txt = raw.decode("utf-8", errors="ignore").strip()
        if not txt or txt.lower() == "null":
            return None, False, f"{host}: empty"
        candidates = _extract_json_objects(txt)
        fallback_obj, last_err = None, ""
        for raw_obj in candidates:
            obj = (
                raw_obj.get("data")
                if isinstance(raw_obj.get("data"), dict) and not (raw_obj.get("mpd_url") or raw_obj.get("ready_to_use_link"))
                else raw_obj
            )
            if not isinstance(obj, dict):
                continue
            st = str(obj.get("status", "success")).lower()
            if st in ("failure", "error"):
                last_err = f"{host}: {st}"
                continue
            has_url = bool(str(obj.get("mpd_url") or obj.get("url") or obj.get("ready_to_use_link") or "").strip().replace("null", ""))
            if not has_url:
                continue
            if _normalize_cookie_val(obj.get("cookie")):
                return obj, True, ""
            if fallback_obj is None:
                fallback_obj = obj
        if fallback_obj is not None:
            return fallback_obj, False, ""
        return None, False, last_err or f"{host}: no valid stream"
    except (TimeoutError, socket.timeout):
        return None, False, f"{host}: timeout"
    except Exception as exc:
        return None, False, f"{host}: {str(exc)[:60]}"


def _race_jio_apis_sync(raw_id: str) -> tuple[Optional[dict], list[str]]:
    futs = [_LIVE_API_POOL.submit(_call_one_jio_api, base, raw_id) for base in PLUSTV_JIO_APIS]
    fallback_obj, errors = None, []
    try:
        for fut in as_completed(futs, timeout=PLUSTV_JIO_RACE_TIMEOUT + 0.6):
            try:
                obj, has_ck, err = fut.result()
            except Exception as exc:
                errors.append(str(exc)[:60])
                continue
            if obj is not None:
                if has_ck:
                    for other in futs:
                        if other is not fut and not other.done():
                            other.cancel()
                    return obj, errors
                if fallback_obj is None:
                    fallback_obj = obj
            elif err:
                errors.append(err)
    except Exception:
        errors.append("Jio API timeout")
    return fallback_obj, errors


def _ext_stream_hint(url: str) -> str:
    p = urlparse(str(url or "")).path.lower()
    if ".mpd" in p:
        return "dash"
    if ".m3u8" in p:
        return "hls"
    return ""


def _resolve_plustv_channel_sync(ch: dict, ticket_owner: Optional[dict] = None) -> dict:
    t0 = time.monotonic()
    ch_id = str(ch.get("raw_id") or ch.get("id") or ch.get("uid") or "")
    raw_id = str(ch.get("raw_id") or "").strip()
    intent_url = str(ch.get("url") or "").strip()
    working_url, pipe_meta = _split_pipe_url(intent_url)
    alt_url = ""
    low_w = working_url.lower()
    is_jio_official = ("jiotvpllive" in low_w) or ("jiotvmblive" in low_w)
    is_sunnxt = "sunnxt.com" in low_w
    is_m3u8_direct = _ext_stream_hint(working_url) == "hls"
    is_mpd_hint = (_ext_stream_hint(working_url) == "dash") or ("workers.dev" in low_w) or ("/mpd/" in low_w)
    is_jio_api = bool(raw_id) and ("jio.com" in intent_url.lower() or "jiotvpl" in intent_url.lower())

    active_cookie = _merge_cookie_strings(_normalize_cookie_val(ch.get("cookie")), _normalize_cookie_val(pipe_meta.get("cookie")))
    intent_kid = str(ch.get("keyId") or "").strip()
    intent_key = str(ch.get("key") or "").strip()
    all_keys = str(ch.get("all_keys") or "").strip()
    key_url = str(ch.get("key_url") or "").strip()
    if pipe_meta.get("drm_license") and not all_keys and not (intent_kid and intent_key):
        all_keys = pipe_meta["drm_license"]

    final_url, license_url = working_url, ""
    clear_keys: dict[str, str] = {}
    jio_api_ok, jio_errors = False, []

    if is_jio_api:
        data_obj, jio_errors = _race_jio_apis_sync(raw_id)
        if data_obj:
            jio_api_ok = True
            if _normalize_cookie_val(data_obj.get("cookie")):
                active_cookie = _normalize_cookie_val(data_obj.get("cookie"))
            raw_f = str(data_obj.get("mpd_url") or data_obj.get("url") or data_obj.get("ready_to_use_link") or "").strip()
            if raw_f and raw_f.lower() != "null":
                final_url, api_meta = _split_pipe_url(raw_f)
                if api_meta.get("cookie") and not active_cookie:
                    active_cookie = _normalize_cookie_val(api_meta["cookie"])
                for mk in ("user_agent", "referer", "origin"):
                    if api_meta.get(mk) and not pipe_meta.get(mk):
                        pipe_meta[mk] = api_meta[mk]
            ck_map, lic = _parse_any_clearkeys(data_obj.get("all_keys"))
            if not ck_map and not lic:
                ck_map, lic = _parse_any_clearkeys(data_obj.get("keys"))
            if lic:
                license_url = lic
            elif ck_map:
                clear_keys = ck_map
            else:
                clear_keys = _parse_clearkey_map("", str(data_obj.get("keyId") or intent_kid), str(data_obj.get("key") or intent_key))
        else:
            clear_keys = _parse_clearkey_map(all_keys, intent_kid, intent_key)
    elif is_sunnxt:
        clean_base = working_url.split("?", 1)[0]
        final_url = clean_base if (is_mpd_hint and intent_kid and intent_key) else working_url
        if working_url != clean_base:
            alt_url = working_url
        active_cookie = ""
        clear_keys = _parse_clearkey_map(all_keys, intent_kid, intent_key) if is_mpd_hint else {}
    elif is_jio_official or is_m3u8_direct or not is_mpd_hint:
        if not is_m3u8_direct and not active_cookie:
            active_cookie = _extract_hdnea(final_url)

    if not clear_keys and not license_url and not is_m3u8_direct:
        clear_keys = _parse_clearkey_map(all_keys, intent_kid, intent_key)
        if not clear_keys and key_url:
            clear_keys = _fetch_key_url_clearkeys_sync(key_url)

    is_jio_final = is_jio_api or is_jio_official or ("jio.com" in final_url.lower())
    is_sunnxt_final = is_sunnxt or ("sunnxt.com" in final_url.lower())
    session = {
        "channel_id": ch_id,
        "cookie": active_cookie,
        "user_agent": pipe_meta.get("user_agent", ""),
        "referer": pipe_meta.get("referer", ""),
        "origin": pipe_meta.get("origin", ""),
        "is_jio": is_jio_final,
        "is_sunnxt": is_sunnxt_final,
        "alt_url": alt_url,
        "license_url": license_url,
        "manifest_url": final_url,
        "updated_at": time.time(),
    }
    with _LIVE_LOCK:
        LIVE_SESSIONS[ch_id] = session

    base_type = _ext_stream_hint(final_url) or ("dash" if (is_mpd_hint or clear_keys or license_url) else "hls")
    stream_type = "dash-clearkey" if (base_type == "dash" and (clear_keys or license_url)) else base_type
    is_http_only = final_url.lower().startswith("http://")
    needs_custom_hdr = bool(is_jio_final or is_sunnxt_final or active_cookie or pipe_meta.get("user_agent") or pipe_meta.get("referer") or pipe_meta.get("origin"))
    prefer_proxy = bool(FORCE_PROXY_LIVE or is_http_only or needs_custom_hdr or ("workers.dev" in final_url.lower()))

    live_ticket = ""
    if ticket_owner and ticket_owner.get("device_id") and ticket_owner.get("token_hash"):
        live_ticket = issue_stream_ticket("live", str(ticket_owner["device_id"]), str(ticket_owner["token_hash"]), ch_id, LIVE_TICKET_TTL_SEC)

    sid_enc = quote(ch_id, safe="")
    tk_q = f"&ticket={quote(live_ticket, safe='')}" if live_ticket else ""
    proxy_path = f"/api/live/proxy?sid={sid_enc}&u={_b64u_encode(final_url.encode('utf-8'))}{tk_q}"
    license_proxy_path = f"/api/live/license/{sid_enc}{f'?ticket={quote(live_ticket, safe=chr(0))}' if live_ticket else ''}" if license_url else ""

    return {
        "ok": True,
        "id": ch_id,
        "name": ch.get("name") or "",
        "type": stream_type,
        "direct_url": "" if (is_http_only or FORCE_PROXY_LIVE) else final_url,
        "proxy_path": proxy_path,
        "prefer_proxy": prefer_proxy,
        "ticket": live_ticket,
        "clear_keys": clear_keys,
        "license_proxy_path": license_proxy_path,
        "refresh_sec": LIVE_REFRESH_JIO_SEC if is_jio_final else LIVE_REFRESH_OTHER_SEC,
        "is_jio": is_jio_final,
        "jio_api_ok": jio_api_ok,
        "jio_errors": jio_errors,
        "resolve_ms": int((time.monotonic() - t0) * 1000),
        "warning": ("; ".join(jio_errors[:2]) if (is_jio_api and not jio_api_ok and jio_errors) else ""),
        "server_utc_ms": utc_ms(),
    }


def _rewrite_m3u8(text: str, base_url: str, sid_enc: str, ticket: str = "") -> str:
    tk_q = f"&ticket={quote(ticket, safe='')}" if ticket else ""

    def _wrap(u: str) -> str:
        abs_u = urljoin(base_url, html.unescape(u.strip()))
        return f"/api/live/proxy?sid={sid_enc}&u={_b64u_encode(abs_u.encode('utf-8'))}{tk_q}"

    out_lines: list[str] = []
    for raw_ln in text.splitlines():
        ln = raw_ln.strip()
        if not ln:
            out_lines.append("")
        elif ln.startswith("#"):
            out_lines.append(re.sub(r'URI="([^"]+)"', lambda m: f'URI="{_wrap(m.group(1))}"', ln))
        else:
            out_lines.append(_wrap(ln))
    return "\n".join(out_lines) + "\n"


def _make_mpd_dir_proxy_url(abs_url: str, sid_enc: str) -> str:
    parsed = urlparse(abs_url)
    path = parsed.path or "/"
    last = path.rsplit("/", 1)[-1]
    looks_file = not path.endswith("/") and bool(re.search(r"\.(mp4|m4s|m4a|m4v|webm|aac|ts|mpd|cmfv|cmfa)$", last, re.I))
    if looks_file:
        parent = f"{parsed.scheme}://{parsed.netloc}{path.rsplit('/', 1)[0] + '/'}"
        if parsed.query:
            parent += f"?{parsed.query}"
        return f"/api/live/mpd/{sid_enc}/{_b64u_encode(parent.encode('utf-8'))}/{last}"
    dir_full = abs_url if (parsed.query or path.endswith("/")) else (abs_url + "/")
    if parsed.query and not path.endswith("/"):
        dir_full = f"{parsed.scheme}://{parsed.netloc}{path}/?{parsed.query}"
    return f"/api/live/mpd/{sid_enc}/{_b64u_encode(dir_full.encode('utf-8'))}/"


def _rewrite_mpd_xml(xml_text: str, manifest_url: str, sid_enc: str, ticket: str = "") -> str:
    tk_q = f"&ticket={quote(ticket, safe='')}" if ticket else ""
    parsed = urlparse(manifest_url)
    dir_path = parsed.path if parsed.path.endswith("/") else (parsed.path.rsplit("/", 1)[0] + "/")
    manifest_dir = f"{parsed.scheme}://{parsed.netloc}{dir_path}" + (f"?{parsed.query}" if parsed.query else "")

        def _repl_loc(m):
        inner = html.unescape(m.group(2).strip())
        if not inner or inner.startswith("/api/live/"):
            return m.group(0)
        abs_u = urljoin(manifest_url, inner)
        proxied = f"/api/live/proxy?sid={sid_enc}&u={_b64u_encode(abs_u.encode('utf-8'))}{tk_q}"
        return f"{m.group(1)}{html.escape(proxied, quote=False)}{m.group(3)}"

    def _repl_base(m):
        inner = html.unescape(m.group(2).strip())
        if not inner or inner.startswith("/api/live/"):
            return m.group(0)
        return f"{m.group(1)}{html.escape(_make_mpd_dir_proxy_url(urljoin(manifest_url, inner), sid_enc), quote=False)}{m.group(3)}"

    out = re.sub(r"(<Location\b[^>]*>)(.*?)(</Location>)", _repl_loc, xml_text, flags=re.I | re.S)
    out = re.sub(r"(<BaseURL\b[^>]*>)(.*?)(</BaseURL>)", _repl_base, out, flags=re.I | re.S)
    head = out[: re.search(r"<Period\b", out, re.I).start()] if re.search(r"<Period\b", out, re.I) else out
    if "<baseurl" not in head.lower():
        inj = f"<BaseURL>{html.escape(_make_mpd_dir_proxy_url(manifest_dir, sid_enc), quote=False)}</BaseURL>"
        out = re.sub(r"(<MPD\b[^>]*>)", lambda m: m.group(1) + inj, out, count=1, flags=re.I)
    return out


async def _proxy_live_url(target_url: str, sid: str, request: Request, ticket_str: str = "", allow_alt_fallback: bool = False):
    if SYSTEM_STOPPED:
        raise HTTPException(status_code=503, detail="Maintenance mode active")
    ch = _find_plustv_channel(sid)
    if not ch:
        raise HTTPException(status_code=404, detail="Unknown live session")
    if not _is_safe_public_url(target_url):
        raise HTTPException(status_code=400, detail="Unsafe upstream URL")

    ch_id = str(ch.get("raw_id") or ch.get("id") or sid)
    with _LIVE_LOCK:
        session = dict(LIVE_SESSIONS.get(ch_id) or {})
    req_headers = _build_live_headers(target_url, session, default_cookie=ch.get("cookie", ""))
    range_hdr = request.headers.get("range")
    if range_hdr:
        req_headers["Range"] = range_hdr

    sid_enc = quote(ch_id, safe="")
    method = "HEAD" if request.method == "HEAD" else "GET"

    def _open():
        resp, conn, key, final_u, hop_ck = _pool_request_open(target_url, req_headers, timeout=6.5, method=method)
        if allow_alt_fallback and resp.status in (403, 404) and session.get("alt_url"):
            alt_u = session["alt_url"]
            if _is_safe_public_url(alt_u):
                _pool_release(key, conn, resp, False)
                alt_h = _build_live_headers(alt_u, session, default_cookie=ch.get("cookie", ""))
                if range_hdr:
                    alt_h["Range"] = range_hdr
                return _pool_request_open(alt_u, alt_h, timeout=6.5, method=method)
        return resp, conn, key, final_u, hop_ck

    try:
        resp, conn, pool_key, final_u, hop_ck = await asyncio.to_thread(_open)
    except (TimeoutError, socket.timeout):
        raise HTTPException(status_code=504, detail="Upstream timeout")
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Upstream unreachable: {str(exc)[:90]}")

    status_code = int(resp.status)
    ctype = str(resp.getheader("Content-Type") or "").strip()
    low_ctype = ctype.lower()
    low_final = final_u.lower().split("?", 1)[0]

    hd = _extract_hdnea(final_u)
    new_ck = _merge_cookie_strings(session.get("cookie", ""), hd or hop_ck)
    if new_ck and new_ck != session.get("cookie", ""):
        with _LIVE_LOCK:
            if ch_id in LIVE_SESSIONS:
                LIVE_SESSIONS[ch_id]["cookie"] = new_ck

    if status_code >= 400:
        _pool_release(pool_key, conn, resp, False)
        mapped = status_code if status_code in (403, 404, 410, 429, 451) else (503 if status_code >= 500 else 502)
        raise HTTPException(status_code=mapped, detail=f"Upstream HTTP {status_code}")

    if request.method == "HEAD":
        hdrs = {"Cache-Control": "no-store", "CDN-Cache-Control": "no-store"}
        if ctype:
            hdrs["Content-Type"] = ctype
        for hk in ("Content-Length", "Content-Range", "Accept-Ranges"):
            hv = resp.getheader(hk)
            if hv:
                hdrs[hk] = hv
        _pool_release(pool_key, conn, resp, True)
        return Response(status_code=status_code, headers=hdrs)

    is_m3u8 = ("mpegurl" in low_ctype) or low_final.endswith(".m3u8")
    is_mpd = ("dash+xml" in low_ctype) or low_final.endswith(".mpd")
    first_chunk = b""
    if not is_m3u8 and not is_mpd:
        try:
            first_chunk = await asyncio.to_thread(resp.read, 4096)
        except Exception:
            _pool_release(pool_key, conn, resp, False)
            raise HTTPException(status_code=502, detail="Upstream read error")
        sniff_txt = first_chunk[:512].decode("utf-8", errors="ignore").lstrip("\ufeff").strip()
        if sniff_txt.startswith("#EXTM3U"):
            is_m3u8 = True
        elif "<MPD" in sniff_txt or "urn:mpeg:dash" in sniff_txt:
            is_mpd = True

    if is_m3u8 or is_mpd:
        clean_eof = False
        try:
            rem = max(0, LIVE_MANIFEST_MAX_BYTES - len(first_chunk))
            raw_bytes = first_chunk + await asyncio.to_thread(resp.read, rem + 1)
            if len(raw_bytes) <= LIVE_MANIFEST_MAX_BYTES:
                clean_eof = True
            else:
                raw_bytes = raw_bytes[:LIVE_MANIFEST_MAX_BYTES]
        except Exception:
            _pool_release(pool_key, conn, resp, False)
            raise HTTPException(status_code=502, detail="Manifest read error")
        _pool_release(pool_key, conn, resp, clean_eof)
        enc = str(resp.getheader("Content-Encoding") or "").lower()
        if "gzip" in enc or raw_bytes.startswith(b"\x1f\x8b"):
            try:
                raw_bytes = gzip.decompress(raw_bytes)
            except Exception:
                pass
        manifest_txt = raw_bytes.decode("utf-8", errors="ignore").lstrip("\ufeff")
        if is_m3u8 or manifest_txt.lstrip().startswith("#EXTM3U"):
            return Response(
                content=_rewrite_m3u8(manifest_txt, final_u, sid_enc, ticket_str),
                status_code=200,
                media_type="application/vnd.apple.mpegurl",
                headers={"Cache-Control": "no-store, no-cache, must-revalidate", "CDN-Cache-Control": "no-store"},
            )
        return Response(
            content=_rewrite_mpd_xml(manifest_txt, final_u, sid_enc, ticket_str),
            status_code=200,
            media_type="application/dash+xml",
            headers={"Cache-Control": "no-store, no-cache, must-revalidate", "CDN-Cache-Control": "no-store"},
        )

    # Binary media segment pass-through (checks maintenance + ticket revocation cooperatively)
    start_ver = STATE_VERSION
    resp_headers = {"Cache-Control": "private, no-store", "CDN-Cache-Control": "no-store"}
    if ctype:
        resp_headers["Content-Type"] = ctype
    for hk in ("Content-Length", "Content-Range", "Accept-Ranges"):
        hv = resp.getheader(hk)
        if hv:
            resp_headers[hk] = hv

    register_proxy_resp(resp)
    loop = asyncio.get_running_loop()

    async def seg_gen():
        stop_ev = threading.Event()
        released = {"done": False}
        rlock = threading.Lock()
        q: asyncio.Queue[Optional[bytes]] = asyncio.Queue(maxsize=LIVE_PROXY_QUEUE_MAX)

        def _finish(clean_eof: bool):
            with rlock:
                if released["done"]:
                    return
                released["done"] = True
            unregister_proxy_resp(resp)
            _pool_release(pool_key, conn, resp, clean_eof)

        def _pump():
            eof_ok = False
            try:
                while not stop_ev.is_set() and not SYSTEM_STOPPED and STATE_VERSION == start_ver:
                    chunk = resp.read(LIVE_PROXY_CHUNK_SIZE)
                    if not chunk:
                        eof_ok = True
                        break
                    fut = asyncio.run_coroutine_threadsafe(q.put(chunk), loop)
                    while not fut.done():
                        if stop_ev.is_set() or SYSTEM_STOPPED:
                            return
                        try:
                            fut.result(timeout=0.4)
                            break
                        except Exception:
                            if stop_ev.is_set() or SYSTEM_STOPPED:
                                return
            except Exception:
                pass
            finally:
                _finish(eof_ok and not stop_ev.is_set() and not SYSTEM_STOPPED)
                try:
                    asyncio.run_coroutine_threadsafe(q.put(None), loop).result(timeout=1.5)
                except Exception:
                    pass

        try:
            if first_chunk and not SYSTEM_STOPPED:
                yield first_chunk
            asyncio.create_task(asyncio.to_thread(_pump))
            while True:
                if SYSTEM_STOPPED or STATE_VERSION != start_ver or await request.is_disconnected():
                    break
                try:
                    blk = await asyncio.wait_for(q.get(), timeout=0.25)
                except asyncio.TimeoutError:
                    continue
                if blk is None:
                    break
                yield blk
        finally:
            stop_ev.set()
            _finish(False)

    return StreamingResponse(seg_gen(), status_code=status_code, headers=resp_headers, media_type=ctype or "application/octet-stream")


def _probe_single_channel_health_sync(ch: dict) -> tuple[str, bool, int, str]:
    uid = str(ch.get("uid") or "")
    srcs = ch.get("sources") or []
    if not srcs:
        return uid, False, 0, "no_sources"
    best = srcs[0]
    t0 = time.monotonic()
    try:
        res = _resolve_plustv_channel_sync(best, ticket_owner=None)
        u = res.get("direct_url") or ""
        with _LIVE_LOCK:
            sess = dict(LIVE_SESSIONS.get(res["id"]) or {})
        target = sess.get("manifest_url") or u
        if not target:
            return uid, False, int((time.monotonic() - t0) * 1000), "no_url"
        hdrs = _build_live_headers(target, sess, default_cookie=best.get("cookie", ""))
        st, _, _, _, _ = _pool_fetch_all(target, hdrs, timeout=4.5, method="GET", max_bytes=4096)
        ms = int((time.monotonic() - t0) * 1000)
        ok = 200 <= st < 400
        return uid, ok, ms, ("" if ok else f"HTTP {st}")
    except Exception as exc:
        return uid, False, int((time.monotonic() - t0) * 1000), str(exc)[:60]


async def run_bounded_health_scan() -> tuple[int, int]:
    """Opt-in manual Scan Working run (bounded concurrency, never wipes channels automatically)."""
    async with health_scan_lock:
        with _LIVE_LOCK:
            snap = list(PLUSTV_CHANNELS)
        if not snap:
            return 0, 0
        ok_cnt, fail_cnt = 0, 0
        loop = asyncio.get_running_loop()
        futs = [loop.run_in_executor(_HEALTH_SCAN_POOL, _probe_single_channel_health_sync, ch) for ch in snap]
        for coro in asyncio.as_completed(futs):
            uid, ok, ms, err = await coro
            if not uid:
                continue
            cur = CHANNEL_HEALTH.get(uid) or {"fails": 0, "last_fail": 0, "latency_ms": 0}
            if ok:
                cur["fails"] = 0
                cur["latency_ms"] = ms
                ok_cnt += 1
            else:
                cur["fails"] = int(cur.get("fails") or 0) + 1
                cur["last_fail"] = time.time()
                cur["last_err"] = err
                fail_cnt += 1
            CHANNEL_HEALTH[uid] = cur
        await asyncio.to_thread(save_health_store)
        return ok_cnt, fail_cnt


def build_ystream_dashboard() -> tuple[str, InlineKeyboardMarkup]:
    chans, cats = get_plustv_channels_view(include_quarantined=False)
    with _LIVE_LOCK:
        src = PLUSTV_META.get("source", "none")
        last_sync = float(PLUSTV_META.get("last_sync") or 0.0)
        last_err = str(PLUSTV_META.get("last_error") or "")
        q_cnt = len(QUARANTINED_UIDS)

    cat_counts: dict[str, int] = {}
    for c in chans:
        cat_counts[c["cat"]] = cat_counts.get(c["cat"], 0) + 1
    rows = ["Category                Count", "------------------------------"]
    for cat in cats:
        rows.append(f"{truncate_text(cat, 22).ljust(23)} {cat_counts.get(cat, 0)}")
    if not cats:
        rows.append("No channels loaded yet.")

    lines = [
        "<b>📺 YStream — Live TV (Tamil + English)</b>",
        f"Source: <code>{'npoint.io Live' if src == 'api' else ('Cache' if src == 'cache' else 'Empty')}</code>  |  Synced: <code>{fmt_ago(last_sync)}</code>",
        f"Merged Channels: <code>{len(chans)}</code>  |  Quarantined: <code>{q_cnt}</code>",
        f"<pre>{html.escape(chr(10).join(rows))}</pre>",
    ]
    if last_err:
        lines.append(f"<i>Last sync note: {html.escape(truncate_text(last_err, 90))}</i>")
    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🔄 Refresh Feed", callback_data="ys:refresh"),
            InlineKeyboardButton("🩺 Scan Working", callback_data="ys:scan"),
        ],
        [InlineKeyboardButton("♻️ Unhide Quarantined", callback_data="ys:unhide")] if q_cnt > 0 else [],
    ])
    # Drop empty rows cleanly
    kb = InlineKeyboardMarkup([r for r in kb.inline_keyboard if r])
    return "\n".join(lines), kb


# =============================================================================
# MP4 FASTSTART & XSS-SAFE SUBTITLES (.SRT / .VTT)
# =============================================================================
def mp4_needs_faststart(path: Path) -> bool:
    try:
        if not path.exists() or path.suffix.lower() not in FASTSTART_EXTS:
            return False
        file_sz = path.stat().st_size
        if file_sz < 16:
            return False
        with open(path, "rb") as f:
            pos, saw_mdat = 0, False
            for _ in range(128):
                if pos + 8 > file_sz:
                    break
                f.seek(pos)
                hdr = f.read(8)
                if len(hdr) < 8:
                    break
                size, box_type = struct.unpack(">I4s", hdr)
                if size == 1:
                    ext = f.read(8)
                    if len(ext) < 8:
                        break
                    size = struct.unpack(">Q", ext)[0]
                elif size == 0:
                    size = file_sz - pos
                if size < 8:
                    break
                if box_type == b"moov":
                    return saw_mdat
                if box_type == b"mdat":
                    saw_mdat = True
                pos += size
        return False
    except Exception:
        return False


def faststart_mp4_sync(src_path: Path) -> Path:
    try:
        if not mp4_needs_faststart(src_path):
            return src_path
        src_sz = src_path.stat().st_size
        if shutil.disk_usage(str(src_path.parent)).free < int(src_sz * 1.15):
            return src_path
        dst_path = src_path.with_name(f"{src_path.stem}.fast{src_path.suffix}")
        res = subprocess.run(
            ["ffmpeg", "-nostdin", "-loglevel", "error", "-y", "-i", str(src_path), "-map", "0", "-c", "copy", "-movflags", "+faststart", str(dst_path)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=180,
        )
        if res.returncode == 0 and dst_path.exists() and dst_path.stat().st_size > int(src_sz * 0.9):
            os.replace(dst_path, src_path)
            return src_path
        dst_path.unlink(missing_ok=True)
    except Exception:
        pass
    return src_path


def is_subtitle_doc(msg: Message) -> bool:
    doc = getattr(msg, "document", None)
    if not doc:
        return False
    name = str(getattr(doc, "file_name", None) or "").lower()
    mime = str(getattr(doc, "mime_type", None) or "").lower()
    return name.endswith(SUB_EXTS) or any(k in mime for k in ("subrip", "webvtt", "x-srt", "text/srt", "text/vtt"))


def detect_sub_language(caption: str) -> str:
    cap = re.sub(r"\s+", " ", str(caption or "")).strip()
    if cap and not cap.isdigit() and not cap.lower().startswith(("http://", "https://")):
        return LANG_NAMES.get(cap.lower(), cap[:24].title())
    return "English"


def _norm_ts(raw_ts: str) -> Optional[str]:
    m = re.match(r"^\s*(\d{1,2}):(\d{1,2}):(\d{1,2})[,.](\d{1,3})\s*$", raw_ts or "")
    if m:
        return f"{int(m.group(1)):02d}:{int(m.group(2)):02d}:{int(m.group(3)):02d}.{m.group(4).ljust(3, '0')[:3]}"
    m2 = re.match(r"^\s*(\d{1,2}):(\d{1,2})[,.](\d{1,3})\s*$", raw_ts or "")
    if m2:
        return f"00:{int(m2.group(1)):02d}:{int(m2.group(2)):02d}.{m2.group(3).ljust(3, '0')[:3]}"
    return None


def _clean_cue_text(txt: str) -> str:
    """Strip all HTML/script/style/ASS tags to prevent WebView XSS."""
    txt = re.sub(r"<script[\s\S]*?</script>", "", txt, flags=re.I)
    txt = re.sub(r"<style[\s\S]*?</style>", "", txt, flags=re.I)
    txt = re.sub(r"\{[^}]*\}", "", txt)
    txt = re.sub(r"<[^>]+>", "", txt)
    return html.escape(html.unescape(txt), quote=False).strip()


def decode_subtitle_bytes(raw: bytes) -> str:
    if not raw:
        return ""
    if raw.startswith((b"\xff\xfe", b"\xfe\xff")):
        try:
            return raw.decode("utf-16")
        except Exception:
            pass
    for enc in ("utf-8-sig", "utf-8", "cp1252", "latin-1"):
        try:
            return raw.decode(enc)
        except Exception:
            continue
    return raw.decode("utf-8", errors="ignore")


def srt_or_vtt_to_webvtt(raw: bytes) -> tuple[bool, str]:
    text = decode_subtitle_bytes(raw).replace("\r\n", "\n").replace("\r", "\n").lstrip("\ufeff").strip()
    if not text or "-->" not in text:
        return False, ""
    cues: list[str] = []
    for block in re.split(r"\n{2,}", text):
        lines = [ln.rstrip() for ln in block.split("\n") if ln.strip() != ""]
        ts_idx = next((i for i, ln in enumerate(lines) if "-->" in ln), -1)
        if ts_idx < 0:
            continue
        parts = lines[ts_idx].split("-->", 1)
        start_ts = _norm_ts(parts[0])
        end_ts = _norm_ts(parts[1].strip().split()[0] if parts[1].strip() else "")
        body = _clean_cue_text("\n".join(lines[ts_idx + 1 :]))
        if start_ts and end_ts and body:
            cues.append(f"{start_ts} --> {end_ts}\n{body}")
    return (True, "WEBVTT\n\n" + "\n\n".join(cues) + "\n") if cues else (False, "")


def safe_sub_file_path(filename: str) -> Optional[Path]:
    clean = os.path.basename(str(filename or ""))
    if not clean or not clean.endswith(".vtt"):
        return None
    p = (SUB_STORE_DIR / clean).resolve()
    try:
        p.relative_to(SUB_STORE_DIR.resolve())
        return p
    except ValueError:
        return None


def delete_item_external_subs_sync(item: dict):
    for sub in item.get("external_subs") or []:
        if isinstance(sub, dict) and sub.get("file"):
            p = safe_sub_file_path(sub["file"])
            if p and p.exists():
                try:
                    p.unlink()
                except Exception:
                    pass


def cleanup_orphan_subs_sync():
    referenced: set[str] = set()
    for row in get_library_items():
        for s in row.get("external_subs") or []:
            if isinstance(s, dict) and s.get("file"):
                referenced.add(os.path.basename(str(s["file"])))
    for f in SUB_STORE_DIR.glob("*.vtt"):
        if f.name not in referenced:
            try:
                f.unlink()
            except Exception:
                pass


# =============================================================================
# YPLAY LIBRARY, DISK/RAM CACHE & SUBTITLE UPLOAD HELPERS
# =============================================================================
def get_library_items() -> list[dict]:
    items = read_json(LIBRARY_FILE, [])
    return [x for x in items if isinstance(x, dict)] if isinstance(items, list) else []


def detect_quality(title: str, width: int = 0, height: int = 0) -> str:
    w, h = int(width or 0), int(height or 0)
    if w >= 3200 or h >= 1800:
        return "4K"
    if w >= 2200 or h >= 1200:
        return "2K"
    if w >= 1600 or h >= 900:
        return "1080p"
    if w >= 1100 or h >= 600:
        return "720p"
    if w >= 720 or h >= 400:
        return "480p"
    if w >= 480 or h >= 300:
        return "360p"
    low = (title or "").lower()
    for pat, lbl in ((r"\b(2160p|4k|uhd)\b", "4K"), (r"\b(1440p|2k|qhd)\b", "2K"), (r"\b(1080p|fhd)\b", "1080p"), (r"\b(720p|hd)\b", "720p"), (r"\b(480p|sd)\b", "480p")):
        if re.search(pat, low):
            return lbl
    return "360p" if re.search(r"\b360p\b", low) else "720p"


def resolve_lang_label(lang_raw: str, title_raw: str, fallback: str) -> tuple[str, bool]:
    l_clean, t_clean = (lang_raw or "").strip().lower(), (title_raw or "").strip()
    t_low = t_clean.lower()
    if l_clean in LANG_NAMES:
        name = LANG_NAMES[l_clean]
        return name, name == "Tamil"
    for key, val in LANG_NAMES.items():
        if len(key) >= 3 and re.search(rf"\b{re.escape(key)}\b", t_low):
            return val, val == "Tamil"
    if t_clean and t_clean.lower() not in ("und", "unknown", "stereo", "aac", "ac3", "eac3"):
        return t_clean[:18], "tamil" in t_low
    return (l_clean.upper()[:8], False) if (l_clean and l_clean != "und") else (fallback, False)


def is_video_msg(msg: Message) -> bool:
    if msg.video or msg.animation:
        return True
    if msg.document:
        return (msg.document.mime_type or "").lower().startswith("video/") or (msg.document.file_name or "").lower().endswith(VIDEO_EXTS)
    return False


def get_media_info(msg: Message) -> Optional[dict]:
    if not is_video_msg(msg):
        return None
    media = msg.video or msg.document or msg.animation
    title = str(getattr(media, "file_name", None) or msg.caption or f"Movie_{msg.id}.mp4").strip()
    size = int(getattr(media, "file_size", None) or 0)
    raw_dur = int(getattr(media, "duration", None) or 0)
    width, height = int(getattr(media, "width", 0) or 0), int(getattr(media, "height", 0) or 0)
    return {
        "id": f"{msg.chat.id}_{msg.id}",
        "source_type": "telegram",
        "ingest_state": "",
        "ingest_progress": 0,
        "chat_id": msg.chat.id,
        "message_id": msg.id,
        "file_unique_id": str(getattr(media, "file_unique_id", None) or "").strip(),
        "title": title,
        "mime_type": getattr(media, "mime_type", None) or "video/mp4",
        "file_size": size,
        "duration": 0 if (size > 20 * 1024 * 1024 and raw_dur < 30) else raw_dur,
        "width": width,
        "height": height,
        "quality": detect_quality(title, width, height),
        "audio_codec": "",
        "audio_channels": 0,
        "compat_audio": item_requires_remux(title),
        "audio_tracks": [],
        "default_audio_idx": 0,
        "external_subs": [],
        "probed": False,
        "status": "working",
        "added_at": int(time.time()),
    }


def attach_external_sub_to_item(item_id: str, label: str, vtt_text: str, orig_name: str):
    items = get_library_items()
    target_idx, target_row = -1, None
    for idx, row in enumerate(items, start=1):
        if str(row.get("id")) == str(item_id):
            target_idx, target_row = idx, row
            break
    if not target_row:
        return None
    safe_id = "".join(c for c in item_id if c.isalnum() or c in ("_", "-"))
    ext_subs = target_row.get("external_subs") if isinstance(target_row.get("external_subs"), list) else []
    replaced, sub_uid = False, uuid.uuid4().hex[:6]
    fname = f"{safe_id}_{sub_uid}.vtt"
    (SUB_STORE_DIR / fname).write_text(vtt_text, encoding="utf-8")
    new_list = []
    for s in ext_subs:
        if isinstance(s, dict) and str(s.get("label") or "").strip().lower() == label.strip().lower():
            old_p = safe_sub_file_path(str(s.get("file") or ""))
            if old_p and old_p.exists():
                try:
                    old_p.unlink()
                except Exception:
                    pass
            replaced = True
        else:
            new_list.append(s)
    entry = {"id": sub_uid, "label": label, "file": fname, "orig_name": truncate_text(orig_name, 48), "added_at": int(time.time())}
    new_list.append(entry)
    target_row["external_subs"] = new_list
    write_json(LIBRARY_FILE, items)
    broadcast_event("library")
    return target_row, target_idx, entry, replaced


def build_movie_sub_manager(item: dict, pos_num: int) -> tuple[str, InlineKeyboardMarkup]:
    ext_subs = [s for s in (item.get("external_subs") or []) if isinstance(s, dict)]
    lines = [f"📝 Subtitles — #{pos_num} {truncate_text(item.get('title') or 'Movie', 36)}"]
    kb_rows = []
    if ext_subs:
        lines.append("")
        for i, s in enumerate(ext_subs, start=1):
            lbl = str(s.get("label") or "English")
            lines.append(f"{i}. {lbl}")
            kb_rows.append([InlineKeyboardButton(f"🗑 Remove {lbl}", callback_data=f"sd:{item['id']}:{s['id']}")])
    lines.append("\nSend .srt or .vtt file now (max 2 MB).\nCaption optional (default: English).")
    kb_rows.append([InlineKeyboardButton("Done", callback_data="yp:refresh")])
    return "\n".join(lines), InlineKeyboardMarkup(kb_rows)


def _norm_match_name(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(s or "").lower())


async def find_yplay_item_by_reply(msg: Message) -> tuple[int, Optional[dict]]:
    r_msg_id = int(getattr(msg, "reply_to_message_id", 0) or 0)
    r_msg = getattr(msg, "reply_to_message", None)
    if not r_msg_id and r_msg:
        r_msg_id = int(getattr(r_msg, "id", 0) or 0)
    if not r_msg_id:
        return -1, None
    chat_id = int(msg.chat.id) if getattr(msg, "chat", None) else 0
    items = get_library_items()
    for idx, row in enumerate(items, start=1):
        if row.get("source_type", "telegram") == "telegram" and int(row.get("message_id") or 0) == r_msg_id:
            if not chat_id or int(row.get("chat_id") or 0) == chat_id:
                return idx, row
    r_media = (getattr(r_msg, "video", None) or getattr(r_msg, "document", None) or getattr(r_msg, "animation", None)) if r_msg else None
    if not r_media and chat_id:
        try:
            fetched = await tg_client.get_messages(chat_id, r_msg_id)
            if fetched:
                r_media = getattr(fetched, "video", None) or getattr(fetched, "document", None) or getattr(fetched, "animation", None)
        except Exception:
            pass
    if not r_media:
        return -1, None
    r_fuid = str(getattr(r_media, "file_unique_id", None) or "").strip()
    if r_fuid:
        for idx, row in enumerate(items, start=1):
            if str(row.get("file_unique_id") or "") == r_fuid:
                return idx, row
    r_norm = _norm_match_name(str(getattr(r_media, "file_name", None) or ""))
    if r_norm and len(r_norm) >= 6:
        for idx, row in enumerate(items, start=1):
            if _norm_match_name(str(row.get("title") or "")) == r_norm:
                return idx, row
    return -1, None


async def process_subtitle_upload(msg: Message, target_item: dict, pos_num: int):
    doc = msg.document
    if not doc:
        return
    if int(doc.file_size or 0) > MAX_EXT_SUB_BYTES:
        await msg.reply_text("Subtitle file too large (max 2 MB).")
        return
    raw_ext = Path(str(doc.file_name or "sub.srt")).suffix.lower()
    tmp_path = INGEST_DIR / f"sub_{uuid.uuid4().hex[:10]}{raw_ext if raw_ext in SUB_EXTS else '.srt'}"
    try:
        INGEST_DIR.mkdir(parents=True, exist_ok=True)
        saved_p = await tg_client.download_media(msg, file_name=str(tmp_path))
        if not saved_p or not Path(saved_p).exists():
            await msg.reply_text("Failed to download subtitle file.")
            return
        raw_bytes = await asyncio.to_thread(Path(saved_p).read_bytes)
    finally:
        tmp_path.unlink(missing_ok=True)
    ok, vtt_text = await asyncio.to_thread(srt_or_vtt_to_webvtt, raw_bytes)
    if not ok or not vtt_text:
        await msg.reply_text("Invalid .srt / .vtt file.")
        return
    label = detect_sub_language(msg.caption or "")
    res = await asyncio.to_thread(attach_external_sub_to_item, str(target_item["id"]), label, vtt_text, str(doc.file_name or f"{label}.srt"))
    if not res:
        await msg.reply_text("Movie no longer exists in YPlay.")
        return
    updated_row, idx_num, _, replaced = res
    await msg.reply_text(
        f"✅ Subtitle {'updated' if replaced else 'added'}\n#{idx_num} {html.escape(truncate_text(updated_row.get('title') or 'Movie', 38))}\nLanguage: {html.escape(label)}",
        parse_mode=enums.ParseMode.HTML,
    )


def format_yplay_table_rows(items: list[dict], start_num: int = 1) -> str:
    lines = ["No.  File Title", "----------------------------------------------"]
    for offset, m in enumerate(items):
        num_str = str(start_num + offset).ljust(4)
        title_str = truncate_text(m.get("title") or "Untitled", 34)
        if m.get("status") == "error":
            lines.append(f"{num_str} {title_str} 🔴")
        else:
            q_str = detect_quality(m.get("title", ""), int(m.get("width") or 0), int(m.get("height") or 0))
            tracks = m.get("audio_tracks") or []
            lang_cnt = max(1, len({str(t.get("label") or "").lower() for t in tracks if isinstance(t, dict) and t.get("label")})) if tracks else 1
            st_state, st_pct = m.get("ingest_state"), int(m.get("ingest_progress") or 0)
            st_tag = f" · Storing {st_pct}%" if st_state == "storing" else (" · Direct" if st_state == "direct" else "")
            lines.append(f"{num_str} {title_str}")
            lines.append(f"     {q_str} · {lang_cnt}Lang · 🟢{st_tag}")
    if not items:
        lines.append("No files in YPlay.")
    return "\n".join(lines)


def build_yplay_dashboard() -> tuple[str, InlineKeyboardMarkup]:
    items = get_library_items()
    return (
        f"<b>🎬 YPlay — Movie &amp; File Library</b>\nUpdated: <code>{fmt_clock_now()}</code>\n"
        f"<pre>{html.escape(format_yplay_table_rows(items, start_num=1))}</pre>",
        InlineKeyboardMarkup([
            [
                InlineKeyboardButton("➕ Add", callback_data="yp:add"),
                InlineKeyboardButton("📝 Sub", callback_data="yp:sub"),
                InlineKeyboardButton("🗑 Remove", callback_data="yp:remove"),
            ],
            [InlineKeyboardButton("🔄 Refresh", callback_data="yp:refresh")],
        ]),
    )


def safe_item_dir(item_id: str) -> Path:
    p = CACHE_DIR / "".join(c for c in item_id if c.isalnum() or c in ("_", "-"))
    p.mkdir(parents=True, exist_ok=True)
    return p


def block_path(item_id: str, b_idx: int) -> Path:
    return safe_item_dir(item_id) / f"{b_idx}.blk"


def has_disk_space_for_cache() -> bool:
    global LAST_DISK_CHECK, DISK_FREE_LOW
    now = time.monotonic()
    if (now - LAST_DISK_CHECK) >= 30.0:
        LAST_DISK_CHECK = now
        try:
            DISK_FREE_LOW = shutil.disk_usage(str(CACHE_DIR)).free < MIN_FREE_DISK_BYTES
        except Exception:
            DISK_FREE_LOW = False
    return not DISK_FREE_LOW


def write_block_sync(path: Path, data: bytes):
    if path.exists():
        return
    tmp = path.with_suffix(f".{os.getpid()}.{threading.get_ident()}.tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def put_cached_block(item_id: str, b_idx: int, data: bytes, write_disk: bool = True):
    if not data:
        return
    key = (item_id, b_idx)
    if key in MEM_BLOCK_CACHE:
        MEM_BLOCK_CACHE.move_to_end(key)
    else:
        MEM_BLOCK_CACHE[key] = data
        while len(MEM_BLOCK_CACHE) > MAX_MEM_BLOCKS:
            MEM_BLOCK_CACHE.popitem(last=False)
    if write_disk and has_disk_space_for_cache():
        try:
            asyncio.get_running_loop().run_in_executor(_DISK_WRITE_POOL, write_block_sync, block_path(item_id, b_idx), data)
        except Exception:
            pass


async def get_cached_block(item_id: str, b_idx: int, expected_len: int = 0) -> Optional[bytes]:
    key = (item_id, b_idx)
    hit = MEM_BLOCK_CACHE.get(key)
    if hit is not None and (expected_len <= 0 or len(hit) == expected_len):
        MEM_BLOCK_CACHE.move_to_end(key)
        return hit
    p = block_path(item_id, b_idx)
    if p.exists():
        raw = await asyncio.to_thread(p.read_bytes)
        if raw and (expected_len <= 0 or len(raw) == expected_len):
            MEM_BLOCK_CACHE[key] = raw
            while len(MEM_BLOCK_CACHE) > MAX_MEM_BLOCKS:
                MEM_BLOCK_CACHE.popitem(last=False)
            return raw
    return None


def purge_item_mem_cache(item_id: str):
    for k in [k for k in MEM_BLOCK_CACHE if k[0] == item_id]:
        MEM_BLOCK_CACHE.pop(k, None)


def seed_head_tail_cache_from_file_sync(item_id: str, src_file: Path):
    try:
        if not src_file.exists() or not has_disk_space_for_cache():
            return
        sz = src_file.stat().st_size
        if sz <= 0:
            return
        total_blocks = (sz + CHUNK_SIZE - 1) // CHUNK_SIZE
        target_blocks = set(range(min(3, total_blocks)))
        if total_blocks > 3:
            target_blocks.update(range(max(3, total_blocks - 2), total_blocks))
        with open(src_file, "rb") as f:
            for b in sorted(target_blocks):
                f.seek(b * CHUNK_SIZE)
                chunk = f.read(CHUNK_SIZE)
                if chunk:
                    write_block_sync(block_path(item_id, b), chunk)
    except Exception:
        pass


def delete_item_cache_sync(item_id: str):
    safe = "".join(c for c in item_id if c.isalnum() or c in ("_", "-"))
    p = CACHE_DIR / safe
    if p.exists() and p.is_dir():
        shutil.rmtree(p, ignore_errors=True)


def remove_item_from_all_device_progress(item_ids: list[str]):
    if not item_ids:
        return
    changed = False
    for did in list(PROGRESS_MEM.keys()):
        if isinstance(PROGRESS_MEM[did], dict):
            for iid in item_ids:
                if iid in PROGRESS_MEM[did]:
                    PROGRESS_MEM[did].pop(iid, None)
                    changed = True
    if changed:
        flush_progress_to_disk(force=True)


def cleanup_orphan_tmps_sync():
    for tmp in CACHE_DIR.glob("*/*.tmp"):
        try:
            tmp.unlink()
        except Exception:
            pass
    for entry in INGEST_DIR.iterdir():
        try:
            shutil.rmtree(entry, ignore_errors=True) if entry.is_dir() else entry.unlink(missing_ok=True)
        except Exception:
            pass


def get_cache_stats_sync() -> tuple[int, int]:
    files = [f for f in CACHE_DIR.glob("*/*.blk") if f.exists()]
    return len(files), sum(f.stat().st_size for f in files)


def prune_cache_sync(force: bool = False):
    global LAST_CACHE_PRUNE
    now = time.time()
    if not force and (ACTIVE_STREAMS_COUNT > 0 or (now - LAST_CACHE_PRUNE) < CACHE_PRUNE_COOLDOWN):
        return
    LAST_CACHE_PRUNE = now
    files = list(CACHE_DIR.glob("*/*.blk"))
    total = sum(f.stat().st_size for f in files if f.exists())
    if total <= MAX_CACHE_BYTES:
        return
    files.sort(key=lambda f: f.stat().st_mtime)
    for f in files:
        if total <= int(MAX_CACHE_BYTES * 0.7):
            break
        try:
            sz = f.stat().st_size
            f.unlink()
            total -= sz
        except Exception:
            pass
# === PASTE PART 4C RIGHT BELOW THIS LINE ===
# =============================================================================
# YPLAY TELEGRAM STREAMING, PREWARM & SSRF-SAFE HTTP INGEST
# =============================================================================
def check_http_link_alive_sync(url: str) -> bool:
    if not url or not _is_safe_public_url(url):
        return False
    resp, conn, key = None, None, None
    try:
        hdrs = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
            "Accept": "*/*",
            "Range": "bytes=0-1023",
            "Connection": "close",
        }
        resp, conn, key, _, _ = _pool_request_open(url, hdrs, timeout=6.0, method="GET", max_redirects=4)
        code = int(resp.status)
        if code in EXPIRED_HTTP_CODES or code >= 500:
            return False
        ctype = str(resp.getheader("Content-Type") or "").lower()
        return not ("text/html" in ctype or "application/json" in ctype)
    except ValueError:
        return False
    except Exception:
        return True
    finally:
        if key is not None and conn is not None and resp is not None:
            _pool_release(key, conn, resp, False)


async def kickout_expired_yplay_item(item_id: str, notify: bool = True) -> bool:
    items = get_library_items()
    target_idx, target_row, kept = -1, None, []
    for idx, row in enumerate(items, start=1):
        if str(row.get("id")) == str(item_id):
            target_idx, target_row = idx, row
        else:
            kept.append(row)
    if not target_row:
        return False
    write_json(LIBRARY_FILE, kept)
    remove_item_from_all_device_progress([item_id])
    msg_cache.pop(item_id, None)
    purge_item_mem_cache(item_id)
    for pk in (item_id, f"res_{item_id}"):
        t = prewarm_tasks.pop(pk, None)
        if t and not t.done():
            t.cancel()
    if item_id.startswith("ing_"):
        cleanup_ingest_job(item_id.replace("ing_", "", 1))
    await asyncio.to_thread(delete_item_cache_sync, item_id)
    await asyncio.to_thread(delete_item_external_subs_sync, target_row)
    title = str(target_row.get("title") or "Direct Link")
    broadcast_event("library", {"removed_ids": [item_id], "expired_ids": [item_id], "expired_title": title})
    if notify:
        table = (
            "No.  File Title               Status\n--------------------------------------\n"
            + f"{str(target_idx).ljust(4)} {truncate_text(title, 23).ljust(24)} Expired"
        )
        await notify_owner(f"⚠️ <b>Direct Link Expired &amp; Removed</b>\n<pre>{html.escape(table)}</pre>")
    return True


async def check_expired_http_items(manual_refresh: bool = False):
    if not manual_refresh and ACTIVE_STREAMS_COUNT > 0:
        return
    items = get_library_items()
    http_items = [
        r for r in items
        if r.get("source_type") == "http"
        and r.get("source_url")
        and (manual_refresh or (r.get("ingest_state") != "storing" and str(r.get("id")) not in ACTIVE_ITEM_IDS))
    ]
    if not http_items:
        return
    results = await asyncio.gather(
        *(asyncio.to_thread(check_http_link_alive_sync, str(r.get("source_url") or "")) for r in http_items),
        return_exceptions=True,
    )
    for row, alive in zip(http_items, results):
        if alive is False:
            await kickout_expired_yplay_item(str(row["id"]), notify=True)


async def zero_idle_recovery_loop():
    while True:
        await asyncio.sleep(30)
        try:
            cleanup_expired_pending_otps()
            if SYSTEM_STOPPED:
                continue
            with _LIVE_LOCK:
                need_sync = (not PLUSTV_CHANNELS) or ((time.time() - float(PLUSTV_META.get("last_sync") or 0.0)) >= PLUSTV_CACHE_TTL)
            if need_sync:
                await sync_plustv_channels(force=False)
            if ACTIVE_STREAMS_COUNT > 0 or count_online_devices() == 0:
                continue
            await check_expired_http_items(manual_refresh=False)
        except Exception as exc:
            print(f"[Recovery monitor error] {exc}")


def run_ffprobe_target_sync(target: str) -> Optional[dict]:
    try:
        cmd = [
            "ffprobe", "-v", "error",
            "-user_agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
            "-analyzeduration", "8000000", "-probesize", "8000000",
            "-show_entries", "format=duration:stream=codec_type,codec_name,width,height,channels:stream_tags=language,title:stream_disposition=attached_pic",
            "-of", "json", target,
        ]
        return json.loads(subprocess.check_output(cmd, text=True, stderr=subprocess.DEVNULL, timeout=14))
    except Exception:
        return None


def parse_ffprobe_data(data: dict, file_size: int = 0, title_hint: str = "") -> Optional[dict]:
    if not isinstance(data, dict):
        return None
    streams = data.get("streams") or []
    if not streams or not isinstance(streams, list):
        return None
    v_stream = next(
        (
            s for s in streams
            if isinstance(s, dict) and s.get("codec_type") == "video"
            and str(s.get("codec_name") or "").lower() not in ("mjpeg", "png", "webp", "bmp")
            and not (isinstance(s.get("disposition"), dict) and s["disposition"].get("attached_pic"))
        ),
        {},
    )
    fmt_info = data.get("format") if isinstance(data.get("format"), dict) else {}
    audio_tracks, a_idx = [], 0
    for s in streams:
        if not isinstance(s, dict) or s.get("codec_type") != "audio":
            continue
        tags = s.get("tags") if isinstance(s.get("tags"), dict) else {}
        codec = str(s.get("codec_name") or "").lower()
        try:
            channels = int(s.get("channels") or 0)
        except Exception:
            channels = 0
        label, is_tamil = resolve_lang_label(tags.get("language", ""), tags.get("title", ""), f"Audio {a_idx + 1}")
        audio_tracks.append({"index": a_idx, "label": label, "codec": codec, "channels": channels, "is_tamil": is_tamil})
        a_idx += 1
    default_audio_idx = next((tr["index"] for tr in audio_tracks if tr["is_tamil"]), 0)
    first_codec = audio_tracks[0]["codec"] if audio_tracks else ""
    first_channels = int(audio_tracks[0].get("channels") or 0) if audio_tracks else 0
    w, h = int(v_stream.get("width") or 0), int(v_stream.get("height") or 0)
    try:
        dur = int(float(fmt_info.get("duration") or 0))
    except Exception:
        dur = 0
    return {
        "audio_codec": first_codec,
        "audio_channels": first_channels,
        "compat_audio": item_requires_remux(title_hint, first_codec),
        "audio_tracks": audio_tracks,
        "default_audio_idx": default_audio_idx,
        "width": w,
        "height": h,
        "duration": 0 if (file_size > 20 * 1024 * 1024 and dur < 30) else dur,
        "probed": True,
        "status": "working" if (w > 0 or audio_tracks) else "error",
    }


def probe_media_sync(item_id: str, file_size: int = 0, title_hint: str = "") -> Optional[dict]:
    loop_url = f"http://127.0.0.1:8000/api/yplay/stream/{quote(item_id, safe='')}?_internal={quote(INTERNAL_LOOPBACK_TOKEN, safe='')}"
    raw = run_ffprobe_target_sync(loop_url)
    if raw:
        parsed = parse_ffprobe_data(raw, file_size, title_hint)
        if parsed and (parsed["width"] > 0 or parsed["audio_tracks"]):
            return parsed
    return None


def update_library_probe(item_id: str, info: dict):
    items = get_library_items()
    changed = False
    for row in items:
        if row.get("id") == item_id:
            row["probed"] = True
            row["status"] = info.get("status", "working")
            row["audio_tracks"] = info.get("audio_tracks", [])
            row["default_audio_idx"] = int(info.get("default_audio_idx", 0))
            if info.get("audio_codec"):
                row["audio_codec"] = info["audio_codec"]
            if "audio_channels" in info:
                row["audio_channels"] = int(info.get("audio_channels") or 0)
            row["compat_audio"] = bool(info.get("compat_audio", False))
            if info.get("width") and int(info["width"]) > int(row.get("width") or 0):
                row["width"] = int(info["width"])
            if info.get("height") and int(info["height"]) > int(row.get("height") or 0):
                row["height"] = int(info["height"])
            if info.get("duration") and int(info["duration"]) > int(row.get("duration") or 0):
                row["duration"] = int(info["duration"])
            row["quality"] = detect_quality(row.get("title", ""), int(row.get("width") or 0), int(row.get("height") or 0))
            changed = True
            break
    if changed:
        write_json(LIBRARY_FILE, items)
        broadcast_event("library")


def update_item_ingest_progress(item_id: str, state: str, pct: int, notify_clients: bool = True):
    items = get_library_items()
    changed = False
    for row in items:
        if row.get("id") == item_id:
            p_clean = max(0, min(100, int(pct)))
            if row.get("ingest_state") != state or int(row.get("ingest_progress") or 0) != p_clean:
                row["ingest_state"], row["ingest_progress"] = state, p_clean
                changed = True
            break
    if changed:
        write_json(LIBRARY_FILE, items)
        if notify_clients:
            broadcast_event("library")


def find_yplay_item(item_ref: str) -> tuple[Optional[int], Optional[dict]]:
    items = get_library_items()
    for i, row in enumerate(items):
        if str(row.get("id")) == str(item_ref):
            return i, row
    if str(item_ref).isdigit():
        idx = int(item_ref)
        if 0 <= idx < len(items):
            return idx, items[idx]
    return None, None


async def kill_all_play_procs():
    async with play_proc_lock:
        for key in list(active_play_procs.keys()):
            proc = active_play_procs.pop(key, None)
            if proc and proc.returncode is None:
                try:
                    proc.kill()
                except Exception:
                    pass


async def get_tg_message(item: dict, force_refresh: bool = False, failed_msg: Optional[Message] = None) -> Message:
    item_id = item["id"]
    if not force_refresh and item_id in msg_cache:
        return msg_cache[item_id]
    async with msg_refresh_lock:
        if force_refresh and item_id in msg_cache and failed_msg is not None and msg_cache[item_id] is not failed_msg:
            return msg_cache[item_id]
        if not force_refresh and item_id in msg_cache:
            return msg_cache[item_id]
        if len(msg_cache) > 40:
            msg_cache.clear()
        msg = await tg_client.get_messages(int(item["chat_id"]), int(item["message_id"]))
        if not (msg.video or msg.document or msg.animation):
            raise HTTPException(status_code=404, detail="Media missing in Telegram")
        msg_cache[item_id] = msg
        return msg


async def cache_span(item: dict, start_block: int, count: int, total_size: int):
    if count <= 0 or total_size <= 0 or item.get("source_type", "telegram") != "telegram":
        return
    item_id = item["id"]
    total_blocks = (total_size + CHUNK_SIZE - 1) // CHUNK_SIZE
    start_b = max(0, start_block)
    end_blk = min(total_blocks, start_b + count)
    if all(block_path(item_id, b).exists() for b in range(start_b, end_blk)):
        return
    msg = await get_tg_message(item)
    blk_idx = start_b
    blk_acc = bytearray()
    async for chunk in tg_client.stream_media(msg, offset=start_b):
        if ACTIVE_STREAMS_COUNT > 0 or SYSTEM_STOPPED:
            break
        if not chunk:
            continue
        if not blk_acc and len(chunk) == CHUNK_SIZE:
            put_cached_block(item_id, blk_idx, chunk, write_disk=True)
            blk_idx += 1
        else:
            blk_acc.extend(chunk)
            while len(blk_acc) >= CHUNK_SIZE and blk_idx < end_blk:
                put_cached_block(item_id, blk_idx, bytes(blk_acc[:CHUNK_SIZE]), write_disk=True)
                del blk_acc[:CHUNK_SIZE]
                blk_idx += 1
        if blk_idx >= end_blk:
            break
    if blk_acc and blk_idx == total_blocks - 1 and not SYSTEM_STOPPED:
        expected_tail = total_size - blk_idx * CHUNK_SIZE
        if len(blk_acc) == expected_tail:
            put_cached_block(item_id, blk_idx, bytes(blk_acc), write_disk=True)


async def prewarm_head_tail(item: dict):
    item_id = item["id"]
    if item.get("source_type", "telegram") != "telegram" or ACTIVE_STREAMS_COUNT > 0 or SYSTEM_STOPPED:
        return
    try:
        async with prewarm_sem:
            if ACTIVE_STREAMS_COUNT > 0 or SYSTEM_STOPPED:
                return
            msg = await get_tg_message(item)
            media = msg.video or msg.document or msg.animation
            total_size = int(getattr(media, "file_size", 0) or item.get("file_size") or 0)
            if total_size <= 0:
                return
            total_blocks = (total_size + CHUNK_SIZE - 1) // CHUNK_SIZE
            head_count = min(2, total_blocks)
            if not all(block_path(item_id, b).exists() for b in range(head_count)):
                await cache_span(item, 0, head_count, total_size)
            if ACTIVE_STREAMS_COUNT > 0 or SYSTEM_STOPPED:
                return
            if total_blocks > 3:
                tail_start = max(head_count, total_blocks - 2)
                if not all(block_path(item_id, b).exists() for b in range(tail_start, total_blocks)):
                    await cache_span(item, tail_start, total_blocks - tail_start, total_size)
            if ACTIVE_STREAMS_COUNT > 0 or SYSTEM_STOPPED:
                return
            probe_res = await asyncio.to_thread(probe_media_sync, item_id, total_size, item.get("title", ""))
            if probe_res:
                update_library_probe(item_id, probe_res)
            await asyncio.to_thread(prune_cache_sync, False)
    except asyncio.CancelledError:
        pass
    except Exception as exc:
        print(f"[Prewarm {item_id}] {exc}")
    finally:
        prewarm_tasks.pop(item_id, None)


async def prewarm_resume_blocks(item: dict, resume_sec: int):
    item_id = item["id"]
    if item.get("source_type", "telegram") != "telegram" or ACTIVE_STREAMS_COUNT > 0 or SYSTEM_STOPPED:
        return
    try:
        dur = int(item.get("duration") or 0)
        total_size = int(item.get("file_size") or 0)
        if dur < 30 or total_size <= 4 * CHUNK_SIZE or resume_sec < 10:
            return
        total_blocks = (total_size + CHUNK_SIZE - 1) // CHUNK_SIZE
        est_byte = int((min(resume_sec, dur - 2) / dur) * total_size)
        start_blk = max(0, min(total_blocks - 1, est_byte // CHUNK_SIZE))
        async with prewarm_sem:
            if ACTIVE_STREAMS_COUNT > 0 or SYSTEM_STOPPED:
                return
            await cache_span(item, start_blk, 3, total_size)
    except asyncio.CancelledError:
        pass
    except Exception as exc:
        print(f"[Resume prewarm {item_id}] {exc}")
    finally:
        prewarm_tasks.pop(f"res_{item_id}", None)


def trigger_prewarm(item: dict):
    if item.get("source_type", "telegram") != "telegram" or ACTIVE_STREAMS_COUNT > 0 or SYSTEM_STOPPED:
        return
    item_id = item["id"]
    if item_id in prewarm_tasks or (block_path(item_id, 0).exists() and item.get("probed") and int(item.get("duration") or 0) >= 30):
        return
    prewarm_tasks[item_id] = asyncio.create_task(prewarm_head_tail(item))


def trigger_resume_prewarm(item: dict, resume_sec: int):
    if item.get("source_type", "telegram") != "telegram" or ACTIVE_STREAMS_COUNT > 0 or SYSTEM_STOPPED:
        return
    key = f"res_{item['id']}"
    if key in prewarm_tasks:
        return
    prewarm_tasks[key] = asyncio.create_task(prewarm_resume_blocks(item, resume_sec))


def save_media_to_queue(item: dict) -> tuple[bool, int, dict]:
    items = get_library_items()
    for idx, row in enumerate(items, start=1):
        if item.get("source_type") == "telegram" and row.get("source_type", "telegram") == "telegram":
            if row.get("chat_id") == item["chat_id"] and row.get("message_id") == item["message_id"]:
                trigger_prewarm(row)
                broadcast_event("library")
                return False, idx, row
        elif item.get("source_url") and row.get("source_url") == item.get("source_url"):
            broadcast_event("library")
            return False, idx, row
    item.setdefault("external_subs", [])
    items.append(item)
    write_json(LIBRARY_FILE, items)
    broadcast_event("library")
    if item.get("source_type", "telegram") == "telegram":
        trigger_prewarm(item)
    return True, len(items), item


def inspect_http_link_sync(url: str) -> tuple[bool, str, dict]:
    ok, _, err = _resolve_and_validate_url(url)
    if not ok:
        return False, f"Blocked URL: {err}", {}
    hdrs = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        "Accept": "*/*",
        "Range": "bytes=0-1023",
        "Connection": "close",
    }
    resp, conn, key = None, None, None
    try:
        resp, conn, key, final_url, _ = _pool_request_open(url, hdrs, timeout=12.0, method="GET", max_redirects=4)
        code = int(resp.status)
        if code < 200 or code >= 400:
            return False, f"Server returned HTTP {code}.", {}
        ctype = str(resp.getheader("Content-Type") or "").lower()
        if "text/html" in ctype or "application/json" in ctype:
            return False, "Link points to a webpage, not a direct video download link.", {}
        cr, cl = str(resp.getheader("Content-Range") or ""), str(resp.getheader("Content-Length") or "")
        total_size = 0
        if "/" in cr:
            try:
                total_size = int(cr.split("/")[-1].strip())
            except Exception:
                pass
        if total_size <= 0 and cl.isdigit():
            total_size = int(cl)
        m_fn = re.search(
            r'filename\*?=(?:UTF-8\'\')?["\']?([^"\';\r\n]+)',
            str(resp.getheader("Content-Disposition") or ""),
            re.IGNORECASE,
        )
        fname = unquote(m_fn.group(1)).strip() if m_fn else ""
        if not fname:
            path_name = unquote(Path(urlparse(final_url).path).name).strip()
            if path_name and "." in path_name:
                fname = path_name
        fname = fname or f"Movie_{int(time.time())}.mp4"
        if not fname.lower().endswith(VIDEO_EXTS):
            fname += ".mp4"
        mime = ctype.split(";")[0].strip() if ctype.startswith("video/") else "video/mp4"
    except Exception as exc:
        return False, f"Cannot reach link: {exc}", {}
    finally:
        if key is not None and conn is not None and resp is not None:
            _pool_release(key, conn, resp, False)

    raw_probe = run_ffprobe_target_sync(final_url)
    parsed = parse_ffprobe_data(raw_probe, total_size, fname) if raw_probe else None
    if not parsed or parsed.get("status") != "working":
        return False, "Link does not contain a valid playable video stream.", {}
    return True, "", {"url": final_url, "title": fname, "file_size": total_size, "mime_type": mime, "probe": parsed}


def download_http_to_file_sync(url: str, dest_path: Path, state_ref: dict):
    hdrs = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        "Accept": "*/*",
        "Connection": "close",
    }
    resp, conn, key, _, _ = _pool_request_open(url, hdrs, timeout=25.0, method="GET", max_redirects=4)
    clean_eof = False
    try:
        if int(resp.status) in EXPIRED_HTTP_CODES:
            raise urllib.error.HTTPError(url, int(resp.status), "Expired", {}, None)
        cl = resp.getheader("Content-Length") or ""
        if cl.isdigit() and int(cl) > 0:
            state_ref["total_size"] = int(cl)
        done = 0
        with open(dest_path, "wb") as out_f:
            while not state_ref.get("cancelled") and not SYSTEM_STOPPED:
                chunk = resp.read(262144)
                if not chunk:
                    clean_eof = True
                    break
                out_f.write(chunk)
                done += len(chunk)
                state_ref["downloaded"] = done
                if done > MAX_TG_STORE_BYTES + (16 * 1024 * 1024):
                    break
    finally:
        _pool_release(key, conn, resp, clean_eof)


def cleanup_ingest_job(job_id: str):
    job = ingest_jobs.pop(job_id, None)
    if job:
        job["cancelled"] = True
        task = job.get("task")
        try:
            cur = asyncio.current_task()
        except RuntimeError:
            cur = None
        if task and not task.done() and task is not cur:
            task.cancel()
    job_dir = INGEST_DIR / job_id
    if job_dir.exists():
        shutil.rmtree(job_dir, ignore_errors=True)


async def upload_and_hotswap_to_telegram(item_id, job_id, file_path: Path, title, duration, width, height, chat_id, status_msg, state_ref):
    if file_path.suffix.lower() in FASTSTART_EXTS:
        await safe_edit_message(status_msg, build_ingest_table_html(title, file_path.stat().st_size, "Optimizing stream index", 50))
        await asyncio.to_thread(faststart_mp4_sync, file_path)

    last_edit, last_broadcast_pct = 0.0, -10
    total_sz = file_path.stat().st_size if file_path.exists() else 0

    async def on_upload_progress(current: int, total: int):
        nonlocal last_edit, last_broadcast_pct
        if state_ref.get("cancelled"):
            raise RuntimeError("Cancelled")
        now = time.time()
        overall_pct = min(99, 50 + (int((current * 100) / max(1, total)) // 2))
        if abs(overall_pct - last_broadcast_pct) >= 6:
            last_broadcast_pct = overall_pct
            update_item_ingest_progress(item_id, "storing", overall_pct, notify_clients=True)
        if now - last_edit < 3.8 and current < total:
            return
        last_edit = now
        await safe_edit_message(status_msg, build_ingest_table_html(title, total, "Uploading to Telegram", overall_pct))

    await asyncio.to_thread(seed_head_tail_cache_from_file_sync, item_id, file_path)
    sent_msg = await tg_client.send_video(
        chat_id=chat_id,
        video=str(file_path),
        file_name=title,
        caption=f"🎬 {truncate_text(title, 180)}",
        duration=max(0, int(duration)),
        width=max(0, int(width)),
        height=max(0, int(height)),
        supports_streaming=True,
        progress=on_upload_progress,
    )
    sent_media = sent_msg.video or sent_msg.document or sent_msg.animation
    real_mime = str(getattr(sent_media, "mime_type", None) or "").strip() or "video/mp4"
    real_fuid = str(getattr(sent_media, "file_unique_id", None) or "").strip()

    items, swapped_pos = get_library_items(), 0
    for idx, row in enumerate(items, start=1):
        if row.get("id") == item_id:
            row["source_type"], row["ingest_state"], row["ingest_progress"] = "telegram", "", 0
            row["chat_id"], row["message_id"] = sent_msg.chat.id, sent_msg.id
            row["file_unique_id"] = real_fuid
            row["file_size"] = total_sz or row.get("file_size") or 0
            row["mime_type"] = real_mime
            row["compat_audio"] = item_requires_remux(str(row.get("title") or title), str(row.get("audio_codec") or ""))
            row.pop("source_url", None)
            swapped_pos = idx
            break
    if swapped_pos > 0:
        write_json(LIBRARY_FILE, items)
        msg_cache[item_id] = sent_msg
        broadcast_event("library")
        await safe_edit_message(status_msg, build_ingest_table_html(title, total_sz, f"Saved in Telegram (#{swapped_pos})", 100))
    cleanup_ingest_job(job_id)


async def run_http_ingest_worker(item_id, job_id, url, title, total_size, duration, width, height, chat_id, status_msg, state_ref):
    job_dir = INGEST_DIR / job_id
    job_dir.mkdir(parents=True, exist_ok=True)
    dest_file = job_dir / sanitize_filename_for_disk(title)
    try:
        async with ingest_sem:
            if state_ref.get("cancelled"):
                return
            dl_task = asyncio.create_task(asyncio.to_thread(download_http_to_file_sync, url, dest_file, state_ref))
            last_bcast = -10
            while not dl_task.done():
                await asyncio.sleep(3.5)
                if state_ref.get("cancelled"):
                    dl_task.cancel()
                    return
                done, tot = int(state_ref.get("downloaded") or 0), int(state_ref.get("total_size") or total_size or 0)
                overall_pct = min(50, (int((done * 100) / tot) if tot > 0 else 25) // 2)
                if abs(overall_pct - last_bcast) >= 6:
                    last_bcast = overall_pct
                    update_item_ingest_progress(item_id, "storing", overall_pct, notify_clients=True)
                await safe_edit_message(status_msg, build_ingest_table_html(title, tot, "Downloading", overall_pct))
            await dl_task
            actual_size = dest_file.stat().st_size if dest_file.exists() else 0
            if actual_size <= 0 or actual_size > MAX_TG_STORE_BYTES:
                update_item_ingest_progress(item_id, "direct", 0, notify_clients=True)
                await safe_edit_message(status_msg, build_ingest_table_html(title, actual_size, "Direct Play (> 2 GB)", 100))
                cleanup_ingest_job(job_id)
                return
            try:
                await upload_and_hotswap_to_telegram(item_id, job_id, dest_file, title, duration, width, height, chat_id, status_msg, state_ref)
            except Exception as up_exc:
                print(f"[Telegram upload fallback to Direct Play] {up_exc}")
                update_item_ingest_progress(item_id, "direct", 0, notify_clients=True)
                await safe_edit_message(status_msg, build_ingest_table_html(title, actual_size, "Direct Play Mode", 100))
                cleanup_ingest_job(job_id)
    except asyncio.CancelledError:
        cleanup_ingest_job(job_id)
    except urllib.error.HTTPError as http_err:
        if http_err.code in EXPIRED_HTTP_CODES:
            await kickout_expired_yplay_item(item_id, notify=False)
            await safe_edit_message(status_msg, build_ingest_table_html(title, total_size, "Link Expired & Removed", 0))
        else:
            update_item_ingest_progress(item_id, "direct", 0, notify_clients=True)
            await safe_edit_message(status_msg, build_ingest_table_html(title, total_size, "Direct Play Mode", 100))
        cleanup_ingest_job(job_id)
    except Exception as exc:
        print(f"[HTTP Ingest error] {exc}")
        update_item_ingest_progress(item_id, "direct", 0, notify_clients=True)
        await safe_edit_message(status_msg, build_ingest_table_html(title, total_size, "Direct Play Mode", 100))
        cleanup_ingest_job(job_id)


async def handle_direct_link_add(msg: Message, url: str):
    status_msg = await msg.reply_text("🔍 <b>Verifying direct download link...</b>", parse_mode=enums.ParseMode.HTML)
    ok, err_msg, meta = await asyncio.to_thread(inspect_http_link_sync, url)
    if not ok or not meta:
        await safe_edit_message(status_msg, f"❌ <b>Direct Link Rejected</b>\n{html.escape(err_msg or 'Stream unavailable.')}\n<i>Not added to YPlay.</i>")
        return
    final_url, title, total_size, parsed = meta["url"], meta["title"], int(meta["file_size"] or 0), meta["probe"]
    should_store = 0 < total_size <= MAX_TG_STORE_BYTES
    job_id = uuid.uuid4().hex[:10]
    item_id = f"ing_{job_id}"
    item = {
        "id": item_id,
        "source_type": "http",
        "source_url": final_url,
        "ingest_state": "storing" if should_store else "direct",
        "ingest_progress": 1 if should_store else 0,
        "title": title,
        "mime_type": meta["mime_type"],
        "file_size": total_size,
        "duration": int(parsed.get("duration") or 0),
        "width": int(parsed.get("width") or 0),
        "height": int(parsed.get("height") or 0),
        "quality": detect_quality(title, int(parsed.get("width") or 0), int(parsed.get("height") or 0)),
        "audio_codec": parsed.get("audio_codec", ""),
        "audio_channels": int(parsed.get("audio_channels") or 0),
        "compat_audio": bool(parsed.get("compat_audio", False)),
        "audio_tracks": parsed.get("audio_tracks", []),
        "default_audio_idx": int(parsed.get("default_audio_idx", 0)),
        "external_subs": [],
        "probed": True,
        "status": "working",
        "added_at": int(time.time()),
    }
    _, pos, _ = save_media_to_queue(item)
    if should_store:
        state_ref = {"cancelled": False, "downloaded": 0, "total_size": total_size}
        state_ref["task"] = asyncio.create_task(
            run_http_ingest_worker(
                item_id, job_id, final_url, title, total_size,
                int(parsed.get("duration") or 0), int(parsed.get("width") or 0), int(parsed.get("height") or 0),
                msg.chat.id, status_msg, state_ref,
            )
        )
        ingest_jobs[job_id] = state_ref
        await safe_edit_message(status_msg, build_ingest_table_html(title, total_size, f"Added #{pos} · Downloading", 1))
    else:
        await safe_edit_message(status_msg, build_ingest_table_html(title, total_size, f"Added #{pos} · Direct Play (> 2 GB)", 100))


# =============================================================================
# BACKUP / RESTORE (NO SECRETS, NO PLAINTEXT OTPS, STRICT SCHEMA VALIDATION)
# =============================================================================
def build_sanitized_backup_payload() -> dict:
    with _AUTH_LOCK:
        devices_snap = {k: dict(v) for k, v in DEVICES_MEM.items() if isinstance(v, dict)}
        revoked_snap = sorted(REVOKED_TOKEN_HASHES)
    return {
        "schema_version": 13,
        "exported_at": int(time.time()),
        "devices": devices_snap,
        "revoked_tokens": revoked_snap,
        "yplay_library": get_library_items(),
        "device_progress": {k: dict(v) for k, v in PROGRESS_MEM.items() if isinstance(v, dict)},
        "system_state": {
            "maintenance": SYSTEM_STOPPED,
            "stopped": SYSTEM_STOPPED,
            "state_version": STATE_VERSION,
        },
        "channel_health": {
            "health": dict(CHANNEL_HEALTH),
            "quarantined": sorted(QUARANTINED_UIDS),
        },
    }


def validate_backup_schema(data) -> tuple[bool, str]:
    if not isinstance(data, dict):
        return False, "Root must be a JSON object."
    required_dict_keys = ("devices", "device_progress", "system_state")
    for k in required_dict_keys:
        if k not in data or not isinstance(data[k], dict):
            return False, f"Missing or invalid '{k}' object."
    if "yplay_library" not in data or not isinstance(data["yplay_library"], list):
        return False, "Missing or invalid 'yplay_library' list."
    if "revoked_tokens" in data and not isinstance(data["revoked_tokens"], list):
        return False, "Invalid 'revoked_tokens' list."
    # Disallow secret injection in restore payloads
    for forbidden in ("master_secret", "bot_token", "TELEGRAM_BOT_TOKEN", "YSTREAM_MASTER_SECRET", "pending_otps"):
        if forbidden in data:
            return False, f"Forbidden key '{forbidden}' found in backup."
    for did, rec in data["devices"].items():
        if not isinstance(did, str) or not isinstance(rec, dict) or not rec.get("token_hash"):
            return False, f"Invalid device record '{truncate_text(str(did), 20)}'."
    for row in data["yplay_library"]:
        if not isinstance(row, dict) or not row.get("id") or not row.get("title"):
            return False, "Invalid YPlay library entry."
    return True, ""


def apply_validated_backup(data: dict):
    global SYSTEM_STOPPED, STATE_VERSION
    snap_ts = datetime.now(IST_TZ).strftime("%Y%m%d_%H%M%S")
    pre_restore_path = BACKUP_DIR / f"pre_restore_{snap_ts}.json"
    write_json(pre_restore_path, build_sanitized_backup_payload(), secure=True, backup=False)

    new_devs = {}
    for k, v in data["devices"].items():
        m = _migrate_device_record(k, v)
        if m and m.get("token_hash"):
            new_devs[m["device_id"]] = m
    new_rev = {str(x) for x in (data.get("revoked_tokens") or []) if isinstance(x, str) and x}
    new_lib = [dict(x) for x in data["yplay_library"] if isinstance(x, dict)]
    new_prog = {k: dict(v) for k, v in data["device_progress"].items() if isinstance(v, dict)}
    st_obj = data.get("system_state") or {}
    new_maint = bool(st_obj.get("maintenance", st_obj.get("stopped", False)))
    new_ver = max(STATE_VERSION + 1, int(st_obj.get("state_version") or 1))
    ch_obj = data.get("channel_health") if isinstance(data.get("channel_health"), dict) else {}

    with _AUTH_LOCK:
        DEVICES_MEM.clear()
        DEVICES_MEM.update(new_devs)
        REVOKED_TOKEN_HASHES.clear()
        REVOKED_TOKEN_HASHES.update(new_rev)
    PROGRESS_MEM.clear()
    PROGRESS_MEM.update(new_prog)
    CHANNEL_HEALTH.clear()
    CHANNEL_HEALTH.update(ch_obj.get("health") if isinstance(ch_obj.get("health"), dict) else {})
    QUARANTINED_UIDS.clear()
    QUARANTINED_UIDS.update(str(u) for u in (ch_obj.get("quarantined") or []) if isinstance(u, str))
    SYSTEM_STOPPED = new_maint
    STATE_VERSION = new_ver

    write_json(DEVICES_FILE, new_devs, secure=True, backup=True)
    write_json(REVOKED_TOKENS_FILE, sorted(new_rev), secure=True, backup=True)
    write_json(LIBRARY_FILE, new_lib, backup=True)
    write_json(PROGRESS_FILE, new_prog, backup=True)
    write_json(HEALTH_FILE, {"health": dict(CHANNEL_HEALTH), "quarantined": sorted(QUARANTINED_UIDS)}, backup=False)
    write_json(STATE_FILE, {"maintenance": SYSTEM_STOPPED, "stopped": SYSTEM_STOPPED, "state_version": STATE_VERSION, "updated_at": int(time.time())}, secure=True, backup=True)
    cleanup_orphan_subs_sync()
    broadcast_event("state")
    broadcast_event("library")
    broadcast_event("channels")
    audit_log("backup_restored", devices=len(new_devs), yplay=len(new_lib))


# =============================================================================
# STATUS & LOGIN / ANOMALY ALERTS
# =============================================================================
async def send_login_alert(dev_rec: dict):
    tag = "App" if dev_rec.get("client_type") == "app" else "Web"
    loc_bits = [b for b in (dev_rec.get("last_city"), dev_rec.get("last_country")) if b]
    loc_str = ", ".join(loc_bits) if loc_bits else "Unknown"
    lines = [
        f"Name   : {dev_rec.get('name') or 'Device'}",
        f"Type   : [{tag}]",
        f"Device : {dev_rec.get('device_model') or 'Unknown'}",
        f"IP     : {dev_rec.get('last_ip') or 'Unknown'}",
        f"Approx : {loc_str}",
        f"Time   : {fmt_clock_now()}",
    ]
    did = str(dev_rec.get("device_id") or "")
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("🚫 Not me? Revoke", callback_data=f"dev:rev_now:{did}")]])
    await notify_owner(f"🔐 <b>New Device Sign-In</b>\n<pre>{html.escape(chr(10).join(lines))}</pre>", reply_markup=kb)


async def send_anomaly_alert(did: str, name: str, note: str):
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("🚫 Revoke Device", callback_data=f"dev:rev_now:{did}")]])
    await notify_owner(
        f"⚠️ <b>Unusual Session Activity</b>\nDevice: <code>{html.escape(truncate_text(name, 36))}</code>\nDetail: <code>{html.escape(truncate_text(note, 100))}</code>",
        reply_markup=kb,
    )


async def build_status_html() -> str:
    devices = get_devices_ordered(active_only=True)
    chans, cats = get_plustv_channels_view(include_quarantined=False)
    yp_items = get_library_items()
    dev_online = sum(1 for d in devices if d.get("is_online"))
    with _LIVE_LOCK:
        src = PLUSTV_META.get("source", "none")
        last_sync = float(PLUSTV_META.get("last_sync") or 0.0)
        q_cnt = len(QUARANTINED_UIDS)
    yp_working = sum(1 for m in yp_items if m.get("status") != "error")
    _, blk_bytes = await asyncio.to_thread(get_cache_stats_sync)
    sys_info = await asyncio.to_thread(get_sys_stats)
    tunnel = await asyncio.to_thread(get_active_tunnel_url)
    sections = [
        "<b>📊 YStream System Status</b>",
        f"Updated: <code>{fmt_clock_now()}</code>\n",
        "<b>A. Devices</b>",
        "<pre>" + html.escape("\n".join([
            f"Active / Online       : {len(devices)} / {dev_online}",
            f"Revoked Hashes        : {len(REVOKED_TOKEN_HASHES)}",
            f"Watching Live TV      : {sum(1 for d in devices if d.get('is_online') and d.get('activity') == 'live')}",
            f"Watching YPlay        : {sum(1 for d in devices if d.get('is_online') and d.get('activity') == 'yplay')}",
        ])) + "</pre>\n",
        "<b>B. Live TV (Tamil + English)</b>",
        "<pre>" + html.escape("\n".join([
            f"Source                : {'npoint.io Live' if src == 'api' else ('Cache' if src == 'cache' else 'Empty')}",
            f"Channels / Cats       : {len(chans)} / {len(cats)}",
            f"Quarantined           : {q_cnt}",
            f"Live Target Delay     : {LIVE_TARGET_DELAY_SEC}s",
            f"Force Proxy Live      : {FORCE_PROXY_LIVE}",
            f"Last Sync             : {fmt_ago(last_sync)}",
        ])) + "</pre>\n",
        "<b>C. YPlay &amp; Server</b>",
        "<pre>" + html.escape("\n".join([
            f"YPlay Files (OK/Tot)  : {yp_working}/{len(yp_items)}",
            f"Active Streams        : {ACTIVE_STREAMS_COUNT}",
            f"Maintenance Mode      : {'ON (/resume)' if SYSTEM_STOPPED else 'OFF'} (v{STATE_VERSION})",
            f"Min App Version       : v{MIN_APP_VERSION}",
            f"Crypto / TgCrypto     : {'OK' if CRYPTO_LIB_OK else 'openssl'} / {'OK' if TGCRYPTO_OK else 'NO'}",
            f"Cache / RAM / Disk    : {fmt_bytes(blk_bytes)} | {sys_info['mem_used_mb']}/{sys_info['mem_total_mb']}MB | {sys_info['disk_used_gb']:.1f}/{sys_info['disk_total_gb']:.1f}GB",
            f"Uptime                : {fmt_uptime(time.time() - START_TIME)}",
        ])) + "</pre>",
    ]
    if tunnel:
        sections.append(f"\n<b>Tunnel URL:</b>\n<code>{html.escape(tunnel)}</code>")
    return "\n".join(sections)


# =============================================================================
# TELEGRAM BOT COMMANDS & CALLBACKS
# =============================================================================
@tg_client.on_message(filters.private & filters.command("start"))
async def cmd_start(_, msg: Message):
    if not authorize_user(msg.from_user):
        return
    clear_dialog_state(int(msg.from_user.id))
    await safe_send_message(
        msg.chat.id,
        f"<b>YStream Admin Bot Active</b>\nState: <code>{'MAINTENANCE (/resume)' if SYSTEM_STOPPED else 'ACTIVE'}</code>\n\n"
        f"• /YStream — Live TV channels &amp; Scan Working\n"
        f"• /YPlay — Movies, direct links &amp; subtitles\n"
        f"• /device — Add / Remove / Activity (OTP)\n"
        f"• /status — Complete system status\n"
        f"• /backup &amp; /restore — Safe JSON snapshots\n"
        f"• /shutdown &amp; /resume — Hard-cut maintenance",
    )


@tg_client.on_message(filters.private & filters.command("cancel"))
async def cmd_cancel(_, msg: Message):
    if not authorize_user(msg.from_user):
        return
    clear_dialog_state(int(msg.from_user.id))
    await safe_send_message(msg.chat.id, "Cancelled pending prompt.")


@tg_client.on_message(filters.private & filters.command("ystream"))
async def cmd_ystream(_, msg: Message):
    if not authorize_user(msg.from_user):
        return
    clear_dialog_state(int(msg.from_user.id))
    txt, kb = build_ystream_dashboard()
    await safe_send_message(msg.chat.id, txt, reply_markup=kb)


@tg_client.on_message(filters.private & filters.command("yplay"))
async def cmd_yplay(_, msg: Message):
    if not authorize_user(msg.from_user):
        return
    clear_dialog_state(int(msg.from_user.id))
    txt, kb = build_yplay_dashboard()
    await safe_send_message(msg.chat.id, txt, reply_markup=kb)


@tg_client.on_message(filters.private & filters.command("device"))
async def cmd_device(_, msg: Message):
    if not authorize_user(msg.from_user):
        return
    clear_dialog_state(int(msg.from_user.id))
    txt, kb = build_device_dashboard_text()
    await safe_send_message(msg.chat.id, txt, reply_markup=kb)


@tg_client.on_message(filters.private & filters.command("status"))
async def cmd_status(_, msg: Message):
    if not authorize_user(msg.from_user):
        return
    clear_dialog_state(int(msg.from_user.id))
    await safe_send_message(
        msg.chat.id,
        await build_status_html(),
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh", callback_data="st:refresh")]]),
    )


@tg_client.on_message(filters.private & filters.command("shutdown"))
async def cmd_shutdown(_, msg: Message):
    if not authorize_user(msg.from_user):
        return
    async with _ADMIN_OP_LOCK:
        clear_dialog_state(int(msg.from_user.id))
        set_system_stopped(True)
        asyncio.create_task(kill_all_play_procs())
    await safe_send_message(msg.chat.id, "<b>Maintenance Mode ON (Hard-Cut).</b>\nAll streams suspended. Send /resume to reopen.")


@tg_client.on_message(filters.private & filters.command(["resume", "poweron"]))
async def cmd_resume(_, msg: Message):
    if not authorize_user(msg.from_user):
        return
    async with _ADMIN_OP_LOCK:
        clear_dialog_state(int(msg.from_user.id))
        set_system_stopped(False)
    await safe_send_message(msg.chat.id, "<b>Maintenance Mode OFF.</b>\nYStream access resumed.")


@tg_client.on_message(filters.private & filters.command("backup"))
async def cmd_backup(_, msg: Message):
    if not authorize_user(msg.from_user):
        return
    async with _ADMIN_OP_LOCK:
        payload = await asyncio.to_thread(build_sanitized_backup_payload)
        ts = datetime.now(IST_TZ).strftime("%Y%m%d_%H%M%S")
        bak_path = BACKUP_DIR / f"ystream_backup_{ts}.json"
        await asyncio.to_thread(write_json, bak_path, payload, True, False)
        audit_log("backup_exported", file=bak_path.name)
        await tg_client.send_document(
            msg.chat.id,
            document=str(bak_path),
            caption=(
                f"<b>YStream Backup</b> ({ts})\n"
                f"Devices: <code>{len(payload['devices'])}</code> | YPlay: <code>{len(payload['yplay_library'])}</code>\n"
                f"<i>Master secret, bot token, and pending OTPs excluded.</i>"
            ),
            parse_mode=enums.ParseMode.HTML,
        )


@tg_client.on_message(filters.private & filters.command("restore"))
async def cmd_restore(_, msg: Message):
    if not authorize_user(msg.from_user):
        return
    set_dialog_state(int(msg.from_user.id), {"mode": "restore_file"})
    await safe_send_message(
        msg.chat.id,
        "Send the YStream <code>.json</code> backup file now (schema-validated before overwriting live state). Send /cancel to abort.",
    )


async def flush_bulk_yplay_upload(uid: int):
    await asyncio.sleep(1.2)
    bundle = bulk_upload_buffers.pop(uid, None)
    if not bundle:
        return
    added_records, chat_id = bundle.get("added") or [], bundle.get("chat_id")
    if not added_records or not chat_id:
        return
    if len(added_records) == 1:
        pos, item = added_records[0]
        await safe_send_message(
            chat_id,
            f"<pre>{html.escape(format_yplay_table_rows([item], start_num=pos))}</pre>\n\n✅ Added at position <code>{pos}</code>.",
        )
    else:
        lines = ["No.  File Title", "----------------------------------------------"]
        for pos, item in added_records:
            lines.append(f"{str(pos).ljust(4)} {truncate_text(item.get('title') or 'Untitled', 34)}")
            lines.append(f"     {detect_quality(item.get('title', ''), int(item.get('width') or 0), int(item.get('height') or 0))}")
        await safe_send_message(
            chat_id,
            f"✅ <b>{len(added_records)} files added to YPlay:</b>\n<pre>{html.escape(chr(10).join(lines))}</pre>",
        )


@tg_client.on_message(
    filters.private
    & ~filters.command(["start", "cancel", "ystream", "yplay", "device", "status", "shutdown", "resume", "poweron", "backup", "restore"])
)
async def on_interactive_input(_, msg: Message):
    try:
        if not authorize_user(msg.from_user):
            return
        uid = int(msg.from_user.id)
        st = get_dialog_state(uid)
        mode = st.get("mode") if st else None

        # Restore JSON document upload
        if mode == "restore_file" and getattr(msg, "document", None):
            doc = msg.document
            if not str(doc.file_name or "").lower().endswith(".json") or int(doc.file_size or 0) > 10 * 1024 * 1024:
                await safe_send_message(msg.chat.id, "Send a valid .json backup file (max 10 MB).")
                return
            tmp_p = INGEST_DIR / f"restore_{uuid.uuid4().hex[:8]}.json"
            try:
                saved = await tg_client.download_media(msg, file_name=str(tmp_p))
                raw_txt = await asyncio.to_thread(Path(saved).read_text, "utf-8")
                parsed = json.loads(raw_txt)
            except Exception as exc:
                await safe_send_message(msg.chat.id, f"❌ Invalid JSON: <code>{html.escape(truncate_text(str(exc), 100))}</code>")
                return
            finally:
                tmp_p.unlink(missing_ok=True)
            ok, err = validate_backup_schema(parsed)
            if not ok:
                await safe_send_message(msg.chat.id, f"❌ Restore rejected: <code>{html.escape(err)}</code>")
                return
            async with _ADMIN_OP_LOCK:
                await asyncio.to_thread(apply_validated_backup, parsed)
                clear_dialog_state(uid)
            await safe_send_message(msg.chat.id, "✅ <b>Backup restored safely.</b> Previous state saved under <code>data/backups/</code>.")
            return

        # Subtitle (.srt / .vtt) swipe-reply or /YPlay -> Sub
        if is_subtitle_doc(msg):
            if getattr(msg, "reply_to_message_id", None) or getattr(msg, "reply_to_message", None):
                matched_idx, matched_item = await find_yplay_item_by_reply(msg)
                if matched_item:
                    await process_subtitle_upload(msg, matched_item, matched_idx)
                    return
                if mode != "yp_sub_file":
                    await safe_send_message(msg.chat.id, "Replied movie not found in /YPlay. Use /YPlay → 📝 Sub.")
                    return
            if mode == "yp_sub_file":
                idx_0, target_item = find_yplay_item(str(st.get("item_id") or ""))
                if not target_item or idx_0 is None:
                    clear_dialog_state(uid)
                    await safe_send_message(msg.chat.id, "Selected movie no longer exists in YPlay.")
                    return
                await process_subtitle_upload(msg, target_item, idx_0 + 1)
                return
            await safe_send_message(msg.chat.id, "Reply to a YPlay movie with this .srt/.vtt file, or use /YPlay → 📝 Sub.")
            return

        # Video upload for YPlay
        if bool(msg.video or msg.document or msg.animation or msg.photo or msg.audio or msg.voice or msg.sticker):
            if mode == "yp_sub_file":
                await safe_send_message(msg.chat.id, "Send an .srt or .vtt file (or tap Done).")
                return
            if mode != "yp_add":
                await safe_send_message(msg.chat.id, "Open /YPlay and tap ➕ Add first.")
                return
            if not is_video_msg(msg):
                await safe_send_message(msg.chat.id, "Send a video file (.mp4, .mkv, etc.) or direct http(s):// link.")
                return
            info = get_media_info(msg)
            if not info:
                await safe_send_message(msg.chat.id, "Could not read video metadata.")
                return
            _, pos, saved_item = save_media_to_queue(info)
            entry = bulk_upload_buffers.setdefault(uid, {"chat_id": msg.chat.id, "added": [], "task": None})
            entry["added"].append((pos, saved_item))
            if entry.get("task") and not entry["task"].done():
                entry["task"].cancel()
            entry["task"] = asyncio.create_task(flush_bulk_yplay_upload(uid))
            return

        if not mode or not msg.text:
            return
        text = msg.text.strip()

        if mode == "dev_add_name":
            if len(text) < 2:
                await safe_send_message(msg.chat.id, "Enter a descriptive device name (at least 2 characters, e.g., Living Room TV).")
                return
            async with _ADMIN_OP_LOCK:
                _, otp_code, exp_ts = create_pending_otp(text)
                clear_dialog_state(uid)
            exp_str = datetime.fromtimestamp(exp_ts, tz=IST_TZ).strftime("%I:%M:%S %p IST")
            await safe_send_message(
                msg.chat.id,
                f"🔑 <b>Device OTP Ready</b>\n\n"
                f"Name: <code>{html.escape(truncate_text(text, 40))}</code>\n"
                f"OTP Code: <code>{otp_code}</code>\n"
                f"Expires: <code>{exp_str}</code> (5 min)\n\n"
                f"<i>App vs Web is detected automatically on sign-in. Previous unused OTP for this name was invalidated.</i>",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Devices", callback_data="dev:refresh")]]),
            )
            return

        if mode == "yp_sub_num":
            if not text.isdigit():
                await safe_send_message(msg.chat.id, "Enter a valid movie number (e.g. 1).")
                return
            items = get_library_items()
            n = int(text)
            if n < 1 or n > len(items):
                await safe_send_message(msg.chat.id, f"Movie #{n} not found in YPlay.")
                return
            target = items[n - 1]
            set_dialog_state(uid, {"mode": "yp_sub_file", "item_id": str(target["id"])})
            m_txt, m_kb = build_movie_sub_manager(target, n)
            await safe_send_message(msg.chat.id, html.escape(m_txt), reply_markup=m_kb)
            return

        if mode == "yp_add":
            parsed_u = urlparse(text)
            if parsed_u.scheme in ("http", "https") and parsed_u.netloc and " " not in text:
                asyncio.create_task(handle_direct_link_add(msg, text))
                return
            await safe_send_message(msg.chat.id, "Send a video file or direct http(s):// link.")
            return

        if mode == "yp_remove":
            tokens = [t for t in re.split(r"[\s,]+", text) if t]
            if not tokens or any(not t.isdigit() for t in tokens):
                await safe_send_message(msg.chat.id, "Send valid file number(s), e.g. 1 or 1 2 4.")
                return
            nums, items = list(dict.fromkeys(int(t) for t in tokens)), get_library_items()
            invalid = [n for n in nums if n < 1 or n > len(items)]
            if invalid:
                await safe_send_message(msg.chat.id, f"File number not found: {', '.join(map(str, invalid))}")
                return
            remove_set = set(nums)
            kept = [row for idx, row in enumerate(items, start=1) if idx not in remove_set]
            removed_rows = [row for idx, row in enumerate(items, start=1) if idx in remove_set]
            write_json(LIBRARY_FILE, kept)
            removed_ids = [r["id"] for r in removed_rows]
            remove_item_from_all_device_progress(removed_ids)
            for row in removed_rows:
                rid = row["id"]
                msg_cache.pop(rid, None)
                purge_item_mem_cache(rid)
                for pk in (rid, f"res_{rid}"):
                    t = prewarm_tasks.pop(pk, None)
                    if t and not t.done():
                        t.cancel()
                if rid.startswith("ing_"):
                    cleanup_ingest_job(rid.replace("ing_", "", 1))
                await asyncio.to_thread(delete_item_cache_sync, rid)
                await asyncio.to_thread(delete_item_external_subs_sync, row)
            await asyncio.to_thread(cleanup_orphan_subs_sync)
            broadcast_event("library", {"removed_ids": removed_ids})
            clear_dialog_state(uid)
            dash_txt, dash_kb = build_yplay_dashboard()
            await safe_send_message(msg.chat.id, f"✅ Removed file(s)\n\n{dash_txt}", reply_markup=dash_kb)
    except Exception as exc:
        print(f"[Interactive input error]\n{traceback.format_exc()}")
        await safe_send_message(msg.chat.id, f"Error: <code>{html.escape(truncate_text(str(exc), 160))}</code>")


@tg_client.on_callback_query()
async def on_callback(_, cq: CallbackQuery):
    try:
        if not authorize_user(cq.from_user):
            await cq.answer("Unauthorized", show_alert=True)
            return
        uid, data = int(cq.from_user.id), str(cq.data or "")

        if data == "ys:refresh":
            await cq.answer("Syncing channels...")
            clear_dialog_state(uid)
            await sync_plustv_channels(force=True)
            await safe_edit_message(cq.message, *build_ystream_dashboard())

        elif data == "ys:scan":
            await cq.answer("Scanning channels...")
            await safe_edit_message(cq.message, "<b>🩺 Scanning Live TV channels...</b>\n<i>Bounded concurrency, no auto-deletion.</i>")
            ok_c, fail_c = await run_bounded_health_scan()
            txt, kb = build_ystream_dashboard()
            await safe_edit_message(cq.message, f"<b>Scan done:</b> <code>{ok_c} OK</code> · <code>{fail_c} degraded</code>\n\n{txt}", kb)

        elif data == "ys:unhide":
            QUARANTINED_UIDS.clear()
            await asyncio.to_thread(save_health_store)
            broadcast_event("channels")
            await cq.answer("Unhidden")
            await safe_edit_message(cq.message, *build_ystream_dashboard())

        elif data == "yp:refresh":
            await cq.answer("Refreshing...")
            clear_dialog_state(uid)
            await check_expired_http_items(manual_refresh=True)
            await safe_edit_message(cq.message, *build_yplay_dashboard())

        elif data == "yp:add":
            await cq.answer()
            set_dialog_state(uid, {"mode": "yp_add"})
            await safe_send_message(cq.message.chat.id, "Send a video file or direct http(s):// link (or /cancel):")

        elif data == "yp:sub":
            await cq.answer()
            set_dialog_state(uid, {"mode": "yp_sub_num"})
            await safe_send_message(cq.message.chat.id, "Enter movie number from /YPlay (e.g. 1) or /cancel:")

        elif data == "yp:remove":
            await cq.answer()
            set_dialog_state(uid, {"mode": "yp_remove"})
            await safe_send_message(cq.message.chat.id, "Enter file number(s) to remove (e.g. 1 or 1 2 4) or /cancel:")

        elif data.startswith("sd:"):
            parts = data.split(":", 2)
            if len(parts) == 3:
                _, iid, sid = parts
                items, removed_lbl = get_library_items(), ""
                for row in items:
                    if str(row.get("id")) == iid:
                        kept = []
                        for s in row.get("external_subs") or []:
                            if isinstance(s, dict) and str(s.get("id")) == sid:
                                removed_lbl = str(s.get("label") or "Subtitle")
                                p = safe_sub_file_path(str(s.get("file") or ""))
                                if p and p.exists():
                                    try:
                                        p.unlink()
                                    except Exception:
                                        pass
                            else:
                                kept.append(s)
                        row["external_subs"] = kept
                        break
                write_json(LIBRARY_FILE, items)
                broadcast_event("library")
                await cq.answer("Removed")
                await safe_edit_message(
                    cq.message,
                    f"🗑 Removed <code>{html.escape(removed_lbl or 'subtitle')}</code>",
                    InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to YPlay", callback_data="yp:refresh")]]),
                )

        elif data == "dev:refresh":
            await cq.answer("Refreshing...")
            clear_dialog_state(uid)
            await safe_edit_message(cq.message, *build_device_dashboard_text())

        elif data == "dev:add":
            await cq.answer()
            set_dialog_state(uid, {"mode": "dev_add_name"})
            await safe_send_message(
                cq.message.chat.id,
                "Enter one name for the device (e.g. <code>Living Room TV</code> or <code>Ravi Phone</code>) to generate a 6-digit OTP:",
            )

        elif data == "dev:activity":
            await cq.answer()
            devs = get_devices_ordered(active_only=True)
            if not devs:
                await safe_edit_message(cq.message, "<i>No active devices.</i>", InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data="dev:refresh")]]))
                return
            rows = []
            lines = ["<b>📋 Device Activity</b> (tap to inspect)\n"]
            for d in devs:
                tag = "App" if d.get("client_type") == "app" else "Web"
                st = "🟢" if d.get("is_online") else "⚪"
                lbl = f"{d['num']}. {truncate_text(d.get('name') or 'Device', 18)} [{tag}] {st}"
                rows.append([InlineKeyboardButton(lbl, callback_data=f"dev:info:{d['device_id']}")])
            rows.append([InlineKeyboardButton("⬅️ Back", callback_data="dev:refresh")])
            await safe_edit_message(cq.message, "\n".join(lines), InlineKeyboardMarkup(rows))

        elif data == "dev:remove":
            await cq.answer()
            devs = get_devices_ordered(active_only=True)
            if not devs:
                await safe_edit_message(cq.message, "<i>No active devices to remove.</i>", InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data="dev:refresh")]]))
                return
            rows = []
            for d in devs:
                tag = "App" if d.get("client_type") == "app" else "Web"
                lbl = f"🗑 {d['num']}. {truncate_text(d.get('name') or 'Device', 20)} [{tag}]"
                rows.append([InlineKeyboardButton(lbl, callback_data=f"dev:rev_ask:{d['device_id']}")])
            rows.append([InlineKeyboardButton("⬅️ Back", callback_data="dev:refresh")])
            await safe_edit_message(cq.message, "<b>Select device to revoke &amp; remove:</b>", InlineKeyboardMarkup(rows))

        elif data.startswith("dev:info:"):
            await cq.answer()
            did = data.split(":", 2)[2]
            await safe_edit_message(cq.message, *build_device_detail_view(did))

        elif data.startswith("dev:rev_ask:"):
            await cq.answer()
            did = data.split(":", 2)[2]
            dev = next((d for d in get_devices_ordered(active_only=False) if d.get("device_id") == did), None)
            if not dev:
                await safe_edit_message(cq.message, "Device already removed.", InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data="dev:refresh")]]))
                return
            tag = "App" if dev.get("client_type") == "app" else "Web"
            await safe_edit_message(
                cq.message,
                f"⚠️ <b>Confirm Revoke</b>\n\nRevoke <code>{html.escape(str(dev.get('name') or 'Device'))}</code> [{tag}]?\nIts session token will stop working immediately.",
                InlineKeyboardMarkup([
                    [InlineKeyboardButton("✅ Yes, Revoke", callback_data=f"dev:rev_yes:{did}")],
                    [InlineKeyboardButton("Cancel", callback_data="dev:refresh")],
                ]),
            )

        elif data.startswith("dev:rev_yes:") or data.startswith("dev:rev_now:"):
            did = data.split(":", 2)[2]
            async with _ADMIN_OP_LOCK:
                rec = revoke_device_by_id(did, reason="admin_callback")
            await cq.answer("Revoked" if rec else "Already revoked")
            name_esc = html.escape(str(rec.get("name") if isinstance(rec, dict) else "Device"))
            txt, kb = build_device_dashboard_text()
            await safe_edit_message(cq.message, f"🚫 Revoked <b>{name_esc}</b>\n\n{txt}", kb)

        elif data == "st:refresh":
            await cq.answer("Refreshing...")
            await safe_edit_message(cq.message, await build_status_html(), InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh", callback_data="st:refresh")]]))
    except Exception as exc:
        print(f"[Callback error]\n{traceback.format_exc()}")
        try:
            await cq.answer(f"Error: {str(exc)[:60]}", show_alert=True)
        except Exception:
            pass
# === PASTE PART 4D RIGHT BELOW THIS LINE ===
# =============================================================================
# AUTH / MAINTENANCE HELPERS FOR FASTAPI ROUTES
# =============================================================================
def _auth_fail_response(status: int, code: str, detail: str = "") -> Response:
    payload = {
        "ok": False,
        "code": code,
        "detail": detail or code,
        "maintenance": SYSTEM_STOPPED,
        "stopped": SYSTEM_STOPPED,
        "state_version": STATE_VERSION,
        "min_app_version": MIN_APP_VERSION,
        "server_utc_ms": utc_ms(),
    }
    return Response(
        content=json.dumps(payload),
        status_code=status,
        media_type="application/json",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate", "CDN-Cache-Control": "no-store"},
    )


def _maint_503_response() -> Response:
    return _auth_fail_response(503, "MAINTENANCE", "YStream is in maintenance mode.")


def _check_access(
    request: Request,
    require_app: bool = False,
    allow_ticket_kind: str = "",
    ticket_target: str = "",
    allow_internal: bool = False,
) -> tuple[Optional[dict], Optional[Response]]:
    """Enforce exact Req 10 priority: Worker secret -> Auth (401/403) -> Maintenance (503)."""
    if allow_internal and is_valid_internal_loopback(request):
        if SYSTEM_STOPPED:
            return None, _maint_503_response()
        return {"device_id": "_internal", "client_type": "app", "token_hash": "", "status": "active"}, None

    if not verify_worker_secret(request):
        return None, _auth_fail_response(403, "FORBIDDEN", "Invalid gateway header.")

    rec, status, code = authenticate_request(
        request,
        require_app=require_app,
        allow_ticket_kind=allow_ticket_kind,
        ticket_target=ticket_target,
    )
    if rec is None:
        return None, _auth_fail_response(status, code, "Access revoked or sign-in required." if status == 401 else "Android app required for Live TV.")

    if SYSTEM_STOPPED:
        return None, _maint_503_response()

    return rec, None


# =============================================================================
# FASTAPI LIFECYCLE
# =============================================================================
@app.on_event("startup")
async def startup():
    await asyncio.to_thread(cleanup_orphan_tmps_sync)
    await asyncio.to_thread(cleanup_orphan_subs_sync)
    await tg_client.start()
    owner = get_owner_id()
    if owner <= 0:
        print("[SECURITY WARNING] TELEGRAM_OWNER_ID / owner.json not set — admin bot commands fail closed until configured.")
    print(
        f"[YStream v13] tgcrypto={TGCRYPTO_OK} crypto={CRYPTO_LIB_OK} "
        f"delay={LIVE_TARGET_DELAY_SEC}s force_proxy_live={FORCE_PROXY_LIVE} "
        f"min_app_v={MIN_APP_VERSION} maintenance={SYSTEM_STOPPED} ram_cache={MAX_MEM_BLOCKS}MiB"
    )
    try:
        await tg_client.set_bot_commands([
            BotCommand("start", "Bot status & menu"),
            BotCommand("ystream", "Live TV channels & Scan Working"),
            BotCommand("yplay", "Manage YPlay movies & subtitles"),
            BotCommand("device", "Add / Remove / Activity (OTP)"),
            BotCommand("status", "Complete system status"),
            BotCommand("backup", "Export safe JSON backup"),
            BotCommand("restore", "Restore validated JSON backup"),
            BotCommand("shutdown", "Hard-cut maintenance mode ON"),
            BotCommand("resume", "Resume YStream playback"),
            BotCommand("cancel", "Cancel pending prompt"),
        ])
    except Exception as exc:
        print(f"[Bot commands error] {exc}")

    if not PLUSTV_CHANNELS:
        await sync_plustv_channels(force=True)
    else:
        asyncio.create_task(sync_plustv_channels(force=False))

    items = get_library_items()
    if items and not SYSTEM_STOPPED:
        trigger_prewarm(items[0])
    asyncio.create_task(zero_idle_recovery_loop())


@app.on_event("shutdown")
async def shutdown():
    flush_devices_to_disk(force=True)
    flush_progress_to_disk(force=True)
    close_all_active_proxies()
    await kill_all_play_procs()
    for t in list(prewarm_tasks.values()):
        t.cancel()
    for jid in list(ingest_jobs.keys()):
        cleanup_ingest_job(jid)
    _LIVE_CONN_POOL.close_all()
    _LIVE_API_POOL.shutdown(wait=False)
    _HEALTH_SCAN_POOL.shutdown(wait=False)
    _DISK_WRITE_POOL.shutdown(wait=False)
    try:
        await tg_client.stop()
    except Exception:
        pass


# =============================================================================
# PUBLIC HEALTH, STATE & SSE ROUTES
# =============================================================================
@app.get("/health")
async def health():
    return Response(
        content=json.dumps({
            "status": "ok",
            "maintenance": SYSTEM_STOPPED,
            "stopped": SYSTEM_STOPPED,
            "state_version": STATE_VERSION,
            "min_app_version": MIN_APP_VERSION,
            "bot_connected": tg_client.is_connected,
            "yplay_count": len(get_library_items()),
            "channel_count": len(PLUSTV_CHANNELS),
            "server_utc_ms": utc_ms(),
        }),
        media_type="application/json",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate", "CDN-Cache-Control": "no-store"},
    )


@app.get("/api/state")
async def api_state():
    """Read-only maintenance & config probe; strictly no user or media leaks."""
    return Response(
        content=json.dumps(state_dict_public()),
        media_type="application/json",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate", "CDN-Cache-Control": "no-store"},
    )


@app.get("/api/diag")
async def api_diag(request: Request):
    if not is_valid_internal_loopback(request):
        raise HTTPException(status_code=403, detail="Loopback only")
    blk_count, blk_bytes = await asyncio.to_thread(get_cache_stats_sync)
    with _LIVE_LOCK:
        ptv_src = PLUSTV_META.get("source", "none")
        ptv_sync = PLUSTV_META.get("last_sync", 0.0)
        ptv_err = PLUSTV_META.get("last_error", "")
        cached_resolves = len(LIVE_RESOLVE_CACHE)
    return {
        "tgcrypto": TGCRYPTO_OK,
        "crypto_lib": CRYPTO_LIB_OK,
        "max_concurrent_transmissions": LAST_DIAG.get("max_concurrent_transmissions", 1),
        "ram_cache_mb": MAX_MEM_BLOCKS,
        "active_streams": ACTIVE_STREAMS_COUNT,
        "active_play_procs": len(active_play_procs),
        "disk_free_low": DISK_FREE_LOW,
        "cache_blocks": blk_count,
        "cache_mb": round(blk_bytes / (1024 * 1024), 1),
        "plustv_count": len(PLUSTV_CHANNELS),
        "plustv_source": ptv_src,
        "plustv_last_sync": ptv_sync,
        "plustv_cached_resolves": cached_resolves,
        "plustv_error": ptv_err,
        "last_stream": LAST_DIAG,
        "sys": await asyncio.to_thread(get_sys_stats),
    }


@app.get("/api/events")
async def api_events(request: Request):
    rec, err_resp = _check_access(request)
    if err_resp is not None:
        return err_resp

    dev_id = str(rec.get("device_id") or "")
    last_id_raw = (request.headers.get("last-event-id") or "").strip()
    last_id = int(last_id_raw) if last_id_raw.isdigit() else 0

    q: asyncio.Queue = asyncio.Queue(maxsize=32)
    state_subscribers[q] = dev_id

    async def event_stream():
        try:
            yield "retry: 1500\n\n"
            yield ": " + (" " * 2048) + "\n\n"
            init_payload = json.dumps({"type": "init", **state_dict_public()})
            yield f"id: {SSE_EVENT_SEQ}\ndata: {init_payload}\n\n"

            # Reconcile missed events via Last-Event-ID
            if last_id > 0:
                missed = [(eid, p) for eid, p in list(SSE_RECENT_EVENTS.items()) if eid > last_id]
                for eid, p in missed[-15:]:
                    yield f"id: {eid}\ndata: {p}\n\n"

            while True:
                if await request.is_disconnected():
                    break
                try:
                    ev_id, msg_json = await asyncio.wait_for(q.get(), timeout=18.0)
                    yield f"id: {ev_id}\ndata: {msg_json}\n\n"
                    if '"type": "revoked"' in msg_json or '"type":"revoked"' in msg_json:
                        break
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            state_subscribers.pop(q, None)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream; charset=utf-8",
        headers={
            "Cache-Control": "no-store, no-cache, no-transform",
            "CDN-Cache-Control": "no-store",
            "X-Accel-Buffering": "no",
            "Content-Encoding": "identity",
            "Connection": "keep-alive",
        },
    )


# =============================================================================
# AUTH & DEVICE ROUTES (OTP + ANDROID KEYSTORE CHALLENGE-RESPONSE)
# =============================================================================
@app.get("/api/auth/me")
async def api_auth_me(request: Request):
    rec, err_resp = _check_access(request)
    if err_resp is not None:
        return err_resp

    resp = Response(
        content=json.dumps({
            "ok": True,
            "device_id": rec.get("device_id"),
            "name": rec.get("name"),
            "client_type": rec.get("client_type"),
            "min_app_version": MIN_APP_VERSION,
            "server_utc_ms": utc_ms(),
        }),
        status_code=200,
        media_type="application/json",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate", "CDN-Cache-Control": "no-store"},
    )
    # Silently slide cookie lifetime on active boot when authenticated via cookie
    cookie_tok = (request.cookies.get(SESSION_COOKIE_NAME) or "").strip()
    if cookie_tok:
        set_session_cookie(resp, cookie_tok, request)
    return resp


@app.post("/api/auth/challenge")
async def api_auth_challenge(request: Request):
    if not verify_worker_secret(request):
        return _auth_fail_response(403, "FORBIDDEN", "Invalid gateway header.")
    # Do NOT consume OTP attempts during maintenance
    if SYSTEM_STOPPED:
        return _maint_503_response()

    try:
        body = await request.json()
        body = body if isinstance(body, dict) else {}
    except Exception:
        body = {}

    ip = get_client_ip(request)
    _, status, payload = create_auth_challenge_for_otp(str(body.get("otp") or ""), ip)
    return Response(
        content=json.dumps(payload),
        status_code=status,
        media_type="application/json",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate", "CDN-Cache-Control": "no-store"},
    )


@app.post("/api/auth/verify")
async def api_auth_verify(request: Request):
    if not verify_worker_secret(request):
        return _auth_fail_response(403, "FORBIDDEN", "Invalid gateway header.")
    # Do NOT consume OTP attempts during maintenance
    if SYSTEM_STOPPED:
        return _maint_503_response()

    try:
        body = await request.json()
        body = body if isinstance(body, dict) else {}
    except Exception:
        body = {}

    ip, city, country = get_client_geo(request)
    ua = str(request.headers.get("user-agent") or "")
    ok, status, payload, raw_token = consume_otp_and_register_device(
        raw_otp=str(body.get("otp") or ""),
        requested_type=str(body.get("client_type") or "web"),
        device_model=str(body.get("device_model") or ""),
        user_agent=ua,
        ip=ip,
        city=city,
        country=country,
        app_version_code=int(body.get("app_version_code") or 0) if str(body.get("app_version_code") or "").isdigit() else 0,
        challenge_id=str(body.get("challenge_id") or ""),
        nonce=str(body.get("nonce") or ""),
        public_key=str(body.get("public_key") or ""),
        signature=str(body.get("signature") or ""),
        algorithm=str(body.get("algorithm") or ""),
        key_backend=str(body.get("key_backend") or ""),
    )

    resp = Response(
        content="",
        status_code=status,
        media_type="application/json",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate", "CDN-Cache-Control": "no-store"},
    )
    if ok and raw_token:
        same_origin = set_session_cookie(resp, raw_token, request)
        payload["cookie_set"] = same_origin
        did = str(payload.get("device_id") or "")
        dev_rec = DEVICES_MEM.get(did)
        if isinstance(dev_rec, dict):
            asyncio.create_task(send_login_alert(dict(dev_rec)))
    resp.body = json.dumps(payload).encode("utf-8")
    return resp


@app.post("/api/auth/logout")
async def api_auth_logout(request: Request):
    if not verify_worker_secret(request):
        return _auth_fail_response(403, "FORBIDDEN")
    rec, _, _ = authenticate_request(request)
    if rec and rec.get("device_id"):
        revoke_device_by_id(str(rec["device_id"]), reason="user_logout")
    resp = Response(
        content=json.dumps({"ok": True}),
        status_code=200,
        media_type="application/json",
        headers={"Cache-Control": "no-store"},
    )
    clear_session_cookie(resp, request)
    return resp


@app.post("/api/device/heartbeat")
async def api_device_heartbeat(request: Request):
    rec, err_resp = _check_access(request)
    if err_resp is not None:
        return err_resp
    try:
        body = await request.json()
        body = body if isinstance(body, dict) else {}
    except Exception:
        body = {}
    ip, city, country = get_client_geo(request)
    ua = str(request.headers.get("user-agent") or "")
    did = str(rec["device_id"])
    anomaly = record_auth_heartbeat(
        did=did,
        ip=ip,
        city=city,
        country=country,
        ua=ua,
        model=str(body.get("model") or ""),
        activity=str(body.get("activity") or "idle"),
        playing=str(body.get("playing") or ""),
        num=int(body.get("num") or 0) if str(body.get("num") or "").isdigit() else 0,
    )
    if anomaly:
        asyncio.create_task(send_anomaly_alert(did, str(rec.get("name") or "Device"), anomaly))
    if (time.time() - LAST_DEVICES_FLUSH) >= 25.0:
        asyncio.create_task(asyncio.to_thread(flush_devices_to_disk, False))
    return {"ok": True, "maintenance": SYSTEM_STOPPED, "stopped": SYSTEM_STOPPED, "server_utc_ms": utc_ms()}


@app.post("/api/device/offline")
async def api_device_offline(request: Request):
    rec, _, _ = authenticate_request(request)
    if not rec or not rec.get("device_id"):
        return {"ok": False}
    return {"ok": await asyncio.to_thread(mark_device_offline_now, str(rec["device_id"]))}


# =============================================================================
# LIVE TV ROUTES (ANDROID APP ONLY — 403 FOR WEB BROWSERS)
# =============================================================================
@app.get("/api/channels")
async def api_channels(request: Request):
    rec, err_resp = _check_access(request, require_app=True)
    if err_resp is not None:
        return err_resp

    if not PLUSTV_CHANNELS:
        await sync_plustv_channels(force=False)
    else:
        with _LIVE_LOCK:
            age = time.time() - float(PLUSTV_META.get("last_sync") or 0.0)
        if age >= PLUSTV_CACHE_TTL:
            asyncio.create_task(sync_plustv_channels(force=False))

    merged_list, cats = get_plustv_channels_view(include_quarantined=False)
    # Emit un-quarantined variant objects with full url/key fields so index.html v13 merges seamlessly
    flat_variants: list[dict] = []
    for ch in merged_list:
        ch_cat = ch.get("cat") or "General"
        ch_tam = bool(ch.get("isTamil"))
        for v in ch.get("sources") or []:
            if not isinstance(v, dict) or not v.get("url"):
                continue
            flat_variants.append({
                "id": v.get("raw_id") or v.get("id") or "",
                "channel_id": v.get("raw_id") or v.get("id") or "",
                "name": v.get("name") or ch.get("name") or "",
                "channel_name": v.get("name") or ch.get("name") or "",
                "url": v.get("url") or "",
                "channel_url": v.get("url") or "",
                "logo": v.get("logo") or ch.get("logo") or "",
                "channel_logo": v.get("logo") or ch.get("logo") or "",
                "cat": ch_cat,
                "channel_genre": ch_cat,
                "language": "Tamil" if ch_tam else "English",
                "keyId": v.get("keyId") or "",
                "key": v.get("key") or "",
                "all_keys": v.get("all_keys") or "",
                "key_url": v.get("key_url") or "",
                "cookie": v.get("cookie") or "",
                "type": v.get("type") or "",
            })

    with _LIVE_LOCK:
        src = PLUSTV_META.get("source", "none")
        last_sync = PLUSTV_META.get("last_sync", 0.0)
    return Response(
        content=json.dumps({
            "maintenance": SYSTEM_STOPPED,
            "stopped": SYSTEM_STOPPED,
            "channels": flat_variants,
            "merged_count": len(merged_list),
            "categories": cats,
            "source": src,
            "last_sync": last_sync,
            "live_target_delay_sec": LIVE_TARGET_DELAY_SEC,
            "force_proxy_live": FORCE_PROXY_LIVE,
            "server_utc_ms": utc_ms(),
        }),
        media_type="application/json",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate", "CDN-Cache-Control": "no-store"},
    )


@app.post("/api/channels/{channel_ref}/report_error")
async def api_channel_report_error(channel_ref: str, request: Request):
    rec, err_resp = _check_access(request, require_app=True)
    if err_resp is not None:
        return err_resp
    ch = _find_plustv_channel(unquote(channel_ref))
    if ch:
        cid = str(ch.get("raw_id") or ch.get("id") or "")
        hk = str(ch.get("healthKey") or cid)
        with _LIVE_LOCK:
            LIVE_RESOLVE_CACHE.pop(cid, None)
        cur = CHANNEL_HEALTH.get(hk) or {"fails": 0, "last_fail": 0, "latency_ms": 0}
        cur["fails"] = min(10, int(cur.get("fails") or 0) + 1)
        cur["last_fail"] = time.time()
        CHANNEL_HEALTH[hk] = cur
        asyncio.create_task(asyncio.to_thread(save_health_store))
    return {"ok": True}


@app.get("/api/live/resolve/{channel_id}")
async def api_live_resolve(channel_id: str, request: Request, refresh: int = 0):
    rec, err_resp = _check_access(request, require_app=True)
    if err_resp is not None:
        return err_resp
    if not PLUSTV_CHANNELS:
        await sync_plustv_channels(force=False)
    ch = _find_plustv_channel(unquote(channel_id))
    if not ch:
        raise HTTPException(status_code=404, detail="Channel not found")

    ch_id = str(ch.get("raw_id") or ch.get("id") or "")
    now = time.time()
    cached_payload = None
    if not refresh:
        with _LIVE_LOCK:
            cached = LIVE_RESOLVE_CACHE.get(ch_id)
            if cached and (now - cached["ts"]) < PLUSTV_RESOLVE_CACHE_TTL:
                cached_payload = dict(cached["payload"])

    if cached_payload is not None:
        # Mint fresh per-device ticket on cached resolves
        live_ticket = issue_stream_ticket("live", str(rec["device_id"]), str(rec["token_hash"]), ch_id, LIVE_TICKET_TTL_SEC)
        sid_enc = quote(ch_id, safe="")
        with _LIVE_LOCK:
            sess = dict(LIVE_SESSIONS.get(ch_id) or {})
        m_url = str(sess.get("manifest_url") or "")
        cached_payload["ticket"] = live_ticket
        if m_url:
            cached_payload["proxy_path"] = f"/api/live/proxy?sid={sid_enc}&u={_b64u_encode(m_url.encode('utf-8'))}&ticket={quote(live_ticket, safe='')}"
        if cached_payload.get("license_proxy_path"):
            cached_payload["license_proxy_path"] = f"/api/live/license/{sid_enc}?ticket={quote(live_ticket, safe='')}"
        cached_payload["server_utc_ms"] = utc_ms()
        return cached_payload

    payload = await asyncio.to_thread(_resolve_plustv_channel_sync, ch, rec)
    if not (payload.get("is_jio") and not payload.get("jio_api_ok")):
        with _LIVE_LOCK:
            LIVE_RESOLVE_CACHE[ch_id] = {"ts": time.time(), "payload": dict(payload)}
    return payload


@app.api_route("/api/live/proxy", methods=["GET", "HEAD"])
async def api_live_proxy(request: Request, sid: str = "", u: str = ""):
    if not sid or not u:
        raise HTTPException(status_code=400, detail="Missing sid or u")
    rec, err_resp = _check_access(request, require_app=True, allow_ticket_kind="live", ticket_target=sid)
    if err_resp is not None:
        return err_resp
    try:
        target_url = _b64u_decode(u).decode("utf-8")
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid proxy target")
    tk_str = (request.headers.get("x-ystream-ticket") or request.query_params.get("ticket") or "").strip()
    if not tk_str and rec and rec.get("token_hash"):
        tk_str = issue_stream_ticket("live", str(rec["device_id"]), str(rec["token_hash"]), sid, LIVE_TICKET_TTL_SEC)
    return await _proxy_live_url(target_url, sid, request, ticket_str=tk_str, allow_alt_fallback=True)


@app.api_route("/api/live/mpd/{sid}/{base_b64}/{rel_path:path}", methods=["GET", "HEAD"])
async def api_live_mpd_proxy(sid: str, base_b64: str, rel_path: str, request: Request):
    if ".." in rel_path or "://" in rel_path:
        raise HTTPException(status_code=400, detail="Invalid relative path")
    rec, err_resp = _check_access(request, require_app=True, allow_ticket_kind="live", ticket_target=sid)
    if err_resp is not None:
        return err_resp
    try:
        decoded_base = _b64u_decode(base_b64).decode("utf-8")
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid base URL token")
    parsed_base = urlparse(decoded_base)
    if parsed_base.scheme not in ("http", "https") or not parsed_base.netloc:
        raise HTTPException(status_code=400, detail="Invalid base scheme")
    clean_base = f"{parsed_base.scheme}://{parsed_base.netloc}{parsed_base.path}"
    target_url = urljoin(clean_base, rel_path) if rel_path else clean_base
    merged_q = _merge_raw_queries(parsed_base.query, str(request.url.query or ""))
    if merged_q:
        target_url = f"{target_url}?{merged_q}"
    tk_str = (request.headers.get("x-ystream-ticket") or request.query_params.get("ticket") or "").strip()
    return await _proxy_live_url(target_url, sid, request, ticket_str=tk_str, allow_alt_fallback=False)


@app.post("/api/live/license/{channel_id}")
async def api_live_license_proxy(channel_id: str, request: Request):
    cid = unquote(channel_id)
    _, err_resp = _check_access(request, require_app=True, allow_ticket_kind="live", ticket_target=cid)
    if err_resp is not None:
        return err_resp
    ch = _find_plustv_channel(cid)
    if not ch:
        raise HTTPException(status_code=404, detail="Channel not found")
    ch_id = str(ch.get("raw_id") or ch.get("id") or cid)
    with _LIVE_LOCK:
        session = dict(LIVE_SESSIONS.get(ch_id) or {})
    lic_url = str(session.get("license_url") or ch.get("key_url") or "").strip()
    if not lic_url or not _is_safe_public_url(lic_url):
        raise HTTPException(status_code=404, detail="No license URL")
    body = await request.body()
    headers = _build_live_headers(lic_url, session, default_cookie=ch.get("cookie", ""))
    headers["Content-Type"] = request.headers.get("content-type") or "application/json"
    try:
        code, data, r_hdrs, _, _ = await asyncio.to_thread(_pool_fetch_all, lic_url, headers, 6.0, "POST", body or b"{}", 65536)
    except (TimeoutError, socket.timeout):
        raise HTTPException(status_code=504, detail="License timeout")
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"License error: {str(exc)[:100]}")
    return Response(content=data, status_code=code, media_type=r_hdrs.get("content-type") or "application/json", headers={"Cache-Control": "no-store"})


# =============================================================================
# YPLAY ROUTES (WEB + ANDROID APP — FULL RANGE/206 + 6H REVOCABLE TICKETS)
# =============================================================================
@app.get("/api/yplay/library")
async def yplay_library(request: Request):
    rec, err_resp = _check_access(request)
    if err_resp is not None:
        return err_resp
    did = str(rec["device_id"])
    tok_h = str(rec.get("token_hash") or "")
    dev_prog = PROGRESS_MEM.get(did, {})
    dev_prog = dev_prog if isinstance(dev_prog, dict) else {}

    items, enriched = get_library_items(), []
    latest_resume_item, latest_resume_sec, latest_resume_ts = None, 0, 0
    for idx, x in enumerate(items):
        row = dict(x)
        item_id = str(row.get("id") or "")
        stype, f_size, cur_dur = row.get("source_type", "telegram"), int(row.get("file_size") or 0), int(row.get("duration") or 0)
        if ACTIVE_STREAMS_COUNT == 0 and stype == "telegram" and (not row.get("probed") or (f_size > 20 * 1024 * 1024 and cur_dur < 30)):
            trigger_prewarm(row)
        row["index"], row["number"], row["source_type"] = idx, idx + 1, stype
        row["ingest_state"], row["ingest_progress"] = str(row.get("ingest_state") or ""), int(row.get("ingest_progress") or 0)
        row["subtitles"] = []
        row["external_subs"] = [
            {"id": s["id"], "label": s.get("label") or "English"}
            for s in (row.get("external_subs") or [])
            if isinstance(s, dict) and s.get("id") and s.get("file")
        ]
        row["quality"] = detect_quality(row.get("title", ""), int(row.get("width") or 0), int(row.get("height") or 0))
        row["ticket"] = issue_stream_ticket("yplay", did, tok_h, item_id, YPLAY_TICKET_TTL_SEC) if tok_h else ""
        row.pop("source_url", None)

        item_prog = dev_prog.get(item_id, {})
        p_sec = int((item_prog.get("position_sec") if "position_sec" in item_prog else item_prog.get("position")) or 0) if isinstance(item_prog, dict) else 0
        p_ts = int(item_prog.get("updated_at") or 0) if isinstance(item_prog, dict) else 0
        row["progress_sec"] = p_sec
        if stype == "telegram" and p_sec > 15 and p_ts >= latest_resume_ts and cur_dur > 30:
            latest_resume_item, latest_resume_sec, latest_resume_ts = row, p_sec, p_ts
        enriched.append(row)

    if ACTIVE_STREAMS_COUNT == 0 and latest_resume_item is not None:
        trigger_resume_prewarm(latest_resume_item, latest_resume_sec)
    return Response(
        content=json.dumps({"maintenance": SYSTEM_STOPPED, "stopped": SYSTEM_STOPPED, "count": len(enriched), "items": enriched, "server_utc_ms": utc_ms()}),
        media_type="application/json",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate", "CDN-Cache-Control": "no-store"},
    )


@app.post("/api/yplay/report_expired/{item_ref}")
async def api_yplay_report_expired(item_ref: str, request: Request):
    _, err_resp = _check_access(request)
    if err_resp is not None:
        return err_resp
    _, item = find_yplay_item(item_ref)
    if not item:
        return {"ok": True, "expired": True}
    if item.get("source_type") != "http":
        return {"ok": False, "expired": False}
    if not await asyncio.to_thread(check_http_link_alive_sync, str(item.get("source_url") or "")):
        await kickout_expired_yplay_item(str(item["id"]), notify=True)
        return {"ok": True, "expired": True}
    return {"ok": True, "expired": False}


@app.post("/api/yplay/progress")
async def yplay_save_progress(request: Request):
    rec, err_resp = _check_access(request)
    if err_resp is not None:
        return err_resp
    try:
        raw_body = await request.body()
        body = json.loads(raw_body.decode("utf-8")) if raw_body else {}
        body = body if isinstance(body, dict) else {}
    except Exception:
        body = {}
    did = str(rec["device_id"])
    item_id = str(body.get("yplay_id") or body.get("id") or "")
    if not item_id:
        return {"ok": False}
    _, item = find_yplay_item(item_id)
    if not item:
        return {"ok": False}

    raw_pos = body.get("position_sec") if "position_sec" in body else body.get("position")
    pos = max(0, int(float(raw_pos or 0)))
    dur = max(0, int(float(body.get("duration_sec") or item.get("duration") or 0)))
    client_updated_ms = int(float(body.get("updated_at") or utc_ms()))
    explicit_seek = bool(body.get("explicit_seek", False))
    completed = bool(body.get("completed", False)) or (dur >= 30 and pos >= int(dur * 0.95))

    dev_map = PROGRESS_MEM.setdefault(did, {})
    prev_rec = dev_map.get(item_id, {}) if isinstance(dev_map.get(item_id), dict) else {}
    prev_pos = int((prev_rec.get("position_sec") if "position_sec" in prev_rec else prev_rec.get("position")) or 0)
    prev_ts = int(prev_rec.get("updated_at") or 0)

    # Ignore stale heartbeats (normalize seconds vs ms)
    prev_ms = prev_ts * 1000 if 0 < prev_ts < 10_000_000_000 else prev_ts
    if not explicit_seek and not completed and prev_ms > 0 and client_updated_ms < prev_ms - 500:
        return {"ok": True, "ignored_stale": True}

    now_s = int(time.time())
    force_disk = False
    if completed:
        dev_map[item_id] = {"position_sec": 0, "duration_sec": dur, "completed": True, "updated_at": now_s}
        force_disk = True
    elif explicit_seek:
        dev_map[item_id] = {"position_sec": pos, "duration_sec": dur, "completed": False, "updated_at": now_s}
        force_disk = True
    else:
        # Ignore accidental 0s emits before initial resume seek finishes
        if pos == 0 and prev_pos > 10:
            return {"ok": True, "ignored_zero": True}
        if prev_pos > 120 and pos < int(prev_pos * 0.5):
            return {"ok": True, "ignored_regression": True}
        dev_map[item_id] = {"position_sec": pos, "duration_sec": dur, "completed": False, "updated_at": now_s}

    asyncio.create_task(asyncio.to_thread(flush_progress_to_disk, force_disk))
    return {"ok": True}


@app.get("/api/yplay/extsub/{item_ref}/{sub_id}.vtt")
async def yplay_ext_sub(item_ref: str, sub_id: str, request: Request):
    _, item = find_yplay_item(item_ref)
    target_id = str(item["id"]) if item else item_ref
    _, err_resp = _check_access(request, allow_ticket_kind="yplay", ticket_target=target_id)
    if err_resp is not None:
        return err_resp
    if not item:
        raise HTTPException(status_code=404, detail="Movie not found")
    sub = next((s for s in (item.get("external_subs") or []) if isinstance(s, dict) and str(s.get("id")) == str(sub_id)), None)
    if not sub:
        raise HTTPException(status_code=404, detail="Subtitle not found")
    p = safe_sub_file_path(str(sub.get("file") or ""))
    if not p or not p.exists():
        raise HTTPException(status_code=404, detail="Subtitle file missing")
    content = await asyncio.to_thread(p.read_text, "utf-8", "ignore")
    return Response(
        content=content,
        media_type="text/vtt; charset=utf-8",
        headers={"Cache-Control": "private, max-age=3600", "X-Content-Type-Options": "nosniff"},
    )


@app.api_route("/api/yplay/stream/{item_ref}", methods=["GET", "HEAD"])
async def yplay_stream(item_ref: str, request: Request):
    _, item = find_yplay_item(item_ref)
    target_id = str(item["id"]) if item else item_ref
    _, err_resp = _check_access(request, allow_ticket_kind="yplay", ticket_target=target_id, allow_internal=True)
    if err_resp is not None:
        return err_resp
    if not item:
        raise HTTPException(status_code=404, detail="Movie not found in YPlay queue")

    item_id, source_type = item["id"], item.get("source_type", "telegram")
    mime = item.get("mime_type") or "video/mp4"
    start_ver = STATE_VERSION

    # 1. Direct HTTP/HTTPS Proxy (SSRF-safe pinned pool, full Range/206, NO byte cap)
    if source_type == "http":
        src_url = str(item.get("source_url") or "")
        total_size = int(item.get("file_size") or 0)
        range_header = request.headers.get("range")
        start_byte, end_byte = 0, (total_size - 1 if total_size > 0 else -1)
        if range_header and "=" in range_header:
            try:
                s_part, e_part = range_header.strip().split("=", 1)[1].split("-", 1)
                if s_part:
                    start_byte = max(0, int(s_part))
                if e_part and total_size > 0:
                    end_byte = min(total_size - 1, int(e_part))
            except Exception:
                return Response(status_code=416, headers={"Content-Range": f"bytes */{total_size}" if total_size > 0 else "bytes */*"})
        if total_size > 0 and (start_byte > end_byte or start_byte >= total_size):
            return Response(status_code=416, headers={"Content-Range": f"bytes */{total_size}"})

        headers = {"Accept-Ranges": "bytes", "Content-Type": mime, "Cache-Control": "private, no-store", "CDN-Cache-Control": "no-store"}
        status_code = 200
        if total_size > 0 and end_byte >= start_byte:
            headers["Content-Length"] = str(end_byte - start_byte + 1)
            if range_header:
                headers["Content-Range"] = f"bytes {start_byte}-{end_byte}/{total_size}"
                status_code = 206

        if request.method == "HEAD":
            if not await asyncio.to_thread(check_http_link_alive_sync, src_url):
                asyncio.create_task(kickout_expired_yplay_item(item_id, notify=True))
                raise HTTPException(status_code=410, detail="Direct link expired")
            return Response(status_code=status_code, headers=headers)

        async def http_proxy_gen():
            global ACTIVE_STREAMS_COUNT
            ACTIVE_STREAMS_COUNT += 1
            ACTIVE_ITEM_IDS[item_id] = ACTIVE_ITEM_IDS.get(item_id, 0) + 1
            pos, stop_ev = start_byte, threading.Event()
            q: asyncio.Queue[Optional[bytes]] = asyncio.Queue(maxsize=HTTP_QUEUE_MAX)
            loop = asyncio.get_running_loop()
            opened_ref = {"resp": None, "conn": None, "key": None, "expired": False}

            try:
                while total_size > 0 and pos <= end_byte:
                    if SYSTEM_STOPPED or STATE_VERSION != start_ver:
                        return
                    b_idx = pos // CHUNK_SIZE
                    hit = MEM_BLOCK_CACHE.get((item_id, b_idx))
                    if hit is None:
                        break
                    MEM_BLOCK_CACHE.move_to_end((item_id, b_idx))
                    b_off = pos % CHUNK_SIZE
                    if b_off >= len(hit):
                        break
                    take = min(len(hit) - b_off, end_byte - pos + 1)
                    yield hit[b_off : b_off + take]
                    pos += take

                if total_size > 0 and pos > end_byte:
                    return

                req_headers = {
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
                    "Accept": "*/*",
                    "Connection": "close",
                }
                if pos > 0 or end_byte >= 0:
                    req_headers["Range"] = f"bytes={pos}-{end_byte if end_byte >= 0 else ''}"

                def _pump():
                    eof_ok = False
                    try:
                        resp, conn, key, _, _ = _pool_request_open(src_url, req_headers, timeout=20.0, method="GET", max_redirects=4)
                        opened_ref["resp"], opened_ref["conn"], opened_ref["key"] = resp, conn, key
                        register_proxy_resp(resp)
                        code = int(resp.status)
                        ctype = str(resp.getheader("Content-Type") or "").lower()
                        if code in EXPIRED_HTTP_CODES or "text/html" in ctype or "application/json" in ctype:
                            opened_ref["expired"] = True
                            return
                        while not stop_ev.is_set() and not SYSTEM_STOPPED and STATE_VERSION == start_ver:
                            chunk = resp.read(HTTP_READ_SIZE)
                            if not chunk:
                                eof_ok = True
                                break
                            fut = asyncio.run_coroutine_threadsafe(q.put(chunk), loop)
                            while not fut.done():
                                if stop_ev.is_set() or SYSTEM_STOPPED:
                                    return
                                try:
                                    fut.result(timeout=0.4)
                                    break
                                except Exception:
                                    if stop_ev.is_set() or SYSTEM_STOPPED:
                                        return
                    except Exception:
                        pass
                    finally:
                        r = opened_ref["resp"]
                        if r is not None:
                            unregister_proxy_resp(r)
                            _pool_release(opened_ref["key"], opened_ref["conn"], r, eof_ok and not stop_ev.is_set())
                            opened_ref["resp"] = None
                        try:
                            asyncio.run_coroutine_threadsafe(q.put(None), loop).result(timeout=1.5)
                        except Exception:
                            pass

                asyncio.create_task(asyncio.to_thread(_pump))
                blk_idx, blk_buf = pos // CHUNK_SIZE, (bytearray() if (pos % CHUNK_SIZE) == 0 else None)
                while True:
                    if SYSTEM_STOPPED or STATE_VERSION != start_ver or await request.is_disconnected():
                        break
                    try:
                        blk = await asyncio.wait_for(q.get(), timeout=0.25)
                    except asyncio.TimeoutError:
                        continue
                    if blk is None:
                        break
                    yield blk
                    if blk_buf is not None:
                        if not blk_buf and len(blk) == CHUNK_SIZE:
                            put_cached_block(item_id, blk_idx, blk, write_disk=False)
                            blk_idx += 1
                        else:
                            blk_buf.extend(blk)
                            while len(blk_buf) >= CHUNK_SIZE:
                                put_cached_block(item_id, blk_idx, bytes(blk_buf[:CHUNK_SIZE]), write_disk=False)
                                del blk_buf[:CHUNK_SIZE]
                                blk_idx += 1

                if opened_ref["expired"]:
                    asyncio.create_task(kickout_expired_yplay_item(item_id, notify=True))
            finally:
                stop_ev.set()
                r = opened_ref["resp"]
                if r is not None:
                    try:
                        r.close()
                    except Exception:
                        pass
                ACTIVE_STREAMS_COUNT = max(0, ACTIVE_STREAMS_COUNT - 1)
                cnt = ACTIVE_ITEM_IDS.get(item_id, 1) - 1
                if cnt <= 0:
                    ACTIVE_ITEM_IDS.pop(item_id, None)
                else:
                    ACTIVE_ITEM_IDS[item_id] = cnt

        return StreamingResponse(http_proxy_gen(), status_code=status_code, headers=headers, media_type=mime)

    # 2. Telegram Media Stream (Full Range/206 + RAM/SSD LRU cache)
    msg = await get_tg_message(item)
    media = msg.video or msg.document or msg.animation
    total_size = int(getattr(media, "file_size", 0) or item.get("file_size") or 0)
    mime = item.get("mime_type") or getattr(media, "mime_type", None) or "video/mp4"
    if total_size <= 0:
        raise HTTPException(status_code=500, detail="Unknown media size")

    range_header = request.headers.get("range")
    start_byte, end_byte = 0, total_size - 1
    if range_header and "=" in range_header:
        try:
            s_part, e_part = range_header.strip().split("=", 1)[1].split("-", 1)
            if s_part:
                start_byte = max(0, int(s_part))
            if e_part:
                end_byte = min(total_size - 1, int(e_part))
        except Exception:
            return Response(status_code=416, headers={"Content-Range": f"bytes */{total_size}"})
    if start_byte > end_byte or start_byte >= total_size:
        return Response(status_code=416, headers={"Content-Range": f"bytes */{total_size}"})

    headers = {
        "Accept-Ranges": "bytes",
        "Content-Type": mime,
        "Cache-Control": "private, no-store",
        "CDN-Cache-Control": "no-store",
        "Content-Length": str(end_byte - start_byte + 1),
    }
    status_code = 200
    if range_header:
        headers["Content-Range"] = f"bytes {start_byte}-{end_byte}/{total_size}"
        status_code = 206
    if request.method == "HEAD":
        return Response(status_code=status_code, headers=headers)

    total_blocks = (total_size + CHUNK_SIZE - 1) // CHUNK_SIZE

    async def continuous_gen():
        global ACTIVE_STREAMS_COUNT
        ACTIVE_STREAMS_COUNT += 1
        ACTIVE_ITEM_IDS[item_id] = ACTIVE_ITEM_IDS.get(item_id, 0) + 1
        pos, retries, bytes_pulled = start_byte, 0, 0
        t_start = time.monotonic()
        last_msg: Optional[Message] = None
        LAST_DIAG["item_id"] = item_id
        try:
            while pos <= end_byte:
                if SYSTEM_STOPPED or STATE_VERSION != start_ver or await request.is_disconnected():
                    break
                b_idx = pos // CHUNK_SIZE
                expected_len = min(CHUNK_SIZE, total_size - b_idx * CHUNK_SIZE)
                cached_raw = await get_cached_block(item_id, b_idx, expected_len)
                if cached_raw is not None:
                    b_off = pos % CHUNK_SIZE
                    if b_off < len(cached_raw):
                        take = min(len(cached_raw) - b_off, end_byte - pos + 1)
                        yield cached_raw[b_off : b_off + take]
                        pos += take
                        retries = 0
                        continue

                stream_block, cursor, buf, progressed = b_idx, b_idx * CHUNK_SIZE, bytearray(), False
                try:
                    refresh_msg = await get_tg_message(item, force_refresh=(retries > 0), failed_msg=last_msg)
                    last_msg = refresh_msg
                    async for chunk in tg_client.stream_media(refresh_msg, offset=b_idx):
                        if SYSTEM_STOPPED or STATE_VERSION != start_ver or await request.is_disconnected():
                            return
                        chunk_len = len(chunk)
                        if chunk_len == 0:
                            continue
                        bytes_pulled += chunk_len
                        chunk_end = cursor + chunk_len
                        if pos < chunk_end and pos <= end_byte:
                            s_off = max(0, pos - cursor)
                            e_off = min(chunk_len, end_byte - cursor + 1)
                            if e_off > s_off:
                                yield chunk[s_off:e_off]
                                pos += (e_off - s_off)
                                progressed, retries = True, 0
                        cursor = chunk_end

                        if not buf and chunk_len == CHUNK_SIZE:
                            put_cached_block(item_id, stream_block, chunk, write_disk=True)
                            stream_block += 1
                        else:
                            buf.extend(chunk)
                            while len(buf) >= CHUNK_SIZE:
                                put_cached_block(item_id, stream_block, bytes(buf[:CHUNK_SIZE]), write_disk=True)
                                del buf[:CHUNK_SIZE]
                                stream_block += 1

                        if pos > end_byte:
                            if buf and stream_block == total_blocks - 1 and len(buf) == (total_size - stream_block * CHUNK_SIZE):
                                put_cached_block(item_id, stream_block, bytes(buf), write_disk=True)
                            return
                        if not buf and (item_id, stream_block) in MEM_BLOCK_CACHE and pos >= stream_block * CHUNK_SIZE:
                            break
                    if buf and stream_block == total_blocks - 1 and len(buf) == (total_size - stream_block * CHUNK_SIZE):
                        put_cached_block(item_id, stream_block, bytes(buf), write_disk=True)
                except Exception as exc:
                    msg_cache.pop(item_id, None)
                    LAST_DIAG["last_error"] = str(exc)[:160]
                    LAST_DIAG["updated_at"] = int(time.time())
                    retries += 1
                    if retries > 5:
                        break
                    await asyncio.sleep(min(1.5, 0.25 * retries))
                    continue

                if not progressed and pos <= end_byte:
                    retries += 1
                    if retries > 4:
                        break
                    await asyncio.sleep(0.25)
        finally:
            elapsed = max(0.05, time.monotonic() - t_start)
            if bytes_pulled > 0:
                LAST_DIAG["avg_mbps"] = round((bytes_pulled * 8) / (elapsed * 1_000_000), 2)
                LAST_DIAG["updated_at"] = int(time.time())
            ACTIVE_STREAMS_COUNT = max(0, ACTIVE_STREAMS_COUNT - 1)
            cnt = ACTIVE_ITEM_IDS.get(item_id, 1) - 1
            if cnt <= 0:
                ACTIVE_ITEM_IDS.pop(item_id, None)
            else:
                ACTIVE_ITEM_IDS[item_id] = cnt
            if ACTIVE_STREAMS_COUNT == 0:
                asyncio.create_task(asyncio.to_thread(prune_cache_sync, False))

    return StreamingResponse(continuous_gen(), status_code=status_code, headers=headers, media_type=mime)


@app.api_route("/api/yplay/play/{item_ref}", methods=["GET", "HEAD"])
async def yplay_play_stream(item_ref: str, request: Request, t: float = 0.0, q: str = "orig", a: int = 0, safe_audio: int = 0):
    _, item = find_yplay_item(item_ref)
    target_id = str(item["id"]) if item else item_ref
    rec, err_resp = _check_access(request, allow_ticket_kind="yplay", ticket_target=target_id)
    if err_resp is not None:
        return err_resp
    if not item:
        raise HTTPException(status_code=404, detail="Movie not found")
    if request.method == "HEAD":
        return Response(status_code=200, headers={"Content-Type": "video/mp4", "Cache-Control": "no-store"})

    item_id = item["id"]
    seek_sec, audio_idx = max(0.0, float(t or 0.0)), max(0, int(a or 0))
    q_clean = str(q or "orig").lower()
    is_transcode = q_clean in ("720", "480", "360")
    dev_key = str(rec["device_id"])
    start_ver = STATE_VERSION

    loop_src = f"http://127.0.0.1:8000/api/yplay/stream/{quote(item_id, safe='')}?_internal={quote(INTERNAL_LOOPBACK_TOKEN, safe='')}"
    cmd = ["ffmpeg", "-nostdin", "-loglevel", "error", "-probesize", "2M", "-analyzeduration", "2000000", "-fflags", "+nobuffer+genpts"]
    if seek_sec > 0.1:
        if not is_transcode:
            cmd.append("-noaccurate_seek")
        cmd.extend(["-ss", f"{seek_sec:.2f}"])
    cmd.extend(["-thread_queue_size", "512", "-i", loop_src, "-map", "0:v:0", "-map", f"0:a:{audio_idx}?"])
    if is_transcode:
        h = int(q_clean)
        rate, buf = ("1600k", "3200k") if h == 720 else (("850k", "1700k") if h == 480 else ("480k", "960k"))
        cmd.extend([
            "-vf", f"scale=trunc(oh*a/16)*16:{h},format=yuv420p",
            "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
            "-crf", "26", "-maxrate", rate, "-bufsize", buf, "-fps_mode", "cfr", "-threads", "2",
        ])
    else:
        cmd.extend(["-c:v", "copy"])

    cmd.extend([
        "-c:a", "aac", "-ac", "2", "-b:a", "128k", "-af", "aresample=async=1000",
        "-max_muxing_queue_size", "1024", "-avoid_negative_ts", "make_zero",
        "-f", "mp4", "-movflags", "frag_keyframe+empty_moov+default_base_moof+negative_cts_offsets", "pipe:1",
    ])

    async with play_proc_lock:
        old_proc = active_play_procs.pop(dev_key, None)
        if old_proc and old_proc.returncode is None:
            try:
                old_proc.kill()
            except Exception:
                pass
        while len(active_play_procs) >= MAX_CONCURRENT_PLAY_PROCS:
            _, oldest = active_play_procs.popitem(last=False)
            if oldest and oldest.returncode is None:
                try:
                    oldest.kill()
                except Exception:
                    pass
        proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        active_play_procs[dev_key] = proc

    async def remux_gen():
        try:
            while True:
                if SYSTEM_STOPPED or STATE_VERSION != start_ver or await request.is_disconnected():
                    break
                chunk = await proc.stdout.read(FFMPEG_READ_SIZE)
                if not chunk:
                    break
                yield chunk
        finally:
            if proc.returncode is None:
                try:
                    proc.kill()
                except Exception:
                    pass
            async with play_proc_lock:
                if active_play_procs.get(dev_key) is proc:
                    active_play_procs.pop(dev_key, None)

    return StreamingResponse(remux_gen(), status_code=200, media_type="video/mp4", headers={"Cache-Control": "no-store"})
