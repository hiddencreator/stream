import asyncio
import base64
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, as_completed
import gzip
import hashlib
import html
import http.client
import inspect
import ipaddress
import json
import os
import re
import shutil
import socket
import ssl
import struct
import subprocess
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
from pyrogram.errors import MessageNotModified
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

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
API_ID = int(os.getenv("TELEGRAM_API_ID", "6"))
API_HASH = os.getenv("TELEGRAM_API_HASH", "eb06d4abfb49dc3eeb1aeb98ae0f581e")
ENV_OWNER_ID = int(os.getenv("TELEGRAM_OWNER_ID", "0") or 0)

if not BOT_TOKEN:
    raise RuntimeError("TELEGRAM_BOT_TOKEN missing")

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
CACHE_DIR = Path("/tmp/yplay_chunks")
INGEST_DIR = Path("/tmp/yplay_ingest")
SUB_STORE_DIR = DATA_DIR / "subs"
LIBRARY_FILE = DATA_DIR / "yplay_library.json"
PLUSTV_CACHE_FILE = DATA_DIR / "plustv_cache.json"
DEVICES_FILE = DATA_DIR / "devices.json"
PROGRESS_FILE = DATA_DIR / "device_progress.json"
DIALOG_STATE_FILE = DATA_DIR / "dialog_state.json"
OWNER_FILE = DATA_DIR / "owner.json"
STATE_FILE = DATA_DIR / "system_state.json"
SESSION_FILE = DATA_DIR / "ystream_bot"

# =============================================================================
# +PLUSTV AUTO-SYNC, KEEP-ALIVE POOL & HYBRID RESOLVER CONFIGURATION
# =============================================================================
PLUSTV_API_URL = os.getenv(
    "PLUSTV_API_URL", "https://api.npoint.io/3564a6de494bfc2d5d00"
).strip()
PLUSTV_JIO_APIS = (
    "https://plustvapi.streamxyess.workers.dev/?id=",
    "https://geolive.streamxlive.workers.dev/?id=",
)
PLUSTV_CHIP_ORDER = (
    "Sports",
    "Entertainment",
    "Movies",
    "News",
    "Music",
    "Kids",
    "Regional",
    "SONY LIV | STREAMX",
    "SUNNXT | STREAMX",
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

PLUSTV_CACHE_TTL = 1800          # Auto-refresh channel list every 30 min
PLUSTV_RESOLVE_CACHE_TTL = 240   # Cache fresh Jio resolve ~4 min (token lasts ~6 min)
PLUSTV_JIO_RACE_TIMEOUT = 4.5    # Parallel timeout across Jio worker APIs
LIVE_REFRESH_JIO_SEC = 300       # Refresh Jio token/cookie ~5 min
LIVE_REFRESH_OTHER_SEC = 4500    # Refresh non-Jio redirect token ~75 min
LIVE_PROXY_CHUNK_SIZE = 65536    # 64 KiB segment streaming chunk
LIVE_PROXY_QUEUE_MAX = 48        # ~3 MiB bounded proxy queue
LIVE_MANIFEST_MAX_BYTES = 4 * 1024 * 1024
LIVE_POOL_MAX_PER_ORIGIN = 8
LIVE_POOL_IDLE_TTL = 25.0


def detect_mem_cache_blocks() -> int:
    """Restore generous hot RAM LRU cache sized safely from VM RAM."""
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
CHUNK_SIZE = 1024 * 1024          # 1 MiB block
HTTP_READ_SIZE = 131072           # 128 KiB batch read
HTTP_QUEUE_MAX = 32               # ~4 MiB HTTP proxy buffer
FFMPEG_READ_SIZE = 65536          # 64 KiB pipe read
MAX_CACHE_BYTES = int(1.5 * 1024 * 1024 * 1024)  # 1.5 GB SSD cache cap
MIN_FREE_DISK_BYTES = 400 * 1024 * 1024          # Keep >= 400 MB free on disk
MAX_MEM_BLOCKS = detect_mem_cache_blocks()
MAX_CONCURRENT_TRANSMISSIONS = 6
MAX_TG_STORE_BYTES = 2000 * 1024 * 1024
MAX_EXT_SUB_BYTES = 15 * 1024 * 1024
MAX_CONCURRENT_PLAY_PROCS = 3
DEVICE_ONLINE_TTL = 25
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

for d in (DATA_DIR, CACHE_DIR, INGEST_DIR, SUB_STORE_DIR):
    d.mkdir(parents=True, exist_ok=True)

app = FastAPI(title="YStream Server")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["*"],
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

_JSON_LOCK = threading.Lock()
_LIVE_LOCK = threading.Lock()
_DISK_WRITE_POOL = ThreadPoolExecutor(max_workers=1)
_LIVE_API_POOL = ThreadPoolExecutor(max_workers=10)
_SSL_CTX = ssl.create_default_context()
active_play_procs: OrderedDict[str, asyncio.subprocess.Process] = OrderedDict()
play_proc_lock = asyncio.Lock()
prewarm_sem = asyncio.Semaphore(1)
ingest_sem = asyncio.Semaphore(1)
msg_refresh_lock = asyncio.Lock()
live_sync_lock = asyncio.Lock()
msg_cache: dict[str, Message] = {}
MEM_BLOCK_CACHE: OrderedDict[tuple[str, int], bytes] = OrderedDict()
prewarm_tasks: dict[str, asyncio.Task] = {}
ingest_jobs: dict[str, dict] = {}
state_subscribers: set[asyncio.Queue] = set()
bulk_upload_buffers: dict[int, dict] = {}

# Live TV (+PlusTV) in-memory state
PLUSTV_CHANNELS: list[dict] = []
PLUSTV_META: dict = {
    "last_sync": 0.0,
    "source": "none",   # "api" | "cache" | "none"
    "last_error": "",
    "sig": "",
}
LIVE_SESSIONS: dict[str, dict] = {}        # channel_id -> active header/cookie session
LIVE_RESOLVE_CACHE: dict[str, dict] = {}   # channel_id -> {"ts": float, "payload": dict}
_HOST_SAFE_CACHE: dict[str, bool] = {}

LAST_SYSTEM_UPDATE: float = time.time()
LAST_CACHE_PRUNE: float = 0.0
LAST_DISK_CHECK: float = 0.0
DISK_FREE_LOW: bool = False
LAST_PROGRESS_FLUSH: float = time.time()
ACTIVE_STREAMS_COUNT: int = 0
ACTIVE_ITEM_IDS: dict[str, int] = {}
LAST_KNOWN_TUNNEL: str = ""
LAST_DIAG: dict = {
    "tgcrypto": TGCRYPTO_OK,
    "max_concurrent_transmissions": _client_kwargs.get("max_concurrent_transmissions", 1),
    "item_id": "",
    "avg_mbps": 0.0,
    "last_error": "",
    "updated_at": 0,
}


def read_json(path: Path, default):
    if not path.exists():
        write_json(path, default)
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def write_json(path: Path, data):
    global LAST_SYSTEM_UPDATE
    with _JSON_LOCK:
        tmp = path.with_suffix(f".{os.getpid()}.{threading.get_ident()}.tmp")
        tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, path)
        LAST_SYSTEM_UPDATE = time.time()


def is_valid_device_record(did: str, rec) -> bool:
    if not isinstance(rec, dict):
        return False
    clean_id = re.sub(r"[^a-zA-Z0-9_-]", "", str(rec.get("device_id") or did or ""))
    return len(clean_id) >= 6 and float(rec.get("last_seen") or 0) > 0


def item_requires_remux(title: str, audio_codec: str = "") -> bool:
    low = str(title or "").lower()
    ac = str(audio_codec or "").lower()
    return bool(
        low.endswith(REMUX_NEEDED_EXTS)
        or (ac and ac not in NATIVE_AUDIO_CODECS)
        or bool(SURROUND_HINT_RE.search(low))
    )


def init_stores():
    if PLUSTV_CACHE_FILE.exists():
        try:
            cached = json.loads(PLUSTV_CACHE_FILE.read_text(encoding="utf-8"))
            if isinstance(cached, list) and cached:
                with _LIVE_LOCK:
                    PLUSTV_CHANNELS.clear()
                    PLUSTV_CHANNELS.extend([c for c in cached if isinstance(c, dict) and c.get("id")])
                    PLUSTV_META["source"] = "cache"
                    PLUSTV_META["last_sync"] = PLUSTV_CACHE_FILE.stat().st_mtime
        except Exception:
            pass

    devs = read_json(DEVICES_FILE, {})
    if not isinstance(devs, dict):
        write_json(DEVICES_FILE, {})
    else:
        clean_devs = {k: v for k, v in devs.items() if is_valid_device_record(k, v)}
        if len(clean_devs) != len(devs):
            write_json(DEVICES_FILE, clean_devs)

    lib = read_json(LIBRARY_FILE, [])
    if not isinstance(lib, list):
        write_json(LIBRARY_FILE, [])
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
            write_json(LIBRARY_FILE, clean_lib)

    if not isinstance(read_json(PROGRESS_FILE, {}), dict):
        write_json(PROGRESS_FILE, {})
    if not isinstance(read_json(DIALOG_STATE_FILE, {}), dict):
        write_json(DIALOG_STATE_FILE, {})


init_stores()
DEVICES_MEM: dict[str, dict] = {
    k: v for k, v in (read_json(DEVICES_FILE, {}) or {}).items()
    if is_valid_device_record(k, v)
}
_raw_prog = read_json(PROGRESS_FILE, {})
PROGRESS_MEM: dict[str, dict] = _raw_prog if isinstance(_raw_prog, dict) else {}
_raw_dlg = read_json(DIALOG_STATE_FILE, {})
bot_dialog_state: dict[str, dict] = {
    str(k): v for k, v in (_raw_dlg if isinstance(_raw_dlg, dict) else {}).items()
    if isinstance(v, dict)
}
LAST_DEVICES_FLUSH: float = time.time()

_raw_state = read_json(STATE_FILE, {"stopped": False})
SYSTEM_STOPPED: bool = bool(_raw_state.get("stopped", False)) if isinstance(_raw_state, dict) else False


def get_dialog_state(uid: int) -> Optional[dict]:
    st = bot_dialog_state.get(str(uid))
    return st if isinstance(st, dict) else None


def set_dialog_state(uid: int, payload: dict):
    bot_dialog_state[str(uid)] = dict(payload)
    write_json(DIALOG_STATE_FILE, bot_dialog_state)


def clear_dialog_state(uid: int):
    if bot_dialog_state.pop(str(uid), None) is not None:
        write_json(DIALOG_STATE_FILE, bot_dialog_state)


def flush_devices_to_disk(force: bool = False):
    global LAST_DEVICES_FLUSH
    now = time.time()
    if force or (now - LAST_DEVICES_FLUSH) >= 30.0:
        LAST_DEVICES_FLUSH = now
        write_json(DEVICES_FILE, {k: dict(v) for k, v in DEVICES_MEM.items()})


def flush_progress_to_disk(force: bool = False):
    global LAST_PROGRESS_FLUSH
    now = time.time()
    if force or (now - LAST_PROGRESS_FLUSH) >= 15.0:
        LAST_PROGRESS_FLUSH = now
        write_json(PROGRESS_FILE, {k: dict(v) for k, v in PROGRESS_MEM.items() if isinstance(v, dict)})


def broadcast_event(event_type: str = "state", extra: Optional[dict] = None):
    data = {"type": event_type, "stopped": SYSTEM_STOPPED, "ts": time.time()}
    if extra:
        data.update(extra)
    payload = json.dumps(data)
    for q in list(state_subscribers):
        if q.full():
            try:
                q.get_nowait()
            except Exception:
                pass
        try:
            q.put_nowait(payload)
        except Exception:
            pass


def set_system_stopped(stopped: bool):
    global SYSTEM_STOPPED, LAST_SYSTEM_UPDATE
    SYSTEM_STOPPED = bool(stopped)
    LAST_SYSTEM_UPDATE = time.time()
    broadcast_event("state")
    write_json(STATE_FILE, {"stopped": SYSTEM_STOPPED, "updated_at": int(time.time())})


def get_owner_id() -> int:
    if ENV_OWNER_ID > 0:
        return ENV_OWNER_ID
    data = read_json(OWNER_FILE, {"owner_id": 0})
    try:
        return int(data.get("owner_id") or 0) if isinstance(data, dict) else 0
    except Exception:
        return 0


def authorize_user(user: Optional[User], allow_claim: bool = True) -> bool:
    if not user or getattr(user, "is_bot", False):
        return False
    uid = int(user.id)
    owner = get_owner_id()
    if owner > 0:
        return uid == owner
    if allow_claim:
        write_json(OWNER_FILE, {"owner_id": uid, "claimed_at": int(time.time())})
        return True
    return False


async def safe_edit_message(msg: Message, text: str, reply_markup: Optional[InlineKeyboardMarkup] = None):
    try:
        await msg.edit_text(text, parse_mode=enums.ParseMode.HTML, reply_markup=reply_markup)
    except MessageNotModified:
        pass
    except Exception as exc:
        print(f"[Edit message error] {exc}")


async def notify_owner(text: str, reply_markup: Optional[InlineKeyboardMarkup] = None):
    owner = get_owner_id()
    if owner <= 0 or not tg_client.is_connected:
        return
    try:
        await tg_client.send_message(owner, text, parse_mode=enums.ParseMode.HTML, reply_markup=reply_markup)
    except Exception as exc:
        print(f"[Notify owner error] {exc}")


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
    return s if len(s) <= max_len else s[: max_len - 2].rstrip() + ".."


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


# =============================================================================
# MP4 FASTSTART CHECK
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
        cmd = [
            "ffmpeg", "-nostdin", "-loglevel", "error", "-y",
            "-i", str(src_path), "-map", "0", "-c", "copy",
            "-movflags", "+faststart", str(dst_path),
        ]
        res = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=180)
        if res.returncode == 0 and dst_path.exists() and dst_path.stat().st_size > int(src_sz * 0.9):
            os.replace(dst_path, src_path)
            return src_path
        dst_path.unlink(missing_ok=True)
    except Exception:
        pass
    return src_path


# =============================================================================
# EXTERNAL SUBTITLES (.SRT / .VTT) — Caption Label Only, Default "English"
# =============================================================================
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
    txt = re.sub(r"\{\\[^}]*\}", "", txt)
    txt = re.sub(r"</?font[^>]*>", "", txt, flags=re.IGNORECASE)
    txt = re.sub(r"</?(?!i\b|b\b|u\b)[a-zA-Z0-9]+[^>]*>", "", txt)
    return txt.strip()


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
    if text.upper().startswith("WEBVTT"):
        return True, text + "\n"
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


def attach_external_sub_to_item(item_id: str, label: str, vtt_text: str, orig_name: str) -> Optional[tuple[dict, int, dict, bool]]:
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

    entry = {
        "id": sub_uid,
        "label": label,
        "file": fname,
        "orig_name": truncate_text(orig_name, 48),
        "added_at": int(time.time()),
    }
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
    lines.append("\nSend .srt or .vtt file now.\nCaption optional (default: English).")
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

    r_media = (
        getattr(r_msg, "video", None)
        or getattr(r_msg, "document", None)
        or getattr(r_msg, "animation", None)
    ) if r_msg else None
    if not r_media and chat_id:
        try:
            fetched = await tg_client.get_messages(chat_id, r_msg_id)
            if fetched:
                r_media = (
                    getattr(fetched, "video", None)
                    or getattr(fetched, "document", None)
                    or getattr(fetched, "animation", None)
                )
        except Exception as exc:
            print(f"[Reply fetch warning] {exc}")

    if not r_media:
        return -1, None

    r_fuid = str(getattr(r_media, "file_unique_id", None) or "").strip()
    r_fname = str(getattr(r_media, "file_name", None) or "").strip()
    r_fsize = int(getattr(r_media, "file_size", None) or 0)
    r_norm = _norm_match_name(r_fname)

    if r_fuid:
        for idx, row in enumerate(items, start=1):
            if str(row.get("file_unique_id") or "") == r_fuid:
                return idx, row

    if r_norm and len(r_norm) >= 6:
        for idx, row in enumerate(items, start=1):
            if _norm_match_name(str(row.get("title") or "")) == r_norm:
                return idx, row
        r_stem = _norm_match_name(Path(r_fname).stem)
        if r_stem and len(r_stem) >= 8:
            for idx, row in enumerate(items, start=1):
                if _norm_match_name(Path(str(row.get("title") or "")).stem) == r_stem:
                    return idx, row

    if r_fsize > 10 * 1024 * 1024:
        matches = [(idx, row) for idx, row in enumerate(items, start=1) if int(row.get("file_size") or 0) == r_fsize]
        if len(matches) == 1:
            return matches[0]
    return -1, None


async def process_subtitle_upload(msg: Message, target_item: dict, pos_num: int):
    doc = msg.document
    if not doc:
        return
    if int(doc.file_size or 0) > MAX_EXT_SUB_BYTES:
        await msg.reply_text("Subtitle file too large (max 15 MB).")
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
    res = await asyncio.to_thread(
        attach_external_sub_to_item,
        str(target_item["id"]),
        label,
        vtt_text,
        str(doc.file_name or f"{label}.srt"),
    )
    if not res:
        await msg.reply_text("Movie no longer exists in YPlay.")
        return

    updated_row, idx_num, _, replaced = res
    await msg.reply_text(
        f"✅ Subtitle {'updated' if replaced else 'added'}\n#{idx_num} {truncate_text(updated_row.get('title') or 'Movie', 38)}\nLanguage: {label}"
    )


# =============================================================================
# DEVICE DETECTION & IN-MEMORY TRACKING
# =============================================================================
def classify_device_type(device_id: str, user_agent: str, native_model: str = "") -> str:
    did, ua = str(device_id or "").lower(), str(user_agent or "").lower()
    if did.startswith("tv_") or native_model or any(
        x in ua for x in ("smart-tv", "smarttv", "googletv", "android tv", "tizen", "webos", "bravia", "mitv", "aft")
    ):
        return "Android TV / Smart TV"
    if did.startswith("mob_") or any(x in ua for x in ("mobile", "iphone", "ipad", "android")):
        return "Mobile Phone / Tablet"
    return "Desktop / Web Browser"


def detect_device_name(user_agent: str, client_model: str = "", platform: str = "", device_id: str = "") -> str:
    cm = re.sub(r"\s+", " ", str(client_model or "")).strip()
    if cm and cm.upper() != "K" and cm.lower() not in ("unknown", "android", "generic", "sdk", "device"):
        low_cm = cm.lower()
        if "mitv" in low_cm or "mibox" in low_cm:
            return truncate_text(f"Xiaomi TV ({cm})", 28)
        if re.match(r"^(21|22|23|24|25)\d{4,}", cm) or "redmi" in low_cm or "poco" in low_cm:
            return truncate_text(f"Xiaomi/Redmi ({cm})", 28)
        if cm.upper().startswith("SM-"):
            return truncate_text(f"Samsung ({cm})", 28)
        if cm.upper().startswith(("RMX", "CPH", "V2", "LE2", "NE2")):
            return truncate_text(f"Android ({cm})", 28)
        return truncate_text(cm, 28)
    ua = str(user_agent or "")
    m = re.search(r";\s*([^;()]+?)\s+Build/", ua)
    if m:
        raw_model = m.group(1).strip()
        if raw_model.upper() != "K" and raw_model.lower() not in ("android", "unknown"):
            low_m = raw_model.lower()
            if "mitv" in low_m or "mibox" in low_m or "xiaomi" in low_m:
                return truncate_text(f"Xiaomi TV ({raw_model})", 28)
            if "bravia" in low_m:
                return truncate_text(f"Sony TV ({raw_model})", 28)
            if "aft" in low_m:
                return truncate_text(f"Fire TV ({raw_model})", 28)
            if "shield" in low_m:
                return "NVIDIA Shield TV"
            return truncate_text(raw_model, 28)
    low_ua = ua.lower()
    browser = (
        "Edge" if "edg/" in low_ua else (
            "Opera" if ("opr/" in low_ua or "opera" in low_ua) else (
                "Firefox" if "firefox/" in low_ua else (
                    "Chrome" if ("chrome/" in low_ua or "crios/" in low_ua) else (
                        "Safari" if "safari/" in low_ua else ""
                    )
                )
            )
        )
    )
    if str(device_id).startswith("tv_"):
        return "Android TV App"
    if "tizen" in low_ua or "samsung" in low_ua:
        return "Samsung Smart TV"
    if "webos" in low_ua or "lg netcast" in low_ua:
        return "LG webOS TV"
    if "android tv" in low_ua or "googletv" in low_ua or "aft" in low_ua:
        return "Android TV"
    if "iphone" in low_ua:
        return f"Apple iPhone ({browser})" if browser else "Apple iPhone"
    if "ipad" in low_ua:
        return f"Apple iPad ({browser})" if browser else "Apple iPad"
    if "android" in low_ua:
        return f"Android Phone ({browser})" if browser else "Android Phone"
    if "windows" in low_ua:
        return f"Windows PC ({browser})" if browser else "Windows PC"
    if "macintosh" in low_ua or "mac os" in low_ua:
        return f"MacBook / Mac ({browser})" if browser else "MacBook / Mac"
    if "linux" in low_ua:
        return f"Linux PC ({browser})" if browser else "Linux Browser"
    plat = str(platform or "").strip()
    return truncate_text(f"{plat} ({browser})" if browser else plat, 28) if plat else "Smart TV / Web"


def record_device_activity(
    device_id: str,
    user_agent: str = "",
    client_model: str = "",
    platform: str = "",
    activity: Optional[str] = None,
    playing: Optional[str] = None,
    media_num: Optional[int] = None,
) -> tuple[Optional[dict], bool]:
    clean_id = re.sub(r"[^a-zA-Z0-9_-]", "", str(device_id or ""))[:64]
    if len(clean_id) < 6:
        return None, False
    now, rec = time.time(), DEVICES_MEM.get(clean_id)
    ua_clean = str(user_agent or "").strip()
    model_clean = str(client_model or "").strip()
    plat_clean = str(platform or "").strip()
    num_clean = max(0, int(media_num or 0)) if media_num is not None else 0
    state_changed = False
    if not isinstance(rec, dict):
        rec = {
            "device_id": clean_id,
            "name": detect_device_name(ua_clean, model_clean, plat_clean, clean_id),
            "device_type": classify_device_type(clean_id, ua_clean, model_clean),
            "user_agent": ua_clean[:240],
            "client_model": model_clean[:60],
            "created_at": int(now),
            "last_seen": now,
            "explicit_offline": False,
            "activity": activity if activity in ("live", "yplay", "idle") else "idle",
            "media_num": num_clean,
            "playing": truncate_text(playing, 64) if playing else "",
        }
        DEVICES_MEM[clean_id] = rec
        state_changed = True
    else:
        if ua_clean:
            rec["user_agent"] = ua_clean[:240]
        if model_clean and model_clean.upper() != "K":
            rec["client_model"] = model_clean[:60]
        cur_name = str(rec.get("name") or "")
        if (
            (model_clean and model_clean.upper() != "K")
            or cur_name in (
                "Device", "K", "Smart TV / Web", "Android Phone",
                "Android Phone (Chrome)", "Android TV", "Windows PC", "Windows PC (Chrome)"
            )
            or not cur_name
        ):
            better = detect_device_name(rec.get("user_agent", ua_clean), rec.get("client_model", model_clean), plat_clean, clean_id)
            if better and better != cur_name:
                rec["name"] = better
                state_changed = True
        if not rec.get("device_type"):
            rec["device_type"] = classify_device_type(clean_id, rec.get("user_agent", ua_clean), rec.get("client_model", model_clean))
        if rec.get("explicit_offline"):
            rec["explicit_offline"] = False
            state_changed = True
        rec["last_seen"] = now
        if activity in ("live", "yplay", "idle") and rec.get("activity") != activity:
            rec["activity"] = activity
            state_changed = True
        if media_num is not None and num_clean > 0 and rec.get("media_num") != num_clean:
            rec["media_num"] = num_clean
            state_changed = True
        if playing is not None and str(playing).strip():
            new_play = truncate_text(str(playing), 64)
            if rec.get("playing") != new_play:
                rec["playing"] = new_play
                state_changed = True
    return rec, state_changed


def mark_device_offline_now(device_id: str) -> bool:
    clean_id = re.sub(r"[^a-zA-Z0-9_-]", "", str(device_id or ""))[:64]
    rec = DEVICES_MEM.get(clean_id) if len(clean_id) >= 6 else None
    if not isinstance(rec, dict):
        return False
    rec["explicit_offline"], rec["last_seen"] = True, time.time()
    flush_devices_to_disk(force=True)
    return True


def get_devices_ordered() -> list[dict]:
    items = [dict(v) for k, v in DEVICES_MEM.items() if is_valid_device_record(k, v)]
    items.sort(key=lambda d: int(d.get("created_at") or 0))
    now = time.time()
    for idx, d in enumerate(items, start=1):
        d["num"] = idx
        if not d.get("name") or str(d.get("name")).strip() in ("Device", "K"):
            d["name"] = detect_device_name(d.get("user_agent", ""), d.get("client_model", ""), "", d.get("device_id", ""))
        d["is_online"] = (not bool(d.get("explicit_offline", False))) and ((now - float(d.get("last_seen") or 0)) <= DEVICE_ONLINE_TTL)
    return items


def count_online_devices() -> int:
    now = time.time()
    return sum(
        1 for k, d in DEVICES_MEM.items()
        if is_valid_device_record(k, d)
        and not d.get("explicit_offline", False)
        and (now - float(d.get("last_seen") or 0)) <= DEVICE_ONLINE_TTL
    )


def build_device_dashboard_text() -> tuple[str, InlineKeyboardMarkup]:
    devices = get_devices_ordered()
    lines = [
        "<b>📱 Device Management</b>",
        f"Total: <code>{len(devices)}</code>  |  Online: <code>{sum(1 for d in devices if d.get('is_online'))}</code>  |  <code>{fmt_clock_now()}</code>\n",
    ]
    if not devices:
        lines.append("<i>No devices have opened the app or website yet.</i>")
        return "\n".join(lines), InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh", callback_data="dev:refresh")]])
    rows = ["No. | Device Name     | St | Md | #", "----+-----------------+----+----+---"]
    for d in devices:
        act, m_num = d.get("activity") or "idle", int(d.get("media_num") or 0)
        rows.append(
            f"{str(d.get('num', 0)).ljust(3)} | "
            f"{truncate_text(d.get('name') or 'Smart TV / Web', 15).ljust(15)} | "
            f"{'🟢' if d.get('is_online') else '🔴'} | "
            f"{'🎬' if act == 'yplay' else ('📺' if act == 'live' else '💤')} | "
            f"{str(m_num) if m_num > 0 else '-'}"
        )
    lines.append(f"<pre>{html.escape(chr(10).join(rows))}</pre>")
    return "\n".join(lines), InlineKeyboardMarkup([
        [InlineKeyboardButton("ℹ️ Details", callback_data="dev:info_prompt"), InlineKeyboardButton("🗑 Remove", callback_data="dev:remove_prompt")],
        [InlineKeyboardButton("🔄 Refresh", callback_data="dev:refresh")],
    ])
# === PASTE PART 2 RIGHT BELOW THIS LINE ===
# =============================================================================
# +PLUSTV AUTO-SYNC, KEEP-ALIVE TLS POOL, TOLERANT JIO PARSER & SMART PROXY
# =============================================================================
def _unwrap_ip(ip_obj):
    if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.ipv4_mapped is not None:
        return ip_obj.ipv4_mapped
    return ip_obj


def _is_safe_public_url(url: str) -> bool:
    try:
        parsed = urlparse(str(url or "").strip())
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            return False
        host = parsed.hostname.lower().strip("[]")
        if host in ("localhost", "127.0.0.1", "::1", "0.0.0.0") or host.endswith((".local", ".internal")):
            return False
        cached = _HOST_SAFE_CACHE.get(host)
        if cached is not None:
            return cached
        try:
            ip_obj = _unwrap_ip(ipaddress.ip_address(host))
            safe = ip_obj.is_global
            _HOST_SAFE_CACHE[host] = safe
            return safe
        except ValueError:
            pass
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        infos = socket.getaddrinfo(host, port, proto=socket.IPPROTO_TCP)
        if not infos:
            return False
        safe = True
        for info in infos:
            addr = info[4][0].split("%", 1)[0]
            ip_obj = _unwrap_ip(ipaddress.ip_address(addr))
            if not ip_obj.is_global:
                safe = False
                break
        if len(_HOST_SAFE_CACHE) > 512:
            _HOST_SAFE_CACHE.clear()
        _HOST_SAFE_CACHE[host] = safe
        return safe
    except Exception:
        return False


def _merge_raw_queries(base_q: str, req_q: str) -> str:
    """Merge query strings verbatim so Akamai/Jio tokens (~, *, /, =) stay intact."""
    order: list[str] = []
    kv_map: dict[str, str] = {}
    for src in (base_q, req_q):
        clean_src = str(src or "").strip().lstrip("?")
        if not clean_src:
            continue
        for part in clean_src.split("&"):
            if not part:
                continue
            key = part.split("=", 1)[0]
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
    if idx < 0:
        return ""
    return s[idx:].split("&", 1)[0].split("|", 1)[0].strip()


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


class _KeepAlivePool:
    """Zero-dependency per-origin HTTP/HTTPS keep-alive connection pool."""

    def __init__(self, max_per_origin: int = LIVE_POOL_MAX_PER_ORIGIN, idle_ttl: float = LIVE_POOL_IDLE_TTL):
        self._max = max_per_origin
        self._ttl = idle_ttl
        self._lock = threading.Lock()
        self._pools: dict[tuple[str, str, int], list[tuple[http.client.HTTPConnection, float]]] = {}

    def checkout(self, key: tuple[str, str, int], timeout: float) -> tuple[http.client.HTTPConnection, bool]:
        scheme, host, port = key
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
            return http.client.HTTPSConnection(host, port, timeout=timeout, context=_SSL_CTX), False
        return http.client.HTTPConnection(host, port, timeout=timeout), False

    def checkin(self, key: tuple[str, str, int], conn: http.client.HTTPConnection):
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


def _origin_key(parsed) -> tuple[str, str, int]:
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").strip("[]")
    port = parsed.port or (443 if scheme == "https" else 80)
    return (scheme, host, port)


def _host_header_val(parsed) -> str:
    host = (parsed.hostname or "").strip("[]")
    host_fmt = f"[{host}]" if ":" in host else host
    port = parsed.port
    default_p = 443 if parsed.scheme.lower() == "https" else 80
    if port and port != default_p:
        return f"{host_fmt}:{port}"
    return host_fmt


def _pool_request_open(
    url: str,
    headers: dict[str, str],
    timeout: float = 6.0,
    method: str = "GET",
    body: Optional[bytes] = None,
    max_redirects: int = 5,
):
    cur_url = str(url or "").strip()
    cookie_str = headers.get("Cookie", "")
    req_method = method.upper()
    req_body = body

    for _ in range(max_redirects + 1):
        if not _is_safe_public_url(cur_url):
            raise ValueError("Unsafe upstream URL")
        parsed = urlparse(cur_url)
        key = _origin_key(parsed)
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

        resp = None
        conn = None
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


def _pool_release(key: tuple[str, str, int], conn: http.client.HTTPConnection, resp: http.client.HTTPResponse, clean_eof: bool):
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


def _b64u_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _b64u_decode(s: str) -> bytes:
    clean = str(s or "").strip()
    return base64.urlsafe_b64decode((clean + ("=" * (-len(clean) % 4))).encode("ascii"))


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
            if kid_h and k_h and len(kid_h) % 2 == 0 and len(k_h) % 2 == 0 and kid_h != "0000" and k_h != "0000":
                out[kid_h] = k_h
    if not out:
        kid_h, k_h = _hex_clean(key_id), _hex_clean(key)
        if kid_h and k_h and len(kid_h) % 2 == 0 and len(k_h) % 2 == 0 and kid_h != "0000" and k_h != "0000":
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
                        kid_raw = str(entry.get("kid") or "").strip()
                        k_raw = str(entry.get("k") or "").strip()
                        kid_h = _b64u_to_hex(kid_raw) if kid_raw else ""
                        k_h = _b64u_to_hex(k_raw) if k_raw else ""
                        if kid_h and k_h:
                            out[kid_h] = k_h
                    if out:
                        return out
                kid_val = str(obj.get("keyId") or obj.get("key_id") or obj.get("kid") or "").strip()
                k_val = str(obj.get("key") or obj.get("k") or "").strip()
                if kid_val and k_val:
                    return _parse_clearkey_map("", kid_val, k_val)
                # Direct {hex_kid: hex_key} mapping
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
        out: dict[str, str] = {}
        for k, v in val.items():
            kid_h, k_h = _hex_clean(k), _hex_clean(v)
            if kid_h and k_h and len(kid_h) % 2 == 0 and len(k_h) % 2 == 0:
                out[kid_h] = k_h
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
    """Android org.json.JSONObject-style tolerant parser: ignores trailing extra data."""
    txt = str(raw_text or "").lstrip("\ufeff").strip()
    if not txt:
        return []
    dec = json.JSONDecoder(strict=False)
    objs: list[dict] = []
    pos = 0
    n = len(txt)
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
            for el in val:
                if isinstance(el, dict):
                    objs.append(el)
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
            u,
            {"User-Agent": TIVIMATE_SHORT_UA, "Accept": "*/*", "Connection": "keep-alive"},
            timeout=4.0,
            max_bytes=65536,
        )
        if 200 <= status < 400:
            return _parse_key_payload_text(raw.decode("utf-8", errors="ignore"))
    except Exception:
        pass
    return {}


def _category_sort_key(cat: str) -> tuple[int, str]:
    try:
        return (PLUSTV_CHIP_ORDER.index(cat), cat.lower())
    except ValueError:
        return (len(PLUSTV_CHIP_ORDER), cat.lower())


def _normalize_plustv_list(raw_data) -> list[dict]:
    if isinstance(raw_data, list):
        channels = raw_data
    elif isinstance(raw_data, dict) and isinstance(raw_data.get("channels"), list):
        channels = raw_data["channels"]
    elif isinstance(raw_data, dict) and isinstance(raw_data.get("data"), list):
        channels = raw_data["data"]
    else:
        return []

    seen_ids: set[str] = set()
    parsed: list[dict] = []
    for idx, ch in enumerate(channels):
        if not isinstance(ch, dict):
            continue
        name = str(ch.get("name") or ch.get("channel_name") or "Unknown").strip()
        url = str(ch.get("url") or ch.get("channel_url") or ch.get("mpd_url") or "").strip()
        if not url:
            continue
        raw_id = str(ch.get("id") or ch.get("channel_id") or "").strip()
        if raw_id:
            uid = re.sub(r"[^a-zA-Z0-9_-]", "_", raw_id)
        else:
            uid = "ch_" + hashlib.sha1(f"{name}|{url}".encode("utf-8")).hexdigest()[:10]
        if uid in seen_ids:
            uid = f"{uid}_{idx}"
        seen_ids.add(uid)

        logo = str(ch.get("logo") or ch.get("channel_logo") or "").strip()
        cat = str(ch.get("cat") or ch.get("category") or ch.get("channel_genre") or "General").strip() or "General"
        key_id = str(ch.get("keyId") or ch.get("key_id") or "").strip()
        key = str(ch.get("key") or "").strip()
        all_keys = str(ch.get("all_keys") or "").strip()
        cookie = str(ch.get("cookie") or "").strip()
        key_url = str(ch.get("key_url") or ch.get("license_url") or "").strip()

        clean_u, _ = _split_pipe_url(url)
        low_u = clean_u.lower()
        has_drm = bool(
            (key_id and key and key_id.lower() != "null" and key.lower() != "null" and key_id != "0000")
            or (all_keys and all_keys.lower() != "null" and all_keys != "0000:0000")
            or key_url.lower().startswith("http")
            or key_id.lower().startswith("http")
        )
        is_mpd = (".mpd" in low_u) or ("workers.dev" in low_u) or ("/mpd/" in low_u)
        ch_type = "dash-clearkey" if (is_mpd and has_drm) else ("dash" if is_mpd else "hls")

        parsed.append({
            "id": uid,
            "raw_id": raw_id,
            "name": name,
            "logo": logo,
            "cat": cat,
            "url": url,
            "keyId": key_id,
            "key": key,
            "all_keys": all_keys,
            "cookie": cookie,
            "key_url": key_url,
            "type": ch_type,
            "has_drm": has_drm,
            "is_jio": bool(raw_id) and ("jio.com" in url.lower()),
            "short": re.sub(r"[^A-Za-z0-9]", "", name).upper()[:6] or f"CH{idx + 1}",
        })

    parsed.sort(key=lambda c: _category_sort_key(c["cat"]))
    for num, c in enumerate(parsed, start=1):
        c["num"] = num
        c["bg"] = PLUSTV_PALETTE[num % len(PLUSTV_PALETTE)]
    return parsed


def _fetch_plustv_api_sync() -> list[dict]:
    sep = "&" if "?" in PLUSTV_API_URL else "?"
    api_url = f"{PLUSTV_API_URL}{sep}v={int(time.time() * 1000)}"
    status, raw, _, _, _ = _pool_fetch_all(
        api_url,
        {
            "User-Agent": PLUSTV_UA,
            "Accept": "application/json",
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
        },
        timeout=12.0,
        max_bytes=8 * 1024 * 1024,
    )
    if status < 200 or status >= 400:
        raise RuntimeError(f"HTTP {status}")
    data = json.JSONDecoder(strict=False).raw_decode(raw.decode("utf-8", errors="ignore").lstrip("\ufeff").strip(), 0)[0]
    channels = _normalize_plustv_list(data)
    if not channels:
        raise RuntimeError("Empty channel list from PlusTV API")
    return channels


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
            channels = await asyncio.to_thread(_fetch_plustv_api_sync)
            sig = hashlib.sha1(
                json.dumps([[c["id"], c["name"], c["cat"], c["logo"], c["url"]] for c in channels], ensure_ascii=False).encode("utf-8")
            ).hexdigest()
            with _LIVE_LOCK:
                old_sig = PLUSTV_META.get("sig", "")
                PLUSTV_CHANNELS.clear()
                PLUSTV_CHANNELS.extend(channels)
                PLUSTV_META["last_sync"] = time.time()
                PLUSTV_META["source"] = "api"
                PLUSTV_META["last_error"] = ""
                PLUSTV_META["sig"] = sig
                if force:
                    LIVE_RESOLVE_CACHE.clear()
            await asyncio.to_thread(write_json, PLUSTV_CACHE_FILE, channels)
            if sig != old_sig or force:
                broadcast_event("channels")
            return True
        except Exception as exc:
            with _LIVE_LOCK:
                PLUSTV_META["last_error"] = str(exc)[:180]
            print(f"[PlusTV sync error] {exc}")
            return has_data


def get_plustv_channels_view() -> tuple[list[dict], list[str]]:
    with _LIVE_LOCK:
        raw_list = list(PLUSTV_CHANNELS)
    cats_set: list[str] = []
    seen_cats: set[str] = set()
    public_list: list[dict] = []
    for c in raw_list:
        cat = c.get("cat") or "General"
        if cat not in seen_cats:
            seen_cats.add(cat)
            cats_set.append(cat)
        public_list.append({
            "num": c["num"],
            "id": c["id"],
            "short": c.get("short") or f"CH{c['num']}",
            "bg": c.get("bg") or "#1d4ed8",
            "name": c["name"],
            "cat": cat,
            "logo": c.get("logo") or "",
            "type": c.get("type") or "hls",
            "has_drm": bool(c.get("has_drm")),
            "is_jio": bool(c.get("is_jio")),
            "status": "online",
        })
    cats_set.sort(key=_category_sort_key)
    return public_list, cats_set


def _find_plustv_channel(ref: str) -> Optional[dict]:
    ref_s = str(ref or "").strip()
    if not ref_s:
        return None
    with _LIVE_LOCK:
        for c in PLUSTV_CHANNELS:
            if c.get("id") == ref_s:
                return dict(c)
        if ref_s.isdigit():
            target_n = int(ref_s)
            for c in PLUSTV_CHANNELS:
                if int(c.get("num") or 0) == target_n:
                    return dict(c)
    return None


def _call_one_jio_api(api_base: str, raw_id: str) -> tuple[Optional[dict], bool, str]:
    api_url = f"{api_base}{quote(raw_id, safe='')}"
    host = urlparse(api_base).hostname or api_base
    try:
        status, raw, _, _, _ = _pool_fetch_all(
            api_url,
            {
                "User-Agent": JIO_UA,
                "Accept": "application/json",
                "Connection": "keep-alive",
            },
            timeout=PLUSTV_JIO_RACE_TIMEOUT,
            max_bytes=524288,
        )
        if status < 200 or status >= 400:
            return None, False, f"{host}: HTTP {status}"
        txt = raw.decode("utf-8", errors="ignore").strip()
        if not txt or txt.lower() == "null":
            return None, False, f"{host}: empty"
        candidates = _extract_json_objects(txt)
        if not candidates:
            snip = re.sub(r"\s+", " ", txt)[:60]
            return None, False, f"{host}: invalid JSON ({snip})"

        last_err = ""
        fallback_obj = None
        for raw_obj in candidates:
            obj = (
                raw_obj.get("data")
                if isinstance(raw_obj.get("data"), dict)
                and not (raw_obj.get("mpd_url") or raw_obj.get("ready_to_use_link"))
                else raw_obj
            )
            if not isinstance(obj, dict):
                continue
            st = str(obj.get("status", "success")).lower()
            if st in ("failure", "error"):
                last_err = f"{host}: {obj.get('message') or st}"
                continue
            check_mpd = str(obj.get("mpd_url") or obj.get("url") or "").strip()
            check_ready = str(obj.get("ready_to_use_link") or "").strip()
            check_ck = _normalize_cookie_val(obj.get("cookie"))
            has_url = (check_mpd and check_mpd.lower() != "null") or (check_ready and check_ready.lower() != "null")
            if not has_url:
                last_err = f"{host}: missing stream URL"
                continue
            if check_ck:
                return obj, True, ""
            if fallback_obj is None:
                fallback_obj = obj
        if fallback_obj is not None:
            return fallback_obj, False, ""
        return None, False, last_err or f"{host}: no valid stream object"
    except (TimeoutError, socket.timeout):
        return None, False, f"{host}: timeout"
    except Exception as exc:
        return None, False, f"{host}: {str(exc)[:60]}"


def _race_jio_apis_sync(raw_id: str) -> tuple[Optional[dict], list[str]]:
    """Query all Jio worker APIs concurrently; return first URL+cookie winner immediately."""
    futs = [_LIVE_API_POOL.submit(_call_one_jio_api, base, raw_id) for base in PLUSTV_JIO_APIS]
    fallback_obj = None
    errors: list[str] = []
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
    path_low = urlparse(str(url or "")).path.lower()
    if path_low.endswith(".mpd") or ".mpd" in path_low:
        return "dash"
    if path_low.endswith(".m3u8") or ".m3u8" in path_low:
        return "hls"
    return ""


def _detect_stream_type_sync(url: str, headers: dict[str, str], timeout: float = 4.0) -> tuple[str, str]:
    hint = _ext_stream_hint(url)
    if hint:
        return hint, ""
    if not _is_safe_public_url(url):
        return "unknown", "Blocked unsafe upstream URL"
    resp = None
    conn = None
    key = None
    clean_eof = False
    try:
        resp, conn, key, final_u, _ = _pool_request_open(url, headers, timeout=timeout, method="GET")
        status = int(resp.status)
        if status >= 400:
            return "unknown", f"Upstream HTTP {status}"
        f_hint = _ext_stream_hint(final_u)
        if f_hint:
            return f_hint, ""
        ctype = str(resp.getheader("Content-Type") or "").lower()
        if "dash+xml" in ctype:
            return "dash", ""
        if "mpegurl" in ctype:
            return "hls", ""
        sample_raw = resp.read(8192)
        if len(sample_raw) < 8192:
            clean_eof = True
        enc = str(resp.getheader("Content-Encoding") or "").lower()
        if "gzip" in enc or sample_raw.startswith(b"\x1f\x8b"):
            try:
                sample_raw = gzip.decompress(sample_raw)
            except Exception:
                pass
        sample = sample_raw.decode("utf-8", errors="ignore").lstrip("\ufeff").strip()
        if sample.startswith("#EXTM3U"):
            return "hls", ""
        if "<MPD" in sample or "urn:mpeg:dash" in sample:
            return "dash", ""
        low_s = sample.lower()
        if low_s.startswith("<!doctype html") or low_s.startswith("<html"):
            return "unknown", "Upstream returned HTML instead of stream"
        return "hls", ""
    except (TimeoutError, socket.timeout):
        return "unknown", "Manifest detect timeout"
    except Exception as exc:
        return "unknown", str(exc)[:100]
    finally:
        if key is not None and conn is not None and resp is not None:
            _pool_release(key, conn, resp, clean_eof)


def _resolve_plustv_channel_sync(ch: dict) -> dict:
    t0 = time.monotonic()
    ch_id = ch["id"]
    raw_id = str(ch.get("raw_id") or "").strip()
    intent_url = str(ch.get("url") or "").strip()
    working_url, pipe_meta = _split_pipe_url(intent_url)
    alt_url = ""

    low_w = working_url.lower()
    is_jio_official = ("jiotvpllive" in low_w) or ("jiotvmblive" in low_w)
    is_sunnxt = "sunnxt.com" in low_w
    is_m3u8_direct = _ext_stream_hint(working_url) == "hls"
    is_mpd_hint = (_ext_stream_hint(working_url) == "dash") or ("workers.dev" in low_w) or ("/mpd/" in low_w)
    is_jio_api = bool(raw_id) and ("jio.com" in intent_url.lower())

    active_cookie = _merge_cookie_strings(_normalize_cookie_val(ch.get("cookie")), _normalize_cookie_val(pipe_meta.get("cookie")))
    intent_kid = str(ch.get("keyId") or "").strip()
    intent_key = str(ch.get("key") or "").strip()
    all_keys = str(ch.get("all_keys") or "").strip()
    key_url = str(ch.get("key_url") or "").strip()

    if pipe_meta.get("drm_license") and not all_keys and not (intent_kid and intent_key):
        all_keys = pipe_meta["drm_license"]

    final_url = working_url
    license_url = ""
    clear_keys: dict[str, str] = {}
    jio_api_ok = False
    jio_errors: list[str] = []
    redirect_error = ""

    if is_jio_api:
        data_obj, jio_errors = _race_jio_apis_sync(raw_id)
        if data_obj:
            jio_api_ok = True
            api_ck = _normalize_cookie_val(data_obj.get("cookie"))
            if api_ck:
                active_cookie = api_ck

            raw_fresh_url = str(data_obj.get("mpd_url") or data_obj.get("url") or "").strip()
            ready_link = str(data_obj.get("ready_to_use_link") or "").strip()
            fresh_url = ""
            api_meta: dict = {}
            if raw_fresh_url and raw_fresh_url.lower() != "null":
                fresh_url, api_meta = _split_pipe_url(raw_fresh_url)
            elif ready_link and ready_link.lower() != "null":
                fresh_url, api_meta = _split_pipe_url(ready_link)

            if api_meta.get("cookie") and not api_ck:
                active_cookie = _normalize_cookie_val(api_meta["cookie"])
            for mk in ("user_agent", "referer", "origin"):
                if api_meta.get(mk) and not pipe_meta.get(mk):
                    pipe_meta[mk] = api_meta[mk]
            for dk, mk in (
                ("user_agent", "user_agent"),
                ("user-agent", "user_agent"),
                ("ua", "user_agent"),
                ("referer", "referer"),
                ("origin", "origin"),
            ):
                dv = str(data_obj.get(dk) or "").strip()
                if dv and dv.lower() != "null":
                    pipe_meta[mk] = dv

            if fresh_url and fresh_url.lower() != "null":
                final_url = fresh_url
            if not active_cookie:
                active_cookie = _extract_hdnea(final_url)

            fresh_ck_map, fresh_lic = _parse_any_clearkeys(data_obj.get("all_keys"))
            if not fresh_ck_map and not fresh_lic:
                fresh_ck_map, fresh_lic = _parse_any_clearkeys(data_obj.get("keys"))
            fresh_kid = str(data_obj.get("keyId") or data_obj.get("key_id") or "").strip()
            fresh_key = str(data_obj.get("key") or "").strip()
            if fresh_kid.lower() == "null":
                fresh_kid = ""
            if fresh_key.lower() == "null":
                fresh_key = ""
            if fresh_lic:
                license_url = fresh_lic
                clear_keys = {}
            elif fresh_ck_map:
                clear_keys = fresh_ck_map
                license_url = ""
            elif fresh_kid.lower().startswith("http"):
                license_url = fresh_kid
                clear_keys = {}
            elif fresh_kid and fresh_key:
                intent_kid, intent_key = fresh_kid, fresh_key
                clear_keys = _parse_clearkey_map("", fresh_kid, fresh_key)
            elif api_meta.get("drm_license"):
                clear_keys, lic_m = _parse_any_clearkeys(api_meta["drm_license"])
                if lic_m:
                    license_url = lic_m
            else:
                clear_keys = _parse_clearkey_map(all_keys, intent_kid, intent_key)
        else:
            final_url = working_url
            clear_keys = _parse_clearkey_map(all_keys, intent_kid, intent_key)

    elif is_sunnxt:
        has_keys = bool(
            intent_kid and intent_key
            and intent_kid.lower() != "null" and intent_key.lower() != "null"
            and intent_kid != "0000" and intent_key != "0000"
        )
        if is_m3u8_direct:
            final_url = working_url
            active_cookie = ""
            clear_keys = {}
        elif is_mpd_hint and has_keys:
            clean_base = working_url.split("?", 1)[0]
            final_url = clean_base
            if working_url != clean_base:
                alt_url = working_url
            active_cookie = ""
            clear_keys = _parse_clearkey_map(all_keys, intent_kid, intent_key)
        else:
            final_url = working_url
            active_cookie = ""

    elif is_jio_official or is_m3u8_direct or not is_mpd_hint:
        final_url = working_url
        if not is_m3u8_direct and not active_cookie:
            active_cookie = _extract_hdnea(final_url)

    else:
        # Other .mpd / workers.dev / /mpd/ — follow redirect hops using TiviMate UA
        if _is_safe_public_url(working_url):
            resp = None
            conn = None
            key = None
            try:
                resp, conn, key, redirected, hop_ck = _pool_request_open(
                    working_url,
                    {"User-Agent": TIVIMATE_SHORT_UA, "Accept": "*/*", "Connection": "keep-alive"},
                    timeout=4.5,
                    method="GET",
                )
                final_url = redirected
                hd = _extract_hdnea(redirected)
                if hd:
                    active_cookie = hd
                elif hop_ck:
                    active_cookie = _merge_cookie_strings(active_cookie, hop_ck)
            except (TimeoutError, socket.timeout):
                redirect_error = "Redirect timeout"
                final_url = working_url
            except Exception as exc:
                redirect_error = str(exc)[:80]
                final_url = working_url
            finally:
                if key is not None and conn is not None and resp is not None:
                    _pool_release(key, conn, resp, False)

    if not clear_keys and not license_url and not is_m3u8_direct:
        clear_keys = _parse_clearkey_map(all_keys, intent_kid, intent_key)
        if not clear_keys and key_url:
            clear_keys = _fetch_key_url_clearkeys_sync(key_url)
        if not clear_keys and intent_kid.lower().startswith("http"):
            license_url = intent_kid
        elif not clear_keys and all_keys.lower().startswith("http"):
            license_url = all_keys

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

    base_type = _ext_stream_hint(final_url)
    detect_err = ""
    if not base_type:
        if is_mpd_hint or clear_keys or license_url:
            base_type = "dash"
        else:
            req_headers = _build_live_headers(final_url, session)
            base_type, detect_err = _detect_stream_type_sync(final_url, req_headers, timeout=4.0)
            if base_type == "unknown":
                base_type = "dash" if (is_mpd_hint or clear_keys or license_url) else "hls"

    stream_type = "dash-clearkey" if (base_type == "dash" and (clear_keys or license_url)) else base_type
    low_final = final_url.lower()
    is_http_only = low_final.startswith("http://")
    prefer_proxy = bool(
        is_jio_final
        or is_sunnxt_final
        or active_cookie
        or is_http_only
        or ("workers.dev" in low_final)
        or pipe_meta.get("user_agent")
        or pipe_meta.get("referer")
        or pipe_meta.get("origin")
    )

    sid_enc = quote(ch_id, safe="")
    proxy_path = f"/api/live/proxy?sid={sid_enc}&u={_b64u_encode(final_url.encode('utf-8'))}"
    license_proxy_path = f"/api/live/license/{sid_enc}" if license_url else ""
    refresh_sec = LIVE_REFRESH_JIO_SEC if is_jio_final else LIVE_REFRESH_OTHER_SEC
    warning = ""
    if is_jio_api and not jio_api_ok and jio_errors:
        warning = "Jio API failed: " + "; ".join(jio_errors[:2])
    elif redirect_error:
        warning = redirect_error
    elif detect_err:
        warning = detect_err

    resolve_ms = int((time.monotonic() - t0) * 1000)
    return {
        "ok": True,
        "id": ch_id,
        "num": ch["num"],
        "name": ch["name"],
        "cat": ch.get("cat") or "General",
        "logo": ch.get("logo") or "",
        "type": stream_type,
        "direct_url": "" if is_http_only else final_url,
        "proxy_path": proxy_path,
        "prefer_proxy": prefer_proxy,
        "clear_keys": clear_keys,
        "license_proxy_path": license_proxy_path,
        "refresh_sec": refresh_sec,
        "is_jio": is_jio_final,
        "jio_api_ok": jio_api_ok,
        "jio_errors": jio_errors,
        "resolve_ms": resolve_ms,
        "warning": warning,
    }


def _rewrite_m3u8(text: str, base_url: str, sid_enc: str) -> str:
    def _wrap(u: str) -> str:
        abs_u = urljoin(base_url, html.unescape(u.strip()))
        return f"/api/live/proxy?sid={sid_enc}&u={_b64u_encode(abs_u.encode('utf-8'))}"

    out_lines: list[str] = []
    for raw_ln in text.splitlines():
        ln = raw_ln.strip()
        if not ln:
            out_lines.append("")
            continue
        if ln.startswith("#"):
            rewritten = re.sub(
                r'URI="([^"]+)"',
                lambda m: f'URI="{_wrap(m.group(1))}"',
                ln,
            )
            out_lines.append(rewritten)
        else:
            out_lines.append(_wrap(ln))
    return "\n".join(out_lines) + "\n"


def _make_mpd_dir_proxy_url(abs_url: str, sid_enc: str) -> str:
    parsed = urlparse(abs_url)
    path = parsed.path or "/"
    last = path.rsplit("/", 1)[-1]
    looks_like_file = (
        not path.endswith("/")
        and bool(re.search(r"\.(mp4|m4s|m4a|m4v|webm|aac|ts|mpd|cmfv|cmfa)$", last, re.IGNORECASE))
    )
    if looks_like_file:
        parent_path = path.rsplit("/", 1)[0] + "/"
        parent_full = f"{parsed.scheme}://{parsed.netloc}{parent_path}"
        if parsed.query:
            parent_full += f"?{parsed.query}"
        b64 = _b64u_encode(parent_full.encode("utf-8"))
        return f"/api/live/mpd/{sid_enc}/{b64}/{last}"
    dir_full = abs_url if (parsed.query or path.endswith("/")) else (abs_url + "/")
    if parsed.query and not path.endswith("/"):
        dir_full = f"{parsed.scheme}://{parsed.netloc}{path}/?{parsed.query}"
    b64 = _b64u_encode(dir_full.encode("utf-8"))
    return f"/api/live/mpd/{sid_enc}/{b64}/"


def _rewrite_mpd_attr_url(raw_val: str, base_url: str, sid_enc: str) -> str:
    val = html.unescape(raw_val.strip())
    if not val or val.startswith(("/api/live/", "data:")):
        return raw_val
    is_abs = val.lower().startswith(("http://", "https://"))
    is_root_rel = val.startswith("/") and not val.startswith("//")
    if not is_abs and not is_root_rel:
        return raw_val

    abs_val = val if is_abs else urljoin(base_url, val)
    dollar_idx = abs_val.find("$")
    split_limit = dollar_idx if dollar_idx >= 0 else len(abs_val)
    slash_idx = abs_val.rfind("/", 0, split_limit)
    if slash_idx < 8:
        return raw_val
    prefix_dir = abs_val[: slash_idx + 1]
    tail = abs_val[slash_idx + 1 :]
    b64 = _b64u_encode(prefix_dir.encode("utf-8"))
    return html.escape(f"/api/live/mpd/{sid_enc}/{b64}/{tail}", quote=False)


def _rewrite_mpd_xml(xml_text: str, manifest_url: str, sid_enc: str) -> str:
    parsed = urlparse(manifest_url)
    dir_path = parsed.path if parsed.path.endswith("/") else (parsed.path.rsplit("/", 1)[0] + "/")
    manifest_dir = f"{parsed.scheme}://{parsed.netloc}{dir_path}"
    if parsed.query:
        manifest_dir += f"?{parsed.query}"

    # 1. Rewrite <Location> so DASH manifest refreshes stay inside the proxy
    def _repl_location(m):
        open_tag, inner_raw, close_tag = m.group(1), m.group(2), m.group(3)
        inner = html.unescape(inner_raw.strip())
        if not inner or inner.startswith("/api/live/"):
            return m.group(0)
        abs_u = urljoin(manifest_url, inner)
        proxied = f"/api/live/proxy?sid={sid_enc}&u={_b64u_encode(abs_u.encode('utf-8'))}"
        return f"{open_tag}{html.escape(proxied, quote=False)}{close_tag}"

    out = re.sub(
        r"(<Location\b[^>]*>)(.*?)(</Location>)",
        _repl_location,
        xml_text,
        flags=re.IGNORECASE | re.DOTALL,
    )

    # 2. Rewrite <BaseURL> tags even when they carry attributes (e.g. serviceLocation="...")
    def _repl_baseurl(m):
        open_tag, inner_raw, close_tag = m.group(1), m.group(2), m.group(3)
        inner = html.unescape(inner_raw.strip())
        if not inner or inner.startswith("/api/live/"):
            return m.group(0)
        abs_u = urljoin(manifest_url, inner)
        proxied = _make_mpd_dir_proxy_url(abs_u, sid_enc)
        return f"{open_tag}{html.escape(proxied, quote=False)}{close_tag}"

    out = re.sub(
        r"(<BaseURL\b[^>]*>)(.*?)(</BaseURL>)",
        _repl_baseurl,
        out,
        flags=re.IGNORECASE | re.DOTALL,
    )

    # 3. Rewrite absolute/root-relative URLs in initialization/media/sourceURL
    out = re.sub(
        r'\b(initialization|media|sourceURL)="([^"]+)"',
        lambda m: f'{m.group(1)}="{_rewrite_mpd_attr_url(m.group(2), manifest_url, sid_enc)}"',
        out,
    )

    # 4. Inject top-level <BaseURL> if none exists before first <Period>
    period_match = re.search(r"<Period\b", out, flags=re.IGNORECASE)
    head_slice = out[: period_match.start()] if period_match else out
    if "<baseurl" not in head_slice.lower():
        injected = f"<BaseURL>{html.escape(_make_mpd_dir_proxy_url(manifest_dir, sid_enc), quote=False)}</BaseURL>"
        out = re.sub(r"(<MPD\b[^>]*>)", lambda m: m.group(1) + injected, out, count=1, flags=re.IGNORECASE)

    return out


async def _proxy_live_url(target_url: str, sid: str, request: Request, allow_alt_fallback: bool = False):
    if SYSTEM_STOPPED:
        raise HTTPException(status_code=503, detail="System shutdown")
    ch = _find_plustv_channel(sid)
    if not ch:
        raise HTTPException(status_code=404, detail="Unknown live session")
    if not _is_safe_public_url(target_url):
        raise HTTPException(status_code=400, detail="Unsafe upstream URL")

    with _LIVE_LOCK:
        session = dict(LIVE_SESSIONS.get(ch["id"]) or {})
    req_headers = _build_live_headers(target_url, session, default_cookie=ch.get("cookie", ""))
    range_hdr = request.headers.get("range")
    if range_hdr:
        req_headers["Range"] = range_hdr

    sid_enc = quote(ch["id"], safe="")
    loop = asyncio.get_running_loop()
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
            if ch["id"] in LIVE_SESSIONS:
                LIVE_SESSIONS[ch["id"]]["cookie"] = new_ck

    if status_code >= 400:
        err_snip = ""
        try:
            err_body = await asyncio.to_thread(resp.read, 512)
            enc = str(resp.getheader("Content-Encoding") or "").lower()
            if err_body and ("gzip" in enc or err_body.startswith(b"\x1f\x8b")):
                try:
                    err_body = gzip.decompress(err_body)
                except Exception:
                    pass
            err_txt = re.sub(r"<[^>]+>", " ", err_body.decode("utf-8", errors="ignore"))
            err_txt = re.sub(r"\s+", " ", err_txt).strip()[:120]
            if err_txt:
                err_snip = f" [{err_txt}]"
        except Exception:
            pass
        _pool_release(pool_key, conn, resp, False)
        if status_code == 403:
            raise HTTPException(status_code=403, detail=f"Upstream HTTP 403 (Blocked / Geo-block / Token expired){err_snip}")
        raise HTTPException(status_code=status_code if 400 <= status_code <= 599 else 502, detail=f"Upstream HTTP {status_code}{err_snip}")

    if request.method == "HEAD":
        hdrs = {"Cache-Control": "no-store", "Access-Control-Allow-Origin": "*"}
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
        except (TimeoutError, socket.timeout):
            _pool_release(pool_key, conn, resp, False)
            raise HTTPException(status_code=504, detail="Upstream read timeout")
        except Exception:
            _pool_release(pool_key, conn, resp, False)
            raise HTTPException(status_code=502, detail="Upstream read error")
        sniff_raw = first_chunk[:512]
        if sniff_raw.startswith(b"\x1f\x8b"):
            try:
                sniff_raw = gzip.decompress(first_chunk)
            except Exception:
                pass
        sniff_txt = sniff_raw.decode("utf-8", errors="ignore").lstrip("\ufeff").strip()
        if sniff_txt.startswith("#EXTM3U"):
            is_m3u8 = True
        elif "<MPD" in sniff_txt or "urn:mpeg:dash" in sniff_txt:
            is_mpd = True

    if is_m3u8 or is_mpd:
        clean_eof = False
        try:
            rem = max(0, LIVE_MANIFEST_MAX_BYTES - len(first_chunk))
            rest = await asyncio.to_thread(resp.read, rem + 1)
            raw_bytes = first_chunk + rest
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
            rewritten = _rewrite_m3u8(manifest_txt, final_u, sid_enc)
            return Response(
                content=rewritten,
                status_code=200,
                media_type="application/vnd.apple.mpegurl",
                headers={"Cache-Control": "no-store", "Access-Control-Allow-Origin": "*"},
            )
        rewritten = _rewrite_mpd_xml(manifest_txt, final_u, sid_enc)
        return Response(
            content=rewritten,
            status_code=200,
            media_type="application/dash+xml",
            headers={"Cache-Control": "no-store", "Access-Control-Allow-Origin": "*"},
        )

    resp_headers = {"Cache-Control": "no-store", "Access-Control-Allow-Origin": "*"}
    if ctype:
        resp_headers["Content-Type"] = ctype
    for hk in ("Content-Length", "Content-Range", "Accept-Ranges", "Content-Encoding"):
        hv = resp.getheader(hk)
        if hv:
            resp_headers[hk] = hv

    async def seg_gen():
        stop_ev = threading.Event()
        release_lock = threading.Lock()
        released = {"done": False}
        q: asyncio.Queue[Optional[bytes]] = asyncio.Queue(maxsize=LIVE_PROXY_QUEUE_MAX)

        def _finish(clean_eof: bool):
            with release_lock:
                if released["done"]:
                    return
                released["done"] = True
            _pool_release(pool_key, conn, resp, clean_eof)

        def _drain():
            while not q.empty():
                try:
                    q.get_nowait()
                except Exception:
                    break

        def _pump():
            eof_ok = False
            try:
                while not stop_ev.is_set() and not SYSTEM_STOPPED:
                    chunk = resp.read(LIVE_PROXY_CHUNK_SIZE)
                    if not chunk:
                        eof_ok = True
                        break
                    fut = asyncio.run_coroutine_threadsafe(q.put(chunk), loop)
                    while not fut.done():
                        if stop_ev.is_set() or SYSTEM_STOPPED:
                            return
                        try:
                            fut.result(timeout=0.5)
                            break
                        except Exception:
                            if stop_ev.is_set() or SYSTEM_STOPPED:
                                return
            except Exception:
                pass
            finally:
                _finish(eof_ok and not stop_ev.is_set() and not SYSTEM_STOPPED)
                try:
                    asyncio.run_coroutine_threadsafe(q.put(None), loop).result(timeout=2)
                except Exception:
                    pass

        try:
            if first_chunk:
                yield first_chunk
            asyncio.create_task(asyncio.to_thread(_pump))
            last_disc = time.monotonic()
            while True:
                if SYSTEM_STOPPED:
                    break
                now_m = time.monotonic()
                if (now_m - last_disc) >= 0.2:
                    last_disc = now_m
                    if await request.is_disconnected():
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
            _drain()
            _finish(False)

    return StreamingResponse(
        seg_gen(),
        status_code=status_code,
        headers=resp_headers,
        media_type=ctype or "application/octet-stream",
    )


def _diagnose_channel_sync(ch: dict) -> dict:
    t0 = time.monotonic()
    resolved = _resolve_plustv_channel_sync(ch)
    t_res = time.monotonic()
    target_url = resolved.get("direct_url") or ""
    with _LIVE_LOCK:
        session = dict(LIVE_SESSIONS.get(ch["id"]) or {})
    manifest_url = session.get("manifest_url") or target_url
    diag = {
        "id": ch["id"],
        "num": ch["num"],
        "name": ch["name"],
        "cat": ch.get("cat") or "General",
        "is_jio": resolved["is_jio"],
        "jio_api_ok": resolved["jio_api_ok"],
        "jio_errors": resolved["jio_errors"],
        "type": resolved["type"],
        "prefer_proxy": resolved["prefer_proxy"],
        "clear_key_count": len(resolved.get("clear_keys") or {}),
        "has_license_url": bool(resolved.get("license_proxy_path")),
        "has_cookie": bool(session.get("cookie")),
        "manifest_host": urlparse(manifest_url).hostname or "",
        "resolve_ms": int((t_res - t0) * 1000),
        "manifest_ms": 0,
        "upstream_status": 0,
        "upstream_ctype": "",
        "upstream_snippet": "",
        "manifest_kind": "unknown",
        "warning": resolved.get("warning") or "",
        "error": "",
    }
    if not manifest_url:
        diag["error"] = "No manifest URL resolved"
        diag["total_ms"] = int((time.monotonic() - t0) * 1000)
        return diag
    try:
        hdrs = _build_live_headers(manifest_url, session, default_cookie=ch.get("cookie", ""))
        status, raw, r_hdrs, final_u, _ = _pool_fetch_all(manifest_url, hdrs, timeout=6.0, max_bytes=16384)
        diag["manifest_ms"] = int((time.monotonic() - t_res) * 1000)
        diag["upstream_status"] = status
        diag["upstream_ctype"] = r_hdrs.get("content-type", "")
        diag["manifest_host"] = urlparse(final_u).hostname or diag["manifest_host"]
        txt = raw.decode("utf-8", errors="ignore").lstrip("\ufeff").strip()
        if txt.startswith("#EXTM3U"):
            diag["manifest_kind"] = "hls"
        elif "<MPD" in txt or "urn:mpeg:dash" in txt:
            diag["manifest_kind"] = "dash"
        elif txt.lower().startswith(("<!doctype html", "<html")):
            diag["manifest_kind"] = "html"
        if status >= 400:
            clean_snip = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", txt)).strip()[:140]
            diag["upstream_snippet"] = clean_snip
            if status == 403:
                diag["error"] = "HTTP 403 from upstream (geo-block / header / expired token)"
            else:
                diag["error"] = f"HTTP {status} from upstream"
    except (TimeoutError, socket.timeout):
        diag["manifest_ms"] = int((time.monotonic() - t_res) * 1000)
        diag["error"] = "Upstream manifest timeout"
    except Exception as exc:
        diag["manifest_ms"] = int((time.monotonic() - t_res) * 1000)
        diag["error"] = str(exc)[:140]
    diag["total_ms"] = int((time.monotonic() - t0) * 1000)
    return diag


def build_ystream_dashboard() -> tuple[str, InlineKeyboardMarkup]:
    chans, cats = get_plustv_channels_view()
    with _LIVE_LOCK:
        src = PLUSTV_META.get("source", "none")
        last_sync = float(PLUSTV_META.get("last_sync") or 0.0)
        last_err = str(PLUSTV_META.get("last_error") or "")
        cached_resolves = len(LIVE_RESOLVE_CACHE)

    cat_counts: dict[str, int] = {}
    for c in chans:
        cat_counts[c["cat"]] = cat_counts.get(c["cat"], 0) + 1

    src_label = "npoint.io Live" if src == "api" else ("Local Cache" if src == "cache" else "Not Loaded")
    rows = ["Category                Count", "------------------------------"]
    for cat in cats[:18]:
        rows.append(f"{truncate_text(cat, 22).ljust(23)} {cat_counts.get(cat, 0)}")
    if not cats:
        rows.append("No channels loaded yet.")
    elif len(cats) > 18:
        rows.append(f"+ {len(cats) - 18} more categories")

    msg_lines = [
        "<b>📺 YStream — +PlusTV Auto-Sync</b>",
        f"Source: <code>{src_label}</code>  |  Updated: <code>{fmt_ago(last_sync)}</code>",
        f"Channels: <code>{len(chans)}</code>  |  Categories: <code>{len(cats)}</code>  |  Cached: <code>{cached_resolves}</code>",
        f"<pre>{html.escape(chr(10).join(rows))}</pre>",
    ]
    if last_err:
        msg_lines.append(f"<i>Last sync note: {html.escape(truncate_text(last_err, 90))}</i>")
    msg_lines.append("<i>Auto-synced from +PlusTV. Manual add/edit/remove removed.</i>")
    return "\n".join(msg_lines), InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh Channels", callback_data="ys:refresh")]])


# =============================================================================
# /YPlay — DIRECT CONTINUOUS TELEGRAM ENGINE + FULL SSD & RAM LRU CACHE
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
    if re.search(r"\b(2160p|4k|uhd)\b", low):
        return "4K"
    if re.search(r"\b(1440p|2k|qhd)\b", low):
        return "2K"
    if re.search(r"\b(1080p|fhd)\b", low):
        return "1080p"
    if re.search(r"\b(720p|hd)\b", low):
        return "720p"
    if re.search(r"\b(480p|sd)\b", low):
        return "480p"
    return "360p" if re.search(r"\b360p\b", low) else "720p"


def fmt_bytes(size: int) -> str:
    if not size or size <= 0:
        return "0 MB"
    gb = size / (1024 * 1024 * 1024)
    return f"{gb:.2f} GB" if gb >= 1.0 else f"{size / (1024 * 1024):.1f} MB"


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
    fuid = str(getattr(media, "file_unique_id", None) or "").strip()
    return {
        "id": f"{msg.chat.id}_{msg.id}",
        "source_type": "telegram",
        "ingest_state": "",
        "ingest_progress": 0,
        "chat_id": msg.chat.id,
        "message_id": msg.id,
        "file_unique_id": fuid,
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


def format_yplay_table_rows(items: list[dict], start_num: int = 1) -> str:
    lines = ["No.  File Title", "----------------------------------------------"]
    for offset, m in enumerate(items):
        num_str, title_str = str(start_num + offset).ljust(4), truncate_text(m.get("title") or "Untitled", 34)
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
    if ACTIVE_STREAMS_COUNT == 0:
        for row in items:
            if not row.get("probed") and row.get("source_type", "telegram") == "telegram":
                trigger_prewarm(row)
    return (
        f"<b>🎬 YPlay — Movie & File Library</b>\nUpdated: <code>{fmt_clock_now()}</code>\n"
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


def check_http_link_alive_sync(url: str) -> bool:
    if not url:
        return False
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
            "Accept": "*/*",
            "Range": "bytes=0-1023",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=6) as resp:
            code = getattr(resp, "status", 200)
            if code in EXPIRED_HTTP_CODES or code >= 500:
                return False
            ctype = str(resp.headers.get("Content-Type") or "").lower()
            return not ("text/html" in ctype or "application/json" in ctype)
    except urllib.error.HTTPError as e:
        return not (e.code in EXPIRED_HTTP_CODES or e.code >= 500)
    except Exception:
        return True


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
            + f"{str(target_idx).ljust(4)} {truncate_text(title, 23).ljust(24)} 🔴 Expired"
        )
        await notify_owner(f"⚠️ <b>Direct Link Expired & Removed</b>\n<pre>{html.escape(table)}</pre>")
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
    raw = run_ffprobe_target_sync(f"http://127.0.0.1:8000/api/yplay/stream/{item_id}")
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
    if item.get("source_type", "telegram") != "telegram" or ACTIVE_STREAMS_COUNT > 0:
        return
    try:
        async with prewarm_sem:
            if ACTIVE_STREAMS_COUNT > 0:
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
            if ACTIVE_STREAMS_COUNT > 0:
                return
            if total_blocks > 3:
                tail_start = max(head_count, total_blocks - 2)
                if not all(block_path(item_id, b).exists() for b in range(tail_start, total_blocks)):
                    await cache_span(item, tail_start, total_blocks - tail_start, total_size)
            if ACTIVE_STREAMS_COUNT > 0:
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
    if item.get("source_type", "telegram") != "telegram" or ACTIVE_STREAMS_COUNT > 0:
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
            if ACTIVE_STREAMS_COUNT > 0:
                return
            await cache_span(item, start_blk, 3, total_size)
    except asyncio.CancelledError:
        pass
    except Exception as exc:
        print(f"[Resume prewarm {item_id}] {exc}")
    finally:
        prewarm_tasks.pop(f"res_{item_id}", None)


def trigger_prewarm(item: dict):
    if item.get("source_type", "telegram") != "telegram" or ACTIVE_STREAMS_COUNT > 0:
        return
    item_id = item["id"]
    if item_id in prewarm_tasks or (block_path(item_id, 0).exists() and item.get("probed") and int(item.get("duration") or 0) >= 30):
        return
    prewarm_tasks[item_id] = asyncio.create_task(prewarm_head_tail(item))


def trigger_resume_prewarm(item: dict, resume_sec: int):
    if item.get("source_type", "telegram") != "telegram" or ACTIVE_STREAMS_COUNT > 0:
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


# =============================================================================
# DIRECT HTTP/HTTPS LINK INGEST + AUTO FASTSTART + <= 2GB TELEGRAM AUTO-STORE
# =============================================================================
def inspect_http_link_sync(url: str) -> tuple[bool, str, dict]:
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        "Accept": "*/*",
        "Range": "bytes=0-1023",
    }
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=12) as resp:
            code = getattr(resp, "status", 200)
            if code < 200 or code >= 400:
                return False, f"Server returned HTTP {code}.", {}
            ctype = str(resp.headers.get("Content-Type") or "").lower()
            if "text/html" in ctype or "application/json" in ctype:
                return False, "Link points to a webpage, not a direct video download link.", {}
            cr, cl = str(resp.headers.get("Content-Range") or ""), str(resp.headers.get("Content-Length") or "")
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
                str(resp.headers.get("Content-Disposition") or ""),
                re.IGNORECASE,
            )
            fname = unquote(m_fn.group(1)).strip() if m_fn else ""
            if not fname:
                path_name = unquote(Path(urlparse(url).path).name).strip()
                if path_name and "." in path_name:
                    fname = path_name
            fname = fname or f"Movie_{int(time.time())}.mp4"
            if not fname.lower().endswith(VIDEO_EXTS):
                fname += ".mp4"
            final_url = resp.geturl() or url
            mime = ctype.split(";")[0].strip() if ctype.startswith("video/") else "video/mp4"
    except Exception as exc:
        return False, f"Cannot reach link: {exc}", {}
    raw_probe = run_ffprobe_target_sync(final_url)
    parsed = parse_ffprobe_data(raw_probe, total_size, fname) if raw_probe else None
    if not parsed or parsed.get("status") != "working":
        return False, "Link does not contain a valid playable video stream.", {}
    return True, "", {"url": final_url, "title": fname, "file_size": total_size, "mime_type": mime, "probe": parsed}


def download_http_to_file_sync(url: str, dest_path: Path, state_ref: dict):
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
            "Accept": "*/*",
        },
    )
    with urllib.request.urlopen(req, timeout=25) as resp, open(dest_path, "wb") as out_f:
        total = int(resp.headers.get("Content-Length") or state_ref.get("total_size") or 0)
        if total > 0:
            state_ref["total_size"] = total
        done = 0
        while not state_ref.get("cancelled"):
            chunk = resp.read(262144)
            if not chunk:
                break
            out_f.write(chunk)
            done += len(chunk)
            state_ref["downloaded"] = done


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
        caption=f"🎬 {title}",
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
            await safe_edit_message(status_msg, build_ingest_table_html(title, total_size, "🔴 Link Expired & Removed", 0))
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
# /status — REAL-TIME SYSTEM STATUS + STREAM DIAGNOSTICS
# =============================================================================
async def build_status_html() -> str:
    devices, (chans, cats), yp_items = get_devices_ordered(), get_plustv_channels_view(), get_library_items()
    dev_online = sum(1 for d in devices if d.get("is_online"))
    with _LIVE_LOCK:
        src = PLUSTV_META.get("source", "none")
        last_sync = float(PLUSTV_META.get("last_sync") or 0.0)
        cached_resolves = len(LIVE_RESOLVE_CACHE)
    yp_working = sum(1 for m in yp_items if m.get("status") != "error")
    _, blk_bytes = await asyncio.to_thread(get_cache_stats_sync)
    sys_info = await asyncio.to_thread(get_sys_stats)
    tunnel = await asyncio.to_thread(get_active_tunnel_url)
    monitor_status = "Suspended (Shutdown)" if SYSTEM_STOPPED else ("Paused (YPlay Active)" if ACTIVE_STREAMS_COUNT > 0 else "Auto-Sync Active")
    tc_label = "OK (C-fast)" if TGCRYPTO_OK else "MISSING (slow Python!)"
    conc_tx = LAST_DIAG.get("max_concurrent_transmissions", 1)
    sections = [
        "<b>📊 YStream Complete System Status</b>",
        f"Updated: <code>{fmt_clock_now()}</code>\n",
        "<b>A. Device Statistics</b>",
        "<pre>" + html.escape("\n".join([
            f"Total Devices         : {len(devices)}",
            f"Currently Live (🟢)   : {dev_online}",
            f"Currently Offline     : {len(devices) - dev_online}",
            f"Watching Live TV (📺) : {sum(1 for d in devices if d.get('is_online') and d.get('activity') == 'live')}",
            f"Watching YPlay (🎬)   : {sum(1 for d in devices if d.get('is_online') and d.get('activity') == 'yplay')}",
        ])) + "</pre>\n",
        "<b>B. Live TV (+PlusTV Auto-Sync)</b>",
        "<pre>" + html.escape("\n".join([
            f"Source                : {'npoint.io Live' if src == 'api' else ('Cache' if src == 'cache' else 'Empty')}",
            f"Total Channels        : {len(chans)} ({len(cats)} cats)",
            f"Cached Resolves       : {cached_resolves}",
            f"Last Sync             : {fmt_ago(last_sync)}",
        ])) + "</pre>\n",
        "<b>C. YPlay Statistics</b>",
        "<pre>" + html.escape("\n".join([
            f"Total Files Available : {len(yp_items)}",
            f"Playable Files (🟢)   : {yp_working}",
            f"Error Files (🔴)      : {len(yp_items) - yp_working}",
            f"Active Streams        : {ACTIVE_STREAMS_COUNT}",
        ])) + "</pre>\n",
        "<b>D. System Activity</b>",
        "<pre>" + html.escape("\n".join([
            f"Telegram Bot          : {'Connected' if tg_client.is_connected else 'Offline'}",
            f"TgCrypto              : {tc_label}",
            f"Max Concurrent TG     : {conc_tx}",
            f"Server Status         : {'SYSTEM SHUTDOWN' if SYSTEM_STOPPED else 'ACTIVE'}",
            f"Background Monitor    : {monitor_status}",
            f"RAM Cache Cap         : {MAX_MEM_BLOCKS} MiB (SSD: 1.5 GB)",
            f"Last TG Throughput    : {LAST_DIAG.get('avg_mbps', 0.0)} Mbps",
            f"Cache / RAM / Disk    : {fmt_bytes(blk_bytes)} | {sys_info['mem_used_mb']}/{sys_info['mem_total_mb']}MB | {sys_info['disk_used_gb']:.1f}/{sys_info['disk_total_gb']:.1f}GB",
            f"Server Uptime         : {fmt_uptime(time.time() - START_TIME)}",
        ])) + "</pre>",
    ]
    if tunnel:
        sections.append(f"\n<b>Tunnel URL:</b>\n<code>{html.escape(tunnel)}</code>")
    return "\n".join(sections)


# =============================================================================
# TELEGRAM BOT COMMANDS & HANDLERS (Manual Live Channel Add/Edit/Remove Removed)
# =============================================================================
@tg_client.on_message(filters.private & filters.command("start"))
async def cmd_start(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True):
        return
    clear_dialog_state(int(msg.from_user.id))
    await msg.reply_text(
        f"<b>YStream Bot Active</b>\nSystem State: <code>{'SYSTEM SHUTDOWN (send /resume)' if SYSTEM_STOPPED else 'ACTIVE'}</code>\n\n"
        f"• /YStream — View auto-synced +PlusTV Live TV\n"
        f"• /YPlay — Manage YPlay movies &amp; subtitles\n"
        f"• /device — View live &amp; past devices\n"
        f"• /status — Complete system status",
        parse_mode=enums.ParseMode.HTML,
    )


@tg_client.on_message(filters.private & filters.command("ystream"))
async def cmd_ystream(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True):
        return
    clear_dialog_state(int(msg.from_user.id))
    txt, kb = build_ystream_dashboard()
    await msg.reply_text(txt, parse_mode=enums.ParseMode.HTML, reply_markup=kb)


@tg_client.on_message(filters.private & filters.command("yplay"))
async def cmd_yplay(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True):
        return
    clear_dialog_state(int(msg.from_user.id))
    txt, kb = build_yplay_dashboard()
    await msg.reply_text(txt, parse_mode=enums.ParseMode.HTML, reply_markup=kb)


@tg_client.on_message(filters.private & filters.command("device"))
async def cmd_device(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True):
        return
    clear_dialog_state(int(msg.from_user.id))
    txt, kb = build_device_dashboard_text()
    await msg.reply_text(txt, parse_mode=enums.ParseMode.HTML, reply_markup=kb)


@tg_client.on_message(filters.private & filters.command("status"))
async def cmd_status(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True):
        return
    clear_dialog_state(int(msg.from_user.id))
    await msg.reply_text(
        await build_status_html(),
        parse_mode=enums.ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh", callback_data="st:refresh")]]),
    )


@tg_client.on_message(filters.private & filters.command("shutdown"))
async def cmd_shutdown(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True):
        return
    clear_dialog_state(int(msg.from_user.id))
    set_system_stopped(True)
    asyncio.create_task(kill_all_play_procs())
    await msg.reply_text("<b>System Shutdown Activated.</b>\nSend /resume to continue playback.", parse_mode=enums.ParseMode.HTML)


@tg_client.on_message(filters.private & filters.command(["resume", "poweron"]))
async def cmd_resume(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True):
        return
    clear_dialog_state(int(msg.from_user.id))
    set_system_stopped(False)
    await msg.reply_text("<b>System Resumed.</b>\nPlayback restored.", parse_mode=enums.ParseMode.HTML)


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
        await tg_client.send_message(
            chat_id,
            f"<pre>{html.escape(format_yplay_table_rows([item], start_num=pos))}</pre>\n\n✅ File added at position <code>{pos}</code>.",
            parse_mode=enums.ParseMode.HTML,
        )
    else:
        lines = ["No.  File Title", "----------------------------------------------"]
        for pos, item in added_records:
            lines.append(f"{str(pos).ljust(4)} {truncate_text(item.get('title') or 'Untitled', 34)}")
            lines.append(f"     {detect_quality(item.get('title', ''), int(item.get('width') or 0), int(item.get('height') or 0))} · 1Lang · 🟢")
        await tg_client.send_message(
            chat_id,
            f"✅ <b>{len(added_records)} files added to YPlay:</b>\n<pre>{html.escape(chr(10).join(lines))}</pre>",
            parse_mode=enums.ParseMode.HTML,
        )


@tg_client.on_message(filters.private & ~filters.command(["start", "ystream", "yplay", "device", "status", "shutdown", "resume", "poweron"]))
async def on_interactive_input(_, msg: Message):
    try:
        if not authorize_user(msg.from_user, allow_claim=True):
            return
        uid = int(msg.from_user.id)
        st = get_dialog_state(uid)
        mode = st.get("mode") if st else None

        if is_subtitle_doc(msg):
            if getattr(msg, "reply_to_message_id", None) or getattr(msg, "reply_to_message", None):
                matched_idx, matched_item = await find_yplay_item_by_reply(msg)
                if matched_item:
                    await process_subtitle_upload(msg, matched_item, matched_idx)
                    return
                if mode != "yp_sub_file":
                    await msg.reply_text("Replied movie not found in /YPlay. Use /YPlay → 📝 Sub.")
                    return
            if mode == "yp_sub_file":
                idx_0, target_item = find_yplay_item(str(st.get("item_id") or ""))
                if not target_item or idx_0 is None:
                    clear_dialog_state(uid)
                    await msg.reply_text("Selected movie no longer exists in YPlay.")
                    return
                await process_subtitle_upload(msg, target_item, idx_0 + 1)
                return
            await msg.reply_text("Reply to a YPlay movie with this .srt/.vtt file, or use /YPlay → 📝 Sub.")
            return

        if bool(msg.video or msg.document or msg.animation or msg.photo or msg.audio or msg.voice or msg.sticker):
            if mode == "yp_sub_file":
                await msg.reply_text("Send an .srt or .vtt file (or tap Done).")
                return
            if mode != "yp_add":
                await msg.reply_text("Open /YPlay and tap ➕ Add first.")
                return
            if not is_video_msg(msg):
                await msg.reply_text("Send a video file (.mp4, .mkv, etc.) or direct HTTP/HTTPS link.")
                return
            info = get_media_info(msg)
            if not info:
                await msg.reply_text("Could not read video metadata.")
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

        if mode == "yp_sub_num":
            if not text.isdigit():
                await msg.reply_text("Enter a valid movie number (e.g. 1).")
                return
            items = get_library_items()
            n = int(text)
            if n < 1 or n > len(items):
                await msg.reply_text(f"Movie #{n} not found in YPlay.")
                return
            target = items[n - 1]
            set_dialog_state(uid, {"mode": "yp_sub_file", "item_id": str(target["id"])})
            m_txt, m_kb = build_movie_sub_manager(target, n)
            await msg.reply_text(m_txt, reply_markup=m_kb)
            return

        if mode == "yp_add":
            parsed_u = urlparse(text)
            if parsed_u.scheme in ("http", "https") and parsed_u.netloc and " " not in text:
                asyncio.create_task(handle_direct_link_add(msg, text))
                return
            await msg.reply_text("Send a video file or direct http(s):// link.")
            return

        if mode == "yp_remove":
            tokens = [t for t in re.split(r"[\s,]+", text) if t]
            if not tokens or any(not t.isdigit() for t in tokens):
                await msg.reply_text("Send valid file number(s), e.g. 1 or 1 2 4.")
                return
            nums, items = list(dict.fromkeys(int(t) for t in tokens)), get_library_items()
            invalid = [n for n in nums if n < 1 or n > len(items)]
            if invalid:
                await msg.reply_text(f"File number not found: {', '.join(map(str, invalid))}")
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
            broadcast_event("library", {"removed_ids": removed_ids})
            clear_dialog_state(uid)
            dash_txt, dash_kb = build_yplay_dashboard()
            await msg.reply_text(f"✅ Removed file(s)\n\n{dash_txt}", parse_mode=enums.ParseMode.HTML, reply_markup=dash_kb)
            return

        if mode == "dev_info":
            if not text.isdigit():
                await msg.reply_text("Enter a valid device number.")
                return
            dev = next((d for d in get_devices_ordered() if d.get("num") == int(text)), None)
            if not dev:
                await msg.reply_text(f"Device #{text} not found.")
                return
            clear_dialog_state(uid)
            act, m_num, is_live_now = dev.get("activity") or "idle", int(dev.get("media_num") or 0), bool(dev.get("is_online"))
            act_label = (f"📺 Live TV (#{m_num})" if m_num > 0 else "📺 Live TV") if act == "live" else ((f"🎬 YPlay (#{m_num})" if m_num > 0 else "🎬 YPlay") if act == "yplay" else "💤 Idle")
            info_lines = [
                f"Device Number  : #{dev.get('num')}",
                f"Device Name    : {dev.get('name')}",
                f"Device Type    : {dev.get('device_type') or classify_device_type(dev.get('device_id', ''), dev.get('user_agent', ''))}",
                f"Device ID      : {dev.get('device_id')}",
                f"Status         : {'Online 🟢' if is_live_now else 'Offline 🔴'}",
                f"Mode           : {act_label}",
                f"{('Playing Now' if is_live_now else 'Last Watched').ljust(14)} : {dev.get('playing') or 'None'}",
                f"First Visited  : {fmt_ist_full(float(dev.get('created_at') or 0))}",
                f"Last Active    : {fmt_ist_full(float(dev.get('last_seen') or 0))} ({fmt_ago(float(dev.get('last_seen') or 0))})",
            ]
            await msg.reply_text(
                f"<b>📱 Device Details</b>\n<pre>{html.escape(chr(10).join(info_lines))}</pre>",
                parse_mode=enums.ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🗑 Remove from List", callback_data=f"dev:del_id:{dev.get('device_id')}")],
                    [InlineKeyboardButton("⬅️ Back to Devices", callback_data="dev:refresh")],
                ]),
            )
            return

        if mode == "dev_remove":
            if not text.isdigit():
                await msg.reply_text("Enter a valid device number.")
                return
            dev = next((d for d in get_devices_ordered() if d.get("num") == int(text)), None)
            if not dev:
                await msg.reply_text(f"Device #{text} not found.")
                return
            DEVICES_MEM.pop(dev.get("device_id"), None)
            flush_devices_to_disk(force=True)
            clear_dialog_state(uid)
            dash_txt, dash_kb = build_device_dashboard_text()
            await msg.reply_text(f"🗑 Removed {dev.get('name') or 'Device'}\n\n{dash_txt}", parse_mode=enums.ParseMode.HTML, reply_markup=dash_kb)
    except Exception as exc:
        print(f"[Interactive input error]\n{traceback.format_exc()}")
        try:
            await msg.reply_text(f"Error: {truncate_text(str(exc), 180)}")
        except Exception:
            pass


@tg_client.on_callback_query()
async def on_callback(_, cq: CallbackQuery):
    try:
        if not authorize_user(cq.from_user, allow_claim=True):
            return
        uid, data = int(cq.from_user.id), str(cq.data or "")
        if data == "ys:refresh":
            await cq.answer("Syncing +PlusTV...")
            clear_dialog_state(uid)
            await sync_plustv_channels(force=True)
            await safe_edit_message(cq.message, *build_ystream_dashboard())
        elif data == "yp:refresh":
            await cq.answer("Refreshing...")
            clear_dialog_state(uid)
            await check_expired_http_items(manual_refresh=True)
            await safe_edit_message(cq.message, *build_yplay_dashboard())
        elif data == "yp:add":
            await cq.answer()
            set_dialog_state(uid, {"mode": "yp_add"})
            await cq.message.reply_text("Send a video file or direct download link (https://...):")
        elif data == "yp:sub":
            await cq.answer()
            set_dialog_state(uid, {"mode": "yp_sub_num"})
            await cq.message.reply_text("Enter movie number from /YPlay (e.g. 1):")
        elif data == "yp:remove":
            await cq.answer()
            set_dialog_state(uid, {"mode": "yp_remove"})
            await cq.message.reply_text("Enter file number(s) to remove (e.g. 1 or 1 2 4):")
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
                    f"🗑 Removed {html.escape(removed_lbl or 'subtitle')}",
                    InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to YPlay", callback_data="yp:refresh")]]),
                )
        elif data == "dev:refresh":
            await cq.answer("Refreshing...")
            clear_dialog_state(uid)
            await safe_edit_message(cq.message, *build_device_dashboard_text())
        elif data == "dev:info_prompt":
            await cq.answer()
            set_dialog_state(uid, {"mode": "dev_info"})
            await cq.message.reply_text("Enter the device number to inspect:")
        elif data == "dev:remove_prompt":
            await cq.answer()
            set_dialog_state(uid, {"mode": "dev_remove"})
            await cq.message.reply_text("Enter the device number to remove:")
        elif data.startswith("dev:del_id:"):
            await cq.answer("Removed")
            rec = DEVICES_MEM.pop(data.split(":", 2)[2], None)
            flush_devices_to_disk(force=True)
            txt, kb = build_device_dashboard_text()
            await safe_edit_message(cq.message, f"🗑 Removed {html.escape(str(rec.get('name') if isinstance(rec, dict) else 'Device'))}\n\n{txt}", kb)
        elif data == "st:refresh":
            await cq.answer("Refreshing...")
            await safe_edit_message(cq.message, await build_status_html(), InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh", callback_data="st:refresh")]]))
    except Exception as exc:
        print(f"[Callback error]\n{traceback.format_exc()}")
        try:
            await cq.answer(f"Error: {str(exc)[:60]}", show_alert=True)
        except Exception:
            pass


# =============================================================================
# FASTAPI LIFECYCLE & ENDPOINTS
# =============================================================================
@app.on_event("startup")
async def startup():
    await asyncio.to_thread(cleanup_orphan_tmps_sync)
    await tg_client.start()
    print(f"[YStream] tgcrypto={TGCRYPTO_OK} max_concurrent_tx={LAST_DIAG['max_concurrent_transmissions']} ram_cache={MAX_MEM_BLOCKS}MiB")
    try:
        await tg_client.set_bot_commands([
            BotCommand("start", "Confirm bot status & menu"),
            BotCommand("ystream", "View auto-synced +PlusTV channels"),
            BotCommand("yplay", "Manage YPlay movies & subtitles"),
            BotCommand("device", "View live & past devices"),
            BotCommand("status", "Complete system status"),
            BotCommand("shutdown", "Emergency system shutdown"),
            BotCommand("resume", "Resume system playback"),
        ])
    except Exception as exc:
        print(f"[Bot commands error] {exc}")
    if not PLUSTV_CHANNELS:
        await sync_plustv_channels(force=True)
    else:
        asyncio.create_task(sync_plustv_channels(force=False))
    items = get_library_items()
    if items:
        trigger_prewarm(items[0])
    asyncio.create_task(zero_idle_recovery_loop())


@app.on_event("shutdown")
async def shutdown():
    flush_devices_to_disk(force=True)
    flush_progress_to_disk(force=True)
    await kill_all_play_procs()
    for t in list(prewarm_tasks.values()):
        t.cancel()
    for jid in list(ingest_jobs.keys()):
        cleanup_ingest_job(jid)
    _LIVE_CONN_POOL.close_all()
    _LIVE_API_POOL.shutdown(wait=False)
    _DISK_WRITE_POOL.shutdown(wait=False)
    try:
        await tg_client.stop()
    except Exception:
        pass


@app.options("/{full_path:path}")
async def preflight_handler():
    return Response(
        status_code=200,
        headers={
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET, POST, OPTIONS, HEAD",
            "Access-Control-Allow-Headers": "*",
        },
    )


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "stopped": SYSTEM_STOPPED,
        "bot_connected": tg_client.is_connected,
        "tgcrypto": TGCRYPTO_OK,
        "yplay_count": len(get_library_items()),
        "channel_count": len(PLUSTV_CHANNELS),
        "tunnel_url": await asyncio.to_thread(get_active_tunnel_url),
    }


@app.get("/api/diag")
async def api_diag():
    blk_count, blk_bytes = await asyncio.to_thread(get_cache_stats_sync)
    with _LIVE_LOCK:
        ptv_src = PLUSTV_META.get("source", "none")
        ptv_sync = PLUSTV_META.get("last_sync", 0.0)
        ptv_err = PLUSTV_META.get("last_error", "")
        cached_resolves = len(LIVE_RESOLVE_CACHE)
    return {
        "tgcrypto": TGCRYPTO_OK,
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
        "tunnel_url": await asyncio.to_thread(get_active_tunnel_url),
    }


@app.get("/api/state")
async def api_state():
    return Response(
        content=json.dumps({"stopped": SYSTEM_STOPPED, "ts": LAST_SYSTEM_UPDATE}),
        media_type="application/json",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate"},
    )


@app.get("/api/events")
async def api_events(request: Request):
    q: asyncio.Queue = asyncio.Queue(maxsize=32)
    state_subscribers.add(q)

    async def event_stream():
        try:
            yield "retry: 1500\n\n"
            yield ": " + (" " * 2048) + "\n\n"
            yield f"data: {json.dumps({'type': 'init', 'stopped': SYSTEM_STOPPED, 'ts': time.time()})}\n\n"
            while True:
                if await request.is_disconnected():
                    break
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=10.0)
                    yield f"data: {msg}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            state_subscribers.discard(q)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache, no-transform", "X-Accel-Buffering": "no"},
    )


@app.get("/api/device/ping")
async def device_ping(request: Request, device_id: str = "", model: str = "", platform: str = "", activity: str = "idle", playing: str = "", num: int = 0):
    rec, changed = record_device_activity(
        device_id=device_id,
        user_agent=str(request.headers.get("user-agent") or ""),
        client_model=model,
        platform=platform,
        activity=activity,
        playing=playing,
        media_num=num,
    )
    if changed or (time.time() - LAST_DEVICES_FLUSH) >= 30.0:
        asyncio.create_task(asyncio.to_thread(flush_devices_to_disk, changed))
    return {"ok": bool(rec), "stopped": SYSTEM_STOPPED, "name": rec.get("name") if rec else ""}


@app.api_route("/api/device/offline", methods=["GET", "POST"])
async def device_offline(request: Request, device_id: str = ""):
    raw_id = device_id
    if not raw_id:
        try:
            body = json.loads((await request.body()).decode("utf-8"))
            if isinstance(body, dict):
                raw_id = str(body.get("device_id") or "")
        except Exception:
            pass
    return {"ok": await asyncio.to_thread(mark_device_offline_now, raw_id)}


@app.get("/api/channels")
async def api_channels():
    if not PLUSTV_CHANNELS:
        await sync_plustv_channels(force=False)
    else:
        with _LIVE_LOCK:
            age = time.time() - float(PLUSTV_META.get("last_sync") or 0.0)
        if age >= PLUSTV_CACHE_TTL:
            asyncio.create_task(sync_plustv_channels(force=False))
    channels, cats = get_plustv_channels_view()
    with _LIVE_LOCK:
        src = PLUSTV_META.get("source", "none")
        last_sync = PLUSTV_META.get("last_sync", 0.0)
    return {
        "stopped": SYSTEM_STOPPED,
        "channels": channels,
        "categories": cats,
        "source": src,
        "last_sync": last_sync,
    }


@app.post("/api/channels/refresh")
async def api_channels_refresh():
    await sync_plustv_channels(force=True)
    channels, cats = get_plustv_channels_view()
    return {"ok": True, "count": len(channels), "categories": cats}


@app.post("/api/channels/{num}/report_error")
async def api_channel_report_error(num: int):
    ch = _find_plustv_channel(str(num))
    if ch:
        with _LIVE_LOCK:
            LIVE_RESOLVE_CACHE.pop(ch["id"], None)
    return {"ok": True, "num": num, "status": "online"}


@app.get("/api/live/test/{channel_id}")
async def api_live_test(channel_id: str):
    if not PLUSTV_CHANNELS:
        await sync_plustv_channels(force=False)
    ch = _find_plustv_channel(unquote(channel_id))
    if not ch:
        raise HTTPException(status_code=404, detail="Channel not found")
    return await asyncio.to_thread(_diagnose_channel_sync, ch)


@app.get("/api/live/resolve/{channel_id}")
async def api_live_resolve(channel_id: str, refresh: int = 0):
    if SYSTEM_STOPPED:
        raise HTTPException(status_code=503, detail="System shutdown")
    if not PLUSTV_CHANNELS:
        await sync_plustv_channels(force=False)
    ch = _find_plustv_channel(unquote(channel_id))
    if not ch:
        raise HTTPException(status_code=404, detail="Channel not found")

    ch_id = ch["id"]
    now = time.time()
    if not refresh:
        with _LIVE_LOCK:
            cached = LIVE_RESOLVE_CACHE.get(ch_id)
            if cached and (now - cached["ts"]) < PLUSTV_RESOLVE_CACHE_TTL:
                return cached["payload"]

    payload = await asyncio.to_thread(_resolve_plustv_channel_sync, ch)
    # Do not cache failed Jio API resolves so retries hit the workers fresh
    if not (payload.get("is_jio") and not payload.get("jio_api_ok")):
        with _LIVE_LOCK:
            LIVE_RESOLVE_CACHE[ch_id] = {"ts": time.time(), "payload": payload}
    else:
        with _LIVE_LOCK:
            LIVE_RESOLVE_CACHE.pop(ch_id, None)
    return payload


@app.api_route("/api/live/proxy", methods=["GET", "HEAD"])
async def api_live_proxy(request: Request, sid: str = "", u: str = ""):
    if not sid or not u:
        raise HTTPException(status_code=400, detail="Missing sid or u")
    try:
        target_url = _b64u_decode(u).decode("utf-8")
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid proxy target")
    return await _proxy_live_url(target_url, sid, request, allow_alt_fallback=True)


@app.api_route("/api/live/mpd/{sid}/{base_b64}/{rel_path:path}", methods=["GET", "HEAD"])
async def api_live_mpd_proxy(sid: str, base_b64: str, rel_path: str, request: Request):
    if ".." in rel_path or "://" in rel_path:
        raise HTTPException(status_code=400, detail="Invalid relative path")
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

    return await _proxy_live_url(target_url, sid, request, allow_alt_fallback=False)


@app.api_route("/api/live/license/{channel_id}", methods=["POST", "OPTIONS"])
async def api_live_license_proxy(channel_id: str, request: Request):
    if request.method == "OPTIONS":
        return Response(
            status_code=200,
            headers={
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Methods": "POST, OPTIONS",
                "Access-Control-Allow-Headers": "*",
            },
        )
    if SYSTEM_STOPPED:
        raise HTTPException(status_code=503, detail="System shutdown")
    ch = _find_plustv_channel(unquote(channel_id))
    if not ch:
        raise HTTPException(status_code=404, detail="Channel not found")
    with _LIVE_LOCK:
        session = dict(LIVE_SESSIONS.get(ch["id"]) or {})
    lic_url = str(session.get("license_url") or ch.get("key_url") or "").strip()
    if not lic_url or not _is_safe_public_url(lic_url):
        raise HTTPException(status_code=404, detail="No license URL for channel")
    body = await request.body()
    headers = _build_live_headers(lic_url, session, default_cookie=ch.get("cookie", ""))
    headers["Content-Type"] = request.headers.get("content-type") or "application/json"

    try:
        code, data, r_hdrs, _, _ = await asyncio.to_thread(
            _pool_fetch_all, lic_url, headers, 6.0, "POST", body or b"{}", 65536
        )
    except (TimeoutError, socket.timeout):
        raise HTTPException(status_code=504, detail="License timeout")
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"License error: {str(exc)[:100]}")

    return Response(
        content=data,
        status_code=code,
        media_type=r_hdrs.get("content-type") or "application/json",
        headers={"Cache-Control": "no-store", "Access-Control-Allow-Origin": "*"},
    )


@app.get("/api/yplay/library")
async def yplay_library(device_id: str = ""):
    clean_did = re.sub(r"[^a-zA-Z0-9_-]", "", str(device_id or ""))[:64]
    dev_prog = PROGRESS_MEM.get(clean_did, {}) if clean_did else {}
    dev_prog = dev_prog if isinstance(dev_prog, dict) else {}
    items, enriched = get_library_items(), []
    latest_resume_item, latest_resume_sec, latest_resume_ts = None, 0, 0
    for idx, x in enumerate(items):
        row = dict(x)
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
        item_prog = dev_prog.get(str(row.get("id")), {})
        p_sec = int(item_prog.get("position") or 0) if isinstance(item_prog, dict) else 0
        p_ts = int(item_prog.get("updated_at") or 0) if isinstance(item_prog, dict) else 0
        row["progress_sec"] = p_sec
        if stype == "telegram" and p_sec > 15 and p_ts >= latest_resume_ts and cur_dur > 30:
            latest_resume_item, latest_resume_sec, latest_resume_ts = row, p_sec, p_ts
        enriched.append(row)
    if ACTIVE_STREAMS_COUNT == 0 and latest_resume_item is not None:
        trigger_resume_prewarm(latest_resume_item, latest_resume_sec)
    return {"stopped": SYSTEM_STOPPED, "count": len(enriched), "items": enriched}


@app.post("/api/yplay/report_expired/{item_ref}")
async def api_yplay_report_expired(item_ref: str):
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
    try:
        raw_body = await request.body()
        body = json.loads(raw_body.decode("utf-8")) if raw_body else {}
        body = body if isinstance(body, dict) else {}
    except Exception:
        body = {}
    clean_did = re.sub(r"[^a-zA-Z0-9_-]", "", str(body.get("device_id") or request.query_params.get("device_id") or ""))[:64]
    item_id = str(body.get("id") or "")
    if len(clean_did) < 6 or not item_id:
        return {"ok": False}
    pos, explicit_seek, completed = max(0, int(body.get("position") or 0)), bool(body.get("explicit_seek", False)), bool(body.get("completed", False))
    _, item = find_yplay_item(item_id)
    if not item:
        return {"ok": False}
    dev_map = PROGRESS_MEM.setdefault(clean_did, {})
    prev_rec = dev_map.get(item_id, {})
    prev, dur = int(prev_rec.get("position") or 0) if isinstance(prev_rec, dict) else 0, int(item.get("duration") or 0)
    force_disk = False
    if completed and dur > 30 and pos >= dur - 20:
        dev_map[item_id] = {"position": 0, "updated_at": int(time.time())}
        force_disk = True
    elif explicit_seek:
        dev_map[item_id] = {"position": pos, "updated_at": int(time.time())}
        force_disk = True
    else:
        if prev > 120 and pos < int(prev * 0.5):
            return {"ok": True, "progress_sec": prev, "ignored_regression": True}
        if pos > prev or abs(pos - prev) <= 30:
            dev_map[item_id] = {"position": pos, "updated_at": int(time.time())}
    asyncio.create_task(asyncio.to_thread(flush_progress_to_disk, force_disk))
    return {"ok": True}


@app.get("/api/yplay/extsub/{item_ref}/{sub_id}.vtt")
async def yplay_ext_sub(item_ref: str, sub_id: str):
    if SYSTEM_STOPPED:
        raise HTTPException(status_code=503, detail="System shutdown")
    _, item = find_yplay_item(item_ref)
    if not item:
        raise HTTPException(status_code=404, detail="Movie not found")
    sub = next((s for s in (item.get("external_subs") or []) if isinstance(s, dict) and str(s.get("id")) == str(sub_id)), None)
    if not sub:
        raise HTTPException(status_code=404, detail="Subtitle not found")
    p = safe_sub_file_path(str(sub.get("file") or ""))
    if not p or not p.exists():
        raise HTTPException(status_code=404, detail="Subtitle file missing")
    content = await asyncio.to_thread(p.read_text, "utf-8", "ignore")
    return Response(content=content, media_type="text/vtt; charset=utf-8", headers={"Cache-Control": "public, max-age=3600"})


@app.api_route("/api/yplay/stream/{item_ref}", methods=["GET", "HEAD"])
async def yplay_stream(item_ref: str, request: Request):
    if SYSTEM_STOPPED:
        raise HTTPException(status_code=503, detail="System shutdown")
    _, item = find_yplay_item(item_ref)
    if not item:
        raise HTTPException(status_code=404, detail="Movie not found in YPlay queue")
    item_id, source_type = item["id"], item.get("source_type", "telegram")
    mime = item.get("mime_type") or "video/mp4"

    # 1. Direct HTTP/HTTPS Proxy (4 MiB queue + fast disconnect release)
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
                raise HTTPException(status_code=416, detail="Invalid range")
        if total_size > 0 and start_byte > end_byte:
            raise HTTPException(status_code=416, detail="Invalid range bounds")

        headers = {"Accept-Ranges": "bytes", "Content-Type": mime, "Cache-Control": "no-cache"}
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

            def _drain_q():
                while not q.empty():
                    try:
                        q.get_nowait()
                    except Exception:
                        break

            try:
                while total_size > 0 and pos <= end_byte:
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
                }
                if pos > 0 or end_byte >= 0:
                    req_headers["Range"] = f"bytes={pos}-{end_byte if end_byte >= 0 else ''}"
                expired_flag = {"expired": False}

                def _pump():
                    try:
                        with urllib.request.urlopen(urllib.request.Request(src_url, headers=req_headers), timeout=20) as resp:
                            code = getattr(resp, "status", 200)
                            ctype = str(resp.headers.get("Content-Type") or "").lower()
                            if code in EXPIRED_HTTP_CODES or "text/html" in ctype or "application/json" in ctype:
                                expired_flag["expired"] = True
                                return
                            while not stop_ev.is_set() and not SYSTEM_STOPPED:
                                chunk = resp.read(HTTP_READ_SIZE)
                                if not chunk or stop_ev.is_set() or SYSTEM_STOPPED:
                                    break
                                fut = asyncio.run_coroutine_threadsafe(q.put(chunk), loop)
                                while not fut.done():
                                    if stop_ev.is_set() or SYSTEM_STOPPED:
                                        return
                                    try:
                                        fut.result(timeout=0.5)
                                        break
                                    except Exception:
                                        if stop_ev.is_set() or SYSTEM_STOPPED:
                                            return
                    except urllib.error.HTTPError as e:
                        if e.code in EXPIRED_HTTP_CODES:
                            expired_flag["expired"] = True
                    except Exception:
                        pass
                    finally:
                        try:
                            asyncio.run_coroutine_threadsafe(q.put(None), loop).result(timeout=2)
                        except Exception:
                            pass

                asyncio.create_task(asyncio.to_thread(_pump))
                blk_idx, blk_buf = pos // CHUNK_SIZE, (bytearray() if (pos % CHUNK_SIZE) == 0 else None)
                last_disc = time.monotonic()

                while True:
                    if SYSTEM_STOPPED:
                        break
                    now_m = time.monotonic()
                    if (now_m - last_disc) >= 0.15:
                        last_disc = now_m
                        if await request.is_disconnected():
                            break
                    try:
                        blk = await asyncio.wait_for(q.get(), timeout=0.2)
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

                if expired_flag["expired"]:
                    asyncio.create_task(kickout_expired_yplay_item(item_id, notify=True))
            finally:
                stop_ev.set()
                _drain_q()
                ACTIVE_STREAMS_COUNT = max(0, ACTIVE_STREAMS_COUNT - 1)
                cnt = ACTIVE_ITEM_IDS.get(item_id, 1) - 1
                if cnt <= 0:
                    ACTIVE_ITEM_IDS.pop(item_id, None)
                else:
                    ACTIVE_ITEM_IDS[item_id] = cnt

        return StreamingResponse(http_proxy_gen(), status_code=status_code, headers=headers, media_type=mime)

    # 2. Telegram Media Stream — Clean Direct Continuous Loop + Full SSD & Zero-Copy RAM Cache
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
            raise HTTPException(status_code=416, detail="Invalid range")
    if start_byte > end_byte or start_byte >= total_size:
        raise HTTPException(status_code=416, detail="Invalid range bounds")

    headers = {
        "Accept-Ranges": "bytes",
        "Content-Type": mime,
        "Cache-Control": "no-cache",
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
        pos, retries = start_byte, 0
        bytes_pulled = 0
        t_start = time.monotonic()
        last_msg: Optional[Message] = None
        LAST_DIAG["item_id"] = item_id
        LAST_DIAG["tgcrypto"] = TGCRYPTO_OK
        try:
            while pos <= end_byte:
                if SYSTEM_STOPPED or await request.is_disconnected():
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
                        if SYSTEM_STOPPED or await request.is_disconnected():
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
                    LAST_DIAG["last_error"] = str(exc)[:180]
                    LAST_DIAG["updated_at"] = int(time.time())
                    retries += 1
                    if retries > 5:
                        print(f"[Stream abort {item_id} at {pos}] {exc}")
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
async def yplay_play_stream(
    item_ref: str,
    request: Request,
    t: float = 0.0,
    q: str = "orig",
    a: int = 0,
    safe_audio: int = 0,
    device_id: str = "",
):
    if SYSTEM_STOPPED:
        raise HTTPException(status_code=503, detail="System shutdown")
    _, item = find_yplay_item(item_ref)
    if not item:
        raise HTTPException(status_code=404, detail="Movie not found")
    if request.method == "HEAD":
        return Response(status_code=200, headers={"Content-Type": "video/mp4", "Cache-Control": "no-store"})

    item_id = item["id"]
    seek_sec, audio_idx = max(0.0, float(t or 0.0)), max(0, int(a or 0))
    q_clean = str(q or "orig").lower()
    is_transcode = q_clean in ("720", "480", "360")
    dev_key = re.sub(r"[^a-zA-Z0-9_-]", "", str(device_id or ""))[:48] or f"anon_{uuid.uuid4().hex[:8]}"

    cmd = [
        "ffmpeg", "-nostdin", "-loglevel", "error",
        "-probesize", "2M", "-analyzeduration", "2000000",
        "-fflags", "+nobuffer+genpts",
    ]
    if seek_sec > 0.1:
        if not is_transcode:
            cmd.append("-noaccurate_seek")
        cmd.extend(["-ss", f"{seek_sec:.2f}"])
    cmd.extend([
        "-thread_queue_size", "512",
        "-i", f"http://127.0.0.1:8000/api/yplay/stream/{item_id}",
        "-map", "0:v:0", "-map", f"0:a:{audio_idx}?",
    ])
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
        "-max_muxing_queue_size", "1024",
        "-avoid_negative_ts", "make_zero",
        "-f", "mp4",
        "-movflags", "frag_keyframe+empty_moov+default_base_moof+negative_cts_offsets",
        "pipe:1",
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
                if SYSTEM_STOPPED or await request.is_disconnected():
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
