import asyncio
import base64
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
import html
import inspect
import ipaddress
import json
import os
import re
import shutil
import socket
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
from urllib.parse import parse_qs, parse_qsl, unquote, urlencode, urljoin, urlparse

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
CHANNELS_FILE = DATA_DIR / "channels.json"
DEVICES_FILE = DATA_DIR / "devices.json"
PROGRESS_FILE = DATA_DIR / "device_progress.json"
DIALOG_STATE_FILE = DATA_DIR / "dialog_state.json"
OWNER_FILE = DATA_DIR / "owner.json"
STATE_FILE = DATA_DIR / "system_state.json"
SESSION_FILE = DATA_DIR / "ystream_bot"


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
MAX_PROXY_PLAYLIST_BYTES = 2 * 1024 * 1024
MAX_PROXY_SEGMENT_BYTES = 25 * 1024 * 1024
MAX_CONCURRENT_PLAY_PROCS = 3
DEVICE_ONLINE_TTL = 25
CLIENT_FAIL_COOLDOWN = 600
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

DEFAULT_CHANNELS = [
    {"num": 1, "id": "suntv", "short": "SUN", "bg": "#d92323", "name": "Sun TV", "type": "hls", "url": "https://offline.ystream.local/suntv/index.m3u8", "logo": "suntv.webp", "status": "offline", "client_failed": False, "failed_at": 0},
    {"num": 2, "id": "vijaytv", "short": "VIJAY", "bg": "#c2410c", "name": "Vijay TV", "type": "hls", "url": "https://da86m1sqpm3o0.cloudfront.net/28072023/smil:starvijayuk.smil/playlist.m3u8", "logo": "vijaytv.webp", "status": "online", "client_failed": False, "failed_at": 0},
    {"num": 3, "id": "zeetamil", "short": "ZEE", "bg": "#6d28d9", "name": "Zee Tamil HD", "type": "hls", "url": "https://da86m1sqpm3o0.cloudfront.net/28072023/smil:zeetamil1.smil/playlist.m3u8", "logo": "zeetamil.webp", "status": "online", "client_failed": False, "failed_at": 0},
    {"num": 4, "id": "colorstamil", "short": "COLORS", "bg": "#be185d", "name": "Colors Tamil HD", "type": "hls", "url": "https://da86m1sqpm3o0.cloudfront.net/28072023/smil:colorstamilhd11.smil/playlist.m3u8", "logo": "colorstamil.webp", "status": "online", "client_failed": False, "failed_at": 0},
    {"num": 5, "id": "vijaytakkar", "short": "TAKKAR", "bg": "#b91c1c", "name": "Vijay Takkar", "type": "dash", "url": "https://tglmp01.akamaized.net/out/v1/c1071012b73f4f189b202e1529e8f802/manifest.mpd", "logo": "vijaytakkar.webp", "status": "online", "client_failed": False, "failed_at": 0},
    {"num": 6, "id": "vendhartv", "short": "VENDHAR", "bg": "#0f766e", "name": "Vendhar TV", "type": "hls", "url": "https://mumt04.tangotv.in/m18aqlK4VENDHARTV/index.m3u8", "logo": "vendhartv.webp", "status": "online", "client_failed": False, "failed_at": 0},
    {"num": 7, "id": "rajtv", "short": "RAJ", "bg": "#1d4ed8", "name": "Raj TV", "type": "hls", "url": "https://livestream.rajtv.tv/hlslive/Admin/px08241087/live/RAJTV/master_1.m3u8", "logo": "rajtv.webp", "status": "online", "client_failed": False, "failed_at": 0},
    {"num": 8, "id": "makkaltv", "short": "MAKKAL", "bg": "#047857", "name": "Makkal TV", "type": "hls", "url": "https://5k8q87azdy4v-hls-live.wmncdn.net/MAKKAL/271ddf829afeece44d8732757fba1a66.sdp/playlist.m3u8", "logo": "makkaltv.webp", "status": "online", "client_failed": False, "failed_at": 0},
    {"num": 9, "id": "7smusic", "short": "7S", "bg": "#7e22ce", "name": "7S Music", "type": "hls", "url": "https://cdn.pishow.tv/ott/live/1257/master.m3u8", "logo": "7smusic.webp", "status": "online", "client_failed": False, "failed_at": 0},
    {"num": 10, "id": "isaiaruvi", "short": "ISAI", "bg": "#a21caf", "name": "Isaiaruvi", "type": "hls", "url": "https://segment.yuppcdn.net/140622/isaiaruvi/playlist.m3u8", "logo": "isaiaruvi.webp", "status": "online", "client_failed": False, "failed_at": 0},
    {"num": 11, "id": "newstamil24", "short": "NEWS24", "bg": "#dc2626", "name": "News Tamil 24x7", "type": "hls", "url": "https://streams.tangotv.in/NEWSTAMIL24X7/ORIGIN/index.m3u8", "logo": "newstamil24.webp", "status": "online", "client_failed": False, "failed_at": 0},
    {"num": 12, "id": "puthiyathalaimurai", "short": "PT", "bg": "#b91c1c", "name": "Puthiya Thalaimurai", "type": "hls", "url": "https://mumt07.tangotv.in/zHjX9OFlPUTHIYAEXPRESS/index.m3u8", "logo": "puthiyathalaimurai.webp", "status": "online", "client_failed": False, "failed_at": 0},
    {"num": 13, "id": "discoverytamil", "short": "DISC", "bg": "#0369a1", "name": "Discovery Tamil", "type": "dash-clearkey", "url": "https://login.bheem.tv/bpk-tv/22652/output/index.mpd", "kid": "c6cb0bcbeac25fb286fed851e41de38c", "key": "955c54f2cac8783fafccae5e5f9cdf8d", "logo": "discoverytamil.webp", "status": "online", "client_failed": False, "failed_at": 0},
]

for d in (DATA_DIR, CACHE_DIR, INGEST_DIR, SUB_STORE_DIR):
    d.mkdir(parents=True, exist_ok=True)

app = FastAPI(title="YStream Server")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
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
_DYN_LOCK = threading.Lock()
_DISK_WRITE_POOL = ThreadPoolExecutor(max_workers=1)
active_play_procs: OrderedDict[str, asyncio.subprocess.Process] = OrderedDict()
play_proc_lock = asyncio.Lock()
prewarm_sem = asyncio.Semaphore(1)
ingest_sem = asyncio.Semaphore(1)
msg_refresh_lock = asyncio.Lock()
msg_cache: dict[str, Message] = {}
MEM_BLOCK_CACHE: OrderedDict[tuple[str, int], bytes] = OrderedDict()
prewarm_tasks: dict[str, asyncio.Task] = {}
ingest_jobs: dict[str, dict] = {}
state_subscribers: set[asyncio.Queue] = set()
bulk_upload_buffers: dict[int, dict] = {}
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
    existing = read_json(CHANNELS_FILE, None)
    if not existing or not isinstance(existing, list) or any(not isinstance(c, dict) or "num" not in c for c in existing):
        write_json(CHANNELS_FILE, DEFAULT_CHANNELS)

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
DEVICES_MEM: dict[str, dict] = {k: v for k, v in (read_json(DEVICES_FILE, {}) or {}).items() if is_valid_device_record(k, v)}
_raw_prog = read_json(PROGRESS_FILE, {})
PROGRESS_MEM: dict[str, dict] = _raw_prog if isinstance(_raw_prog, dict) else {}
_raw_dlg = read_json(DIALOG_STATE_FILE, {})
bot_dialog_state: dict[str, dict] = {str(k): v for k, v in (_raw_dlg if isinstance(_raw_dlg, dict) else {}).items() if isinstance(v, dict)}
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
            try: q.get_nowait()
            except Exception: pass
        try: q.put_nowait(payload)
        except Exception: pass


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
    return {"mem_used_mb": mem_used_mb, "mem_total_mb": mem_total_mb, "disk_used_gb": disk_used_gb, "disk_total_gb": disk_total_gb}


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
    if diff < 10: return "Just now"
    if diff < 60: return f"{diff}s ago"
    if diff < 3600: return f"{diff // 60}m ago"
    if diff < 86400: return f"{diff // 3600}h ago"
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
                    if len(ext) < 8: break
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
        try: return raw.decode("utf-16")
        except Exception: pass
    for enc in ("utf-8-sig", "utf-8", "cp1252", "latin-1"):
        try: return raw.decode(enc)
        except Exception: continue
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
                try: p.unlink()
                except Exception: pass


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
                try: old_p.unlink()
                except Exception: pass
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

    r_media = (getattr(r_msg, "video", None) or getattr(r_msg, "document", None) or getattr(r_msg, "animation", None)) if r_msg else None
    if not r_media and chat_id:
        try:
            fetched = await tg_client.get_messages(chat_id, r_msg_id)
            if fetched:
                r_media = getattr(fetched, "video", None) or getattr(fetched, "document", None) or getattr(fetched, "animation", None)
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
    res = await asyncio.to_thread(attach_external_sub_to_item, str(target_item["id"]), label, vtt_text, str(doc.file_name or f"{label}.srt"))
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
    if did.startswith("tv_") or native_model or any(x in ua for x in ("smart-tv", "smarttv", "googletv", "android tv", "tizen", "webos", "bravia", "mitv", "aft")):
        return "Android TV / Smart TV"
    if did.startswith("mob_") or any(x in ua for x in ("mobile", "iphone", "ipad", "android")):
        return "Mobile Phone / Tablet"
    return "Desktop / Web Browser"


def detect_device_name(user_agent: str, client_model: str = "", platform: str = "", device_id: str = "") -> str:
    cm = re.sub(r"\s+", " ", str(client_model or "")).strip()
    if cm and cm.upper() != "K" and cm.lower() not in ("unknown", "android", "generic", "sdk", "device"):
        low_cm = cm.lower()
        if "mitv" in low_cm or "mibox" in low_cm: return truncate_text(f"Xiaomi TV ({cm})", 28)
        if re.match(r"^(21|22|23|24|25)\d{4,}", cm) or "redmi" in low_cm or "poco" in low_cm: return truncate_text(f"Xiaomi/Redmi ({cm})", 28)
        if cm.upper().startswith("SM-"): return truncate_text(f"Samsung ({cm})", 28)
        if cm.upper().startswith(("RMX", "CPH", "V2", "LE2", "NE2")): return truncate_text(f"Android ({cm})", 28)
        return truncate_text(cm, 28)
    ua = str(user_agent or "")
    m = re.search(r";\s*([^;()]+?)\s+Build/", ua)
    if m:
        raw_model = m.group(1).strip()
        if raw_model.upper() != "K" and raw_model.lower() not in ("android", "unknown"):
            low_m = raw_model.lower()
            if "mitv" in low_m or "mibox" in low_m or "xiaomi" in low_m: return truncate_text(f"Xiaomi TV ({raw_model})", 28)
            if "bravia" in low_m: return truncate_text(f"Sony TV ({raw_model})", 28)
            if "aft" in low_m: return truncate_text(f"Fire TV ({raw_model})", 28)
            if "shield" in low_m: return "NVIDIA Shield TV"
            return truncate_text(raw_model, 28)
    low_ua = ua.lower()
    browser = "Edge" if "edg/" in low_ua else ("Opera" if ("opr/" in low_ua or "opera" in low_ua) else ("Firefox" if "firefox/" in low_ua else ("Chrome" if ("chrome/" in low_ua or "crios/" in low_ua) else ("Safari" if "safari/" in low_ua else ""))))
    if str(device_id).startswith("tv_"): return "Android TV App"
    if "tizen" in low_ua or "samsung" in low_ua: return "Samsung Smart TV"
    if "webos" in low_ua or "lg netcast" in low_ua: return "LG webOS TV"
    if "android tv" in low_ua or "googletv" in low_ua or "aft" in low_ua: return "Android TV"
    if "iphone" in low_ua: return f"Apple iPhone ({browser})" if browser else "Apple iPhone"
    if "ipad" in low_ua: return f"Apple iPad ({browser})" if browser else "Apple iPad"
    if "android" in low_ua: return f"Android Phone ({browser})" if browser else "Android Phone"
    if "windows" in low_ua: return f"Windows PC ({browser})" if browser else "Windows PC"
    if "macintosh" in low_ua or "mac os" in low_ua: return f"MacBook / Mac ({browser})" if browser else "MacBook / Mac"
    if "linux" in low_ua: return f"Linux PC ({browser})" if browser else "Linux Browser"
    plat = str(platform or "").strip()
    return truncate_text(f"{plat} ({browser})" if browser else plat, 28) if plat else "Smart TV / Web"


def record_device_activity(device_id: str, user_agent: str = "", client_model: str = "", platform: str = "", activity: Optional[str] = None, playing: Optional[str] = None, media_num: Optional[int] = None) -> tuple[Optional[dict], bool]:
    clean_id = re.sub(r"[^a-zA-Z0-9_-]", "", str(device_id or ""))[:64]
    if len(clean_id) < 6:
        return None, False
    now, rec = time.time(), DEVICES_MEM.get(clean_id)
    ua_clean, model_clean, plat_clean = str(user_agent or "").strip(), str(client_model or "").strip(), str(platform or "").strip()
    num_clean = max(0, int(media_num or 0)) if media_num is not None else 0
    state_changed = False
    if not isinstance(rec, dict):
        rec = {
            "device_id": clean_id, "name": detect_device_name(ua_clean, model_clean, plat_clean, clean_id),
            "device_type": classify_device_type(clean_id, ua_clean, model_clean), "user_agent": ua_clean[:240],
            "client_model": model_clean[:60], "created_at": int(now), "last_seen": now, "explicit_offline": False,
            "activity": activity if activity in ("live", "yplay", "idle") else "idle",
            "media_num": num_clean, "playing": truncate_text(playing, 64) if playing else "",
        }
        DEVICES_MEM[clean_id] = rec
        state_changed = True
    else:
        if ua_clean: rec["user_agent"] = ua_clean[:240]
        if model_clean and model_clean.upper() != "K": rec["client_model"] = model_clean[:60]
        cur_name = str(rec.get("name") or "")
        if (model_clean and model_clean.upper() != "K") or cur_name in ("Device", "K", "Smart TV / Web", "Android Phone", "Android Phone (Chrome)", "Android TV", "Windows PC", "Windows PC (Chrome)") or not cur_name:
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
    return sum(1 for k, d in DEVICES_MEM.items() if is_valid_device_record(k, d) and not d.get("explicit_offline", False) and (now - float(d.get("last_seen") or 0)) <= DEVICE_ONLINE_TTL)


def build_device_dashboard_text() -> tuple[str, InlineKeyboardMarkup]:
    devices = get_devices_ordered()
    lines = ["<b>📱 Device Management</b>", f"Total: <code>{len(devices)}</code>  |  Online: <code>{sum(1 for d in devices if d.get('is_online'))}</code>  |  <code>{fmt_clock_now()}</code>\n"]
    if not devices:
        lines.append("<i>No devices have opened the app or website yet.</i>")
        return "\n".join(lines), InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh", callback_data="dev:refresh")]])
    rows = ["No. | Device Name     | St | Md | #", "----+-----------------+----+----+---"]
    for d in devices:
        act, m_num = d.get("activity") or "idle", int(d.get("media_num") or 0)
        rows.append(f"{str(d.get('num', 0)).ljust(3)} | {truncate_text(d.get('name') or 'Smart TV / Web', 15).ljust(15)} | {'🟢' if d.get('is_online') else '🔴'} | {'🎬' if act == 'yplay' else ('📺' if act == 'live' else '💤')} | {str(m_num) if m_num > 0 else '-'}")
    lines.append(f"<pre>{html.escape(chr(10).join(rows))}</pre>")
    return "\n".join(lines), InlineKeyboardMarkup([
        [InlineKeyboardButton("ℹ️ Details", callback_data="dev:info_prompt"), InlineKeyboardButton("🗑 Remove", callback_data="dev:remove_prompt")],
        [InlineKeyboardButton("🔄 Refresh", callback_data="dev:refresh")],
    ])
# === PASTE PART 2 RIGHT BELOW THIS LINE ===
import gzip
import zlib

# =============================================================================
# DYNAMIC CHANNEL RESOLVER — Multi-Source Fallback, Embed Referer, CF Detection
# =============================================================================
DYNAMIC_CACHE: dict[str, dict] = {}
DYNAMIC_LAST_NUME: dict[str, str] = {}
DYNAMIC_DIAG: dict[str, dict] = {}
DYNAMIC_CACHE_TTL = 300
DYNAMIC_FAIL_COOLDOWN = 60
DYNAMIC_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
CF_WORKER_URL = os.getenv(
    "WORKER_URL", "https://ystream.hiddencreator-account.workers.dev"
).strip().rstrip("/")
CF_HEALTH_CACHE: dict = {"updated_at": 0.0, "worker": None, "tunnel": None}
_CF_LOCK = threading.Lock()


def _is_safe_public_url(url: str) -> bool:
    """Allow only public http/https targets (blocks loopback, private, link-local, metadata IPs)."""
    try:
        p = urlparse(str(url or "").strip())
        if p.scheme not in ("http", "https") or not p.hostname:
            return False
        host = p.hostname.strip().lower().rstrip(".")
        if not host or host == "localhost" or host.endswith((".local", ".internal")):
            return False
        try:
            ip = ipaddress.ip_address(host)
            return not (
                ip.is_private or ip.is_loopback or ip.is_link_local
                or ip.is_multicast or ip.is_reserved or ip.is_unspecified
            )
        except ValueError:
            pass
        infos = socket.getaddrinfo(host, None)
        if not infos:
            return False
        for info in infos:
            ip = ipaddress.ip_address(info[4][0])
            if (
                ip.is_private or ip.is_loopback or ip.is_link_local
                or ip.is_multicast or ip.is_reserved or ip.is_unspecified
            ):
                return False
        return True
    except Exception:
        return False


class _SafeRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not _is_safe_public_url(newurl):
            raise urllib.error.URLError("Blocked unsafe redirect target")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


_SAFE_OPENER = urllib.request.build_opener(_SafeRedirectHandler())


def _decode_http_bytes(raw: bytes, headers) -> bytes:
    """Safely decompress gzip/deflate bodies if upstream ignores Accept-Encoding."""
    if not raw:
        return raw
    enc = ""
    try:
        enc = str(headers.get("Content-Encoding") or "").lower()
    except Exception:
        enc = ""
    if "gzip" in enc or raw[:2] == b"\x1f\x8b":
        try:
            return gzip.decompress(raw)
        except Exception:
            return raw
    if "deflate" in enc:
        try:
            return zlib.decompress(raw)
        except Exception:
            try:
                return zlib.decompress(raw, -zlib.MAX_WBITS)
            except Exception:
                return raw
    return raw


def _is_cf_challenge(status_code: int, body_text: str, headers=None) -> bool:
    """Detect Cloudflare JS/Turnstile/bot challenge pages and Argo tunnel errors."""
    low_body = (body_text or "")[:6000].lower()
    hdr_mitigated = ""
    hdr_server = ""
    if headers is not None:
        try:
            hdr_mitigated = str(headers.get("cf-mitigated") or "").lower()
            hdr_server = str(headers.get("server") or "").lower()
        except Exception:
            pass
    if "challenge" in hdr_mitigated:
        return True
    cf_markers = (
        "just a moment...",
        "attention required! | cloudflare",
        "cf-browser-verification",
        "/cdn-cgi/challenge-platform/",
        "challenges.cloudflare.com/turnstile",
        "_cf_chl_opt",
        "checking your browser before accessing",
    )
    if any(m in low_body for m in cf_markers):
        return True
    if status_code in (403, 503) and "cloudflare" in hdr_server and "<html" in low_body:
        if "captcha" in low_body or "ray id" in low_body or "enable javascript" in low_body:
            return True
    return False


def _fmt_http_error(stage: str, status_code: int, body_text: str, headers=None) -> str:
    if _is_cf_challenge(status_code, body_text, headers):
        return f"{stage} HTTP {status_code} (CF Block)"
    if status_code == 530 or "error code: 1033" in (body_text or "").lower():
        return f"{stage} HTTP {status_code} (Tunnel Down)"
    return f"{stage} HTTP {status_code}"


def _fmt_net_exc(stage: str, exc: Exception) -> str:
    if isinstance(exc, urllib.error.HTTPError):
        body = ""
        try:
            body = _decode_http_bytes(exc.read(4096), exc.headers).decode("utf-8", errors="ignore")
        except Exception:
            pass
        return _fmt_http_error(stage, int(exc.code or 0), body, exc.headers)
    if isinstance(exc, (TimeoutError, socket.timeout)) or "timed out" in str(exc).lower():
        return f"{stage} timeout"
    return f"{stage} err: {truncate_text(str(exc), 48)}"


def _url_origin(url: str) -> str:
    try:
        p = urlparse(str(url or "").strip())
        if p.scheme in ("http", "https") and p.netloc:
            return f"{p.scheme}://{p.netloc}"
    except Exception:
        pass
    return ""


def _sign_proxy_url(channel_num: int, abs_url: str) -> str:
    msg = f"{channel_num}|{abs_url}".encode("utf-8")
    return hmac.new(BOT_TOKEN.encode("utf-8"), msg, hashlib.sha256).hexdigest()[:16]


def _verify_proxy_sig(channel_num: int, abs_url: str, sig: str) -> bool:
    if not sig:
        return False
    return hmac.compare_digest(_sign_proxy_url(channel_num, abs_url), str(sig))


def _decode_proxy_url(u: str) -> str:
    raw = str(u or "").strip()
    pad = "=" * (-len(raw) % 4)
    return base64.urlsafe_b64decode((raw + pad).encode("ascii")).decode("utf-8")


def _encode_proxy_url(abs_url: str) -> str:
    return base64.urlsafe_b64encode(abs_url.encode("utf-8")).decode("ascii").rstrip("=")


def _dyn_site_base(resolver: dict) -> str:
    site = str(resolver.get("site") or "").strip().rstrip("/")
    if not site:
        return ""
    if site.startswith(("http://", "https://")):
        return site
    return f"https://{site}"


def _dyn_referer(resolver: dict) -> str:
    base = _dyn_site_base(resolver)
    return f"{base}/" if base else ""


def _dyn_channel_key(resolver: dict) -> str:
    return f"{resolver.get('site', '')}|{resolver.get('post_id', '')}"


def _dyn_key(resolver: dict, nume: str = "1") -> str:
    return hashlib.md5(f"{_dyn_channel_key(resolver)}|{nume}".encode("utf-8")).hexdigest()


def _set_dyn_diag(resolver: Optional[dict], ok: bool, reason: str, active_source: str = ""):
    if not isinstance(resolver, dict):
        return
    ch_key = _dyn_channel_key(resolver)
    with _DYN_LOCK:
        DYNAMIC_DIAG[ch_key] = {
            "ok": bool(ok),
            "reason": truncate_text(reason, 120),
            "active_source": active_source,
            "updated_at": int(time.time()),
        }


def _get_dyn_diag(resolver: Optional[dict]) -> dict:
    if not isinstance(resolver, dict):
        return {}
    ch_key = _dyn_channel_key(resolver)
    with _DYN_LOCK:
        return dict(DYNAMIC_DIAG.get(ch_key) or {})


def _clear_dynamic_cache(resolver: Optional[dict]):
    if not isinstance(resolver, dict):
        return
    ch_key = _dyn_channel_key(resolver)
    sources = resolver.get("sources") or [{"nume": str(resolver.get("nume") or "1")}]
    with _DYN_LOCK:
        DYNAMIC_LAST_NUME.pop(ch_key, None)
        DYNAMIC_DIAG.pop(ch_key, None)
        for src in sources:
            if isinstance(src, dict):
                DYNAMIC_CACHE.pop(_dyn_key(resolver, str(src.get("nume") or "1")), None)
        DYNAMIC_CACHE.pop(_dyn_key(resolver, str(resolver.get("nume") or "1")), None)


def is_static_stream_url(url: str) -> bool:
    path_low = urlparse(str(url or "")).path.lower()
    return path_low.endswith((".m3u8", ".mpd", ".ts", ".flv", ".mp4", ".mkv", ".webm"))


def is_dynamic_page_url(raw_url: str, kid: str = "") -> bool:
    """Detect dynamic channel webpage URLs without misclassifying static /live/.../master.m3u8 links."""
    if kid or not raw_url:
        return False
    p = urlparse(str(raw_url).strip())
    if p.scheme not in ("http", "https") or not p.netloc:
        return False
    if is_static_stream_url(raw_url):
        return False
    path_low = p.path.lower()
    return any(seg in path_low for seg in ("/live/", "/tv/", "/channel/"))


def extract_token_expiry(url: str) -> Optional[int]:
    try:
        if not url:
            return None
        qs = parse_qs(urlparse(url).query)
        ts_list: list[int] = []
        for tok in qs.get("token") or []:
            for part in tok.split("-"):
                if part.isdigit() and 10 <= len(part) <= 11:
                    ts = int(part)
                    if 1_000_000_000 < ts < 4_000_000_000:
                        ts_list.append(ts)
        if ts_list:
            return max(ts_list)
        for k in ("exp", "expires"):
            for val in qs.get(k) or []:
                if val.isdigit() and 10 <= len(val) <= 11:
                    ts = int(val)
                    if 1_000_000_000 < ts < 4_000_000_000:
                        return ts
        return None
    except Exception:
        return None


def is_link_expired(url: str, buffer_sec: int = 60) -> bool:
    exp = extract_token_expiry(url)
    if not exp:
        return False
    return time.time() >= (exp - buffer_sec)


def replace_token_in_url(target_url: str, fresh_base: str) -> str:
    """Replace an expired token= param only if hosts match (prevents cross-CDN token mismatch)."""
    p_tgt = urlparse(target_url)
    p_fresh = urlparse(fresh_base)
    if p_tgt.netloc.lower() != p_fresh.netloc.lower():
        return target_url
    fresh_tokens = parse_qs(p_fresh.query).get("token")
    if not fresh_tokens:
        return target_url
    fresh_tok = fresh_tokens[0]
    pairs = parse_qsl(p_tgt.query, keep_blank_values=True)
    replaced = False
    new_pairs = []
    for k, v in pairs:
        if k == "token":
            new_pairs.append((k, fresh_tok))
            replaced = True
        else:
            new_pairs.append((k, v))
    if not replaced:
        new_pairs.append(("token", fresh_tok))
    return p_tgt._replace(query=urlencode(new_pairs)).geturl()


def _dyn_http_ex(
    url: str,
    method: str = "GET",
    data: Optional[dict] = None,
    timeout: int = 10,
    headers_extra: Optional[dict] = None,
    stage: str = "HTTP",
) -> tuple[Optional[str], int, str, object]:
    """Perform SSRF-safe HTTP call returning (body_text, status_code, error_reason, headers)."""
    if not _is_safe_public_url(url):
        return None, 0, f"{stage} blocked URL", None
    headers = {"User-Agent": DYNAMIC_UA, "Accept": "*/*"}
    if headers_extra:
        headers.update(headers_extra)
    body_bytes = None
    if method.upper() == "POST":
        headers.setdefault("Content-Type", "application/x-www-form-urlencoded; charset=UTF-8")
        body_bytes = urlencode(data or {}).encode("utf-8")
    try:
        req = urllib.request.Request(url, data=body_bytes, headers=headers, method=method.upper())
        with _SAFE_OPENER.open(req, timeout=timeout) as r:
            status = int(getattr(r, "status", 200) or 200)
            raw = _decode_http_bytes(r.read(MAX_PROXY_PLAYLIST_BYTES), r.headers)
            txt = raw.decode("utf-8", errors="ignore")
            if _is_cf_challenge(status, txt, r.headers):
                return txt, status, _fmt_http_error(stage, status, txt, r.headers), r.headers
            return txt, status, "", r.headers
    except urllib.error.HTTPError as e:
        raw_err = b""
        try:
            raw_err = _decode_http_bytes(e.read(8192), e.headers)
        except Exception:
            pass
        txt_err = raw_err.decode("utf-8", errors="ignore")
        return txt_err, int(e.code or 0), _fmt_http_error(stage, int(e.code or 0), txt_err, e.headers), e.headers
    except Exception as exc:
        return None, 0, _fmt_net_exc(stage, exc), None


def _extract_html_attr(attrs: str, name: str) -> str:
    m = re.search(rf"\b{re.escape(name)}\s*=\s*(?:['\"]([^'\"]+)['\"]|([^\s>]+))", attrs, re.IGNORECASE)
    if not m:
        return ""
    return html.unescape(m.group(1) or m.group(2) or "").strip()


def _normalize_stream_candidate(raw: str, base_url: str) -> Optional[str]:
    cand = html.unescape(str(raw or "").replace("\\/", "/")).strip().strip("'\"` ")
    if not cand:
        return None
    if cand.startswith("//"):
        cand = f"https:{cand}"
    elif cand.startswith("/"):
        cand = urljoin(base_url, cand)
    if not cand.startswith(("http://", "https://")):
        return None
    path_low = urlparse(cand).path.lower()
    if not (".m3u8" in path_low or ".mpd" in path_low):
        return None
    if any(bad in path_low for bad in (".js", ".css", ".png", ".jpg", ".jpeg", ".webp", ".svg")):
        return None
    return cand if _is_safe_public_url(cand) else None


def _extract_stream_url_from_text(text: str, base_url: str) -> Optional[str]:
    """Extract HLS/DASH URL from plain HTML, escaped JSON, protocol-relative URLs, query params, or atob()."""
    if not text:
        return None
    candidates: list[str] = []
    variants = [text, html.unescape(text).replace("\\/", "/")]

    # Include percent-decoded text for query-embedded URLs (e.g. ?file=https%3A%2F%2F...)
    if "%3a%2f%2f" in variants[1].lower():
        variants.append(unquote(variants[1]))

    # Include simple base64 atob("...") payloads found inside player scripts
    for b64_m in re.finditer(r"atob\s*\(\s*['\"]([A-Za-z0-9+/=_-]{16,})['\"]\s*\)", variants[1]):
        b64_raw = b64_m.group(1)
        pad = "=" * (-len(b64_raw) % 4)
        try:
            decoded = base64.b64decode(b64_raw + pad).decode("utf-8", errors="ignore")
            if ".m3u8" in decoded.lower() or ".mpd" in decoded.lower():
                variants.append(decoded.replace("\\/", "/"))
        except Exception:
            pass

    patterns = (
        r'["\'`]((?:https?:)?//[^"\'`\s<>\\]+\.(?:m3u8|mpd)[^"\'`\s<>\\]*)["\'`]',
        r'(?:file|source|src|hls|url|manifest|stream)\s*[:=]\s*["\'`]?((?:https?:)?//[^"\'`\s<>,;)]+\.(?:m3u8|mpd)[^"\'`\s<>,;)]*)',
        r'((?:https?:)?//[^\s"\'`<>\\]+\.(?:m3u8|mpd)(?:\?[^\s"\'`<>\\]*)?)',
    )
    for blob in variants:
        for pat in patterns:
            for m in re.finditer(pat, blob, re.IGNORECASE):
                norm = _normalize_stream_candidate(m.group(1), base_url)
                if norm and norm not in candidates:
                    candidates.append(norm)
    if not candidates:
        return None
    # Prefer .m3u8 master/media URLs first, then .mpd
    for c in candidates:
        if ".m3u8" in urlparse(c).path.lower():
            return c
    return candidates[0]


def _build_header_candidates(resolver: dict, entry: Optional[dict] = None) -> list[tuple[str, str]]:
    """Build deduplicated (Referer, Origin) tuples preferring the embed page, then site root."""
    out: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()

    def _add(ref: str, orig: str = ""):
        r_clean = str(ref or "").strip()
        o_clean = str(orig or _url_origin(r_clean)).strip()
        pair = (r_clean, o_clean)
        if pair not in seen:
            seen.add(pair)
            out.append(pair)

    if isinstance(entry, dict):
        if entry.get("working_referer") or entry.get("working_origin"):
            _add(str(entry.get("working_referer") or ""), str(entry.get("working_origin") or ""))
        if entry.get("embed_url"):
            _add(str(entry["embed_url"]), str(entry.get("embed_origin") or _url_origin(entry["embed_url"])))
    base = _dyn_site_base(resolver)
    page_url = str(resolver.get("page_url") or "").strip()
    if base:
        _add(f"{base}/", base)
    if page_url:
        _add(page_url, _url_origin(page_url) or base)
    _add("", "")
    return out


def _read_upstream_sync(
    url: str,
    referer: str,
    origin: str,
    timeout: int,
    max_bytes: int,
    range_header: str = "",
) -> tuple[bytes, str, int, object]:
    if not _is_safe_public_url(url):
        raise ValueError("Unsafe upstream URL")
    headers = {"User-Agent": DYNAMIC_UA, "Accept": "*/*"}
    if referer:
        headers["Referer"] = referer
    if origin:
        headers["Origin"] = origin
    if range_header:
        headers["Range"] = range_header
    req = urllib.request.Request(url, headers=headers)
    with _SAFE_OPENER.open(req, timeout=timeout) as r:
        status = int(getattr(r, "status", 200) or 200)
        raw = r.read(max_bytes + 1)
        if len(raw) > max_bytes:
            raise ValueError("Upstream response exceeded safety limit")
        data = _decode_http_bytes(raw, r.headers)
        ctype = str(r.headers.get("Content-Type") or "").split(";")[0].strip()
        return data, ctype, status, r.headers


def resolve_dynamic_source_sync(
    site: str,
    post_id: str,
    nume: str,
    page_slug: str = "",
    page_url: str = "",
    dtype: str = "movie",
) -> tuple[Optional[dict], str]:
    """Run DooPlay AJAX -> Embed HTML -> stream URL extraction, returning exact failure reason."""
    if not site or not post_id:
        return None, "Missing site/post_id"
    base = site.rstrip("/") if site.startswith(("http://", "https://")) else f"https://{site.rstrip('/')}"
    ref_page = page_url.strip() or (f"{base}/live/{page_slug}/" if page_slug else f"{base}/")
    ajax_headers = {"Referer": ref_page, "Origin": base, "X-Requested-With": "XMLHttpRequest"}

    body, status, err, hdrs = _dyn_http_ex(
        f"{base}/wp-admin/admin-ajax.php",
        method="POST",
        data={"action": "doo_player_ajax", "post": post_id, "nume": nume, "type": dtype or "movie"},
        timeout=10,
        headers_extra=ajax_headers,
        stage="AJAX",
    )
    if err or not body:
        return None, err or f"AJAX empty (HTTP {status})"

    embed_url = ""
    try:
        parsed_json = json.loads(body)
        if isinstance(parsed_json, dict):
            embed_url = str(parsed_json.get("embed_url") or "")
    except Exception:
        m = re.search(r'"embed_url"\s*:\s*"([^"]+)"', body)
        embed_url = m.group(1) if m else ""
    embed_url = html.unescape(embed_url.replace("\\/", "/")).strip()
    if not embed_url:
        m_if = re.search(r"<iframe[^>]+src=['\"]([^'\"]+)['\"]", body, re.IGNORECASE)
        embed_url = html.unescape(m_if.group(1)).strip() if m_if else ""
    if not embed_url:
        # Check if AJAX body itself already contains a direct stream URL
        direct_in_ajax = _extract_stream_url_from_text(body, base)
        if direct_in_ajax:
            return {
                "url": direct_in_ajax,
                "embed_url": ref_page,
                "embed_origin": base,
                "site_referer": f"{base}/",
                "site_origin": base,
            }, ""
        if _is_cf_challenge(status, body, hdrs):
            return None, _fmt_http_error("AJAX", status, body, hdrs)
        return None, "AJAX missing embed_url"

    if embed_url.startswith("//"):
        embed_url = f"https:{embed_url}"
    elif embed_url.startswith("/"):
        embed_url = urljoin(base, embed_url)

    # Check if embed_url itself is or carries the stream URL
    if is_static_stream_url(embed_url):
        if not _is_safe_public_url(embed_url):
            return None, "Unsafe stream URL"
        return {
            "url": embed_url,
            "embed_url": ref_page,
            "embed_origin": base,
            "site_referer": f"{base}/",
            "site_origin": base,
        }, ""

    if not _is_safe_public_url(embed_url):
        return None, "Embed URL blocked/invalid"

    qs_stream = _extract_stream_url_from_text(unquote(embed_url), embed_url)
    if qs_stream:
        return {
            "url": qs_stream,
            "embed_url": embed_url,
            "embed_origin": _url_origin(embed_url) or base,
            "site_referer": f"{base}/",
            "site_origin": base,
        }, ""

    embed_html, e_status, e_err, e_hdrs = _dyn_http_ex(
        embed_url,
        method="GET",
        timeout=10,
        headers_extra={"Referer": ref_page, "Origin": base},
        stage="Embed",
    )
    if e_err or not embed_html:
        return None, e_err or f"Embed empty (HTTP {e_status})"

    stream_url = _extract_stream_url_from_text(embed_html, embed_url)
    final_embed_url = embed_url

    # Follow one nested iframe if wrapper embed page hides the real player frame
    if not stream_url:
        m_nested = re.search(r"<iframe[^>]+src=['\"]([^'\"]+)['\"]", embed_html, re.IGNORECASE)
        if m_nested:
            nested_url = html.unescape(m_nested.group(1)).strip()
            if nested_url.startswith("//"):
                nested_url = f"https:{nested_url}"
            elif nested_url.startswith("/"):
                nested_url = urljoin(embed_url, nested_url)
            if nested_url != embed_url and _is_safe_public_url(nested_url):
                if is_static_stream_url(nested_url):
                    stream_url = nested_url
                else:
                    n_html, _, n_err, _ = _dyn_http_ex(
                        nested_url,
                        method="GET",
                        timeout=10,
                        headers_extra={"Referer": embed_url, "Origin": _url_origin(embed_url) or base},
                        stage="Embed2",
                    )
                    if n_err:
                        return None, n_err
                    if n_html:
                        stream_url = _extract_stream_url_from_text(n_html, nested_url)
                        final_embed_url = nested_url

    if not stream_url:
        if _is_cf_challenge(e_status, embed_html, e_hdrs):
            return None, _fmt_http_error("Embed", e_status, embed_html, e_hdrs)
        return None, "Embed regex miss (no m3u8/mpd)"

    return {
        "url": stream_url,
        "embed_url": final_embed_url,
        "embed_origin": _url_origin(final_embed_url) or base,
        "site_referer": f"{base}/",
        "site_origin": base,
    }, ""


def verify_playable_with_ffprobe_sync(
    url: str,
    timeout: int = 12,
    referer: str = "",
    origin: str = "",
) -> tuple[bool, str]:
    """Run ffprobe with Referer/Origin and relaxed timeouts; return (ok, err_reason)."""
    try:
        cmd = ["ffprobe", "-v", "error", "-user_agent", DYNAMIC_UA]
        hdr_lines: list[str] = []
        if referer:
            hdr_lines.append(f"Referer: {referer}")
        if origin:
            hdr_lines.append(f"Origin: {origin}")
        if hdr_lines:
            cmd.extend(["-headers", "\r\n".join(hdr_lines) + "\r\n"])
        cmd.extend([
            "-rw_timeout", "8000000",
            "-analyzeduration", "3000000",
            "-probesize", "1500000",
            "-show_entries", "stream=codec_type",
            "-of", "json",
            url,
        ])
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=timeout)
        if proc.returncode != 0:
            err_line = truncate_text((proc.stderr or "").strip().splitlines()[-1] if proc.stderr else f"exit {proc.returncode}", 64)
            return False, f"ffprobe: {err_line}"
        streams = json.loads(proc.stdout or "{}").get("streams") or []
        ok = any(isinstance(s, dict) and s.get("codec_type") in ("video", "audio") for s in streams)
        return (True, "OK") if ok else (False, "ffprobe: no audio/video stream")
    except subprocess.TimeoutExpired:
        return False, "ffprobe timeout"
    except Exception as exc:
        return False, f"ffprobe err: {truncate_text(str(exc), 48)}"


def _verify_hls_manifest_and_segment_sync(
    url: str,
    header_candidates: list[tuple[str, str]],
) -> tuple[bool, str, str, str, str]:
    """Verify HLS/DASH manifest + sample first segment bytes; return (ok, note, used_url, work_ref, work_orig)."""
    low_path = urlparse(url).path.lower()
    last_err = "CDN unreachable"
    manifest_text = ""
    used_url = url
    work_ref = ""
    work_orig = ""

    for ref, orig in header_candidates:
        try:
            data, ctype, status, hdrs = _read_upstream_sync(url, ref, orig, timeout=8, max_bytes=MAX_PROXY_PLAYLIST_BYTES)
            txt = data.decode("utf-8", errors="ignore").lstrip("\ufeff")
            if _is_cf_challenge(status, txt, hdrs):
                last_err = _fmt_http_error("CDN", status, txt, hdrs)
                continue
            if ".mpd" in low_path:
                if "<MPD" in txt or "urn:mpeg:dash" in txt.lower():
                    manifest_text, work_ref, work_orig = txt, ref, orig
                    break
                last_err = "Invalid MPD manifest"
                continue
            if "#EXTM3U" in txt:
                manifest_text, work_ref, work_orig = txt, ref, orig
                break
            last_err = f"CDN non-HLS ({truncate_text(ctype or 'unknown', 24)})"
        except Exception as exc:
            last_err = _fmt_net_exc("CDN", exc)
            continue

    if not manifest_text:
        return False, last_err, used_url, "", ""

    if ".mpd" in low_path:
        ff_ok, ff_note = verify_playable_with_ffprobe_sync(url, timeout=12, referer=work_ref, origin=work_orig)
        if ff_ok:
            return True, "OK", url, work_ref, work_orig
        return False, ff_note, url, work_ref, work_orig

    # Follow first master-playlist variant if present
    cur_manifest = manifest_text
    cur_base = url
    first_uri = ""
    for line in cur_manifest.splitlines():
        ln = line.strip()
        if ln and not ln.startswith("#"):
            first_uri = urljoin(cur_base, ln)
            break

    if first_uri and ".m3u8" in urlparse(first_uri).path.lower():
        try:
            sub_data, _, sub_status, sub_hdrs = _read_upstream_sync(first_uri, work_ref, work_orig, timeout=8, max_bytes=MAX_PROXY_PLAYLIST_BYTES)
            sub_txt = sub_data.decode("utf-8", errors="ignore").lstrip("\ufeff")
            if _is_cf_challenge(sub_status, sub_txt, sub_hdrs):
                return False, _fmt_http_error("Sub-M3U8", sub_status, sub_txt, sub_hdrs), first_uri, work_ref, work_orig
            if "#EXTM3U" not in sub_txt:
                return False, "Sub-M3U8 missing #EXTM3U", first_uri, work_ref, work_orig
            cur_manifest = sub_txt
            cur_base = first_uri
            used_url = first_uri
        except Exception as exc:
            return False, _fmt_net_exc("Sub-M3U8", exc), first_uri, work_ref, work_orig

    if "SAMPLE-AES" in cur_manifest:
        return False, "DRM SAMPLE-AES unsupported", used_url, work_ref, work_orig

    # Tiny byte-range probe on the first segment (never downloads full .ts)
    seg_uri = ""
    for line in cur_manifest.splitlines():
        ln = line.strip()
        if ln and not ln.startswith("#"):
            seg_uri = urljoin(cur_base, ln)
            break

    seg_ok = False
    if seg_uri and _is_safe_public_url(seg_uri):
        try:
            headers = {"User-Agent": DYNAMIC_UA, "Accept": "*/*", "Range": "bytes=0-1023"}
            if work_ref:
                headers["Referer"] = work_ref
            if work_orig:
                headers["Origin"] = work_orig
            req = urllib.request.Request(seg_uri, headers=headers)
            with _SAFE_OPENER.open(req, timeout=8) as r:
                s_status = int(getattr(r, "status", 200) or 200)
                s_ctype = str(r.headers.get("Content-Type") or "").lower()
                sample = r.read(1024)
                if s_status in (200, 206) and sample and "text/html" not in s_ctype:
                    seg_ok = True
                else:
                    return False, _fmt_http_error("Seg", s_status, sample.decode("utf-8", errors="ignore"), r.headers), used_url, work_ref, work_orig
        except Exception as exc:
            return False, _fmt_net_exc("Seg", exc), used_url, work_ref, work_orig

    ff_ok, ff_note = verify_playable_with_ffprobe_sync(used_url, timeout=12, referer=work_ref, origin=work_orig)
    if ff_ok:
        return True, "OK", used_url, work_ref, work_orig
    if seg_ok and "timeout" in ff_note.lower():
        return True, "OK (ffprobe slow)", used_url, work_ref, work_orig
    return (True, f"OK ({ff_note})", used_url, work_ref, work_orig) if seg_ok else (False, ff_note, used_url, work_ref, work_orig)


def _ordered_sources(resolver: dict) -> list[dict]:
    default_type = str(resolver.get("type") or "movie").strip()
    raw_sources = resolver.get("sources")
    sources = raw_sources if isinstance(raw_sources, list) and raw_sources else [
        {"nume": str(resolver.get("nume") or "1"), "label": "Main", "type": default_type}
    ]
    ch_key = _dyn_channel_key(resolver)
    with _DYN_LOCK:
        last_working = DYNAMIC_LAST_NUME.get(ch_key, "")
    return sorted(
        [s for s in sources if isinstance(s, dict)],
        key=lambda s: 0 if str(s.get("nume") or "1") == last_working else 1,
    )


def probe_dynamic_channel_sync(resolver: dict) -> tuple[str, str, str]:
    """Probe ALL dynamic sources with real fallback; cache ONLY a source that actually passes."""
    if not isinstance(resolver, dict):
        return "offline", "Missing resolver", ""
    site = str(resolver.get("site") or "").strip()
    post_id = str(resolver.get("post_id") or "").strip()
    page_slug = str(resolver.get("page_slug") or "").strip()
    page_url = str(resolver.get("page_url") or "").strip()
    default_type = str(resolver.get("type") or "movie").strip()
    ch_key = _dyn_channel_key(resolver)
    sources = _ordered_sources(resolver)
    reasons: list[str] = []
    now = time.time()

    for idx, src in enumerate(sources, start=1):
        nume = str(src.get("nume") or "1")
        label = str(src.get("label") or f"S{idx}")
        src_type = str(src.get("type") or default_type or "movie")
        key = _dyn_key(resolver, nume)

        entry, res_err = resolve_dynamic_source_sync(site, post_id, nume, page_slug, page_url, src_type)
        if not entry:
            with _DYN_LOCK:
                DYNAMIC_CACHE[key] = {"url": "", "expires_at": 0, "failed_until": now + DYNAMIC_FAIL_COOLDOWN, "fetched_at": now}
            reasons.append(f"S{nume}({label}): {res_err}")
            continue

        hdr_cands = _build_header_candidates(resolver, entry)
        ok, verify_note, _, work_ref, work_orig = _verify_hls_manifest_and_segment_sync(entry["url"], hdr_cands)
        if not ok:
            with _DYN_LOCK:
                DYNAMIC_CACHE[key] = {"url": "", "expires_at": 0, "failed_until": now + DYNAMIC_FAIL_COOLDOWN, "fetched_at": now}
            reasons.append(f"S{nume}({label}): {verify_note}")
            continue

        exp_ts = extract_token_expiry(entry["url"])
        expires_at = (exp_ts - 60) if exp_ts else (now + DYNAMIC_CACHE_TTL)
        entry["working_referer"] = work_ref
        entry["working_origin"] = work_orig
        entry["nume"] = nume
        entry["label"] = label
        entry["expires_at"] = max(now + 60, expires_at)
        entry["failed_until"] = 0
        entry["fetched_at"] = now
        with _DYN_LOCK:
            DYNAMIC_CACHE[key] = entry
            DYNAMIC_LAST_NUME[ch_key] = nume
        _set_dyn_diag(resolver, True, verify_note, f"{label} (#{nume})")
        return "online", verify_note, label

    summary = " | ".join(reasons) if reasons else "No working source"
    _set_dyn_diag(resolver, False, summary, "")
    return "offline", summary, ""


def get_fresh_dynamic_entry_sync(ch: dict, force: bool = False) -> Optional[dict]:
    """Return cached or freshly resolved source entry dict (url + embed Referer/Origin)."""
    resolver = ch.get("resolver")
    if not isinstance(resolver, dict):
        return None
    site = str(resolver.get("site") or "").strip()
    post_id = str(resolver.get("post_id") or "").strip()
    page_slug = str(resolver.get("page_slug") or "").strip()
    page_url = str(resolver.get("page_url") or "").strip()
    default_type = str(resolver.get("type") or "movie").strip()
    ch_key = _dyn_channel_key(resolver)
    now = time.time()
    reasons: list[str] = []

    for src in _ordered_sources(resolver):
        nume = str(src.get("nume") or "1")
        label = str(src.get("label") or f"S{nume}")
        src_type = str(src.get("type") or default_type or "movie")
        key = _dyn_key(resolver, nume)
        with _DYN_LOCK:
            cached = dict(DYNAMIC_CACHE.get(key) or {})
        if not force and cached:
            if float(cached.get("failed_until") or 0) > now:
                continue
            c_url = str(cached.get("url") or "")
            if c_url and float(cached.get("expires_at") or 0) > now and not is_link_expired(c_url, 60):
                return cached
        entry, err = resolve_dynamic_source_sync(site, post_id, nume, page_slug, page_url, src_type)
        if not entry:
            with _DYN_LOCK:
                DYNAMIC_CACHE[key] = {"url": "", "expires_at": 0, "failed_until": now + DYNAMIC_FAIL_COOLDOWN, "fetched_at": now}
            reasons.append(f"S{nume}({label}): {err}")
            continue
        exp_ts = extract_token_expiry(entry["url"])
        expires_at = (exp_ts - 60) if exp_ts else (now + DYNAMIC_CACHE_TTL)
        entry["nume"] = nume
        entry["label"] = label
        entry["expires_at"] = max(now + 60, expires_at)
        entry["failed_until"] = 0
        entry["fetched_at"] = now
        with _DYN_LOCK:
            DYNAMIC_CACHE[key] = entry
            DYNAMIC_LAST_NUME[ch_key] = nume
        return entry

    if reasons:
        _set_dyn_diag(resolver, False, " | ".join(reasons), "")
    return None


def get_fresh_dynamic_url_sync(ch: dict, force: bool = False) -> Optional[str]:
    entry = get_fresh_dynamic_entry_sync(ch, force=force)
    return str(entry.get("url") or "") if isinstance(entry, dict) else None


def _get_cached_active_entry(resolver: dict) -> Optional[dict]:
    ch_key = _dyn_channel_key(resolver)
    with _DYN_LOCK:
        last_nume = DYNAMIC_LAST_NUME.get(ch_key, "")
        if last_nume:
            e = DYNAMIC_CACHE.get(_dyn_key(resolver, last_nume))
            if isinstance(e, dict) and e.get("url"):
                return dict(e)
        for src in resolver.get("sources") or []:
            if isinstance(src, dict):
                e = DYNAMIC_CACHE.get(_dyn_key(resolver, str(src.get("nume") or "1")))
                if isinstance(e, dict) and e.get("url"):
                    return dict(e)
    return None


async def fetch_page_build_resolver(page_url: str) -> tuple[Optional[dict], str]:
    """Fetch channel page HTML and extract DooPlay player options; return (resolver, error_reason)."""
    if not is_dynamic_page_url(page_url):
        return None, "URL is not a dynamic channel page (/live/, /tv/, /channel/)"
    p = urlparse(page_url.strip())
    parts = [seg for seg in p.path.split("/") if seg]
    slug = parts[-1] if parts else "channel"

    page_html, status, err, hdrs = await asyncio.to_thread(
        _dyn_http_ex, page_url, "GET", None, 10, None, "Page"
    )
    if err or not page_html:
        return None, err or f"Page empty (HTTP {status})"

    sources: list[dict] = []
    seen_numes: set[str] = set()
    first_post_id = ""
    first_type = "movie"

    for m in re.finditer(r"<li\b([^>]*\bdooplay_player_option\b[^>]*)>(.*?)</li>", page_html, re.IGNORECASE | re.DOTALL):
        attrs, inner = m.group(1), m.group(2)
        post_id = _extract_html_attr(attrs, "data-post")
        nume = _extract_html_attr(attrs, "data-nume")
        dtype = _extract_html_attr(attrs, "data-type") or "movie"
        label_clean = truncate_text(html.unescape(re.sub(r"<[^>]+>", " ", inner)), 20)
        if post_id and nume and nume not in seen_numes:
            seen_numes.add(nume)
            if not first_post_id:
                first_post_id = post_id
                first_type = dtype
            sources.append({"nume": nume, "label": label_clean or f"Source {len(sources) + 1}", "type": dtype})

    if not first_post_id:
        for m in re.finditer(r"<[^>]+\bdata-post\s*=\s*['\"]?(\d+)['\"]?[^>]*>", page_html, re.IGNORECASE):
            tag = m.group(0)
            post_id = m.group(1)
            nume = _extract_html_attr(tag, "data-nume")
            dtype = _extract_html_attr(tag, "data-type") or "movie"
            if not first_post_id:
                first_post_id = post_id
                first_type = dtype
            if nume and nume not in seen_numes:
                seen_numes.add(nume)
                sources.append({"nume": nume, "label": f"Source {len(sources) + 1}", "type": dtype})

    if not first_post_id:
        if _is_cf_challenge(status, page_html, hdrs):
            return None, _fmt_http_error("Page", status, page_html, hdrs)
        return None, "No DooPlay data-post found in page HTML"
    if not sources:
        sources = [{"nume": "1", "label": "Main", "type": first_type}]

    return {
        "site": p.netloc,
        "page_url": page_url.strip(),
        "page_slug": slug,
        "post_id": first_post_id,
        "nume": sources[0]["nume"],
        "type": first_type,
        "sources": sources,
    }, ""


def _make_proxy_ref(channel_num: int, abs_url: str, is_playlist: bool) -> str:
    enc = _encode_proxy_url(abs_url)
    sig = _sign_proxy_url(channel_num, abs_url)
    kind = "sub" if is_playlist else "seg"
    return f"/api/proxy/{channel_num}/{kind}?u={enc}&s={sig}"


def rewrite_playlist_for_proxy(content: str, channel_num: int, base_url: str) -> str:
    """Recursively route sub-playlists -> /sub and segments/keys/maps -> /seg."""
    out: list[str] = []
    expect_playlist = False
    for line in content.splitlines():
        s = line.strip()
        if not s:
            out.append(line)
            continue
        if s.startswith("#"):
            tag_name = s.split(":", 1)[0].upper()
            if 'URI="' in s:
                def _repl_uri(match: re.Match, t_name: str = tag_name) -> str:
                    raw_uri = match.group(1).strip()
                    if not raw_uri or raw_uri.startswith(("skd://", "data:")):
                        return match.group(0)
                    abs_u = urljoin(base_url, raw_uri)
                    if not abs_u.startswith(("http://", "https://")):
                        return match.group(0)
                    uri_is_pl = (
                        t_name in ("#EXT-X-MEDIA", "#EXT-X-I-FRAME-STREAM-INF")
                        or urlparse(abs_u).path.lower().endswith(".m3u8")
                    )
                    return f'URI="{_make_proxy_ref(channel_num, abs_u, uri_is_pl)}"'

                out.append(re.sub(r'URI="([^"]+)"', _repl_uri, line))
            else:
                out.append(line)
            if tag_name == "#EXT-X-STREAM-INF":
                expect_playlist = True
            continue

        abs_url = urljoin(base_url, s)
        if not abs_url.startswith(("http://", "https://")):
            out.append(line)
            expect_playlist = False
            continue
        is_pl = expect_playlist or urlparse(abs_url).path.lower().endswith(".m3u8")
        expect_playlist = False
        out.append(_make_proxy_ref(channel_num, abs_url, is_pl))
    return "\n".join(out)


def _fetch_root_playlist_with_fallback_sync(ch: dict) -> tuple[bytes, str, str]:
    """Fetch root .m3u8 across ALL dynamic sources using embed/site Referer fallback."""
    resolver = ch.get("resolver")
    if not isinstance(resolver, dict):
        static_url = str(ch.get("url") or "")
        if not static_url:
            raise RuntimeError("No stream available")
        data, ctype, _, _ = _read_upstream_sync(static_url, "", "", timeout=10, max_bytes=MAX_PROXY_PLAYLIST_BYTES)
        return data, ctype, static_url

    site = str(resolver.get("site") or "").strip()
    post_id = str(resolver.get("post_id") or "").strip()
    page_slug = str(resolver.get("page_slug") or "").strip()
    page_url = str(resolver.get("page_url") or "").strip()
    default_type = str(resolver.get("type") or "movie").strip()
    ch_key = _dyn_channel_key(resolver)
    now = time.time()
    reasons: list[str] = []

    for src in _ordered_sources(resolver):
        nume = str(src.get("nume") or "1")
        label = str(src.get("label") or f"S{nume}")
        src_type = str(src.get("type") or default_type or "movie")
        key = _dyn_key(resolver, nume)
        with _DYN_LOCK:
            cached = dict(DYNAMIC_CACHE.get(key) or {})

        use_cached = bool(
            cached and cached.get("url")
            and float(cached.get("failed_until") or 0) <= now
            and float(cached.get("expires_at") or 0) > now
            and not is_link_expired(str(cached["url"]), 60)
        )
        attempts = [cached, None] if use_cached else [None]

        for attempt_entry in attempts:
            if attempt_entry is None:
                entry, err = resolve_dynamic_source_sync(site, post_id, nume, page_slug, page_url, src_type)
                if not entry:
                    with _DYN_LOCK:
                        DYNAMIC_CACHE[key] = {"url": "", "expires_at": 0, "failed_until": now + DYNAMIC_FAIL_COOLDOWN, "fetched_at": now}
                    reasons.append(f"S{nume}({label}): {err}")
                    break
            else:
                entry = attempt_entry

            src_err = ""
            for ref, orig in _build_header_candidates(resolver, entry):
                try:
                    data, ctype, status, hdrs = _read_upstream_sync(
                        entry["url"], ref, orig, timeout=10, max_bytes=MAX_PROXY_PLAYLIST_BYTES
                    )
                    txt = data.decode("utf-8", errors="ignore").lstrip("\ufeff")
                    if _is_cf_challenge(status, txt, hdrs):
                        src_err = _fmt_http_error("CDN", status, txt, hdrs)
                        continue
                    if "#EXTM3U" not in txt:
                        src_err = "Upstream non-HLS"
                        continue
                    exp_ts = extract_token_expiry(entry["url"])
                    expires_at = (exp_ts - 60) if exp_ts else (now + DYNAMIC_CACHE_TTL)
                    entry["working_referer"] = ref
                    entry["working_origin"] = orig
                    entry["nume"] = nume
                    entry["label"] = label
                    entry["expires_at"] = max(now + 60, expires_at)
                    entry["failed_until"] = 0
                    entry["fetched_at"] = now
                    with _DYN_LOCK:
                        DYNAMIC_CACHE[key] = entry
                        DYNAMIC_LAST_NUME[ch_key] = nume
                    _set_dyn_diag(resolver, True, "OK", f"{label} (#{nume})")
                    return data, ctype, entry["url"]
                except Exception as exc:
                    src_err = _fmt_net_exc("CDN", exc)
                    continue

            if attempt_entry is None:
                with _DYN_LOCK:
                    DYNAMIC_CACHE[key] = {"url": "", "expires_at": 0, "failed_until": now + DYNAMIC_FAIL_COOLDOWN, "fetched_at": now}
                reasons.append(f"S{nume}({label}): {src_err or 'CDN failed'}")

    summary = " | ".join(reasons) if reasons else "No working dynamic source"
    _set_dyn_diag(resolver, False, summary, "")
    raise RuntimeError(summary)


def _fetch_dynamic_target_sync(
    ch: dict,
    target_url: str,
    timeout: int,
    max_bytes: int,
) -> tuple[bytes, str, str]:
    """Fetch sub-playlist or segment with Referer/Origin rotation and same-host token refresh."""
    resolver = ch.get("resolver")
    is_dyn = isinstance(resolver, dict)
    active_entry = _get_cached_active_entry(resolver) if is_dyn else None
    cur_url = target_url

    if is_dyn and is_link_expired(cur_url, 60):
        fresh = get_fresh_dynamic_url_sync(ch, force=False)
        if fresh:
            cur_url = replace_token_in_url(target_url, fresh)
            active_entry = _get_cached_active_entry(resolver)

    hdr_cands = _build_header_candidates(resolver, active_entry) if is_dyn else [("", "")]
    last_exc: Optional[Exception] = None

    for ref, orig in hdr_cands:
        try:
            data, ctype, status, hdrs = _read_upstream_sync(cur_url, ref, orig, timeout, max_bytes)
            if max_bytes <= MAX_PROXY_PLAYLIST_BYTES:
                txt = data.decode("utf-8", errors="ignore")
                if _is_cf_challenge(status, txt, hdrs):
                    last_exc = RuntimeError(_fmt_http_error("Sub", status, txt, hdrs))
                    continue
            if is_dyn and isinstance(active_entry, dict) and active_entry.get("nume"):
                key = _dyn_key(resolver, str(active_entry["nume"]))
                with _DYN_LOCK:
                    if key in DYNAMIC_CACHE and DYNAMIC_CACHE[key].get("url"):
                        DYNAMIC_CACHE[key]["working_referer"] = ref
                        DYNAMIC_CACHE[key]["working_origin"] = orig
            return data, ctype, cur_url
        except urllib.error.HTTPError as e:
            last_exc = e
            if e.code in (401, 403):
                continue
            break
        except Exception as exc:
            last_exc = exc
            break

    # Retry once with a fresh token if upstream returned auth/expiry error on same host
    if is_dyn and isinstance(last_exc, urllib.error.HTTPError) and last_exc.code in (401, 403, 404, 410):
        fresh2 = get_fresh_dynamic_url_sync(ch, force=True)
        if fresh2:
            retry_url = replace_token_in_url(target_url, fresh2)
            if retry_url != cur_url:
                entry2 = _get_cached_active_entry(resolver)
                for ref, orig in _build_header_candidates(resolver, entry2):
                    try:
                        data, ctype, _, _ = _read_upstream_sync(retry_url, ref, orig, timeout, max_bytes)
                        return data, ctype, retry_url
                    except Exception:
                        continue

    if last_exc:
        raise last_exc
    raise RuntimeError("Upstream fetch failed")


# =============================================================================
# AUTOMATED CLOUDFLARE WORKER + TUNNEL HEALTH CHECK
# =============================================================================
def _check_cf_endpoint_sync(base_url: str, label: str, timeout: int = 5) -> dict:
    clean = str(base_url or "").strip().rstrip("/")
    if not clean.startswith(("http://", "https://")):
        return {"ok": False, "label": label, "status": 0, "ms": 0, "error": "Not configured"}
    t0 = time.monotonic()
    try:
        req = urllib.request.Request(
            f"{clean}/api/state?t={int(time.time())}",
            headers={"User-Agent": DYNAMIC_UA, "Accept": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=timeout) as r:
            ms = int((time.monotonic() - t0) * 1000)
            status = int(getattr(r, "status", 200) or 200)
            body = _decode_http_bytes(r.read(4096), r.headers).decode("utf-8", errors="ignore")
            if status == 200 and '"stopped"' in body:
                return {"ok": True, "label": label, "status": status, "ms": ms, "error": ""}
            return {"ok": False, "label": label, "status": status, "ms": ms, "error": _fmt_http_error(label, status, body, r.headers)}
    except Exception as exc:
        ms = int((time.monotonic() - t0) * 1000)
        return {"ok": False, "label": label, "status": 0, "ms": ms, "error": _fmt_net_exc(label, exc)}


def get_cf_health_sync(force: bool = False) -> dict:
    now = time.time()
    with _CF_LOCK:
        cached_age = now - float(CF_HEALTH_CACHE.get("updated_at") or 0.0)
        if not force and cached_age < 25.0 and CF_HEALTH_CACHE.get("worker") is not None:
            return dict(CF_HEALTH_CACHE)
    tunnel_url = get_active_tunnel_url()
    worker_res = _check_cf_endpoint_sync(CF_WORKER_URL, "CF Worker", timeout=5)
    tunnel_res = _check_cf_endpoint_sync(tunnel_url, "CF Tunnel", timeout=5) if tunnel_url else {
        "ok": False, "label": "CF Tunnel", "status": 0, "ms": 0, "error": "Tunnel URL not found in logs"
    }
    snap = {"updated_at": now, "worker": worker_res, "tunnel": tunnel_res}
    with _CF_LOCK:
        CF_HEALTH_CACHE.clear()
        CF_HEALTH_CACHE.update(snap)
    return snap


# =============================================================================
# /YStream — STREAM VERIFICATION, CLEARKEY DRM & RECOVERY MONITOR
# =============================================================================
def get_channels_sorted() -> list[dict]:
    chans = read_json(CHANNELS_FILE, DEFAULT_CHANNELS)
    valid = [c for c in chans if isinstance(c, dict)] if isinstance(chans, list) else list(DEFAULT_CHANNELS)
    valid.sort(key=lambda c: int(c.get("num") or 0))
    return valid


def fetch_url_text_sync(url: str, timeout: int = 4, referer: str = "") -> tuple[int, str]:
    headers = {"User-Agent": DYNAMIC_UA, "Accept": "*/*"}
    if referer:
        headers["Referer"] = referer
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = _decode_http_bytes(resp.read(6144), resp.headers)
        return getattr(resp, "status", 200), raw.decode("utf-8", errors="ignore")


def probe_stream_url_sync(url: str, has_drm_keys: bool = False, resolver: Optional[dict] = None) -> str:
    if isinstance(resolver, dict):
        st, _, _ = probe_dynamic_channel_sync(resolver)
        return st
    if not url or "offline.ystream.local" in url:
        return "offline"
    try:
        code, sample = fetch_url_text_sync(url, timeout=4)
        if code < 200 or code >= 400:
            return "offline"
        low_u = url.lower()
        if ".m3u8" in low_u:
            if "#EXTM3U" not in sample or ("#EXT-X-KEY" in sample and "METHOD=NONE" not in sample and not has_drm_keys):
                return "offline"
            for line in sample.splitlines():
                ln = line.strip()
                if ln and not ln.startswith("#"):
                    child_url = urljoin(url, ln)
                    if ".m3u8" in child_url.lower():
                        c_code, c_body = fetch_url_text_sync(child_url, timeout=4)
                        if c_code < 200 or c_code >= 400 or "#EXTM3U" not in c_body or ("#EXT-X-KEY" in c_body and "METHOD=NONE" not in c_body and not has_drm_keys):
                            return "offline"
                    break
            ok, _ = verify_playable_with_ffprobe_sync(url, timeout=8)
            return "online" if ok else "offline"
        if ".mpd" in low_u:
            if ("<MPD" not in sample and "urn:mpeg:dash" not in sample) or ("contentprotection" in sample.lower() and not has_drm_keys):
                return "offline"
            if has_drm_keys:
                return "online"
            ok, _ = verify_playable_with_ffprobe_sync(url, timeout=8)
            return "online" if ok else "offline"
        ok, _ = verify_playable_with_ffprobe_sync(url, timeout=8)
        return "online" if ok else "offline"
    except urllib.error.HTTPError as e:
        return "geo_blocked" if e.code == 403 else "offline"
    except Exception:
        return "offline"


async def live_check_channels(manual_refresh: bool = False):
    if not manual_refresh and ACTIVE_STREAMS_COUNT > 0:
        return
    chans, now = get_channels_sorted(), time.time()
    targets = [
        c for c in chans
        if c.get("status") != "online"
        and (manual_refresh or not c.get("client_failed") or (now - float(c.get("failed_at") or 0)) >= CLIENT_FAIL_COOLDOWN)
    ]
    if not targets:
        return
    results = await asyncio.gather(
        *(asyncio.to_thread(probe_stream_url_sync, c.get("url", ""), bool(c.get("kid") and c.get("key")), c.get("resolver")) for c in targets),
        return_exceptions=True,
    )
    changed, recovered_list = False, []
    for ch, res in zip(targets, results):
        if not isinstance(res, Exception) and res == "online":
            ch["status"], ch["client_failed"], ch["failed_at"] = "online", False, 0
            changed = True
            recovered_list.append(ch)
    if changed:
        write_json(CHANNELS_FILE, chans)
        broadcast_event("channels")
    for ch in recovered_list:
        table = "No.  Channel Name             Status\n--------------------------------------\n" + f"{str(ch['num']).ljust(4)} {truncate_text(ch['name'], 23).ljust(24)} 🟢"
        await notify_owner(f"✅ <b>Channel Recovered & Restored</b>\n<pre>{html.escape(table)}</pre>")


def build_ystream_dashboard() -> tuple[str, InlineKeyboardMarkup]:
    chans = get_channels_sorted()
    rows = ["No.  Channel Name             Status", "--------------------------------------"]
    diag_lines: list[str] = []
    for c in chans:
        is_on = c.get("status") == "online"
        rows.append(f"{str(c.get('num')).ljust(4)} {truncate_text(c.get('name') or 'Channel', 23).ljust(24)} {'🟢' if is_on else '🔴'}")
        if not is_on and isinstance(c.get("resolver"), dict):
            d = _get_dyn_diag(c["resolver"])
            if d.get("reason"):
                diag_lines.append(f"#{c.get('num')} {truncate_text(c.get('name') or '', 14)}: {d['reason']}")
    if not chans:
        rows.append("No channels configured.")
    body = f"<b>📺 YStream — Live TV Channels</b>\nUpdated: <code>{fmt_clock_now()}</code>\n<pre>{html.escape(chr(10).join(rows))}</pre>"
    if diag_lines:
        body += f"\n<b>Dynamic Errors:</b>\n<pre>{html.escape(chr(10).join(diag_lines[:6]))}</pre>"
    return body, InlineKeyboardMarkup([
        [InlineKeyboardButton("➕ Add", callback_data="ys:add"), InlineKeyboardButton("🗑 Remove", callback_data="ys:remove"), InlineKeyboardButton("✏️ Edit", callback_data="ys:edit")],
        [InlineKeyboardButton("🔄 Refresh", callback_data="ys:refresh")],
    ])


def validate_channel_lines(raw_text: str) -> tuple[bool, str, Optional[tuple[str, str, str, str, str]]]:
    lines = [ln.strip() for ln in (raw_text or "").strip().splitlines() if ln.strip()]
    if len(lines) not in (3, 5):
        return False, "❌ <b>Invalid Format!</b>\nSend <b>3 lines</b>:\n<code>Channel Name\nLive Stream Link (or /live/ page URL)\nlogoname.webp</code>\n\nOr <b>5 lines</b> (ClearKey DRM):\n<code>Channel Name\nMPD Stream Link\nlogoname.webp\nkeyId (32 hex)\nkey (32 hex)</code>", None
    name, url, logo = lines[0], lines[1], lines[2]
    kid, key = (lines[3].strip().lower(), lines[4].strip().lower()) if len(lines) == 5 else ("", "")
    if len(name) < 2 or len(name) > 40:
        return False, "❌ <b>Invalid Channel Name:</b> Must be between 2 and 40 characters.", None
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc or " " in url:
        return False, "❌ <b>Invalid Stream Link:</b> Must be a valid <code>http://</code> or <code>https://</code> URL.", None
    qs = parse_qs(parsed.query)
    if "mpd" in qs and qs["mpd"]:
        extracted_mpd = qs["mpd"][0].rstrip("?&").strip()
        if extracted_mpd.startswith(("http://", "https://")):
            url = extracted_mpd
        kid = kid or (qs.get("keyId") or qs.get("kid") or [""])[0].strip().lower()
        key = key or (qs.get("key") or [""])[0].strip().lower()
    logo_clean = logo.replace("assets/", "").strip()
    if not re.match(r"^[a-zA-Z0-9._-]+\.webp$", logo_clean, re.IGNORECASE):
        return False, "❌ <b>Invalid Logo Name:</b> Must end with <code>.webp</code> (example: <code>suntv.webp</code>).", None
    if (kid and not key) or (key and not kid):
        return False, "❌ <b>Incomplete ClearKey DRM:</b> Provide both <code>keyId</code> and <code>key</code>.", None
    if kid and key and (not re.match(r"^[0-9a-f]{32}$", kid) or not re.match(r"^[0-9a-f]{32}$", key)):
        return False, "❌ <b>Invalid ClearKey Format:</b> Both must be 32-character hex strings.", None
    return True, "", (name, url, logo_clean, kid, key)


def make_channel_obj(num: int, name: str, url: str, logo: str, kid: str = "", key: str = "") -> dict:
    palette = ["#d92323", "#c2410c", "#6d28d9", "#be185d", "#0f766e", "#1d4ed8", "#047857", "#7e22ce", "#0369a1"]
    has_keys = bool(kid and key)
    obj = {
        "num": int(num), "id": f"ch_{num}_{re.sub(r'[^a-z0-9]', '', name.lower())[:12]}",
        "short": re.sub(r"[^A-Za-z0-9]", "", name).upper()[:6] or f"CH{num}", "bg": palette[num % len(palette)],
        "name": name, "type": "dash-clearkey" if has_keys else ("dash" if ".mpd" in url.lower() else "hls"),
        "url": url, "logo": logo, "status": "offline", "client_failed": False, "failed_at": 0,
    }
    if has_keys:
        obj["kid"], obj["key"] = kid, key
    return obj


def make_dynamic_channel_obj(num: int, name: str, logo: str, resolver: dict) -> dict:
    palette = ["#d92323", "#c2410c", "#6d28d9", "#be185d", "#0f766e", "#1d4ed8", "#047857", "#7e22ce", "#0369a1"]
    return {
        "num": int(num), "id": f"ch_{num}_{re.sub(r'[^a-z0-9]', '', name.lower())[:12]}",
        "short": re.sub(r"[^A-Za-z0-9]", "", name).upper()[:6] or f"CH{num}", "bg": palette[num % len(palette)],
        "name": name, "type": "dynamic-hls", "url": "", "resolver": resolver,
        "logo": logo, "status": "offline", "client_failed": False, "failed_at": 0,
    }


async def mark_channel_status(num: int, new_status: str, notify: bool = True, from_client: bool = False):
    chans = get_channels_sorted()
    target = next((c for c in chans if int(c.get("num") or 0) == int(num)), None)
    if not target:
        return
    old_status = target.get("status", "online")
    if new_status == "offline":
        target["status"] = "offline"
        if from_client:
            target["client_failed"], target["failed_at"] = True, int(time.time())
        write_json(CHANNELS_FILE, chans)
        broadcast_event("channels")
        if notify and old_status != "offline":
            reason_line = ""
            if isinstance(target.get("resolver"), dict):
                d = _get_dyn_diag(target["resolver"])
                if d.get("reason"):
                    reason_line = f"\nReason: <code>{html.escape(d['reason'])}</code>"
            table = "No.  Channel Name             Status\n--------------------------------------\n" + f"{str(target['num']).ljust(4)} {truncate_text(target['name'], 23).ljust(24)} 🔴"
            await notify_owner(f"⚠️ <b>Channel Stream Offline</b>\n<pre>{html.escape(table)}</pre>{reason_line}")
    else:
        target["status"], target["client_failed"], target["failed_at"] = "online", False, 0
        write_json(CHANNELS_FILE, chans)
        broadcast_event("channels")
        if notify and old_status != "online":
            table = "No.  Channel Name             Status\n--------------------------------------\n" + f"{str(target['num']).ljust(4)} {truncate_text(target['name'], 23).ljust(24)} 🟢"
            await notify_owner(f"✅ <b>Channel Recovered & Restored</b>\n<pre>{html.escape(table)}</pre>")


# =============================================================================
# /YPlay — DIRECT CONTINUOUS TELEGRAM ENGINE + FULL SSD & RAM LRU CACHE
# =============================================================================
def get_library_items() -> list[dict]:
    items = read_json(LIBRARY_FILE, [])
    return [x for x in items if isinstance(x, dict)] if isinstance(items, list) else []


def detect_quality(title: str, width: int = 0, height: int = 0) -> str:
    w, h = int(width or 0), int(height or 0)
    if w >= 3200 or h >= 1800: return "4K"
    if w >= 2200 or h >= 1200: return "2K"
    if w >= 1600 or h >= 900: return "1080p"
    if w >= 1100 or h >= 600: return "720p"
    if w >= 720 or h >= 400: return "480p"
    if w >= 480 or h >= 300: return "360p"
    low = (title or "").lower()
    if re.search(r"\b(2160p|4k|uhd)\b", low): return "4K"
    if re.search(r"\b(1440p|2k|qhd)\b", low): return "2K"
    if re.search(r"\b(1080p|fhd)\b", low): return "1080p"
    if re.search(r"\b(720p|hd)\b", low): return "720p"
    if re.search(r"\b(480p|sd)\b", low): return "480p"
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
        "id": f"{msg.chat.id}_{msg.id}", "source_type": "telegram", "ingest_state": "", "ingest_progress": 0,
        "chat_id": msg.chat.id, "message_id": msg.id, "file_unique_id": fuid, "title": title,
        "mime_type": getattr(media, "mime_type", None) or "video/mp4", "file_size": size,
        "duration": 0 if (size > 20 * 1024 * 1024 and raw_dur < 30) else raw_dur,
        "width": width, "height": height, "quality": detect_quality(title, width, height),
        "audio_codec": "", "audio_channels": 0, "compat_audio": item_requires_remux(title),
        "audio_tracks": [], "default_audio_idx": 0, "external_subs": [],
        "probed": False, "status": "working", "added_at": int(time.time()),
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
    return f"<b>🎬 YPlay — Movie & File Library</b>\nUpdated: <code>{fmt_clock_now()}</code>\n<pre>{html.escape(format_yplay_table_rows(items, start_num=1))}</pre>", InlineKeyboardMarkup([
        [
            InlineKeyboardButton("➕ Add", callback_data="yp:add"),
            InlineKeyboardButton("📝 Sub", callback_data="yp:sub"),
            InlineKeyboardButton("🗑 Remove", callback_data="yp:remove"),
        ],
        [InlineKeyboardButton("🔄 Refresh", callback_data="yp:refresh")],
    ])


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
        try: tmp.unlink()
        except Exception: pass
    for entry in INGEST_DIR.iterdir():
        try:
            shutil.rmtree(entry, ignore_errors=True) if entry.is_dir() else entry.unlink(missing_ok=True)
        except Exception: pass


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
        headers={"User-Agent": DYNAMIC_UA, "Accept": "*/*", "Range": "bytes=0-1023"},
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
        table = "No.  File Title               Status\n--------------------------------------\n" + f"{str(target_idx).ljust(4)} {truncate_text(title, 23).ljust(24)} 🔴 Expired"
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
    results = await asyncio.gather(*(asyncio.to_thread(check_http_link_alive_sync, str(r.get("source_url") or "")) for r in http_items), return_exceptions=True)
    for row, alive in zip(http_items, results):
        if alive is False:
            await kickout_expired_yplay_item(str(row["id"]), notify=True)


async def zero_idle_recovery_loop():
    while True:
        await asyncio.sleep(30)
        try:
            if SYSTEM_STOPPED or ACTIVE_STREAMS_COUNT > 0 or count_online_devices() == 0:
                continue
            await live_check_channels(manual_refresh=False)
            await check_expired_http_items(manual_refresh=False)
        except Exception as exc:
            print(f"[Recovery monitor error] {exc}")


def run_ffprobe_target_sync(target: str) -> Optional[dict]:
    try:
        cmd = [
            "ffprobe", "-v", "error", "-user_agent", DYNAMIC_UA,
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
        (s for s in streams if isinstance(s, dict) and s.get("codec_type") == "video"
         and str(s.get("codec_name") or "").lower() not in ("mjpeg", "png", "webp", "bmp")
         and not (isinstance(s.get("disposition"), dict) and s["disposition"].get("attached_pic"))),
        {},
    )
    fmt_info = data.get("format") if isinstance(data.get("format"), dict) else {}
    audio_tracks, a_idx = [], 0
    for s in streams:
        if not isinstance(s, dict) or s.get("codec_type") != "audio":
            continue
        tags = s.get("tags") if isinstance(s.get("tags"), dict) else {}
        codec = str(s.get("codec_name") or "").lower()
        try: channels = int(s.get("channels") or 0)
        except Exception: channels = 0
        label, is_tamil = resolve_lang_label(tags.get("language", ""), tags.get("title", ""), f"Audio {a_idx + 1}")
        audio_tracks.append({"index": a_idx, "label": label, "codec": codec, "channels": channels, "is_tamil": is_tamil})
        a_idx += 1
    default_audio_idx = next((tr["index"] for tr in audio_tracks if tr["is_tamil"]), 0)
    first_codec = audio_tracks[0]["codec"] if audio_tracks else ""
    first_channels = int(audio_tracks[0].get("channels") or 0) if audio_tracks else 0
    w, h = int(v_stream.get("width") or 0), int(v_stream.get("height") or 0)
    try: dur = int(float(fmt_info.get("duration") or 0))
    except Exception: dur = 0
    return {
        "audio_codec": first_codec, "audio_channels": first_channels,
        "compat_audio": item_requires_remux(title_hint, first_codec),
        "audio_tracks": audio_tracks, "default_audio_idx": default_audio_idx,
        "width": w, "height": h, "duration": 0 if (file_size > 20 * 1024 * 1024 and dur < 30) else dur,
        "probed": True, "status": "working" if (w > 0 or audio_tracks) else "error",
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
                try: proc.kill()
                except Exception: pass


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
    headers = {"User-Agent": DYNAMIC_UA, "Accept": "*/*", "Range": "bytes=0-1023"}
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
                try: total_size = int(cr.split("/")[-1].strip())
                except Exception: pass
            if total_size <= 0 and cl.isdigit():
                total_size = int(cl)
            m_fn = re.search(r'filename\*?=(?:UTF-8\'\')?["\']?([^"\';\r\n]+)', str(resp.headers.get("Content-Disposition") or ""), re.IGNORECASE)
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
    req = urllib.request.Request(url, headers={"User-Agent": DYNAMIC_UA, "Accept": "*/*"})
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
        try: cur = asyncio.current_task()
        except RuntimeError: cur = None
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
        chat_id=chat_id, video=str(file_path), file_name=title, caption=f"🎬 {title}",
        duration=max(0, int(duration)), width=max(0, int(width)), height=max(0, int(height)),
        supports_streaming=True, progress=on_upload_progress,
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
        "id": item_id, "source_type": "http", "source_url": final_url,
        "ingest_state": "storing" if should_store else "direct", "ingest_progress": 1 if should_store else 0,
        "title": title, "mime_type": meta["mime_type"], "file_size": total_size,
        "duration": int(parsed.get("duration") or 0), "width": int(parsed.get("width") or 0), "height": int(parsed.get("height") or 0),
        "quality": detect_quality(title, int(parsed.get("width") or 0), int(parsed.get("height") or 0)),
        "audio_codec": parsed.get("audio_codec", ""), "audio_channels": int(parsed.get("audio_channels") or 0),
        "compat_audio": bool(parsed.get("compat_audio", False)),
        "audio_tracks": parsed.get("audio_tracks", []), "default_audio_idx": int(parsed.get("default_audio_idx", 0)),
        "external_subs": [], "probed": True, "status": "working", "added_at": int(time.time()),
    }
    _, pos, _ = save_media_to_queue(item)
    if should_store:
        state_ref = {"cancelled": False, "downloaded": 0, "total_size": total_size}
        state_ref["task"] = asyncio.create_task(run_http_ingest_worker(item_id, job_id, final_url, title, total_size, int(parsed.get("duration") or 0), int(parsed.get("width") or 0), int(parsed.get("height") or 0), msg.chat.id, status_msg, state_ref))
        ingest_jobs[job_id] = state_ref
        await safe_edit_message(status_msg, build_ingest_table_html(title, total_size, f"Added #{pos} · Downloading", 1))
    else:
        await safe_edit_message(status_msg, build_ingest_table_html(title, total_size, f"Added #{pos} · Direct Play (> 2 GB)", 100))


# =============================================================================
# /status — REAL-TIME SYSTEM STATUS + AUTOMATED CLOUDFLARE & DYNAMIC DIAG
# =============================================================================
def _fmt_cf_line(res: Optional[dict]) -> str:
    if not isinstance(res, dict):
        return "Unknown"
    if res.get("ok"):
        return f"🟢 Working ({res.get('ms', 0)}ms)"
    return f"🔴 {truncate_text(str(res.get('error') or 'Error'), 28)}"


async def build_status_html() -> str:
    devices, chans, yp_items = get_devices_ordered(), get_channels_sorted(), get_library_items()
    dev_online = sum(1 for d in devices if d.get("is_online"))
    ch_working = sum(1 for c in chans if c.get("status") == "online")
    ch_offline = len(chans) - ch_working
    ch_monitored = ch_offline if (dev_online > 0 and ACTIVE_STREAMS_COUNT == 0 and not SYSTEM_STOPPED) else 0
    dyn_chans = [c for c in chans if isinstance(c.get("resolver"), dict)]
    yp_working = sum(1 for m in yp_items if m.get("status") != "error")
    _, blk_bytes = await asyncio.to_thread(get_cache_stats_sync)
    sys_info = await asyncio.to_thread(get_sys_stats)
    cf_health = await asyncio.to_thread(get_cf_health_sync, True)
    tunnel = await asyncio.to_thread(get_active_tunnel_url)
    monitor_status = "Suspended (Shutdown)" if SYSTEM_STOPPED else ("Paused (Streaming)" if ACTIVE_STREAMS_COUNT > 0 else (f"Active ({ch_monitored} offline)" if ch_monitored > 0 else "Idle (Zero-Load)"))
    tc_label = "OK (C-fast)" if TGCRYPTO_OK else "MISSING (slow Python!)"
    conc_tx = LAST_DIAG.get("max_concurrent_transmissions", 1)

    cf_lines = [
        f"Cloudflare Worker     : {_fmt_cf_line(cf_health.get('worker'))}",
        f"Cloudflare Tunnel     : {_fmt_cf_line(cf_health.get('tunnel'))}",
    ]
    for dc in dyn_chans:
        d = _get_dyn_diag(dc["resolver"])
        label_name = truncate_text(str(dc.get("name") or f"Ch {dc.get('num')}"), 14)
        prefix = f"Ch #{dc.get('num')} {label_name}".ljust(21)
        if dc.get("status") == "online":
            src_txt = d.get("active_source") or "Active"
            cf_lines.append(f"{prefix} : 🟢 {src_txt}")
        else:
            err_txt = d.get("reason") or "Not probed yet"
            cf_lines.append(f"{prefix} : 🔴 {truncate_text(err_txt, 36)}")

    sections = [
        "<b>📊 YStream Complete System Status</b>", f"Updated: <code>{fmt_clock_now()}</code>\n",
        "<b>A. Device Statistics</b>",
        "<pre>" + html.escape("\n".join([
            f"Total Devices         : {len(devices)}", f"Currently Live (🟢)   : {dev_online}",
            f"Currently Offline     : {len(devices) - dev_online}",
            f"Watching Live TV (📺) : {sum(1 for d in devices if d.get('is_online') and d.get('activity') == 'live')}",
            f"Watching YPlay (🎬)   : {sum(1 for d in devices if d.get('is_online') and d.get('activity') == 'yplay')}",
        ])) + "</pre>\n",
        "<b>B. Live TV Statistics</b>",
        "<pre>" + html.escape("\n".join([
            f"Configured Channels   : {len(chans)} ({len(dyn_chans)} dynamic)",
            f"Working Channels (🟢) : {ch_working}",
            f"Offline Channels (🔴) : {ch_offline}",
            f"Actively Monitored    : {ch_monitored}",
        ])) + "</pre>\n",
        "<b>C. YPlay Statistics</b>",
        "<pre>" + html.escape("\n".join([
            f"Total Files Available : {len(yp_items)}", f"Playable Files (🟢)   : {yp_working}",
            f"Error Files (🔴)      : {len(yp_items) - yp_working}", f"Active Streams        : {ACTIVE_STREAMS_COUNT}",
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
        ])) + "</pre>\n",
        "<b>E. Cloudflare &amp; Dynamic Health</b>",
        "<pre>" + html.escape("\n".join(cf_lines)) + "</pre>",
    ]
    if tunnel:
        sections.append(f"\n<b>Tunnel URL:</b>\n<code>{html.escape(tunnel)}</code>")
    return "\n".join(sections)


# =============================================================================
# TELEGRAM BOT COMMANDS & HANDLERS
# =============================================================================
@tg_client.on_message(filters.private & filters.command("start"))
async def cmd_start(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True): return
    clear_dialog_state(int(msg.from_user.id))
    await msg.reply_text(
        f"<b>YStream Bot Active</b>\nSystem State: <code>{'SYSTEM SHUTDOWN (send /resume)' if SYSTEM_STOPPED else 'ACTIVE'}</code>\n\n"
        f"• /YStream — Manage Live TV channels\n• /YPlay — Manage YPlay movies &amp; subtitles\n• /device — View live &amp; past devices\n• /status — Complete system &amp; Cloudflare status",
        parse_mode=enums.ParseMode.HTML,
    )


@tg_client.on_message(filters.private & filters.command("ystream"))
async def cmd_ystream(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True): return
    clear_dialog_state(int(msg.from_user.id))
    txt, kb = build_ystream_dashboard()
    await msg.reply_text(txt, parse_mode=enums.ParseMode.HTML, reply_markup=kb)


@tg_client.on_message(filters.private & filters.command("yplay"))
async def cmd_yplay(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True): return
    clear_dialog_state(int(msg.from_user.id))
    txt, kb = build_yplay_dashboard()
    await msg.reply_text(txt, parse_mode=enums.ParseMode.HTML, reply_markup=kb)


@tg_client.on_message(filters.private & filters.command("device"))
async def cmd_device(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True): return
    clear_dialog_state(int(msg.from_user.id))
    txt, kb = build_device_dashboard_text()
    await msg.reply_text(txt, parse_mode=enums.ParseMode.HTML, reply_markup=kb)


@tg_client.on_message(filters.private & filters.command("status"))
async def cmd_status(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True): return
    clear_dialog_state(int(msg.from_user.id))
    await msg.reply_text(await build_status_html(), parse_mode=enums.ParseMode.HTML, reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh", callback_data="st:refresh")]]))


@tg_client.on_message(filters.private & filters.command("shutdown"))
async def cmd_shutdown(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True): return
    clear_dialog_state(int(msg.from_user.id))
    set_system_stopped(True)
    asyncio.create_task(kill_all_play_procs())
    await msg.reply_text("<b>System Shutdown Activated.</b>\nSend /resume to continue playback.", parse_mode=enums.ParseMode.HTML)


@tg_client.on_message(filters.private & filters.command(["resume", "poweron"]))
async def cmd_resume(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True): return
    clear_dialog_state(int(msg.from_user.id))
    set_system_stopped(False)
    await msg.reply_text("<b>System Resumed.</b>\nPlayback restored.", parse_mode=enums.ParseMode.HTML)


async def flush_bulk_yplay_upload(uid: int):
    await asyncio.sleep(1.2)
    bundle = bulk_upload_buffers.pop(uid, None)
    if not bundle: return
    added_records, chat_id = bundle.get("added") or [], bundle.get("chat_id")
    if not added_records or not chat_id: return
    if len(added_records) == 1:
        pos, item = added_records[0]
        await tg_client.send_message(chat_id, f"<pre>{html.escape(format_yplay_table_rows([item], start_num=pos))}</pre>\n\n✅ File added at position <code>{pos}</code>.", parse_mode=enums.ParseMode.HTML)
    else:
        lines = ["No.  File Title", "----------------------------------------------"]
        for pos, item in added_records:
            lines.append(f"{str(pos).ljust(4)} {truncate_text(item.get('title') or 'Untitled', 34)}")
            lines.append(f"     {detect_quality(item.get('title', ''), int(item.get('width') or 0), int(item.get('height') or 0))} · 1Lang · 🟢")
        await tg_client.send_message(chat_id, f"✅ <b>{len(added_records)} files added to YPlay:</b>\n<pre>{html.escape(chr(10).join(lines))}</pre>", parse_mode=enums.ParseMode.HTML)


@tg_client.on_message(filters.private & ~filters.command(["start", "ystream", "yplay", "device", "status", "shutdown", "resume", "poweron"]))
async def on_interactive_input(_, msg: Message):
    try:
        if not authorize_user(msg.from_user, allow_claim=True): return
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
            if entry.get("task") and not entry["task"].done(): entry["task"].cancel()
            entry["task"] = asyncio.create_task(flush_bulk_yplay_upload(uid))
            return

        if not mode or not msg.text: return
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

        if mode == "ys_add":
            ok, err_msg, parsed = validate_channel_lines(text)
            if not ok or not parsed:
                await msg.reply_text(err_msg, parse_mode=enums.ParseMode.HTML); return
            name, url, logo, kid, key = parsed
            chans = get_channels_sorted()
            if is_dynamic_page_url(url, kid):
                if any(c.get("name", "").strip().lower() == name.lower() for c in chans):
                    await msg.reply_text("Channel name already exists."); return
                resolver, parse_err = await fetch_page_build_resolver(url)
                if not resolver:
                    await msg.reply_text(f"❌ <b>Could not auto-detect stream</b>\nReason: <code>{html.escape(parse_err or 'Unknown')}</code>", parse_mode=enums.ParseMode.HTML); return
                ch_key = _dyn_channel_key(resolver)
                if any(isinstance(c.get("resolver"), dict) and _dyn_channel_key(c["resolver"]) == ch_key for c in chans):
                    await msg.reply_text("Dynamic channel already exists for that source."); return
                next_num = max([int(c.get("num") or 0) for c in chans], default=0) + 1
                new_ch = make_dynamic_channel_obj(next_num, name, logo, resolver)
                probe_st, probe_note, active_lbl = await asyncio.to_thread(probe_dynamic_channel_sync, resolver)
                is_working = probe_st == "online"
                new_ch["status"], new_ch["client_failed"], new_ch["failed_at"] = ("online" if is_working else "offline"), (not is_working), (0 if is_working else int(time.time()))
                chans.append(new_ch); write_json(CHANNELS_FILE, chans); broadcast_event("channels"); clear_dialog_state(uid)
                src_labels = ", ".join(str(s.get("label") or s.get("nume")) for s in resolver.get("sources") or [])
                detail_line = f"Active: <code>{html.escape(active_lbl)}</code> ({html.escape(probe_note)})" if is_working else f"Error: <code>{html.escape(probe_note)}</code>"
                dash_txt, dash_kb = build_ystream_dashboard()
                await msg.reply_text(
                    f"{'✅' if is_working else '⚠️'} <b>Dynamic Channel #{next_num} ({html.escape(name)}) added ({'🟢 Working' if is_working else '🔴 Offline'})</b>\n"
                    f"Sources: <code>{html.escape(src_labels or '1')}</code>\n{detail_line}\n\n{dash_txt}",
                    parse_mode=enums.ParseMode.HTML,
                    reply_markup=dash_kb,
                )
                return

            if any(c.get("name", "").strip().lower() == name.lower() or (url and c.get("url", "").strip() == url) for c in chans):
                await msg.reply_text("Channel name or link already exists."); return
            next_num = max([int(c.get("num") or 0) for c in chans], default=0) + 1
            new_ch = make_channel_obj(next_num, name, url, logo, kid, key)
            is_working = (await asyncio.to_thread(probe_stream_url_sync, url, bool(kid and key))) == "online"
            new_ch["status"], new_ch["client_failed"], new_ch["failed_at"] = ("online" if is_working else "offline"), (not is_working), (0 if is_working else int(time.time()))
            chans.append(new_ch); write_json(CHANNELS_FILE, chans); broadcast_event("channels"); clear_dialog_state(uid)
            dash_txt, dash_kb = build_ystream_dashboard()
            await msg.reply_text(f"{'✅' if is_working else '⚠️'} <b>Channel #{next_num} ({html.escape(name)}) added ({'🟢 Working' if is_working else '🔴 Offline'})</b>\n\n{dash_txt}", parse_mode=enums.ParseMode.HTML, reply_markup=dash_kb)
            return

        if mode == "ys_remove":
            tokens = [t for t in re.split(r"[\s,]+", text) if t]
            if not tokens or any(not t.isdigit() for t in tokens):
                await msg.reply_text("Send valid channel number(s), e.g. 1 or 1 2 4."); return
            nums, chans = list(dict.fromkeys(int(t) for t in tokens)), get_channels_sorted()
            missing = [n for n in nums if n not in {int(c.get("num") or 0) for c in chans}]
            if missing:
                await msg.reply_text(f"Channel not found: {', '.join(map(str, missing))}"); return
            num_set = set(nums)
            for c in chans:
                if int(c.get("num") or 0) in num_set:
                    _clear_dynamic_cache(c.get("resolver"))
            write_json(CHANNELS_FILE, [c for c in chans if int(c.get("num") or 0) not in num_set]); broadcast_event("channels"); clear_dialog_state(uid)
            dash_txt, dash_kb = build_ystream_dashboard()
            await msg.reply_text(f"✅ Removed channel(s): {', '.join(map(str, nums))}\n\n{dash_txt}", parse_mode=enums.ParseMode.HTML, reply_markup=dash_kb)
            return

        if mode == "ys_edit_num":
            if not text.isdigit():
                await msg.reply_text("Enter a valid channel number."); return
            target_num = int(text)
            ch = next((c for c in get_channels_sorted() if int(c.get("num") or 0) == target_num), None)
            if not ch:
                await msg.reply_text(f"Channel #{target_num} not found."); return
            set_dialog_state(uid, {"mode": "ys_edit_data", "num": target_num})
            if isinstance(ch.get("resolver"), dict):
                r_obj = ch["resolver"]
                cur_url = str(r_obj.get("page_url") or f"https://{r_obj.get('site', '')}/live/{r_obj.get('page_slug', '')}/")
            else:
                cur_url = str(ch.get("url") or "")
            cur_block = f"{ch.get('name')}\n{cur_url}\n{ch.get('logo')}" + (f"\n{ch.get('kid')}\n{ch.get('key')}" if ch.get("kid") and ch.get("key") else "")
            await msg.reply_text(f"<b>Editing Channel #{target_num}</b>\n<pre>{html.escape(cur_block)}</pre>\n\nSend updated details (3 or 5 lines):", parse_mode=enums.ParseMode.HTML)
            return

        if mode == "ys_edit_data":
            target_num = int(st.get("num") or 0)
            ok, err_msg, parsed = validate_channel_lines(text)
            if not ok or not parsed:
                await msg.reply_text(err_msg, parse_mode=enums.ParseMode.HTML); return
            name, url, logo, kid, key = parsed
            chans = get_channels_sorted()
            ch = next((c for c in chans if int(c.get("num") or 0) == target_num), None)
            if not ch:
                clear_dialog_state(uid); await msg.reply_text("Channel no longer exists."); return
            old_resolver = ch.get("resolver")
            extra_note = ""
            if is_dynamic_page_url(url, kid):
                resolver, parse_err = await fetch_page_build_resolver(url)
                if not resolver:
                    await msg.reply_text(f"❌ <b>Could not auto-detect stream</b>\nReason: <code>{html.escape(parse_err or 'Unknown')}</code>", parse_mode=enums.ParseMode.HTML); return
                _clear_dynamic_cache(old_resolver)
                ch["name"], ch["url"], ch["logo"] = name, "", logo
                ch["type"], ch["resolver"] = "dynamic-hls", resolver
                ch["short"] = re.sub(r"[^A-Za-z0-9]", "", name).upper()[:6] or f"CH{target_num}"
                ch.pop("kid", None); ch.pop("key", None)
                probe_st, probe_note, active_lbl = await asyncio.to_thread(probe_dynamic_channel_sync, resolver)
                is_working = probe_st == "online"
                extra_note = (f"\nActive: <code>{html.escape(active_lbl)}</code> ({html.escape(probe_note)})" if is_working else f"\nError: <code>{html.escape(probe_note)}</code>")
            else:
                _clear_dynamic_cache(old_resolver)
                has_keys = bool(kid and key)
                ch.pop("resolver", None)
                ch["name"], ch["url"], ch["logo"] = name, url, logo
                ch["type"] = "dash-clearkey" if has_keys else ("dash" if ".mpd" in url.lower() else "hls")
                ch["short"] = re.sub(r"[^A-Za-z0-9]", "", name).upper()[:6] or f"CH{target_num}"
                if has_keys: ch["kid"], ch["key"] = kid, key
                else: ch.pop("kid", None); ch.pop("key", None)
                is_working = (await asyncio.to_thread(probe_stream_url_sync, url, has_keys)) == "online"
            ch["status"], ch["client_failed"], ch["failed_at"] = ("online" if is_working else "offline"), (not is_working), (0 if is_working else int(time.time()))
            write_json(CHANNELS_FILE, chans); broadcast_event("channels"); clear_dialog_state(uid)
            dash_txt, dash_kb = build_ystream_dashboard()
            await msg.reply_text(f"{'✅' if is_working else '⚠️'} <b>Channel #{target_num} updated ({'🟢 Working' if is_working else '🔴 Offline'})</b>{extra_note}\n\n{dash_txt}", parse_mode=enums.ParseMode.HTML, reply_markup=dash_kb)
            return

        if mode == "yp_remove":
            tokens = [t for t in re.split(r"[\s,]+", text) if t]
            if not tokens or any(not t.isdigit() for t in tokens):
                await msg.reply_text("Send valid file number(s), e.g. 1 or 1 2 4."); return
            nums, items = list(dict.fromkeys(int(t) for t in tokens)), get_library_items()
            invalid = [n for n in nums if n < 1 or n > len(items)]
            if invalid:
                await msg.reply_text(f"File number not found: {', '.join(map(str, invalid))}"); return
            remove_set = set(nums)
            kept = [row for idx, row in enumerate(items, start=1) if idx not in remove_set]
            removed_rows = [row for idx, row in enumerate(items, start=1) if idx in remove_set]
            write_json(LIBRARY_FILE, kept)
            removed_ids = [r["id"] for r in removed_rows]
            remove_item_from_all_device_progress(removed_ids)
            for row in removed_rows:
                rid = row["id"]
                msg_cache.pop(rid, None); purge_item_mem_cache(rid)
                for pk in (rid, f"res_{rid}"):
                    t = prewarm_tasks.pop(pk, None)
                    if t and not t.done(): t.cancel()
                if rid.startswith("ing_"): cleanup_ingest_job(rid.replace("ing_", "", 1))
                await asyncio.to_thread(delete_item_cache_sync, rid)
                await asyncio.to_thread(delete_item_external_subs_sync, row)
            broadcast_event("library", {"removed_ids": removed_ids}); clear_dialog_state(uid)
            dash_txt, dash_kb = build_yplay_dashboard()
            await msg.reply_text(f"✅ Removed file(s)\n\n{dash_txt}", parse_mode=enums.ParseMode.HTML, reply_markup=dash_kb)
            return

        if mode == "dev_info":
            if not text.isdigit():
                await msg.reply_text("Enter a valid device number."); return
            dev = next((d for d in get_devices_ordered() if d.get("num") == int(text)), None)
            if not dev:
                await msg.reply_text(f"Device #{text} not found."); return
            clear_dialog_state(uid)
            act, m_num, is_live_now = dev.get("activity") or "idle", int(dev.get("media_num") or 0), bool(dev.get("is_online"))
            act_label = (f"📺 Live TV (#{m_num})" if m_num > 0 else "📺 Live TV") if act == "live" else ((f"🎬 YPlay (#{m_num})" if m_num > 0 else "🎬 YPlay") if act == "yplay" else "💤 Idle")
            info_lines = [
                f"Device Number  : #{dev.get('num')}", f"Device Name    : {dev.get('name')}",
                f"Device Type    : {dev.get('device_type') or classify_device_type(dev.get('device_id', ''), dev.get('user_agent', ''))}",
                f"Device ID      : {dev.get('device_id')}", f"Status         : {'Online 🟢' if is_live_now else 'Offline 🔴'}",
                f"Mode           : {act_label}", f"{('Playing Now' if is_live_now else 'Last Watched').ljust(14)} : {dev.get('playing') or 'None'}",
                f"First Visited  : {fmt_ist_full(float(dev.get('created_at') or 0))}",
                f"Last Active    : {fmt_ist_full(float(dev.get('last_seen') or 0))} ({fmt_ago(float(dev.get('last_seen') or 0))})",
            ]
            await msg.reply_text(f"<b>📱 Device Details</b>\n<pre>{html.escape(chr(10).join(info_lines))}</pre>", parse_mode=enums.ParseMode.HTML, reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🗑 Remove from List", callback_data=f"dev:del_id:{dev.get('device_id')}")], [InlineKeyboardButton("⬅️ Back to Devices", callback_data="dev:refresh")]]))
            return

        if mode == "dev_remove":
            if not text.isdigit():
                await msg.reply_text("Enter a valid device number."); return
            dev = next((d for d in get_devices_ordered() if d.get("num") == int(text)), None)
            if not dev:
                await msg.reply_text(f"Device #{text} not found."); return
            DEVICES_MEM.pop(dev.get("device_id"), None); flush_devices_to_disk(force=True); clear_dialog_state(uid)
            dash_txt, dash_kb = build_device_dashboard_text()
            await msg.reply_text(f"🗑 Removed {dev.get('name') or 'Device'}\n\n{dash_txt}", parse_mode=enums.ParseMode.HTML, reply_markup=dash_kb)
    except Exception as exc:
        print(f"[Interactive input error]\n{traceback.format_exc()}")
        try: await msg.reply_text(f"Error: {truncate_text(str(exc), 180)}")
        except Exception: pass


@tg_client.on_callback_query()
async def on_callback(_, cq: CallbackQuery):
    try:
        if not authorize_user(cq.from_user, allow_claim=True): return
        uid, data = int(cq.from_user.id), str(cq.data or "")
        if data == "ys:refresh":
            await cq.answer("Refreshing..."); clear_dialog_state(uid); await live_check_channels(manual_refresh=True); await safe_edit_message(cq.message, *build_ystream_dashboard())
        elif data == "ys:add":
            await cq.answer(); set_dialog_state(uid, {"mode": "ys_add"}); await cq.message.reply_text("<b>Add Live TV Channel</b>\nSend <b>3 lines</b>:\n<code>Channel Name\nLive Stream Link (or /live/ page URL)\nlogoname.webp</code>\n\nOr <b>5 lines</b> for ClearKey DRM.", parse_mode=enums.ParseMode.HTML)
        elif data == "ys:remove":
            await cq.answer(); set_dialog_state(uid, {"mode": "ys_remove"}); await cq.message.reply_text("Enter channel number(s) to remove (e.g. 1 or 1 2 4):")
        elif data == "ys:edit":
            await cq.answer(); set_dialog_state(uid, {"mode": "ys_edit_num"}); await cq.message.reply_text("Enter the channel number to edit:")
        elif data == "yp:refresh":
            await cq.answer("Refreshing..."); clear_dialog_state(uid); await check_expired_http_items(manual_refresh=True); await safe_edit_message(cq.message, *build_yplay_dashboard())
        elif data == "yp:add":
            await cq.answer(); set_dialog_state(uid, {"mode": "yp_add"}); await cq.message.reply_text("Send a video file or direct download link (https://...):")
        elif data == "yp:sub":
            await cq.answer(); set_dialog_state(uid, {"mode": "yp_sub_num"}); await cq.message.reply_text("Enter movie number from /YPlay (e.g. 1):")
        elif data == "yp:remove":
            await cq.answer(); set_dialog_state(uid, {"mode": "yp_remove"}); await cq.message.reply_text("Enter file number(s) to remove (e.g. 1 or 1 2 4):")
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
                                    try: p.unlink()
                                    except Exception: pass
                            else:
                                kept.append(s)
                        row["external_subs"] = kept
                        break
                write_json(LIBRARY_FILE, items)
                broadcast_event("library")
                await cq.answer("Removed")
                await safe_edit_message(cq.message, f"🗑 Removed {html.escape(removed_lbl or 'subtitle')}", InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to YPlay", callback_data="yp:refresh")]]))
        elif data == "dev:refresh":
            await cq.answer("Refreshing..."); clear_dialog_state(uid); await safe_edit_message(cq.message, *build_device_dashboard_text())
        elif data == "dev:info_prompt":
            await cq.answer(); set_dialog_state(uid, {"mode": "dev_info"}); await cq.message.reply_text("Enter the device number to inspect:")
        elif data == "dev:remove_prompt":
            await cq.answer(); set_dialog_state(uid, {"mode": "dev_remove"}); await cq.message.reply_text("Enter the device number to remove:")
        elif data.startswith("dev:del_id:"):
            await cq.answer("Removed"); rec = DEVICES_MEM.pop(data.split(":", 2)[2], None); flush_devices_to_disk(force=True)
            txt, kb = build_device_dashboard_text()
            await safe_edit_message(cq.message, f"🗑 Removed {html.escape(str(rec.get('name') if isinstance(rec, dict) else 'Device'))}\n\n{txt}", kb)
        elif data == "st:refresh":
            await cq.answer("Refreshing..."); await safe_edit_message(cq.message, await build_status_html(), InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh", callback_data="st:refresh")]]))
    except Exception as exc:
        print(f"[Callback error]\n{traceback.format_exc()}")
        try: await cq.answer(f"Error: {str(exc)[:60]}", show_alert=True)
        except Exception: pass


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
            BotCommand("start", "Confirm bot status & menu"), BotCommand("ystream", "Manage Live TV channels"),
            BotCommand("yplay", "Manage YPlay movies & subtitles"), BotCommand("device", "View live & past devices"),
            BotCommand("status", "Complete system & Cloudflare status"), BotCommand("shutdown", "Emergency system shutdown"),
            BotCommand("resume", "Resume system playback"),
        ])
    except Exception as exc:
        print(f"[Bot commands error] {exc}")
    items = get_library_items()
    if items:
        trigger_prewarm(items[0])
    asyncio.create_task(zero_idle_recovery_loop())


@app.on_event("shutdown")
async def shutdown():
    flush_devices_to_disk(force=True)
    flush_progress_to_disk(force=True)
    await kill_all_play_procs()
    for t in list(prewarm_tasks.values()): t.cancel()
    for jid in list(ingest_jobs.keys()): cleanup_ingest_job(jid)
    _DISK_WRITE_POOL.shutdown(wait=False)
    try: await tg_client.stop()
    except Exception: pass


@app.options("/{full_path:path}")
async def preflight_handler():
    return Response(status_code=200, headers={"Access-Control-Allow-Origin": "*", "Access-Control-Allow-Methods": "GET, POST, OPTIONS, HEAD", "Access-Control-Allow-Headers": "*"})


@app.get("/health")
async def health():
    return {"status": "ok", "stopped": SYSTEM_STOPPED, "bot_connected": tg_client.is_connected, "tgcrypto": TGCRYPTO_OK, "yplay_count": len(get_library_items()), "channel_count": len(get_channels_sorted()), "tunnel_url": await asyncio.to_thread(get_active_tunnel_url)}


@app.get("/api/diag")
async def api_diag():
    blk_count, blk_bytes = await asyncio.to_thread(get_cache_stats_sync)
    cf_health = await asyncio.to_thread(get_cf_health_sync, False) if ACTIVE_STREAMS_COUNT == 0 else dict(CF_HEALTH_CACHE)
    dyn_status = {}
    for c in get_channels_sorted():
        if isinstance(c.get("resolver"), dict):
            dyn_status[str(c.get("num"))] = {
                "name": c.get("name"),
                "status": c.get("status"),
                **_get_dyn_diag(c["resolver"]),
            }
    return {
        "tgcrypto": TGCRYPTO_OK,
        "max_concurrent_transmissions": LAST_DIAG.get("max_concurrent_transmissions", 1),
        "ram_cache_mb": MAX_MEM_BLOCKS,
        "active_streams": ACTIVE_STREAMS_COUNT,
        "active_play_procs": len(active_play_procs),
        "disk_free_low": DISK_FREE_LOW,
        "cache_blocks": blk_count,
        "cache_mb": round(blk_bytes / (1024 * 1024), 1),
        "cloudflare": cf_health,
        "dynamic_channels": dyn_status,
        "last_stream": LAST_DIAG,
        "sys": await asyncio.to_thread(get_sys_stats),
        "tunnel_url": await asyncio.to_thread(get_active_tunnel_url),
    }


@app.get("/api/state")
async def api_state():
    return Response(content=json.dumps({"stopped": SYSTEM_STOPPED, "ts": LAST_SYSTEM_UPDATE}), media_type="application/json", headers={"Cache-Control": "no-store, no-cache, must-revalidate"})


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

    return StreamingResponse(event_stream(), media_type="text/event-stream", headers={"Cache-Control": "no-cache, no-transform", "X-Accel-Buffering": "no"})


@app.get("/api/device/ping")
async def device_ping(request: Request, device_id: str = "", model: str = "", platform: str = "", activity: str = "idle", playing: str = "", num: int = 0):
    rec, changed = record_device_activity(device_id=device_id, user_agent=str(request.headers.get("user-agent") or ""), client_model=model, platform=platform, activity=activity, playing=playing, media_num=num)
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
    result = []
    for c in get_channels_sorted():
        entry = dict(c)
        if isinstance(c.get("resolver"), dict):
            entry["is_dynamic"] = True
            entry["play_url"] = f"/api/proxy/{c.get('num')}.m3u8"
            d = _get_dyn_diag(c["resolver"])
            entry["last_error"] = "" if c.get("status") == "online" else str(d.get("reason") or "")
        else:
            entry["is_dynamic"] = False
            entry["play_url"] = c.get("url", "")
        result.append(entry)
    return {"stopped": SYSTEM_STOPPED, "channels": result}


@app.post("/api/channels/{num}/report_error")
async def api_channel_report_error(num: int):
    await mark_channel_status(num, "offline", notify=True, from_client=True)
    return {"ok": True, "num": num, "status": "offline"}


# =============================================================================
# DYNAMIC LIVE TV PROXY (Multi-Source Fallback, Recursive HLS, HMAC/SSRF Safe)
# =============================================================================
@app.get("/api/proxy/{channel_num}.m3u8")
async def proxy_m3u8(channel_num: int):
    if SYSTEM_STOPPED:
        raise HTTPException(status_code=503, detail="System shutdown")
    ch = next((c for c in get_channels_sorted() if int(c.get("num") or 0) == channel_num), None)
    if not ch:
        raise HTTPException(status_code=404, detail="Channel not found")
    try:
        raw, _, used_url = await asyncio.to_thread(_fetch_root_playlist_with_fallback_sync, ch)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    content = raw.decode("utf-8", errors="ignore").lstrip("\ufeff")
    if "#EXTM3U" not in content:
        raise HTTPException(status_code=502, detail="Upstream did not return a valid HLS playlist")
    rewritten = rewrite_playlist_for_proxy(content, channel_num, used_url)
    return Response(
        content=rewritten,
        media_type="application/vnd.apple.mpegurl",
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/proxy/{channel_num}/sub")
async def proxy_sub_playlist(channel_num: int, u: str, s: str = ""):
    if SYSTEM_STOPPED:
        raise HTTPException(status_code=503, detail="System shutdown")
    try:
        target_url = _decode_proxy_url(u)
    except Exception:
        raise HTTPException(status_code=400, detail="Bad playlist encoding")
    if not _verify_proxy_sig(channel_num, target_url, s):
        raise HTTPException(status_code=403, detail="Invalid proxy signature")
    ch = next((c for c in get_channels_sorted() if int(c.get("num") or 0) == channel_num), None)
    if not ch:
        raise HTTPException(status_code=404, detail="Channel not found")
    try:
        raw, _, used_url = await asyncio.to_thread(
            _fetch_dynamic_target_sync, ch, target_url, 10, MAX_PROXY_PLAYLIST_BYTES
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Sub-playlist failed: {exc}")
    content = raw.decode("utf-8", errors="ignore").lstrip("\ufeff")
    if "#EXTM3U" not in content:
        raise HTTPException(status_code=502, detail="Invalid sub-playlist response")
    rewritten = rewrite_playlist_for_proxy(content, channel_num, used_url)
    return Response(
        content=rewritten,
        media_type="application/vnd.apple.mpegurl",
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/proxy/{channel_num}/seg")
async def proxy_segment(channel_num: int, u: str, s: str = ""):
    if SYSTEM_STOPPED:
        raise HTTPException(status_code=503, detail="System shutdown")
    try:
        seg_url = _decode_proxy_url(u)
    except Exception:
        raise HTTPException(status_code=400, detail="Bad segment encoding")
    if not _verify_proxy_sig(channel_num, seg_url, s):
        raise HTTPException(status_code=403, detail="Invalid proxy signature")
    ch = next((c for c in get_channels_sorted() if int(c.get("num") or 0) == channel_num), None)
    if not ch:
        raise HTTPException(status_code=404, detail="Channel not found")
    try:
        data, ctype, _ = await asyncio.to_thread(
            _fetch_dynamic_target_sync, ch, seg_url, 15, MAX_PROXY_SEGMENT_BYTES
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Segment fetch failed: {exc}")
    media_type = ctype if ctype and "html" not in ctype.lower() else "video/mp2t"
    return Response(content=data, media_type=media_type, headers={"Cache-Control": "no-store"})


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
                if s_part: start_byte = max(0, int(s_part))
                if e_part and total_size > 0: end_byte = min(total_size - 1, int(e_part))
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
                    try: q.get_nowait()
                    except Exception: break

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

                req_headers = {"User-Agent": DYNAMIC_UA, "Accept": "*/*"}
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
                        try: asyncio.run_coroutine_threadsafe(q.put(None), loop).result(timeout=2)
                        except Exception: pass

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
                if cnt <= 0: ACTIVE_ITEM_IDS.pop(item_id, None)
                else: ACTIVE_ITEM_IDS[item_id] = cnt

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
            if s_part: start_byte = max(0, int(s_part))
            if e_part: end_byte = min(total_size - 1, int(e_part))
        except Exception:
            raise HTTPException(status_code=416, detail="Invalid range")
    if start_byte > end_byte or start_byte >= total_size:
        raise HTTPException(status_code=416, detail="Invalid range bounds")

    headers = {"Accept-Ranges": "bytes", "Content-Type": mime, "Cache-Control": "no-cache", "Content-Length": str(end_byte - start_byte + 1)}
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
            if cnt <= 0: ACTIVE_ITEM_IDS.pop(item_id, None)
            else: ACTIVE_ITEM_IDS[item_id] = cnt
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
            try: old_proc.kill()
            except Exception: pass
        while len(active_play_procs) >= MAX_CONCURRENT_PLAY_PROCS:
            _, oldest = active_play_procs.popitem(last=False)
            if oldest and oldest.returncode is None:
                try: oldest.kill()
                except Exception: pass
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
                try: proc.kill()
                except Exception: pass
            async with play_proc_lock:
                if active_play_procs.get(dev_key) is proc:
                    active_play_procs.pop(dev_key, None)

    return StreamingResponse(remux_gen(), status_code=200, media_type="video/mp4", headers={"Cache-Control": "no-store"})
