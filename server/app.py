import asyncio
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
import gzip
import html
import inspect
import ipaddress
import json
import os
import re
import shutil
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
from urllib.parse import parse_qs, quote as _urlquote, unquote, urljoin, urlparse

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
MAX_EXT_SUB_BYTES = 15 * 1024 * 1024
MAX_CONCURRENT_PLAY_PROCS = 3
DEVICE_ONLINE_TTL = 25
CLIENT_FAIL_COOLDOWN = 600
CACHE_PRUNE_COOLDOWN = 60.0
START_TIME = time.time()

PLUSTV_TOKEN_APIS = (
    "https://plustvapi.streamxyess.workers.dev/?id={channel_id}",
    "https://geolive.streamxlive.workers.dev/?id={channel_id}",
)
_PLUSTV_TOKEN_CACHE: dict[str, tuple[dict, float]] = {}
_PLUSTV_TTL_SEC = 330.0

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
    {"num": 1, "id": "suntv", "short": "SUN", "bg": "#d92323", "name": "Sun TV", "type": "hls", "url": "https://offline.ystream.local/suntv/index.m3u8", "logo": "suntv.webp", "status": "offline", "selected": True, "client_failed": False, "failed_at": 0},
    {"num": 2, "id": "vijaytv", "short": "VIJAY", "bg": "#c2410c", "name": "Vijay TV", "type": "hls", "url": "https://da86m1sqpm3o0.cloudfront.net/28072023/smil:starvijayuk.smil/playlist.m3u8", "logo": "vijaytv.webp", "status": "online", "selected": True, "client_failed": False, "failed_at": 0},
    {"num": 3, "id": "zeetamil", "short": "ZEE", "bg": "#6d28d9", "name": "Zee Tamil HD", "type": "hls", "url": "https://da86m1sqpm3o0.cloudfront.net/28072023/smil:zeetamil1.smil/playlist.m3u8", "logo": "zeetamil.webp", "status": "online", "selected": True, "client_failed": False, "failed_at": 0},
    {"num": 4, "id": "colorstamil", "short": "COLORS", "bg": "#be185d", "name": "Colors Tamil HD", "type": "hls", "url": "https://da86m1sqpm3o0.cloudfront.net/28072023/smil:colorstamilhd11.smil/playlist.m3u8", "logo": "colorstamil.webp", "status": "online", "selected": True, "client_failed": False, "failed_at": 0},
    {"num": 5, "id": "vijaytakkar", "short": "TAKKAR", "bg": "#b91c1c", "name": "Vijay Takkar", "type": "dash", "url": "https://tglmp01.akamaized.net/out/v1/c1071012b73f4f189b202e1529e8f802/manifest.mpd", "logo": "vijaytakkar.webp", "status": "online", "selected": True, "client_failed": False, "failed_at": 0},
    {"num": 6, "id": "vendhartv", "short": "VENDHAR", "bg": "#0f766e", "name": "Vendhar TV", "type": "hls", "url": "https://mumt04.tangotv.in/m18aqlK4VENDHARTV/index.m3u8", "logo": "vendhartv.webp", "status": "online", "selected": True, "client_failed": False, "failed_at": 0},
    {"num": 7, "id": "rajtv", "short": "RAJ", "bg": "#1d4ed8", "name": "Raj TV", "type": "hls", "url": "https://livestream.rajtv.tv/hlslive/Admin/px08241087/live/RAJTV/master_1.m3u8", "logo": "rajtv.webp", "status": "online", "selected": True, "client_failed": False, "failed_at": 0},
    {"num": 8, "id": "makkaltv", "short": "MAKKAL", "bg": "#047857", "name": "Makkal TV", "type": "hls", "url": "https://5k8q87azdy4v-hls-live.wmncdn.net/MAKKAL/271ddf829afeece44d8732757fba1a66.sdp/playlist.m3u8", "logo": "makkaltv.webp", "status": "online", "selected": True, "client_failed": False, "failed_at": 0},
    {"num": 9, "id": "7smusic", "short": "7S", "bg": "#7e22ce", "name": "7S Music", "type": "hls", "url": "https://cdn.pishow.tv/ott/live/1257/master.m3u8", "logo": "7smusic.webp", "status": "online", "selected": True, "client_failed": False, "failed_at": 0},
    {"num": 10, "id": "isaiaruvi", "short": "ISAI", "bg": "#a21caf", "name": "Isaiaruvi", "type": "hls", "url": "https://segment.yuppcdn.net/140622/isaiaruvi/playlist.m3u8", "logo": "isaiaruvi.webp", "status": "online", "selected": True, "client_failed": False, "failed_at": 0},
    {"num": 11, "id": "newstamil24", "short": "NEWS24", "bg": "#dc2626", "name": "News Tamil 24x7", "type": "hls", "url": "https://streams.tangotv.in/NEWSTAMIL24X7/ORIGIN/index.m3u8", "logo": "newstamil24.webp", "status": "online", "selected": True, "client_failed": False, "failed_at": 0},
    {"num": 12, "id": "puthiyathalaimurai", "short": "PT", "bg": "#b91c1c", "name": "Puthiya Thalaimurai", "type": "hls", "url": "https://mumt07.tangotv.in/zHjX9OFlPUTHIYAEXPRESS/index.m3u8", "logo": "puthiyathalaimurai.webp", "status": "online", "selected": True, "client_failed": False, "failed_at": 0},
    {"num": 13, "id": "discoverytamil", "short": "DISC", "bg": "#0369a1", "name": "Discovery Tamil", "type": "dash-clearkey", "url": "https://login.bheem.tv/bpk-tv/22652/output/index.mpd", "kid": "c6cb0bcbeac25fb286fed851e41de38c", "key": "955c54f2cac8783fafccae5e5f9cdf8d", "logo": "discoverytamil.webp", "status": "online", "selected": True, "client_failed": False, "failed_at": 0},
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
    else:
        changed = False
        for c in existing:
            if "selected" not in c:
                c["selected"] = True
                changed = True
        if changed:
            write_json(CHANNELS_FILE, existing)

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
def _extract_hdnea_cookie(raw_url: str) -> str:
    s = str(raw_url or "")
    idx = s.rfind("__hdnea__=")
    if idx < 0:
        return ""
    return s[idx:].split("&", 1)[0].strip()


def _fetch_plustv_token_sync(channel_id: str) -> Optional[dict]:
    cid = re.sub(r"[^0-9A-Za-z_-]", "", str(channel_id or ""))
    if not cid:
        return None
    cached = _PLUSTV_TOKEN_CACHE.get(cid)
    if cached and (time.monotonic() - cached[1]) < _PLUSTV_TTL_SEC:
        return cached[0]

    ua_jio = "Mozilla/5.0 (Linux; Android 15; Pixel 9) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/150.0.0.0 Mobile Safari/537.36"
    for tmpl in PLUSTV_TOKEN_APIS:
        api_url = tmpl.format(channel_id=cid)
        try:
            req = urllib.request.Request(api_url, headers={"User-Agent": ua_jio, "Accept": "application/json,*/*"})
            with urllib.request.urlopen(req, timeout=8) as resp:
                raw = resp.read().decode("utf-8", errors="ignore").strip()
            data = json.loads(raw)
            obj = data[0] if isinstance(data, list) and data else (data if isinstance(data, dict) else None)
            if not isinstance(obj, dict):
                continue
            status = str(obj.get("status") or "success").lower()
            mpd_url = str(obj.get("mpd_url") or "").strip()
            cookie = str(obj.get("cookie") or "").strip()
            if status in ("failure", "error") or not mpd_url:
                continue
            if not cookie and "__hdnea__=" in mpd_url:
                cookie = _extract_hdnea_cookie(mpd_url)
            kid = str(obj.get("keyId") or "").strip().lower()
            key = str(obj.get("key") or "").strip().lower()
            all_keys = str(obj.get("all_keys") or "").strip()
            if (not kid or not key) and all_keys and ":" in all_keys:
                first_pair = all_keys.split(",", 1)[0]
                k_parts = first_pair.split(":", 1)
                if len(k_parts) == 2:
                    kid, key = k_parts[0].strip().lower(), k_parts[1].strip().lower()
            parsed = {"mpd_url": mpd_url, "cookie": cookie, "kid": kid, "key": key, "all_keys": all_keys}
            _PLUSTV_TOKEN_CACHE[cid] = (parsed, time.monotonic())
            return parsed
        except Exception:
            continue
    return None


def _live_headers_for(url: str, cookie: str = "") -> dict:
    low = (url or "").lower()
    ua_desktop = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ua_android = "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36"
    ua_jio = "Mozilla/5.0 (Linux; Android 15; Pixel 9) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/150.0.0.0 Mobile Safari/537.36"
    ua_sunnxt = "Mozilla/5.0 (Linux; Android 13; SunNXT) AppleWebKit/537.36"
    ua_tivimate = "TiviMate/5.1.0 (Linux; Android 11)"

    h = {"User-Agent": ua_desktop, "Accept": "*/*"}
    if "jio.com" in low or "jiotv" in low:
        h["User-Agent"] = ua_jio
    elif "sunnxt.com" in low:
        h["User-Agent"] = ua_sunnxt
        h["Origin"] = "https://www.sunnxt.com"
        h["Referer"] = "https://www.sunnxt.com/"
    elif "cloudfront.net" in low:
        h["User-Agent"] = ua_android
        h["Origin"] = "https://www.hotstar.com"
        h["Referer"] = "https://www.hotstar.com/"
    elif "akamaized.net" in low or "akamai" in low:
        h["Origin"] = "https://www.hotstar.com"
        h["Referer"] = "https://www.hotstar.com/"
    elif any(k in low for k in ("tangotv.in", "wmncdn.net", "pishow.tv", "yuppcdn.net")):
        h["User-Agent"] = ua_android
    elif "rajtv.tv" in low:
        h["Referer"] = "https://livestream.rajtv.tv/"
        h["Origin"] = "https://livestream.rajtv.tv"
    elif "bheem.tv" in low:
        h["User-Agent"] = ua_android
        h["Origin"] = "https://login.bheem.tv"
        h["Referer"] = "https://login.bheem.tv/"
    elif ".mpd" in low:
        h["User-Agent"] = ua_tivimate

    eff_cookie = (cookie or "").strip() or _extract_hdnea_cookie(url)
    if not eff_cookie:
        host = (urlparse(url).hostname or "").lower()
        cached = _COOKIE_CACHE.get(host)
        if cached and (time.monotonic() - cached[1]) < _COOKIE_TTL_SEC:
            eff_cookie = cached[0]
    if eff_cookie:
        h["Cookie"] = eff_cookie
    return h


def _is_safe_upstream_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https"):
            return False
        host = (parsed.hostname or "").strip().lower().rstrip(".")
        if not host or host in ("localhost", "metadata.google.internal", "169.254.169.254"):
            return False
        if host.endswith((".localhost", ".local")):
            return False
        try:
            ip = ipaddress.ip_address(host)
            if getattr(ip, "ipv4_mapped", None):
                ip = ip.ipv4_mapped
            if not ip.is_global:
                return False
        except ValueError:
            pass
        return True
    except Exception:
        return False


class _SafeRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not _is_safe_upstream_url(newurl):
            raise urllib.error.HTTPError(newurl, 400, "Disallowed redirect target", headers, fp)
        token = _extract_hdnea_cookie(newurl)
        if token:
            host = (urlparse(newurl).hostname or "").lower()
            if host:
                _COOKIE_CACHE[host] = (token, time.monotonic())
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _wrap_proxy_url(raw_url: str, base_url: str, preserve_dash_tokens: bool = False, cookie: str = "", channel_id: str = "") -> str:
    clean = html.unescape((raw_url or "").strip())
    if not clean or clean.lower().startswith(_SKIP_SCHEME_PREFIXES):
        return raw_url
    tokens: list[str] = []
    if preserve_dash_tokens:
        def _stash(m):
            tokens.append(m.group(0))
            return f"__YSTDASH{len(tokens) - 1}__"
        clean = _DASH_TOKEN_RE.sub(_stash, clean)
    abs_url = urljoin(base_url, clean)
    if not abs_url.startswith(("http://", "https://")):
        return raw_url
    wrapped = "/api/proxy/stream?url=" + _urlquote(abs_url, safe="")
    if cookie:
        wrapped += "&cookie=" + _urlquote(cookie, safe="")
    if channel_id:
        wrapped += "&channel_id=" + _urlquote(channel_id, safe="")
    for i, tok in enumerate(tokens):
        wrapped = wrapped.replace(f"__YSTDASH{i}__", tok)
    return wrapped


def _rewrite_mpd(text: str, base_url: str, cookie: str = "", channel_id: str = "") -> str:
    has_templates = bool(re.search(r"<(?:SegmentTemplate|SegmentList|SegmentURL)\b", text, re.IGNORECASE))
    scope_stack = [base_url]
    out: list[str] = []
    last = 0

    for m in _MPD_TOKEN_RE.finditer(text):
        out.append(text[last:m.start()])
        last = m.end()

        if m.group(1) is not None:
            open_tag, inner, close_tag = m.group(1), m.group(2), m.group(3)
            raw_base = html.unescape(inner.strip())
            if not raw_base:
                continue
            resolved = urljoin(scope_stack[-1], raw_base)
            if _FILE_EXT_RE.search(raw_base) or not has_templates:
                wrapped_raw = _wrap_proxy_url(raw_base, scope_stack[-1], preserve_dash_tokens=True, cookie=cookie, channel_id=channel_id)
                wrapped = html.escape(html.unescape(wrapped_raw), quote=False)
                out.append(f"{open_tag}{wrapped}{close_tag}")
            elif resolved.startswith(("http://", "https://")):
                scope_stack[-1] = resolved
            continue

        tag = m.group(4)
        is_close = tag.startswith("</")
        is_self_close = tag.rstrip().endswith("/>")
        tag_name_m = re.match(r"</?([A-Za-z0-9:_-]+)", tag)
        tag_name = tag_name_m.group(1).lower() if tag_name_m else ""

        if tag_name in ("mpd", "period", "adaptationset", "representation"):
            if is_close:
                if len(scope_stack) > 1:
                    scope_stack.pop()
                out.append(tag)
                continue
            cur_base = scope_stack[-1]
            out.append(_MPD_ATTR_RE.sub(
                lambda am, cb=cur_base: (
                    f'{am.group(1)}={am.group(2)}'
                    f'{html.escape(html.unescape(_wrap_proxy_url(am.group(3), cb, preserve_dash_tokens=True, cookie=cookie, channel_id=channel_id)), quote=False)}'
                    f'{am.group(2)}'
                ),
                tag,
            ))
            if not is_self_close:
                scope_stack.append(cur_base)
            continue

        if not is_close:
            cur_base = scope_stack[-1]
            out.append(_MPD_ATTR_RE.sub(
                lambda am, cb=cur_base: (
                    f'{am.group(1)}={am.group(2)}'
                    f'{html.escape(html.unescape(_wrap_proxy_url(am.group(3), cb, preserve_dash_tokens=True, cookie=cookie, channel_id=channel_id)), quote=False)}'
                    f'{am.group(2)}'
                ),
                tag,
            ))
        else:
            out.append(tag)

    out.append(text[last:])
    return "".join(out)


def _proxy_rewrite_manifest(text: str, base_url: str, cookie: str = "", channel_id: str = "") -> str:
    if re.search(r"<MPD\b", text, re.IGNORECASE):
        return _rewrite_mpd(text, base_url, cookie=cookie, channel_id=channel_id)
    out_lines: list[str] = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            out_lines.append(raw)
            continue
        if line.startswith("#"):
            out_lines.append(re.sub(
                r'URI="([^"]+)"',
                lambda m: f'URI="{_wrap_proxy_url(m.group(1), base_url, preserve_dash_tokens=False, cookie=cookie, channel_id=channel_id)}"',
                line,
            ))
        else:
            out_lines.append(_wrap_proxy_url(line, base_url, preserve_dash_tokens=False, cookie=cookie, channel_id=channel_id))
    return "\n".join(out_lines)


@app.api_route("/api/proxy/stream", methods=["GET", "HEAD"])
async def api_proxy_stream(request: Request, url: str = "", cookie: str = "", channel_id: str = ""):
    if SYSTEM_STOPPED:
        raise HTTPException(status_code=503, detail="System shutdown")

    clean_cid = re.sub(r"[^0-9A-Za-z_-]", "", str(channel_id or ""))
    token_info = await asyncio.to_thread(_fetch_plustv_token_sync, clean_cid) if clean_cid else None
    target_url = (url or "").strip() or (str((token_info or {}).get("mpd_url") or "").strip())
    if not target_url or not _is_safe_upstream_url(target_url):
        raise HTTPException(status_code=400, detail="Missing or disallowed url")

    eff_cookie = (cookie or "").strip() or str(request.headers.get("x-stream-cookie") or "").strip()
    if not eff_cookie and token_info:
        eff_cookie = str(token_info.get("cookie") or "").strip()
    req_headers = _live_headers_for(target_url, cookie=eff_cookie)
    if request.headers.get("range"):
        req_headers["Range"] = request.headers["range"]
    req = urllib.request.Request(target_url, headers=req_headers, method=request.method)

    def _open_sync():
        opener = urllib.request.build_opener(_SafeRedirectHandler())
        resp = opener.open(req, timeout=15)
        final_u = resp.geturl() or target_url
        ctype_raw = str(resp.headers.get("Content-Type") or "").lower()
        code_val = int(getattr(resp, "status", 200))
        hdr_copy = {
            h: resp.headers.get(h)
            for h in ("Content-Length", "Content-Range", "Accept-Ranges")
            if resp.headers.get(h)
        }
        enc = str(resp.headers.get("Content-Encoding") or "").lower()
        extracted_tok = _extract_hdnea_cookie(final_u) or eff_cookie
        if extracted_tok:
            f_host = (urlparse(final_u).hostname or "").lower()
            if f_host:
                _COOKIE_CACHE[f_host] = (extracted_tok, time.monotonic())

        if request.method == "HEAD":
            try: resp.close()
            except Exception: pass
            return ("head", code_val, final_u, ctype_raw, hdr_copy, None, None, extracted_tok)

        low_path = urlparse(final_u).path.lower()
        is_manifest_hint = (
            "mpegurl" in ctype_raw
            or "dash+xml" in ctype_raw
            or low_path.endswith(".m3u8")
            or low_path.endswith(".mpd")
        )
        if is_manifest_hint:
            try:
                raw_bytes = resp.read(_MAX_MANIFEST_BYTES)
            finally:
                try: resp.close()
                except Exception: pass
            if enc == "gzip":
                try: raw_bytes = gzip.decompress(raw_bytes)
                except Exception: pass
            text = raw_bytes.decode("utf-8", errors="ignore").lstrip("\ufeff")
            return ("manifest", code_val, final_u, ctype_raw, hdr_copy, text, None, extracted_tok)

        return ("stream", code_val, final_u, ctype_raw, hdr_copy, None, resp, extracted_tok)

    try:
        kind, code, final_url, ctype, fwd_headers, manifest_text, resp_obj, active_tok = await asyncio.to_thread(_open_sync)
    except urllib.error.HTTPError as e:
        code_err, reason_err = e.code, e.reason
        try: e.close()
        except Exception: pass
        raise HTTPException(status_code=code_err, detail=f"Upstream {code_err}: {reason_err}")
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Upstream error: {exc}")

    cors_headers = {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
        "Cache-Control": "no-cache",
    }

    if kind == "head":
        return Response(status_code=code, headers={"Content-Type": ctype or "application/octet-stream", **cors_headers, **fwd_headers})

    if kind == "manifest":
        rewritten = _proxy_rewrite_manifest(manifest_text or "", final_url, cookie=active_tok, channel_id=clean_cid)
        low_final_path = urlparse(final_url).path.lower()
        lead = (manifest_text or "").lstrip()[:256]
        out_ctype = (
            "application/vnd.apple.mpegurl"
            if ("#EXTM3U" in lead or (low_final_path.endswith(".m3u8") and "<MPD" not in lead.upper()))
            else "application/dash+xml"
        )
        return Response(content=rewritten, media_type=out_ctype, headers=cors_headers)

    async def stream_gen():
        last_disc = time.monotonic()
        try:
            while True:
                if SYSTEM_STOPPED:
                    break
                now_m = time.monotonic()
                if (now_m - last_disc) >= 0.2:
                    last_disc = now_m
                    if await request.is_disconnected():
                        break
                chunk = await asyncio.to_thread(resp_obj.read, HTTP_READ_SIZE)
                if not chunk:
                    break
                yield chunk
        finally:
            try: resp_obj.close()
            except Exception: pass

    return StreamingResponse(stream_gen(), status_code=code, media_type=ctype or "application/octet-stream", headers={**cors_headers, **fwd_headers})


# =============================================================================
# /YStream — STREAM VERIFICATION, CLEARKEY DRM & RECOVERY MONITOR
# =============================================================================
def get_channels_sorted() -> list[dict]:
    chans = read_json(CHANNELS_FILE, DEFAULT_CHANNELS)
    valid = [c for c in chans if isinstance(c, dict)] if isinstance(chans, list) else list(DEFAULT_CHANNELS)
    valid.sort(key=lambda c: int(c.get("num") or 0))
    return valid


def fetch_url_text_sync(url: str, timeout: int = 4) -> tuple[int, str]:
    req = urllib.request.Request(url, headers=_live_headers_for(url))
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return getattr(resp, "status", 200), resp.read(6144).decode("utf-8", errors="ignore")


def verify_playable_with_ffprobe_sync(url: str, timeout: int = 5) -> bool:
    try:
        hdrs = _live_headers_for(url)
        extra_hdr = "".join(f"{k}: {v}\r\n" for k, v in hdrs.items() if k.lower() != "user-agent")
        cmd = ["ffprobe", "-v", "error", "-user_agent", hdrs["User-Agent"]]
        if extra_hdr:
            cmd.extend(["-headers", extra_hdr])
        cmd.extend([
            "-rw_timeout", "3500000", "-analyzeduration", "2000000", "-probesize", "1000000",
            "-show_entries", "stream=codec_type", "-of", "json", url,
        ])
        streams = json.loads(subprocess.check_output(cmd, text=True, stderr=subprocess.DEVNULL, timeout=timeout)).get("streams") or []
        return any(isinstance(s, dict) and s.get("codec_type") in ("video", "audio") for s in streams)
    except Exception:
        return False


def probe_stream_url_sync(url: str, has_drm_keys: bool = False, channel_id: str = "") -> str:
    eff_url, eff_cookie = (url or "").strip(), ""
    if channel_id and ("jio.com" in eff_url.lower() or "jiotv" in eff_url.lower()):
        tok = _fetch_plustv_token_sync(channel_id)
        if tok:
            eff_url = tok.get("mpd_url") or eff_url
            eff_cookie = tok.get("cookie") or ""
    if not eff_url or "offline.ystream.local" in eff_url:
        return "offline"
    try:
        req = urllib.request.Request(eff_url, headers=_live_headers_for(eff_url, cookie=eff_cookie))
        with urllib.request.urlopen(req, timeout=4) as resp:
            code = getattr(resp, "status", 200)
            sample = resp.read(6144).decode("utf-8", errors="ignore")
        if code < 200 or code >= 400:
            return "offline"
        low_u = eff_url.lower()
        if ".m3u8" in low_u:
            if "#EXTM3U" not in sample or ("#EXT-X-KEY" in sample and "METHOD=NONE" not in sample and not has_drm_keys):
                return "offline"
            for line in sample.splitlines():
                ln = line.strip()
                if ln and not ln.startswith("#"):
                    child_url = urljoin(eff_url, ln)
                    if ".m3u8" in child_url.lower():
                        c_code, c_body = fetch_url_text_sync(child_url, timeout=4)
                        if c_code < 200 or c_code >= 400 or "#EXTM3U" not in c_body or ("#EXT-X-KEY" in c_body and "METHOD=NONE" not in c_body and not has_drm_keys):
                            return "offline"
                    break
            return "online" if verify_playable_with_ffprobe_sync(eff_url, timeout=5) else "offline"
        if ".mpd" in low_u:
            if ("<MPD" not in sample and "urn:mpeg:dash" not in sample) or ("contentprotection" in sample.lower() and not has_drm_keys):
                return "offline"
            return "online" if has_drm_keys else ("online" if verify_playable_with_ffprobe_sync(eff_url, timeout=5) else "offline")
        return "online" if verify_playable_with_ffprobe_sync(eff_url, timeout=5) else "offline"
    except urllib.error.HTTPError as e:
        return "geo_blocked" if e.code == 403 else "offline"
    except Exception:
        return "offline"


async def live_check_channels(manual_refresh: bool = False):
    if not manual_refresh and ACTIVE_STREAMS_COUNT > 0:
        return
    chans, now = get_channels_sorted(), time.time()
    targets = [c for c in chans if c.get("status") != "online" and (manual_refresh or not c.get("client_failed") or (now - float(c.get("failed_at") or 0)) >= CLIENT_FAIL_COOLDOWN)]
    if not targets:
        return
    results = await asyncio.gather(*(asyncio.to_thread(probe_stream_url_sync, c.get("url", ""), bool(c.get("kid") and c.get("key")), str(c.get("channel_id") or "")) for c in targets), return_exceptions=True)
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
    rows = ["No.  Channel Name             Sel  St", "-----------------------------------------"]
    for c in chans:
        sel = "☑️" if c.get("selected", True) else "⬜"
        st = "🟢" if c.get("status") == "online" else "🔴"
        rows.append(f"{str(c.get('num')).ljust(4)} {truncate_text(c.get('name') or 'Channel', 23).ljust(24)} {sel}   {st}")
    if not chans:
        rows.append("No channels configured.")
    return f"<b>📺 YStream — Live TV Channels</b>\nUpdated: <code>{fmt_clock_now()}</code>\n<pre>{html.escape(chr(10).join(rows))}</pre>", InlineKeyboardMarkup([
        [InlineKeyboardButton("➕ Add", callback_data="ys:add"), InlineKeyboardButton("☑️ Select", callback_data="ys:select"), InlineKeyboardButton("🗑 Remove", callback_data="ys:remove")],
        [InlineKeyboardButton("✏️ Edit", callback_data="ys:edit"), InlineKeyboardButton("🔄 Refresh", callback_data="ys:refresh")],
    ])


def validate_channel_lines(raw_text: str) -> tuple[bool, str, Optional[tuple[str, str, str, str, str, str]]]:
    lines = [ln.strip() for ln in (raw_text or "").strip().splitlines() if ln.strip()]
    if len(lines) not in (3, 5, 6):
        return False, "❌ <b>Invalid Format!</b>\nSend <b>3 lines</b>:\n<code>Channel Name\nLive Stream Link\nlogoname.webp</code>\n\nOr <b>5–6 lines</b> (ClearKey DRM + optional Jio channel_id):\n<code>Channel Name\nMPD Stream Link\nlogoname.webp\nkeyId (32 hex)\nkey (32 hex)\nchannel_id (optional)</code>", None
    name, url, logo = lines[0], lines[1], lines[2]
    kid, key = (lines[3].strip().lower(), lines[4].strip().lower()) if len(lines) >= 5 else ("", "")
    channel_id = re.sub(r"[^0-9A-Za-z_-]", "", lines[5]) if len(lines) == 6 else ""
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
    return True, "", (name, url, logo_clean, kid, key, channel_id)


def make_channel_obj(num: int, name: str, url: str, logo: str, kid: str = "", key: str = "", channel_id: str = "") -> dict:
    palette = ["#d92323", "#c2410c", "#6d28d9", "#be185d", "#0f766e", "#1d4ed8", "#047857", "#7e22ce", "#0369a1"]
    has_keys = bool(kid and key)
    obj = {
        "num": int(num), "id": f"ch_{num}_{re.sub(r'[^a-z0-9]', '', name.lower())[:12]}",
        "short": re.sub(r"[^A-Za-z0-9]", "", name).upper()[:6] or f"CH{num}", "bg": palette[num % len(palette)],
        "name": name, "type": "dash-clearkey" if has_keys else ("dash" if ".mpd" in url.lower() else "hls"),
        "url": url, "logo": logo, "status": "offline", "selected": True, "client_failed": False, "failed_at": 0,
    }
    if channel_id:
        obj["channel_id"] = channel_id
    if has_keys:
        obj["kid"], obj["key"] = kid, key
    return obj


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
            table = "No.  Channel Name             Status\n--------------------------------------\n" + f"{str(target['num']).ljust(4)} {truncate_text(target['name'], 23).ljust(24)} 🔴"
            await notify_owner(f"⚠️ <b>Channel Stream Offline</b>\n<pre>{html.escape(table)}</pre>")
    else:
        target["status"], target["client_failed"], target["failed_at"] = "online", False, 0
        write_json(CHANNELS_FILE, chans)
        broadcast_event("channels")
        if notify and old_status != "online":
            table = "No.  Channel Name             Status\n--------------------------------------\n" + f"{str(target['num']).ljust(4)} {truncate_text(target['name'], 23).ljust(24)} 🟢"
            await notify_owner(f"✅ <b>Channel Recovered & Restored</b>\n<pre>{html.escape(table)}</pre>")
