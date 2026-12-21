import asyncio
from collections import OrderedDict
import concurrent.futures
import html
import json
import os
import re
import shutil
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional
from urllib.parse import parse_qs, unquote, urljoin, urlparse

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
SUB_CACHE_DIR = Path("/tmp/yplay_subs")
LIBRARY_FILE = DATA_DIR / "yplay_library.json"
CHANNELS_FILE = DATA_DIR / "channels.json"
DEVICES_FILE = DATA_DIR / "devices.json"
PROGRESS_FILE = DATA_DIR / "device_progress.json"
OWNER_FILE = DATA_DIR / "owner.json"
STATE_FILE = DATA_DIR / "system_state.json"
SESSION_FILE = DATA_DIR / "ystream_bot"

IST_TZ = timezone(timedelta(hours=5, minutes=30))
CHUNK_SIZE = 1024 * 1024  # 1 MiB block
STREAM_READ_SIZE = 65536  # 64 KiB low-latency read buffer
MAX_CACHE_BYTES = int(1.5 * 1024 * 1024 * 1024)  # 1.5 GB disk cap
MAX_MEM_BLOCKS = 64  # 64 MiB hot RAM LRU cache
MAX_TG_STORE_BYTES = 2000 * 1024 * 1024  # 2000 MiB (2 GB) Telegram Bot upload limit
MAX_CONCURRENT_PLAY_PROCS = 3
DEVICE_ONLINE_TTL = 25
CLIENT_FAIL_COOLDOWN = 600
CACHE_PRUNE_COOLDOWN = 60.0
START_TIME = time.time()

NATIVE_AUDIO_CODECS = {"aac", "mp3", "opus", "vorbis", "flac"}
MP4_COPY_AUDIO_CODECS = {"aac", "mp3"}
# Remux .mkv/.ts/.avi etc. to fragmented MP4 so Android TV / mobile start fast without cue stalling
REMUX_NEEDED_EXTS = (".mkv", ".avi", ".ts", ".m2ts", ".flv", ".wmv")
SURROUND_HINT_RE = re.compile(r"(?:ac3|dd5\.1|ddp|eac3|dts|truehd|atmos|5\.1|7\.1)", re.IGNORECASE)
TEXT_SUB_CODECS = {"subrip", "srt", "ass", "ssa", "mov_text", "webvtt", "text"}
VIDEO_EXTS = (".mp4", ".mkv", ".webm", ".mov", ".avi", ".m4v", ".ts")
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

for d in (DATA_DIR, CACHE_DIR, INGEST_DIR, SUB_CACHE_DIR):
    d.mkdir(parents=True, exist_ok=True)

app = FastAPI(title="YStream Server")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

tg_client = Client(
    name=str(SESSION_FILE),
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    workdir=str(DATA_DIR),
)

active_play_procs: OrderedDict[str, asyncio.subprocess.Process] = OrderedDict()
active_stop_events: set[threading.Event] = set()
play_proc_lock = asyncio.Lock()
prewarm_sem = asyncio.Semaphore(1)
ingest_sem = asyncio.Semaphore(1)
msg_cache: dict[str, Message] = {}
MEM_BLOCK_CACHE: OrderedDict[tuple[str, int], bytes] = OrderedDict()
prewarm_tasks: dict[str, asyncio.Task] = {}
ingest_jobs: dict[str, dict] = {}
state_subscribers: set[asyncio.Queue] = set()
bot_dialog_state: dict[int, dict] = {}
bulk_upload_buffers: dict[int, dict] = {}
LAST_SYSTEM_UPDATE: float = time.time()
LAST_CACHE_PRUNE: float = 0.0
ACTIVE_STREAMS_COUNT: int = 0
_TUNNEL_CACHE: dict = {"url": "", "checked_at": 0.0}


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
    tmp = path.with_suffix(f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)
    LAST_SYSTEM_UPDATE = time.time()


def is_valid_device_record(did: str, rec) -> bool:
    if not isinstance(rec, dict):
        return False
    clean_id = re.sub(r"[^a-zA-Z0-9_-]", "", str(rec.get("device_id") or did or ""))
    if len(clean_id) < 6:
        return False
    return float(rec.get("last_seen") or 0) > 0


def item_requires_remux(title: str, audio_codec: str = "", audio_channels: int = 0) -> bool:
    low = str(title or "").lower()
    ac = str(audio_codec or "").lower()
    return bool(
        low.endswith(REMUX_NEEDED_EXTS)
        or (ac and ac not in NATIVE_AUDIO_CODECS)
        or int(audio_channels or 0) > 2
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
        clean_lib = []
        changed = False
        for x in lib:
            if not isinstance(x, dict):
                changed = True
                continue
            stype = x.get("source_type", "telegram")
            if stype in ("telegram", "http"):
                if stype == "http" and not x.get("source_url"):
                    changed = True
                    continue
                if stype == "telegram":
                    x.setdefault("source_type", "telegram")
                    if x.get("ingest_state") or x.get("ingest_progress"):
                        x["ingest_state"] = ""
                        x["ingest_progress"] = 0
                        changed = True
                else:
                    x["ingest_state"] = "direct"
                    x["ingest_progress"] = 0
                if item_requires_remux(x.get("title", ""), x.get("audio_codec", ""), int(x.get("audio_channels") or 0)) and not x.get("compat_audio"):
                    x["compat_audio"] = True
                    changed = True
                clean_lib.append(x)
            else:
                changed = True
        if changed or len(clean_lib) != len(lib):
            write_json(LIBRARY_FILE, clean_lib)

    prog = read_json(PROGRESS_FILE, {})
    if not isinstance(prog, dict):
        write_json(PROGRESS_FILE, {})


init_stores()
DEVICES_MEM: dict[str, dict] = {
    k: v for k, v in (read_json(DEVICES_FILE, {}) or {}).items() if is_valid_device_record(k, v)
}
LAST_DEVICES_FLUSH: float = time.time()

_raw_state = read_json(STATE_FILE, {"stopped": False})
SYSTEM_STOPPED: bool = bool(_raw_state.get("stopped", False)) if isinstance(_raw_state, dict) else False


def flush_devices_to_disk(force: bool = False):
    global LAST_DEVICES_FLUSH
    now = time.time()
    if force or (now - LAST_DEVICES_FLUSH) >= 30.0:
        LAST_DEVICES_FLUSH = now
        write_json(DEVICES_FILE, DEVICES_MEM)


def trigger_shutdown_wake():
    for ev in list(active_stop_events):
        try:
            ev.set()
        except Exception:
            pass


def broadcast_event(event_type: str = "state", extra: Optional[dict] = None):
    data = {
        "type": event_type,
        "stopped": SYSTEM_STOPPED,
        "ts": time.time(),
    }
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
    if SYSTEM_STOPPED:
        trigger_shutdown_wake()
    write_json(STATE_FILE, {"stopped": SYSTEM_STOPPED, "updated_at": int(time.time())})


def get_owner_id() -> int:
    if ENV_OWNER_ID > 0:
        return ENV_OWNER_ID
    data = read_json(OWNER_FILE, {"owner_id": 0})
    if not isinstance(data, dict):
        return 0
    try:
        return int(data.get("owner_id") or 0)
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
        await msg.edit_text(
            text,
            parse_mode=enums.ParseMode.HTML,
            reply_markup=reply_markup,
        )
    except MessageNotModified:
        pass
    except Exception as exc:
        print(f"[Edit message error] {exc}")


async def notify_owner(text: str, reply_markup: Optional[InlineKeyboardMarkup] = None):
    owner = get_owner_id()
    if owner <= 0 or not tg_client.is_connected:
        return
    try:
        await tg_client.send_message(
            owner,
            text,
            parse_mode=enums.ParseMode.HTML,
            reply_markup=reply_markup,
        )
    except Exception as exc:
        print(f"[Notify owner error] {exc}")


def get_active_tunnel_url(force: bool = False) -> str:
    now = time.time()
    if not force:
        if _TUNNEL_CACHE["url"] and (now - _TUNNEL_CACHE["checked_at"]) < 45.0:
            return _TUNNEL_CACHE["url"]
        if not _TUNNEL_CACHE["url"] and (now - _TUNNEL_CACHE["checked_at"]) < 5.0:
            return ""
    _TUNNEL_CACHE["checked_at"] = now
    for cmd in (
        ["journalctl", "-u", "ystream-tunnel", "-n", "1000", "--no-pager"],
        ["sudo", "-n", "journalctl", "-u", "ystream-tunnel", "-n", "1000", "--no-pager"],
    ):
        try:
            out = subprocess.check_output(cmd, text=True, stderr=subprocess.DEVNULL, timeout=3)
            matches = re.findall(r"https://[a-zA-Z0-9-]+\.trycloudflare\.com", out)
            if matches:
                _TUNNEL_CACHE["url"] = matches[-1]
                return matches[-1]
        except Exception:
            pass
    return _TUNNEL_CACHE["url"]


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
    if h > 0:
        return f"{h}h {m}m"
    return f"{m}m {s}s"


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
    if not ts or ts <= 0:
        return "Unknown"
    return datetime.fromtimestamp(ts, tz=IST_TZ).strftime("%d %b %Y, %I:%M:%S %p IST")


def fmt_clock_now() -> str:
    return datetime.now(IST_TZ).strftime("%I:%M:%S %p IST")


def truncate_text(text: str, max_len: int) -> str:
    s = re.sub(r"\s+", " ", str(text or "")).strip()
    if len(s) <= max_len:
        return s
    return s[: max_len - 2].rstrip() + ".."


def sanitize_filename_for_disk(name: str) -> str:
    base = os.path.basename(str(name or "").replace("\\", "/")).strip()
    base = re.sub(r"[^a-zA-Z0-9._() -]", "_", base)
    stem, ext = os.path.splitext(base)
    if ext.lower() not in VIDEO_EXTS:
        ext = ".mp4"
    stem = (stem.strip(" .") or f"Movie_{int(time.time())}")[:110]
    return f"{stem}{ext}"


def render_progress_bar(pct: int, width: int = 12) -> str:
    p = max(0, min(100, int(pct)))
    filled = int(round((p / 100.0) * width))
    return ("█" * filled) + ("░" * (width - filled))


def build_ingest_table_html(title: str, size_bytes: int, stage: str, pct: int, note: str = "") -> str:
    p = max(0, min(100, int(pct)))
    bar = render_progress_bar(p, 12)
    rows = [
        "Field   Details",
        "--------------------------------------",
        f"File    {truncate_text(title, 29)}",
        f"Size    {fmt_bytes(size_bytes) if size_bytes > 0 else 'Streaming'}",
        f"Stage   {stage}",
        f"Prog    [{bar}] {p}%",
    ]
    out = f"<pre>{html.escape(chr(10).join(rows))}</pre>"
    if note:
        out += f"\n{note}"
    return out


# =============================================================================
# DEVICE DETECTION & IN-MEMORY LIGHTWEIGHT TRACKING
# =============================================================================
def classify_device_type(device_id: str, user_agent: str, native_model: str = "") -> str:
    did = str(device_id or "").lower()
    ua = str(user_agent or "").lower()
    if did.startswith("tv_") or native_model or any(x in ua for x in ("smart-tv", "smarttv", "googletv", "android tv", "tizen", "webos", "bravia", "mitv", "aft")):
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
    browser = ""
    if "edg/" in low_ua:
        browser = "Edge"
    elif "opr/" in low_ua or "opera" in low_ua:
        browser = "Opera"
    elif "firefox/" in low_ua:
        browser = "Firefox"
    elif "chrome/" in low_ua or "crios/" in low_ua:
        browser = "Chrome"
    elif "safari/" in low_ua:
        browser = "Safari"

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
    if plat:
        return truncate_text(f"{plat} ({browser})" if browser else plat, 28)
    return "Smart TV / Web"


def record_device_activity(
    device_id: str,
    user_agent: str = "",
    client_model: str = "",
    platform: str = "",
    activity: Optional[str] = None,
    playing: Optional[str] = None,
    media_num: Optional[int] = None,
) -> Optional[dict]:
    clean_id = re.sub(r"[^a-zA-Z0-9_-]", "", str(device_id or ""))[:64]
    if len(clean_id) < 6:
        return None

    now = time.time()
    rec = DEVICES_MEM.get(clean_id)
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
        generic_names = ("Device", "K", "Smart TV / Web", "Android Phone", "Android Phone (Chrome)", "Android TV", "Windows PC", "Windows PC (Chrome)")
        if (model_clean and model_clean.upper() != "K") or cur_name in generic_names or not cur_name:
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

    flush_devices_to_disk(force=state_changed)
    return rec


def mark_device_offline_now(device_id: str) -> bool:
    clean_id = re.sub(r"[^a-zA-Z0-9_-]", "", str(device_id or ""))[:64]
    if len(clean_id) < 6:
        return False
    rec = DEVICES_MEM.get(clean_id)
    if not isinstance(rec, dict):
        return False
    rec["explicit_offline"] = True
    rec["last_seen"] = time.time()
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
        last_seen = float(d.get("last_seen") or 0)
        d["is_online"] = (not bool(d.get("explicit_offline", False))) and ((now - last_seen) <= DEVICE_ONLINE_TTL)
    return items


def count_online_devices() -> int:
    now = time.time()
    cnt = 0
    for k, d in DEVICES_MEM.items():
        if not is_valid_device_record(k, d):
            continue
        if not d.get("explicit_offline", False) and (now - float(d.get("last_seen") or 0)) <= DEVICE_ONLINE_TTL:
            cnt += 1
    return cnt


def build_device_dashboard_text() -> tuple[str, InlineKeyboardMarkup]:
    devices = get_devices_ordered()
    total = len(devices)
    active_cnt = sum(1 for d in devices if d.get("is_online"))
    lines = [
        "<b>📱 Device Management</b>",
        f"Total: <code>{total}</code>  |  Online: <code>{active_cnt}</code>  |  <code>{fmt_clock_now()}</code>\n",
    ]
    if not devices:
        lines.append("<i>No devices have opened the app or website yet.</i>")
        return "\n".join(lines), InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh", callback_data="dev:refresh")]])

    table_rows = ["No. | Device Name     | St | Md | #", "----+-----------------+----+----+---"]
    for d in devices:
        num_str = str(d.get("num", 0)).ljust(3)
        name_str = truncate_text(d.get("name") or "Smart TV / Web", 15).ljust(15)
        st_icon = "🟢" if d.get("is_online") else "🔴"
        act = d.get("activity") or "idle"
        md_icon = "🎬" if act == "yplay" else ("📺" if act == "live" else "💤")
        m_num = int(d.get("media_num") or 0)
        table_rows.append(f"{num_str} | {name_str} | {st_icon} | {md_icon} | {str(m_num) if m_num > 0 else '-'}")

    lines.append(f"<pre>{html.escape(chr(10).join(table_rows))}</pre>")
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("ℹ️ Details", callback_data="dev:info_prompt"), InlineKeyboardButton("🗑 Remove", callback_data="dev:remove_prompt")],
        [InlineKeyboardButton("🔄 Refresh", callback_data="dev:refresh")],
    ])
    return "\n".join(lines), kb


# =============================================================================
# /YStream — FAST STREAM VERIFICATION, CLEARKEY DRM & RECOVERY MONITOR
# =============================================================================
def get_channels_sorted() -> list[dict]:
    chans = read_json(CHANNELS_FILE, DEFAULT_CHANNELS)
    if not isinstance(chans, list):
        return list(DEFAULT_CHANNELS)
    valid = [c for c in chans if isinstance(c, dict)]
    valid.sort(key=lambda c: int(c.get("num") or 0))
    return valid


def fetch_url_text_sync(url: str, timeout: int = 4) -> tuple[int, str]:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
            "Accept": "*/*",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return getattr(resp, "status", 200), resp.read(6144).decode("utf-8", errors="ignore")


def verify_playable_with_ffprobe_sync(url: str, timeout: int = 5) -> bool:
    try:
        cmd = [
            "ffprobe", "-v", "error",
            "-user_agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
            "-rw_timeout", "3500000", "-analyzeduration", "2000000", "-probesize", "1000000",
            "-show_entries", "stream=codec_type", "-of", "json", url,
        ]
        out = subprocess.check_output(cmd, text=True, stderr=subprocess.DEVNULL, timeout=timeout)
        streams = json.loads(out).get("streams") or []
        return any(isinstance(s, dict) and s.get("codec_type") in ("video", "audio") for s in streams)
    except Exception:
        return False


def probe_stream_url_sync(url: str, has_drm_keys: bool = False) -> str:
    if not url or "offline.ystream.local" in url:
        return "offline"
    try:
        code, sample = fetch_url_text_sync(url, timeout=4)
        if code < 200 or code >= 400:
            return "offline"
        low_u = url.lower()
        if ".m3u8" in low_u:
            if "#EXTM3U" not in sample:
                return "offline"
            if "#EXT-X-KEY" in sample and "METHOD=NONE" not in sample and not has_drm_keys:
                return "offline"
            for line in sample.splitlines():
                ln = line.strip()
                if ln and not ln.startswith("#"):
                    child_url = urljoin(url, ln)
                    if ".m3u8" in child_url.lower():
                        c_code, c_body = fetch_url_text_sync(child_url, timeout=4)
                        if c_code < 200 or c_code >= 400 or "#EXTM3U" not in c_body:
                            return "offline"
                        if "#EXT-X-KEY" in c_body and "METHOD=NONE" not in c_body and not has_drm_keys:
                            return "offline"
                    break
            return "online" if verify_playable_with_ffprobe_sync(url, timeout=5) else "offline"
        if ".mpd" in low_u:
            if "<MPD" not in sample and "urn:mpeg:dash" not in sample:
                return "offline"
            if "contentprotection" in sample.lower() and not has_drm_keys:
                return "offline"
            return "online" if has_drm_keys else ("online" if verify_playable_with_ffprobe_sync(url, timeout=5) else "offline")
        return "online" if verify_playable_with_ffprobe_sync(url, timeout=5) else "offline"
    except urllib.error.HTTPError as e:
        return "geo_blocked" if e.code == 403 else "offline"
    except Exception:
        return "offline"


async def live_check_channels(manual_refresh: bool = False):
    chans = get_channels_sorted()
    if not chans:
        return
    now = time.time()
    targets = [
        c for c in chans
        if c.get("status") != "online" and (manual_refresh or not c.get("client_failed") or (now - float(c.get("failed_at") or 0)) >= CLIENT_FAIL_COOLDOWN)
    ]
    if not targets:
        return
    results = await asyncio.gather(
        *(asyncio.to_thread(probe_stream_url_sync, c.get("url", ""), bool(c.get("kid") and c.get("key"))) for c in targets),
        return_exceptions=True,
    )
    changed, recovered_list = False, []
    for ch, res in zip(targets, results):
        if not isinstance(res, Exception) and res == "online":
            ch["status"] = "online"
            ch["client_failed"] = False
            ch["failed_at"] = 0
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
    for c in chans:
        rows.append(f"{str(c.get('num')).ljust(4)} {truncate_text(c.get('name') or 'Channel', 23).ljust(24)} {'🟢' if c.get('status') == 'online' else '🔴'}")
    if not chans:
        rows.append("No channels configured.")
    txt = f"<b>📺 YStream — Live TV Channels</b>\nUpdated: <code>{fmt_clock_now()}</code>\n<pre>{html.escape(chr(10).join(rows))}</pre>"
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("➕ Add", callback_data="ys:add"), InlineKeyboardButton("🗑 Remove", callback_data="ys:remove"), InlineKeyboardButton("✏️ Edit", callback_data="ys:edit")],
        [InlineKeyboardButton("🔄 Refresh", callback_data="ys:refresh")],
    ])
    return txt, kb


def validate_channel_lines(raw_text: str) -> tuple[bool, str, Optional[tuple[str, str, str, str, str]]]:
    lines = [ln.strip() for ln in (raw_text or "").strip().splitlines() if ln.strip()]
    if len(lines) not in (3, 5):
        return False, (
            "❌ <b>Invalid Format!</b>\nSend <b>3 lines</b> (normal stream):\n"
            "<code>Channel Name\nLive Stream Link\nlogoname.webp</code>\n\n"
            "Or <b>5 lines</b> (ClearKey DRM stream):\n"
            "<code>Channel Name\nMPD Stream Link\nlogoname.webp\nkeyId (32 hex)\nkey (32 hex)</code>"
        ), None
    name, url, logo = lines[0], lines[1], lines[2]
    kid = lines[3].strip().lower() if len(lines) == 5 else ""
    key = lines[4].strip().lower() if len(lines) == 5 else ""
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
        if not kid:
            kid = (qs.get("keyId") or qs.get("kid") or [""])[0].strip().lower()
        if not key:
            key = (qs.get("key") or [""])[0].strip().lower()
    logo_clean = logo.replace("assets/", "").strip()
    if not re.match(r"^[a-zA-Z0-9._-]+\.webp$", logo_clean, re.IGNORECASE):
        return False, "❌ <b>Invalid Logo Name:</b> Must end with <code>.webp</code> (example: <code>suntv.webp</code>).", None
    if (kid and not key) or (key and not kid):
        return False, "❌ <b>Incomplete ClearKey DRM:</b> Provide both <code>keyId</code> and <code>key</code>.", None
    if kid and key and (not re.match(r"^[0-9a-f]{32}$", kid) or not re.match(r"^[0-9a-f]{32}$", key)):
        return False, "❌ <b>Invalid ClearKey Format:</b> Both <code>keyId</code> and <code>key</code> must be 32-character hex strings.", None
    return True, "", (name, url, logo_clean, kid, key)


def make_channel_obj(num: int, name: str, url: str, logo: str, kid: str = "", key: str = "") -> dict:
    palette = ["#d92323", "#c2410c", "#6d28d9", "#be185d", "#0f766e", "#1d4ed8", "#047857", "#7e22ce", "#0369a1"]
    has_keys = bool(kid and key)
    obj = {
        "num": int(num),
        "id": f"ch_{num}_{re.sub(r'[^a-z0-9]', '', name.lower())[:12]}",
        "short": re.sub(r"[^A-Za-z0-9]", "", name).upper()[:6] or f"CH{num}",
        "bg": palette[num % len(palette)],
        "name": name,
        "type": "dash-clearkey" if has_keys else ("dash" if ".mpd" in url.lower() else "hls"),
        "url": url,
        "logo": logo,
        "status": "offline",
        "client_failed": False,
        "failed_at": 0,
    }
    if has_keys:
        obj["kid"] = kid
        obj["key"] = key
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
            target["client_failed"] = True
            target["failed_at"] = int(time.time())
        write_json(CHANNELS_FILE, chans)
        broadcast_event("channels")
        if notify and old_status != "offline":
            table = "No.  Channel Name             Status\n--------------------------------------\n" + f"{str(target['num']).ljust(4)} {truncate_text(target['name'], 23).ljust(24)} 🔴"
            await notify_owner(f"⚠️ <b>Channel Stream Offline</b>\n<pre>{html.escape(table)}</pre>")
    else:
        target["status"] = "online"
        target["client_failed"] = False
        target["failed_at"] = 0
        write_json(CHANNELS_FILE, chans)
        broadcast_event("channels")
        if notify and old_status != "online":
            table = "No.  Channel Name             Status\n--------------------------------------\n" + f"{str(target['num']).ljust(4)} {truncate_text(target['name'], 23).ljust(24)} 🟢"
            await notify_owner(f"✅ <b>Channel Recovered & Restored</b>\n<pre>{html.escape(table)}</pre>")


# =============================================================================
# /YPlay — TELEGRAM FILES & DIRECT HTTP/HTTPS LINKS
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
    if re.search(r"\b360p\b", low):
        return "360p"
    return "720p"


def fmt_bytes(size: int) -> str:
    if not size or size <= 0:
        return "0 MB"
    gb = size / (1024 * 1024 * 1024)
    return f"{gb:.2f} GB" if gb >= 1.0 else f"{size / (1024 * 1024):.1f} MB"


def resolve_lang_label(lang_raw: str, title_raw: str, fallback: str) -> tuple[str, bool]:
    l_clean = (lang_raw or "").strip().lower()
    t_clean = (title_raw or "").strip()
    t_low = t_clean.lower()
    if l_clean in LANG_NAMES:
        name = LANG_NAMES[l_clean]
        return name, name == "Tamil"
    for key, val in LANG_NAMES.items():
        if len(key) >= 3 and re.search(rf"\b{re.escape(key)}\b", t_low):
            return val, val == "Tamil"
    if t_clean and t_clean.lower() not in ("und", "unknown", "stereo", "aac", "ac3", "eac3"):
        return t_clean[:18], "tamil" in t_low
    if l_clean and l_clean != "und":
        return l_clean.upper()[:8], False
    return fallback, False


def is_video_msg(msg: Message) -> bool:
    if msg.video or msg.animation:
        return True
    if msg.document:
        mime = (msg.document.mime_type or "").lower()
        name = (msg.document.file_name or "").lower()
        return mime.startswith("video/") or name.endswith(VIDEO_EXTS)
    return False


def get_media_info(msg: Message) -> Optional[dict]:
    if not is_video_msg(msg):
        return None
    media = msg.video or msg.document or msg.animation
    title = str(getattr(media, "file_name", None) or msg.caption or f"Movie_{msg.id}.mp4").strip()
    mime = getattr(media, "mime_type", None) or "video/mp4"
    size = int(getattr(media, "file_size", None) or 0)
    raw_dur = int(getattr(media, "duration", None) or 0)
    duration = 0 if (size > 20 * 1024 * 1024 and raw_dur < 30) else raw_dur
    width = int(getattr(media, "width", 0) or 0)
    height = int(getattr(media, "height", 0) or 0)
    return {
        "id": f"{msg.chat.id}_{msg.id}",
        "source_type": "telegram",
        "ingest_state": "",
        "ingest_progress": 0,
        "chat_id": msg.chat.id,
        "message_id": msg.id,
        "title": title,
        "mime_type": mime,
        "file_size": size,
        "duration": duration,
        "width": width,
        "height": height,
        "quality": detect_quality(title, width, height),
        "audio_codec": "",
        "audio_channels": 0,
        "compat_audio": item_requires_remux(title),
        "audio_tracks": [],
        "default_audio_idx": 0,
        "subtitles": [],
        "probed": False,
        "status": "working",
        "added_at": int(time.time()),
    }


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
            st_state = m.get("ingest_state")
            st_pct = int(m.get("ingest_progress") or 0)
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
                break
    table = format_yplay_table_rows(items, start_num=1)
    txt = f"<b>🎬 YPlay — Movie & File Library</b>\nUpdated: <code>{fmt_clock_now()}</code>\n<pre>{html.escape(table)}</pre>"
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("➕ Add", callback_data="yp:add"), InlineKeyboardButton("🗑 Remove", callback_data="yp:remove")],
        [InlineKeyboardButton("🔄 Refresh", callback_data="yp:refresh")],
    ])
    return txt, kb


def safe_item_dir(item_id: str) -> Path:
    p = CACHE_DIR / "".join(c for c in item_id if c.isalnum() or c in ("_", "-"))
    p.mkdir(parents=True, exist_ok=True)
    return p


def block_path(item_id: str, b_idx: int) -> Path:
    return safe_item_dir(item_id) / f"{b_idx}.blk"


def write_block_sync(path: Path, data: bytes):
    if path.exists():
        return
    tmp = path.with_suffix(f".{os.getpid()}.tmp")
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
    if write_disk:
        asyncio.create_task(asyncio.to_thread(write_block_sync, block_path(item_id, b_idx), data))


async def get_cached_block(item_id: str, b_idx: int) -> Optional[bytes]:
    key = (item_id, b_idx)
    hit = MEM_BLOCK_CACHE.get(key)
    if hit is not None:
        MEM_BLOCK_CACHE.move_to_end(key)
        return hit
    p = block_path(item_id, b_idx)
    if p.exists():
        raw = await asyncio.to_thread(p.read_bytes)
        if raw:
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
        if not src_file.exists():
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
    for sub_f in SUB_CACHE_DIR.glob(f"{safe}_*.vtt"):
        try:
            sub_f.unlink()
        except Exception:
            pass


def remove_item_from_all_device_progress(item_ids: list[str]):
    if not item_ids:
        return
    prog = read_json(PROGRESS_FILE, {})
    if not isinstance(prog, dict):
        return
    changed = False
    for did in list(prog.keys()):
        if isinstance(prog[did], dict):
            for iid in item_ids:
                if iid in prog[did]:
                    prog[did].pop(iid, None)
                    changed = True
    if changed:
        write_json(PROGRESS_FILE, prog)


def cleanup_orphan_tmps_sync():
    for tmp in CACHE_DIR.glob("*/*.tmp"):
        try:
            tmp.unlink()
        except Exception:
            pass
    for entry in INGEST_DIR.iterdir():
        try:
            if entry.is_dir():
                shutil.rmtree(entry, ignore_errors=True)
            else:
                entry.unlink(missing_ok=True)
        except Exception:
            pass


def get_cache_stats_sync() -> tuple[int, int]:
    files = [f for f in CACHE_DIR.glob("*/*.blk") if f.exists()]
    return len(files), sum(f.stat().st_size for f in files)


def prune_cache_sync(force: bool = False):
    global LAST_CACHE_PRUNE
    now = time.time()
    if not force and (now - LAST_CACHE_PRUNE) < CACHE_PRUNE_COOLDOWN:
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


# =============================================================================
# DIRECT LINK EXPIRATION DETECTOR, FAST SOCKET ABORT & AUTO-KICKOUT
# =============================================================================
def _safe_close(obj):
    try:
        obj.close()
    except Exception:
        pass


def _force_abort_http_resp(resp):
    """Shut down the underlying TCP socket immediately so blocked reads stop pulling bytes on seek/disconnect."""
    try:
        fp = getattr(resp, "fp", None)
        raw = getattr(fp, "raw", None)
        sock = getattr(raw, "_sock", None)
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
    except Exception:
        pass
    _safe_close(resp)


def _read_http_fast(resp, size: int = STREAM_READ_SIZE) -> bytes:
    """Use read1() when available so HTTPResponse yields the first arriving packet without waiting to fill `size`."""
    read1 = getattr(resp, "read1", None)
    if callable(read1):
        return read1(size)
    return resp.read(size)


def _open_http_upstream_sync(url: str, req_headers: dict):
    try:
        resp = urllib.request.urlopen(urllib.request.Request(url, headers=req_headers), timeout=12)
        code = getattr(resp, "status", 200)
        ctype = str(resp.headers.get("Content-Type") or "").lower()
        if code in EXPIRED_HTTP_CODES or code >= 500 or "text/html" in ctype or "application/json" in ctype:
            _safe_close(resp)
            return "expired", None
        return "ok", resp
    except urllib.error.HTTPError as e:
        return ("expired", None) if (e.code in EXPIRED_HTTP_CODES or e.code >= 500) else ("error", None)
    except Exception:
        return "error", None


def check_http_link_alive_sync(url: str) -> bool:
    if not url:
        return False
    status, resp = _open_http_upstream_sync(url, {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        "Accept": "*/*", "Range": "bytes=0-1023",
    })
    if resp is not None:
        _safe_close(resp)
    return status != "expired"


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
    t = prewarm_tasks.pop(item_id, None)
    if t and not t.done():
        t.cancel()
    if item_id.startswith("ing_"):
        cleanup_ingest_job(item_id.replace("ing_", "", 1))
    await asyncio.to_thread(delete_item_cache_sync, item_id)
    title = str(target_row.get("title") or "Direct Link")
    broadcast_event("library", {"removed_ids": [item_id], "expired_ids": [item_id], "expired_title": title})
    if notify:
        table = "No.  File Title               Status\n--------------------------------------\n" + f"{str(target_idx).ljust(4)} {truncate_text(title, 23).ljust(24)} 🔴 Expired"
        await notify_owner(f"⚠️ <b>Direct Link Expired & Removed</b>\n<pre>{html.escape(table)}</pre>\n<i>Kicked out from YPlay automatically.</i>")
    return True


async def check_expired_http_items(manual_refresh: bool = False):
    items = get_library_items()
    http_items = [r for r in items if r.get("source_type") == "http" and r.get("source_url") and (manual_refresh or r.get("ingest_state") != "storing")]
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
            if SYSTEM_STOPPED or count_online_devices() == 0:
                continue
            await live_check_channels(manual_refresh=False)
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
        try:
            channels = int(s.get("channels") or 0)
        except Exception:
            channels = 0
        label, is_tamil = resolve_lang_label(tags.get("language", ""), tags.get("title", ""), f"Audio {a_idx + 1}")
        audio_tracks.append({"index": a_idx, "label": label, "codec": codec, "channels": channels, "is_tamil": is_tamil})
        a_idx += 1

    default_audio_idx = next((tr["index"] for tr in audio_tracks if tr["is_tamil"]), 0)
    subtitles, seen_sub_labels, s_idx = [], set(), 0
    for s in streams:
        if not isinstance(s, dict) or s.get("codec_type") != "subtitle":
            continue
        codec = str(s.get("codec_name") or "").lower()
        if codec in TEXT_SUB_CODECS:
            tags = s.get("tags") if isinstance(s.get("tags"), dict) else {}
            label, _ = resolve_lang_label(tags.get("language", ""), tags.get("title", ""), f"Sub {len(subtitles) + 1}")
            norm_lbl = label.strip().lower()
            if norm_lbl not in seen_sub_labels:
                seen_sub_labels.add(norm_lbl)
                subtitles.append({"index": s_idx, "label": label, "codec": codec})
        s_idx += 1

    first_codec = audio_tracks[0]["codec"] if audio_tracks else ""
    first_channels = int(audio_tracks[0].get("channels") or 0) if audio_tracks else 0
    needs_remux = item_requires_remux(title_hint, first_codec, first_channels)
    w, h = int(v_stream.get("width") or 0), int(v_stream.get("height") or 0)
    try:
        dur = int(float(fmt_info.get("duration") or 0))
    except Exception:
        dur = 0
    if file_size > 20 * 1024 * 1024 and dur < 30:
        dur = 0
    return {
        "audio_codec": first_codec,
        "audio_channels": first_channels,
        "compat_audio": needs_remux,
        "audio_tracks": audio_tracks,
        "default_audio_idx": default_audio_idx,
        "subtitles": subtitles,
        "width": w, "height": h, "duration": dur,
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
            row["subtitles"] = info.get("subtitles", [])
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
                row["ingest_state"] = state
                row["ingest_progress"] = p_clean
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
    trigger_shutdown_wake()
    async with play_proc_lock:
        for key in list(active_play_procs.keys()):
            proc = active_play_procs.pop(key, None)
            if proc and proc.returncode is None:
                try:
                    proc.kill()
                except Exception:
                    pass


async def get_tg_message(item: dict, force_refresh: bool = False) -> Message:
    item_id = item["id"]
    if not force_refresh and item_id in msg_cache:
        return msg_cache[item_id]
    if len(msg_cache) > 40:
        msg_cache.clear()
    msg = await tg_client.get_messages(int(item["chat_id"]), int(item["message_id"]))
    if not (msg.video or msg.document or msg.animation):
        raise HTTPException(status_code=404, detail="Media missing in Telegram")
    msg_cache[item_id] = msg
    return msg


async def cache_span(item: dict, start_block: int, count: int):
    if count <= 0 or item.get("source_type", "telegram") != "telegram":
        return
    msg = await get_tg_message(item)
    buf, curr_b, end_b = bytearray(), start_block, start_block + count - 1
    async for chunk in tg_client.stream_media(msg, offset=start_block):
        if ACTIVE_STREAMS_COUNT > 0:
            break
        buf.extend(chunk)
        while len(buf) >= CHUNK_SIZE and curr_b <= end_b:
            put_cached_block(item["id"], curr_b, bytes(buf[:CHUNK_SIZE]), write_disk=True)
            del buf[:CHUNK_SIZE]
            curr_b += 1
        if curr_b > end_b:
            break
    if buf and curr_b <= end_b:
        put_cached_block(item["id"], curr_b, bytes(buf), write_disk=True)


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
                await cache_span(item, 0, head_count)
            if ACTIVE_STREAMS_COUNT > 0:
                return
            if total_blocks > 3:
                tail_start = max(head_count, total_blocks - 2)
                if not all(block_path(item_id, b).exists() for b in range(tail_start, total_blocks)):
                    await cache_span(item, tail_start, total_blocks - tail_start)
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


def trigger_prewarm(item: dict):
    if item.get("source_type", "telegram") != "telegram" or ACTIVE_STREAMS_COUNT > 0:
        return
    item_id = item["id"]
    if item_id in prewarm_tasks:
        return
    if block_path(item_id, 0).exists() and item.get("probed") and int(item.get("duration") or 0) >= 30:
        return
    prewarm_tasks[item_id] = asyncio.create_task(prewarm_head_tail(item))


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
    items.append(item)
    write_json(LIBRARY_FILE, items)
    broadcast_event("library")
    if item.get("source_type", "telegram") == "telegram":
        trigger_prewarm(item)
    return True, len(items), item


# =============================================================================
# DIRECT HTTP/HTTPS LINK INGEST + SMART <= 2GB TELEGRAM AUTO-STORE
# =============================================================================
def inspect_http_link_sync(url: str) -> tuple[bool, str, dict]:
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        "Accept": "*/*", "Range": "bytes=0-1023",
    }
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=12) as resp:
            code = getattr(resp, "status", 200)
            if code < 200 or code >= 400:
                return False, f"Server returned HTTP {code}.", {}
            ctype = str(resp.headers.get("Content-Type") or "").lower()
            if "text/html" in ctype or "application/json" in ctype:
                return False, "Link points to a webpage, not a direct video download link.", {}
            cr = str(resp.headers.get("Content-Range") or "")
            cl = str(resp.headers.get("Content-Length") or "")
            total_size = 0
            if "/" in cr:
                try:
                    total_size = int(cr.split("/")[-1].strip())
                except Exception:
                    pass
            if total_size <= 0 and cl.isdigit():
                total_size = int(cl)
            cd = str(resp.headers.get("Content-Disposition") or "")
            m_fn = re.search(r'filename\*?=(?:UTF-8\'\')?["\']?([^"\';\r\n]+)', cd, re.IGNORECASE)
            fname = unquote(m_fn.group(1)).strip() if m_fn else ""
            if not fname:
                path_name = unquote(Path(urlparse(url).path).name).strip()
                if path_name and "." in path_name:
                    fname = path_name
            if not fname:
                fname = f"Movie_{int(time.time())}.mp4"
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
    req = urllib.request.Request(url, headers={
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        "Accept": "*/*",
    })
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


async def upload_and_hotswap_to_telegram(item_id, job_id, file_path, title, duration, width, height, chat_id, status_msg, state_ref):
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
    items = get_library_items()
    swapped_pos = 0
    for idx, row in enumerate(items, start=1):
        if row.get("id") == item_id:
            row["source_type"] = "telegram"
            row["ingest_state"] = ""
            row["ingest_progress"] = 0
            row["chat_id"] = sent_msg.chat.id
            row["message_id"] = sent_msg.id
            row["file_size"] = total_sz or row.get("file_size") or 0
            row.pop("source_url", None)
            swapped_pos = idx
            break
    if swapped_pos > 0:
        write_json(LIBRARY_FILE, items)
        msg_cache[item_id] = sent_msg
        broadcast_event("library")
        await safe_edit_message(status_msg, build_ingest_table_html(title, total_sz, f"Saved in Telegram (#{swapped_pos})", 100, "<i>Stored permanently in this chat for future re-use.</i>"))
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
                done = int(state_ref.get("downloaded") or 0)
                tot = int(state_ref.get("total_size") or total_size or 0)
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
                await safe_edit_message(status_msg, build_ingest_table_html(title, actual_size, "Direct Play Mode", 100, "<i>Streaming directly from link without Telegram storage.</i>"))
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
        "ingest_state": "storing" if should_store else "direct",
        "ingest_progress": 1 if should_store else 0,
        "title": title, "mime_type": meta["mime_type"], "file_size": total_size,
        "duration": int(parsed.get("duration") or 0),
        "width": int(parsed.get("width") or 0), "height": int(parsed.get("height") or 0),
        "quality": detect_quality(title, int(parsed.get("width") or 0), int(parsed.get("height") or 0)),
        "audio_codec": parsed.get("audio_codec", ""),
        "audio_channels": int(parsed.get("audio_channels") or 0),
        "compat_audio": bool(parsed.get("compat_audio", False)),
        "audio_tracks": parsed.get("audio_tracks", []), "default_audio_idx": int(parsed.get("default_audio_idx", 0)),
        "subtitles": parsed.get("subtitles", []), "probed": True, "status": "working", "added_at": int(time.time()),
    }
    _, pos, _ = save_media_to_queue(item)
    if should_store:
        state_ref = {"cancelled": False, "downloaded": 0, "total_size": total_size}
        state_ref["task"] = asyncio.create_task(
            run_http_ingest_worker(item_id, job_id, final_url, title, total_size, int(parsed.get("duration") or 0),
                                   int(parsed.get("width") or 0), int(parsed.get("height") or 0), msg.chat.id, status_msg, state_ref)
        )
        ingest_jobs[job_id] = state_ref
        await safe_edit_message(status_msg, build_ingest_table_html(title, total_size, f"Added #{pos} · Downloading", 1))
    else:
        await safe_edit_message(status_msg, build_ingest_table_html(title, total_size, f"Added #{pos} · Direct Play (> 2 GB)", 100))


# =============================================================================
# /status — INSTANT REAL-TIME SYSTEM STATUS
# =============================================================================
async def build_status_html() -> str:
    devices = get_devices_ordered()
    dev_total = len(devices)
    dev_online = sum(1 for d in devices if d.get("is_online"))
    dev_live = sum(1 for d in devices if d.get("is_online") and d.get("activity") == "live")
    dev_yplay = sum(1 for d in devices if d.get("is_online") and d.get("activity") == "yplay")
    chans = get_channels_sorted()
    ch_working = sum(1 for c in chans if c.get("status") == "online")
    ch_offline = len(chans) - ch_working
    ch_monitored = ch_offline if (dev_online > 0 and not SYSTEM_STOPPED) else 0
    yp_items = get_library_items()
    yp_working = sum(1 for m in yp_items if m.get("status") != "error")
    _, blk_bytes = await asyncio.to_thread(get_cache_stats_sync)
    sys = await asyncio.to_thread(get_sys_stats)
    tunnel = await asyncio.to_thread(get_active_tunnel_url, False)
    monitor_status = "Suspended (Shutdown)" if SYSTEM_STOPPED else (f"Active ({ch_monitored} offline)" if ch_monitored > 0 else "Idle (Zero-Load)")
    sections = [
        "<b>📊 YStream Complete System Status</b>", f"Updated: <code>{fmt_clock_now()}</code>\n",
        "<b>A. Device Statistics</b>",
        "<pre>" + html.escape("\n".join([
            f"Total Devices         : {dev_total}", f"Currently Live (🟢)   : {dev_online}",
            f"Currently Offline     : {dev_total - dev_online}", f"Watching Live TV (📺) : {dev_live}",
            f"Watching YPlay (🎬)   : {dev_yplay}",
        ])) + "</pre>\n",
        "<b>B. Live TV Statistics</b>",
        "<pre>" + html.escape("\n".join([
            f"Configured Channels   : {len(chans)}", f"Working Channels (🟢) : {ch_working}",
            f"Offline Channels (🔴) : {ch_offline}", f"Actively Monitored    : {ch_monitored}",
        ])) + "</pre>\n",
        "<b>C. YPlay Statistics</b>",
        "<pre>" + html.escape("\n".join([
            f"Total Files Available : {len(yp_items)}", f"Playable Files (🟢)   : {yp_working}",
            f"Error Files (🔴)      : {len(yp_items) - yp_working}", f"Active Streams        : {ACTIVE_STREAMS_COUNT}",
        ])) + "</pre>\n",
        "<b>D. System Activity</b>",
        "<pre>" + html.escape("\n".join([
            f"Telegram Bot          : {'Connected' if tg_client.is_connected else 'Offline'}",
            f"Server Status         : {'SYSTEM SHUTDOWN' if SYSTEM_STOPPED else 'ACTIVE'}",
            f"Live TV Service       : {'Stopped' if SYSTEM_STOPPED else 'Operational'}",
            f"YPlay Service         : {'Stopped' if SYSTEM_STOPPED else 'Operational'}",
            f"Background Monitor    : {monitor_status}",
            f"Last System Update    : {fmt_ago(LAST_SYSTEM_UPDATE)}",
            f"Cache / RAM / Disk    : {fmt_bytes(blk_bytes)} | {sys['mem_used_mb']}/{sys['mem_total_mb']}MB | {sys['disk_used_gb']:.1f}/{sys['disk_total_gb']:.1f}GB",
            f"Server Uptime         : {fmt_uptime(time.time() - START_TIME)}",
        ])) + "</pre>",
    ]
    if tunnel:
        sections.append(f"\n<b>Tunnel URL:</b>\n<code>{html.escape(tunnel)}</code>")
    return "\n".join(sections)


# =============================================================================
# TELEGRAM BOT COMMANDS & INTERACTIVE MANAGEMENT
# =============================================================================
@tg_client.on_message(filters.private & filters.command("start"))
async def cmd_start(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True):
        return
    bot_dialog_state.pop(int(msg.from_user.id), None)
    await msg.reply_text(
        f"<b>YStream Bot Active</b>\nSystem State: <code>{'SYSTEM SHUTDOWN (send /resume)' if SYSTEM_STOPPED else 'ACTIVE'}</code>\n\n"
        f"• /YStream — Manage Live TV channels\n• /YPlay — Manage YPlay movies & files\n"
        f"• /device — View live & past devices\n• /status — Complete system status",
        parse_mode=enums.ParseMode.HTML,
    )


@tg_client.on_message(filters.private & filters.command("ystream"))
async def cmd_ystream(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True):
        return
    bot_dialog_state.pop(int(msg.from_user.id), None)
    txt, kb = build_ystream_dashboard()
    await msg.reply_text(txt, parse_mode=enums.ParseMode.HTML, reply_markup=kb)


@tg_client.on_message(filters.private & filters.command("yplay"))
async def cmd_yplay(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True):
        return
    bot_dialog_state.pop(int(msg.from_user.id), None)
    txt, kb = build_yplay_dashboard()
    await msg.reply_text(txt, parse_mode=enums.ParseMode.HTML, reply_markup=kb)


@tg_client.on_message(filters.private & filters.command("device"))
async def cmd_device(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True):
        return
    bot_dialog_state.pop(int(msg.from_user.id), None)
    txt, kb = build_device_dashboard_text()
    await msg.reply_text(txt, parse_mode=enums.ParseMode.HTML, reply_markup=kb)


@tg_client.on_message(filters.private & filters.command("status"))
async def cmd_status(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True):
        return
    bot_dialog_state.pop(int(msg.from_user.id), None)
    txt = await build_status_html()
    await msg.reply_text(txt, parse_mode=enums.ParseMode.HTML, reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh", callback_data="st:refresh")]]))


@tg_client.on_message(filters.private & filters.command("shutdown"))
async def cmd_shutdown(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True):
        return
    bot_dialog_state.pop(int(msg.from_user.id), None)
    set_system_stopped(True)
    asyncio.create_task(kill_all_play_procs())
    await msg.reply_text("<b>System Shutdown Activated.</b>\nAll TV & Browser screens are now blacked out with the System Shutdown alert.\nSend /resume to continue playback immediately.", parse_mode=enums.ParseMode.HTML)


@tg_client.on_message(filters.private & filters.command(["resume", "poweron"]))
async def cmd_resume(_, msg: Message):
    if not authorize_user(msg.from_user, allow_claim=True):
        return
    bot_dialog_state.pop(int(msg.from_user.id), None)
    set_system_stopped(False)
    await msg.reply_text("<b>System Resumed.</b>\nPlayback restored immediately on TV & Browser.", parse_mode=enums.ParseMode.HTML)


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
        await tg_client.send_message(chat_id, f"<pre>{html.escape(format_yplay_table_rows([item], start_num=pos))}</pre>\n\n✅ File successfully added at position <code>{pos}</code> in YPlay.", parse_mode=enums.ParseMode.HTML)
    else:
        lines = ["No.  File Title", "----------------------------------------------"]
        for pos, item in added_records:
            q_str = detect_quality(item.get("title", ""), int(item.get("width") or 0), int(item.get("height") or 0))
            lines.append(f"{str(pos).ljust(4)} {truncate_text(item.get('title') or 'Untitled', 34)}")
            lines.append(f"     {q_str} · 1Lang · 🟢")
        await tg_client.send_message(chat_id, f"✅ <b>{len(added_records)} files successfully added to YPlay:</b>\n<pre>{html.escape(chr(10).join(lines))}</pre>", parse_mode=enums.ParseMode.HTML)


@tg_client.on_message(filters.private & ~filters.command(["start", "ystream", "yplay", "device", "status", "shutdown", "resume", "poweron"]))
async def on_interactive_input(_, msg: Message):
    try:
        if not authorize_user(msg.from_user, allow_claim=True):
            return
        uid = int(msg.from_user.id)
        st = bot_dialog_state.get(uid)
        mode = st.get("mode") if isinstance(st, dict) else None
        if bool(msg.video or msg.document or msg.animation or msg.photo or msg.audio or msg.voice or msg.sticker):
            if mode != "yp_add":
                await msg.reply_text("⚠️ <b>Upload Blocked</b>\nFiles shared directly are not added to YPlay.\nPlease open /YPlay and tap <b>➕ Add</b> first.", parse_mode=enums.ParseMode.HTML)
                return
            if not is_video_msg(msg):
                await msg.reply_text("❌ <b>Unsupported File Format</b>\nSend a video file (<code>.mp4</code>, <code>.mkv</code>, <code>.webm</code>, <code>.mov</code>, <code>.avi</code>) or a Direct HTTP/HTTPS download link.", parse_mode=enums.ParseMode.HTML)
                return
            info = get_media_info(msg)
            if not info:
                await msg.reply_text("❌ Could not read video metadata.", parse_mode=enums.ParseMode.HTML)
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

        if mode == "yp_add":
            parsed_u = urlparse(text)
            if parsed_u.scheme in ("http", "https") and parsed_u.netloc and " " not in text:
                asyncio.create_task(handle_direct_link_add(msg, text))
                return
            await msg.reply_text("❌ <b>Invalid Input</b>\nSend a valid video file or an <code>http(s)://</code> direct download link.", parse_mode=enums.ParseMode.HTML)
            return

        if mode == "ys_add":
            ok, err_msg, parsed = validate_channel_lines(text)
            if not ok or not parsed:
                await msg.reply_text(err_msg, parse_mode=enums.ParseMode.HTML)
                return
            name, url, logo, kid, key = parsed
            chans = get_channels_sorted()
            if any(c.get("name", "").strip().lower() == name.lower() or c.get("url", "").strip() == url for c in chans):
                await msg.reply_text("⚠️ <b>Duplicate Channel</b>\nThis channel name or stream link already exists in /YStream.", parse_mode=enums.ParseMode.HTML)
                return
            next_num = max([int(c.get("num") or 0) for c in chans], default=0) + 1
            new_ch = make_channel_obj(next_num, name, url, logo, kid, key)
            is_working = (await asyncio.to_thread(probe_stream_url_sync, url, bool(kid and key))) == "online"
            new_ch["status"] = "online" if is_working else "offline"
            new_ch["client_failed"] = not is_working
            new_ch["failed_at"] = 0 if is_working else int(time.time())
            chans.append(new_ch)
            write_json(CHANNELS_FILE, chans)
            broadcast_event("channels")
            bot_dialog_state.pop(uid, None)
            dash_txt, dash_kb = build_ystream_dashboard()
            note = f"✅ <b>Channel #{next_num} ({html.escape(name)}) added (🟢 Working)!</b>" if is_working else f"⚠️ <b>Channel #{next_num} ({html.escape(name)}) added as 🔴 Offline</b>."
            await msg.reply_text(f"{note}\n\n{dash_txt}", parse_mode=enums.ParseMode.HTML, reply_markup=dash_kb)
            return

        if mode == "ys_remove":
            tokens = [t for t in re.split(r"[\s,]+", text) if t]
            if not tokens or any(not t.isdigit() for t in tokens):
                await msg.reply_text("❌ <b>Invalid Channel Number</b>\nSend a valid number (e.g. <code>1</code>) or multiple (e.g. <code>1 2 4</code>).", parse_mode=enums.ParseMode.HTML)
                return
            nums = list(dict.fromkeys(int(t) for t in tokens))
            chans = get_channels_sorted()
            existing = {int(c.get("num") or 0) for c in chans}
            missing = [n for n in nums if n not in existing]
            if missing:
                await msg.reply_text(f"❌ <b>Channel Not Found:</b> <code>{', '.join(map(str, missing))}</code>", parse_mode=enums.ParseMode.HTML)
                return
            write_json(CHANNELS_FILE, [c for c in chans if int(c.get("num") or 0) not in set(nums)])
            broadcast_event("channels")
            bot_dialog_state.pop(uid, None)
            dash_txt, dash_kb = build_ystream_dashboard()
            await msg.reply_text(f"✅ <b>Removed channel(s):</b> <code>{', '.join(map(str, nums))}</code>\n\n{dash_txt}", parse_mode=enums.ParseMode.HTML, reply_markup=dash_kb)
            return

        if mode == "ys_edit_num":
            if not text.isdigit():
                await msg.reply_text("❌ Enter a valid channel number.", parse_mode=enums.ParseMode.HTML)
                return
            target_num = int(text)
            ch = next((c for c in get_channels_sorted() if int(c.get("num") or 0) == target_num), None)
            if not ch:
                await msg.reply_text(f"❌ Channel <code>{target_num}</code> does not exist.", parse_mode=enums.ParseMode.HTML)
                return
            bot_dialog_state[uid] = {"mode": "ys_edit_data", "num": target_num}
            cur_block = f"{ch.get('name')}\n{ch.get('url')}\n{ch.get('logo')}" + (f"\n{ch.get('kid')}\n{ch.get('key')}" if ch.get("kid") and ch.get("key") else "")
            await msg.reply_text(f"<b>Editing Channel #{target_num}</b>\n<pre>{html.escape(cur_block)}</pre>\n\nSend updated details (3 or 5 lines):", parse_mode=enums.ParseMode.HTML)
            return

        if mode == "ys_edit_data":
            target_num = int(st.get("num") or 0)
            ok, err_msg, parsed = validate_channel_lines(text)
            if not ok or not parsed:
                await msg.reply_text(err_msg, parse_mode=enums.ParseMode.HTML)
                return
            name, url, logo, kid, key = parsed
            chans = get_channels_sorted()
            ch = next((c for c in chans if int(c.get("num") or 0) == target_num), None)
            if not ch:
                bot_dialog_state.pop(uid, None)
                await msg.reply_text("❌ Channel no longer exists.", parse_mode=enums.ParseMode.HTML)
                return
            has_keys = bool(kid and key)
            ch["name"], ch["url"], ch["logo"] = name, url, logo
            ch["type"] = "dash-clearkey" if has_keys else ("dash" if ".mpd" in url.lower() else "hls")
            ch["short"] = re.sub(r"[^A-Za-z0-9]", "", name).upper()[:6] or f"CH{target_num}"
            if has_keys:
                ch["kid"], ch["key"] = kid, key
            else:
                ch.pop("kid", None)
                ch.pop("key", None)
            is_working = (await asyncio.to_thread(probe_stream_url_sync, url, has_keys)) == "online"
            ch["status"] = "online" if is_working else "offline"
            ch["client_failed"] = not is_working
            ch["failed_at"] = 0 if is_working else int(time.time())
            write_json(CHANNELS_FILE, chans)
            broadcast_event("channels")
            bot_dialog_state.pop(uid, None)
            dash_txt, dash_kb = build_ystream_dashboard()
            await msg.reply_text(f"{'✅' if is_working else '⚠️'} <b>Channel #{target_num} updated ({'🟢 Working' if is_working else '🔴 Offline'})!</b>\n\n{dash_txt}", parse_mode=enums.ParseMode.HTML, reply_markup=dash_kb)
            return

        if mode == "yp_remove":
            tokens = [t for t in re.split(r"[\s,]+", text) if t]
            if not tokens or any(not t.isdigit() for t in tokens):
                await msg.reply_text("❌ <b>Invalid File Number</b>\nSend a valid number (e.g. <code>1</code>) or multiple (e.g. <code>1 2 4</code>).", parse_mode=enums.ParseMode.HTML)
                return
            nums = list(dict.fromkeys(int(t) for t in tokens))
            items = get_library_items()
            invalid = [n for n in nums if n < 1 or n > len(items)]
            if invalid:
                await msg.reply_text(f"❌ <b>File Number Not Found:</b> <code>{', '.join(map(str, invalid))}</code>", parse_mode=enums.ParseMode.HTML)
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
                t = prewarm_tasks.pop(rid, None)
                if t and not t.done():
                    t.cancel()
                if rid.startswith("ing_"):
                    cleanup_ingest_job(rid.replace("ing_", "", 1))
                await asyncio.to_thread(delete_item_cache_sync, rid)
            broadcast_event("library", {"removed_ids": removed_ids})
            bot_dialog_state.pop(uid, None)
            dash_txt, dash_kb = build_yplay_dashboard()
            await msg.reply_text(f"✅ <b>Removed file(s) & renumbered YPlay list:</b>\n\n{dash_txt}", parse_mode=enums.ParseMode.HTML, reply_markup=dash_kb)
            return

        if mode == "dev_info":
            if not text.isdigit():
                await msg.reply_text("❌ Enter a valid device number.", parse_mode=enums.ParseMode.HTML)
                return
            dev = next((d for d in get_devices_ordered() if d.get("num") == int(text)), None)
            if not dev:
                await msg.reply_text(f"❌ Device <code>#{text}</code> not found.", parse_mode=enums.ParseMode.HTML)
                return
            bot_dialog_state.pop(uid, None)
            act = dev.get("activity") or "idle"
            m_num = int(dev.get("media_num") or 0)
            act_label = (f"📺 Live TV (#{m_num})" if m_num > 0 else "📺 Live TV") if act == "live" else ((f"🎬 YPlay (#{m_num})" if m_num > 0 else "🎬 YPlay") if act == "yplay" else "💤 Idle")
            is_live_now = bool(dev.get("is_online"))
            info_lines = [
                f"Device Number  : #{dev.get('num')}", f"Device Name    : {dev.get('name')}",
                f"Device Type    : {dev.get('device_type') or classify_device_type(dev.get('device_id', ''), dev.get('user_agent', ''))}",
                f"Device ID      : {dev.get('device_id')}", f"Status         : {'Online 🟢' if is_live_now else 'Offline 🔴'}",
                f"Mode           : {act_label}", f"{('Playing Now' if is_live_now else 'Last Watched').ljust(14)} : {dev.get('playing') or 'None'}",
                f"First Visited  : {fmt_ist_full(float(dev.get('created_at') or 0))}",
                f"Last Active    : {fmt_ist_full(float(dev.get('last_seen') or 0))} ({fmt_ago(float(dev.get('last_seen') or 0))})",
            ]
            await msg.reply_text(
                f"<b>📱 Device Details</b>\n<pre>{html.escape(chr(10).join(info_lines))}</pre>", parse_mode=enums.ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🗑 Remove from List", callback_data=f"dev:del_id:{dev.get('device_id')}")], [InlineKeyboardButton("⬅️ Back to Devices", callback_data="dev:refresh")]]),
            )
            return

        if mode == "dev_remove":
            if not text.isdigit():
                await msg.reply_text("❌ Enter a valid device number.", parse_mode=enums.ParseMode.HTML)
                return
            dev = next((d for d in get_devices_ordered() if d.get("num") == int(text)), None)
            if not dev:
                await msg.reply_text(f"❌ Device <code>#{text}</code> not found.", parse_mode=enums.ParseMode.HTML)
                return
            DEVICES_MEM.pop(dev.get("device_id"), None)
            flush_devices_to_disk(force=True)
            bot_dialog_state.pop(uid, None)
            dash_txt, dash_kb = build_device_dashboard_text()
            await msg.reply_text(f"🗑 <b>Removed {html.escape(dev.get('name') or 'Device')}</b>\n\n{dash_txt}", parse_mode=enums.ParseMode.HTML, reply_markup=dash_kb)
    except Exception as exc:
        print(f"[Interactive input error] {exc}")


@tg_client.on_callback_query()
async def on_callback(_, cq: CallbackQuery):
    try:
        if not authorize_user(cq.from_user, allow_claim=True):
            return
        uid, data = int(cq.from_user.id), str(cq.data or "")
        if data == "ys:refresh":
            await cq.answer("Checking offline streams...")
            bot_dialog_state.pop(uid, None)
            await live_check_channels(manual_refresh=True)
            await safe_edit_message(cq.message, *build_ystream_dashboard())
        elif data == "ys:add":
            await cq.answer()
            bot_dialog_state[uid] = {"mode": "ys_add"}
            await cq.message.reply_text("<b>Add Live TV Channel</b>\nSend <b>3 lines</b>:\n<code>Channel Name\nLive Stream Link\nlogoname.webp</code>\n\nOr <b>5 lines</b> for ClearKey DRM.", parse_mode=enums.ParseMode.HTML)
        elif data == "ys:remove":
            await cq.answer()
            bot_dialog_state[uid] = {"mode": "ys_remove"}
            await cq.message.reply_text("<b>Remove Live TV Channel(s)</b>\nEnter channel number(s) (e.g. <code>1</code> or <code>1 2 4</code>):", parse_mode=enums.ParseMode.HTML)
        elif data == "ys:edit":
            await cq.answer()
            bot_dialog_state[uid] = {"mode": "ys_edit_num"}
            await cq.message.reply_text("<b>Edit Live TV Channel</b>\nEnter the channel number:", parse_mode=enums.ParseMode.HTML)
        elif data == "yp:refresh":
            await cq.answer("Checking links & refreshing YPlay...")
            bot_dialog_state.pop(uid, None)
            await check_expired_http_items(manual_refresh=True)
            await safe_edit_message(cq.message, *build_yplay_dashboard())
        elif data == "yp:add":
            await cq.answer()
            bot_dialog_state[uid] = {"mode": "yp_add"}
            await cq.message.reply_text("<b>Add to YPlay</b>\nSend a <b>video file</b> (<code>.mp4</code>, <code>.mkv</code>, etc.) or a <b>direct download link</b> (<code>https://...</code>).", parse_mode=enums.ParseMode.HTML)
        elif data == "yp:remove":
            await cq.answer()
            bot_dialog_state[uid] = {"mode": "yp_remove"}
            await cq.message.reply_text("<b>Remove File(s) from YPlay</b>\nEnter file number(s) (e.g. <code>1</code> or <code>1 2 4</code>):", parse_mode=enums.ParseMode.HTML)
        elif data == "dev:refresh":
            await cq.answer("Refreshing devices...")
            bot_dialog_state.pop(uid, None)
            await safe_edit_message(cq.message, *build_device_dashboard_text())
        elif data == "dev:info_prompt":
            await cq.answer()
            bot_dialog_state[uid] = {"mode": "dev_info"}
            await cq.message.reply_text("Enter the device number to inspect:", parse_mode=enums.ParseMode.HTML)
        elif data == "dev:remove_prompt":
            await cq.answer()
            bot_dialog_state[uid] = {"mode": "dev_remove"}
            await cq.message.reply_text("Enter the device number to remove:", parse_mode=enums.ParseMode.HTML)
        elif data.startswith("dev:del_id:"):
            await cq.answer("Removed")
            rec = DEVICES_MEM.pop(data.split(":", 2)[2], None)
            flush_devices_to_disk(force=True)
            txt, kb = build_device_dashboard_text()
            await safe_edit_message(cq.message, f"🗑 <b>Removed {html.escape(str(rec.get('name') if isinstance(rec, dict) else 'Device'))}</b>\n\n{txt}", kb)
        elif data == "st:refresh":
            await cq.answer("Refreshing status...")
            await safe_edit_message(cq.message, await build_status_html(), InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh", callback_data="st:refresh")]]))
    except Exception as exc:
        print(f"[Callback error] {exc}")


# =============================================================================
# FASTAPI LIFECYCLE & ENDPOINTS
# =============================================================================
@app.on_event("startup")
async def startup():
    await asyncio.to_thread(cleanup_orphan_tmps_sync)
    await tg_client.start()
    try:
        await tg_client.set_bot_commands([
            BotCommand("start", "Confirm bot status & menu"),
            BotCommand("ystream", "Manage Live TV channels"),
            BotCommand("yplay", "Manage YPlay movies & files"),
            BotCommand("device", "View live & past devices"),
            BotCommand("status", "Complete system status"),
            BotCommand("shutdown", "Emergency system shutdown"),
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
    await kill_all_play_procs()
    for t in list(prewarm_tasks.values()):
        t.cancel()
    for jid in list(ingest_jobs.keys()):
        cleanup_ingest_job(jid)
    try:
        await tg_client.stop()
    except Exception:
        pass


@app.options("/{full_path:path}")
async def preflight_handler():
    return Response(status_code=200, headers={"Access-Control-Allow-Origin": "*", "Access-Control-Allow-Methods": "GET, POST, OPTIONS, HEAD", "Access-Control-Allow-Headers": "*"})


@app.get("/health")
async def health():
    tunnel = await asyncio.to_thread(get_active_tunnel_url, False)
    return {
        "status": "ok", "stopped": SYSTEM_STOPPED, "bot_connected": tg_client.is_connected,
        "yplay_count": len(get_library_items()), "channel_count": len(get_channels_sorted()), "tunnel_url": tunnel,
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
    rec = record_device_activity(device_id=device_id, user_agent=str(request.headers.get("user-agent") or ""), client_model=model, platform=platform, activity=activity, playing=playing, media_num=num)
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
    return {"ok": mark_device_offline_now(raw_id)}


@app.get("/api/channels")
async def api_channels():
    return {"stopped": SYSTEM_STOPPED, "channels": get_channels_sorted()}


@app.post("/api/channels/{num}/report_error")
async def api_channel_report_error(num: int):
    await mark_channel_status(num, "offline", notify=True, from_client=True)
    return {"ok": True, "num": num, "status": "offline"}


@app.get("/api/yplay/library")
async def yplay_library(device_id: str = ""):
    clean_did = re.sub(r"[^a-zA-Z0-9_-]", "", str(device_id or ""))[:64]
    prog_all = read_json(PROGRESS_FILE, {})
    dev_prog = prog_all.get(clean_did, {}) if (clean_did and isinstance(prog_all, dict)) else {}
    if not isinstance(dev_prog, dict):
        dev_prog = {}
    items = get_library_items()
    enriched, prewarmed_one = [], False
    for idx, x in enumerate(items):
        row = dict(x)
        stype = row.get("source_type", "telegram")
        f_size, cur_dur = int(row.get("file_size") or 0), int(row.get("duration") or 0)
        if not prewarmed_one and ACTIVE_STREAMS_COUNT == 0 and stype == "telegram" and (not row.get("probed") or (f_size > 20 * 1024 * 1024 and cur_dur < 30)):
            trigger_prewarm(row)
            prewarmed_one = True
        row["index"], row["number"] = idx, idx + 1
        row["source_type"] = stype
        row["ingest_state"] = str(row.get("ingest_state") or "")
        row["ingest_progress"] = int(row.get("ingest_progress") or 0)
        row["quality"] = detect_quality(row.get("title", ""), int(row.get("width") or 0), int(row.get("height") or 0))
        item_prog = dev_prog.get(str(row.get("id")), {})
        row["progress_sec"] = int(item_prog.get("position") or 0) if isinstance(item_prog, dict) else 0
        enriched.append(row)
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
        if not isinstance(body, dict):
            body = {}
    except Exception:
        body = {}
    clean_did = re.sub(r"[^a-zA-Z0-9_-]", "", str(body.get("device_id") or request.query_params.get("device_id") or ""))[:64]
    item_id = str(body.get("id") or "")
    if len(clean_did) < 6 or not item_id:
        return {"ok": False}
    pos = max(0, int(body.get("position") or 0))
    explicit_seek, completed = bool(body.get("explicit_seek", False)), bool(body.get("completed", False))
    _, item = find_yplay_item(item_id)
    if not item:
        return {"ok": False}
    prog_all = read_json(PROGRESS_FILE, {})
    if not isinstance(prog_all, dict):
        prog_all = {}
    dev_map = prog_all.get(clean_did)
    if not isinstance(dev_map, dict):
        dev_map = {}
    prev_rec = dev_map.get(item_id, {})
    prev = int(prev_rec.get("position") or 0) if isinstance(prev_rec, dict) else 0
    dur = int(item.get("duration") or 0)
    if completed and dur > 30 and pos >= dur - 20:
        dev_map[item_id] = {"position": 0, "updated_at": int(time.time())}
    elif explicit_seek:
        dev_map[item_id] = {"position": pos, "updated_at": int(time.time())}
    else:
        if prev > 120 and pos < int(prev * 0.5):
            return {"ok": True, "progress_sec": prev, "ignored_regression": True}
        if pos > prev or abs(pos - prev) <= 30:
            dev_map[item_id] = {"position": pos, "updated_at": int(time.time())}
    prog_all[clean_did] = dev_map
    write_json(PROGRESS_FILE, prog_all)
    return {"ok": True}


@app.api_route("/api/yplay/stream/{item_ref}", methods=["GET", "HEAD"])
async def yplay_stream(item_ref: str, request: Request):
    if SYSTEM_STOPPED:
        raise HTTPException(status_code=503, detail="System shutdown")
    _, item = find_yplay_item(item_ref)
    if not item:
        raise HTTPException(status_code=404, detail="Movie not found in YPlay queue")
    item_id, source_type = item["id"], item.get("source_type", "telegram")
    mime = item.get("mime_type") or "video/mp4"

    # 1. Direct HTTP/HTTPS Link Byte-Range Proxy (read1 64 KiB + immediate socket abort + RAM cache)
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
        if request.method == "HEAD":
            if not await asyncio.to_thread(check_http_link_alive_sync, src_url):
                asyncio.create_task(kickout_expired_yplay_item(item_id, notify=True))
                raise HTTPException(status_code=410, detail="Direct link expired")
            headers = {"Accept-Ranges": "bytes", "Content-Type": mime, "Cache-Control": "no-cache"}
            status_code = 200
            if total_size > 0 and end_byte >= start_byte:
                headers["Content-Length"] = str(end_byte - start_byte + 1)
                if range_header:
                    headers["Content-Range"] = f"bytes {start_byte}-{end_byte}/{total_size}"
                    status_code = 206
            return Response(status_code=status_code, headers=headers)

        cached_slices, pos = [], start_byte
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
            cached_slices.append(hit[b_off : b_off + take])
            pos += take

        upstream_resp = None
        if not (total_size > 0 and pos > end_byte):
            req_headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36", "Accept": "*/*"}
            if pos > 0 or end_byte >= 0:
                req_headers["Range"] = f"bytes={pos}-{end_byte if end_byte >= 0 else ''}"
            open_status, upstream_resp = await asyncio.to_thread(_open_http_upstream_sync, src_url, req_headers)
            if open_status == "expired":
                asyncio.create_task(kickout_expired_yplay_item(item_id, notify=True))
                if not cached_slices:
                    raise HTTPException(status_code=410, detail="Direct link expired")
            elif open_status == "error" and not cached_slices:
                raise HTTPException(status_code=502, detail="Upstream direct link unreachable")

        headers = {"Accept-Ranges": "bytes", "Content-Type": mime, "Cache-Control": "no-cache"}
        status_code = 200
        if total_size > 0 and end_byte >= start_byte:
            headers["Content-Length"] = str(end_byte - start_byte + 1)
            if range_header:
                headers["Content-Range"] = f"bytes {start_byte}-{end_byte}/{total_size}"
                status_code = 206
        if upstream_resp is not None and pos > 0 and getattr(upstream_resp, "status", 200) == 200 and not cached_slices:
            status_code = 200
            headers.pop("Content-Range", None)
            cl = str(upstream_resp.headers.get("Content-Length") or "")
            if cl.isdigit():
                headers["Content-Length"] = cl
            else:
                headers.pop("Content-Length", None)

        async def http_proxy_gen():
            global ACTIVE_STREAMS_COUNT
            ACTIVE_STREAMS_COUNT += 1
            stop_ev = threading.Event()
            active_stop_events.add(stop_ev)
            q: asyncio.Queue[Optional[bytes]] = asyncio.Queue(maxsize=24)
            try:
                for slc in cached_slices:
                    if SYSTEM_STOPPED or await request.is_disconnected():
                        if upstream_resp is not None:
                            await asyncio.to_thread(_force_abort_http_resp, upstream_resp)
                        return
                    yield slc
                if upstream_resp is None:
                    return
                loop = asyncio.get_running_loop()

                def _pump():
                    try:
                        while not stop_ev.is_set() and not SYSTEM_STOPPED:
                            chunk = _read_http_fast(upstream_resp, STREAM_READ_SIZE)
                            if not chunk or stop_ev.is_set() or SYSTEM_STOPPED:
                                break
                            fut = asyncio.run_coroutine_threadsafe(q.put(chunk), loop)
                            while not fut.done():
                                if stop_ev.is_set() or SYSTEM_STOPPED:
                                    try:
                                        loop.call_soon_threadsafe(fut.cancel)
                                    except Exception:
                                        pass
                                    return
                                try:
                                    fut.result(timeout=0.3)
                                    break
                                except concurrent.futures.TimeoutError:
                                    continue
                                except Exception:
                                    return
                    except Exception:
                        pass
                    finally:
                        _safe_close(upstream_resp)

                        def _push_eof():
                            if q.full():
                                try:
                                    q.get_nowait()
                                except Exception:
                                    pass
                            try:
                                q.put_nowait(None)
                            except Exception:
                                pass

                        try:
                            loop.call_soon_threadsafe(_push_eof)
                        except Exception:
                            pass

                asyncio.create_task(asyncio.to_thread(_pump))
                blk_idx, blk_buf = pos // CHUNK_SIZE, (bytearray() if (pos % CHUNK_SIZE) == 0 else None)
                while True:
                    if SYSTEM_STOPPED or stop_ev.is_set() or await request.is_disconnected():
                        break
                    try:
                        blk = await asyncio.wait_for(q.get(), timeout=0.35)
                    except asyncio.TimeoutError:
                        continue
                    if blk is None:
                        break
                    yield blk
                    if blk_buf is not None:
                        blk_buf.extend(blk)
                        while len(blk_buf) >= CHUNK_SIZE:
                            put_cached_block(item_id, blk_idx, bytes(blk_buf[:CHUNK_SIZE]), write_disk=False)
                            del blk_buf[:CHUNK_SIZE]
                            blk_idx += 1
            finally:
                stop_ev.set()
                active_stop_events.discard(stop_ev)
                if upstream_resp is not None:
                    asyncio.create_task(asyncio.to_thread(_force_abort_http_resp, upstream_resp))
                ACTIVE_STREAMS_COUNT = max(0, ACTIVE_STREAMS_COUNT - 1)
                while not q.empty():
                    try:
                        q.get_nowait()
                    except Exception:
                        break

        return StreamingResponse(http_proxy_gen(), status_code=status_code, headers=headers, media_type=mime)

    # 2. Telegram Media Stream (64 MB RAM + 1.5 GB Disk Cache, zero prewarm contention)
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

    headers = {"Accept-Ranges": "bytes", "Content-Type": mime, "Cache-Control": "no-cache", "Content-Length": str(end_byte - start_byte + 1)}
    status_code = 200
    if range_header:
        headers["Content-Range"] = f"bytes {start_byte}-{end_byte}/{total_size}"
        status_code = 206
    if request.method == "HEAD":
        return Response(status_code=status_code, headers=headers)

    async def continuous_gen():
        global ACTIVE_STREAMS_COUNT
        ACTIVE_STREAMS_COUNT += 1
        pos, retries = start_byte, 0
        try:
            while pos <= end_byte:
                if SYSTEM_STOPPED or await request.is_disconnected():
                    break
                b_idx = pos // CHUNK_SIZE
                cached_raw = await get_cached_block(item_id, b_idx)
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
                    refresh_msg = await get_tg_message(item, force_refresh=(retries > 0))
                    async for chunk in tg_client.stream_media(refresh_msg, offset=b_idx):
                        if SYSTEM_STOPPED or await request.is_disconnected():
                            return
                        chunk_len = len(chunk)
                        if chunk_len == 0:
                            continue
                        chunk_end = cursor + chunk_len
                        if pos < chunk_end and pos <= end_byte:
                            s_off = max(0, pos - cursor)
                            e_off = min(chunk_len, end_byte - cursor + 1)
                            if e_off > s_off:
                                yield chunk[s_off:e_off]
                                pos += (e_off - s_off)
                                progressed = True
                                retries = 0
                        cursor = chunk_end
                        buf.extend(chunk)
                        while len(buf) >= CHUNK_SIZE:
                            put_cached_block(item_id, stream_block, bytes(buf[:CHUNK_SIZE]), write_disk=True)
                            del buf[:CHUNK_SIZE]
                            stream_block += 1
                        if pos > end_byte:
                            asyncio.create_task(asyncio.to_thread(prune_cache_sync, False))
                            return
                        if (item_id, stream_block) in MEM_BLOCK_CACHE and pos >= stream_block * CHUNK_SIZE:
                            break
                    if buf:
                        put_cached_block(item_id, stream_block, bytes(buf), write_disk=True)
                except Exception as exc:
                    msg_cache.pop(item_id, None)
                    retries += 1
                    if retries > 4:
                        print(f"[Stream abort {item_id} at {pos}] {exc}")
                        break
                    await asyncio.sleep(min(1.5, 0.3 * retries))
                    continue
                if not progressed and pos <= end_byte:
                    retries += 1
                    if retries > 4:
                        break
                    await asyncio.sleep(0.3)
            asyncio.create_task(asyncio.to_thread(prune_cache_sync, False))
        finally:
            ACTIVE_STREAMS_COUNT = max(0, ACTIVE_STREAMS_COUNT - 1)

    return StreamingResponse(continuous_gen(), status_code=status_code, headers=headers, media_type=mime)


@app.api_route("/api/yplay/play/{item_ref}", methods=["GET", "HEAD"])
async def yplay_play_stream(item_ref: str, request: Request, t: float = 0.0, q: str = "orig", a: int = 0, device_id: str = ""):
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

    tracks = item.get("audio_tracks") or []
    sel_track = next((tr for tr in tracks if isinstance(tr, dict) and int(tr.get("index", -1)) == audio_idx), None)
    sel_codec = str((sel_track or {}).get("codec") or (item.get("audio_codec") if audio_idx == 0 else "") or "").lower()
    sel_channels = int((sel_track or {}).get("channels") or (item.get("audio_channels") if audio_idx == 0 else 0) or 0)
    can_copy_audio = bool(not is_transcode and sel_codec in MP4_COPY_AUDIO_CODECS and 0 < sel_channels <= 2)

    cmd = ["ffmpeg", "-nostdin", "-loglevel", "error", "-probesize", "2M", "-analyzeduration", "2000000", "-fflags", "+nobuffer+genpts"]
    if seek_sec > 0.1:
        if not is_transcode:
            cmd.append("-noaccurate_seek")
        cmd.extend(["-ss", f"{seek_sec:.2f}"])
    cmd.extend(["-i", f"http://127.0.0.1:8000/api/yplay/stream/{item_id}", "-map", "0:v:0", "-map", f"0:a:{audio_idx}?"])
    if is_transcode:
        h = int(q_clean)
        rate = "1600k" if h == 720 else ("850k" if h == 480 else "480k")
        buf = "3200k" if h == 720 else ("1700k" if h == 480 else "960k")
        cmd.extend([
            "-vf", f"scale=trunc(oh*a/16)*16:{h},format=yuv420p",
            "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
            "-crf", "26", "-maxrate", rate, "-bufsize", buf, "-fps_mode", "cfr", "-threads", "2",
        ])
    else:
        cmd.extend(["-c:v", "copy"])

    if can_copy_audio:
        cmd.extend(["-c:a", "copy"])
    else:
        cmd.extend(["-c:a", "aac", "-ac", "2", "-b:a", "128k", "-af", "aresample=async=1000"])

    cmd.extend([
        "-avoid_negative_ts", "make_zero", "-f", "mp4",
        "-movflags", "frag_keyframe+empty_moov+default_base_moof+negative_cts_offsets", "pipe:1",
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
                try:
                    chunk = await asyncio.wait_for(proc.stdout.read(STREAM_READ_SIZE), timeout=0.5)
                except asyncio.TimeoutError:
                    continue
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


@app.get("/api/yplay/sub/{item_ref}/{sub_idx}.vtt")
async def yplay_sub_vtt(item_ref: str, sub_idx: int, t: float = 0.0, dur: float = 600.0):
    if SYSTEM_STOPPED:
        raise HTTPException(status_code=503, detail="System shutdown")
    _, item = find_yplay_item(item_ref)
    if not item:
        raise HTTPException(status_code=404, detail="Movie not found")
    safe_id = "".join(c for c in item["id"] if c.isalnum() or c in ("_", "-"))
    start_sec, win_sec = max(0, int(t or 0)), min(900, max(120, int(dur or 600)))
    cache_file = SUB_CACHE_DIR / f"{safe_id}_{sub_idx}_{start_sec}_{win_sec}.vtt"
    if cache_file.exists() and cache_file.stat().st_size > 15:
        return Response(content=await asyncio.to_thread(cache_file.read_text, "utf-8", "ignore"), media_type="text/vtt", headers={"Cache-Control": "no-store"})
    cmd = [
        "ffmpeg", "-nostdin", "-loglevel", "error", "-probesize", "2M", "-analyzeduration", "2000000",
        "-ss", str(start_sec), "-i", f"http://127.0.0.1:8000/api/yplay/stream/{item['id']}",
        "-t", str(win_sec), "-vn", "-an", "-map", f"0:s:{max(0, sub_idx)}", "-f", "webvtt", "pipe:1",
    ]
    try:
        proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=22)
        vtt = out.decode("utf-8", errors="ignore").strip() if out else ""
    except Exception:
        vtt = ""
    if not vtt or "-->" not in vtt:
        raise HTTPException(status_code=422, detail="Subtitle track is empty or unreadable")
    await asyncio.to_thread(cache_file.write_text, vtt + "\n", "utf-8")
    return Response(content=vtt + "\n", media_type="text/vtt", headers={"Cache-Control": "no-store"})
