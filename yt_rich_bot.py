import asyncio
import html
import json
import logging
import os
import re
import sqlite3
from collections import defaultdict, deque
from typing import Any

import aiohttp
import yt_dlp
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command
from aiogram.types import (
    BotCommand,
    CallbackQuery,
    FSInputFile,
    ForceReply,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LinkPreviewOptions,
    Message,
)
from dotenv import load_dotenv

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
TELEGRAM_API_BASE = os.getenv("TELEGRAM_API_BASE", "https://api.telegram.org").rstrip("/")
TELEGRAM_API_URL = f"{TELEGRAM_API_BASE}/bot{BOT_TOKEN}"
DOWNLOAD_DIR = os.getenv("DOWNLOAD_DIR", "downloads")
DB_PATH = os.getenv("PLAYLIST_DB", "playlists.db")
COOKIES_FILE = os.getenv("COOKIES_FILE", "").strip()
SEARCH_LIMIT = max(1, min(10, int(os.getenv("SEARCH_LIMIT", "10"))))
PLAYLIST_LIMIT = max(1, min(30, int(os.getenv("PLAYLIST_LIMIT", "15"))))
AUTO_CLEANUP = os.getenv("AUTO_CLEANUP", "1") == "1"
MAX_FILE_MB = int(os.getenv("MAX_FILE_MB", "45"))
HEALTH_PORT = int(os.getenv("HEALTH_PORT", "0"))
POPULAR_QUERIES = [
    q.strip()
    for q in os.getenv(
        "POPULAR_QUERIES",
        "Young Thug Hot,Young Thug Digits,Young Thug Relationship,NAV WOAH Young Thug,Gunna Fukumean",
    ).split(",")
    if q.strip()
]
BRAND = "M U S ! K"
REQUEST_TIMEOUT = 40

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(BRAND)

if not BOT_TOKEN or BOT_TOKEN == "YOUR_NEW_BOT_TOKEN_HERE":
    raise RuntimeError("Please set your real BOT_TOKEN in .env")

bot = Bot(
    token=BOT_TOKEN,
    default=DefaultBotProperties(parse_mode=ParseMode.HTML),
)
dp = Dispatcher()
http_session: aiohttp.ClientSession | None = None

chat_locks: dict[int, asyncio.Lock] = defaultdict(asyncio.Lock)
pending_create_pl: set[int] = set()
pending_add_track: dict[int, int] = {}

user_state: dict[int, dict[str, Any]] = defaultdict(
    lambda: {
        "query": "",
        "title": "No track selected",
        "channel": "-",
        "duration": "-",
        "url": "https://www.youtube.com",
        "file_path": "",
        "status": "Idle",
        "player_msg_id": None,
        "search_msg_id": None,
        "playlist_msg_id": None,
        "search_title": "SEARCH LIST",
        "search_results": [],
        "selected_idx": 0,
        "queue": deque(),
        "queued_keys": set(),
        "history": deque(maxlen=15),
    }
)

URL_RE = re.compile(r"^https?://", re.IGNORECASE)

SMALL_CAPS = str.maketrans(
    "abcdefghijklmnopqrstuvwxyz",
    "ᴀʙᴄᴅᴇꜰɢʜɪᴊᴋʟᴍɴᴏᴘǫʀꜱᴛᴜᴠᴡxʏᴢ",
)


def to_small_caps(text: str) -> str:
    return text.lower().translate(SMALL_CAPS)


def clear_pending(chat_id: int) -> None:
    pending_create_pl.discard(chat_id)
    pending_add_track.pop(chat_id, None)


def get_db() -> sqlite3.Connection:
    parent = os.path.dirname(os.path.abspath(DB_PATH))
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=15, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def init_db() -> None:
    with get_db() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS playlists (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER NOT NULL,
                name TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS playlist_tracks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                playlist_id INTEGER NOT NULL,
                title TEXT NOT NULL,
                channel TEXT NOT NULL DEFAULT '-',
                duration TEXT NOT NULL DEFAULT '-',
                url TEXT NOT NULL,
                FOREIGN KEY(playlist_id) REFERENCES playlists(id) ON DELETE CASCADE
            )
            """
        )
        conn.commit()


def db_list_playlists(chat_id: int) -> list[dict[str, Any]]:
    with get_db() as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            """
            SELECT p.id, p.name, COUNT(t.id) AS track_count
            FROM playlists p
            LEFT JOIN playlist_tracks t ON t.playlist_id = p.id
            WHERE p.chat_id = ?
            GROUP BY p.id
            ORDER BY p.id DESC
            """,
            (chat_id,),
        ).fetchall()
        return [dict(r) for r in rows]


def db_create_playlist(chat_id: int, name: str) -> int:
    clean = name.strip()[:48] or "Untitled Playlist"
    with get_db() as conn:
        cur = conn.execute(
            "INSERT INTO playlists (chat_id, name) VALUES (?, ?)",
            (chat_id, clean),
        )
        conn.commit()
        return int(cur.lastrowid)


def db_delete_playlist(chat_id: int, playlist_id: int) -> None:
    with get_db() as conn:
        conn.execute("DELETE FROM playlist_tracks WHERE playlist_id = ?", (playlist_id,))
        conn.execute("DELETE FROM playlists WHERE id = ? AND chat_id = ?", (playlist_id, chat_id))
        conn.commit()


def db_get_playlist(chat_id: int, playlist_id: int) -> dict[str, Any] | None:
    with get_db() as conn:
        conn.row_factory = sqlite3.Row
        pl = conn.execute(
            "SELECT id, name FROM playlists WHERE id = ? AND chat_id = ?",
            (playlist_id, chat_id),
        ).fetchone()
        if not pl:
            return None
        tracks = conn.execute(
            "SELECT id, title, channel, duration, url FROM playlist_tracks WHERE playlist_id = ? ORDER BY id ASC",
            (playlist_id,),
        ).fetchall()
        return {"id": pl["id"], "name": pl["name"], "tracks": [dict(t) for t in tracks]}


def db_add_track(playlist_id: int, track: dict[str, str]) -> None:
    with get_db() as conn:
        conn.execute(
            """
            INSERT INTO playlist_tracks (playlist_id, title, channel, duration, url)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                playlist_id,
                (track.get("title") or "Untitled")[:120],
                (track.get("channel") or "-")[:64],
                (track.get("duration") or "-")[:16],
                track.get("url") or "https://www.youtube.com",
            ),
        )
        conn.commit()


def fmt_duration(seconds: Any) -> str:
    if not isinstance(seconds, (int, float)) or seconds <= 0:
        return "-"
    total = int(seconds)
    m, s = divmod(total, 60)
    h, m = divmod(m, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m:02d}:{s:02d}"


def safe_filename(name: str) -> str:
    cleaned = re.sub(r'[\\/:*?"<>|]+', "_", name).strip()
    return cleaned[:70] or "track"


def base_ydl_opts(noplaylist: bool = True) -> dict[str, Any]:
    opts: dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": noplaylist,
    }
    if COOKIES_FILE and os.path.isfile(COOKIES_FILE):
        opts["cookiefile"] = COOKIES_FILE
    return opts


def _normalize_entry(entry: dict[str, Any]) -> dict[str, str]:
    vid = str(entry.get("id") or "")
    raw_url = str(entry.get("webpage_url") or entry.get("url") or "")
    if raw_url.startswith("http"):
        webpage_url = raw_url
    elif vid:
        webpage_url = f"https://www.youtube.com/watch?v={vid}"
    else:
        webpage_url = "https://www.youtube.com"
    return {
        "id": vid,
        "title": str(entry.get("title") or "Untitled"),
        "channel": str(entry.get("uploader") or entry.get("channel") or "-"),
        "duration": fmt_duration(entry.get("duration")),
        "url": webpage_url,
    }


def search_yt_list(query: str, limit: int = SEARCH_LIMIT) -> list[dict[str, str]]:
    opts = base_ydl_opts(noplaylist=True)
    opts.update({"extract_flat": "in_playlist", "skip_download": True})
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(f"ytsearch{limit}:{query}", download=False)
        entries = info.get("entries") if isinstance(info, dict) else []
        return [_normalize_entry(e) for e in (entries or [])[:limit] if isinstance(e, dict)]


def fetch_popular_tracks(queries: list[str]) -> list[dict[str, str]]:
    results: list[dict[str, str]] = []
    for q in queries[:SEARCH_LIMIT]:
        found = search_yt_list(q, limit=1)
        results.append(found[0] if found else {"id": "", "title": q, "channel": "-", "duration": "-", "url": ""})
    return results


def fetch_playlist_tracks(url: str, limit: int = PLAYLIST_LIMIT) -> tuple[str, list[dict[str, str]]]:
    opts = base_ydl_opts(noplaylist=False)
    opts.update({"extract_flat": "in_playlist", "skip_download": True, "playlistend": limit})
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(url, download=False)
        if not isinstance(info, dict):
            return "PLAYLIST", []
        pl_title = str(info.get("title") or "PLAYLIST")
        entries = info.get("entries") or []
        tracks = [_normalize_entry(e) for e in entries[:limit] if isinstance(e, dict)]
        return pl_title, tracks


def download_yt_audio(target: str, out_dir: str = DOWNLOAD_DIR) -> dict[str, Any]:
    os.makedirs(out_dir, exist_ok=True)
    opts = base_ydl_opts(noplaylist=True)
    opts.update(
        {
            "format": "bestaudio[ext=m4a]/bestaudio/best",
            "default_search": "ytsearch1",
            "outtmpl": f"{out_dir}/%(id)s.%(ext)s",
        }
    )
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(target, download=True)
        entry = info["entries"][0] if isinstance(info, dict) and "entries" in info else info
        file_path = ydl.prepare_filename(entry)
        size_mb = os.path.getsize(file_path) / (1024 * 1024) if os.path.exists(file_path) else 0.0
        return {
            "title": str(entry.get("title") or target),
            "channel": str(entry.get("uploader") or entry.get("channel") or "-"),
            "duration": fmt_duration(entry.get("duration")),
            "url": str(entry.get("webpage_url") or entry.get("url") or "https://www.youtube.com"),
            "file_path": file_path,
            "size_mb": round(size_mb, 2),
        }


def rich_playlists_html(chat_id: int, playlist_id: int | None = None) -> str:
    brand_sc = html.escape(to_small_caps(BRAND))
    if playlist_id is not None:
        pl = db_get_playlist(chat_id, playlist_id)
        if not pl:
            return rich_playlists_html(chat_id, None)
        tracks = pl["tracks"]
        rows = "".join(
            f"<tr><td><code>{i + 1}</code></td><td>{html.escape(t['title'][:38])}</td><td><code>{html.escape(t['duration'])}</code></td></tr>"
            for i, t in enumerate(tracks[:12])
        ) or "<tr><td>-</td><td>Empty playlist</td><td>-</td></tr>"
        return f"""\
<h1>{brand_sc} · <code>{html.escape(pl['name'][:28])}</code></h1>
<p><b>PLAYLIST</b> <mark>{len(tracks)} TRACKS</mark></p>
<table>
<tr><th>#</th><th>TRACK</th><th>TIME</th></tr>
{rows}
</table>
<tg-button-row align="center">
<tg-button type="callback_data" style="success" data="pl:play:{pl['id']}">Play All</tg-button>
<tg-button type="callback_data" style="primary" data="pl:addcur:{pl['id']}">Add Current</tg-button>
<tg-button type="callback_data" style="link" data="pl:home">Back</tg-button>
</tg-button-row>
<tg-button-row align="center">
<tg-button type="callback_data" style="danger" data="pl:del:{pl['id']}">Delete</tg-button>
</tg-button-row>
<footer>{brand_sc} · <code>PLAYLIST</code></footer>
"""

    items = db_list_playlists(chat_id)
    if not items:
        return f"""\
<h1>{to_small_caps("your playlists")}</h1>
<p><b>NO PLAYLISTS YET</b> <mark>0 SAVED</mark></p>
<aside>Create your own personal queue list and save tracks from search or player.</aside>
<tg-button-row align="center">
<tg-button type="callback_data" style="primary" data="pl:create">+ Create playlist</tg-button>
</tg-button-row>
<footer>{brand_sc} · <code>PLAYLISTS</code></footer>
"""

    rows = "".join(
        f"<tr><td><code>#{i + 1}</code></td><td>{html.escape(it['name'][:32])}</td><td><code>{it['track_count']}</code></td></tr>"
        for i, it in enumerate(items[:10])
    )
    open_row = "".join(
        f'<tg-button type="callback_data" style="primary" data="pl:open:{it["id"]}">#{i + 1}</tg-button>'
        for i, it in enumerate(items[:5])
    )
    return f"""\
<h1>{to_small_caps("your playlists")}</h1>
<p><b>SAVED</b> <mark>{len(items)} LISTS</mark></p>
<table>
<tr><th>#</th><th>NAME</th><th>TRACKS</th></tr>
{rows}
</table>
<tg-button-row align="center">{open_row}</tg-button-row>
<tg-button-row align="center">
<tg-button type="callback_data" style="primary" data="pl:create">+ Create playlist</tg-button>
</tg-button-row>
<footer>{brand_sc} · <code>PLAYLISTS</code></footer>
"""


def rich_search_html(chat_id: int, mode: str = "list") -> str:
    st = user_state[chat_id]
    query_esc = html.escape(st["query"] or "")
    section_sc = html.escape(to_small_caps(st.get("search_title") or "search list"))
    brand_sc = html.escape(to_small_caps(BRAND))
    results: list[dict[str, str]] = st["search_results"]
    idx = max(0, min(int(st.get("selected_idx") or 0), max(0, len(results) - 1)))

    if not results:
        return f"""\
<h1>{brand_sc} · <code>FINDER</code></h1>
<p><b>NO RESULTS</b> <mark>{query_esc[:32]}</mark></p>
<aside>Try <code>/search Young Thug</code>, <code>/popular</code>, or <code>/playlists</code>.</aside>
<footer>{brand_sc} · <code>EMPTY</code></footer>
"""

    if mode == "preview":
        item = results[idx]
        t_esc = html.escape(item["title"])
        ch_esc = html.escape(item["channel"])
        dur_esc = html.escape(item["duration"])
        url_esc = html.escape(item["url"], quote=True)
        prev_sc = html.escape(to_small_caps("track preview"))
        return f"""\
<h1>{prev_sc}</h1>
<p><b>ITEM #{idx + 1} / {len(results)}</b> <mark>{dur_esc}</mark></p>
<aside><b>{t_esc}</b><cite>{ch_esc}</cite></aside>
<table>
<tr><th>FIELD</th><th>VALUE</th></tr>
<tr><td>Source</td><td>{section_sc}</td></tr>
<tr><td>Channel</td><td><code>{ch_esc}</code></td></tr>
<tr><td>Duration</td><td><code>{dur_esc}</code></td></tr>
</table>
<tg-button-row align="center">
<tg-button type="callback_data" style="success" data="srch:play:{idx}">Queue &amp; Play</tg-button>
<tg-button type="copy_text" text="{url_esc}">Copy Link</tg-button>
</tg-button-row>
<tg-button-row align="center">
<tg-button type="callback_data" style="link" data="srch:list">Back to List</tg-button>
<tg-button type="callback_data" style="primary" data="srch:playall">Queue All</tg-button>
</tg-button-row>
<footer>{brand_sc} · <code>PREVIEW</code></footer>
"""

    rows = "".join(
        f"<tr><td><code>#{i + 1}</code></td><td>{html.escape(r['title'][:40])}</td><td><code>{html.escape(r['duration'])}</code></td></tr>"
        for i, r in enumerate(results[:10])
    )
    btn_count = min(10, len(results))
    row_a = "".join(
        f'<tg-button type="callback_data" style="primary" data="srch:preview:{i}">#{i + 1}</tg-button>'
        for i in range(min(5, btn_count))
    )
    row_b = "".join(
        f'<tg-button type="callback_data" style="primary" data="srch:preview:{i}">#{i + 1}</tg-button>'
        for i in range(5, btn_count)
    )
    extra_row = f'<tg-button-row align="center">{row_b}</tg-button-row>' if row_b else ""

    return f"""\
<h1>{brand_sc} · {section_sc}</h1>
<p><b>{query_esc[:32]}</b> <mark>{len(results)} TRACKS</mark></p>
<table>
<tr><th>#</th><th>TRACK</th><th>TIME</th></tr>
{rows}
</table>
<tg-button-row align="center">{row_a}</tg-button-row>
{extra_row}
<tg-button-row align="center">
<tg-button type="callback_data" style="success" data="srch:play:{idx}">Play #{idx + 1}</tg-button>
<tg-button type="callback_data" style="primary" data="srch:playall">Queue All</tg-button>
</tg-button-row>
<footer>{brand_sc} · <code>{len(results)} ITEMS</code></footer>
"""


def rich_player_html(chat_id: int, page: str = "home") -> str:
    st = user_state[chat_id]
    title = html.escape(st["title"] or "No track selected")
    channel = html.escape(st["channel"] or "-")
    duration = html.escape(st["duration"] or "-")
    status = html.escape(st["status"] or "Idle")
    url_escaped = html.escape(st["url"] or "https://www.youtube.com", quote=True)
    queue_len = len(st["queue"])
    history = list(st["history"])
    brand_sc = html.escape(to_small_caps(BRAND))

    if page == "history":
        rows = "".join(
            f"<tr><td><code>{i + 1}</code></td><td>{html.escape(item['title'][:44])}</td><td><code>{html.escape(item['duration'])}</code></td></tr>"
            for i, item in enumerate(history)
        ) or "<tr><td>-</td><td>No recent tracks</td><td>-</td></tr>"
        hist_sc = html.escape(to_small_caps("history"))
        return f"""\
<h1>{brand_sc} · {hist_sc}</h1>
<p><b>RECENT</b> <mark>{len(history)} TRACKS</mark></p>
<table>
<tr><th>#</th><th>TITLE</th><th>TIME</th></tr>
{rows}
</table>
<tg-button-row align="center">
<tg-button type="callback_data" style="primary" data="mus:replay">Play Last</tg-button>
<tg-button type="callback_data" style="link" data="page:home">Player</tg-button>
</tg-button-row>
<footer>{brand_sc} · <code>HISTORY</code></footer>
"""

    list_btn = (
        '<tg-button type="callback_data" style="link" data="srch:list">List</tg-button>'
        if st["search_results"]
        else ""
    )
    player_sc = html.escape(to_small_caps("player"))
    return f"""\
<h1>{brand_sc} · {player_sc}</h1>
<p><b>FINDER · PLAYLISTS · POPULAR</b> <mark>{status}</mark></p>
<aside><b>{title}</b><cite><code>{channel}</code> · <code>{duration}</code></cite></aside>
<table>
<tr><th>FIELD</th><th>VALUE</th></tr>
<tr><td>Track</td><td>{title}</td></tr>
<tr><td>Queue</td><td><code>{queue_len}</code> pending</td></tr>
<tr><td>Status</td><td><code>{status}</code></td></tr>
</table>
<tg-button-row align="center">
<tg-button type="callback_data" style="primary" data="mus:replay">Re-send</tg-button>
<tg-button type="callback_data" style="success" data="mus:next">Next</tg-button>
<tg-button type="copy_text" text="{url_escaped}">Link</tg-button>
</tg-button-row>
<tg-button-row align="center">
<tg-button type="callback_data" style="primary" data="mus:popular">Popular</tg-button>
<tg-button type="callback_data" style="link" data="pl:home">Playlists</tg-button>
{list_btn}
<tg-button type="callback_data" style="link" data="page:history">History</tg-button>
<tg-button type="callback_data" style="link" data="mus:clear">Clear</tg-button>
</tg-button-row>
<details>
<summary><code>COMMANDS</code></summary>
<p><code>/search Young Thug</code> · <code>/popular</code> · <code>/playlists</code> · <code>/playlist &lt;URL&gt;</code></p>
</details>
<footer>{brand_sc} · <code>RENDER V7.1</code></footer>
"""


def fallback_playlists_keyboard(chat_id: int) -> InlineKeyboardMarkup:
    items = db_list_playlists(chat_id)
    rows: list[list[InlineKeyboardButton]] = [
        [InlineKeyboardButton(text="+ Create playlist", callback_data="pl:create")]
    ]
    for it in items[:6]:
        rows.append(
            [InlineKeyboardButton(text=f"{it['name']} ({it['track_count']})", callback_data=f"pl:open:{it['id']}")]
        )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def fallback_player_keyboard(chat_id: int) -> InlineKeyboardMarkup:
    st = user_state[chat_id]
    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(text="Re-send", callback_data="mus:replay"),
            InlineKeyboardButton(text="Next", callback_data="mus:next"),
            InlineKeyboardButton(text="Popular", callback_data="mus:popular"),
        ],
        [
            InlineKeyboardButton(text="Playlists", callback_data="pl:home"),
            InlineKeyboardButton(text="History", callback_data="page:history"),
            InlineKeyboardButton(text="Clear", callback_data="mus:clear"),
        ],
    ]
    if st["search_results"]:
        rows.insert(1, [InlineKeyboardButton(text="List", callback_data="srch:list")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


async def telegram_api(method: str, payload: dict[str, Any]) -> Any:
    if http_session is None or http_session.closed:
        raise RuntimeError("HTTP session is not available")
    async with http_session.post(f"{TELEGRAM_API_URL}/{method}", json=payload) as resp:
        raw = await resp.text()
        data = json.loads(raw)
        if resp.status >= 400 or not data.get("ok"):
            raise RuntimeError(f"{method} failed: {data}")
        return data.get("result")


async def sync_panel(
    chat_id: int,
    kind: str = "player",
    page: str = "home",
    force_new: bool = False,
    playlist_id: int | None = None,
) -> None:
    st = user_state[chat_id]
    if kind == "playlists":
        key = "playlist_msg_id"
        html_body = rich_playlists_html(chat_id, playlist_id)
    elif kind == "search":
        key = "search_msg_id"
        html_body = rich_search_html(chat_id, page)
    else:
        key = "player_msg_id"
        html_body = rich_player_html(chat_id, page)

    msg_id = st.get(key)
    if msg_id and not force_new:
        try:
            await telegram_api(
                "editMessageText",
                {
                    "chat_id": chat_id,
                    "message_id": msg_id,
                    "rich_message": {"html": html_body},
                },
            )
            return
        except Exception as exc:
            if "not modified" in str(exc).lower():
                return
            logger.debug("editMessageText failed for %s: %s", kind, exc)

    try:
        res = await telegram_api(
            "sendRichMessage",
            {
                "chat_id": chat_id,
                "rich_message": {"html": html_body},
                "disable_notification": False,
            },
        )
        if isinstance(res, dict) and "message_id" in res:
            st[key] = res["message_id"]
    except Exception:
        logger.exception("sendRichMessage failed for %s, fallback", kind)
        if kind == "playlists":
            sent = await bot.send_message(
                chat_id=chat_id,
                text=f"<b>{html.escape(to_small_caps('your playlists'))}</b>",
                reply_markup=fallback_playlists_keyboard(chat_id),
                link_preview_options=LinkPreviewOptions(is_disabled=True),
            )
        else:
            sent = await bot.send_message(
                chat_id=chat_id,
                text=f"<b>{html.escape(to_small_caps(BRAND))}</b>\nTrack: <code>{html.escape(st['title'])}</code>\nStatus: <code>{html.escape(st['status'])}</code>",
                reply_markup=fallback_player_keyboard(chat_id),
                link_preview_options=LinkPreviewOptions(is_disabled=True),
            )
        st[key] = sent.message_id


def cleanup_file(path: str) -> None:
    if path and os.path.isfile(path):
        try:
            os.remove(path)
        except OSError:
            pass


def _dedup_key(target: dict[str, str]) -> str:
    return (target.get("url") or target.get("title") or "").strip().lower()


def enqueue_target(chat_id: int, target: dict[str, str]) -> None:
    st = user_state[chat_id]
    key = _dedup_key(target)
    if key and key in st["queued_keys"]:
        return
    if key:
        st["queued_keys"].add(key)
    st["queue"].append((key, target))
    if chat_locks[chat_id].locked():
        st["status"] = f"Queued ({len(st['queue'])})"
    else:
        asyncio.create_task(drain_queue(chat_id))


async def drain_queue(chat_id: int) -> None:
    lock = chat_locks[chat_id]
    async with lock:
        st = user_state[chat_id]
        while st["queue"]:
            key, item = st["queue"].popleft()
            if key:
                st["queued_keys"].discard(key)
            target = item["url"] or item["title"]
            st["status"] = "Downloading..."
            await sync_panel(chat_id, "player", "home")

            file_path = ""
            try:
                meta = await asyncio.to_thread(download_yt_audio, target)
                file_path = meta["file_path"]
                if not os.path.exists(file_path):
                    raise FileNotFoundError("Audio file missing")
                if meta["size_mb"] > MAX_FILE_MB:
                    raise ValueError(f"File too large ({meta['size_mb']}MB > {MAX_FILE_MB}MB)")

                title = item.get("title") or meta["title"]
                channel = item.get("channel") or meta["channel"]
                st.update(
                    {
                        "title": title,
                        "channel": channel,
                        "duration": meta["duration"],
                        "url": meta["url"],
                        "file_path": file_path,
                        "status": "Uploading...",
                    }
                )
                await sync_panel(chat_id, "player", "home")

                await bot.send_audio(
                    chat_id=chat_id,
                    audio=FSInputFile(file_path, filename=f"{safe_filename(title)}.m4a"),
                    title=title[:64],
                    performer=channel[:64] if channel != "-" else None,
                )
                st["status"] = "Ready"
                st["history"].appendleft(
                    {
                        "title": title,
                        "channel": channel,
                        "duration": meta["duration"],
                        "url": meta["url"],
                    }
                )
                await sync_panel(chat_id, "player", "home")
            except Exception as exc:
                logger.exception("Play failed for %s", target)
                st["status"] = f"Error: {str(exc)[:36]}"
                await sync_panel(chat_id, "player", "home")
            finally:
                if AUTO_CLEANUP:
                    cleanup_file(file_path)
                    if st.get("file_path") == file_path:
                        st["file_path"] = ""


@dp.message(Command("start"))
async def cmd_start(message: Message) -> None:
    clear_pending(message.chat.id)
    await sync_panel(message.chat.id, "player", "home", force_new=True)


@dp.message(Command("cancel"))
async def cmd_cancel(message: Message) -> None:
    clear_pending(message.chat.id)
    await message.answer("Pending action cancelled.")


@dp.message(Command("playlists"))
async def cmd_playlists(message: Message) -> None:
    clear_pending(message.chat.id)
    await sync_panel(message.chat.id, "playlists", "home", force_new=True)


@dp.message(Command("search"))
async def cmd_search(message: Message) -> None:
    chat_id = message.chat.id
    clear_pending(chat_id)
    query = (message.text or "").replace("/search", "", 1).strip()
    if not query:
        await message.answer("သုံးပုံ: <code>/search Young Thug</code>")
        return

    st = user_state[chat_id]
    st["query"] = query
    st["search_title"] = "SEARCH LIST"
    st["status"] = f"Searching ({SEARCH_LIMIT})..."
    await sync_panel(chat_id, "search", "list", force_new=True)

    try:
        results = await asyncio.to_thread(search_yt_list, query, SEARCH_LIMIT)
    except Exception as exc:
        logger.exception("Search failed for %s", query)
        st["search_results"] = []
        st["status"] = f"Search error: {str(exc)[:28]}"
        await sync_panel(chat_id, "search", "list")
        return

    st["search_results"] = results
    st["selected_idx"] = 0
    st["status"] = f"Found {len(results)}"
    await sync_panel(chat_id, "search", "list")


@dp.message(Command("popular"))
async def cmd_popular(message: Message) -> None:
    chat_id = message.chat.id
    clear_pending(chat_id)
    st = user_state[chat_id]
    st["query"] = "Trending & Mix"
    st["search_title"] = "POPULAR TRACKS"
    st["status"] = "Loading popular..."
    await sync_panel(chat_id, "search", "list", force_new=True)

    try:
        results = await asyncio.to_thread(fetch_popular_tracks, POPULAR_QUERIES)
    except Exception as exc:
        logger.exception("Popular failed")
        st["search_results"] = []
        st["status"] = f"Popular error: {str(exc)[:28]}"
        await sync_panel(chat_id, "search", "list")
        return

    st["search_results"] = results
    st["selected_idx"] = 0
    st["status"] = f"Popular ({len(results)})"
    await sync_panel(chat_id, "search", "list")


@dp.message(Command("playlist"))
async def cmd_playlist(message: Message) -> None:
    chat_id = message.chat.id
    clear_pending(chat_id)
    url = (message.text or "").replace("/playlist", "", 1).strip()
    if not URL_RE.match(url):
        await message.answer("သုံးပုံ: <code>/playlists</code> (personal) သို့မဟုတ် <code>/playlist &lt;URL&gt;</code>")
        return

    st = user_state[chat_id]
    st["query"] = url
    st["search_title"] = "PLAYLIST"
    st["status"] = "Loading playlist..."
    await sync_panel(chat_id, "search", "list", force_new=True)

    try:
        pl_title, results = await asyncio.to_thread(fetch_playlist_tracks, url, PLAYLIST_LIMIT)
    except Exception as exc:
        logger.exception("Playlist failed for %s", url)
        st["search_results"] = []
        st["status"] = f"Playlist error: {str(exc)[:28]}"
        await sync_panel(chat_id, "search", "list")
        return

    st["search_title"] = pl_title[:32].upper()
    st["search_results"] = results
    st["selected_idx"] = 0
    st["status"] = f"Playlist ({len(results)})"
    await sync_panel(chat_id, "search", "list")


@dp.message(Command("play"))
async def cmd_play(message: Message) -> None:
    chat_id = message.chat.id
    clear_pending(chat_id)
    target = (message.text or "").replace("/play", "", 1).strip()
    if not target:
        await message.answer("သုံးပုံ: <code>/search Young Thug</code>, <code>/popular</code>, <code>/playlists</code>")
        return
    st = user_state[chat_id]
    if URL_RE.match(target):
        if "list=" in target and "/watch" not in target:
            message.text = f"/playlist {target}"
            await cmd_playlist(message)
            return
        enqueue_target(chat_id, {"title": target, "url": target, "channel": "-"})
        await sync_panel(chat_id, "player", "home")
        return
    st["query"] = target
    await cmd_search(message)


@dp.message(F.text & ~F.text.startswith("/"))
async def handle_pending_text(message: Message) -> None:
    chat_id = message.chat.id
    text = (message.text or "").strip()
    if not text:
        return

    if chat_id in pending_create_pl:
        pending_create_pl.discard(chat_id)
        pl_id = db_create_playlist(chat_id, text)
        await sync_panel(chat_id, "playlists", "home", force_new=True, playlist_id=pl_id)
        return

    if chat_id in pending_add_track:
        pl_id = pending_add_track.pop(chat_id)
        if URL_RE.match(text):
            db_add_track(pl_id, {"title": text, "channel": "-", "duration": "-", "url": text})
        else:
            found = await asyncio.to_thread(search_yt_list, text, 1)
            if found:
                db_add_track(pl_id, found[0])
            else:
                db_add_track(pl_id, {"title": text, "channel": "-", "duration": "-", "url": ""})
        await sync_panel(chat_id, "playlists", "home", force_new=True, playlist_id=pl_id)


@dp.callback_query(F.data.startswith("pl:"))
async def cb_playlists(callback: CallbackQuery) -> None:
    await callback.answer()
    if not isinstance(callback.message, Message):
        return
    chat_id = callback.message.chat.id
    user_state[chat_id]["playlist_msg_id"] = callback.message.message_id
    parts = (callback.data or "").split(":")
    action = parts[1] if len(parts) > 1 else "home"

    if action == "home":
        await sync_panel(chat_id, "playlists", "home")
    elif action == "create":
        pending_create_pl.add(chat_id)
        await callback.message.answer(
            "Playlist နာမည် ရိုက်ပို့ပါ:",
            reply_markup=ForceReply(selective=True),
        )
    elif action == "open" and len(parts) == 3:
        pl_id = int(parts[2])
        await sync_panel(chat_id, "playlists", "home", playlist_id=pl_id)
    elif action == "addcur" and len(parts) == 3:
        pl_id = int(parts[2])
        st = user_state[chat_id]
        if st["url"] and st["url"] != "https://www.youtube.com":
            db_add_track(
                pl_id,
                {
                    "title": st["title"],
                    "channel": st["channel"],
                    "duration": st["duration"],
                    "url": st["url"],
                },
            )
            await sync_panel(chat_id, "playlists", "home", playlist_id=pl_id)
        else:
            pending_add_track[chat_id] = pl_id
            await callback.message.answer(
                "ထည့်ချင်တဲ့ သီချင်းနာမည် သို့မဟုတ် URL ရိုက်ပို့ပါ:",
                reply_markup=ForceReply(selective=True),
            )
    elif action == "play" and len(parts) == 3:
        pl_id = int(parts[2])
        pl = db_get_playlist(chat_id, pl_id)
        if pl and pl["tracks"]:
            for t in pl["tracks"]:
                enqueue_target(chat_id, t)
            await sync_panel(chat_id, "player", "home")
    elif action == "del" and len(parts) == 3:
        pl_id = int(parts[2])
        db_delete_playlist(chat_id, pl_id)
        await sync_panel(chat_id, "playlists", "home")


@dp.callback_query(F.data.startswith("srch:"))
async def cb_search(callback: CallbackQuery) -> None:
    await callback.answer()
    if not isinstance(callback.message, Message):
        return
    chat_id = callback.message.chat.id
    st = user_state[chat_id]
    st["search_msg_id"] = callback.message.message_id
    parts = (callback.data or "").split(":")
    action = parts[1] if len(parts) > 1 else "list"
    results: list[dict[str, str]] = st.get("search_results") or []

    if action == "list":
        await sync_panel(chat_id, "search", "list")
    elif action == "preview" and len(parts) == 3:
        try:
            idx = int(parts[2])
        except ValueError:
            return
        if 0 <= idx < len(results):
            st["selected_idx"] = idx
            await sync_panel(chat_id, "search", "preview")
    elif action == "play" and len(parts) == 3:
        try:
            idx = int(parts[2])
        except ValueError:
            return
        if 0 <= idx < len(results):
            chosen = results[idx]
            st["selected_idx"] = idx
            st["url"] = chosen["url"]
            enqueue_target(chat_id, chosen)
            await sync_panel(chat_id, "player", "home")
    elif action == "playall" and results:
        for chosen in results:
            enqueue_target(chat_id, chosen)
        await sync_panel(chat_id, "player", "home")


@dp.callback_query(F.data.startswith("mus:"))
async def cb_music(callback: CallbackQuery) -> None:
    await callback.answer()
    if not isinstance(callback.message, Message):
        return
    chat_id = callback.message.chat.id
    st = user_state[chat_id]
    st["player_msg_id"] = callback.message.message_id
    action = (callback.data or "").split(":", 1)[1]

    if action == "popular":
        st["query"] = "Trending & Mix"
        st["search_title"] = "POPULAR TRACKS"
        results = await asyncio.to_thread(fetch_popular_tracks, POPULAR_QUERIES)
        st["search_results"] = results
        st["selected_idx"] = 0
        await sync_panel(chat_id, "search", "list", force_new=True)
    elif action == "replay":
        path = st.get("file_path") or ""
        if path and os.path.exists(path):
            await bot.send_audio(chat_id=chat_id, audio=FSInputFile(path), title=st["title"][:64])
        elif st.get("history"):
            last = st["history"][0]
            enqueue_target(chat_id, last)
            await sync_panel(chat_id, "player", "home")
        elif st.get("url") and st["url"] != "https://www.youtube.com":
            enqueue_target(chat_id, {"title": st["title"], "url": st["url"], "channel": st["channel"]})
            await sync_panel(chat_id, "player", "home")
    elif action == "next":
        if st["queue"] and not chat_locks[chat_id].locked():
            asyncio.create_task(drain_queue(chat_id))
        else:
            st["status"] = "Queue empty"
            await sync_panel(chat_id, "player", "home")
    elif action == "clear":
        clear_pending(chat_id)
        removed = 0
        if os.path.isdir(DOWNLOAD_DIR):
            for name in os.listdir(DOWNLOAD_DIR):
                p = os.path.join(DOWNLOAD_DIR, name)
                if os.path.isfile(p):
                    cleanup_file(p)
                    removed += 1
        st["file_path"] = ""
        st["queue"].clear()
        st["queued_keys"].clear()
        st["status"] = f"Cleared ({removed})"
        await sync_panel(chat_id, "player", "home")


@dp.callback_query(F.data.startswith("page:"))
async def cb_page(callback: CallbackQuery) -> None:
    await callback.answer()
    if not isinstance(callback.message, Message):
        return
    chat_id = callback.message.chat.id
    user_state[chat_id]["player_msg_id"] = callback.message.message_id
    page = (callback.data or "page:home").split(":", 1)[1]
    await sync_panel(chat_id, "player", page)


async def start_health_server() -> asyncio.AbstractServer | None:
    if HEALTH_PORT <= 0:
        return None

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await reader.read(1024)
            body = b'{"status":"ok"}'
            resp = (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: application/json\r\n"
                + f"Content-Length: {len(body)}\r\n".encode()
                + b"Connection: close\r\n\r\n"
                + body
            )
            writer.write(resp)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "0.0.0.0", HEALTH_PORT)
    logger.info("Health check server listening on 0.0.0.0:%d", HEALTH_PORT)
    return server


async def main() -> None:
    global http_session
    init_db()
    health_server = await start_health_server()
    http_session = aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT, connect=10)
    )
    try:
        await bot.delete_webhook(drop_pending_updates=False)
        await bot.set_my_commands(
            [
                BotCommand(command="start", description="Open music player panel"),
                BotCommand(command="playlists", description="Manage your playlists"),
                BotCommand(command="search", description="Search YT & preview list"),
                BotCommand(command="popular", description="Browse popular tracks"),
                BotCommand(command="playlist", description="Load YT playlist URL"),
                BotCommand(command="play", description="Queue YT URL or search"),
                BotCommand(command="cancel", description="Cancel pending input"),
            ]
        )
        await dp.start_polling(bot, close_bot_session=False)
    finally:
        if health_server is not None:
            health_server.close()
            await health_server.wait_closed()
        if http_session and not http_session.closed:
            await http_session.close()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
