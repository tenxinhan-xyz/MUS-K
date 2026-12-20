import asyncio
import logging
import os
import tempfile
import time
from pathlib import Path
from typing import Dict

import aiohttp
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command
from aiogram.types import FSInputFile, Message

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("musik")

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

BOT_TOKEN = (os.getenv("BOT_TOKEN") or "").strip()
if not BOT_TOKEN or ":" not in BOT_TOKEN:
    raise RuntimeError("Please set your real BOT_TOKEN in Environment or .env")

AUTO_CLEANUP = os.getenv("AUTO_CLEANUP", "1") == "1"
MAX_FILE_MB = int(os.getenv("MAX_FILE_MB", "45"))
PLAYLIST_DB = os.getenv("PLAYLIST_DB", "playlists.db")
AUDIO_PROVIDER_URL = (os.getenv("AUDIO_PROVIDER_URL") or "").strip()
COOLDOWN_SEC = int(os.getenv("COOLDOWN_SEC", "8"))
MAX_CONCURRENT = int(os.getenv("MAX_CONCURRENT", "2"))

_last_req: Dict[int, float] = {}
_sem = asyncio.Semaphore(MAX_CONCURRENT)

dp = Dispatcher()


def _check_cooldown(user_id: int) -> int:
    now = time.monotonic()
    prev = _last_req.get(user_id, 0.0)
    rem = int(COOLDOWN_SEC - (now - prev))
    if rem > 0:
        return rem
    _last_req[user_id] = now
    return 0


@dp.message(Command("start"))
async def cmd_start(msg: Message) -> None:
    await msg.answer(
        "M U S ! K ready.\n"
        "Commands: /search <query>, /status\n"
        "Note: Cloud audio relay mode active."
    )


@dp.message(Command("status"))
async def cmd_status(msg: Message) -> None:
    mode = "relay" if AUDIO_PROVIDER_URL else "search-only (no cloud yt-dlp)"
    await msg.answer(f"Status: Ready\nMode: {mode}\nMax file: {MAX_FILE_MB}MB")


@dp.message(Command("search"))
async def cmd_search(msg: Message) -> None:
    uid = msg.from_user.id if msg.from_user else 0
    rem = _check_cooldown(uid)
    if rem > 0:
        await msg.answer(f"ခဏစောင့်ပါ ({rem}s)။")
        return

    query = (msg.text or "").replace("/search", "", 1).strip()
    if not query:
        await msg.answer("အသုံးပြုပုံ: /search Young Thug Digits")
        return

    if not AUDIO_PROVIDER_URL:
        await msg.answer(
            "Free cloud IP မှာ YouTube direct download ကို block နေလို့ audio relay မချိတ်ရသေးပါ။\n"
            "AUDIO_PROVIDER_URL ထည့်ပြီးမှ audio file ပြန်ပို့နိုင်ပါမယ်။"
        )
        return

    async with _sem:
        wait_msg = await msg.answer("Fetching audio...")
        tmp_path = None
        try:
            timeout = aiohttp.ClientTimeout(total=60)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(AUDIO_PROVIDER_URL, params={"q": query}) as resp:
                    if resp.status != 200:
                        await wait_msg.edit_text("Audio source ခဏမရပါ။ နောက်မှ ထပ်စမ်းပါ။")
                        return
                    content_len = resp.content_length or 0
                    if content_len > MAX_FILE_MB * 1024 * 1024:
                        await wait_msg.edit_text(f"File size က {MAX_FILE_MB}MB ထက် ကျော်နေပါတယ်။")
                        return
                    with tempfile.NamedTemporaryFile(delete=False, suffix=".mp3") as tf:
                        tmp_path = Path(tf.name)
                        written = 0
                        async for chunk in resp.content.iter_chunked(64 * 1024):
                            written += len(chunk)
                            if written > MAX_FILE_MB * 1024 * 1024:
                                raise ValueError("size_limit")
                            tf.write(chunk)

            await msg.answer_audio(FSInputFile(str(tmp_path)), title=query[:64])
            await wait_msg.delete()
        except ValueError:
            await wait_msg.edit_text(f"File size က {MAX_FILE_MB}MB ထက် ကျော်နေပါတယ်။")
        except Exception as exc:
            logger.warning("relay failed: %s", exc)
            await wait_msg.edit_text("Audio ပို့မရပါ။ Query ပြောင်းပြီး ထပ်စမ်းပါ။")
        finally:
            if AUTO_CLEANUP and tmp_path and tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass


@dp.message(F.text)
async def fallback_text(msg: Message) -> None:
    if not (msg.text or "").startswith("/"):
        await msg.answer("သီချင်းရှာရန် /search <နာမည်> ရိုက်ပါ။")


async def main() -> None:
    bot = Bot(token=BOT_TOKEN)
    await bot.delete_webhook(drop_pending_updates=True)
    logger.info("MUS!K polling started (db=%s)", PLAYLIST_DB)
    try:
        await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())
    finally:
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
