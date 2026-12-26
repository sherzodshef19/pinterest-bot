import asyncio
import json
import logging
import os
import re
import sqlite3
from dataclasses import dataclass
from urllib.parse import urlparse

import aiohttp
from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.exceptions import TelegramRetryAfter
from aiogram.filters import Command
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InlineQuery,
    InlineQueryResultCachedDocument,
    Message,
)
from bs4 import BeautifulSoup
from dotenv import load_dotenv

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN")
if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN is not set in .env")

MAX_TELEGRAM_FILE_SIZE = 50 * 1024 * 1024  # 50 MB Telegram Bot API limit
MAX_BATCH_URLS = 300
MAX_CONCURRENT_DOWNLOADS = 6
DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cache.db")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

PINTEREST_URL_RE = re.compile(
    r"https?://(?:[\w-]+\.)?(?:pinterest\.[a-z.]+|pin\.it)/[^\s<>\"'\)\]]+",
    re.IGNORECASE,
)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9,ru;q=0.8",
}


@dataclass
class MediaResult:
    data: bytes
    filename: str
    media_type: str  # "image" | "video"


def _init_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS file_cache (
            url TEXT PRIMARY KEY,
            file_id TEXT NOT NULL,
            media_type TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    conn.commit()
    return conn


DB_CONN = _init_db()


def cache_get(url: str) -> tuple[str, str] | None:
    row = DB_CONN.execute(
        "SELECT file_id, media_type FROM file_cache WHERE url = ?", (url,)
    ).fetchone()
    return (row[0], row[1]) if row else None


def cache_set(url: str, file_id: str, media_type: str) -> None:
    DB_CONN.execute(
        "INSERT OR REPLACE INTO file_cache (url, file_id, media_type) VALUES (?, ?, ?)",
        (url, file_id, media_type),
    )
    DB_CONN.commit()


def cache_count() -> int:
    row = DB_CONN.execute("SELECT COUNT(*) FROM file_cache").fetchone()
    return int(row[0]) if row else 0


def _upgrade_pinimg_url(url: str) -> str:
    """Convert thumbnail pinimg URLs to /originals/ when possible."""
    return re.sub(r"/(?:\d+x\d*|\d+x)/", "/originals/", url)


def _extract_media_from_html(html: str) -> tuple[str, str] | None:
    """Extract (media_url, media_type) from a Pinterest HTML page."""
    soup = BeautifulSoup(html, "html.parser")

    pws_script = soup.find("script", id="__PWS_DATA__")
    if pws_script and pws_script.string:
        try:
            data = json.loads(pws_script.string)
            raw = json.dumps(data)

            mp4s = re.findall(
                r"https://v\d*\.pinimg\.com/videos/[^\s\"'<>]+\.mp4",
                raw,
            )
            if mp4s:
                return mp4s[0], "video"

            originals = re.findall(
                r"https://i\.pinimg\.com/originals/[a-zA-Z0-9/_.-]+\.(?:jpg|jpeg|png|webp|gif)",
                raw,
            )
            if originals:
                return originals[0], "image"
        except Exception:
            pass

    og_video = soup.find("meta", property="og:video")
    if og_video and og_video.get("content") and ".mp4" in og_video["content"]:
        return og_video["content"], "video"

    og_image = soup.find("meta", property="og:image")
    if og_image and og_image.get("content"):
        return _upgrade_pinimg_url(og_image["content"]), "image"

    mp4_matches = re.findall(
        r"https://v\d*\.pinimg\.com/videos/[^\s\"'<>]+\.mp4",
        html,
    )
    if mp4_matches:
        return mp4_matches[0], "video"

    img_matches = re.findall(
        r"https://i\.pinimg\.com/[^\s\"'<>]+\.(?:jpg|jpeg|png|webp|gif)",
        html,
    )
    if img_matches:
        return _upgrade_pinimg_url(img_matches[0]), "image"

    return None


async def fetch_pinterest_media(
    session: aiohttp.ClientSession, url: str
) -> tuple[MediaResult | None, str | None]:
    """Download image or video from a Pinterest URL. Returns (MediaResult, error_message)."""
    try:
        async with session.get(url, allow_redirects=True) as resp:
            if resp.status != 200:
                logger.warning("Failed to fetch page %s: HTTP %s", url, resp.status)
                return None, "Не удалось открыть страницу Pinterest."
            html = await resp.text()

        extracted = _extract_media_from_html(html)
        if not extracted:
            return None, "Не удалось найти картинку или видео."

        media_url, media_type = extracted

        async with session.get(media_url) as media_resp:
            if media_resp.status != 200 and media_type == "image" and "/originals/" in media_url:
                fallback_url = media_url.replace("/originals/", "/736x/")
                async with session.get(fallback_url) as fb_resp:
                    if fb_resp.status != 200:
                        return None, "Не удалось скачать изображение."
                    data = await fb_resp.read()
                    media_url = fallback_url
            elif media_resp.status != 200:
                return None, "Не удалось скачать медиафайл."
            else:
                content_length = media_resp.headers.get("Content-Length")
                if content_length and int(content_length) > MAX_TELEGRAM_FILE_SIZE:
                    return None, "Файл больше 50 МБ."
                data = await media_resp.read()

        if len(data) > MAX_TELEGRAM_FILE_SIZE:
            return None, "Файл больше 50 МБ."

        path = urlparse(media_url).path
        default_name = "pinterest_video.mp4" if media_type == "video" else "pinterest_image.jpg"
        filename = os.path.basename(path) or default_name
        return MediaResult(data=data, filename=filename, media_type=media_type), None
    except Exception as exc:
        logger.warning("Error fetching %s: %s", url, exc)
        return None, "Ошибка загрузки."


def _preview_keyboard(media_type: str) -> InlineKeyboardMarkup:
    label = "🎬 Отправить как видео" if media_type == "video" else "🖼 Отправить как фото"
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=label, callback_data=f"preview:{media_type}")]
        ]
    )


async def _send_document_safe(message: Message, document: BufferedInputFile | str, media_type: str):
    """Send document with TelegramRetryAfter handling."""
    while True:
        try:
            return await message.answer_document(
                document=document,
                reply_markup=_preview_keyboard(media_type),
            )
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after + 0.5)


async def _process_urls(message: Message, raw_urls: list[str]) -> None:
    urls = [u.rstrip(".,;:!?") for u in raw_urls]
    urls = list(dict.fromkeys(urls))
    if not urls:
        await message.answer("Отправь корректную ссылку на Pinterest (pinterest.com или pin.it).")
        return

    truncated = False
    if len(urls) > MAX_BATCH_URLS:
        urls = urls[:MAX_BATCH_URLS]
        truncated = True

    total = len(urls)
    if total == 1:
        status_msg = await message.answer("⏳ Скачиваю...")
    else:
        note = f" (взяты первые {MAX_BATCH_URLS})" if truncated else ""
        status_msg = await message.answer(f"⏳ Найдено ссылок: {total}{note}. Начинаю скачивание...")

    semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOWNLOADS)
    timeout = aiohttp.ClientTimeout(total=45)
    success_count = 0
    fail_count = 0

    async with aiohttp.ClientSession(headers=HEADERS, timeout=timeout) as session:
        async def download_one(url: str):
            cached = cache_get(url)
            if cached:
                return url, cached, None, True
            async with semaphore:
                result, error = await fetch_pinterest_media(session, url)
                return url, result, error, False

        tasks = [asyncio.create_task(download_one(u)) for u in urls]

        for idx, coro in enumerate(asyncio.as_completed(tasks), start=1):
            url, payload, error, from_cache = await coro
            if from_cache:
                file_id, media_type = payload
                await _send_document_safe(message, file_id, media_type)
                success_count += 1
            elif error or not payload:
                fail_count += 1
                if total == 1:
                    await status_msg.edit_text(f"❌ {error or 'Ошибка скачивания.'}")
                    return
            else:
                document = BufferedInputFile(payload.data, filename=payload.filename)
                sent = await _send_document_safe(message, document, payload.media_type)
                if sent.document:
                    cache_set(url, sent.document.file_id, payload.media_type)
                success_count += 1

            if total > 1 and (idx % 5 == 0 or idx == total):
                try:
                    await status_msg.edit_text(
                        f"⏳ Обработано {idx} / {total} (успешно: {success_count}, ошибок: {fail_count})"
                    )
                except Exception:
                    pass

    if total == 1:
        await status_msg.delete()
    else:
        await status_msg.edit_text(
            f"✅ Готово! Отправлено файлов: {success_count} из {total}"
            + (f" (ошибок: {fail_count})" if fail_count else "")
        )


dp = Dispatcher()


@dp.message(Command("start", "help"))
async def cmd_start(message: Message) -> None:
    await message.answer(
        "Привет! Отправь мне ссылку на пин из Pinterest (или сразу список до 300 ссылок, "
        "либо `.txt` файл со ссылками), и я скачаю картинки и видео в максимальном качестве "
        "и отправлю их как файлы.\n\n"
        "Команды:\n"
        "/stats — количество файлов в кэше"
    )


@dp.message(Command("stats"))
async def cmd_stats(message: Message) -> None:
    await message.answer(f"📦 В кэше сохранено файлов: {cache_count()}")


@dp.message(F.document)
async def handle_txt_document(message: Message, bot: Bot) -> None:
    doc = message.document
    if not doc or not (doc.file_name or "").lower().endswith(".txt"):
        await message.answer("Отправь `.txt` файл со ссылками на Pinterest или просто вставь ссылки в чат.")
        return

    file = await bot.get_file(doc.file_id)
    bio = await bot.download_file(file.file_path)
    text = bio.read().decode("utf-8", errors="ignore")
    urls = PINTEREST_URL_RE.findall(text)
    await _process_urls(message, urls)


@dp.message(F.text)
async def handle_pinterest_links(message: Message) -> None:
    urls = PINTEREST_URL_RE.findall(message.text or "")
    await _process_urls(message, urls)


@dp.inline_query()
async def handle_inline_query(inline_query: InlineQuery) -> None:
    match = PINTEREST_URL_RE.search(inline_query.query or "")
    if not match:
        await inline_query.answer([], cache_time=5)
        return

    url = match.group(0).rstrip(".,;:!?")
    cached = cache_get(url)
    if not cached:
        await inline_query.answer(
            [],
            cache_time=5,
            switch_pm_text="Скачать файл через бота",
            switch_pm_parameter="start",
        )
        return

    file_id, _ = cached
    result = InlineQueryResultCachedDocument(
        id="1",
        title="Отправить файл из Pinterest",
        document_file_id=file_id,
    )
    await inline_query.answer([result], cache_time=60)


@dp.callback_query(F.data.startswith("preview:"))
async def handle_preview_callback(callback: CallbackQuery) -> None:
    if not callback.message or not callback.message.document:
        await callback.answer("Файл не найден.", show_alert=True)
        return

    media_type = callback.data.split(":", 1)[1]
    file_id = callback.message.document.file_id

    try:
        if media_type == "video":
            await callback.message.answer_video(video=file_id)
        else:
            await callback.message.answer_photo(photo=file_id)
        await callback.answer()
    except Exception as exc:
        logger.warning("Failed to send preview: %s", exc)
        await callback.answer(
            "Не удалось отправить предпросмотр (возможно, формат не поддерживается).",
            show_alert=True,
        )


async def _start_healthcheck_server() -> web.AppRunner:
    """Minimal HTTP server so Render free Web Service sees an open PORT."""
    app = web.Application()
    app.router.add_get("/", lambda _: web.Response(text="OK"))
    app.router.add_get("/health", lambda _: web.Response(text="OK"))
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.getenv("PORT", "10000"))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    logger.info("Healthcheck server listening on 0.0.0.0:%s", port)
    return runner


async def main() -> None:
    bot = Bot(token=BOT_TOKEN)
    runner = await _start_healthcheck_server()
    logger.info("Bot started")
    try:
        await dp.start_polling(bot)
    finally:
        await runner.cleanup()
        DB_CONN.close()


if __name__ == "__main__":
    asyncio.run(main())
