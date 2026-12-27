import asyncio, io, os, re
from typing import Any
import aiohttp
from hydrogram import Client
from hydrogram.errors import FloodWait

WORKER_BASE_URL = os.environ["WORKER_BASE_URL"].rstrip("/")
WORKER_API_KEY = os.environ["WORKER_API_KEY"]
TG_API_ID = int(os.environ["TG_API_ID"])
TG_API_HASH = os.environ["TG_API_HASH"]
BOT_TOKENS = [t.strip() for t in os.environ["BOT_TOKENS"].split(",") if t.strip()]
DEFAULT_CHANNEL_ID = int(os.environ["TARGET_CHANNEL_ID"])
MAX_RAM_BYTES = 1400 * 1024 * 1024

def clean_filename(name: str) -> str:
    return re.sub(r'[<>:"/\\|?*\x00-\x1f]+', " ", name).strip()[:120] or "video.mp4"

class BotPool:
    def __init__(self, tokens: list[str]):
        self.tokens, self.clients, self.idx = tokens, [], 0

    async def start(self):
        for i, tok in enumerate(self.tokens):
            c = Client(f"bot_{i}", api_id=TG_API_ID, api_hash=TG_API_HASH, bot_token=tok, in_memory=True, no_updates=True)
            await c.start()
            self.clients.append(c)

    def next(self):
        i = self.idx % len(self.clients)
        self.idx += 1
        return f"bot_{i + 1}", self.clients[i]

    async def stop(self):
        for c in self.clients:
            try: await c.stop()
            except Exception: pass

async def worker_post(http: aiohttp.ClientSession, path: str, payload: dict[str, Any]):
    headers = {"Authorization": f"Bearer {WORKER_API_KEY}", "Content-Type": "application/json"}
    async with http.post(f"{WORKER_BASE_URL}{path}", headers=headers, json=payload) as res:
        res.raise_for_status()
        return await res.json()

async def fetch_ram(http: aiohttp.ClientSession, url: str, name: str, limit: int) -> io.BytesIO:
    buf, total = io.BytesIO(), 0
    async with http.get(url, timeout=aiohttp.ClientTimeout(total=600)) as res:
        res.raise_for_status()
        async for chunk in res.content.iter_chunked(1024 * 1024):
            total += len(chunk)
            if total > limit: raise RuntimeError("File exceeded zero-disk RAM limit")
            buf.write(chunk)
    buf.name = name
    buf.seek(0)
    return buf

async def handle_job(http: aiohttp.ClientSession, pool: BotPool, job: dict[str, Any]):
    filename = clean_filename(job.get("custom_filename") or f"{job['video_uid']}.mp4")
    video_buf = await fetch_ram(http, job["download_url"], filename, MAX_RAM_BYTES)
    thumb_buf = None
    if job.get("thumbnail_url"):
        try: thumb_buf = await fetch_ram(http, job["thumbnail_url"], f"{job['video_uid']}.jpg", 20 * 1024 * 1024)
        except Exception: thumb_buf = None

    src_name = job.get("source_channel_name") or job.get("source_channel_id") or "manual"
    caption = f"{job['title']}\nUID: {job['video_uid']} | ID: {job['external_id']}\nSource: {src_name} #{job.get('source_message_id') or ''}"
    channel_id = int(job.get("target_channel_id") or DEFAULT_CHANNEL_ID)
    bot_label, client = pool.next()

    for attempt in range(3):
        try:
            video_buf.seek(0)
            if thumb_buf: thumb_buf.seek(0)
            msg = await client.send_document(
                chat_id=channel_id, document=video_buf, thumb=thumb_buf,
                file_name=filename, caption=caption, force_document=True,
            )
            if not msg or not msg.id: raise RuntimeError("No Telegram message ID returned")
            if thumb_buf and bool(job.get("send_full_thumb_photo", 1)):
                thumb_buf.seek(0)
                await client.send_photo(chat_id=channel_id, photo=thumb_buf, reply_to_message_id=msg.id)
            await worker_post(http, "/api/queue/complete", {
                "id": job["id"], "video_uid": job["video_uid"], "external_id": str(job["external_id"]),
                "title": job["title"], "source_channel_id": job.get("source_channel_id", ""),
                "source_channel_name": src_name, "source_message_id": job.get("source_message_id"),
                "target_channel_id": str(channel_id), "telegram_message_id": msg.id,
                "telegram_file_id": msg.document.file_id if msg.document else "", "bot_used": bot_label,
            })
            return
        except FloodWait as fw:
            if attempt == 2: raise
            bot_label, client = pool.next()
            await asyncio.sleep(min(int(fw.value) + 2, 60))

async def main():
    import time
    runner_repo = os.environ.get("RUNNER_REPO", "")
    batch_limit = max(1, min(int(os.environ.get("BATCH_LIMIT", "5")), 15))
    concurrency = max(1, min(int(os.environ.get("CONCURRENCY", "2")), len(BOT_TOKENS) or 1, 4))
    max_runtime = max(120, int(os.environ.get("MAX_RUNTIME_SECONDS", "3000")))
    deadline = time.monotonic() + max_runtime

    pool = BotPool(BOT_TOKENS)
    await pool.start()
    sem = asyncio.Semaphore(concurrency)
    total_done = 0

    async def run_one(http: aiohttp.ClientSession, job: dict[str, Any]):
        nonlocal total_done
        async with sem:
            try:
                await handle_job(http, pool, job)
                total_done += 1
            except Exception as exc:
                await worker_post(http, "/api/queue/fail", {"id": job["id"], "error": str(exc)})

    try:
        async with aiohttp.ClientSession() as http:
            # Smart JIT loop: every claim fetches 5 fresh download links just-in-time until queue empties or 50 min ends
            while time.monotonic() < deadline:
                resp = await worker_post(http, "/api/queue/claim", {"limit": batch_limit, "runner_repo": runner_repo})
                jobs = resp.get("jobs", [])
                if not jobs:
                    if resp.get("has_more"):
                        continue
                    print(f"Queue empty. Completed {total_done} video(s) in this run.")
                    break
                await asyncio.gather(*(run_one(http, j) for j in jobs))
    finally:
        await pool.stop()

if __name__ == "__main__":
    asyncio.run(main())
