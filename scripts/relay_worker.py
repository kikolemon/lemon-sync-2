import asyncio, io, os, re, time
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
RUNNER_REPO = os.environ.get("RUNNER_REPO", "")
MAX_RAM_BYTES = 1400 * 1024 * 1024
DEFAULT_CAPTION = "{title}\nSize: {size} | Duration: {duration}\nUID: {uid} | ID: {id}\nSource: {source} #{msg_id}\nMode: {mode} | Speed: {speed} | Repo: {repo}"

def clean_filename(name: str) -> str:
    return re.sub(r'[<>:"/\\|?*\x00-\x1f]+', " ", name).strip()[:120] or "video.mp4"

def fmt_bytes(n: int) -> str:
    size = float(n or 0)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.2f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024
    return f"{size:.2f} GB"

def fmt_dur(sec: int) -> str:
    s = max(0, int(sec or 0))
    h, r = divmod(s, 3600)
    m, s = divmod(r, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"

def render_caption(template: str, ctx: dict[str, str]) -> str:
    out = template or DEFAULT_CAPTION
    for k, v in ctx.items():
        out = out.replace("{" + k + "}", str(v))
    return out[:1024]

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

async def fetch_ram(http: aiohttp.ClientSession, url: str, name: str, limit: int) -> tuple[io.BytesIO, int]:
    buf, total = io.BytesIO(), 0
    async with http.get(url, timeout=aiohttp.ClientTimeout(total=600)) as res:
        res.raise_for_status()
        async for chunk in res.content.iter_chunked(1024 * 1024):
            total += len(chunk)
            if total > limit: raise RuntimeError("File exceeded zero-disk RAM limit")
            buf.write(chunk)
    buf.name = name
    buf.seek(0)
    return buf, total

async def handle_job(http: aiohttp.ClientSession, pool: BotPool, job: dict[str, Any]):
    filename = clean_filename(job.get("custom_filename") or f"{job['video_uid']}.mp4")
    video_buf, video_bytes = await fetch_ram(http, job["download_url"], filename, MAX_RAM_BYTES)
    thumb_buf, thumb_bytes = None, 0
    if job.get("thumbnail_url"):
        try: thumb_buf, thumb_bytes = await fetch_ram(http, job["thumbnail_url"], f"{job['video_uid']}.jpg", 20 * 1024 * 1024)
        except Exception: thumb_buf, thumb_bytes = None, 0

    mode = str(job.get("upload_mode") or "document").lower()
    if mode not in ("document", "video", "both"):
        mode = "document"
    src_name = job.get("source_channel_name") or job.get("source_channel_id") or "manual"
    dur_sec = int(job.get("duration_seconds") or 0)
    channel_id = int(job.get("target_channel_id") or DEFAULT_CHANNEL_ID)
    bot_label, client = pool.next()

    base_ctx = {
        "title": str(job.get("title") or job.get("video_uid") or filename),
        "uid": str(job.get("video_uid") or ""),
        "id": str(job.get("external_id") or ""),
        "size": fmt_bytes(video_bytes),
        "duration": fmt_dur(dur_sec),
        "source": str(src_name),
        "msg_id": str(job.get("source_message_id") or ""),
        "mode": mode,
        "repo": RUNNER_REPO or "runner",
        "bot": bot_label,
        "speed": "measuring",
    }
    tpl = str(job.get("caption_template") or DEFAULT_CAPTION)
    caption = render_caption(tpl, base_ctx)

    for attempt in range(3):
        try:
            t0 = time.monotonic()
            msg = None
            file_id = ""
            video_buf.seek(0)
            if thumb_buf: thumb_buf.seek(0)

            if mode == "video":
                msg = await client.send_video(
                    chat_id=channel_id, video=video_buf, thumb=thumb_buf,
                    file_name=filename, duration=dur_sec, supports_streaming=True, caption=caption,
                )
                file_id = msg.video.file_id if msg and msg.video else ""
            elif mode == "both":
                v_msg = await client.send_video(
                    chat_id=channel_id, video=video_buf, thumb=thumb_buf,
                    file_name=filename, duration=dur_sec, supports_streaming=True, caption=caption,
                )
                video_buf.seek(0)
                if thumb_buf: thumb_buf.seek(0)
                msg = await client.send_document(
                    chat_id=channel_id, document=video_buf, thumb=thumb_buf,
                    file_name=filename, caption=caption, force_document=True,
                    reply_to_message_id=v_msg.id if v_msg else None,
                )
                file_id = msg.document.file_id if msg and msg.document else (v_msg.video.file_id if v_msg and v_msg.video else "")
            else:
                msg = await client.send_document(
                    chat_id=channel_id, document=video_buf, thumb=thumb_buf,
                    file_name=filename, caption=caption, force_document=True,
                )
                file_id = msg.document.file_id if msg and msg.document else ""

            if not msg or not msg.id: raise RuntimeError("No message ID returned")
            elapsed = max(0.05, time.monotonic() - t0)
            total_sent = video_bytes * (2 if mode == "both" else 1)
            speed_mbps = round((total_sent / (1024 * 1024)) / elapsed, 2)

            if thumb_buf and bool(job.get("send_full_thumb_photo", 1)):
                thumb_buf.seek(0)
                await client.send_photo(chat_id=channel_id, photo=thumb_buf, reply_to_message_id=msg.id)

            final_caption = render_caption(tpl, {**base_ctx, "speed": f"{speed_mbps} MB/s"})
            if "{speed}" in tpl:
                try: await client.edit_message_caption(chat_id=channel_id, message_id=msg.id, caption=final_caption)
                except Exception: pass

            await worker_post(http, "/api/queue/complete", {
                "id": job["id"], "video_uid": job["video_uid"], "external_id": str(job["external_id"]),
                "title": job["title"], "source_channel_id": job.get("source_channel_id", ""),
                "source_channel_name": src_name, "source_message_id": job.get("source_message_id"),
                "target_channel_id": str(channel_id), "telegram_message_id": msg.id,
                "telegram_file_id": file_id, "bot_used": bot_label,
                "runner_repo": RUNNER_REPO, "upload_speed_mbps": speed_mbps,
                "thumb_size_bytes": thumb_bytes, "upload_duration_sec": round(elapsed, 2),
            })
            return
        except FloodWait as fw:
            if attempt == 2: raise
            bot_label, client = pool.next()
            await asyncio.sleep(min(int(fw.value) + 2, 60))

async def main():
    batch_limit = max(1, min(int(os.environ.get("BATCH_LIMIT", "5")), 15))
    concurrency = max(1, min(int(os.environ.get("CONCURRENCY", "2")), len(BOT_TOKENS) or 1, 4))
    max_runtime = max(120, int(os.environ.get("MAX_RUNTIME_SECONDS", "3000")))
    deadline = time.monotonic() + max_runtime

    pool = BotPool(BOT_TOKENS)
    await pool.start()
    sem = asyncio.Semaphore(concurrency)

    async def run_one(http: aiohttp.ClientSession, job: dict[str, Any]):
        async with sem:
            try:
                await handle_job(http, pool, job)
            except Exception as exc:
                await worker_post(http, "/api/queue/fail", {"id": job["id"], "error": str(exc)})

    try:
        async with aiohttp.ClientSession() as http:
            while time.monotonic() < deadline:
                resp = await worker_post(http, "/api/queue/claim", {"limit": batch_limit, "runner_repo": RUNNER_REPO})
                jobs = resp.get("jobs", [])
                if not jobs:
                    if resp.get("has_more"):
                        continue
                    break
                await asyncio.gather(*(run_one(http, j) for j in jobs))
    finally:
        await pool.stop()

if __name__ == "__main__":
    asyncio.run(main())
