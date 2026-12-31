import asyncio, io, os, re, time
from typing import Any
import aiohttp
try:
    import uvloop
    uvloop.install()
except Exception:
    pass
from hydrogram import Client
from hydrogram.errors import FloodWait
from hydrogram.raw import functions as raw_functions, types as raw_types

WORKER_BASE_URL = os.environ["WORKER_BASE_URL"].rstrip("/")
WORKER_API_KEY = os.environ["WORKER_API_KEY"]
TG_API_ID = int(os.environ["TG_API_ID"])
TG_API_HASH = os.environ["TG_API_HASH"]
BOT_TOKENS = [t.strip() for t in os.environ["BOT_TOKENS"].split(",") if t.strip()]
DEFAULT_CHANNEL_ID = int(os.environ["TARGET_CHANNEL_ID"])
RUNNER_REPO = os.environ.get("RUNNER_REPO", "")
MAX_RAM_BYTES = 1400 * 1024 * 1024
SEND_PACING_SEC = float(os.environ.get("SEND_PACING_SEC", "1.2"))
MAX_CONCURRENT_TX = max(1, min(int(os.environ.get("MAX_CONCURRENT_TX", "4")), 8))
DEFAULT_CAPTION = "🎬 {title}\n🆕 {name}\n━━━━━━━━━━━━━━━━\n📦 {size} • ⏱ {duration} • ⚡ {speed}\n📡 Mode: {mode}\n📥 Source: {source} #{msg_id}\n🤖 Runner: {repo}\n\n🆔 ID: {id}\n🔑 UID: {uid}"
DEFAULT_DOC_CAPTION = "📄 {title}\n🆕 {name}\n━━━━━━━━━━━━━━━━\n📦 {size} • ⏱ {duration} • ⚡ {speed}\n📡 Mode: {mode}\n📥 Source: {source} #{msg_id}\n🤖 Runner: {repo}\n\n🆔 ID: {id}\n🔑 UID: {uid}"
DEFAULT_THUMB_CAPTION = "🖼 {name}\n📦 {thumb_size} • 📅 {date}"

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
    if "mode" in ctx:
        out = out.replace("{mode}", str(ctx["mode"]))
    for k, v in ctx.items():
        if k == "mode":
            continue
        out = out.replace("{" + k + "}", str(v))
    out = re.sub(r"\s+#(?:\n|$)", lambda m: "\n" if m.group(0).endswith("\n") else "", out)
    return out.strip()[:1024]

def extract_msg_id(resp: Any) -> int:
    for upd in getattr(resp, "updates", []):
        if isinstance(upd, (raw_types.UpdateMessageID, raw_types.UpdateNewMessage, raw_types.UpdateNewChannelMessage)):
            if hasattr(upd, "id") and isinstance(upd.id, int):
                return upd.id
            m = getattr(upd, "message", None)
            if m and hasattr(m, "id") and isinstance(m.id, int):
                return m.id
    return 0

async def invoke_send_media(
    client: Client,
    chat_id: int,
    media: Any,
    caption: str,
    reply_to_msg_id: int | None = None,
    want_kind: str = "document",
) -> tuple[int, str]:
    peer = await client.resolve_peer(chat_id)
    reply_to = (
        raw_types.InputReplyToMessage(reply_to_msg_id=reply_to_msg_id)
        if reply_to_msg_id and hasattr(raw_types, "InputReplyToMessage")
        else None
    )
    resp = await client.invoke(
        raw_functions.messages.SendMedia(
            peer=peer,
            media=media,
            message=caption[:1024],
            random_id=client.rnd_id(),
            reply_to=reply_to,
        )
    )
    msg_id = extract_msg_id(resp)
    file_id = ""
    if msg_id:
        try:
            fetched = await client.get_messages(chat_id, msg_id)
            if fetched:
                if want_kind == "video" and fetched.video:
                    file_id = fetched.video.file_id or ""
                elif fetched.document:
                    file_id = fetched.document.file_id or ""
                elif fetched.video:
                    file_id = fetched.video.file_id or ""
        except Exception:
            file_id = f"{want_kind}_{msg_id}"
    return msg_id, file_id

class BotPool:
    def __init__(self, tokens: list[str]):
        self.tokens, self.clients, self.idx = tokens, [], 0

    async def start(self):
        for i, tok in enumerate(self.tokens):
            c = Client(
                f"bot_{i}",
                api_id=TG_API_ID,
                api_hash=TG_API_HASH,
                bot_token=tok,
                in_memory=True,
                no_updates=True,
                workers=8,
                max_concurrent_transmissions=MAX_CONCURRENT_TX,
            )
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

class SafeBytesIO(io.BytesIO):
    def close(self):
        self.seek(0)

    def real_close(self):
        super().close()

async def fetch_ram(http: aiohttp.ClientSession, url: str, name: str, limit: int) -> tuple[SafeBytesIO, int]:
    buf, total = SafeBytesIO(), 0
    async with http.get(url, timeout=aiohttp.ClientTimeout(total=600)) as res:
        res.raise_for_status()
        async for chunk in res.content.iter_chunked(1024 * 1024):
            total += len(chunk)
            if total > limit: raise RuntimeError("File exceeded zero-disk RAM limit")
            buf.write(chunk)
    buf.name = name
    buf.seek(0)
    return buf, total

SEND_LOCK = asyncio.Lock()
LAST_SEND_TS = 0.0

async def pace_send():
    global LAST_SEND_TS
    now = time.monotonic()
    gap = SEND_PACING_SEC - (now - LAST_SEND_TS)
    if gap > 0:
        await asyncio.sleep(gap)
    LAST_SEND_TS = time.monotonic()

async def handle_job(http: aiohttp.ClientSession, pool: BotPool, job: dict[str, Any]):
    filename = clean_filename(job.get("custom_filename") or f"{job['video_uid']}.mp4")
    video_buf, video_bytes = await fetch_ram(http, job["download_url"], filename, MAX_RAM_BYTES)
    thumb_buf, thumb_bytes = None, 0
    if job.get("thumbnail_url"):
        try: thumb_buf, thumb_bytes = await fetch_ram(http, job["thumbnail_url"], f"{job['video_uid']}.jpg", 20 * 1024 * 1024)
        except Exception: thumb_buf, thumb_bytes = None, 0
    try:
        await _process_job(http, pool, job, filename, video_buf, video_bytes, thumb_buf, thumb_bytes)
    finally:
        video_buf.real_close()
        if thumb_buf: thumb_buf.real_close()

async def _process_job(http: aiohttp.ClientSession, pool: BotPool, job: dict[str, Any], filename: str, video_buf: SafeBytesIO, video_bytes: int, thumb_buf: SafeBytesIO | None, thumb_bytes: int):
    mode = str(job.get("upload_mode") or "both").lower()
    if mode not in ("document", "video", "both"):
        mode = "both"
    src_name = job.get("source_channel_name") or job.get("source_channel_id") or "manual"
    dur_sec = int(job.get("duration_seconds") or 0)
    channel_id = int(job.get("target_channel_id") or DEFAULT_CHANNEL_ID)
    bot_label, client = pool.next()

    ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else "mp4"
    short_name = filename.rsplit(".", 1)[0] if "." in filename else filename
    today_utc = time.strftime("%Y-%m-%d", time.gmtime())
    base_ctx = {
        "title": str(job.get("title") or job.get("video_uid") or filename),
        "name": short_name,
        "filename": filename,
        "serial": str(job.get("serial_number") or ""),
        "ext": ext,
        "uid": str(job.get("video_uid") or ""),
        "id": str(job.get("external_id") or ""),
        "size": fmt_bytes(video_bytes),
        "size_mb": f"{video_bytes / (1024 * 1024):.2f}",
        "thumb_size": fmt_bytes(thumb_bytes) if thumb_bytes else "0 B",
        "duration": fmt_dur(dur_sec),
        "source": str(src_name),
        "msg_id": str(job.get("source_message_id") or ""),
        "folder": str(job.get("folder_uid") or "unassigned"),
        "date": today_utc,
        "mode": mode,
        "repo": (RUNNER_REPO.split("/")[-1] if RUNNER_REPO else "runner"),
        "repo_full": RUNNER_REPO or "runner",
        "bot": bot_label,
        "speed": "0 MB/s",
    }
    legacy_tpl = str(job.get("caption_template") or DEFAULT_CAPTION)
    video_tpl = str(job.get("video_caption_template") or legacy_tpl or DEFAULT_CAPTION)
    doc_tpl = str(job.get("doc_caption_template") or legacy_tpl or DEFAULT_DOC_CAPTION)
    thumb_tpl = str(job.get("thumb_caption_template") or DEFAULT_THUMB_CAPTION)
    v_label = str(job.get("video_mode_label") if job.get("video_mode_label") is not None else "{ext} • video").strip() or "{ext} • video"
    d_label = str(job.get("doc_mode_label") if job.get("doc_mode_label") is not None else "{ext} • doc").strip() or "{ext} • doc"

    for attempt in range(3):
        try:
            t_all = time.monotonic()
            video_buf.seek(0)
            video_buf.name = filename
            uploaded_video = await client.save_file(video_buf)
            upload_elapsed = max(0.05, time.monotonic() - t_all)
            speed_mbps = round((video_bytes / (1024 * 1024)) / upload_elapsed, 2)
            spd_label = f"{speed_mbps} MB/s"

            uploaded_thumb = None
            if thumb_buf and mode in ("video", "both"):
                thumb_buf.seek(0)
                thumb_buf.name = f"{job['video_uid']}.jpg"
                try: uploaded_thumb = await client.save_file(thumb_buf)
                except Exception: uploaded_thumb = None

            video_msg_id = 0
            video_file_id = ""
            doc_msg_id = 0
            doc_file_id = ""
            thumb_msg_id = 0
            thumb_file_id = ""

            async with SEND_LOCK:
                if mode in ("video", "both"):
                    v_cap = render_caption(video_tpl, {**base_ctx, "mode": v_label, "speed": spd_label})
                    v_media = raw_types.InputMediaUploadedDocument(
                        file=uploaded_video,
                        mime_type="video/mp4",
                        thumb=uploaded_thumb,
                        attributes=[
                            raw_types.DocumentAttributeVideo(
                                duration=dur_sec,
                                w=0,
                                h=0,
                                supports_streaming=True,
                            ),
                            raw_types.DocumentAttributeFilename(file_name=filename),
                        ],
                    )
                    await pace_send()
                    video_msg_id, video_file_id = await invoke_send_media(
                        client, channel_id, v_media, v_cap, want_kind="video"
                    )

                if mode in ("document", "both"):
                    d_cap = render_caption(doc_tpl, {**base_ctx, "mode": d_label, "speed": spd_label})
                    d_media = raw_types.InputMediaUploadedDocument(
                        file=uploaded_video,
                        mime_type="application/octet-stream",
                        force_file=True,
                        attributes=[raw_types.DocumentAttributeFilename(file_name=filename)],
                    )
                    await pace_send()
                    doc_msg_id, doc_file_id = await invoke_send_media(
                        client, channel_id, d_media, d_cap,
                        reply_to_msg_id=(video_msg_id or None),
                        want_kind="document",
                    )

                primary_msg_id = doc_msg_id or video_msg_id
                if not primary_msg_id: raise RuntimeError("No message ID returned")

                if thumb_buf and bool(job.get("send_full_thumb_photo", 1)):
                    thumb_buf.seek(0)
                    thumb_cap = render_caption(thumb_tpl, {**base_ctx, "mode": "Thumbnail", "speed": spd_label})
                    await pace_send()
                    t_msg = await client.send_photo(
                        chat_id=channel_id,
                        photo=thumb_buf,
                        caption=thumb_cap,
                        reply_to_message_id=(video_msg_id or primary_msg_id),
                    )
                    if t_msg and t_msg.id:
                        thumb_msg_id = t_msg.id
                        thumb_file_id = t_msg.photo.file_id if t_msg.photo else ""

            elapsed = max(0.05, time.monotonic() - t_all)
            primary_file_id = doc_file_id or video_file_id
            await worker_post(http, "/api/queue/complete", {
                "id": job["id"], "video_uid": job["video_uid"], "external_id": str(job["external_id"]),
                "title": job["title"], "serial_number": str(job.get("serial_number") or ""),
                "custom_filename": str(job.get("custom_filename") or ""),
                "file_size": int(job.get("file_size") or 0),
                "duration_seconds": int(job.get("duration_seconds") or 0),
                "mime_type": str(job.get("mime_type") or "video/mp4"),
                "folder_uid": str(job.get("folder_uid") or "unassigned"),
                "source_channel_id": job.get("source_channel_id", ""),
                "source_channel_name": src_name, "source_message_id": job.get("source_message_id"),
                "target_channel_id": str(channel_id), "telegram_message_id": primary_msg_id,
                "telegram_file_id": primary_file_id,
                "video_msg_id": video_msg_id, "video_file_id": video_file_id,
                "doc_msg_id": doc_msg_id, "doc_file_id": doc_file_id,
                "thumb_msg_id": thumb_msg_id, "thumb_file_id": thumb_file_id,
                "bot_used": bot_label,
                "runner_repo": RUNNER_REPO, "upload_speed_mbps": speed_mbps,
                "thumb_size_bytes": thumb_bytes, "upload_duration_sec": round(elapsed, 2),
            })
            print(f"[ok] {short_name} mode={mode} speed={speed_mbps}MB/s v={video_msg_id} d={doc_msg_id} t={thumb_msg_id}")
            return
        except FloodWait as fw:
            if attempt == 2: raise
            bot_label, client = pool.next()
            await asyncio.sleep(min(int(fw.value) + 2, 120))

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
                resp = await worker_post(http, "/api/queue/claim", {"limit": batch_limit, "runner_repo": RUNNER_REPO, "relay_version": "3.1", "defer_meta_save": True})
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
