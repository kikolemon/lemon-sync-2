import asyncio, io, json, os, re, shutil, time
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
MAX_DISK_BYTES = max(200, int(os.environ.get("MAX_DISK_FILE_MB", "1800"))) * 1024 * 1024
REMUX_TEMP_DIR = os.environ.get("REMUX_TEMP_DIR", "/tmp/relayvault_remux")
SEND_PACING_SEC = float(os.environ.get("SEND_PACING_SEC", "1.2"))
MAX_CONCURRENT_TX = max(1, min(int(os.environ.get("MAX_CONCURRENT_TX", "4")), 8))
DEFAULT_CAPTION = "🎬 {title}\n🆕 {name}\n━━━━━━━━━━━━━━━━\n📦 {size} • ⏱ {duration} • ⚡ {speed}\n📡 Mode: {mode}\n📥 Source: {source} #{msg_id}\n🤖 Runner: {repo}\n\n🆔 ID: {id}\n🔑 UID: {uid}"
DEFAULT_DOC_CAPTION = "📄 {title}\n🆕 {name}\n━━━━━━━━━━━━━━━━\n📦 {size} • ⏱ {duration} • ⚡ {speed}\n📡 Mode: {mode}\n📥 Source: {source} #{msg_id}\n🤖 Runner: {repo}\n\n🆔 ID: {id}\n🔑 UID: {uid}"
DEFAULT_THUMB_CAPTION = "🖼 {name}\n📦 {thumb_size} • 📅 {date}"

def clean_filename(name: str) -> str:
    return re.sub(r'[<>:"/\\|?*\x00-\x1f]+', " ", name).strip()[:120] or "video.mp4"

def sanitize_meta(val: Any, max_len: int = 240) -> str:
    s = re.sub(r"[\x00-\x1f\x7f]+", " ", str(val or "")).strip()
    return s[:max_len]

def render_meta_value(template: Any, ctx: dict[str, str], max_len: int = 240) -> str:
    out = sanitize_meta(template, max_len=max_len)
    if not out:
        return ""
    for k, v in ctx.items():
        out = out.replace("{" + k + "}", sanitize_meta(v, max_len=160))
    return sanitize_meta(out, max_len=max_len)

def swap_ext(filename: str, new_ext: str) -> str:
    ext_clean = new_ext.lstrip(".").lower() or "mp4"
    stem = filename.rsplit(".", 1)[0] if "." in filename else filename
    return f"{stem}.{ext_clean}"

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

async def fetch_file(http: aiohttp.ClientSession, url: str, dest_path: str, limit: int) -> int:
    total = 0
    async with http.get(url, timeout=aiohttp.ClientTimeout(total=600)) as res:
        res.raise_for_status()
        with open(dest_path, "wb") as fp:
            async for chunk in res.content.iter_chunked(1024 * 1024):
                total += len(chunk)
                if total > limit:
                    raise RuntimeError("File exceeded runner temp disk limit")
                fp.write(chunk)
    return total

async def probe_video(path: str) -> tuple[int, int, int]:
    if not shutil.which("ffprobe"):
        return 0, 0, 0
    proc = await asyncio.create_subprocess_exec(
        "ffprobe", "-v", "error", "-print_format", "json",
        "-show_format", "-show_streams", path,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=25)
    except asyncio.TimeoutError:
        try: proc.kill()
        except Exception: pass
        return 0, 0, 0
    if proc.returncode != 0 or not stdout:
        return 0, 0, 0
    try:
        info = json.loads(stdout.decode("utf-8", errors="ignore"))
        w, h, dur = 0, 0, 0
        fmt_dur = info.get("format", {}).get("duration")
        if fmt_dur:
            dur = int(round(float(fmt_dur)))
        for st in info.get("streams", []):
            if st.get("codec_type") == "video":
                w = int(st.get("width") or 0)
                h = int(st.get("height") or 0)
                if dur <= 0 and st.get("duration"):
                    dur = int(round(float(st["duration"])))
                break
        return max(0, w), max(0, h), max(0, dur)
    except Exception:
        return 0, 0, 0

async def run_ffmpeg_remux(
    input_path: str,
    output_path: str,
    cfg: dict[str, Any],
    meta_ctx: dict[str, str],
    ext: str,
    thumb_path: str | None = None,
) -> tuple[bool, str]:
    cmd: list[str] = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", input_path]
    use_thumb = bool(cfg.get("embed_thumbnail") and thumb_path and os.path.isfile(thumb_path) and ext == "mp4")
    if use_thumb:
        cmd.extend(["-i", thumb_path])

    if bool(cfg.get("drop_extra_streams", True)):
        cmd.extend(["-map", "0:v:0", "-map", "0:a?"])
    else:
        cmd.extend(["-map", "0:v:0", "-map", "0:a?", "-map", "0:s?"])

    if use_thumb:
        cmd.extend(["-map", "1:v:0"])

    if bool(cfg.get("strip_metadata", True)):
        cmd.extend(["-map_metadata", "-1", "-map_metadata:s", "-1"])
    if bool(cfg.get("strip_chapters", True)):
        cmd.extend(["-map_chapters", "-1"])

    cmd.extend(["-c", "copy"])
    if use_thumb:
        cmd.extend(["-disposition:v:1", "attached_pic"])

    if bool(cfg.get("bitexact", True)):
        cmd.extend(["-fflags", "+bitexact", "-flags:v", "+bitexact", "-flags:a", "+bitexact"])

    if ext == "mp4" and bool(cfg.get("faststart", True)):
        cmd.extend(["-movflags", "+faststart"])

    ctime_mode = str(cfg.get("fresh_creation_time") or "now")
    if ctime_mode == "now":
        cmd.extend(["-metadata", f"creation_time={time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}"])
    elif ctime_mode == "empty":
        cmd.extend(["-metadata", "creation_time="])

    if bool(cfg.get("clean_handlers", True)):
        v_h = sanitize_meta(cfg.get("video_handler") or "VideoHandler", 60) or "VideoHandler"
        a_h = sanitize_meta(cfg.get("audio_handler") or "SoundHandler", 60) or "SoundHandler"
        cmd.extend(["-metadata:s:v:0", f"handler_name={v_h}", "-metadata:s:a:0", f"handler_name={a_h}"])

    tag_map = (
        ("title", cfg.get("meta_title")),
        ("artist", cfg.get("meta_artist")),
        ("comment", cfg.get("meta_comment")),
        ("description", cfg.get("meta_description")),
        ("copyright", cfg.get("meta_copyright")),
        ("encoder", cfg.get("meta_encoder")),
    )
    for tag, tpl in tag_map:
        val = render_meta_value(tpl, meta_ctx, max_len=240)
        if val:
            cmd.extend(["-metadata", f"{tag}={val}"])

    cmd.append(output_path)

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        _, stderr = await asyncio.wait_for(proc.communicate(), timeout=180)
    except asyncio.TimeoutError:
        try: proc.kill()
        except Exception: pass
        return False, "ffmpeg remux timed out"

    if proc.returncode == 0 and os.path.isfile(output_path) and os.path.getsize(output_path) > 0:
        return True, ""

    err_txt = (stderr or b"").decode("utf-8", errors="ignore").strip()[-240:]
    if use_thumb:
        retry_cfg = {**cfg, "embed_thumbnail": False}
        return await run_ffmpeg_remux(input_path, output_path, retry_cfg, meta_ctx, ext, None)
    return False, err_txt or f"ffmpeg exit {proc.returncode}"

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
    remux_cfg = job.get("remux_config") if isinstance(job.get("remux_config"), dict) else {}
    remux_enabled = bool(remux_cfg.get("enabled")) and bool(shutil.which("ffmpeg"))

    thumb_buf, thumb_bytes = None, 0
    if job.get("thumbnail_url"):
        try: thumb_buf, thumb_bytes = await fetch_ram(http, job["thumbnail_url"], f"{job['video_uid']}.jpg", 20 * 1024 * 1024)
        except Exception: thumb_buf, thumb_bytes = None, 0

    if not remux_enabled:
        video_buf, video_bytes = await fetch_ram(http, job["download_url"], filename, MAX_RAM_BYTES)
        try:
            await _process_job(http, pool, job, filename, video_buf, video_bytes, thumb_buf, thumb_bytes, 0, 0, int(job.get("duration_seconds") or 0), str(job.get("mime_type") or "video/mp4"), False)
        finally:
            video_buf.real_close()
            if thumb_buf: thumb_buf.real_close()
        return

    os.makedirs(REMUX_TEMP_DIR, exist_ok=True)
    safe_job_id = re.sub(r"[^A-Za-z0-9_-]+", "_", str(job.get("id") or "job"))[:64]
    job_dir = os.path.join(REMUX_TEMP_DIR, f"{safe_job_id}_{int(time.time() * 1000)}")
    os.makedirs(job_dir, exist_ok=True)
    try:
        orig_ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else "mp4"
        in_path = os.path.join(job_dir, f"in.{orig_ext}")
        raw_bytes = await fetch_file(http, job["download_url"], in_path, MAX_DISK_BYTES)

        thumb_path = None
        if thumb_buf and bool(remux_cfg.get("embed_thumbnail")):
            thumb_path = os.path.join(job_dir, "cover.jpg")
            thumb_buf.seek(0)
            with open(thumb_path, "wb") as tf:
                tf.write(thumb_buf.read())
            thumb_buf.seek(0)

        target_container = str(remux_cfg.get("output_container") or "mp4").lower()
        out_ext = orig_ext if target_container == "keep" else (target_container if target_container in ("mp4", "mkv") else "mp4")
        out_filename = swap_ext(filename, out_ext)
        out_path = os.path.join(job_dir, clean_filename(out_filename))

        src_name = job.get("source_channel_name") or job.get("source_channel_id") or "manual"
        meta_ctx = {
            "title": str(job.get("title") or job.get("video_uid") or out_filename),
            "name": out_filename.rsplit(".", 1)[0] if "." in out_filename else out_filename,
            "filename": out_filename,
            "serial": str(job.get("serial_number") or ""),
            "id": str(job.get("external_id") or ""),
            "uid": str(job.get("video_uid") or ""),
            "date": time.strftime("%Y-%m-%d", time.gmtime()),
            "folder": str(job.get("folder_uid") or "unassigned"),
            "source": str(src_name),
        }

        upload_path = in_path
        final_filename = filename
        final_bytes = raw_bytes
        final_ext = orig_ext
        remuxed_ok = False
        fallback_mode = str(remux_cfg.get("fallback_on_error") or "try_mkv")

        ok, err_msg = await run_ffmpeg_remux(in_path, out_path, remux_cfg, meta_ctx, out_ext, thumb_path)
        if ok:
            upload_path = out_path
            final_filename = out_filename
            final_bytes = os.path.getsize(out_path)
            final_ext = out_ext
            remuxed_ok = True
        elif fallback_mode == "try_mkv" and out_ext != "mkv":
            mkv_name = swap_ext(filename, "mkv")
            mkv_path = os.path.join(job_dir, clean_filename(mkv_name))
            ok_mkv, err_mkv = await run_ffmpeg_remux(in_path, mkv_path, remux_cfg, meta_ctx, "mkv", None)
            if ok_mkv:
                upload_path = mkv_path
                final_filename = mkv_name
                final_bytes = os.path.getsize(mkv_path)
                final_ext = "mkv"
                remuxed_ok = True
            else:
                print(f"[remux-warn] {filename} mp4+mkv failed ({err_mkv}); uploading original")
        elif fallback_mode == "fail":
            raise RuntimeError(f"Remux failed: {err_msg}")
        else:
            print(f"[remux-warn] {filename} failed ({err_msg}); uploading original")

        if remuxed_ok and os.path.isfile(in_path) and upload_path != in_path:
            try: os.remove(in_path)
            except Exception: pass

        w, h, probed_dur = (0, 0, 0)
        if bool(remux_cfg.get("probe_dimensions", True)):
            w, h, probed_dur = await probe_video(upload_path)
        final_dur = probed_dur if probed_dur > 0 else int(job.get("duration_seconds") or 0)
        final_mime = "video/x-matroska" if final_ext == "mkv" else ("video/mp4" if final_ext == "mp4" else str(job.get("mime_type") or "video/mp4"))

        await _process_job(http, pool, job, final_filename, upload_path, final_bytes, thumb_buf, thumb_bytes, w, h, final_dur, final_mime, remuxed_ok)
    finally:
        shutil.rmtree(job_dir, ignore_errors=True)
        if thumb_buf: thumb_buf.real_close()

async def _process_job(
    http: aiohttp.ClientSession,
    pool: BotPool,
    job: dict[str, Any],
    filename: str,
    video_source: Any,
    video_bytes: int,
    thumb_buf: SafeBytesIO | None,
    thumb_bytes: int,
    vid_w: int = 0,
    vid_h: int = 0,
    dur_sec: int = 0,
    mime_type: str = "video/mp4",
    remuxed: bool = False,
):
    mode = str(job.get("upload_mode") or "both").lower()
    if mode not in ("document", "video", "both"):
        mode = "both"
    src_name = job.get("source_channel_name") or job.get("source_channel_id") or "manual"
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
            if isinstance(video_source, SafeBytesIO):
                video_source.seek(0)
                video_source.name = filename
            uploaded_video = await client.save_file(video_source)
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
                        mime_type=mime_type,
                        thumb=uploaded_thumb,
                        attributes=[
                            raw_types.DocumentAttributeVideo(
                                duration=dur_sec,
                                w=vid_w,
                                h=vid_h,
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
                "custom_filename": filename,
                "file_size": int(video_bytes or job.get("file_size") or 0),
                "duration_seconds": int(dur_sec or job.get("duration_seconds") or 0),
                "mime_type": mime_type,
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
            print(f"[ok] {short_name} mode={mode} remux={remuxed} wh={vid_w}x{vid_h} speed={speed_mbps}MB/s v={video_msg_id} d={doc_msg_id} t={thumb_msg_id}")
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
                resp = await worker_post(http, "/api/queue/claim", {"limit": batch_limit, "runner_repo": RUNNER_REPO, "relay_version": "3.2", "defer_meta_save": True})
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
