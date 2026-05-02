"""
Video Downloader — local web app
Backend: FastAPI + yt-dlp + WebSocket real-time progress
Launch: python main.py  (or double-click the packaged .exe)
"""

import sys
import asyncio
import json
import uuid
import threading
import webbrowser
import concurrent.futures
from pathlib import Path
from typing import List, Dict, Any
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
import uvicorn
import yt_dlp

# ─── FFmpeg path ─────────────────────────────────────────────────────────────
# Prefer ffmpeg.exe placed next to this script; fall back to ShareX's bundled copy.
_FFMPEG_CANDIDATES = [
    Path(__file__).parent / "ffmpeg.exe",
    Path(r"C:\Program Files\ShareX\ffmpeg.exe"),
]
FFMPEG_PATH: str | None = next(
    (str(p) for p in _FFMPEG_CANDIDATES if p.exists()), None
)


# ─── Folder picker (tkinter runs in a dedicated single thread) ───────────────

_tk_executor = concurrent.futures.ThreadPoolExecutor(
    max_workers=1, thread_name_prefix="tk"
)


def _pick_folder_sync() -> str:
    try:
        import tkinter as tk
        from tkinter import filedialog
        root = tk.Tk()
        root.withdraw()
        root.wm_attributes("-topmost", 1)
        folder = filedialog.askdirectory(
            title="选择下载文件夹 / Select Download Folder"
        )
        root.destroy()
        return folder or ""
    except Exception:
        return ""


# ─── Global state ────────────────────────────────────────────────────────────

jobs: Dict[str, Dict[str, Any]] = {}   # job_id → job dict
ws_clients: List[WebSocket] = []        # active WebSocket connections
_main_loop: asyncio.AbstractEventLoop | None = None


async def _broadcast(payload: dict):
    if not ws_clients:
        return
    msg = json.dumps(payload, ensure_ascii=False)
    dead = []
    for ws in ws_clients:
        try:
            await ws.send_text(msg)
        except Exception:
            dead.append(ws)
    for ws in dead:
        if ws in ws_clients:
            ws_clients.remove(ws)


def _thread_broadcast(payload: dict):
    """Thread-safe broadcast from yt-dlp download threads."""
    if _main_loop and _main_loop.is_running():
        asyncio.run_coroutine_threadsafe(_broadcast(payload), _main_loop)


# ─── yt-dlp helpers ──────────────────────────────────────────────────────────

def _extract_info(url: str) -> dict:
    opts = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        "noplaylist": True,
    }
    if FFMPEG_PATH:
        opts["ffmpeg_location"] = FFMPEG_PATH
    with yt_dlp.YoutubeDL(opts) as ydl:
        return ydl.extract_info(url, download=False) or {}


def _build_ydl_opts(job: dict) -> dict:
    fmt = job["format"]        # "mp4" | "mp3"
    quality = job["quality"]   # "1080" | "720" | "480"
    out_dir = job["output_dir"]
    outtmpl = str(Path(out_dir) / "%(title)s.%(ext)s")

    if fmt == "mp3":
        opts: dict = {
            "format": "bestaudio/best",
            "outtmpl": outtmpl,
            "postprocessors": [{
                "key": "FFmpegExtractAudio",
                "preferredcodec": "mp3",
                "preferredquality": "0",   # VBR best
            }],
        }
    else:
        h = quality
        opts = {
            "format": (
                f"bestvideo[height<={h}][ext=mp4]+bestaudio[ext=m4a]"
                f"/bestvideo[height<={h}]+bestaudio"
                f"/best[height<={h}]/best"
            ),
            "outtmpl": outtmpl,
            "merge_output_format": "mp4",
        }

    # Subtitles
    if job.get("subtitles") and job.get("subtitle_langs"):
        opts["writesubtitles"] = True
        opts["writeautomaticsub"] = True
        opts["subtitleslangs"] = job["subtitle_langs"]

    opts["quiet"] = True
    opts["no_warnings"] = True
    opts["noplaylist"] = True
    if FFMPEG_PATH:
        opts["ffmpeg_location"] = FFMPEG_PATH
    return opts


def _run_download(job_id: str):
    """Blocking download — called inside a background thread."""
    job = jobs[job_id]
    job["status"] = "downloading"
    _thread_broadcast({
        "type": "status",
        "job_id": job_id,
        "status": "downloading",
        "title": job.get("title", job["url"]),
    })

    def progress_hook(d: dict):
        if d["status"] == "downloading":
            total = d.get("total_bytes") or d.get("total_bytes_estimate", 0)
            downloaded = d.get("downloaded_bytes", 0)
            pct = round(downloaded / total * 100, 1) if total else 0
            jobs[job_id]["percent"] = pct
            _thread_broadcast({
                "type": "progress",
                "job_id": job_id,
                "percent": pct,
                "speed": d.get("_speed_str", "").strip(),
                "eta": d.get("_eta_str", "").strip(),
            })
        elif d["status"] == "finished":
            jobs[job_id]["percent"] = 100
            _thread_broadcast({
                "type": "progress",
                "job_id": job_id,
                "percent": 100,
                "speed": "",
                "eta": "",
            })

    opts = _build_ydl_opts(job)
    opts["progress_hooks"] = [progress_hook]

    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            ydl.download([job["url"]])
        job["status"] = "done"
        _thread_broadcast({"type": "status", "job_id": job_id, "status": "done"})
    except Exception as exc:
        job["status"] = "error"
        job["error"] = str(exc)
        _thread_broadcast({
            "type": "status",
            "job_id": job_id,
            "status": "error",
            "error": str(exc),
        })


# ─── FastAPI application ─────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    global _main_loop
    _main_loop = asyncio.get_event_loop()
    yield


app = FastAPI(lifespan=lifespan)
STATIC = Path(__file__).parent / "static"


@app.get("/")
async def root():
    return FileResponse(STATIC / "index.html")


@app.get("/api/browse")
async def api_browse():
    """Open native folder-picker dialog and return the chosen path."""
    loop = asyncio.get_event_loop()
    path = await loop.run_in_executor(_tk_executor, _pick_folder_sync)
    return {"path": path}


@app.post("/api/info")
async def api_info(body: dict):
    """Fetch video metadata + available subtitle languages (no download)."""
    url = (body.get("url") or "").strip()
    if not url:
        return JSONResponse({"error": "No URL provided"}, status_code=400)
    try:
        loop = asyncio.get_event_loop()
        info = await loop.run_in_executor(None, _extract_info, url)

        # Build subtitle language map: {code: is_auto_generated}
        langs: Dict[str, bool] = {}
        for code in (info.get("subtitles") or {}):
            langs[code] = False
        for code in (info.get("automatic_captions") or {}):
            if code not in langs:
                langs[code] = True

        return {
            "title": info.get("title", ""),
            "thumbnail": info.get("thumbnail", ""),
            "duration": info.get("duration", 0),
            "uploader": info.get("uploader", ""),
            "langs": langs,
        }
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)


@app.post("/api/download")
async def api_download(body: dict):
    """Queue one or more URLs for download."""
    raw_urls: List[str] = body.get("urls", [])
    fmt = body.get("format", "mp4")
    quality = str(body.get("quality", "1080"))
    out_dir = body.get("output_dir") or str(Path.home() / "Downloads")
    subtitle_langs: List[str] = body.get("subtitle_langs", [])
    dl_subs = bool(body.get("subtitles", False))

    created: List[str] = []
    for raw in raw_urls:
        url = raw.strip()
        if not url:
            continue
        jid = str(uuid.uuid4())
        jobs[jid] = {
            "url": url,
            "format": fmt,
            "quality": quality,
            "output_dir": out_dir,
            "subtitles": dl_subs,
            "subtitle_langs": subtitle_langs,
            "status": "queued",
            "title": url,
            "percent": 0,
        }
        created.append(jid)
        await _broadcast({"type": "queued", "job_id": jid, "url": url})

    # Run sequentially in a single background thread (queue behaviour)
    def run_all(ids: List[str]):
        for jid in ids:
            _run_download(jid)

    threading.Thread(target=run_all, args=(created,), daemon=True).start()
    return {"job_ids": created}


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    ws_clients.append(ws)
    # Send snapshot of current jobs on connect
    snapshot = {
        jid: {k: v for k, v in j.items() if k != "subtitle_langs"}
        for jid, j in jobs.items()
    }
    await ws.send_text(json.dumps(
        {"type": "init", "jobs": snapshot}, ensure_ascii=False
    ))
    try:
        while True:
            await ws.receive_text()   # keep-alive ping from client
    except WebSocketDisconnect:
        if ws in ws_clients:
            ws_clients.remove(ws)


# ─── Entry point ─────────────────────────────────────────────────────────────

def main():
    port = 8080

    def _open_browser():
        import time
        time.sleep(1.5)
        webbrowser.open(f"http://localhost:{port}")

    threading.Thread(target=_open_browser, daemon=True).start()
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")


if __name__ == "__main__":
    main()
