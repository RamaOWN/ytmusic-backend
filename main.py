"""Backend personal YouTube Music player: FastAPI + ytmusicapi + yt-dlp."""

import asyncio
import logging
import os
import re
import secrets
import time
from contextlib import asynccontextmanager
from urllib.parse import parse_qs, urlparse

import httpx
import yt_dlp
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Security
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response, StreamingResponse
from fastapi.security import APIKeyHeader, APIKeyQuery
from ytmusicapi import YTMusic

log = logging.getLogger("uvicorn.error")

API_SECRET = os.getenv("API_SECRET") or "rahasia123"
YT_COOKIES = os.getenv("YT_COOKIES")  # opsional: isi file cookies.txt
COOKIE_PATH = "/tmp/cookies.txt"
CHUNK_SIZE = 1024 * 1024  # ukuran tiap request Range ke googlevideo
VIDEO_ID_PATTERN = r"^[A-Za-z0-9_-]{11}$"

if YT_COOKIES:
    with open(os.open(COOKIE_PATH, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
        f.write(YT_COOKIES)

ytmusic = YTMusic(location="ID")


# ---------------------------------------------------------------- Aplikasi

@asynccontextmanager
async def lifespan(app: FastAPI):
    if API_SECRET == "rahasia123":
        log.warning("API_SECRET masih default. Ganti lewat environment variable!")
    app.state.http = httpx.AsyncClient(
        follow_redirects=True, timeout=httpx.Timeout(30.0, connect=10.0)
    )
    yield
    await app.state.http.aclose()


app = FastAPI(title="YTM Personal API", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "HEAD", "OPTIONS"],
    allow_headers=["*"],
    expose_headers=["Accept-Ranges", "Content-Length", "Content-Range"],
)

key_header = APIKeyHeader(name="X-API-Key", auto_error=False)
key_query = APIKeyQuery(name="key", auto_error=False)


def _valid(key: str | None) -> bool:
    return bool(key) and secrets.compare_digest(key.encode(), API_SECRET.encode())


def require_key(key: str | None = Security(key_header)) -> None:
    if not _valid(key):
        raise HTTPException(401, "API key salah atau tidak ada")


def require_key_stream(
    header: str | None = Security(key_header), query: str | None = Security(key_query)
) -> None:
    # Tag <audio> tidak bisa mengirim header, jadi /stream juga menerima ?key=
    if not (_valid(header) or _valid(query)):
        raise HTTPException(401, "API key salah atau tidak ada")


# ---------------------------------------------------------------- Metadata

def _best_thumbnail(thumbnails: list | None) -> str | None:
    if not thumbnails:
        return None
    best = max(thumbnails, key=lambda t: t.get("width", 0) * t.get("height", 0))
    # Cover album dari googleusercontent bisa diminta dalam ukuran lebih besar
    return re.sub(r"=w\d+-h\d+", "=w544-h544", best["url"])


def _track(item: dict) -> dict:
    artists = item.get("artists") or []
    return {
        "videoId": item.get("videoId"),
        "title": item.get("title"),
        "artist": ", ".join(a["name"] for a in artists if a.get("name")) or None,
        "album": (item.get("album") or {}).get("name"),
        "duration": item.get("duration") or item.get("length"),
        "thumbnail": _best_thumbnail(item.get("thumbnails") or item.get("thumbnail")),
    }


async def _ytm(func, *args, **kwargs):
    """Jalankan fungsi ytmusicapi (blocking) di thread terpisah."""
    try:
        return await asyncio.to_thread(func, *args, **kwargs)
    except Exception as exc:
        log.exception("ytmusicapi gagal")
        raise HTTPException(502, f"YouTube Music error: {type(exc).__name__}") from exc


@app.api_route("/", methods=["GET", "HEAD"])
def health():
    return {"status": "ok"}


@app.get("/search", dependencies=[Depends(require_key)])
async def search(q: str = Query(min_length=1, max_length=200), limit: int = Query(20, ge=1, le=50)):
    songs, videos = await asyncio.gather(
        _ytm(ytmusic.search, q, filter="songs", limit=limit),
        _ytm(ytmusic.search, q, filter="videos", limit=limit),
    )
    results, seen = [], set()
    for kind, items in (("song", songs), ("video", videos)):
        for item in items[:limit]:
            vid = item.get("videoId")
            if vid and vid not in seen:
                seen.add(vid)
                results.append({**_track(item), "type": kind})
    return {"query": q, "results": results}


@app.get("/upnext", dependencies=[Depends(require_key)])
async def upnext(
    video_id: str = Query(alias="videoId", pattern=VIDEO_ID_PATTERN),
    limit: int = Query(25, ge=1, le=50),
):
    data = await _ytm(ytmusic.get_watch_playlist, videoId=video_id, radio=True, limit=limit)
    tracks = [
        _track(t)
        for t in data.get("tracks", [])
        if t.get("videoId") and t["videoId"] != video_id
    ]
    return {"videoId": video_id, "tracks": tracks[:limit]}


def _fetch_lyrics(video_id: str):
    browse_id = ytmusic.get_watch_playlist(videoId=video_id).get("lyrics")
    if not browse_id:
        return None
    try:
        data = ytmusic.get_lyrics(browse_id, timestamps=True)
        if data:
            return data
    except Exception:
        log.warning("Lirik bertimestamp gagal, coba lirik biasa", exc_info=True)
    return ytmusic.get_lyrics(browse_id)


@app.get("/lyrics", dependencies=[Depends(require_key)])
async def lyrics(video_id: str = Query(alias="videoId", pattern=VIDEO_ID_PATTERN)):
    data = await _ytm(_fetch_lyrics, video_id)
    result = {"videoId": video_id, "available": False, "lyrics": None, "synced": None, "source": None}
    if not data or not data.get("lyrics"):
        return result
    text, synced = data["lyrics"], None
    if data.get("hasTimestamps"):
        synced = [
            {"text": line.text, "startMs": line.start_time, "endMs": line.end_time}
            for line in text
        ]
        text = "\n".join(line["text"] for line in synced)
    result.update(available=True, lyrics=text, synced=synced, source=data.get("source"))
    return result


# ---------------------------------------------------------------- Stream audio

_cache: dict[str, dict] = {}
_locks: dict[str, asyncio.Lock] = {}
_extract_slots = asyncio.Semaphore(2)  # batasi yt-dlp berjalan bersamaan


def _extract(video_id: str) -> dict:
    opts = {
        # Hanya file HTTPS utuh (bukan HLS/DASH) supaya bisa di-proxy dengan Range
        "format": "bestaudio[ext=m4a][protocol=https]/bestaudio[protocol=https]",
        "quiet": True,
        "noplaylist": True,
    }
    if YT_COOKIES:
        opts["cookiefile"] = COOKIE_PATH
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(f"https://www.youtube.com/watch?v={video_id}", download=False)

    url = info["url"]
    expire = parse_qs(urlparse(url).query).get("expire")
    ext = info.get("ext")
    return {
        "url": url,
        "headers": dict(info.get("http_headers") or {}),
        "mime": {"m4a": "audio/mp4", "webm": "audio/webm"}.get(ext, "application/octet-stream"),
        "expires": int(expire[0]) - 300 if expire else time.time() + 3600,
    }


async def _resolve(video_id: str, stale: dict | None = None) -> dict:
    """Ambil URL audio dari cache, atau ekstrak ulang kalau kedaluwarsa/ditolak."""
    async with _locks.setdefault(video_id, asyncio.Lock()):
        cached = _cache.get(video_id)
        if cached and cached is not stale and cached["expires"] > time.time():
            return cached
        try:
            async with _extract_slots:
                info = await asyncio.to_thread(_extract, video_id)
        except Exception as exc:
            log.error("yt-dlp gagal untuk %s: %s", video_id, exc)
            raise HTTPException(502, f"yt-dlp gagal: {str(exc)[:300]}") from exc
        _cache[video_id] = info
        while len(_cache) > 200:
            _cache.pop(next(iter(_cache)))
        return info


async def _open_chunk(video_id: str, info: dict, start: int, end: int):
    """Buka satu potongan dari googlevideo. Retry sekali dengan URL baru."""
    client: httpx.AsyncClient = app.state.http
    for attempt in (1, 2):
        headers = {**info["headers"], "Range": f"bytes={start}-{end}", "Accept-Encoding": "identity"}
        try:
            resp = await client.send(
                client.build_request("GET", info["url"], headers=headers), stream=True
            )
        except httpx.HTTPError as exc:
            error = type(exc).__name__
        else:
            if resp.status_code == 206:
                return resp, info
            if resp.status_code == 416:  # posisi di luar file, tidak perlu retry
                await resp.aclose()
                raise HTTPException(416, "Range di luar ukuran file")
            error = f"HTTP {resp.status_code}"
            await resp.aclose()
        if attempt == 1:
            log.warning("Upstream %s untuk %s, ekstrak ulang", error, video_id)
            info = await _resolve(video_id, stale=info)
    raise HTTPException(502, f"Gagal mengambil audio dari YouTube ({error})")


def _parse_range(header: str | None):
    """Kembalikan (start, end) atau None. start=None berarti suffix (bytes=-N)."""
    match = re.fullmatch(r"bytes=(\d*)-(\d*)", (header or "").strip())
    if not match or match.group(1) == match.group(2) == "":
        return None  # tanpa Range / format tidak didukung: kirim file penuh
    start, end = (int(g) if g else None for g in match.groups())
    if start is not None and end is not None and end < start:
        return None
    return start, end


def _total_size(resp: httpx.Response) -> int:
    try:
        return int(resp.headers["content-range"].rsplit("/", 1)[1])
    except (KeyError, IndexError, ValueError) as exc:
        raise HTTPException(502, "Ukuran audio tidak diketahui") from exc


@app.api_route("/stream/{video_id}", methods=["GET", "HEAD"], dependencies=[Depends(require_key_stream)])
async def stream(video_id: str, request: Request):
    if not re.fullmatch(VIDEO_ID_PATTERN, video_id):
        raise HTTPException(422, "videoId tidak valid")

    info = await _resolve(video_id)
    rng = _parse_range(request.headers.get("range"))
    start, end = rng if rng else (0, None)

    if start is None:  # suffix range: perlu tahu ukuran file dulu
        probe, info = await _open_chunk(video_id, info, 0, 0)
        total = _total_size(probe)
        await probe.aclose()
        start, end = max(total - end, 0) if end else total, None

    first_end = start + CHUNK_SIZE - 1
    if end is not None:
        first_end = min(first_end, end)

    try:
        first, info = await _open_chunk(video_id, info, start, first_end)
    except HTTPException as exc:
        if exc.status_code != 416:
            raise
        probe, info = await _open_chunk(video_id, info, 0, 0)
        total = _total_size(probe)
        await probe.aclose()
        return Response(status_code=416, headers={"Content-Range": f"bytes */{total}"})

    total = _total_size(first)
    end = total - 1 if end is None else min(end, total - 1)

    headers = {
        "Accept-Ranges": "bytes",
        "Content-Length": str(end - start + 1),
        "Cache-Control": "no-store",
    }
    status = 200
    if rng:
        status = 206
        headers["Content-Range"] = f"bytes {start}-{end}/{total}"

    if request.method == "HEAD":
        await first.aclose()
        return Response(status_code=status, headers=headers, media_type=info["mime"])

    async def body():
        resp, current, pos, failures = first, info, start, 0
        try:
            while pos <= end:
                if resp is None:
                    resp, current = await _open_chunk(
                        video_id, current, pos, min(pos + CHUNK_SIZE - 1, end)
                    )
                before = pos
                try:
                    async for data in resp.aiter_raw():
                        data = data[: end - pos + 1]
                        pos += len(data)
                        yield data
                except httpx.HTTPError:
                    log.warning("Koneksi upstream putus di byte %d", pos)
                await resp.aclose()
                resp = None
                failures = 0 if pos > before else failures + 1
                if failures >= 3:
                    raise RuntimeError("Upstream tidak mengirim data")
        finally:
            if resp is not None:
                await resp.aclose()

    return StreamingResponse(body(), status_code=status, headers=headers, media_type=info["mime"])
