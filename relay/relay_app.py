import hashlib
import os
import re
import subprocess
from pathlib import Path

from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import FileResponse

app = FastAPI()

RELAY_KEY = (os.getenv("RELAY_KEY") or "").strip()
CACHE_DIR = Path(os.getenv("RELAY_CACHE_DIR", "/tmp/musik_cache"))
MAX_MB = int(os.getenv("RELAY_MAX_MB", "45"))
MAX_BYTES = MAX_MB * 1024 * 1024
CACHE_DIR.mkdir(parents=True, exist_ok=True)


def _cache_file(query: str) -> Path:
    slug = re.sub(r"[^a-zA-Z0-9_-]+", "_", query.strip().lower())[:40] or "track"
    digest = hashlib.sha256(query.strip().lower().encode("utf-8")).hexdigest()[:12]
    return CACHE_DIR / f"{slug}_{digest}.mp3"


@app.get("/health")
def health() -> dict:
    return {"ok": True}


@app.get("/audio")
def get_audio(
    q: str = Query(..., min_length=1, max_length=120),
    x_relay_key: str | None = Header(default=None),
):
    if RELAY_KEY and x_relay_key != RELAY_KEY:
        raise HTTPException(status_code=401, detail="Unauthorized")

    out_path = _cache_file(q)
    if not out_path.exists():
        tmp_tmpl = str(out_path.with_suffix("")) + ".%(ext)s"
        cmd = [
            "yt-dlp",
            "--no-playlist",
            "-f",
            "bestaudio[ext=m4a]/bestaudio/best",
            "-x",
            "--audio-format",
            "mp3",
            "--audio-quality",
            "128K",
            "-o",
            tmp_tmpl,
            f"ytsearch1:{q}",
        ]
        try:
            res = subprocess.run(cmd, capture_output=True, text=True, timeout=90)
        except subprocess.TimeoutExpired:
            raise HTTPException(status_code=504, detail="Audio fetch timed out")

        if res.returncode != 0 or not out_path.exists():
            raise HTTPException(status_code=502, detail="Audio fetch failed")

    if out_path.stat().st_size > MAX_BYTES:
        raise HTTPException(status_code=413, detail="File too large")

    return FileResponse(
        path=str(out_path),
        media_type="audio/mpeg",
        filename=out_path.name,
    )
