"""Long-lived yt-dlp worker for the Melka converter.

The SABR-capable yt-dlp build imports all of its protobuf modules on startup.
On Render's free plan (0.1 CPU) that takes longer than a whole Telegram request,
so spawning `yt-dlp` per conversion can never finish.  Import it once here and
then serve one request at a time over stdin/stdout.

Protocol (one JSON object per line):
  request  {"id": 1, "op": "download", "target": "...", "dir": "...",
            "format": "ba[ext=m4a]/ba/b", "sabr": false, "client": "web",
            "cookiesFile": "..."}
  response @@BRIDGE@@{"id": 1, "ok": true, "file": "...", "ext": "m4a"}

  request  {"id": 2, "op": "search", "target": "ytsearch6:...", ...}
  response @@BRIDGE@@{"id": 2, "ok": true, "entries": [...]}
"""

import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import time


MARK = "@@BRIDGE@@"


def emit(payload):
    sys.stdout.write(MARK + json.dumps(payload, ensure_ascii=True) + "\n")
    sys.stdout.flush()


def log(message):
    try:
        sys.stderr.write(f"[bridge] {message}\n")
        sys.stderr.flush()
    except Exception:
        pass


class Logger:
    """Keep yt-dlp's chatter out of the JSON channel."""

    def debug(self, msg):
        pass

    def info(self, msg):
        pass

    def warning(self, msg):
        log(msg)

    def error(self, msg):
        log(msg)


AUDIO_RE = re.compile(r"\.(m4a|mp4|webm|opus|ogg|oga|mp3|wav|aac|mka)$", re.I)


def find_output(dirname):
    try:
        names = os.listdir(dirname)
    except OSError:
        return None
    for name in names:
        low = name.lower()
        if not low.startswith("out."):
            continue
        if low.endswith(".info.json") or low.endswith(".part") or low.endswith(".ytdl"):
            continue
        if AUDIO_RE.search(low):
            return os.path.join(dirname, name)
    return None


def base_opts(req):
    opts = {
        "quiet": True,
        "no_warnings": True,
        "noprogress": True,
        "noplaylist": True,
        "logger": Logger(),
        # The image ships Node; without a JS runtime YouTube signatures fail.
        "js_runtimes": {"node": {}},
    }
    cookies = req.get("cookiesFile") or ""
    if cookies and os.path.isfile(cookies):
        opts["cookiefile"] = cookies
    extractor_args = req.get("extractorArgs")
    if isinstance(extractor_args, dict) and extractor_args:
        opts["extractor_args"] = extractor_args
    return opts


def do_search(req):
    opts = base_opts(req)
    opts.update({
        "skip_download": True,
        "extract_flat": "in_playlist",
    })
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(req["target"], download=False)
    entries = []
    for entry in (info or {}).get("entries") or []:
        if not entry:
            continue
        entries.append({
            "id": entry.get("id") or "",
            "title": entry.get("title") or "",
            "channel": entry.get("channel") or entry.get("uploader") or "",
            "uploader": entry.get("uploader") or "",
            "duration": entry.get("duration") or 0,
        })
    return {"entries": entries[:12]}


def do_probe(req):
    """List the formats YouTube offers for a target without downloading."""
    opts = base_opts(req)
    # `listformats` makes yt-dlp stop after extraction; plain skip_download
    # still runs format selection and fails when only SABR/storyboards exist.
    opts.update({
        "listformats": True,
    })
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(req["target"], download=False)
    formats = []
    for f in (info or {}).get("formats") or []:
        formats.append({
            "id": f.get("format_id") or "",
            "ext": f.get("ext") or "",
            "protocol": f.get("protocol") or "",
            "acodec": f.get("acodec") or "",
            "vcodec": f.get("vcodec") or "",
            "abr": f.get("abr") or 0,
            "tbr": f.get("tbr") or 0,
            "filesize": f.get("filesize") or f.get("filesize_approx") or 0,
        })
    return {
        "ok": True,
        "title": (info or {}).get("title") or "",
        "id": (info or {}).get("id") or "",
        "duration": (info or {}).get("duration") or 0,
        "count": len(formats),
        "protocols": sorted({f["protocol"] for f in formats if f["protocol"]}),
        "formats": formats,
    }


def ffmpeg_bin():
    return os.environ.get("FFMPEG_BIN") or shutil.which("ffmpeg") or "ffmpeg"


def build_transcode_cmd(src, dest, fmt, quality="192", compression="9"):
    """ffmpeg args that re-encode `src` into `dest`.

    For MP3 we ask for CBR (`-b:a Nk`) plus LAME's fastest algorithmic
    quality (`-compression_level 9`).  The old default was VBR "best"
    (-q:a 0, ~245 kbps), which is both bigger and roughly 3x more work on
    Render's 0.1 CPU.
    """
    cmd = [
        ffmpeg_bin(), "-hide_banner", "-nostdin", "-loglevel", "error", "-y",
        "-i", src, "-vn", "-map", "0:a:0",
    ]
    fmt = (fmt or "").lower()
    if fmt == "mp3":
        cmd += ["-c:a", "libmp3lame", "-b:a", f"{quality}k"]
        if str(compression):
            cmd += ["-compression_level", str(compression)]
        cmd += ["-id3v2_version", "3"]
    elif fmt == "m4a":
        cmd += ["-c:a", "aac", "-b:a", f"{quality}k", "-movflags", "+faststart"]
    elif fmt in ("ogg", "oga"):
        cmd += ["-c:a", "libvorbis", "-q:a", "6"]
    elif fmt == "opus":
        cmd += ["-c:a", "libopus", "-b:a", f"{quality}k"]
    elif fmt == "wav":
        cmd += ["-c:a", "pcm_s16le"]
    else:
        raise ValueError(f"unsupported audio format: {fmt}")
    cmd.append(dest)
    return cmd


def transcode_audio(src, dest, fmt, quality="128", compression="9"):
    cmd = build_transcode_cmd(src, dest, fmt, quality, compression)
    started = time.time()
    proc = subprocess.run(
        cmd,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    ms = int((time.time() - started) * 1000)
    if proc.returncode != 0 or not os.path.isfile(dest) or os.path.getsize(dest) == 0:
        tail = (proc.stderr or "").strip().splitlines()[-3:]
        raise RuntimeError(f"transcode failed ({ms} ms): {' / '.join(tail)[:300]}")
    log(f"transcoded {os.path.basename(src)} -> {os.path.basename(dest)} in {ms} ms")
    return ms


def do_download(req):
    opts = base_opts(req)
    opts.update({
        "format": req.get("format") or "ba[ext=m4a]/ba/b",
        "outtmpl": os.path.join(req["dir"], "out.%(ext)s"),
        "writeinfojson": True,
        "concurrent_fragment_downloads": 4,
        "max_filesize": 80 * 1024 * 1024,
        "retries": 3,
        "fragment_retries": 3,
        "socket_timeout": 20,
    })

    with yt_dlp.YoutubeDL(opts) as ydl:
        ydl.download([req["target"]])

    output = find_output(req["dir"])
    if not output:
        return {"ok": False, "error": "yt-dlp produced no output file"}

    # The download is always a native container (m4a/webm); the requested
    # output format is produced here so the ffmpeg call line is fully ours.
    audio_format = (req.get("audioFormat") or "").lower()
    result = {"ok": True, "file": output, "ext": os.path.splitext(output)[1].lstrip(".").lower()}
    if audio_format and result["ext"] != audio_format:
        dest = os.path.join(req["dir"], "out." + audio_format)
        result["transcodeMs"] = transcode_audio(
            output,
            dest,
            audio_format,
            str(req.get("audioQuality") or "192"),
            str(req.get("mp3Compression") or "9"),
        )
        result["sourceBytes"] = os.path.getsize(output)
        try:
            os.remove(output)
        except OSError:
            pass
        result["file"] = dest
        result["ext"] = audio_format
        result["bytes"] = os.path.getsize(dest)
    return result


def main():
    started = time.time()
    try:
        global yt_dlp
        import yt_dlp  # noqa: F401  (imported once, intentionally global)
    except Exception as err:
        emit({"id": "boot", "ok": False, "error": f"import failed: {type(err).__name__}: {err}",
              "ms": int((time.time() - started) * 1000)})
        return 1

    plugin_error = ""
    try:
        from yt_dlp.plugins import load_all_plugins
        load_all_plugins()
    except Exception as err:
        plugin_error = f"{type(err).__name__}: {err}"
        log(f"plugin load failed: {plugin_error}")

    def has_module(name):
        try:
            return importlib.util.find_spec(name) is not None
        except Exception:
            return False

    emit({
        "id": "boot",
        "ok": True,
        "version": getattr(getattr(yt_dlp, "version", None), "__version__", ""),
        "ms": int((time.time() - started) * 1000),
        "sabr": has_module("yt_dlp.downloader.sabr"),
        "protobug": has_module("protobug"),
        "potPlugin": has_module("yt_dlp_plugins.extractor.getpot_bgutil_http"),
        "pluginError": plugin_error or None,
    })

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except Exception:
            continue
        rid = req.get("id")
        if req.get("op") == "exit":
            break
        try:
            op = req.get("op") or "download"
            t0 = time.time()
            if op == "search":
                result = do_search(req)
            elif op == "probe":
                result = do_probe(req)
            else:
                result = do_download(req)
            result["ms"] = int((time.time() - t0) * 1000)
            result["id"] = rid
            emit(result)
        except Exception as err:
            emit({"id": rid, "ok": False, "error": f"{type(err).__name__}: {err}"[:900]})
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(0)
