import http from "node:http";
import { spawn } from "node:child_process";
import { createWriteStream } from "node:fs";
import { mkdtemp, readFile, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";

const PORT = Number(process.env.PORT || 8080);
const SECRET = process.env.CONVERT_SECRET || "";
const COOKIES_FILE = process.env.COOKIES_FILE || "";
const MAX_BYTES = Number(process.env.MAX_BYTES || 60 * 1024 * 1024);
const STEP_TIMEOUT_MS = Number(process.env.CONVERT_TIMEOUT_MS || 20000);

const FORMATS = {
  mp3: {
    ext: "mp3",
    mime: "audio/mpeg",
    ytdlp: "mp3",
    ffmpeg: ["-vn", "-c:a", "libmp3lame", "-b:a", "320k"]
  },
  m4a: {
    ext: "m4a",
    mime: "audio/mp4",
    ytdlp: "m4a",
    ffmpeg: ["-vn", "-c:a", "aac", "-b:a", "256k", "-movflags", "+faststart"]
  },
  ogg: {
    ext: "ogg",
    mime: "audio/ogg",
    ytdlp: "vorbis",
    ffmpeg: ["-vn", "-c:a", "libvorbis", "-q:a", "8"]
  },
  wav: {
    ext: "wav",
    mime: "audio/wav",
    ytdlp: "wav",
    ffmpeg: ["-vn", "-c:a", "pcm_s16le"]
  }
};

function run(cmd, args, timeoutMs) {
  return new Promise((resolve, reject) => {
    const child = spawn(cmd, args, { stdio: ["ignore", "ignore", "pipe"] });
    let stderr = "";
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`${cmd} timed out`));
    }, timeoutMs);

    child.stderr.on("data", chunk => {
      stderr += chunk.toString();
      if (stderr.length > 8000) stderr = stderr.slice(-8000);
    });
    child.on("error", err => {
      clearTimeout(timer);
      reject(err);
    });
    child.on("close", code => {
      clearTimeout(timer);
      if (code === 0) resolve();
      else reject(new Error(`${cmd} exited with ${code}: ${stderr.slice(-1200)}`));
    });
  });
}

function runCapture(cmd, args, timeoutMs) {
  return new Promise((resolve, reject) => {
    const child = spawn(cmd, args, { stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`${cmd} timed out`));
    }, timeoutMs);

    child.stdout.on("data", chunk => {
      stdout += chunk.toString();
      if (stdout.length > 4_000_000) stdout = stdout.slice(0, 4_000_000);
    });
    child.stderr.on("data", chunk => {
      stderr += chunk.toString();
      if (stderr.length > 8000) stderr = stderr.slice(-8000);
    });
    child.on("error", err => {
      clearTimeout(timer);
      reject(err);
    });
    child.on("close", code => {
      clearTimeout(timer);
      if (code === 0) resolve(stdout);
      else reject(new Error(`${cmd} exited with ${code}: ${stderr.slice(-1200)}`));
    });
  });
}

// --- Picking the right YouTube search result (avoids wrong songs/covers) ---

function normalizeText(str) {
  return String(str || "")
    .toLowerCase()
    .replace(/\([^)]*\)|\[[^\]]*\]/g, " ")
    .replace(/[^a-z0-9\u1200-\u139F\u2D80-\u2DDF\uAB00-\uAB2F]+/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

function tokenOverlap(want, candidate) {
  const wanted = normalizeText(want).split(" ").filter(t => t.length > 1);
  const have = new Set(normalizeText(candidate).split(" ").filter(Boolean));
  if (wanted.length === 0) return 0;
  let hits = 0;
  for (const token of wanted) if (have.has(token)) hits++;
  return hits / wanted.length;
}

function scoreYouTubeCandidate(entry, wantTitle, wantArtist) {
  const title = String(entry.title || "");
  const channel = String(entry.channel || entry.uploader || "");
  const duration = Number(entry.duration || 0) || 0;

  let score = tokenOverlap(wantTitle, title) * 12;
  if (wantArtist && tokenOverlap(wantArtist, `${title} ${channel}`) >= 0.5) score += 4;
  if (/- Topic$/i.test(channel)) score += 4; // official label upload
  if (/official|audio|lyrics|lyric video/i.test(title)) score += 1;
  if (/cover|karaoke|instrumental|remake|reaction|tutorial|slowed|reverb|nightcore|8d/i.test(`${title} ${channel}`)) score -= 8;
  if (duration > 0 && duration < 50) score -= 6;
  if (duration > 900) score -= 4;
  if (duration >= 90 && duration <= 600) score += 2;
  return score;
}

async function pickYouTubeTarget(query, wantTitle, wantArtist) {
  const args = ["--flat-playlist", "--dump-json", "--skip-download", "--no-warnings", "--no-playlist", `ytsearch6:${query}`];
  if (COOKIES_FILE) args.push("--cookies", COOKIES_FILE);

  const out = await runCapture("yt-dlp", args, Math.min(STEP_TIMEOUT_MS, 12000));
  const entries = String(out)
    .split(/\r?\n/)
    .map(line => line.trim())
    .filter(Boolean)
    .map(line => {
      try {
        return JSON.parse(line);
      } catch {
        return null;
      }
    })
    .filter(Boolean);

  let best = null;
  for (const entry of entries) {
    // Never choose a result whose title does not resemble the requested song,
    // even if the channel/artist matches. Otherwise we send the wrong track.
    if (wantTitle && tokenOverlap(wantTitle, entry.title) < 0.34) continue;
    const score = scoreYouTubeCandidate(entry, wantTitle, wantArtist);
    if (!best || score > best.score) best = { entry, score };
  }

  if (!best || best.score <= 0 || !best.entry.id) return null;
  return `https://www.youtube.com/watch?v=${best.entry.id}`;
}

async function downloadToFile(url, dest, timeoutMs) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, { signal: controller.signal });
    if (!res.ok || !res.body) throw new Error(`download failed (${res.status})`);
    await pipeline(Readable.fromWeb(res.body), createWriteStream(dest));
  } finally {
    clearTimeout(timer);
  }
}

async function findOutput(dir, ext) {
  const files = await readdir(dir);
  const hit = files.find(f => f.toLowerCase().endsWith(`.${ext}`));
  return hit ? path.join(dir, hit) : null;
}

async function readInfo(dir) {
  try {
    const files = await readdir(dir);
    const hit = files.find(f => f.endsWith(".info.json"));
    if (!hit) return {};
    const info = JSON.parse(await readFile(path.join(dir, hit), "utf8"));
    return {
      title: String(info.title || info.track || "").trim(),
      artist: String(info.artist || info.creator || info.uploader || "").trim(),
      duration: Number(info.duration || 0) || 0
    };
  } catch {
    return {};
  }
}

function ytdlpArgs(fmt, dir, target) {
  const args = [
    "-f",
    "bestaudio/best",
    "-x",
    "--audio-format",
    fmt.ytdlp,
    "--audio-quality",
    "0",
    "--no-playlist",
    "--no-warnings",
    "--write-info-json",
    "--concurrent-fragments",
    "4",
    "--max-filesize",
    "80M",
    "-o",
    path.join(dir, "out.%(ext)s")
  ];
  if (COOKIES_FILE) args.push("--cookies", COOKIES_FILE);
  args.push(target);
  return args;
}

async function convert(body) {
  const fmt = FORMATS[body.format];
  if (!fmt) throw Object.assign(new Error("Unsupported format"), { status: 400 });

  const dir = await mkdtemp(path.join(tmpdir(), "melka-convert-"));
  try {
    let output = null;

    if (body.source === "query") {
      const query = String(body.query || "").trim();
      if (!query) throw Object.assign(new Error("Missing query"), { status: 400 });
      const wantTitle = String(body.title || "").trim();
      const wantArtist = String(body.artist || "").trim();
      let target = `ytsearch1:${query}`;
      if (wantTitle) {
        const picked = await pickYouTubeTarget(query, wantTitle, wantArtist).catch(() => null);
        if (picked) target = picked;
      }
      await run("yt-dlp", ytdlpArgs(fmt, dir, target), STEP_TIMEOUT_MS);
      output = await findOutput(dir, fmt.ext);
    } else if (body.source === "url") {
      const url = String(body.url || "").trim();
      if (!url) throw Object.assign(new Error("Missing url"), { status: 400 });

      let host = "";
      try {
        host = new URL(url).hostname;
      } catch {
        throw Object.assign(new Error("Invalid url"), { status: 400 });
      }

      const isDirectAudio =
        host === "api.telegram.org" ||
        /\.(mp3|m4a|ogg|oga|wav|aac|flac)(\?|#|$)/i.test(url);

      if (isDirectAudio) {
        const input = path.join(dir, "input");
        await downloadToFile(url, input, STEP_TIMEOUT_MS);
        output = path.join(dir, `out.${fmt.ext}`);
        await run("ffmpeg", ["-y", "-i", input, ...fmt.ffmpeg, output], STEP_TIMEOUT_MS);
      } else {
        await run("yt-dlp", ytdlpArgs(fmt, dir, url), STEP_TIMEOUT_MS);
        output = await findOutput(dir, fmt.ext);
      }
    } else {
      throw Object.assign(new Error("Unknown source"), { status: 400 });
    }

    if (!output) throw new Error("Converter produced no output");
    const data = await readFile(output);
    if (data.length === 0) throw new Error("Converter produced an empty file");
    if (data.length > MAX_BYTES) {
      throw Object.assign(new Error("Converted file is too large"), { status: 413 });
    }
    const meta = await readInfo(dir);
    return { data, mime: fmt.mime, ...meta };
  } finally {
    await rm(dir, { recursive: true, force: true }).catch(() => {});
  }
}

function sendJson(res, status, payload) {
  res.writeHead(status, { "Content-Type": "application/json", "Cache-Control": "no-store" });
  res.end(JSON.stringify(payload));
}

const server = http.createServer(async (req, res) => {
  if (req.method === "GET" && req.url === "/health") {
    sendJson(res, 200, { ok: true });
    return;
  }

  if (req.method !== "POST" || !req.url?.startsWith("/convert")) {
    sendJson(res, 404, { error: "Not found" });
    return;
  }

  if (SECRET && req.headers["x-convert-key"] !== SECRET) {
    sendJson(res, 401, { error: "Unauthorized" });
    return;
  }

  let raw = "";
  try {
    for await (const chunk of req) {
      raw += chunk;
      if (raw.length > 1_000_000) throw new Error("Request body too large");
    }

    const body = JSON.parse(raw || "{}");
    const { data, mime, title, artist, duration } = await convert(body);

    res.writeHead(200, {
      "Content-Type": mime,
      "Content-Length": String(data.length),
      "Cache-Control": "no-store",
      "X-Title": encodeURIComponent(title || ""),
      "X-Artist": encodeURIComponent(artist || ""),
      "X-Duration": String(duration || 0)
    });
    res.end(data);
  } catch (err) {
    console.error("convert error:", err.message || String(err));
    sendJson(res, err.status || 500, { error: err.message || "Conversion failed" });
  }
});

server.listen(PORT, () => {
  console.log(`Melka converter listening on :${PORT}`);
});
