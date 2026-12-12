import http from "node:http";
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { createWriteStream } from "node:fs";
import { mkdtemp, mkdir, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";

const BUILD = "v20-fastmp3-2026-12-12";
const POT_URL = process.env.POT_URL || "http://127.0.0.1:4416";
const POT_ENTRY = process.env.POT_ENTRY || "/opt/bgutil/server/build/main.js";
const POT_LOG = process.env.POT_LOG || "/tmp/pot.log";
let YTDLP_VERSION = "";
let POT_CACHE = { at: 0, ok: false, version: "", error: "", installed: false };
const PORT = Number(process.env.PORT || 8080);
const SECRET = process.env.CONVERT_SECRET || "";
let COOKIES_FILE = process.env.COOKIES_FILE || "";
const COOKIES_B64 = process.env.COOKIES_B64 || "";
let COOKIES_MODE = COOKIES_FILE ? "file" : COOKIES_B64 ? "b64" : "none";
let cookiesReady = Promise.resolve();
const MAX_BYTES = Number(process.env.MAX_BYTES || 60 * 1024 * 1024);
const STEP_TIMEOUT_MS = Number(process.env.CONVERT_TIMEOUT_MS || 38000);
// Whole-request budget (search + download). The Worker gives up at 45s, so we
// must answer before that even when the first client is slow.
const CONVERT_BUDGET_MS = Number(process.env.CONVERT_BUDGET_MS || 40000);
// MP3 post-processing knobs. CBR (so LAME never runs the slow VBR search)
// plus LAME's fastest algorithmic quality is ~3x quicker than the old VBR-best
// default on Render's 0.1 CPU. 192k costs the same time as 128k here and keeps
// the music closer to the 129k AAC source.
const MP3_QUALITY = String(process.env.MP3_QUALITY || "192");
const MP3_COMPRESSION = String(process.env.MP3_COMPRESSION || "9");

// The SABR build of yt-dlp imports a large protobuf module tree on every Python
// start (13s cold / 3.6s warm even on a fast CPU). On Render's 0.1 CPU a fresh
// process can never finish inside the Worker's 45s budget, so we keep one
// Python process alive and give it one download at a time.
const BRIDGE_SCRIPT = process.env.BRIDGE_SCRIPT || "/app/bridge.py";
const BRIDGE_BOOT_TIMEOUT_MS = Number(process.env.BRIDGE_BOOT_TIMEOUT_MS || 300000);
const BRIDGE_MARK = "@@BRIDGE@@";

// Signed-in YouTube sessions are increasingly served SABR-only player
// responses (no progressive/DASH URLs at all, just storyboards). The stock
// yt-dlp release cannot download that; this build supports it. `formats=duplicate`
// exposes the SABR streams alongside the regular ones, and the web client is the
// one that can consume our PO token.
const SABR_EXTRACTOR_ARGS = "youtube:formats=duplicate;player_client=web;webpage_client=web";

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

function runCaptureAll(cmd, args, timeoutMs) {
  return new Promise(resolve => {
    const child = spawn(cmd, args, { stdio: ["ignore", "pipe", "pipe"] });
    let out = "";
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      resolve({ code: -1, out: `${out}\n[timed out after ${timeoutMs}ms]` });
    }, timeoutMs);
    const push = chunk => {
      out += chunk.toString();
      if (out.length > 200000) out = out.slice(-200000);
    };
    child.stdout.on("data", push);
    child.stderr.on("data", push);
    child.on("error", err => {
      clearTimeout(timer);
      resolve({ code: -1, out: `${out}\n${err.message || err}` });
    });
    child.on("close", code => {
      clearTimeout(timer);
      resolve({ code, out });
    });
  });
}

// --- Persistent yt-dlp worker ------------------------------------------------

const bridge = {
  proc: null,
  ready: false,
  starting: false,
  stopping: false,
  failures: 0,
  startedAt: 0,
  importMs: 0,
  version: "",
  sabr: false,
  protobug: false,
  potPlugin: false,
  error: "",
  lastOutput: "",
  seq: 0,
  pending: new Map()
};

function bridgeLog(line) {
  if (!line) return;
  bridge.lastOutput = `${bridge.lastOutput}\n${line}`.slice(-3000);
}

function rejectBridgePending(reason) {
  for (const [id, entry] of bridge.pending) {
    bridge.pending.delete(id);
    clearTimeout(entry.timer);
    entry.reject(Object.assign(new Error(reason), { status: 503 }));
  }
}

function startBridge() {
  if (bridge.proc || bridge.starting || bridge.stopping) return;
  bridge.starting = true;
  bridge.startedAt = Date.now();
  bridge.error = "";

  let child;
  try {
    child = spawn("python3", [BRIDGE_SCRIPT], { stdio: ["pipe", "pipe", "pipe"] });
  } catch (err) {
    bridge.starting = false;
    bridge.error = err?.message || String(err);
    console.error("yt-dlp bridge spawn failed:", bridge.error);
    return;
  }
  bridge.proc = child;

  let buffer = "";
  child.stdout.on("data", chunk => {
    buffer += chunk.toString();
    let nl;
    while ((nl = buffer.indexOf("\n")) >= 0) {
      const line = buffer.slice(0, nl).trim();
      buffer = buffer.slice(nl + 1);
      if (!line) continue;
      if (!line.startsWith(BRIDGE_MARK)) {
        bridgeLog(line);
        continue;
      }
      let msg;
      try {
        msg = JSON.parse(line.slice(BRIDGE_MARK.length));
      } catch {
        continue;
      }
      if (msg.id === "boot") {
        bridge.starting = false;
        bridge.ready = Boolean(msg.ok);
        bridge.importMs = Number(msg.ms || Date.now() - bridge.startedAt);
        bridge.version = String(msg.version || "");
        bridge.sabr = Boolean(msg.sabr);
        bridge.protobug = Boolean(msg.protobug);
        bridge.potPlugin = Boolean(msg.potPlugin);
        if (msg.pluginError) bridgeLog(`plugin error: ${msg.pluginError}`);
        if (!msg.ok) {
          bridge.error = String(msg.error || "yt-dlp worker failed to start");
          console.error(`yt-dlp bridge failed after ${bridge.importMs}ms: ${bridge.error}`);
        } else {
          bridge.failures = 0;
          console.log(`yt-dlp bridge ready in ${bridge.importMs}ms (${bridge.version})`);
        }
        continue;
      }
      const entry = bridge.pending.get(msg.id);
      if (!entry) continue;
      bridge.pending.delete(msg.id);
      clearTimeout(entry.timer);
      entry.resolve(msg);
    }
  });

  child.stderr.on("data", chunk => bridgeLog(chunk.toString()));
  child.stdin.on("error", () => {});
  child.on("error", err => {
    bridge.error = err?.message || String(err);
    bridgeLog(`spawn error: ${bridge.error}`);
  });
  child.on("exit", code => {
    const wasReady = bridge.ready;
    bridge.proc = null;
    bridge.starting = false;
    bridge.ready = false;
    rejectBridgePending(`yt-dlp worker exited (code ${code})`);
    bridgeLog(`worker exited with code ${code}`);
    if (wasReady) bridge.failures = 0;
    else bridge.failures = Math.min((bridge.failures || 0) + 1, 6);
    const delay = wasReady ? 3000 : Math.min(120000, 3000 * 2 ** bridge.failures);
    if (!bridge.stopping) setTimeout(startBridge, delay).unref?.();
  });

  const bootTimer = setTimeout(() => {
    if (bridge.starting) {
      bridge.error = `yt-dlp worker did not start within ${Math.round(BRIDGE_BOOT_TIMEOUT_MS / 1000)}s`;
      bridgeLog(bridge.error);
      try {
        child.kill("SIGKILL");
      } catch {}
    }
  }, BRIDGE_BOOT_TIMEOUT_MS);
  bootTimer.unref?.();
}

function waitForBridge(timeoutMs) {
  if (bridge.ready) return Promise.resolve();
  if (bridge.error) {
    return Promise.reject(Object.assign(new Error(`Converter not ready: ${bridge.error}`), { status: 503 }));
  }
  const deadline = Date.now() + timeoutMs;
  return new Promise((resolve, reject) => {
    const tick = () => {
      if (bridge.ready) return resolve();
      if (bridge.error) {
        return reject(Object.assign(new Error(`Converter not ready: ${bridge.error}`), { status: 503 }));
      }
      if (Date.now() >= deadline) {
        return reject(Object.assign(new Error("Converter is still warming up. Try again in ~30 seconds."), { status: 503 }));
      }
      setTimeout(tick, 500);
    };
    tick();
  });
}

async function bridgeRequest(payload, timeoutMs) {
  const started = Date.now();
  await waitForBridge(Math.max(2000, Math.min(timeoutMs - 5000, 60000)));
  const proc = bridge.proc;
  if (!proc || !bridge.ready) {
    throw Object.assign(new Error("Converter is not ready"), { status: 503 });
  }
  const left = Math.max(1000, timeoutMs - (Date.now() - started));
  const id = ++bridge.seq;
  return new Promise((resolve, reject) => {
    const entry = { resolve, reject, timer: null };
    entry.timer = setTimeout(() => {
      bridge.pending.delete(id);
      bridgeLog(`request ${id} timed out after ${left}ms`);
      try {
        proc.kill("SIGKILL");
      } catch {}
      reject(Object.assign(new Error("yt-dlp download timed out"), { status: 504 }));
    }, left);
    bridge.pending.set(id, entry);
    try {
      proc.stdin.write(`${JSON.stringify({ id, ...payload })}\n`);
    } catch (err) {
      bridge.pending.delete(id);
      clearTimeout(entry.timer);
      reject(Object.assign(new Error(err?.message || "worker write failed"), { status: 503 }));
    }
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

async function pickYouTubeTarget(query, wantTitle, wantArtist, timeoutMs = Math.min(STEP_TIMEOUT_MS, 10000)) {
  const res = await bridgeRequest(
    {
      op: "search",
      target: `ytsearch6:${query}`,
      cookiesFile: COOKIES_FILE || ""
    },
    timeoutMs
  );
  const entries = res.ok && Array.isArray(res.entries) ? res.entries : [];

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

function formatSelector(fmt, sabr) {
  const native = fmt.ext === "m4a";
  if (native) {
    return sabr
      ? "ba[protocol=sabr][ext=m4a]/ba[protocol=sabr]/ba[ext=m4a]/ba/b"
      : "ba[ext=m4a]/ba/b";
  }
  return sabr
    ? "bestaudio[protocol=sabr][ext=m4a]/bestaudio[protocol=sabr]/bestaudio/best"
    : "bestaudio/best";
}

function extractorArgsFor(client, sabr) {
  if (sabr) {
    return { youtube: { formats: ["duplicate"], player_client: ["web"], webpage_client: ["web"] } };
  }
  if (client) return { youtube: { player_client: [client] } };
  return null;
}

function mimeForExt(ext) {
  switch (String(ext).toLowerCase()) {
    case "m4a":
    case "mp4":
      return "audio/mp4";
    case "webm":
      return "audio/webm";
    case "opus":
    case "ogg":
    case "oga":
      return "audio/ogg";
    case "mp3":
      return "audio/mpeg";
    case "wav":
      return "audio/wav";
    case "aac":
      return "audio/aac";
    case "mka":
      return "audio/x-matroska";
    default:
      return "application/octet-stream";
  }
}

async function findAnyAudio(dir) {
  const files = await readdir(dir);
  const hit = files.find(f => {
    if (!f.startsWith("out.")) return false;
    if (/\.(info\.json|part|ytdl|temp|json)$/i.test(f)) return false;
    return /\.(m4a|mp4|webm|opus|ogg|oga|mp3|wav|aac|mka)$/i.test(f);
  });
  return hit ? path.join(dir, hit) : null;
}

// YouTube blocks datacenter IPs with "Sign in to confirm you're not a bot", and
// once a signed-in cookie jar is used the web player additionally demands a
// proof-of-origin (PO) token. The container runs the bgutil provider, so the
// web-based clients below are tried first (they can consume PO tokens); the
// app clients remain as fallbacks.
const YT_CLIENTS = [
  "web",
  "mweb",
  "tv",
  "web_music",
  "web_safari",
  "web_embedded",
  "tv_simply",
  "android_vr",
  "ios",
  "android",
  "tv_embedded",
  "web_creator",
  "android_music"
];

async function downloadYouTube(
  fmt,
  baseDir,
  target,
  startedAt = Date.now(),
  budgetMs = CONVERT_BUDGET_MS,
  stepTimeoutMs = STEP_TIMEOUT_MS
) {
  const started = startedAt;
  const native = fmt.ext === "m4a";
  let lastErr = null;
  let sawBotCheck = false;
  const failures = [];

  // With a signed-in jar, `web` (first in YT_CLIENTS) is the client that can
  // consume PO tokens; the implicit default set is only used anonymously.
  // SABR (when YouTube only offers it) is attempted first, because it is the
  // only way to get audio from such a session.
  const attempts = [];
  if (COOKIES_FILE) attempts.push({ client: "sabr", sabr: true });
  const base = COOKIES_FILE ? [...YT_CLIENTS] : ["", ...YT_CLIENTS];
  for (const client of base) attempts.push({ client, sabr: false });

  for (let i = 0; i < attempts.length; i++) {
    const remaining = budgetMs - (Date.now() - started);
    if (remaining < 5000) break;

    const { client, sabr } = attempts[i];
    const label = sabr ? "sabr" : client || "default";
    const dir = path.join(baseDir, `yt-${i}-${label}`);
    await mkdir(dir, { recursive: true });

    try {
      const res = await bridgeRequest(
        {
          op: "download",
          target,
          dir,
          format: formatSelector(fmt, sabr),
          sabr,
          client: sabr ? "" : client,
          extractorArgs: extractorArgsFor(sabr ? "" : client, sabr),
          audioFormat: native ? "" : fmt.ytdlp,
          audioQuality: MP3_QUALITY,
          mp3Compression: MP3_COMPRESSION,
          cookiesFile: COOKIES_FILE || ""
        },
        Math.min(stepTimeoutMs, remaining)
      );

      if (!res.ok) {
        const msg = String(res.error || "no file").replace(/\s+/g, " ").slice(0, 140);
        // A failed ffmpeg pass will fail the same way for every client, and the
        // audio has already been downloaded, so don't burn the budget retrying.
        if (/^transcode failed/i.test(msg)) throw Object.assign(new Error(msg), { status: 502 });
        failures.push(`${label}: ${msg}`);
        lastErr = new Error(msg);
        if (/confirm you.{0,3}re not a bot|sign in to confirm/i.test(msg)) sawBotCheck = true;
        continue;
      }

      const out = native
        ? res.file || (await findAnyAudio(dir))
        : res.file || (await findOutput(dir, fmt.ext));
      if (out) {
        return { output: out, dir, client: label, ext: res.ext || path.extname(out).slice(1) };
      }
      failures.push(`${label}: no file`);
    } catch (err) {
      lastErr = err;
      const msg = String(err?.message || "").replace(/^yt-dlp exited with 1:\s*/i, "").replace(/\s+/g, " ").slice(0, 90);
      failures.push(`${label}: ${msg}`);
      if (/confirm you.{0,3}re not a bot|sign in to confirm/i.test(msg)) {
        sawBotCheck = true;
      }
    }
  }

  const message = String(lastErr?.message || "");
  const detail = failures.slice(0, 4).join(" | ");
  if (sawBotCheck || /not a bot|sign in to confirm/i.test(message)) {
    throw Object.assign(
      new Error(
        COOKIES_FILE
          ? "YouTube rejected the saved cookies (expired?). Export fresh cookies and update COOKIES_B64 / cookies.txt."
          : "YouTube requires a signed-in session from this server. Add COOKIES_B64 (or a cookies.txt secret file) in Render — see converter/README.md."
      ),
      { status: 502 }
    );
  }
  throw Object.assign(
    new Error(`YouTube download failed. ${detail}`.slice(0, 500)),
    { status: 502 }
  );
}

async function convert(body, budgetMs = CONVERT_BUDGET_MS, stepTimeoutMs = STEP_TIMEOUT_MS) {
  const fmt = FORMATS[body.format];
  if (!fmt) throw Object.assign(new Error("Unsupported format"), { status: 400 });

  const started = Date.now();
  const dir = await mkdtemp(path.join(tmpdir(), "melka-convert-"));
  try {
    let output = null;
    let metaDir = dir;
    let usedClient = "";
    let outExt = fmt.ext;

    if (body.source === "query") {
      const query = String(body.query || "").trim();
      if (!query) throw Object.assign(new Error("Missing query"), { status: 400 });
      const wantTitle = String(body.title || "").trim();
      const wantArtist = String(body.artist || "").trim();
      let target = `ytsearch1:${query}`;
      if (wantTitle) {
        const picked = await pickYouTubeTarget(
          query,
          wantTitle,
          wantArtist,
          Math.min(stepTimeoutMs, 30000)
        ).catch(() => null);
        if (picked) target = picked;
      }
      const result = await downloadYouTube(fmt, dir, target, started, budgetMs, stepTimeoutMs);
      output = result.output;
      metaDir = result.dir;
      usedClient = result.client;
      outExt = result.ext || fmt.ext;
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
        await downloadToFile(url, input, Math.min(stepTimeoutMs, 180000));
        output = path.join(dir, `out.${fmt.ext}`);
        await run("ffmpeg", ["-y", "-i", input, ...fmt.ffmpeg, output], stepTimeoutMs);
      } else {
        const result = await downloadYouTube(fmt, dir, url, started, budgetMs, stepTimeoutMs);
        output = result.output;
        metaDir = result.dir;
        usedClient = result.client;
        outExt = result.ext || fmt.ext;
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
    const meta = await readInfo(metaDir);
    return { data, mime: mimeForExt(outExt), ext: outExt, ...meta, client: usedClient };
  } finally {
    await rm(dir, { recursive: true, force: true }).catch(() => {});
  }
}

// ---------------------------------------------------------------------------
// Async delivery
//
// Cloudflare Workers cancel background work 30s after the webhook response, so
// proxying a 9 MB YouTube download through the bot can never be reliable on
// Render's free CPU. Instead the bot hands the job to us and we post the audio
// to Telegram ourselves, with no client-side deadline.
// ---------------------------------------------------------------------------

const TELEGRAM_TOKEN = process.env.TELEGRAM_TOKEN || "";
const JOB_BUDGET_MS = Number(process.env.JOB_BUDGET_MS || 900000);
const JOB_STEP_TIMEOUT_MS = Number(process.env.JOB_TIMEOUT_MS || 480000);
const TG_FILE_TTL_MS = 12 * 60 * 60 * 1000;

let jobSeq = 0;
const jobQueue = [];
const jobs = new Map();
const tgFileCache = new Map();
let jobRunning = false;
let lastJob = null;

function escapeHtml(text) {
  return String(text || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");
}

function safeFileName(text, fallback = "audio") {
  const base = String(text || "")
    .replace(/\.[a-z0-9]{2,5}$/i, "")
    .replace(/[^\p{L}\p{N} _.-]+/gu, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 80);
  return base || fallback;
}

function tgCacheKey(body) {
  const seed = `${body.format}|${body.title || ""}|${body.artist || ""}|${body.query || ""}|${body.url || ""}`;
  return seed.toLowerCase().slice(0, 300);
}

function tgCacheGet(key) {
  const hit = tgFileCache.get(key);
  if (!hit) return "";
  if (Date.now() - hit.at > TG_FILE_TTL_MS) {
    tgFileCache.delete(key);
    return "";
  }
  return hit.fileId;
}

async function telegramFetch(method, payload, timeoutMs = 180000) {
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), timeoutMs);
  try {
    const res = await fetch(`https://api.telegram.org/bot${TELEGRAM_TOKEN}/${method}`, {
      method: "POST",
      body: payload,
      signal: ctl.signal
    });
    const text = await res.text();
    let json = null;
    try {
      json = JSON.parse(text);
    } catch {}
    return { ok: res.ok && json?.ok !== false, status: res.status, json, text: text.slice(0, 400) };
  } finally {
    clearTimeout(timer);
  }
}

async function deliverTelegram(job, data, ext, mime, meta) {
  const title = String(job.body.title || meta.title || "Audio").trim();
  const artist = String(job.body.artist || meta.artist || "").trim();
  const duration = Number(job.body.duration || meta.duration || 0) || 0;
  const caption =
    job.caption ||
    `🎧 <b>${escapeHtml(title)}</b>${artist ? ` — ${escapeHtml(artist)}` : ""}\n✅ <i>Full Song</i>`;

  const fileId = tgCacheGet(tgCacheKey(job.body));
  if (fileId) {
    const payload = {
      chat_id: job.chatId,
      audio: fileId,
      caption,
      parse_mode: "HTML"
    };
    if (job.replyTo) payload.reply_to_message_id = job.replyTo;
    const r = await telegramFetch("sendAudio", JSON.stringify(payload), 30000);
    if (r.ok) return r.json?.result?.audio?.file_id || fileId;
  }

  const form = new FormData();
  form.append("chat_id", String(job.chatId));
  if (job.replyTo) form.append("reply_to_message_id", String(job.replyTo));
  form.append("caption", caption);
  form.append("parse_mode", "HTML");
  if (title) form.append("title", title);
  if (artist) form.append("performer", artist);
  if (duration) form.append("duration", String(Math.round(duration)));
  form.append("audio", new Blob([data], { type: mime || "audio/mp4" }), `${safeFileName(title)}.${ext}`);

  const r = await telegramFetch("sendAudio", form, 240000);
  if (!r.ok) {
    const detail = r.json?.description || r.text || `HTTP ${r.status}`;
    throw new Error(`Telegram rejected the audio: ${detail}`);
  }
  return r.json?.result?.audio?.file_id || r.json?.result?.document?.file_id || "";
}

async function sendJobMessage(job, text) {
  if (!TELEGRAM_TOKEN) return;
  const payload = { chat_id: job.chatId, text, parse_mode: "HTML" };
  if (job.replyTo) payload.reply_to_message_id = job.replyTo;
  await telegramFetch("sendMessage", JSON.stringify(payload), 20000).catch(() => {});
}

async function runJob(job) {
  try {
    await cookiesReady;
    if (!tgCacheGet(tgCacheKey(job.body))) {
      await sendJobMessage(
        job,
        `🎧 <b>Preparing your song…</b>\n<i>MP3 is encoded on a small CPU, so this can take a few minutes. I'll post the audio here as soon as it's ready.</i>`
      );
    }
    const out = await convert(job.body, JOB_BUDGET_MS, JOB_STEP_TIMEOUT_MS);
    job.ext = out.ext;
    job.bytes = out.data.length;
    job.client = out.client || "";
    const fileId = await deliverTelegram(job, out.data, out.ext, out.mime, out);
    if (fileId) tgFileCache.set(tgCacheKey(job.body), { fileId, at: Date.now() });
    job.status = "done";
  } catch (err) {
    job.status = "error";
    job.error = String(err?.message || err).slice(0, 400);
    console.error(`[job ${job.id}] ${job.error}`);
    await sendJobMessage(
      job,
      `⚠️ <b>Song download failed</b>\n<code>${escapeHtml(job.error)}</code>`
    );
  } finally {
    job.ms = Date.now() - (job.startedAt || job.createdAt);
  }
}

async function pumpJobs() {
  if (jobRunning) return;
  jobRunning = true;
  try {
    while (jobQueue.length) {
      const job = jobQueue.shift();
      job.status = "running";
      job.startedAt = Date.now();
      await runJob(job);
      lastJob = job;
    }
  } finally {
    jobRunning = false;
  }
}

function enqueueJob(job) {
  if (jobQueue.length > 12) {
    throw Object.assign(new Error("Converter is busy, try again in a minute"), { status: 429 });
  }
  jobQueue.push(job);
  jobs.set(job.id, job);
  if (jobs.size > 40) {
    const oldest = jobs.keys().next().value;
    jobs.delete(oldest);
  }
  pumpJobs().catch(() => {});
  return job;
}

async function cookieNames() {
  if (!COOKIES_FILE) return [];
  try {
    const text = await readFile(COOKIES_FILE, "utf8");
    const names = [];
    for (const line of text.split(/\r?\n/)) {
      if (!line || (line.startsWith("#") && !line.startsWith("#HttpOnly_"))) continue;
      const parts = line.split("\t");
      if (parts.length >= 6) names.push(parts[5]);
    }
    return [...new Set(names)].slice(0, 40);
  } catch {
    return [];
  }
}

async function potStatus() {
  const ttl = POT_CACHE.ok ? 30000 : 4000;
  if (POT_CACHE.at && Date.now() - POT_CACHE.at < ttl) return POT_CACHE;
  const installed = existsSync(POT_ENTRY);
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), 2500);
  try {
    const res = await fetch(`${POT_URL}/ping`, { signal: ctl.signal });
    const body = await res.json();
    const version = String(body?.version || "");
    POT_CACHE = {
      at: Date.now(),
      ok: Boolean(version),
      version,
      error: version ? "" : `ping returned no version: ${JSON.stringify(body).slice(0, 80)}`,
      installed
    };
  } catch (e) {
    const reason = e?.cause?.code || e?.cause?.message || e?.name || e?.message || String(e);
    POT_CACHE = { at: Date.now(), ok: false, version: "", error: String(reason).slice(0, 120), installed };
  } finally {
    clearTimeout(timer);
  }
  return POT_CACHE;
}

async function potLogTail() {
  try {
    const text = await readFile(POT_LOG, "utf8");
    return text.trim().split(/\r?\n/).slice(-8).join("\n").slice(-700);
  } catch {
    return "";
  }
}

async function ytdlpVersion() {
  if (YTDLP_VERSION) return YTDLP_VERSION;
  try {
    YTDLP_VERSION = String(await runCapture("yt-dlp", ["--version"], 20000)).trim();
  } catch {
    YTDLP_VERSION = "";
  }
  return YTDLP_VERSION;
}

let POT_PLUGIN = null;
async function potPluginInstalled() {
  if (POT_PLUGIN !== null) return POT_PLUGIN;
  try {
    const out = await runCapture(
      "python3",
      [
        "-c",
        "import importlib.util as u;print(int(u.find_spec('yt_dlp_plugins.extractor.getpot_bgutil_http') is not None))"
      ],
      20000
    );
    POT_PLUGIN = String(out).trim() === "1";
  } catch {
    POT_PLUGIN = false;
  }
  return POT_PLUGIN;
}

let SABR_BUILD = null;
async function sabrInstalled() {
  if (SABR_BUILD !== null) return SABR_BUILD;
  try {
    const out = await runCapture(
      "python3",
      [
        "-c",
        "import importlib.util as u;print(int(u.find_spec('yt_dlp.downloader.sabr') is not None), int(u.find_spec('protobug') is not None))"
      ],
      20000
    );
    const [downloader, protobug] = String(out).trim().split(/\s+/);
    SABR_BUILD = { downloader: downloader === "1", protobug: protobug === "1" };
  } catch {
    SABR_BUILD = { downloader: false, protobug: false };
  }
  return SABR_BUILD;
}

function sendJson(res, status, payload) {
  res.writeHead(status, { "Content-Type": "application/json", "Cache-Control": "no-store" });
  res.end(JSON.stringify(payload));
}

async function handleRequest(req, res) {
  if (req.method === "GET" && req.url === "/health") {
    // Respond immediately from cache. Render's deploy health check must never
    // wait on a subprocess, the token provider, or the cookie file: a slow
    // first response makes the whole deploy time out even though the app is up.
    const pot = POT_CACHE;
    sendJson(res, 200, {
      ok: true,
      build: BUILD,
      cookies: Boolean(COOKIES_FILE),
      cookiesMode: COOKIES_MODE,
      pot: pot.ok,
      potVersion: pot.version,
      potInstalled: existsSync(POT_ENTRY),
      potPlugin: bridge.potPlugin || POT_PLUGIN === true,
      sabr: bridge.sabr,
      protobug: bridge.protobug,
      bridge: bridge.ready ? "ready" : bridge.starting ? "starting" : bridge.error ? "error" : "down",
      bridgeVersion: bridge.version,
      bridgeImportMs: bridge.importMs,
      bridgeError: bridge.error || undefined,
      bridgeLog: bridge.ready ? undefined : bridge.lastOutput.slice(-600) || undefined,
      potError: pot.ok ? undefined : pot.error,
      ytdlp: bridge.version || YTDLP_VERSION,
      deliver: TELEGRAM_TOKEN ? "ready" : "missing",
      mp3: { quality: MP3_QUALITY, compression: MP3_COMPRESSION },
      budgets: { convert: CONVERT_BUDGET_MS, job: JOB_BUDGET_MS, step: JOB_STEP_TIMEOUT_MS },
      jobs: jobQueue.length + (jobRunning ? 1 : 0),
      lastJob: lastJob
        ? {
            id: lastJob.id,
            status: lastJob.status,
            ms: lastJob.ms,
            ext: lastJob.ext || undefined,
            bytes: lastJob.bytes,
            client: lastJob.client || undefined,
            error: lastJob.error || undefined
          }
        : undefined,
      clients: YT_CLIENTS
    });
    // Only the cheap token-provider ping runs in the background. Do not spawn
    // extra Python here: it would compete with the worker's slow first import.
    potStatus().catch(() => {});
    return;
  }

  if (req.method === "GET" && req.url?.startsWith("/probe")) {
    if (SECRET && req.headers["x-convert-key"] !== SECRET) {
      sendJson(res, 401, { error: "Unauthorized" });
      return;
    }
    const timed = async (label, cmd, args, timeoutMs = 60000) => {
      const t0 = Date.now();
      const r = await runCaptureAll(cmd, args, timeoutMs);
      return { label, ms: Date.now() - t0, code: r.code, out: r.out.slice(-4000) };
    };
    const runs = await Promise.all([
      timed("python import yt_dlp", "python3", ["-c", "import yt_dlp; print(yt_dlp.version.__version__)"]),
      timed("python import youtube", "python3", ["-c", "import yt_dlp.extractor.youtube; print('youtube ok')"]),
      timed("yt-dlp --version", "yt-dlp", ["--version"]),
      timed("yt-dlp --version --no-plugin-dirs", "yt-dlp", ["--version", "--no-plugin-dirs"]),
      timed("which", "sh", ["-c", "which yt-dlp; head -1 $(which yt-dlp); python3 --version"], 15000),
      timed("pycache", "python3", [
        "-c",
        "import yt_dlp,os; p=os.path.dirname(yt_dlp.__file__); print(p); print(os.path.isdir(os.path.join(p,'__pycache__'))); print(len(os.listdir(os.path.join(p,'__pycache__'))) if os.path.isdir(os.path.join(p,'__pycache__')) else 0)"
      ])
    ]);
    sendJson(res, 200, { build: BUILD, potLog: await potLogTail(), runs });
    return;
  }

  if (req.method === "GET" && req.url?.startsWith("/bridge")) {
    if (SECRET && req.headers["x-convert-key"] !== SECRET) {
      sendJson(res, 401, { error: "Unauthorized" });
      return;
    }
    const u = new URL(req.url, "http://localhost");
    const target = u.searchParams.get("url") || "https://www.youtube.com/watch?v=Ax4IuZjL2F8";
    const sabr = u.searchParams.get("sabr") === "1";
    const client = u.searchParams.get("client") || "";
    const cookiesFile = u.searchParams.get("nocookies") === "1" ? "" : COOKIES_FILE || "";
    const op = u.searchParams.get("op") || (u.searchParams.get("probe") === "1" ? "probe" : "");
    let probe = null;
    let download = null;
    if (op === "probe" || op === "download") {
      const t0 = Date.now();
      let dir = null;
      try {
        const payload = {
          op,
          target,
          extractorArgs: extractorArgsFor(client, sabr),
          cookiesFile
        };
        if (op === "download") {
          dir = await mkdtemp(path.join(tmpdir(), "melka-debug-"));
          const fmt = FORMATS[u.searchParams.get("format") || "m4a"] || FORMATS.m4a;
          Object.assign(payload, {
            dir,
            format: formatSelector(fmt, sabr),
            audioFormat: fmt.ext === "m4a" ? "" : fmt.ytdlp,
            audioQuality: MP3_QUALITY,
            mp3Compression: MP3_COMPRESSION,
            client: sabr ? "" : client
          });
        }
        let res = await bridgeRequest(payload, Number(u.searchParams.get("timeout") || 300000));
        if (op === "download" && res?.file) {
          const st = await stat(res.file).catch(() => null);
          res = { ...res, bytes: st ? st.size : 0 };
        }
        if (op === "probe") probe = res;
        else download = res;
      } catch (err) {
        const info = { ok: false, error: err?.message || String(err) };
        if (op === "probe") probe = info;
        else download = info;
      } finally {
        if (dir) await rm(dir, { recursive: true, force: true }).catch(() => {});
        const ms = Date.now() - t0;
        if (op === "probe" && probe) probe.ms = ms;
        if (op === "download" && download) download.ms = ms;
      }
    }
    sendJson(res, 200, {
      build: BUILD,
      ready: bridge.ready,
      starting: bridge.starting,
      version: bridge.version,
      importMs: bridge.importMs,
      sabr: bridge.sabr,
      protobug: bridge.protobug,
      potPlugin: bridge.potPlugin,
      error: bridge.error || undefined,
      log: bridge.lastOutput.slice(-3500),
      probe,
      download
    });
    return;
  }

  if (req.method === "GET" && req.url?.startsWith("/diag")) {
    if (SECRET && req.headers["x-convert-key"] !== SECRET) {
      sendJson(res, 401, { error: "Unauthorized" });
      return;
    }
    const u = new URL(req.url, "http://localhost");
    const target = u.searchParams.get("url") || "https://www.youtube.com/watch?v=Ax4IuZjL2F8";
    const only = (u.searchParams.get("clients") || "").split(",").map(s => s.trim()).filter(Boolean);
    const verbose = u.searchParams.get("verbose") === "1";
    const noCookies = u.searchParams.get("nocookies") === "1";
    const formatsMode = u.searchParams.get("formats") === "1";
    const sabrMode = u.searchParams.get("sabr") === "1";
    const list = only.length ? only : ["", ...YT_CLIENTS];
    const started = Date.now();
    const results = [];
    for (const client of list) {
      if (Date.now() - started > 88000) {
        results.push({ client: client || "default", ok: false, err: "skipped (time budget)" });
        continue;
      }
      const args = [
        "-f",
        "ba[ext=m4a]/ba/b",
        "--skip-download",
        "--no-warnings",
        "--no-playlist",
        "--print",
        "%(format_id)s|%(ext)s|%(abr)s",
        target
      ];
      if (COOKIES_FILE && !noCookies) args.push("--cookies", COOKIES_FILE);
      if (sabrMode) args.push("--extractor-args", SABR_EXTRACTOR_ARGS);
      else if (client) args.push("--extractor-args", `youtube:player_client=${client}`);
      const t0 = Date.now();
      if (formatsMode) {
        const r = await runCaptureAll(
          "yt-dlp",
          [
            "-F",
            "--no-warnings",
            "--no-playlist",
            target,
            ...(COOKIES_FILE && !noCookies ? ["--cookies", COOKIES_FILE] : []),
            ...(sabrMode
              ? ["--extractor-args", SABR_EXTRACTOR_ARGS]
              : client
                ? ["--extractor-args", `youtube:player_client=${client}`]
                : [])
          ],
          25000
        );
        const table = r.out
          .split(/\r?\n/)
          .filter(l => l.trim())
          .slice(-45)
          .join("\n")
          .slice(-2600);
        results.push({ client: client || "default", ok: r.code === 0, ms: Date.now() - t0, table });
        continue;
      }
      if (verbose) {
        const r = await runCaptureAll("yt-dlp", [...args, "-v"], 25000);
        const log = r.out
          .split(/\r?\n/)
          .filter(l => /\[pot|po_token|po token|player.?client|sign in|reload|nsig|player response|extracting url|bgutil/i.test(l))
          .slice(-20)
          .join("\n")
          .slice(-2000);
        results.push({ client: client || "default", ok: r.code === 0, ms: Date.now() - t0, log });
        continue;
      }
      try {
        const out = await runCapture("yt-dlp", args, 20000);
        results.push({ client: client || "default", ok: true, ms: Date.now() - t0, format: String(out).trim().slice(0, 60) });
      } catch (err) {
        const msg = String(err?.message || "")
          .replace(/^yt-dlp exited with 1:\s*/i, "")
          .replace(/\s+/g, " ")
          .slice(0, 140);
        results.push({ client: client || "default", ok: false, ms: Date.now() - t0, err: msg });
      }
    }
    const pot = await potStatus();
    sendJson(res, 200, {
      build: BUILD,
      cookiesMode: COOKIES_MODE,
      pot: pot.ok,
      potVersion: pot.version,
      ytdlp: await ytdlpVersion(),
      cookieNames: await cookieNames(),
      target,
      results
    });
    return;
  }

  if (req.method === "GET" && req.url?.startsWith("/job/")) {
    if (SECRET && req.headers["x-convert-key"] !== SECRET) {
      sendJson(res, 401, { error: "Unauthorized" });
      return;
    }
    const id = req.url.slice("/job/".length).split("?")[0];
    const job = jobs.get(id);
    if (!job) {
      sendJson(res, 404, { error: "Unknown job" });
      return;
    }
    sendJson(res, 200, {
      id: job.id,
      status: job.status,
      error: job.error || undefined,
      ageMs: Date.now() - job.createdAt,
      ms: job.ms,
      ext: job.ext || undefined,
      bytes: job.bytes,
      client: job.client || undefined,
      queued: jobQueue.length,
      running: jobRunning
    });
    return;
  }

  if (req.method === "POST" && req.url?.startsWith("/deliver")) {
    if (SECRET && req.headers["x-convert-key"] !== SECRET) {
      sendJson(res, 401, { error: "Unauthorized" });
      return;
    }
    if (!TELEGRAM_TOKEN) {
      sendJson(res, 501, { error: "Converter has no TELEGRAM_TOKEN configured" });
      return;
    }
    let raw = "";
    try {
      for await (const chunk of req) {
        raw += chunk;
        if (raw.length > 1_000_000) throw new Error("Request body too large");
      }
      const body = JSON.parse(raw || "{}");
      if (!body.chatId) throw Object.assign(new Error("Missing chatId"), { status: 400 });
      if (!FORMATS[body.format]) throw Object.assign(new Error("Unsupported format"), { status: 400 });
      if (body.source !== "query" && body.source !== "url") {
        throw Object.assign(new Error("Unknown source"), { status: 400 });
      }
      const job = {
        id: `j${++jobSeq}`,
        chatId: String(body.chatId),
        replyTo: body.replyTo ? Number(body.replyTo) : 0,
        caption: typeof body.caption === "string" ? body.caption.slice(0, 1000) : "",
        body,
        status: "queued",
        createdAt: Date.now()
      };
      enqueueJob(job);
      sendJson(res, 202, { ok: true, id: job.id, queued: jobQueue.length });
    } catch (err) {
      sendJson(res, err.status || 500, { error: err.message || "Delivery failed" });
    }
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
    await cookiesReady;
    const { data, mime, ext, title, artist, duration, client } = await convert(body);

    res.writeHead(200, {
      "Content-Type": mime,
      "Content-Length": String(data.length),
      "Cache-Control": "no-store",
      "X-Title": encodeURIComponent(title || ""),
      "X-Artist": encodeURIComponent(artist || ""),
      "X-Duration": String(duration || 0),
      "X-Ext": encodeURIComponent(ext || ""),
      "X-YT-Client": encodeURIComponent(client || "")
    });
    res.end(data);
  } catch (err) {
    console.error("convert error:", err.message || String(err));
    sendJson(res, err.status || 500, { error: err.message || "Conversion failed" });
  }
}

const requestListener = (req, res) => {
  Promise.resolve(handleRequest(req, res)).catch(err => {
    console.error("request error:", err?.message || String(err));
    if (!res.headersSent) sendJson(res, 500, { error: "Internal server error" });
    else res.end();
  });
};

function startServer(port) {
  const s = http.createServer(requestListener);
  s.on("error", err => {
    console.error(`Server error on port ${port}:`, err.message || String(err));
  });
  s.listen(port, "0.0.0.0", () => {
    console.log(`Melka converter ${BUILD} listening on :${port}`);
  });
  return s;
}

async function initCookies() {
  if (!COOKIES_FILE && !COOKIES_B64) return;
  try {
    let text = "";
    if (COOKIES_FILE) {
      text = await readFile(COOKIES_FILE, "utf8").catch(() => "");
    }
    if (!text && COOKIES_B64) {
      const raw = COOKIES_B64.trim();
      text = raw.startsWith("# Netscape") || raw.includes("\tyoutube.com\t")
        ? raw
        : Buffer.from(raw, "base64").toString("utf8");
    }
    if (!text || !text.includes("youtube.com")) {
      console.warn("Cookies were configured but do not look like a YouTube cookies.txt");
      return;
    }
    // Render mount secret files read-only, and yt-dlp writes the cookie jar
    // back when it closes. Keep a writable copy instead of using the mount.
    const file = path.join(tmpdir(), `yt-cookies-${process.pid}.txt`);
    await writeFile(file, text, { mode: 0o600 });
    COOKIES_FILE = file;
    COOKIES_MODE = "writable-copy";
    console.log("Cookies ready (writable copy)");
  } catch (err) {
    console.error("Failed to prepare cookies:", err.message || String(err));
  }
}

// Start listening before touching the secret file: a slow or unavailable
// mount must not delay the deploy health check. Conversions await this
// promise, so they still get the writable cookie copy.
// Kick off the slow yt-dlp import immediately; the first conversion can wait
// for it, and Render's health check already answers from cache.
startBridge();
cookiesReady = initCookies().catch(err => {
  console.error("Failed to prepare cookies:", err?.message || String(err));
});

startServer(PORT);
// Render checks the service on its assigned internal port. If PORT was not
// injected for any reason, make sure 10000 is also open.
if (PORT !== 10000) startServer(10000);
