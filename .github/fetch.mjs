// Nahan downloader job (runs on GitHub Actions). Your device can be off: everything happens here.
// get:  downloads a direct file link with many connections at once (aria2), or a stream (.m3u8) with ffmpeg,
//       locks it here (the same lock as a Nahan request link) and uploads it into Nahan.
// live: records a live stream until it ends or you press Stop in Nahan, then uploads it.
import { spawn, execSync } from "node:child_process";
import { readdirSync, statSync, mkdirSync, openSync, readSync, closeSync, existsSync, writeFileSync, renameSync } from "node:fs";
import { join } from "node:path";

const { JOB, JT, URL: LINK, MODE, SITE, RID } = process.env;
const OPTS = (() => { try { return JSON.parse(process.env.OPTS || "{}"); } catch (e) { return {}; } })();
console.log("::add-mask::" + JT);
const enc = new TextEncoder();
const CHUNK = 19 * 1024 * 1024, PAR = 4;
const b64 = (u8) => Buffer.from(u8).toString("base64");
const unb64 = (s) => new Uint8Array(Buffer.from(s, "base64"));
const UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36";
let stopAsked = false, lastSend = 0, cur = null, last = {};

async function report(state, force) {
  last = Object.assign({ name: NAME }, state);
  const now = Date.now(); if (!force && now - lastSend < 2500) return; lastSend = now;
  try {
    const r = await fetch(SITE + "/api/dl/job/" + JOB, { method: "POST", headers: { "content-type": "application/json", "x-job-token": JT }, body: JSON.stringify(last) });
    const j = await r.json().catch(() => ({})); if (j.stop && !stopAsked) { stopAsked = true; console.log("stop asked"); if (cur && !cur.killed) cur.kill(MODE === "live" ? "SIGINT" : "SIGTERM"); }
  } catch (e) { console.log("report failed:", e.message); }
}
// keep asking about Stop even while a long step prints nothing
setInterval(() => { if (Date.now() - lastSend > 5000) report(last, true); }, 5000).unref();

function sh(cmd, args, onLine) {
  return new Promise((res) => {
    const p = spawn(cmd, args, { stdio: ["pipe", "pipe", "pipe"] }); cur = p;
    let err = "";
    const feed = (buf, isErr) => { const t = buf.toString(); if (isErr) err = (err + t).slice(-4000); t.split(/\r|\n/).forEach((l) => l.trim() && onLine && onLine(l.trim())); };
    p.stdout.on("data", (d) => feed(d, false)); p.stderr.on("data", (d) => feed(d, true));
    p.on("close", (code) => { cur = null; res({ code, err }); });
    p.on("error", (e) => { cur = null; res({ code: -1, err: e.message }); });
  });
}
const clean = (n) => String(n || "").replace(/[\\/:*?"<>|\x00-\x1f]+/g, " ").replace(/\s+/g, " ").trim().slice(0, 180);
const NAME = clean(OPTS.name) || clean(decodeURIComponent((() => { try { return new URL(LINK).pathname.split("/").pop(); } catch (e) { return ""; } })())) || "download";
const units = { B: 1, KiB: 1024, MiB: 1048576, GiB: 1073741824, TiB: 1099511627776 };
const num = (v, u) => Math.round(parseFloat(v) * (units[u] || 1));
const ERR = (t) => {
  t = String(t || "");
  if (/status=403|403 Forbidden|status=401/i.test(t)) return "The site refused GitHub (403). The link may be tied to your own device or sign-in.";
  if (/status=404|404 Not Found/i.test(t)) return "The site says the file isn't there (404). The link may have expired.";
  if (/status=429/i.test(t)) return "The site is limiting downloads right now (429). Try again later.";
  return t.split("\n").filter((l) => /error|failed|Exception/i.test(l)).slice(-1)[0] || t.slice(-300) || "Download failed";
};

async function getFile(dir) {
  // aria2 splits the file into parts and downloads up to 16 at once; if the site doesn't allow that, one connection
  if (!existsSync("/usr/bin/aria2c")) { try { execSync("sudo apt-get install -y -qq aria2 >/dev/null 2>&1 || (sudo apt-get update -qq >/dev/null && sudo apt-get install -y -qq aria2 >/dev/null)", { stdio: "inherit", timeout: 180000, shell: "/bin/bash" }); } catch (e) { console.log("aria2 install failed"); } }
  const hdr = ["--header=User-Agent: " + UA]; if (OPTS.ref) hdr.push("--header=Referer: " + OPTS.ref);
  let got = 0, total = Number(OPTS.size) || 0, speed = 0, conns = 0;
  const startAt = Date.now();
  const tick = setInterval(() => report({ phase: "downloading", got, total, speed, conns, secs: Math.round((Date.now() - startAt) / 1000) }), 2500);
  const onLine = (l) => {
    const m = /\[#\w+ ([\d.]+)(\w+)\/([\d.]+)(\w+)\(\d+%\)(?: CN:(\d+))?(?: DL:([\d.]+)(\w+))?/.exec(l);
    if (m) { got = num(m[1], m[2]); total = num(m[3], m[4]) || total; conns = Number(m[5]) || conns; speed = m[6] ? num(m[6], m[7]) : speed; } else if (!/^\*\*\*|^FILE:|^-+$|Download Results|gid|^Status Legend|^\(OK\)/.test(l)) console.log(l);
  };
  await report({ phase: "downloading", got: 0, total }, true);
  let r = { code: 1, err: "aria2 missing" };
  for (const parts of [16, 4, 1]) {
    if (!existsSync("/usr/bin/aria2c") || stopAsked) break;
    r = await sh("aria2c", ["-x", String(parts), "-s", String(parts), "-k", "2M", "--file-allocation=none", "--summary-interval=1", "--console-log-level=warn", "--show-console-readout=true",
      "--max-tries=8", "--retry-wait=3", "--timeout=30", "--connect-timeout=20", "--auto-file-renaming=false", "--allow-overwrite=true", "--continue=true", ...hdr, "-d", dir, "-o", NAME, LINK], onLine);
    if (r.code === 0 || stopAsked) break;
    console.log("aria2 with " + parts + " connections failed, trying fewer");
  }
  if (r.code !== 0 && !stopAsked) {   // last try: plain curl
    const args = ["-fL", "--retry", "5", "-A", UA, "-o", join(dir, NAME), "-sS"]; if (OPTS.ref) args.push("-e", OPTS.ref); args.push(LINK);
    const poll = setInterval(() => { try { got = statSync(join(dir, NAME)).size; } catch (e) {} }, 1000);
    r = await sh("curl", args); clearInterval(poll);
  }
  clearInterval(tick);
  if (stopAsked) return "stopped";
  if (r.code !== 0) throw new Error(ERR(r.err));
}

async function getStream(dir, live) {
  const out = join(dir, NAME.replace(/\.(m3u8?|ts|mp4)$/i, "") + (live ? ".ts" : ".mp4"));
  let secs = 0, size = 0, dur = Number(OPTS.duration) || 0;
  const startAt = Date.now();
  await report({ phase: live ? "recording" : "downloading", got: 0, total: 0 }, true);
  const tick = setInterval(() => { try { size = statSync(out).size; } catch (e) {} report({ phase: live ? "recording" : "downloading", got: size, total: 0, secs: Math.round(live ? (Date.now() - startAt) / 1000 : secs), dur }); }, 2500);
  const hdr = "User-Agent: " + UA + "\r\n" + (OPTS.ref ? "Referer: " + OPTS.ref + "\r\n" : "");
  // several qualities: take the chosen one (the best one up to it), not all of them
  let src = LINK;
  try {
    const txt = await (await fetch(LINK, { headers: { "user-agent": UA, ...(OPTS.ref ? { referer: OPTS.ref } : {}) } })).text();
    if (/#EXT-X-STREAM-INF/.test(txt)) {
      const lines = txt.split("\n"), lv = [];
      lines.forEach((l, i) => { if (/^#EXT-X-STREAM-INF/.test(l)) { const h = /RESOLUTION=\d+x(\d+)/.exec(l), bw = /BANDWIDTH=(\d+)/.exec(l), u = (lines[i + 1] || "").trim(); if (u && u[0] !== "#") lv.push({ h: h ? +h[1] : 0, bw: bw ? +bw[1] : 0, u }); } });
      lv.sort((a, b) => b.h - a.h || b.bw - a.bw); const want = Number(OPTS.q) || 99999; const pick = lv.find((x) => x.h && x.h <= want) || lv[0];
      if (pick) { src = new URL(pick.u, LINK).href; console.log("quality", pick.h || pick.bw); }
    }
  } catch (e) { console.log("couldn't read the playlist first:", e.message); }
  const args = ["-hide_banner", "-nostdin", "-loglevel", "error", "-progress", "pipe:1", "-headers", hdr, "-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "10", "-i", src, "-map", "0:v?", "-map", "0:a?", "-c", "copy"];
  if (!live) args.push("-movflags", "+faststart", "-strict", "experimental");   // ffmpeg fixes AAC for MP4 by itself
  args.push("-y", out);
  const r = await sh("ffmpeg", args, (l) => { const m = /^out_time_ms=(\d+)/.exec(l); if (m) secs = Number(m[1]) / 1e6; });
  clearInterval(tick);
  if (stopAsked && !live) return "stopped";
  if (r.code !== 0 && !(live && existsSync(out))) throw new Error(ERR(r.err));
}

// conv: makes accurate copies of an old-format file (.doc, .rtf, .odt, .ppt…) with LibreOffice.
// The file comes in locked pieces from your Nahan server; only this job has the key to open them.
async function convert(dir) {
  const id = OPTS.conv, key = await crypto.subtle.importKey("raw", unb64(OPTS.key || ""), "AES-GCM", false, ["decrypt"]);
  console.log("::add-mask::" + OPTS.key);
  await report({ phase: "preparing" }, true);
  const bufs = [];
  for (let i = 0; i < OPTS.parts; i++) {
    let r = null;
    for (let k = 0; k < 4 && !(r && r.ok); k++) { if (k) await new Promise((x) => setTimeout(x, 2000 * k)); r = await fetch(SITE + "/api/conv/get/" + id + "/" + i, { headers: { "x-job": JOB, "x-job-token": JT } }).catch(() => null); }
    if (!r || !r.ok) throw new Error("Couldn't get the file from Nahan.");
    const u8 = new Uint8Array(await r.arrayBuffer());
    bufs.push(Buffer.from(await crypto.subtle.decrypt({ name: "AES-GCM", iv: u8.subarray(0, 12), additionalData: enc.encode(id + ":" + i) }, key, u8.subarray(12))));
  }
  const ext = (NAME.match(/\.([a-z0-9]+)$/i) || [, "doc"])[1].toLowerCase(), base = NAME.replace(/\.[^.]+$/, "") || "document";
  mkdirSync("in", { recursive: true }); const src = join("in", "source." + ext); writeFileSync(src, Buffer.concat(bufs));
  // LibreOffice and fonts (Persian/Arabic included) so the pages look like the original
  if (!existsSync("/usr/bin/soffice")) {
    try { execSync("sudo apt-get update -qq >/dev/null; sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends libreoffice-writer libreoffice-impress libreoffice-calc fonts-noto-core fonts-dejavu fonts-liberation2 fonts-crosextra-carlito fonts-crosextra-caladea >/dev/null", { stdio: "inherit", timeout: 600000, shell: "/bin/bash" }); }
    catch (e) { throw new Error("Couldn't install LibreOffice on GitHub."); }
    try { execSync("sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq fonts-vazirmatn >/dev/null 2>&1 || true", { stdio: "inherit", timeout: 120000, shell: "/bin/bash" }); } catch (e) {}
  }
  await report({ phase: "converting" }, true);
  const word = /^(doc|dot|rtf|odt|ott|wps|docx|docm)$/.test(ext), slides = /^(ppt|pps|pot|odp)$/.test(ext), sheet = /^(xls|xlt|ods)$/.test(ext);
  const targets = [word ? "docx:MS Word 2007 XML" : slides ? "pptx" : sheet ? "xlsx" : null, "pdf"].filter(Boolean);
  for (const tg of targets) {
    const r = await sh("soffice", ["--headless", "--norestore", "--convert-to", tg, "--outdir", dir, src]);
    if (r.code !== 0) console.log("convert to " + tg + " failed:", r.err.slice(-300));
  }
  readdirSync(dir).forEach((n) => { const e = n.split(".").pop(); renameSync(join(dir, n), join(dir, base + " (accurate)." + e)); });
  if (!readdirSync(dir).length) throw new Error("LibreOffice couldn't read this file.");
}

async function main() {
  const dir = "out"; mkdirSync(dir, { recursive: true });
  const kind = MODE === "conv" ? "conv" : OPTS.kind === "hls" || /\.m3u8(\?|$)/i.test(LINK) ? "hls" : "file";
  const res = kind === "conv" ? await convert(dir) : kind === "hls" ? await getStream(dir, MODE === "live") : await getFile(dir);
  if (res === "stopped") return report({ phase: "error", error: "Stopped." }, true);
  const files = readdirSync(dir).filter((n) => !/\.aria2$/.test(n) && statSync(join(dir, n)).size > 0);
  if (!files.length) return report({ phase: "error", error: "Nothing was downloaded." }, true);
  const req = await (await fetch(SITE + "/api/r/" + RID)).json();
  if (!req.pub) return report({ phase: "error", error: req.error || "request link closed" }, true);
  const reqPub = await crypto.subtle.importKey("raw", unb64(req.pub), { name: "ECDH", namedCurve: "P-256" }, false, []);
  const done = [];
  for (const n of files) {
    const path = join(dir, n), size = statSync(path).size;
    await report({ phase: "uploading", name: n, sent: 0, size, done }, true);
    const id = await upload(path, n, size, reqPub, (sent) => report({ phase: "uploading", name: n, sent, size, done }));
    done.push({ id, name: n, size });
  }
  if (MODE === "conv") await fetch(SITE + "/api/conv/done/" + OPTS.conv, { method: "POST", headers: { "x-job": JOB, "x-job-token": JT } }).catch(() => {});
  await report({ phase: "done", files: done }, true);
}

async function seal(key, data, aad) {
  const iv = crypto.getRandomValues(new Uint8Array(12)), p = { name: "AES-GCM", iv };
  if (aad) p.additionalData = aad;
  const ct = new Uint8Array(await crypto.subtle.encrypt(p, key, data));
  const out = new Uint8Array(12 + ct.length); out.set(iv); out.set(ct, 12); return out;
}
// the same lock a Nahan request link uses: a fresh file key, locked to the request's public key
async function upload(path, name, size, reqPub, onProg) {
  const total = Math.max(1, Math.ceil(size / CHUNK));
  const raw = crypto.getRandomValues(new Uint8Array(32));
  const fk = await crypto.subtle.importKey("raw", raw, "AES-GCM", false, ["encrypt"]);
  const eph = await crypto.subtle.generateKey({ name: "ECDH", namedCurve: "P-256" }, false, ["deriveKey"]);
  const wrap = await crypto.subtle.deriveKey({ name: "ECDH", public: reqPub }, eph.privateKey, { name: "AES-GCM", length: 256 }, false, ["encrypt"]);
  const ephRaw = new Uint8Array(await crypto.subtle.exportKey("raw", eph.publicKey));
  const keyEnc = "R1:" + b64(ephRaw) + ":" + b64(await seal(wrap, raw, enc.encode("req:" + RID)));
  raw.fill(0);
  const from = MODE === "conv" ? "Accurate copy (GitHub)" : "Downloader · " + LINK;
  const r = await fetch(SITE + "/api/r/" + RID + "/files", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({
    name_enc: b64(await seal(fk, enc.encode(name))), key_enc: keyEnc, size, chunk_count: total, from_enc: b64(await seal(fk, enc.encode(from))) }) });
  const j = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(j.error || "start failed " + r.status);
  const id = j.id, tok = j.token, todo = [...Array(total).keys()]; let sent = 0;
  const fd = openSync(path, "r");
  async function worker() {
    while (todo.length) {
      const idx = todo.shift(), len = Math.min(CHUNK, size - idx * CHUNK);
      const buf = Buffer.alloc(len); readSync(fd, buf, 0, len, idx * CHUNK);
      const body = await seal(fk, new Uint8Array(buf.buffer, buf.byteOffset, len), enc.encode(id + ":" + idx));
      for (let tries = 1; ; tries++) {
        const a = await fetch(SITE + "/api/r/" + RID + "/files/" + id + "/chunks/" + idx, { method: "PUT", headers: { "x-up-token": tok }, body }).catch(() => ({ status: 0, json: async () => ({}) }));
        if (a.status === 200) break;
        const e = await a.json().catch(() => ({}));
        if (tries >= 8 || a.status === 404 || a.status === 413) throw new Error(e.error || "chunk " + idx + " failed (" + a.status + ")");
        await new Promise((res) => setTimeout(res, a.status === 429 && e.retry_after ? e.retry_after * 1000 + 500 : 2000 * tries));
      }
      sent += len; onProg(sent);
    }
  }
  try { await Promise.all([...Array(Math.min(PAR, total))].map(worker)); } finally { closeSync(fd); }
  const d = await fetch(SITE + "/api/r/" + RID + "/files/" + id + "/done", { method: "POST", headers: { "x-up-token": tok } });
  if (!d.ok) throw new Error("finish failed " + d.status);
  return id;
}

try { await main(); }
catch (e) {
  console.log(e);
  if (MODE === "conv") await fetch(SITE + "/api/conv/done/" + OPTS.conv, { method: "POST", headers: { "x-job": JOB, "x-job-token": JT } }).catch(() => {});
  await report({ phase: "error", error: String(e.message || e).slice(0, 300) }, true);
  process.exitCode = 1;
}
process.exit();
