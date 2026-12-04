'use strict';
// ディスクデュエル：静的ファイル配信 + WebSocket中継(/ws) + スコアボード(/api/board) + 部屋一覧(/api/rooms)
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const BOARD_FILE = path.join(DATA_DIR, 'board.json');
const MAX_PER_ROOM = 8;


// ---------- site.zip を読み込む（外部ライブラリ不要の簡易ZIP展開） ----------
const zlib = require('zlib');
const SITE = {};
(function loadSite() {
  const zf = path.join(__dirname, 'site.zip');
  const b = fs.readFileSync(zf);
  let e = b.length - 22;
  while (e >= 0 && b.readUInt32LE(e) !== 0x06054b50) e--;
  if (e < 0) throw new Error('site.zip is broken');
  const n = b.readUInt16LE(e + 10);
  let p = b.readUInt32LE(e + 16);
  for (let i = 0; i < n; i++) {
    const method = b.readUInt16LE(p + 10), csize = b.readUInt32LE(p + 20);
    const nlen = b.readUInt16LE(p + 28), xlen = b.readUInt16LE(p + 30), clen = b.readUInt16LE(p + 32);
    const off = b.readUInt32LE(p + 42);
    const name = b.slice(p + 46, p + 46 + nlen).toString('utf8').replace(/\\/g, '/');
    p += 46 + nlen + xlen + clen;
    if (name.endsWith('/')) continue;
    const lnl = b.readUInt16LE(off + 26), lxl = b.readUInt16LE(off + 28);
    const data = b.slice(off + 30 + lnl + lxl, off + 30 + lnl + lxl + csize);
    SITE[name] = method === 0 ? data : zlib.inflateRawSync(data);
  }
  console.log('site.zip loaded:', Object.keys(SITE).length, 'files');
})();

const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8',
  '.json': 'application/json', '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.mp3': 'audio/mpeg', '.ico': 'image/x-icon' };

// ---------- スコアボード ----------
let board = {};
try { board = JSON.parse(fs.readFileSync(BOARD_FILE, 'utf8')) || {}; } catch (e) { board = {}; }
let saveT = null;
function saveBoard() {
  clearTimeout(saveT);
  saveT = setTimeout(() => { try { fs.mkdirSync(DATA_DIR, { recursive: true }); fs.writeFileSync(BOARD_FILE, JSON.stringify(board)); } catch (e) {} }, 2000);
}
function better(a, b) { return a.kills > b.kills || (a.kills === b.kills && a.time < b.time); }
const lastPost = {};
function readBody(req, cb) {
  let s = '';
  req.on('data', (c) => { s += c; if (s.length > 4000) req.destroy(); });
  req.on('end', () => cb(s));
}

// ---------- HTTP ----------
const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/healthz') { res.writeHead(200); res.end('ok'); return; }
  if (url.pathname === '/api/rooms') {
    const out = [];
    rooms.forEach((r, name) => { if (name.indexOf('duel-') === 0 && r.size) out.push({ code: name.slice(5), n: r.size, play: [...r.values()].some((v) => v.d && v.d.ph === 'play') }); });
    res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
    res.end(JSON.stringify(out)); return;
  }
  if (url.pathname === '/api/board') {
    if (req.method === 'GET') {
      const rows = Object.keys(board).map((k) => board[k]);
      rows.sort((a, b) => (better(a, b) ? -1 : better(b, a) ? 1 : 0));
      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      res.end(JSON.stringify(rows.slice(0, 100))); return;
    }
    if (req.method === 'POST') {
      readBody(req, (s) => {
        let b; try { b = JSON.parse(s); } catch (e) { res.writeHead(400); res.end(); return; }
        const uid = String(b.uid || '').replace(/[^a-z0-9]/gi, '').slice(0, 32);
        const kills = Math.max(0, Math.min(200, b.kills | 0)), time = Math.max(0, Math.min(99999, Number(b.time) || 0));
        if (!uid || !kills) { res.writeHead(400); res.end(); return; }
        const now = Date.now();
        if (lastPost[uid] && now - lastPost[uid] < 3000) { res.writeHead(429); res.end(); return; }
        lastPost[uid] = now;
        const row = { name: String(b.name || 'ななし').slice(0, 12), kills, time: Math.round(time * 10) / 10, ch: String(b.ch || '').slice(0, 20), at: now };
        if (!board[uid] || better(row, board[uid])) { board[uid] = row; saveBoard(); }
        res.writeHead(200, { 'content-type': 'application/json' }); res.end('{"ok":1}');
      });
      return;
    }
  }
  // 静的ファイル（site.zip をメモリに展開したもの）
  let p = decodeURIComponent(url.pathname); if (p === '/') p = '/index.html';
  const buf = SITE[p.replace(/^\//, '')];
  if (!buf) { res.writeHead(404); res.end('not found'); return; }
  const ext = path.extname(p).toLowerCase();
  const h = { 'content-type': MIME[ext] || 'application/octet-stream', 'cache-control': ext === '.html' ? 'no-cache' : 'public, max-age=86400' };
  res.writeHead(200, h); res.end(buf);
});

// ---------- WebSocket中継 ----------
// rooms: name -> Map(uid -> { ws, d })   ※ presence をそのまま中継するだけ（ゲーム処理は各クライアント）
const rooms = new Map();
const wss = new WebSocketServer({ noServer: true, perMessageDeflate: false, maxPayload: 64 * 1024 });
server.on('upgrade', (req, sock, head) => {
  sock.setNoDelay(true);
  const url = new URL(req.url, 'http://x');
  if (url.pathname !== '/ws') { sock.destroy(); return; }
  wss.handleUpgrade(req, sock, head, (ws) => wss.emit('connection', ws, req, url));
});

function send(ws, o) { if (ws.readyState === 1) ws.send(typeof o === 'string' ? o : JSON.stringify(o)); }

wss.on('connection', (ws, req, url) => {
  const name = String(url.searchParams.get('room') || '').slice(0, 40);
  const uid = String(url.searchParams.get('uid') || '').replace(/[^a-z0-9]/gi, '').slice(0, 32);
  const mode = url.searchParams.get('mode'); // create | join | rejoin
  if (!name || !uid) { ws.close(); return; }
  let room = rooms.get(name);
  const others = room ? [...room.keys()].filter((k) => k !== uid).length : 0;
  if (mode === 'create' && others > 0) { send(ws, { t: 'err', e: 'room_taken' }); ws.close(); return; }
  if (mode === 'join' && others === 0) { send(ws, { t: 'err', e: 'room_not_found' }); ws.close(); return; }
  if (others >= MAX_PER_ROOM) { send(ws, { t: 'err', e: 'room_taken' }); ws.close(); return; }
  if (!room) { room = new Map(); rooms.set(name, room); }
  const old = room.get(uid); if (old && old.ws !== ws) { try { old.ws.close(); } catch (e) {} }
  const me = { ws, d: null };
  room.set(uid, me);
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  // 現在の全員分を渡す
  const snap = {}; room.forEach((v, k) => { if (k !== uid && v.d) snap[k] = v.d; });
  send(ws, { t: 'ok', all: snap });
  ws.on('message', (raw) => {
    let m; try { m = JSON.parse(raw.toString()); } catch (e) { return; }
    if (!m || m.t !== 'p' || !m.d) return;
    me.d = m.d;
    const out = JSON.stringify({ t: 'p', u: uid, d: m.d });
    room.forEach((v, k) => { if (k !== uid) send(v.ws, out); });
  });
  ws.on('close', () => {
    const r = rooms.get(name);
    if (!r || r.get(uid) !== me) return;
    r.delete(uid);
    const out = JSON.stringify({ t: 'l', u: uid });
    r.forEach((v) => send(v.ws, out));
    if (!r.size) rooms.delete(name);
  });
  ws.on('error', () => {});
});
// 切れた接続の掃除 & Renderのアイドル切断対策
setInterval(() => {
  wss.clients.forEach((ws) => { if (!ws.isAlive) { ws.terminate(); return; } ws.isAlive = false; try { ws.ping(); } catch (e) {} });
}, 20000);

server.listen(PORT, () => console.log('listening on', PORT));
