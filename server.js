// 3Dボクシング オンライン対戦サーバー
// - 静的ファイル配信（public/）
// - WebSocketで部屋コードによるマッチングと、状態の約20Hz中継、イベント即時中継を行う
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const PUBLIC = __dirname; // ファイルはリポジトリ直下に置く構成（index.html / three.min.js）
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.webp': 'image/webp',
  '.mp3': 'audio/mpeg',
  '.wav': 'audio/wav'
};

const server = http.createServer((req, res) => {
  let urlPath = decodeURIComponent(req.url.split('?')[0]);
  if (urlPath === '/') urlPath = '/index.html';
  // 配信するのはゲームの2ファイルだけ（サーバー自身のコード等は出さない）
  if (!['/index.html', '/three.min.js'].includes(urlPath)) { res.writeHead(404); return res.end('not found'); }
  const file = path.normalize(path.join(PUBLIC, urlPath));
  if (!file.startsWith(PUBLIC)) { res.writeHead(403); return res.end('forbidden'); }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404); return res.end('not found'); }
    const ext = path.extname(file);
    const headers = { 'Content-Type': MIME[ext] || 'application/octet-stream' };
    // ライブラリ等は1週間キャッシュ、ページ本体は毎回確認（更新がすぐ届く）
    headers['Cache-Control'] = urlPath === '/three.min.js' ? 'public, max-age=604800' : 'no-cache';
    // テキスト系はgzip圧縮して転送量を約1/4にする
    const compressible = ['.html', '.js', '.css', '.json'].includes(ext);
    if (compressible && (req.headers['accept-encoding'] || '').includes('gzip')) {
      zlib.gzip(data, (gzErr, gz) => {
        if (gzErr) { res.writeHead(200, headers); return res.end(data); }
        headers['Content-Encoding'] = 'gzip';
        res.writeHead(200, headers);
        res.end(gz);
      });
    } else {
      res.writeHead(200, headers);
      res.end(data);
    }
  });
});

const wss = new WebSocketServer({ server });
const rooms = new Map(); // code -> { code, players:[ws,ws], latest:[state,state], rematch:[bool,bool] }
let randomWaiter = null; // ランダムマッチ待機中のプレイヤー（1人だけ保持）
const CODE_CHARS = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
function genCode() {
  let c = '';
  for (let i = 0; i < 4; i++) c += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
  return c;
}
function send(ws, obj) { if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj)); }

// ===== ランキング（倒したレベル順・メモリ保持） =====
const scores = new Map();
function rankingList() {
  return [...scores.values()]
    .sort((a, b) => b.level - a.level || b.rating - a.rating || b.bosses - a.bosses)
    .slice(0, 10);
}
function broadcastRanking() {
  const msg = JSON.stringify({ t: 'ranking', list: rankingList() });
  wss.clients.forEach(c => { if (c.readyState === 1) c.send(msg); });
}

function startMatch(room) {
  room.rematch = [false, false];
  room.latest = [null, null];
  const startAt = Date.now() + 1200; // 全員がほぼ同時に開始できるよう少し先を指定
  room.players.forEach((p, i) => { if (p) send(p, { t: 'start', startAt, you: i, oppName: (room.players[1 - i] && room.players[1 - i].playerName) || '' }); });
  console.log(`[match start] room=${room.code}`);
}

wss.on('connection', (ws) => {
  ws.room = null;
  ws.idx = -1;
  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch (e) { return; }
    if (typeof m.name === 'string') ws.playerName = m.name.replace(/[\u0000-\u001F\u007F]/g, '').slice(0, 12);
    if (m.t === 'random') {
      if (ws.room) return;
      if (randomWaiter && randomWaiter !== ws && randomWaiter.readyState === 1) {
        const host = randomWaiter;
        randomWaiter = null;
        let code = genCode();
        while (rooms.has(code)) code = genCode();
        const room = { code, players: [host, ws], latest: [null, null], rematch: [false, false] };
        rooms.set(code, room);
        host.room = room; host.idx = 0;
        ws.room = room; ws.idx = 1;
        send(host, { t: 'matched', you: 0 });
        send(ws, { t: 'matched', you: 1 });
        console.log(`[random match] ${code}`);
        startMatch(room);
      } else {
        randomWaiter = ws;
        send(ws, { t: 'waiting' });
        console.log('[random wait] 1 player queued');
      }
    } else if (m.t === 'cancel_random') {
      if (randomWaiter === ws) { randomWaiter = null; send(ws, { t: 'waiting_cancelled' }); }
    } else if (m.t === 'create') {
      if (randomWaiter === ws) randomWaiter = null;
      let code = (m.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 4);
      if (!code || code.length < 4 || rooms.has(code)) {
        code = genCode();
        while (rooms.has(code)) code = genCode();
      }
      const room = { code, players: [ws, null], latest: [null, null], rematch: [false, false] };
      rooms.set(code, room);
      ws.room = room; ws.idx = 0;
      send(ws, { t: 'room', code, you: 0 });
      console.log(`[room create] ${code}`);
    } else if (m.t === 'join') {
      if (randomWaiter === ws) randomWaiter = null;
      const code = (m.code || '').toUpperCase().trim();
      const room = rooms.get(code);
      if (!room) { send(ws, { t: 'error', msg: '部屋が見つかりません。コードを確認してください。' }); return; }
      if (room.players[1]) { send(ws, { t: 'error', msg: 'その部屋は満室です。' }); return; }
      room.players[1] = ws;
      ws.room = room; ws.idx = 1;
      send(ws, { t: 'room', code, you: 1 });
      console.log(`[room join] ${code}`);
      startMatch(room);
    } else if (m.t === 'score') {
      const id = String(m.id || '').slice(0, 24);
      if (id) {
        const clamp = (v, max) => Math.max(0, Math.min(max, parseInt(v, 10) || 0));
        scores.set(id, { id, name: ws.playerName || 'あいて', level: clamp(m.level, 100), rating: clamp(m.rating, 999999), bosses: clamp(m.bosses, 10) });
        broadcastRanking();
      }
    } else if (m.t === 'ranking') {
      send(ws, { t: 'ranking', list: rankingList() });
    } else if (m.t === 'state') {
      // 状態は最新値だけ保持し、20Hzタイマーで相手へ中継する
      if (ws.room) ws.room.latest[ws.idx] = m;
    } else if (m.t === 'punch' || m.t === 'ko' || m.t === 'emsg') {
      // イベント系は即時中継
      if (!ws.room) return;
      send(ws.room.players[1 - ws.idx], m);
    } else if (m.t === 'rematch') {
      if (!ws.room) return;
      const room = ws.room;
      room.rematch[ws.idx] = true;
      send(room.players[1 - ws.idx], { t: 'rematch_offer' });
      if (room.rematch[0] && room.rematch[1]) startMatch(room);
    }
  });
  ws.on('close', () => {
    if (randomWaiter === ws) randomWaiter = null;
    const room = ws.room;
    if (!room) return;
    const opp = room.players[1 - ws.idx];
    if (opp) { send(opp, { t: 'opponent_left' }); opp.room = null; opp.idx = -1; }
    rooms.delete(room.code);
    console.log(`[room close] ${room.code}`);
  });
});

// 約20Hzで各プレイヤーの最新状態を相手へ中継
setInterval(() => {
  for (const room of rooms.values()) {
    for (let i = 0; i < 2; i++) {
      const st = room.latest[1 - i];
      if (room.players[i] && room.players[1 - i] && st) {
        send(room.players[i], { t: 'state', from: 1 - i, s: st });
      }
    }
  }
}, 50);

server.listen(PORT, () => console.log(`boxing-3d-online listening on port ${PORT}`));
