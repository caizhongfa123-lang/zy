/* 数学作战台 · 联机中继服务
 * 只做两件事：房间配对 + 消息转发。不跑任何游戏逻辑。
 * 协议（JSON 文本帧）：
 *   客户端 -> 服务器
 *     {t:'create'}                  建房（成为房主）
 *     {t:'join', code:'AB12'}       加入房间（成为队友）
 *     {t:'relay', d:{...}}          把 d 转发给房间里的另一个人
 *     {t:'ping'}                    心跳
 *   服务器 -> 客户端
 *     {t:'created', code}           建房成功
 *     {t:'joined', code}            加入成功
 *     {t:'peer'}                    对手已进入
 *     {t:'relay', d:{...}}          对手发来的消息
 *     {t:'peer-left'}               对手断开
 *     {t:'err', msg}                错误
 *     {t:'pong'}
 */
'use strict';

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT ? Number(process.env.PORT) : 3210;
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // 去掉 0/O/1/I 易混字符
const ROOM_TTL = 15 * 60 * 1000; // 15 分钟无活动自动回收

/** code -> { code, members: Set<ws>, last: number } */
const rooms = new Map();
let nextId = 1;

function makeCode() {
  for (let tries = 0; tries < 200; tries++) {
    let s = '';
    for (let i = 0; i < 4; i++) {
      s += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
    }
    if (!rooms.has(s)) return s;
  }
  return 'R' + Date.now().toString(36).slice(-3).toUpperCase();
}

function send(ws, obj) {
  if (ws.readyState === ws.OPEN) {
    try { ws.send(JSON.stringify(obj)); } catch (e) { /* ignore */ }
  }
}

function roomPeers(room, ws) {
  const out = [];
  for (const m of room.members) if (m !== ws) out.push(m);
  return out;
}

function broadcast(room, obj, except) {
  for (const m of room.members) {
    if (m !== except) send(m, obj);
  }
}

function leaveRoom(ws) {
  const code = ws._room;
  if (!code) return;
  const room = rooms.get(code);
  ws._room = null;
  if (!room) return;
  room.members.delete(ws);
  if (room.members.size === 0) {
    rooms.delete(code);
  } else {
    broadcast(room, { t: 'peer-left' });
    room.last = Date.now();
  }
}

// 定期清理空房 / 僵尸房
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    if (room.members.size === 0 || now - room.last > ROOM_TTL) {
      for (const m of room.members) {
        try { m.close(); } catch (e) { /* ignore */ }
      }
      rooms.delete(code);
    }
  }
}, 60 * 1000);

const server = http.createServer((req, res) => {
  // 健康检查，方便确认服务活着
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, up: process.uptime(), xfers: xfers.size }));
    return;
  }
  if (req.url.indexOf('/api/xfer') === 0) { handleXfer(req, res); return; }
  res.writeHead(404);
  res.end('relay only');
});

/* ---------- 存档搬运：跨网址一次性中转 ----------
   资料库分享页与 zy 站点是两个来源，localStorage 天然隔离。
   这里只做「A 端放进来、B 端凭 4 位码取走」的一次性信箱，取走即销毁，10 分钟过期。
   不落盘、不做业务判断，服务重启就清空（本来就是一次性用途）。 */
const XFER_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const XFER_TTL = 10 * 60 * 1000;
const XFER_MAX = 2 * 1024 * 1024; // 单个存档包上限 2MB
/** code -> { pack, at } */
const xfers = new Map();

function xferCode() {
  for (let i = 0; i < 200; i++) {
    let s = '';
    for (let k = 0; k < 4; k++) { s += XFER_CHARS[Math.floor(Math.random() * XFER_CHARS.length)]; }
    if (!xfers.has(s)) { return s; }
  }
  return 'Z' + Date.now().toString(36).slice(-3).toUpperCase();
}
function cors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Access-Control-Max-Age', '600');
}
function jsonOut(res, status, obj) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(obj));
}
function handleXfer(req, res) {
  cors(res);
  if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }

  if (req.method === 'POST' && req.url === '/api/xfer') {
    const chunks = [];
    let size = 0, over = false;
    req.on('data', (c) => {
      size += c.length;
      if (size > XFER_MAX) { over = true; return; } // 继续读空，但不再缓存
      chunks.push(c);
    });
    req.on('end', () => {
      if (over) { return jsonOut(res, 413, { err: 'too large' }); }
      let body;
      try { body = JSON.parse(Buffer.concat(chunks).toString('utf8')); } catch (e) { return jsonOut(res, 400, { err: 'bad json' }); }
      if (!body || !body.pack) { return jsonOut(res, 400, { err: 'no pack' }); }
      const code = xferCode();
      xfers.set(code, { pack: body.pack, at: Date.now() });
      console.log('[xfer] out code=' + code + ' coin=' + body.coin + ' from=' + (body.from || '?') + ' size=' + size);
      jsonOut(res, 200, { code, ttl: XFER_TTL });
    });
    return;
  }

  const m = req.url.match(/^\/api\/xfer\/([A-Za-z0-9]{4})$/);
  if (req.method === 'GET' && m) {
    const code = m[1].toUpperCase();
    const it = xfers.get(code);
    if (!it) { return jsonOut(res, 404, { err: 'expired' }); }
    xfers.delete(code); // 取走即销毁，只能用一次
    console.log('[xfer] in  code=' + code);
    return jsonOut(res, 200, { pack: it.pack });
  }
  jsonOut(res, 404, { err: 'not found' });
}

// 过期清理
setInterval(() => {
  const now = Date.now();
  for (const [code, it] of xfers) {
    if (now - it.at > XFER_TTL) { xfers.delete(code); }
  }
}, 60 * 1000);

const wss = new WebSocketServer({ server, maxPayload: 2 * 1024 * 1024 });

wss.on('connection', (ws) => {
  ws._id = nextId++;
  ws._room = null;
  ws._alive = true;

  ws.on('pong', () => { ws._alive = true; });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (e) { return; }
    if (!msg || typeof msg.t !== 'string') return;

    switch (msg.t) {
      case 'create': {
        if (ws._room) leaveRoom(ws);
        const code = makeCode();
        rooms.set(code, { code, members: new Set([ws]), last: Date.now() });
        ws._room = code;
        send(ws, { t: 'created', code });
        break;
      }
      case 'join': {
        const code = String(msg.code || '').toUpperCase().trim();
        const room = rooms.get(code);
        if (!room) { send(ws, { t: 'err', msg: '房间不存在或已过期' }); break; }
        if (room.members.size >= 2) { send(ws, { t: 'err', msg: '房间已满（最多 2 人）' }); break; }
        if (ws._room) leaveRoom(ws);
        room.members.add(ws);
        room.last = Date.now();
        ws._room = code;
        send(ws, { t: 'joined', code });
        broadcast(room, { t: 'peer' }, ws);
        break;
      }
      case 'relay': {
        if (!ws._room) break;
        const room = rooms.get(ws._room);
        if (!room) break;
        room.last = Date.now();
        for (const p of roomPeers(room, ws)) send(p, { t: 'relay', d: msg.d });
        break;
      }
      case 'ping':
        send(ws, { t: 'pong' });
        break;
      default:
        break;
    }
  });

  ws.on('close', () => { leaveRoom(ws); });
  ws.on('error', () => { leaveRoom(ws); });
});

// 心跳巡检：30 秒无 pong 判定掉线
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws._alive === false) { try { ws.terminate(); } catch (e) {} return; }
    ws._alive = false;
    try { ws.ping(); } catch (e) {}
  });
}, 30000);

server.listen(PORT, '127.0.0.1', () => {
  console.log('[relay] listening on 127.0.0.1:' + PORT);
});
