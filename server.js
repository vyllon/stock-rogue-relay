// Stock Rogue / ROGUE52 relay server — pairs players by a 5-digit room code and forwards their game messages.
// No dependencies (plain Node 18+).
//
// CLASSIC rooms (Stock Rogue, unchanged):
//   {"t":"host"} -> {"t":"room","code":"12345"}
//   {"t":"join","code":"12345"} -> {"t":"paired"} to both
//   Game messages (binary): forwarded untouched to the partner. A disconnect sends {"t":"left"} to the other.
//
// GROUP rooms (ROGUE52, v2): the host says how many players and which game.
//   {"t":"host","game":"rogue52","max":4} -> {"t":"room","code":"12345"}
//   {"t":"join","code":"12345","game":"rogue52"} -> guest gets {"t":"paired","slot":1..3}, host gets {"t":"peer","slot":n}
//   Binary from a guest goes to the HOST only, with the guest's slot number added as the first byte.
//   Binary from the host goes to EVERY guest, untouched.
//   A guest leaving: host gets {"t":"left","slot":n}. The host leaving closes the room: guests get {"t":"left","slot":0}.
//   Joining a room of another game gets an error (a Stock Rogue code won't work in ROGUE52 and vice versa).
const http = require("http");
const crypto = require("crypto");

const PORT = process.env.PORT || 8080;
const MAX_FRAME = 256 * 1024;
const rooms = new Map(); // code -> { host, guest } (classic) | { host, group: true, game, max, guests: [] }
let nextId = 1;

const server = http.createServer((req, res) => {
  res.writeHead(200, { "content-type": "text/plain" });
  res.end(`Stock Rogue relay OK (v2: ROGUE52 group rooms). Rooms open: ${rooms.size}\n`);
});

server.on("upgrade", (req, socket) => {
  const key = req.headers["sec-websocket-key"];
  if (!key || (req.headers.upgrade || "").toLowerCase() !== "websocket") return socket.destroy();
  const accept = crypto.createHash("sha1").update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
  socket.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`);
  socket.setNoDelay(true);
  const c = { id: nextId++, socket, buf: Buffer.alloc(0), frag: null, room: null, partner: null, alive: true, open: true };
  socket.on("data", (d) => onData(c, d));
  socket.on("close", () => onClose(c));
  socket.on("error", () => socket.destroy());
});

function frame(op, payload) {
  const len = payload.length;
  let head;
  if (len < 126) head = Buffer.from([0x80 | op, len]);
  else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | op; head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x80 | op; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  return Buffer.concat([head, payload]);
}

function send(c, op, payload) {
  if (c && c.open && !c.socket.destroyed) c.socket.write(frame(op, payload));
}
const sendJSON = (c, o) => send(c, 0x1, Buffer.from(JSON.stringify(o)));

function onData(c, d) {
  c.buf = Buffer.concat([c.buf, d]);
  while (c.buf.length >= 2) {
    const b0 = c.buf[0], b1 = c.buf[1];
    const fin = (b0 & 0x80) !== 0, op = b0 & 0x0f, masked = (b1 & 0x80) !== 0;
    let len = b1 & 0x7f, off = 2;
    if (len === 126) { if (c.buf.length < 4) return; len = c.buf.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (c.buf.length < 10) return; len = Number(c.buf.readBigUInt64BE(2)); off = 10; }
    if (len > MAX_FRAME) return c.socket.destroy();
    const need = off + (masked ? 4 : 0) + len;
    if (c.buf.length < need) return;
    let payload = c.buf.subarray(off + (masked ? 4 : 0), need);
    if (masked) {
      const m = c.buf.subarray(off, off + 4);
      payload = Buffer.from(payload);
      for (let i = 0; i < payload.length; i++) payload[i] ^= m[i & 3];
    }
    c.buf = c.buf.subarray(need);
    if (op === 0x0) { // continuation
      if (!c.frag) continue;
      c.frag.parts.push(payload);
      if (fin) { const f = c.frag; c.frag = null; onMessage(c, f.op, Buffer.concat(f.parts)); }
    } else if (op === 0x1 || op === 0x2) {
      if (fin) onMessage(c, op, payload); else c.frag = { op, parts: [payload] };
    } else if (op === 0x8) { send(c, 0x8, Buffer.alloc(0)); c.socket.end(); }
    else if (op === 0x9) send(c, 0xA, payload);
    else if (op === 0xA) c.alive = true;
  }
}

function newCode() {
  for (let i = 0; i < 100; i++) {
    const code = String(10000 + crypto.randomInt(90000));
    if (!rooms.has(code)) return code;
  }
  return null;
}

function onMessage(c, op, payload) {
  c.alive = true;
  if (op === 0x2) { // game data
    if (c.group) { // ROGUE52 group room
      const r = rooms.get(c.room);
      if (!r) return;
      if (r.host === c) { for (const g of r.guests) if (g) send(g, 0x2, payload); }
      else send(r.host, 0x2, Buffer.concat([Buffer.from([c.slot]), payload]));
      return;
    }
    if (c.partner) send(c.partner, 0x2, payload); // classic: straight to the partner
    return;
  }
  let m;
  try { m = JSON.parse(payload.toString("utf8")); } catch { return; }
  if (m.t === "host" && !c.room && m.game) { // group room
    const code = newCode();
    if (!code) return sendJSON(c, { t: "err", msg: "Server is full, try again later" });
    const max = Math.max(2, Math.min(4, Number(m.max) || 2));
    rooms.set(code, { host: c, group: true, game: String(m.game), max, guests: [] });
    c.room = code; c.group = true; c.slot = 0;
    sendJSON(c, { t: "room", code });
    log(`group room ${code} (${m.game}, ${max}) opened by #${c.id}`);
  } else if (m.t === "join" && !c.room && (m.game || (rooms.get(String(m.code || "")) || {}).group)) {
    const code = String(m.code || "");
    const r = rooms.get(code);
    if (!r) return sendJSON(c, { t: "err", msg: `No room with code ${code}` });
    if (!r.group || r.game !== String(m.game || "")) return sendJSON(c, { t: "err", msg: "That code is for a different game" });
    let slot = 0;
    for (let s = 1; s < r.max; s++) if (!r.guests[s - 1]) { slot = s; break; }
    if (!slot || r.started) return sendJSON(c, { t: "err", msg: r.started ? "That game already started" : "That room is full" });
    r.guests[slot - 1] = c; c.room = code; c.group = true; c.slot = slot;
    sendJSON(c, { t: "paired", slot }); sendJSON(r.host, { t: "peer", slot });
    log(`group room ${code}: #${c.id} joined as slot ${slot}`);
  } else if (m.t === "lock" && c.group) { // host started the game: no more joins
    const r = rooms.get(c.room);
    if (r && r.host === c) r.started = true;
  } else if (m.t === "host" && !c.room) {
    const code = newCode();
    if (!code) return sendJSON(c, { t: "err", msg: "Server is full, try again later" });
    rooms.set(code, { host: c, guest: null });
    c.room = code;
    sendJSON(c, { t: "room", code });
    log(`room ${code} opened by #${c.id}`);
  } else if (m.t === "join" && !c.room) {
    const code = String(m.code || "");
    const r = rooms.get(code);
    if (!r) return sendJSON(c, { t: "err", msg: `No room with code ${code}` });
    if (r.guest) return sendJSON(c, { t: "err", msg: "That room is already full" });
    r.guest = c; c.room = code; c.partner = r.host; r.host.partner = c;
    sendJSON(r.host, { t: "paired" }); sendJSON(c, { t: "paired" });
    log(`room ${code}: #${c.id} joined #${r.host.id}`);
  }
}

function onClose(c) {
  if (!c.open) return;
  c.open = false;
  if (c.group) {
    const r = rooms.get(c.room);
    if (!r) return;
    if (r.host === c) {
      for (const g of r.guests) if (g) { sendJSON(g, { t: "left", slot: 0 }); g.room = null; }
      rooms.delete(c.room); log(`group room ${c.room} closed`);
    } else {
      r.guests[c.slot - 1] = null;
      sendJSON(r.host, { t: "left", slot: c.slot });
    }
    return;
  }
  if (c.partner) { sendJSON(c.partner, { t: "left" }); c.partner.partner = null; }
  const r = c.room && rooms.get(c.room);
  if (r && (r.host === c || r.guest === c)) { rooms.delete(c.room); log(`room ${c.room} closed`); }
}

function log(s) { console.log(new Date().toISOString(), s); }

// drop dead connections (closed laptop, lost Wi-Fi) every 30 s
setInterval(() => {
  for (const r of rooms.values()) for (const c of (r.group ? [r.host, ...r.guests] : [r.host, r.guest])) {
    if (!c || !c.open) continue;
    if (!c.alive) { c.socket.destroy(); continue; }
    c.alive = false; send(c, 0x9, Buffer.alloc(0));
  }
}, 30000);

server.listen(PORT, () => log(`Stock Rogue relay listening on ${PORT}`));
