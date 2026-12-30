// Canopy Tag room server. No packages needed: node server.js
const http = require('http'), crypto = require('crypto');
const MAX_PLAYERS = 8, MAX_BYTES = 8192;
const rooms = new Map(); // code -> Map(id -> socket)

function frame(op, data) {
  const n = data.length;
  const head = n < 126 ? Buffer.from([0x80 | op, n]) : Buffer.from([0x80 | op, 126, n >> 8, n & 255]);
  return Buffer.concat([head, data]);
}
const send = (s, obj) => s.write(frame(1, Buffer.from(JSON.stringify(obj))));

const server = http.createServer((req, res) => res.end('Canopy Tag server is running\n'));
server.on('upgrade', (req, socket) => {
  const code = req.url.slice(1);
  const key = req.headers['sec-websocket-key'];
  if (!/^\d{6}$/.test(code) || !key) return socket.destroy();
  const room = rooms.get(code) || new Map();
  let id = 1;
  while (room.has(id)) id++;
  if (id > MAX_PLAYERS) return socket.destroy();
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  socket.setTimeout(30000, () => socket.destroy());
  send(socket, { t: 'welcome', id });
  room.set(id, socket);
  rooms.set(code, room);

  const others = fn => { for (const [other, s] of room) if (other !== id && s.writableLength < 65536) fn(s); };
  let buf = Buffer.alloc(0), gone = false;
  const leave = () => {
    if (gone) return;
    gone = true;
    room.delete(id);
    others(s => send(s, { t: 'left', from: id }));
    if (!room.size) rooms.delete(code);
    socket.destroy();
  };
  socket.on('data', chunk => {
    buf = Buffer.concat([buf, chunk]);
    while (buf.length >= 2) {
      const op = buf[0] & 15;
      let n = buf[1] & 127, at = 2;
      if (n === 127 || !(buf[1] & 128)) return leave();
      if (n === 126) { if (buf.length < 4) return; n = buf.readUInt16BE(2); at = 4; }
      if (n > MAX_BYTES) return leave();
      if (buf.length < at + 4 + n) return;
      const mask = buf.subarray(at, at + 4);
      const data = Buffer.from(buf.subarray(at + 4, at + 4 + n));
      for (let i = 0; i < n; i++) data[i] ^= mask[i & 3];
      buf = buf.subarray(at + 4 + n);
      if (op === 8) return leave();
      if (op === 9) socket.write(frame(10, data.subarray(0, 125)));
      else if (op === 1) {
        try {
          const msg = JSON.parse(data);
          msg.from = id; // set by the server so nobody can pretend to be someone else
          others(s => send(s, msg));
        } catch (e) {}
      } else if (op === 2) { // voice: prefix the speaker's id
        const out = frame(2, Buffer.concat([Buffer.from([id]), data]));
        others(s => s.write(out));
      }
    }
  });
  socket.on('error', leave);
  socket.on('close', leave);
});
server.listen(process.env.PORT || 8080);
