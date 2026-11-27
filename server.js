// Uzakay sinyal sunucusu: cihazları 6 haneli kodla tanıştırır, görüntü buradan geçmez.
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Uzakay sunucusu calisiyor');
});
const wss = new WebSocketServer({ server });
const hosts = new Map(); // kod -> paylaşan cihaz

function send(ws, o) { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); }
function newCode() {
  let c;
  do { c = String(Math.floor(100000 + Math.random() * 900000)); } while (hosts.has(c));
  return c;
}
function endSession(ws) {
  const p = ws.peer;
  if (p) { p.peer = null; ws.peer = null; send(p, { t: 'bye' }); }
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    switch (m.t) {
      case 'host':
        if (ws.code) hosts.delete(ws.code);
        ws.code = newCode();
        hosts.set(ws.code, ws);
        send(ws, { t: 'code', code: ws.code });
        break;
      case 'join': {
        const h = hosts.get(String(m.code || '').replace(/\s/g, ''));
        if (!h) { send(ws, { t: 'error', m: 'Kod bulunamadı. Kodu kontrol edin.' }); return; }
        if (h.peer || h.pending) { send(ws, { t: 'error', m: 'Bu cihaza şu an başka biri bağlı.' }); return; }
        h.pending = ws; ws.target = h;
        send(h, { t: 'request', name: String(m.name || '').slice(0, 40) });
        send(ws, { t: 'wait' });
        break;
      }
      case 'accept':
        if (ws.pending) {
          ws.peer = ws.pending; ws.peer.peer = ws; ws.pending = null;
          send(ws.peer, { t: 'accepted' });
        }
        break;
      case 'reject':
        if (ws.pending) { send(ws.pending, { t: 'rejected' }); ws.pending.target = null; ws.pending = null; }
        break;
      case 'signal':
        send(ws.peer, { t: 'signal', data: m.data });
        break;
      case 'bye':
        endSession(ws);
        break;
    }
  });
  ws.on('close', () => {
    endSession(ws);
    if (ws.code && hosts.get(ws.code) === ws) hosts.delete(ws.code);
    if (ws.pending) { send(ws.pending, { t: 'rejected' }); ws.pending = null; }
    if (ws.target && ws.target.pending === ws) { ws.target.pending = null; send(ws.target, { t: 'cancel' }); }
  });
});

setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 25000);

server.listen(PORT, () => console.log('Uzakay sunucusu calisiyor, port:', PORT));
