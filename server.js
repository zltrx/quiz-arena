// Mini-Server für das Streamer Quiz: liefert index.html aus und vermittelt
// die Nachrichten zwischen Host und Spielern (SSE + POST).
// Start:  node server.js   (Standard-Port 3000, oder PORT=8080 node server.js)
const http = require('http'), fs = require('fs'), path = require('path');
const PORT = process.env.PORT || 3000;
const rooms = new Map(); // Raumcode -> Map(peerId -> res)

function broadcast(room, msg) {
  const clients = rooms.get(room);
  if (!clients) return;
  const line = 'data: ' + JSON.stringify(msg) + '\n\n';
  for (const res of clients.values()) res.write(line);
}

http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');

  if (req.method === 'GET' && url.pathname === '/events') {
    const room = (url.searchParams.get('room') || '').slice(0, 40);
    const id = (url.searchParams.get('id') || '').slice(0, 40);
    if (!room || !id) { res.writeHead(400); return res.end(); }
    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache, no-transform',
      'Connection': 'keep-alive',
      'X-Accel-Buffering': 'no'
    });
    res.write(': ok\n\n');
    if (!rooms.has(room)) rooms.set(room, new Map());
    rooms.get(room).set(id, res);
    const ping = setInterval(() => res.write(': ping\n\n'), 20000);
    req.on('close', () => {
      clearInterval(ping);
      const c = rooms.get(room);
      if (c) { c.delete(id); if (!c.size) rooms.delete(room); }
      broadcast(room, { topic: 'leave', data: null, peer: id });
    });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/emit') {
    let body = '';
    req.on('data', d => { body += d; if (body.length > 1e6) req.destroy(); });
    req.on('end', () => {
      try {
        const m = JSON.parse(body);
        if (m.room && m.topic && m.peer) broadcast(String(m.room), { topic: m.topic, data: m.data, peer: m.peer });
        res.writeHead(204); res.end();
      } catch (e) { res.writeHead(400); res.end(); }
    });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/config') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({})); // optional: {"iceServers":[...]} für TURN
  }

  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/index.html')) {
    return fs.readFile(path.join(__dirname, 'index.html'), (err, buf) => {
      if (err) { res.writeHead(500); return res.end('index.html fehlt'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(buf);
    });
  }

  res.writeHead(404); res.end();
}).listen(PORT, () => console.log('Streamer Quiz läuft auf http://localhost:' + PORT));
