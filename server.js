// Streamer Quiz – Mini-Server (SSE + POST). Start: node server.js  (PORT=8080 node server.js)
const http = require('http'), fs = require('fs'), path = require('path');
const PORT = process.env.PORT || 3000;
const rooms = new Map(); // Raumcode -> { clients: Map(id -> res), state: letzte Host-Nachricht }

const send = (res, msg) => { try { res.write('data: ' + JSON.stringify(msg) + '\n\n'); } catch (e) {} };
function broadcast(code, msg) {
  const r = rooms.get(code);
  if (!r) return;
  if (msg.topic === 'state') r.state = msg; // für neu verbundene Clients merken
  for (const res of r.clients.values()) send(res, msg);
}

http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');

  if (req.method === 'GET' && url.pathname === '/events') {
    const code = (url.searchParams.get('room') || '').slice(0, 40);
    const id = (url.searchParams.get('id') || '').slice(0, 40);
    if (!code || !id) { res.writeHead(400); return res.end(); }
    res.writeHead(200, {
      'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache, no-transform',
      'Connection': 'keep-alive', 'X-Accel-Buffering': 'no'
    });
    res.on('error', () => {});
    res.write(': ok\n\n');
    if (!rooms.has(code)) rooms.set(code, { clients: new Map(), state: null });
    const r = rooms.get(code);
    r.clients.set(id, res);
    if (r.state) send(res, r.state); // sofort den aktuellen Spielstand liefern
    const ping = setInterval(() => { try { res.write(': ping\n\n'); } catch (e) {} }, 15000);
    res.on('close', () => {
      clearInterval(ping);
      if (r.clients.get(id) === res) r.clients.delete(id);
      broadcast(code, { topic: 'leave', data: null, peer: id });
      if (!r.clients.size) setTimeout(() => { if (rooms.get(code) === r && !r.clients.size) rooms.delete(code); }, 600000);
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

  if (req.method === 'GET' && url.pathname === '/') {
    return fs.readFile(path.join(__dirname, 'index.html'), (err, buf) => {
      if (err) { res.writeHead(500); return res.end('index.html fehlt'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(buf);
    });
  }
  res.writeHead(404); res.end();
}).listen(PORT, () => console.log('Streamer Quiz läuft auf http://localhost:' + PORT));
