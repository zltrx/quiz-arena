// Streamer Quiz Server: liefert die Seite aus und leitet Nachrichten innerhalb eines Raums an alle weiter.
// Optional TURN (für schwierige Netzwerke): Umgebungsvariablen TURN_URL, TURN_USER, TURN_PASS setzen.
const http = require('http'), fs = require('fs'), os = require('os'), path = require('path');
function start(port) {
  const rooms = new Map();
  const iceConfig = () => {
    const s = [{ urls: 'stun:stun.l.google.com:19302' }];
    if (process.env.TURN_URL) s.push({ urls: process.env.TURN_URL.split(','), username: process.env.TURN_USER || '', credential: process.env.TURN_PASS || '' });
    return { iceServers: s };
  };
  const srv = http.createServer((req, res) => {
    const u = new URL(req.url, 'http://x');
    if (req.method === 'GET' && u.pathname === '/events') {
      const room = (u.searchParams.get('room') || '').toLowerCase().slice(0, 20);
      const id = String(u.searchParams.get('id') || '').slice(0, 40);
      if (!room) { res.writeHead(400); return res.end(); }
      let set = rooms.get(room);
      if (!set) { if (rooms.size >= 200) { res.writeHead(503); return res.end(); } set = new Set(); rooms.set(room, set); }
      if (set.size >= 12) { res.writeHead(429); return res.end(); }
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
      res.write(':ok\n\n'); set.add(res);
      const ka = setInterval(() => res.write(':ka\n\n'), 20000);
      res.on('close', () => {
        clearInterval(ka); set.delete(res);
        if (!set.size) rooms.delete(room);
        else if (id) { const out = 'data: ' + JSON.stringify({ topic: 'leave', data: null, peer: id }) + '\n\n'; set.forEach(c => c.write(out)); }
      });
      return;
    }
    if (req.method === 'POST' && u.pathname === '/emit') {
      let b = ''; req.on('data', d => { b += d; if (b.length > 1e5) req.destroy(); });
      req.on('end', () => {
        try {
          const m = JSON.parse(b), set = rooms.get(String(m.room || '').toLowerCase().slice(0, 20));
          if (set) {
            const out = 'data: ' + JSON.stringify({ topic: String(m.topic), data: m.data, peer: String(m.peer) }) + '\n\n';
            set.forEach(c => c.write(out));
          }
        } catch (e) {}
        res.writeHead(204); res.end();
      });
      return;
    }
    if (req.method === 'GET' && u.pathname === '/config') { res.writeHead(200, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify(iceConfig())); }
    if (req.method === 'GET' && u.pathname === '/healthz') { res.writeHead(200); return res.end('ok'); }
    if (req.method === 'GET' && u.pathname === '/') {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      return res.end(fs.readFileSync(path.join(__dirname, 'index.html')));
    }
    res.writeHead(404); res.end();
  });
  return new Promise((ok, fail) => { srv.once('error', fail); srv.listen(port, () => ok(srv)); });
}
function ips() {
  return Object.values(os.networkInterfaces()).flat().filter(i => i.family === 'IPv4' && !i.internal).map(i => i.address);
}
module.exports = { start, ips };
if (require.main === module) {
  const port = process.env.PORT || 3000;
  start(port).then(() => console.log('Streamer Quiz Server läuft auf Port ' + port));
}
