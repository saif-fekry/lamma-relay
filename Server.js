const http = require('http'), { WebSocketServer } = require('ws');
const web = http.createServer((q, r) => {
  r.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  r.end('سيرفر لمة الغلابة شغال!');
});
const wss = new WebSocketServer({ server: web, maxPayload: 4000000 });
const rooms = new Map();
const send = (w, o) => { if (w.readyState === 1) w.send(JSON.stringify(o)); };
wss.on('connection', w => {
  w.ok = true;
  w.on('error', () => {});
  w.on('pong', () => { w.ok = true; });
  w.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m) return;
    if (m.join && !w.room) {
      w.room = String(m.join).slice(0, 40);
      w.peer = String(m.peer).slice(0, 40);
      const s = rooms.get(w.room) || new Set();
      rooms.set(w.room, s);
      send(w, { peers: [...s].map(o => o.peer) });
      for (const o of s) send(o, { joined: w.peer });
      s.add(w);
    } else if (w.room) {
      for (const o of rooms.get(w.room) || []) if (o !== w) send(o, { from: w.peer, data: m.data });
    }
  });
  w.on('close', () => {
    const s = rooms.get(w.room);
    if (!s) return;
    s.delete(w);
    for (const o of s) send(o, { left: w.peer });
    if (!s.size) rooms.delete(w.room);
  });
});
setInterval(() => {
  for (const w of wss.clients) { if (!w.ok) w.terminate(); else { w.ok = false; w.ping(); } }
}, 25000);
web.listen(process.env.PORT || 8130);
