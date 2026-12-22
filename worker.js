import { DurableObject } from "cloudflare:workers";
export class Room extends DurableObject {
async fetch() {
const [a, b] = Object.values(new WebSocketPair());
this.ctx.acceptWebSocket(b);
return new Response(null, { status: 101, webSocket: a });
}
others(w) { return this.ctx.getWebSockets().filter(o => o !== w && o.deserializeAttachment()); }
send(w, o) { try { w.send(JSON.stringify(o)); } catch (e) {} }
webSocketMessage(w, raw) {
let m; try { m = JSON.parse(raw); } catch (e) { return; }
const me = w.deserializeAttachment(), all = this.others(w);
if (m && m.join && !me) {
const p = String(m.peer).slice(0, 40);
w.serializeAttachment(p);
this.send(w, { peers: all.map(o => o.deserializeAttachment()) });
for (const o of all) this.send(o, { joined: p });
} else if (m && me) for (const o of all) this.send(o, { from: me, data: m.data });
}
gone(w) {
const me = w.deserializeAttachment();
if (!me) return;
w.serializeAttachment(null);
for (const o of this.others(w)) this.send(o, { left: me });
}
webSocketClose(w) { this.gone(w); try { w.close(); } catch (e) {} }
webSocketError(w) { this.gone(w); }
}
export default {
fetch(req, env) {
if (req.headers.get("Upgrade") !== "websocket")
return new Response("سيرفر لمة الغلابة شغال!", { headers: { "content-type": "text/plain; charset=utf-8" } });
const room = new URL(req.url).pathname.slice(1, 40) || "x";
return env.ROOM.get(env.ROOM.idFromName(room)).fetch(req);
}
};
