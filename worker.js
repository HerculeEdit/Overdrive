// OverDrive multiplayer: one Durable Object per room relays car positions.
import { DurableObject } from "cloudflare:workers";
import page from "./index.html"; // the game itself

const MAX_PLAYERS = 16;
const TIMEOUT = 12000; // a phone that stops talking this long has gone
const FIELDS = ["x", "y", "z", "yaw", "rx", "rz", "v", "st", "br", "li"];

const cleanName = n => String(n || "").trim().slice(0, 16) || "Driver";

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname !== "/ws") return new Response(page, { headers: { "content-type": "text/html; charset=utf-8" } });
    if (request.headers.get("Upgrade") !== "websocket") return new Response("Expected WebSocket", { status: 426 });
    return env.ROOMS.get(env.ROOMS.idFromName("main")).fetch(request); // everyone shares one world
  }
};

export class Room extends DurableObject {
  players() {
    return this.ctx.getWebSockets().map(ws => ({ ws, me: ws.deserializeAttachment() })).filter(p => p.me);
  }

  // closed browsers often never say goodbye, so drop anyone who has gone quiet
  prune() {
    for (const p of this.players()) if (Date.now() - p.me.at > TIMEOUT) this.leave(p.ws, 4003, "timed out");
  }

  taken(name, uid) {
    return this.players().some(p => p.me.uid !== uid && p.me.name.toLowerCase() === name.toLowerCase());
  }

  async fetch(request) {
    const query = new URL(request.url).searchParams;
    const name = cleanName(query.get("name"));
    const uid = (query.get("uid") || crypto.randomUUID()).slice(0, 40);
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    const refuse = (code, reason) => {
      server.close(code, reason);
      return new Response(null, { status: 101, webSocket: client });
    };
    this.prune();
    if (this.taken(name, uid)) return refuse(4000, "name taken");
    // the same device joining again replaces its old connection
    for (const p of this.players()) {
      if (p.me.uid !== uid) continue;
      this.leave(p.ws, 4001, "joined elsewhere");
    }
    const others = this.players().map(p => ({ id: p.me.id, name: p.me.name }));
    if (others.length >= MAX_PLAYERS) return refuse(4002, "room full");
    let id = 1;
    while (others.some(p => p.id === id)) id++;
    server.serializeAttachment({ id, name, uid, at: Date.now() });
    server.send(JSON.stringify({ t: "welcome", id, players: others }));
    this.broadcast({ t: "join", id, name }, server);
    return new Response(null, { status: 101, webSocket: client });
  }

  webSocketMessage(ws, message) {
    if (typeof message !== "string" || message.length > 9000) return;
    const me = ws.deserializeAttachment();
    let data;
    try { data = JSON.parse(message); } catch { return; }
    if (!me || !data) return;
    me.at = Date.now();
    // an honest game sends about 100 messages per 10 seconds; cut off floods that would burn the allowance
    const slot = Math.floor(me.at / 10000);
    me.n = me.slot === slot ? me.n + 1 : 1;
    me.slot = slot;
    if (me.n > 400) return this.leave(ws, 4004, "too many messages");
    ws.serializeAttachment(me);
    if (data.t === "ping") {
      this.prune();
      return ws.send(JSON.stringify({ t: "pong", c: data.c }));
    }
    if (data.t === "name") {
      const name = cleanName(data.name);
      if (this.taken(name, me.uid)) return ws.send(JSON.stringify({ t: "taken", name }));
      ws.serializeAttachment({ ...me, name });
      ws.send(JSON.stringify({ t: "renamed", name }));
      return this.broadcast({ t: "name", id: me.id, name }, ws);
    }
    // connection set-up between two phones: pass it to that one player only
    if (data.t === "signal") return this.sendTo([data.to], { t: "signal", from: me.id, data: data.data });
    if (data.t !== "s" || !FIELDS.every(k => Number.isFinite(data[k]))) return;
    const out = { t: "s", id: me.id };
    for (const k of FIELDS) out[k] = data[k];
    // positions only come through here for players who could not connect directly
    if (Array.isArray(data.to)) return this.sendTo(data.to, out);
    this.broadcast(out, ws);
  }

  sendTo(ids, obj) {
    const text = JSON.stringify(obj);
    for (const p of this.players()) {
      if (!ids.includes(p.me.id)) continue;
      try { p.ws.send(text); } catch {}
    }
  }

  webSocketClose(ws) { this.leave(ws); }
  webSocketError(ws) { this.leave(ws); }

  leave(ws, code = 1000, reason = "bye") {
    const me = ws.deserializeAttachment();
    if (me) this.broadcast({ t: "leave", id: me.id }, ws);
    ws.serializeAttachment(null);
    try { ws.close(code, reason); } catch {}
  }

  broadcast(obj, except) {
    const text = JSON.stringify(obj);
    for (const w of this.ctx.getWebSockets()) {
      if (w === except || !w.deserializeAttachment()) continue;
      try { w.send(text); } catch {}
    }
  }
}
