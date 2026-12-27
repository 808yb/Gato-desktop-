// Gato Portal: passes small messages between exactly two Gatos. Stores nothing, inspects nothing.
import { DurableObject } from "cloudflare:workers";

const MAX_BYTES = 256;     // a message is only looks, a position or an emote
const MAX_PER_SEC = 40;    // no real Gato sends more than that

export default {
  async fetch(req, env) {
    const m = new URL(req.url).pathname.match(/^\/r\/([0-9a-f]{64})$/);
    if (!m) return new Response("Gato-Portal", { status: 200 });
    if (req.headers.get("Upgrade")?.toLowerCase() !== "websocket") return new Response("Gatos only", { status: 426 });
    return env.ROOM.get(env.ROOM.idFromName(m[1])).fetch(req);
  },
};

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.rate = new WeakMap();
  }
  async fetch(req) {
    const id = req.headers.get("X-Gato") ?? "";
    if (!/^[0-9a-f]{16}$/.test(id)) return new Response("Not a Gato", { status: 400 });
    // same PC again: the old connection is dead, drop it
    for (const s of this.ctx.getWebSockets(id)) { try { s.close(4001, "replaced"); } catch {} }
    const others = this.ctx.getWebSockets().filter((s) => s.readyState === 1 && !this.ctx.getTags(s).includes(id));
    if (others.length >= 2) return new Response("Full", { status: 409 });
    const { 0: client, 1: server } = new WebSocketPair();
    this.ctx.acceptWebSocket(server, [id]);
    server.send(new Uint8Array([2, others.length]));                 // 2 = state: how many are already here
    for (const s of others) { try { s.send(new Uint8Array([2, 1])); } catch {} }
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws, msg) {
    if (typeof msg === "string" || msg.byteLength > MAX_BYTES) return ws.close(1009, "too large");
    const now = Date.now(), r = this.rate.get(ws);
    if (!r || now - r.t > 1000) this.rate.set(ws, { t: now, n: 1 });
    else if (++r.n > MAX_PER_SEC) return;
    for (const s of this.ctx.getWebSockets()) if (s !== ws && s.readyState === 1) { try { s.send(msg); } catch {} }
  }
  gone(ws) {
    for (const s of this.ctx.getWebSockets()) if (s !== ws && s.readyState === 1) { try { s.send(new Uint8Array([2, 0])); } catch {} }
  }
  webSocketClose(ws, code) {
    if (code !== 4001) this.gone(ws);
    try { ws.close(1000); } catch {}
  }
  webSocketError(ws) { this.gone(ws); }
}
