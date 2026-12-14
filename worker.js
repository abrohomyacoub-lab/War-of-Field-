/* War of Field – Online-Server für Cloudflare Workers (Gratis-Tarif, Durable Object mit SQLite).
   Spricht dieselbe einfache Sprache (MQTT über WebSocket) wie das Spiel. */
const PREFIX = 'waroffield-figurenschlacht-7q4k2/';   // muss zum Spiel passen
const MAX_BYTES = 2000;

const enc = new TextEncoder(), dec = new TextDecoder();
const txt = t => { const b = enc.encode(t); return [b.length >> 8, b.length & 255, ...b]; };
function paket(kopf, inhalt) {
  const l = []; let n = inhalt.length;
  do { let b = n % 128; n = Math.floor(n / 128); l.push(n ? b | 128 : b); } while (n);
  return new Uint8Array([kopf, ...l, ...inhalt]);
}
const passt = (filter, thema) => {
  const a = filter.split('/'), b = thema.split('/');
  return a.length === b.length && a.every((x, i) => x === '+' || x === b[i]);
};

export class Zentrale {
  constructor(ctx) { this.ctx = ctx; }

  async fetch(anfrage) {
    if (anfrage.headers.get('Upgrade') !== 'websocket') return new Response('War of Field Server läuft.');
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);                       // darf schlafen, wenn nichts passiert
    server.serializeAttachment({ abos: [], ende: null });
    return new Response(null, { status: 101, webSocket: client, headers: { 'Sec-WebSocket-Protocol': 'mqtt' } });
  }

  async senden(thema, daten, merken) {
    if (!thema.startsWith(PREFIX) || thema.length > 200 || daten.length > MAX_BYTES) return;
    if (merken) {                                           // Serverliste und Usernamen speichern
      if (daten.length) await this.ctx.storage.put('r:' + thema, daten);
      else await this.ctx.storage.delete('r:' + thema);
    }
    const p = paket(0x30, [...txt(thema), ...daten]);
    for (const ws of this.ctx.getWebSockets()) {
      const a = ws.deserializeAttachment();
      if (a && a.abos.some(f => passt(f, thema))) { try { ws.send(p); } catch (e) {} }
    }
  }

  async webSocketMessage(ws, nachricht) {
    if (typeof nachricht === 'string' || nachricht.byteLength > 4000) return;
    const d = new Uint8Array(nachricht);
    let i = 1, n = 0, m = 1, b;
    do { b = d[i++]; n += (b & 127) * m; m *= 128; } while (b & 128 && i < 5);
    const art = d[0] >> 4, k = d.subarray(i, i + n);
    let p = 0;
    const feld = () => { const l = (k[p] << 8) | k[p + 1], f = k.subarray(p + 2, p + 2 + l); p += 2 + l; return f; };
    const a = ws.deserializeAttachment();

    if (art === 1) {                                        // anmelden
      p = 6; const flags = k[p + 1]; p += 4; feld();
      if (flags & 4) { const thema = dec.decode(feld()); a.ende = [thema, dec.decode(feld())]; }
      ws.serializeAttachment(a); ws.send(paket(0x20, [0, 0]));
    } else if (art === 8) {                                 // abonnieren
      p = 2; const f = dec.decode(feld());
      if (!f.startsWith(PREFIX) || f.length > 200) return;
      if (!a.abos.includes(f) && a.abos.length < 12) { a.abos.push(f); ws.serializeAttachment(a); }
      ws.send(paket(0x90, [k[0], k[1], 0]));
      const plus = f.indexOf('+');
      const alt = await this.ctx.storage.list({ prefix: 'r:' + (plus < 0 ? f : f.slice(0, plus)), limit: 500 });
      for (const [key, daten] of alt) if (passt(f, key.slice(2))) ws.send(paket(0x31, [...txt(key.slice(2)), ...daten]));
    } else if (art === 10) {                                // abbestellen
      p = 2; const f = dec.decode(feld());
      a.abos = a.abos.filter(x => x !== f); ws.serializeAttachment(a);
    } else if (art === 3) {                                 // Nachricht
      const thema = dec.decode(feld());
      await this.senden(thema, k.slice(p), d[0] & 1);
    } else if (art === 12) ws.send(paket(0xD0, []));        // Ping
    else if (art === 14) { a.ende = null; ws.serializeAttachment(a); }
  }

  async weg(ws) {                                           // Verbindung verloren: anderen Bescheid sagen
    const a = ws.deserializeAttachment();
    if (a && a.ende) {
      const [thema, daten] = a.ende; a.ende = null; ws.serializeAttachment(a);
      await this.senden(thema, enc.encode(daten), false);
    }
  }
  async webSocketClose(ws) { await this.weg(ws); try { ws.close(); } catch (e) {} }
  async webSocketError(ws) { await this.weg(ws); }
}

export default {
  fetch(anfrage, env) {
    return env.ZENTRALE.get(env.ZENTRALE.idFromName('welt')).fetch(anfrage);
  }
};
