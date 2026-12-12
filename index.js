/**
 * VLESS over WebSocket server.
 *
 * Designed for PaaS hosting that terminates TLS in front of the app:
 *   client --wss://host/WS_PATH--> this server --> raw TCP target
 *
 * Env:
 *   PORT      listening port (default 8080)
 *   UUID      client UUID (required, else falls back to the configured default)
 *   WS_PATH   upgrade path (default /ws-proxy)
 */
'use strict';

const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const UUID = (process.env.UUID || '75d0371a-2afa-42d9-a42d-9c7f519e04f1').toLowerCase();
const WS_PATH = process.env.WS_PATH || '/ws-proxy';
const PORT = Number(process.env.PORT) || 8080;
const CONNECT_TIMEOUT_MS = 10000;

if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(UUID)) {
  console.error('[fatal] UUID is not a valid v4-shaped uuid:', UUID);
  process.exit(1);
}
const UUID_BYTES = Buffer.from(UUID.replace(/-/g, ''), 'hex');

/* ------------------------------ HTTP surface ------------------------------ */

const server = http.createServer((req, res) => {
  // Anything that is not the websocket path just looks like a boring web app.
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('ok');
});

server.on('clientError', (err, socket) => {
  try { socket.destroy(); } catch (_) { /* ignore */ }
});

/* --------------------------- websocket upgrade ---------------------------- */

const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024 * 1024 });

server.on('upgrade', (req, socket, head) => {
  let path = '/';
  try {
    path = new URL(req.url, 'http://placeholder').pathname;
  } catch (_) {
    path = '/';
  }
  if (path !== WS_PATH) {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit('connection', ws, req);
  });
});

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  new VlessSession(ws).start();
});

/* ------------------------------ VLESS session ----------------------------- */

class VlessSession {
  constructor(ws) {
    this.ws = ws;
    this.buf = Buffer.alloc(0);
    this.state = 'header'; // header -> connecting -> piping -> closed
    this.remote = null;
    this.timer = null;
  }

  start() {
    this.ws.on('message', (data) => {
      const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
      this.onData(chunk);
    });
    this.ws.on('close', () => this.shutdown());
    this.ws.on('error', () => this.shutdown());
  }

  onData(chunk) {
    if (this.state === 'closed') return;

    if (this.state === 'piping') {
      if (this.remote && !this.remote.destroyed) this.remote.write(chunk);
      return;
    }

    if (this.state === 'header') {
      this.buf = Buffer.concat([this.buf, chunk]);
      const parsed = parseRequest(this.buf);
      if (parsed === null) return;          // need more bytes
      if (parsed.error) {
        this.ws.close(1008, parsed.error);
        return;
      }
      this.buf = Buffer.alloc(0);
      this.connect(parsed);
      return;
    }

    // state === 'connecting': buffer until the tcp socket is up
    this.buf = Buffer.concat([this.buf, chunk]);
  }

  connect(parsed) {
    this.state = 'connecting';
    const remote = net.connect({ host: parsed.host, port: parsed.port });
    this.remote = remote;

    this.timer = setTimeout(() => {
      if (this.state !== 'piping') {
        remote.destroy();
        this.ws.close(1011, 'connect timeout');
      }
    }, CONNECT_TIMEOUT_MS);

    remote.once('connect', () => {
      if (this.state === 'closed') { remote.destroy(); return; }
      clearTimeout(this.timer);
      this.timer = null;
      this.state = 'piping';

      // VLESS response: [version=0][addon-length=0]
      this.send(Buffer.from([0x00, 0x00]));

      if (parsed.rest.length > 0) remote.write(parsed.rest);
      if (this.buf.length > 0) {
        remote.write(this.buf);
        this.buf = Buffer.alloc(0);
      }
    });

    remote.on('data', (d) => {
      if (this.state !== 'piping') return;
      this.send(d);
    });

    remote.on('drain', () => this.ws.resume && this.ws.resume());

    remote.on('error', () => {
      // target unreachable / reset: rap the tunnel shut
      this.shutdown();
    });

    remote.on('close', () => this.shutdown());
  }

  send(data) {
    if (this.ws.readyState !== this.ws.OPEN) return;
    if (this.ws.bufferedAmount > 4 * 1024 * 1024) {
      // crude backpressure: pause the remote side instead of buffering forever
      if (this.remote && !this.remote.destroyed) this.remote.pause();
      const wait = () => {
        if (this.ws.readyState !== this.ws.OPEN) return;
        if (this.ws.bufferedAmount > 1024 * 1024) return setTimeout(wait, 20);
        if (this.remote && !this.remote.destroyed) this.remote.resume();
      };
      setTimeout(wait, 20);
    }
    this.ws.send(data, { binary: true });
  }

  shutdown() {
    if (this.state === 'closed') return;
    this.state = 'closed';
    if (this.timer) { clearTimeout(this.timer); this.timer = null; }
    if (this.remote && !this.remote.destroyed) this.remote.destroy();
    this.remote = null;
    try {
      if (this.ws.readyState === this.ws.OPEN) this.ws.close();
    } catch (_) { /* ignore */ }
  }
}

/* --------------------------- VLESS request parser -------------------------- */

/**
 * Parse a VLESS request header.
 * Returns null when more bytes are needed, {error} when malformed,
 * or {host, port, rest}.
 *
 * +-----+--------+---------+---------+--------+-----------+----------+
 * | ver |  uuid  | opt len | command |  port  | addr type |  addr    |
 * | 1B  |  16B   |   1B    |   1B    |   2B   |    1B     | variable |
 * +-----+--------+---------+---------+--------+-----------+----------+
 */
function parseRequest(buf) {
  let i = 0;

  if (buf.length < 1 + 16 + 1) return null;

  const ver = buf[i];
  i += 1;

  const uuid = buf.subarray(i, i + 16);
  i += 16;

  const optLen = buf[i];
  i += 1;

  if (buf.length < i + optLen + 4) return null;
  i += optLen;

  const command = buf[i];
  i += 1;

  const port = buf.readUInt16BE(i);
  i += 2;

  const atyp = buf[i];
  i += 1;

  let host = null;

  if (atyp === 1) {                       // IPv4
    if (buf.length < i + 4) return null;
    host = Array.from(buf.subarray(i, i + 4)).join('.');
    i += 4;
  } else if (atyp === 2) {                // domain
    if (buf.length < i + 1) return null;
    const len = buf[i];
    i += 1;
    if (buf.length < i + len) return null;
    host = buf.subarray(i, i + len).toString('utf8');
    i += len;
  } else if (atyp === 3) {                // IPv6
    if (buf.length < i + 16) return null;
    const parts = [];
    for (let k = 0; k < 16; k += 2) parts.push(buf.readUInt16BE(i + k).toString(16));
    host = parts.join(':');
    i += 16;
  } else {
    return { error: 'bad addr type' };
  }

  if (ver !== 0) return { error: 'bad version' };
  if (!uuid.equals(UUID_BYTES)) return { error: 'bad uuid' };
  if (command !== 1) return { error: 'unsupported command' };  // TCP only
  if (!port) return { error: 'bad port' };
  if (!host) return { error: 'bad host' };

  return { host, port, rest: buf.subarray(i) };
}

/* --------------------------------- boot ---------------------------------- */

server.listen(PORT, '0.0.0.0', () => {
  console.log('[vless-ws] listening on 0.0.0.0:%d  path=%s', PORT, WS_PATH);
  console.log('[vless-ws] uuid=%s', UUID);
});

for (const sig of ['SIGTERM', 'SIGINT']) {
  process.on(sig, () => {
    console.log('[vless-ws] %s received, closing', sig);
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 5000).unref();
  });
}
