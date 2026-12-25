import { createServer, STATUS_CODES, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import type { Duplex } from 'node:stream';
import type { Logger } from 'pino';
import { WebSocketServer } from 'ws';
import { extractToken, verifyToken, type Identity } from './auth.ts';
import type { Bus } from './bus.ts';
import type { Config } from './config.ts';
import { CloseCode, Connection, type ConnectionDeps } from './connection.ts';
import { Hub } from './hub.ts';
import { createMetrics } from './metrics.ts';
import { PlayerRateLimiter } from './rate-limiter.ts';

const MAX_MESSAGE_BYTES = 4096;
const SHUTDOWN_GRACE_MS = 5000;

export interface Gateway {
  port: number;
  close(): Promise<void>;
}

export async function startGateway(config: Config, bus: Bus, log: Logger): Promise<Gateway> {
  const metrics = createMetrics();
  const limiter = new PlayerRateLimiter(config.RATE_PER_SECOND, config.RATE_BURST);
  const connections = new Set<Connection>();
  const deps: ConnectionDeps = {
    bus,
    hub: new Hub(bus),
    limiter,
    metrics,
    log,
    maxBufferedBytes: config.MAX_BUFFERED_BYTES,
  };
  let closing = false;

  const server = createServer((req, res) => {
    handleHttp(req, res).catch((error) => {
      log.error({ err: error }, 'http request failed');
      res.writeHead(500).end();
    });
  });

  async function handleHttp(req: IncomingMessage, res: ServerResponse): Promise<void> {
    switch (req.url) {
      case '/healthz':
        res.end('ok');
        return;
      case '/readyz': {
        const ready = !closing && bus.isReady();
        res.writeHead(ready ? 200 : 503).end(ready ? 'ready' : 'not ready');
        return;
      }
      case '/metrics':
        res.setHeader('content-type', metrics.registry.contentType);
        res.end(await metrics.registry.metrics());
        return;
      default:
        res.writeHead(404).end();
    }
  }

  const wss = new WebSocketServer({
    noServer: true,
    maxPayload: MAX_MESSAGE_BYTES,
    // Never echo the token back: only the scheme name is accepted as a subprotocol.
    handleProtocols: (protocols) => (protocols.has('bearer') ? 'bearer' : false),
  });

  // Authentication happens before the upgrade: a refused client never gets a WebSocket.
  server.on('upgrade', async (req, socket, head) => {
    const onError = () => socket.destroy();
    socket.on('error', onError);

    const token = extractToken(req);
    let identity: Identity;
    try {
      if (!token) return refuse(socket, 401);
      identity = await verifyToken(token, config.JWT_SECRET);
    } catch {
      return refuse(socket, 401);
    }
    if (closing) return refuse(socket, 503);

    socket.off('error', onError);
    wss.handleUpgrade(req, socket, head, (ws) => {
      const connection = new Connection(ws, identity, deps);
      connections.add(connection);
      metrics.connections.inc();
      ws.on('close', () => {
        connections.delete(connection);
        metrics.connections.dec();
      });
    });
  });

  const heartbeat = setInterval(() => {
    for (const connection of connections) connection.heartbeat();
    limiter.sweep();
  }, config.HEARTBEAT_MS);

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(config.PORT, resolve);
  });
  const { port } = server.address() as AddressInfo;
  log.info({ port }, 'gateway listening');

  return {
    port,
    async close() {
      if (closing) return;
      closing = true;
      clearInterval(heartbeat);
      const closed = new Promise<void>((resolve) => server.close(() => resolve()));
      for (const connection of connections) connection.close(CloseCode.goingAway, 'server shutting down');
      const force = setTimeout(() => {
        for (const connection of connections) connection.terminate();
        server.closeAllConnections();
      }, SHUTDOWN_GRACE_MS);
      await closed;
      clearTimeout(force);
      log.info('gateway stopped');
    },
  };
}

function refuse(socket: Duplex, status: 401 | 503): void {
  socket.end(`HTTP/1.1 ${status} ${STATUS_CODES[status]}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
}
