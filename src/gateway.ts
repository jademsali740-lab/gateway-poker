import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { WebSocketServer, type WebSocket } from 'ws';
import type { Broker } from './broker.ts';
import { verify } from './jwt.ts';
import { RateLimiter } from './rate-limiter.ts';
import { ClientError, type Router } from './router.ts';

export interface GatewayOptions {
  secret: string;
  broker: Broker;
  router: Router;
  ratePerSecond?: number;
  burst?: number;
  authTimeoutMs?: number;
  heartbeatMs?: number;
  /** Au-delà, le client est trop lent : on le coupe au lieu de saturer la mémoire. */
  maxBufferedBytes?: number;
  maxSubscriptions?: number;
}

interface Client { socket: WebSocket; playerId: string | null; expiresAt: number; channels: Set<string>; alive: boolean }

export const CLOSE = { unauthorized: 4401, tooSlow: 4408 } as const;

export function createGateway(options: GatewayOptions) {
  const {
    secret, broker, router, ratePerSecond = 20, burst = 40, authTimeoutMs = 5000,
    heartbeatMs = 30_000, maxBufferedBytes = 1_000_000, maxSubscriptions = 50,
  } = options;
  const limiter = new RateLimiter(ratePerSecond, burst);
  const clients = new Set<Client>();
  const subscribers = new Map<string, Set<Client>>();
  const metrics = { received: 0, delivered: 0, rateLimited: 0, slowClients: 0, errors: 0 };

  const http = createServer((req, res) => {
    if (req.url === '/health') return void res.end('ok');
    if (req.url === '/metrics') {
      res.setHeader('content-type', 'text/plain; version=0.0.4');
      const lines = Object.entries(metrics).map(([k, v]) => `gateway_${k.replace(/[A-Z]/g, (c) => `_${c.toLowerCase()}`)}_total ${v}`);
      return void res.end(`${lines.join('\n')}\ngateway_connections ${clients.size}\n`);
    }
    res.statusCode = 404;
    res.end();
  });
  const wss = new WebSocketServer({ server: http, maxPayload: 16 * 1024, perMessageDeflate: false });

  function sendRaw(client: Client, text: string) {
    if (client.socket.readyState !== client.socket.OPEN) return;
    if (client.socket.bufferedAmount > maxBufferedBytes) {
      metrics.slowClients++;
      client.socket.close(CLOSE.tooSlow, 'client trop lent');
      setTimeout(() => client.socket.terminate(), 1000).unref();
      return;
    }
    client.socket.send(text);
    metrics.delivered++;
  }
  const send = (client: Client, message: object) => sendRaw(client, JSON.stringify(message));

  // Un seul abonnement Redis par canal et par instance, puis diffusion locale.
  // Le message n'est sérialisé qu'une fois, quel que soit le nombre de joueurs.
  broker.onMessage((channel, message) => {
    const targets = subscribers.get(channel);
    if (!targets) return;
    const text = `{"type":"event","channel":${JSON.stringify(channel)},"data":${message}}`;
    for (const client of targets) sendRaw(client, text);
  });

  const publish = (channel: string, data: unknown) => broker.publish(channel, JSON.stringify(data));

  /** Une table est publique ; un canal player:<id> (cartes privées) n'est lisible que par ce joueur. */
  function canSubscribe(client: Client, channel: string) {
    return /^table:[\w-]{1,32}$/.test(channel) || channel === `player:${client.playerId}`;
  }

  async function subscribe(client: Client, channel: string) {
    if (!canSubscribe(client, channel)) throw new ClientError('forbidden', 'Canal interdit');
    if (client.channels.has(channel)) return;
    if (client.channels.size >= maxSubscriptions) throw new ClientError('too_many_subscriptions', 'Trop de canaux');
    client.channels.add(channel);
    const existing = subscribers.get(channel);
    if (existing) { existing.add(client); return; }
    subscribers.set(channel, new Set([client]));
    await broker.subscribe(channel);
  }

  function leave(client: Client, channel: string) {
    if (!client.channels.delete(channel)) return;
    const set = subscribers.get(channel);
    set?.delete(client);
    if (set?.size === 0) {
      subscribers.delete(channel);
      broker.unsubscribe(channel).catch(() => metrics.errors++);
    }
  }

  async function handle(client: Client, raw: string) {
    let id: unknown;
    try {
      let message: Record<string, unknown>;
      try { message = JSON.parse(raw); } catch { throw new ClientError('bad_json', 'JSON invalide'); }
      if (typeof message !== 'object' || message === null) throw new ClientError('bad_request', 'Objet attendu');
      id = message.id;

      if (client.playerId === null) {
        const claims = message.type === 'auth' && typeof message.token === 'string' ? verify(message.token, secret) : null;
        if (!claims) return client.socket.close(CLOSE.unauthorized, 'non authentifié');
        client.playerId = claims.sub;
        client.expiresAt = claims.exp * 1000;
        return send(client, { type: 'ready', playerId: claims.sub });
      }
      if (Date.now() >= client.expiresAt) return client.socket.close(CLOSE.unauthorized, 'jeton expiré');
      if (!limiter.take(client.playerId)) {
        metrics.rateLimited++;
        throw new ClientError('rate_limited', 'Trop de messages');
      }

      const channel = String(message.channel);
      switch (message.type) {
        case 'subscribe': await subscribe(client, channel); return send(client, { type: 'subscribed', id, channel });
        case 'unsubscribe': leave(client, channel); return send(client, { type: 'unsubscribed', id, channel });
        case 'call': {
          const result = await router.call(String(message.route), message.payload, { playerId: client.playerId, publish });
          return send(client, { type: 'result', id, result });
        }
        default: throw new ClientError('unknown_type', 'Type de message inconnu');
      }
    } catch (error) {
      const known = error instanceof ClientError;
      if (!known) { metrics.errors++; console.error(error); }
      send(client, { type: 'error', id, code: known ? error.code : 'internal', message: known ? error.message : 'Erreur interne' });
    }
  }

  wss.on('connection', (socket) => {
    const client: Client = { socket, playerId: null, expiresAt: 0, channels: new Set(), alive: true };
    clients.add(client);
    const authTimer = setTimeout(() => {
      if (client.playerId === null) socket.close(CLOSE.unauthorized, 'délai dépassé');
    }, authTimeoutMs);
    socket.on('message', (data) => { metrics.received++; void handle(client, data.toString()); });
    socket.on('pong', () => { client.alive = true; });
    socket.on('error', () => socket.terminate());
    socket.on('close', () => {
      clearTimeout(authTimer);
      clients.delete(client);
      for (const channel of [...client.channels]) leave(client, channel);
    });
  });

  // Détecte les connexions mortes (réseau mobile coupé, par exemple).
  const heartbeat = setInterval(() => {
    for (const client of clients) {
      if (!client.alive) { client.socket.terminate(); continue; }
      client.alive = false;
      client.socket.ping();
    }
    limiter.sweep();
  }, heartbeatMs);
  heartbeat.unref();

  return {
    metrics,
    listen: (port: number) => new Promise<number>((resolve, reject) => {
      http.once('error', reject);
      http.listen(port, () => resolve((http.address() as AddressInfo).port));
    }),
    async close() {
      clearInterval(heartbeat);
      for (const client of clients) client.socket.close(1001, 'redémarrage');
      const force = setTimeout(() => { for (const client of clients) client.socket.terminate(); }, 1000);
      await new Promise<void>((resolve) => { wss.close(); http.close(() => resolve()); });
      clearTimeout(force);
      broker.close();
    },
  };
}
