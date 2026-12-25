import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { connect } from 'node:net';
import { setTimeout as wait } from 'node:timers/promises';
import { test } from 'node:test';
import { WebSocket } from 'ws';
import { MemoryBroker, RedisBroker, type Broker } from '../src/broker.ts';
import { createGateway, type GatewayOptions } from '../src/gateway.ts';
import { sign } from '../src/jwt.ts';
import { demoRouter } from '../src/services.ts';

const secret = 'test';
type Msg = Record<string, any>;

async function start(broker: Broker = new MemoryBroker(), extra: Partial<GatewayOptions> = {}) {
  const gateway = createGateway({ secret, broker, router: demoRouter(), ...extra });
  return { gateway, port: await gateway.listen(0) };
}

class Player {
  readonly socket: WebSocket;
  readonly inbox: Msg[] = [];
  readonly closed: Promise<number>;
  constructor(port: number) {
    this.socket = new WebSocket(`ws://localhost:${port}`);
    this.socket.on('message', (d) => this.inbox.push(JSON.parse(d.toString())));
    this.closed = new Promise((resolve) => this.socket.on('close', (code) => resolve(code)));
  }
  static async join(port: number, id: string) {
    const p = new Player(port);
    await new Promise((resolve) => p.socket.once('open', resolve));
    p.send({ type: 'auth', token: sign(id, secret) });
    await p.next((m) => m.type === 'ready');
    return p;
  }
  send(m: Msg) { this.socket.send(JSON.stringify(m)); }
  async next(match: (m: Msg) => boolean): Promise<Msg> {
    for (let i = 0; i < 400; i++) {
      const at = this.inbox.findIndex(match);
      if (at >= 0) return this.inbox.splice(at, 1)[0]!;
      await wait(5);
    }
    throw new Error(`Message attendu non reçu ; reçus : ${JSON.stringify(this.inbox)}`);
  }
}

test('refuse un client sans jeton valide', async () => {
  const { gateway, port } = await start(undefined, { authTimeoutMs: 50 });
  const bad = new Player(port);
  await new Promise((r) => bad.socket.once('open', r));
  bad.send({ type: 'subscribe', channel: 'table:paris' });
  assert.equal(await bad.closed, 4401);
  assert.equal(await new Player(port).closed, 4401, 'un client muet est coupé');
  await gateway.close();
});

test('diffuse une action aux abonnés de la table, et à eux seuls', async () => {
  const { gateway, port } = await start();
  const [alice, bob, eve] = await Promise.all(['alice', 'bob', 'eve'].map((id) => Player.join(port, id)));
  bob!.send({ type: 'subscribe', channel: 'table:paris' });
  eve!.send({ type: 'subscribe', channel: 'table:lyon' });
  await bob!.next((m) => m.type === 'subscribed');
  await eve!.next((m) => m.type === 'subscribed');
  alice!.send({ type: 'call', id: 1, route: 'table.action', payload: { table: 'paris', action: 'raise', amount: 300 } });
  assert.deepEqual((await alice!.next((m) => m.id === 1)).result, { accepted: true });
  const event = await bob!.next((m) => m.type === 'event');
  assert.equal(event.data.player, 'alice');
  assert.equal(event.data.amount, 300);
  assert.equal(eve!.inbox.length, 0);
  await gateway.close();
});

test('interdit le canal privé d’un autre joueur', async () => {
  const { gateway, port } = await start();
  const eve = await Player.join(port, 'eve');
  eve.send({ type: 'subscribe', id: 1, channel: 'player:alice' });
  assert.equal((await eve.next((m) => m.id === 1)).code, 'forbidden');
  eve.send({ type: 'subscribe', id: 2, channel: 'player:eve' });
  assert.equal((await eve.next((m) => m.id === 2)).type, 'subscribed');
  await gateway.close();
});

test('messages invalides : erreur claire, connexion conservée', async () => {
  const { gateway, port } = await start();
  const p = await Player.join(port, 'alice');
  p.socket.send('{oups');
  assert.equal((await p.next((m) => m.type === 'error')).code, 'bad_json');
  p.socket.send('null');
  assert.equal((await p.next((m) => m.type === 'error')).code, 'bad_request');
  p.send({ type: 'call', id: 3, route: 'inconnue' });
  assert.equal((await p.next((m) => m.id === 3)).code, 'unknown_route');
  p.send({ type: 'call', id: 4, route: 'lobby.list' });
  assert.equal((await p.next((m) => m.id === 4)).result.length, 2);
  await gateway.close();
});

test('le rate limit est partagé entre les connexions d’un joueur', async () => {
  const { gateway, port } = await start(undefined, { ratePerSecond: 0.001, burst: 3 });
  const [a, b] = await Promise.all([Player.join(port, 'alice'), Player.join(port, 'alice')]);
  for (let id = 1; id <= 3; id++) { a!.send({ type: 'call', id, route: 'lobby.list' }); await a!.next((m) => m.id === id); }
  b!.send({ type: 'call', id: 9, route: 'lobby.list' });
  assert.equal((await b!.next((m) => m.id === 9)).code, 'rate_limited');
  await gateway.close();
});

const hasRedis = spawnSync('redis-server', ['--version']).status === 0;
test('Redis : un joueur connecté à l’instance A voit une action reçue par l’instance B', { skip: !hasRedis && 'redis-server absent' }, async () => {
  const redisPort = 16399;
  const redis = spawn('redis-server', ['--port', String(redisPort), '--save', '', '--appendonly', 'no'], { stdio: 'ignore' });
  try {
    for (let i = 0; ; i++) {
      const up = await new Promise<boolean>((r) => {
        const s = connect(redisPort, '127.0.0.1', () => { s.destroy(); r(true); }).on('error', () => r(false));
      });
      if (up) break;
      if (i > 100) throw new Error('Redis ne démarre pas');
      await wait(20);
    }
    const fail = (e: Error) => { throw e; };
    const a = await start(await RedisBroker.connect('127.0.0.1', redisPort, fail));
    const b = await start(await RedisBroker.connect('127.0.0.1', redisPort, fail));
    const alice = await Player.join(a.port, 'alice');
    const bob = await Player.join(b.port, 'bob');
    alice.send({ type: 'subscribe', channel: 'table:paris' });
    await alice.next((m) => m.type === 'subscribed');
    bob.send({ type: 'call', id: 1, route: 'table.action', payload: { table: 'paris', action: 'call' } });
    assert.equal((await alice.next((m) => m.type === 'event')).data.player, 'bob');
    await a.gateway.close();
    await b.gateway.close();
  } finally {
    redis.kill();
  }
});
