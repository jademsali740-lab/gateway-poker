import { once } from 'node:events';
import { SignJWT, UnsecuredJWT } from 'jose';
import { pino } from 'pino';
import { afterEach, beforeEach, describe, expect, test } from 'vitest';
import { WebSocket } from 'ws';
import { signToken } from '../src/auth.ts';
import { MemoryBus } from '../src/bus.ts';
import { loadConfig } from '../src/config.ts';
import { startGateway, type Gateway } from '../src/gateway.ts';
import { channels } from '../src/protocol.ts';
import { startTableWorker } from '../src/table-worker.ts';
import { Client, SECRET } from './client.ts';

const log = pino({ level: 'silent' });
let bus: MemoryBus;
let gateways: Gateway[];

const start = async (env: Record<string, string> = {}) => {
  const gateway = await startGateway(loadConfig({ JWT_SECRET: SECRET, PORT: '0', ...env }), bus, log);
  gateways.push(gateway);
  return gateway;
};

beforeEach(async () => {
  bus = new MemoryBus();
  gateways = [];
  await startTableWorker(bus, (error) => { throw error; });
});
afterEach(() => Promise.all(gateways.map((g) => g.close())));

describe('authentication', () => {
  const statusFor = async (port: number, headers: Record<string, string>) => {
    const socket = new WebSocket(`ws://127.0.0.1:${port}`, { headers });
    socket.on('error', () => {});
    const [, response] = await once(socket, 'unexpected-response');
    socket.terminate();
    return response.statusCode;
  };

  test('refuses missing, forged, expired and unsigned tokens', async () => {
    const { port } = await start();
    const tokens = [
      await signToken('alice', 'another-secret-that-is-long-enough'),
      await signToken('alice', SECRET, '-1s'),
      new UnsecuredJWT().setSubject('alice').setExpirationTime('1h').encode(),
      await new SignJWT().setProtectedHeader({ alg: 'HS256' }).setSubject('alice').sign(new TextEncoder().encode(SECRET)),
    ];
    expect(await statusFor(port, {})).toBe(401);
    for (const token of tokens) expect(await statusFor(port, { authorization: `Bearer ${token}` })).toBe(401);
  });

  test('accepts a token sent as a subprotocol, without echoing it', async () => {
    const { port } = await start();
    const socket = new WebSocket(`ws://127.0.0.1:${port}`, ['bearer', await signToken('alice', SECRET)]);
    await once(socket, 'open');
    expect(socket.protocol).toBe('bearer');
  });

  test('disconnects when the token expires', async () => {
    const { port } = await start();
    const alice = await Client.connect(port, 'alice', '2s');
    expect(await alice.closeCode()).toBe(4001);
  });
});

describe('routing', () => {
  test('players on different instances share a table', async () => {
    const [g1, g2] = [await start(), await start()];
    const alice = await Client.connect(g1.port, 'alice');
    const bob = await Client.connect(g2.port, 'bob');
    await Promise.all([alice.join('t1'), bob.join('t1')]);

    alice.send({ type: 'act', id: '1', tableId: 't1', action: { kind: 'raise', amount: 200 } });
    const expected = { seq: 1, playerId: 'alice', action: { kind: 'raise', amount: 200 } };
    expect(await bob.waitFor({ type: 'event' })).toMatchObject(expected);
    expect(await alice.waitFor({ type: 'event' })).toMatchObject(expected);
  });

  test('a player only receives events from joined tables', async () => {
    const { port } = await start();
    const alice = await Client.connect(port, 'alice');
    const bob = await Client.connect(port, 'bob');
    await Promise.all([alice.join('t1'), bob.join('t2')]);
    alice.send({ type: 'act', id: '1', tableId: 't1', action: { kind: 'check' } });
    await alice.waitFor({ type: 'event' });
    await bob.join('t3');
    expect(bob.messages.filter((m) => m.type === 'event')).toEqual([]);
  });

  test('private messages reach their player only', async () => {
    const { port } = await start();
    const alice = await Client.connect(port, 'alice');
    const bob = await Client.connect(port, 'bob');
    await Promise.all([alice.join('t1'), bob.join('t1')]);
    await bus.publish(channels.player('alice'), JSON.stringify({ type: 'hole_cards', cards: ['As', 'Ah'] }));
    await alice.waitFor({ type: 'hole_cards' });
    await bob.join('t2');
    expect(bob.messages.some((m) => m.type === 'hole_cards')).toBe(false);
  });

  test('join and act can be sent without waiting for the answer', async () => {
    const { port } = await start();
    const alice = await Client.connect(port, 'alice');
    alice.send({ type: 'join', id: '1', tableId: 't1' });
    alice.send({ type: 'act', id: '2', tableId: 't1', action: { kind: 'call' } });
    await alice.waitFor({ type: 'event', seq: 1 });
  });

  test('refuses an action on a table that was not joined, or was left', async () => {
    const { port } = await start();
    const alice = await Client.connect(port, 'alice');
    const act = (id: string) => alice.send({ type: 'act', id, tableId: 't1', action: { kind: 'fold' } });
    act('1');
    await alice.waitFor({ type: 'error', id: '1', code: 'not_joined' });
    await alice.join('t1');
    alice.send({ type: 'leave', id: '2', tableId: 't1' });
    act('3');
    await alice.waitFor({ type: 'error', id: '3', code: 'not_joined' });
  });

  test('reports when no table service is listening', async () => {
    bus = new MemoryBus();
    const { port } = await start();
    const alice = await Client.connect(port, 'alice');
    await alice.join('t1');
    alice.send({ type: 'act', id: '1', tableId: 't1', action: { kind: 'fold' } });
    await alice.waitFor({ type: 'error', id: '1', code: 'table_unavailable' });
  });
});

describe('protection', () => {
  test.each([
    ['not JSON', 'nope'],
    ['unknown type', { type: 'cheat', id: '1' }],
    ['negative bet', { type: 'act', id: '1', tableId: 't1', action: { kind: 'bet', amount: -5 } }],
    ['bet without amount', { type: 'act', id: '1', tableId: 't1', action: { kind: 'bet' } }],
    ['spoofed player', { type: 'act', id: '1', tableId: 't1', playerId: 'bob', action: { kind: 'fold' } }],
  ])('refuses an invalid message: %s', async (_name, message) => {
    const { port } = await start();
    const alice = await Client.connect(port, 'alice');
    alice.send(message);
    await alice.waitFor({ type: 'error', code: 'invalid_message' });
  });

  test('the rate limit follows the player across connections', async () => {
    const { port } = await start({ RATE_BURST: '3', RATE_PER_SECOND: '0.001' });
    const first = await Client.connect(port, 'alice');
    for (const table of ['t1', 't2', 't3']) await first.join(table);
    const second = await Client.connect(port, 'alice');
    second.send({ type: 'join', id: '1', tableId: 't1' });
    await second.waitFor({ type: 'error', code: 'rate_limited' });
    const bob = await Client.connect(port, 'bob');
    await bob.join('t1');
  });

  test('disconnects a client that keeps flooding', async () => {
    const { port } = await start({ RATE_BURST: '1', RATE_PER_SECOND: '0.001' });
    const alice = await Client.connect(port, 'alice');
    const code = alice.closeCode();
    for (let i = 0; i < 200; i++) alice.send('x');
    expect(await code).toBe(1008);
  });

  test('drops a client that stops reading', async () => {
    const { port } = await start({ MAX_BUFFERED_BYTES: '100000' });
    const alice = await Client.connect(port, 'alice');
    await alice.join('t1');
    alice.socket.pause();
    const payload = JSON.stringify({ type: 'event', padding: 'x'.repeat(100_000) });
    await expect
      .poll(() => bus.publish(channels.table('t1'), payload), { interval: 1, timeout: 4000 })
      .toBe(0);
    alice.socket.terminate();
  });

  test('drops a client that does not answer pings', async () => {
    const { port } = await start({ HEARTBEAT_MS: '50' });
    const token = await signToken('alice', SECRET);
    const socket = new WebSocket(`ws://127.0.0.1:${port}`, ['bearer', token], { autoPong: false });
    const [code] = await once(socket, 'close');
    expect(code).toBe(1006);
  });
});

describe('operations', () => {
  test('exposes health, readiness and metrics', async () => {
    const { port } = await start();
    await Client.connect(port, 'alice');
    const get = (path: string) => fetch(`http://127.0.0.1:${port}${path}`);
    expect((await get('/healthz')).status).toBe(200);
    expect((await get('/readyz')).status).toBe(200);
    expect(await (await get('/metrics')).text()).toContain('gateway_connections 1');
    expect((await get('/unknown')).status).toBe(404);
  });

  test('closes connections cleanly on shutdown', async () => {
    const gateway = await start();
    const alice = await Client.connect(gateway.port, 'alice');
    const code = alice.closeCode();
    await gateway.close();
    expect(await code).toBe(1001);
  });

  test('refuses to start with a short secret', () => {
    expect(() => loadConfig({ JWT_SECRET: 'dev' })).toThrow('at least 32 characters');
  });
});
