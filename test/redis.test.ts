import { randomUUID } from 'node:crypto';
import { pino } from 'pino';
import { describe, expect, test } from 'vitest';
import { RedisBus } from '../src/bus.ts';
import { loadConfig } from '../src/config.ts';
import { startGateway } from '../src/gateway.ts';
import { startTableWorker } from '../src/table-worker.ts';
import { Client, SECRET } from './client.ts';

const url = process.env.REDIS_URL;
const fail = (error: unknown) => { throw error; };

// Runs in CI. Locally: REDIS_URL=redis://localhost:6379 npm test
describe.skipIf(!url)('with a real Redis', () => {
  test('two gateways and a table service, each with its own connections', async () => {
    const buses = [1, 2, 3].map(() => new RedisBus(url!, fail));
    await expect.poll(() => buses.every((bus) => bus.isReady())).toBe(true);
    await startTableWorker(buses[2]!, fail);
    const config = loadConfig({ JWT_SECRET: SECRET, PORT: '0' });
    const gateways = await Promise.all(buses.slice(0, 2).map((b) => startGateway(config, b, pino({ level: 'silent' }))));

    const table = randomUUID();
    const alice = await Client.connect(gateways[0]!.port, 'alice');
    const bob = await Client.connect(gateways[1]!.port, 'bob');
    await Promise.all([alice.join(table), bob.join(table)]);
    for (let i = 1; i <= 10; i++) {
      alice.send({ type: 'act', id: `${i}`, tableId: table, action: { kind: 'check' } });
    }
    await bob.waitFor({ type: 'event', seq: 10 });
    expect(bob.messages.filter((m) => m.type === 'event').map((m) => m.seq)).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);

    await Promise.all(gateways.map((g) => g.close()));
    await Promise.all(buses.map((b) => b.close()));
  });

  test('subscribing again right after unsubscribing keeps the channel', async () => {
    const bus = new RedisBus(url!, fail);
    await expect.poll(() => bus.isReady()).toBe(true);
    const channel = randomUUID();
    const received: string[] = [];
    (await bus.subscribe(channel, () => {}))();
    await bus.subscribe(channel, (payload) => received.push(payload));
    expect(await bus.publish(channel, 'x')).toBe(1);
    await expect.poll(() => received).toEqual(['x']);
    await bus.close();
  });
});
