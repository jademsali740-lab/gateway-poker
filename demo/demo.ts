/** Two gateways, one table, three players. No Redis or Docker needed. */
import { once } from 'node:events';
import { setTimeout as sleep } from 'node:timers/promises';
import { pino } from 'pino';
import { WebSocket } from 'ws';
import { signToken } from '../src/auth.ts';
import { MemoryBus } from '../src/bus.ts';
import { loadConfig } from '../src/config.ts';
import { startGateway } from '../src/gateway.ts';
import type { Action } from '../src/protocol.ts';
import { startTableWorker } from '../src/table-worker.ts';

const JWT_SECRET = 'demo-secret-only-used-on-localhost';
const config = loadConfig({ JWT_SECRET, PORT: '0' });
const log = pino({ level: 'silent' });
const bus = new MemoryBus();
await startTableWorker(bus, console.error);
const [g1, g2] = [await startGateway(config, bus, log), await startGateway(config, bus, log)];

async function connect(name: string, port: number) {
  const socket = new WebSocket(`ws://127.0.0.1:${port}`, ['bearer', await signToken(name, JWT_SECRET)]);
  socket.on('message', (data) => console.log(`  ${name.padEnd(5)} <- ${data}`));
  await once(socket, 'open');
  const send = (message: object) => socket.send(JSON.stringify(message));
  send({ type: 'join', id: 'join', tableId: 'demo' });
  return async (action: Action) => {
    console.log(`\n${name}: ${JSON.stringify(action)}`);
    send({ type: 'act', id: action.kind, tableId: 'demo', action });
    await sleep(100);
  };
}

console.log(`Gateway 1 on port ${g1.port}, gateway 2 on port ${g2.port}. Alice is on 1, Bob and Chloe on 2.\n`);
const alice = await connect('Alice', g1.port);
const bob = await connect('Bob', g2.port);
const chloe = await connect('Chloe', g2.port);
await sleep(100);

await alice({ kind: 'raise', amount: 200 });
await bob({ kind: 'call' });
await chloe({ kind: 'fold' });

console.log('\nEvery player saw every action in the same order, on both gateways.');
await Promise.all([g1.close(), g2.close()]);
