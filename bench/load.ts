/**
 * Open-loop load test: actions are sent at a fixed rate whatever the answers do, and
 * latency counts from the moment an action was due, so a stall is not hidden.
 * Usage: npm run bench -- [actionsPerSecond] [tables] [seconds]
 */
import { once } from 'node:events';
import { availableParallelism } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { pino } from 'pino';
import { WebSocket } from 'ws';
import { signToken } from '../src/auth.ts';
import { MemoryBus } from '../src/bus.ts';
import { loadConfig } from '../src/config.ts';
import { startGateway } from '../src/gateway.ts';
import { startTableWorker } from '../src/table-worker.ts';

const [rate = 3000, tables = 100, seconds = 10] = process.argv.slice(2).map(Number);
const SEATS = 6;
const TICK_MS = 5;
const JWT_SECRET = 'bench-secret-only-used-on-localhost';

const bus = new MemoryBus();
await startTableWorker(bus, console.error);
const config = loadConfig({ JWT_SECRET, PORT: '0', RATE_PER_SECOND: '100000', RATE_BURST: '100000' });
const gateway = await startGateway(config, bus, pino({ level: 'silent' }));

const latencies: number[] = [];
const counts = { ok: 0, events: 0, errors: 0 };
/** The due time of each action travels in the bet amount, in microseconds. */
const nowMicros = () => Math.round(performance.now() * 1000);

const players: { socket: WebSocket; tableId: string }[] = [];
for (let seat = 0; seat < SEATS; seat++) {
  for (let table = 0; table < tables; table++) {
    const token = await signToken(`p${seat}-${table}`, JWT_SECRET);
    const socket = new WebSocket(`ws://127.0.0.1:${gateway.port}`, ['bearer', token]);
    await once(socket, 'open');
    const tableId = `t${table}`;
    socket.send(JSON.stringify({ type: 'join', id: 'join', tableId }));
    await once(socket, 'message');
    socket.on('message', (data) => {
      const message = JSON.parse(data.toString());
      if (message.type === 'event') {
        counts.events++;
        latencies.push((nowMicros() - message.action.amount) / 1000);
      } else if (message.type === 'ok') counts.ok++;
      else counts.errors++;
    });
    players.push({ socket, tableId });
  }
}

const total = rate * seconds;
const startedAt = nowMicros();
let sent = 0;
while (sent < total) {
  const due = Math.min(total, Math.floor(((nowMicros() - startedAt) / 1e6) * rate));
  for (; sent < due; sent++) {
    const { socket, tableId } = players[sent % players.length]!;
    const amount = startedAt + Math.round((sent / rate) * 1e6);
    socket.send(JSON.stringify({ type: 'act', id: `${sent}`, tableId, action: { kind: 'bet', amount } }));
  }
  await sleep(TICK_MS);
}

const expected = total * SEATS;
const deadline = performance.now() + 10_000;
while ((counts.events < expected || counts.ok < total) && performance.now() < deadline) await sleep(5);
const elapsed = (nowMicros() - startedAt) / 1e6;

latencies.sort((a, b) => a - b);
const percentile = (p: number) => `${latencies[Math.floor((latencies.length - 1) * p)]?.toFixed(1)} ms`;
console.table({
  'CPU cores': availableParallelism(),
  connections: players.length,
  'target actions/s': rate,
  'actions/s': Math.round(total / elapsed),
  'messages delivered/s': Math.round((counts.events + counts.ok) / elapsed),
  'events lost': expected - counts.events,
  errors: counts.errors,
  p50: percentile(0.5),
  p99: percentile(0.99),
});
for (const { socket } of players) socket.terminate();
await gateway.close();
