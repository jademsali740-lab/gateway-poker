/** Test de charge : ACTIONS actions/s, chacune diffusée aux SEATS joueurs de sa table. */
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { WebSocket } from 'ws';
import { sign } from '../src/jwt.ts';

const env = (name: string, fallback: number) => Number(process.env[name] ?? fallback);
const PLAYERS = env('PLAYERS', 300), SEATS = env('SEATS', 6), ACTIONS = env('ACTIONS', 2000), SECONDS = env('SECONDS', 10);
const PORT = env('PORT', 18080);
const server = spawn(process.execPath, ['src/main.ts'], {
  env: { ...process.env, PORT: String(PORT), JWT_SECRET: 'load', RATE: '100000', BURST: '100000' },
  stdio: ['ignore', 'pipe', 'inherit'],
});
await once(server.stdout!, 'data');

let events = 0, results = 0, errors = 0, measuring = false;
const latencies: number[] = [];
const players = await Promise.all(Array.from({ length: PLAYERS }, async (_, i) => {
  const table = `t${Math.floor(i / SEATS)}`;
  const socket = new WebSocket(`ws://localhost:${PORT}`);
  await once(socket, 'open');
  socket.send(JSON.stringify({ type: 'auth', token: sign(`p${i}`, 'load') }));
  socket.send(JSON.stringify({ type: 'subscribe', channel: `table:${table}` }));
  await new Promise<void>((resolve) => socket.on('message', (data) => {
    const m = JSON.parse(data.toString());
    if (m.type === 'subscribed') resolve();
    else if (m.type === 'error') errors++;
    else if (m.type === 'result') { if (measuring) results++; }
    else if (m.type === 'event' && measuring) { events++; latencies.push(performance.now() - m.data.sentAt); }
  }));
  return { socket, table };
}));

measuring = true;
const start = performance.now();
let sent = 0;
await new Promise<void>((resolve) => {
  const timer = setInterval(() => {
    const elapsed = performance.now() - start;
    if (elapsed >= SECONDS * 1000) { clearInterval(timer); return resolve(); }
    for (const due = Math.floor((elapsed / 1000) * ACTIONS); sent < due; sent++) {
      const p = players[sent % PLAYERS]!;
      p.socket.send(JSON.stringify({ type: 'call', id: sent, route: 'table.action', payload: { table: p.table, action: 'call', sentAt: performance.now() } }));
    }
  }, 5);
});
const duration = (performance.now() - start) / 1000;
await new Promise((r) => setTimeout(r, 1000));
latencies.sort((a, b) => a - b);
const pct = (q: number) => `${latencies[Math.floor(latencies.length * q)]?.toFixed(1)} ms`;
console.log(`Broker              ${process.env.REDIS_HOST ? 'Redis' : 'mémoire'}`);
console.log(`Joueurs             ${PLAYERS} (${SEATS} par table)`);
console.log(`Actions reçues      ${Math.round(sent / duration)} msg/s`);
console.log(`Messages envoyés    ${Math.round((events + results) / duration)} msg/s`);
console.log(`Événements perdus   ${sent * SEATS - events}`);
console.log(`Erreurs             ${errors}`);
console.log(`Latence p50 / p99   ${pct(0.5)} / ${pct(0.99)}`);
server.kill();
process.exit(errors || sent * SEATS !== events ? 1 : 0);
