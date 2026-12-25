import { MemoryBroker, RedisBroker } from './broker.ts';
import { createGateway } from './gateway.ts';
import { sign } from './jwt.ts';
import { demoRouter } from './services.ts';

const { PORT = '8080', JWT_SECRET, REDIS_HOST, REDIS_PORT = '6379', RATE = '20', BURST = '40' } = process.env;
if (!JWT_SECRET) {
  console.error('Variable JWT_SECRET manquante. Exemple : JWT_SECRET=dev npm start');
  process.exit(1);
}
// Si Redis tombe, l'instance s'arrête et l'orchestrateur la relance : mieux qu'une gateway muette.
const fatal = (error: Error) => { console.error('Redis indisponible :', error.message); process.exit(1); };
const broker = REDIS_HOST
  ? await RedisBroker.connect(REDIS_HOST, Number(REDIS_PORT), fatal).catch((e) => fatal(e) as never)
  : new MemoryBroker();
const gateway = createGateway({
  secret: JWT_SECRET, broker, router: demoRouter(), ratePerSecond: Number(RATE), burst: Number(BURST),
});
const port = await gateway.listen(Number(PORT));
console.log(`Gateway prête sur ws://localhost:${port} (${REDIS_HOST ? 'Redis' : 'mémoire'})`);
if (process.env.DEMO_TOKEN) console.log(`Jeton de test : ${sign('alice', JWT_SECRET)}`);
for (const signal of ['SIGTERM', 'SIGINT'] as const) process.once(signal, () => void gateway.close().then(() => process.exit(0)));
