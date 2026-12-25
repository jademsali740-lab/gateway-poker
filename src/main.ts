import { pino } from 'pino';
import { MemoryBus, RedisBus } from './bus.ts';
import { loadConfig } from './config.ts';
import { startGateway } from './gateway.ts';
import { startTableWorker } from './table-worker.ts';

const config = loadConfig();
const log = pino({ level: config.LOG_LEVEL });
const onBusError = (err: unknown) => log.error({ err }, 'bus error');

const bus = config.REDIS_URL ? new RedisBus(config.REDIS_URL, onBusError) : new MemoryBus();
if (!config.REDIS_URL) {
  log.warn('REDIS_URL is not set: single instance mode, tables run in this process');
  await startTableWorker(bus, onBusError);
}

const gateway = await startGateway(config, bus, log);

const shutdown = async () => {
  await gateway.close();
  await bus.close();
};
process.once('SIGTERM', shutdown);
process.once('SIGINT', shutdown);
