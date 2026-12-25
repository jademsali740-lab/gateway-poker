import { pino } from 'pino';
import { RedisBus } from './bus.ts';
import { startTableWorker } from './table-worker.ts';

const log = pino({ level: process.env.LOG_LEVEL ?? 'info' });
const url = process.env.REDIS_URL;
if (!url) throw new Error('REDIS_URL is required');

const onError = (err: unknown) => log.error({ err }, 'bus error');
const bus = new RedisBus(url, onError);
await startTableWorker(bus, onError);
log.info('table service ready');

const shutdown = () => bus.close();
process.once('SIGTERM', shutdown);
process.once('SIGINT', shutdown);
