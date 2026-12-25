import { collectDefaultMetrics, Counter, Gauge, Registry } from 'prom-client';

export function createMetrics() {
  const registry = new Registry();
  const registers = [registry];
  collectDefaultMetrics({ register: registry });
  return {
    registry,
    connections: new Gauge({ name: 'gateway_connections', help: 'Open connections', registers }),
    received: new Counter({ name: 'gateway_messages_received_total', help: 'Messages from clients', registers }),
    sent: new Counter({ name: 'gateway_messages_sent_total', help: 'Messages to clients', registers }),
    errors: new Counter({
      name: 'gateway_errors_total',
      help: 'Errors returned to clients',
      labelNames: ['code'],
      registers,
    }),
    slowConsumers: new Counter({
      name: 'gateway_slow_consumers_total',
      help: 'Clients dropped for reading too slowly',
      registers,
    }),
  };
}

export type Metrics = ReturnType<typeof createMetrics>;
