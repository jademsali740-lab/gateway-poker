import type { Bus, Unsubscribe } from './bus.ts';
import { channels, type TableCommand, type TableEvent } from './protocol.ts';

/**
 * Stand-in for the real table service: it numbers the actions of each table and
 * broadcasts them. It does not know the rules of poker, which are not the gateway's job.
 */
export function startTableWorker(bus: Bus, onError: (error: unknown) => void): Promise<Unsubscribe> {
  const sequences = new Map<string, number>();

  return bus.subscribe(channels.commands, (payload) => {
    const { tableId, playerId, action } = JSON.parse(payload) as TableCommand;
    const seq = (sequences.get(tableId) ?? 0) + 1;
    sequences.set(tableId, seq);
    const event: TableEvent = { type: 'event', tableId, seq, playerId, action };
    bus.publish(channels.table(tableId), JSON.stringify(event)).catch(onError);
  });
}
