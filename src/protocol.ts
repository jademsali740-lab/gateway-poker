import { z } from 'zod';

const requestId = z.string().min(1).max(64);
const tableId = z.string().regex(/^[\w-]{1,64}$/);
const chips = z.number().int().positive().max(Number.MAX_SAFE_INTEGER);

const action = z.discriminatedUnion('kind', [
  z.strictObject({ kind: z.enum(['fold', 'check', 'call']) }),
  z.strictObject({ kind: z.enum(['bet', 'raise']), amount: chips }),
]);

const clientMessage = z.discriminatedUnion('type', [
  z.strictObject({ type: z.literal('join'), id: requestId, tableId }),
  z.strictObject({ type: z.literal('leave'), id: requestId, tableId }),
  z.strictObject({ type: z.literal('act'), id: requestId, tableId, action }),
]);

export type Action = z.infer<typeof action>;
export type ClientMessage = z.infer<typeof clientMessage>;

export type ErrorCode = 'invalid_message' | 'rate_limited' | 'not_joined' | 'table_unavailable' | 'internal';

/** Messages the gateway sends itself. Table events are relayed as-is from the bus. */
export type GatewayMessage =
  | { type: 'ok'; id: string }
  | { type: 'error'; id?: string; code: ErrorCode };

/** What the gateway forwards to the table service. `playerId` comes from the token, never the client. */
export interface TableCommand {
  id: string;
  tableId: string;
  playerId: string;
  action: Action;
}

export interface TableEvent {
  type: 'event';
  tableId: string;
  /** Increases by one per table, so a client can detect a missed event. */
  seq: number;
  playerId: string;
  action: Action;
}

export const channels = {
  commands: 'poker:commands',
  table: (id: string) => `poker:table:${id}`,
  /** For messages only one player may see, such as hole cards. */
  player: (id: string) => `poker:player:${id}`,
};

export function parseClientMessage(raw: string): ClientMessage | undefined {
  try {
    return clientMessage.safeParse(JSON.parse(raw)).data;
  } catch {
    return undefined;
  }
}
