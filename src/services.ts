import { ClientError, Router } from './router.ts';

const ACTIONS = new Set(['fold', 'check', 'call', 'raise']);

/** Services de démonstration. En production, chaque handler appellerait un micro service. */
export function demoRouter(): Router {
  return new Router()
    .add('lobby.list', () => [{ id: 'paris', game: 'NLHE', seats: 6 }, { id: 'lyon', game: 'PLO', seats: 6 }])
    .add('table.action', async (payload, ctx) => {
      const p = (payload ?? {}) as { table?: unknown; action?: unknown; amount?: unknown; sentAt?: unknown };
      if (typeof p.table !== 'string' || !/^[\w-]{1,32}$/.test(p.table)) throw new ClientError('bad_request', 'Table invalide');
      if (typeof p.action !== 'string' || !ACTIONS.has(p.action)) throw new ClientError('bad_request', 'Action invalide');
      if (p.amount !== undefined && !(Number.isSafeInteger(p.amount) && (p.amount as number) > 0)) {
        throw new ClientError('bad_request', 'Montant invalide');
      }
      await ctx.publish(`table:${p.table}`, { player: ctx.playerId, action: p.action, amount: p.amount, sentAt: p.sentAt });
      return { accepted: true };
    });
}
