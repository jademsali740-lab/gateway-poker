export interface Context { playerId: string; publish(channel: string, data: unknown): Promise<void> }
export type Handler = (payload: unknown, ctx: Context) => Promise<unknown> | unknown;

/** Erreur montrée au client. Toute autre erreur devient "internal", sans fuite de détails. */
export class ClientError extends Error {
  readonly code: string;
  constructor(code: string, message: string) { super(message); this.code = code; }
}

/** Associe une route ("table.action") à un service, avec un délai maximal par appel. */
export class Router {
  private routes = new Map<string, Handler>();
  private readonly timeoutMs: number;
  constructor(timeoutMs = 2000) { this.timeoutMs = timeoutMs; }

  add(route: string, handler: Handler): this { this.routes.set(route, handler); return this; }

  async call(route: string, payload: unknown, ctx: Context): Promise<unknown> {
    const handler = this.routes.get(route);
    if (!handler) throw new ClientError('unknown_route', `Route inconnue : ${route}`);
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new ClientError('timeout', 'Le service ne répond pas')), this.timeoutMs);
    });
    try {
      return await Promise.race([(async () => handler(payload, ctx))(), timeout]);
    } finally {
      clearTimeout(timer);
    }
  }
}
