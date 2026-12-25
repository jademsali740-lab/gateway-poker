import type { Logger } from 'pino';
import { WebSocket, type RawData } from 'ws';
import type { Identity } from './auth.ts';
import type { Bus } from './bus.ts';
import type { Hub, Receiver } from './hub.ts';
import type { Metrics } from './metrics.ts';
import {
  channels,
  parseClientMessage,
  type ClientMessage,
  type ErrorCode,
  type GatewayMessage,
  type TableCommand,
} from './protocol.ts';
import { TokenBucket, type PlayerRateLimiter } from './rate-limiter.ts';

export interface ConnectionDeps {
  bus: Bus;
  hub: Hub;
  limiter: PlayerRateLimiter;
  metrics: Metrics;
  log: Logger;
  maxBufferedBytes: number;
}

export const CloseCode = { goingAway: 1001, policyViolation: 1008, tryAgainLater: 1013, tokenExpired: 4001 } as const;

const MAX_TIMEOUT_MS = 2 ** 31 - 1;
/** Rejected messages tolerated (burst, then per second) before the client is disconnected. */
const REJECTIONS = { burst: 50, perSecond: 5 };

/** One authenticated player socket. */
export class Connection implements Receiver {
  readonly #socket: WebSocket;
  readonly #playerId: string;
  readonly #deps: ConnectionDeps;
  readonly #channels = new Set<string>();
  readonly #rejections = new TokenBucket(REJECTIONS.perSecond, REJECTIONS.burst);
  readonly #expiry: NodeJS.Timeout;
  /** Messages are handled one after the other, so "join" then "act" always works. */
  #queue: Promise<void> = Promise.resolve();
  #alive = true;

  constructor(socket: WebSocket, identity: Identity, deps: ConnectionDeps) {
    this.#socket = socket;
    this.#playerId = identity.playerId;
    this.#deps = deps;

    const ttl = Math.min(Math.max(identity.expiresAt - Date.now(), 0), MAX_TIMEOUT_MS);
    this.#expiry = setTimeout(() => socket.close(CloseCode.tokenExpired, 'token expired'), ttl);

    socket.on('pong', () => (this.#alive = true));
    socket.on('error', (error) => deps.log.debug({ err: error, playerId: this.#playerId }, 'socket error'));
    socket.on('close', () => this.#dispose());
    socket.on('message', (data, isBinary) => this.#onMessage(data, isBinary));

    this.#join(channels.player(this.#playerId)).catch((error) => {
      deps.log.error({ err: error, playerId: this.#playerId }, 'private channel unavailable');
      socket.close(CloseCode.tryAgainLater, 'try again later');
    });
  }

  send(payload: string): void {
    if (this.#socket.readyState !== WebSocket.OPEN) return;
    // One slow reader must not make the whole process run out of memory.
    if (this.#socket.bufferedAmount > this.#deps.maxBufferedBytes) {
      this.#deps.metrics.slowConsumers.inc();
      this.#socket.terminate();
      return;
    }
    this.#socket.send(payload);
    this.#deps.metrics.sent.inc();
  }

  /** Drops the connection if the previous ping got no answer, otherwise pings again. */
  heartbeat(): void {
    if (!this.#alive) return this.#socket.terminate();
    this.#alive = false;
    this.#socket.ping();
  }

  close(code: number, reason: string): void {
    this.#socket.close(code, reason);
  }

  terminate(): void {
    this.#socket.terminate();
  }

  #onMessage(data: RawData, isBinary: boolean): void {
    if (this.#socket.readyState !== WebSocket.OPEN) return;
    this.#deps.metrics.received.inc();
    // Checked before parsing: a flood must stay cheap to refuse.
    if (!this.#deps.limiter.tryTake(this.#playerId)) return this.#reject('rate_limited');

    const message = isBinary ? undefined : parseClientMessage(data.toString());
    if (!message) return this.#reject('invalid_message');

    this.#queue = this.#queue.then(() => this.#handle(message)).catch((error) => {
      this.#deps.log.error({ err: error, playerId: this.#playerId }, 'message failed');
      this.#error('internal', message.id);
    });
  }

  async #handle(message: ClientMessage): Promise<void> {
    if (this.#socket.readyState !== WebSocket.OPEN) return;
    const channel = channels.table(message.tableId);

    switch (message.type) {
      case 'join':
        await this.#join(channel);
        break;
      case 'leave':
        this.#leave(channel);
        break;
      case 'act': {
        if (!this.#deps.hub.has(channel, this)) return this.#error('not_joined', message.id);
        const { id, tableId, action } = message;
        const command: TableCommand = { id, tableId, playerId: this.#playerId, action };
        const receivers = await this.#deps.bus.publish(channels.commands, JSON.stringify(command));
        if (receivers === 0) return this.#error('table_unavailable', id);
      }
    }
    this.#reply({ type: 'ok', id: message.id });
  }

  async #join(channel: string): Promise<void> {
    this.#channels.add(channel);
    try {
      await this.#deps.hub.join(channel, this);
    } catch (error) {
      this.#channels.delete(channel);
      throw error;
    }
  }

  #leave(channel: string): void {
    this.#channels.delete(channel);
    this.#deps.hub.leave(channel, this);
  }

  #dispose(): void {
    clearTimeout(this.#expiry);
    for (const channel of this.#channels) this.#leave(channel);
  }

  #reject(code: ErrorCode): void {
    this.#error(code);
    if (!this.#rejections.tryTake()) this.close(CloseCode.policyViolation, 'too many rejected messages');
  }

  #error(code: ErrorCode, id?: string): void {
    this.#deps.metrics.errors.inc({ code });
    this.#reply({ type: 'error', code, ...(id && { id }) });
  }

  #reply(message: GatewayMessage): void {
    this.send(JSON.stringify(message));
  }
}
