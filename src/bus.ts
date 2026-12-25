import { Redis } from 'ioredis';

export type Handler = (payload: string) => void;
export type Unsubscribe = () => void;

/** Pub/sub between gateways and the table service. Delivery is at most once. */
export interface Bus {
  /** Resolves with the number of receivers, so the sender knows if nobody was listening. */
  publish(channel: string, payload: string): Promise<number>;
  subscribe(channel: string, handler: Handler): Promise<Unsubscribe>;
  isReady(): boolean;
  close(): Promise<void>;
}

/** Single-process bus for tests, the demo and the benchmark. */
export class MemoryBus implements Bus {
  readonly #handlers = new Map<string, Set<Handler>>();

  async publish(channel: string, payload: string): Promise<number> {
    const handlers = [...(this.#handlers.get(channel) ?? [])];
    for (const handler of handlers) handler(payload);
    return handlers.length;
  }

  async subscribe(channel: string, handler: Handler): Promise<Unsubscribe> {
    const handlers = this.#handlers.get(channel) ?? new Set();
    this.#handlers.set(channel, handlers.add(handler));
    return () => {
      handlers.delete(handler);
      if (handlers.size === 0 && this.#handlers.get(channel) === handlers) this.#handlers.delete(channel);
    };
  }

  isReady(): boolean {
    return true;
  }

  async close(): Promise<void> {
    this.#handlers.clear();
  }
}

interface Subscription {
  handlers: Set<Handler>;
  ready: Promise<unknown>;
}

export class RedisBus implements Bus {
  readonly #publisher: Redis;
  /** Redis forbids normal commands on a subscribed connection, hence the second one. */
  readonly #subscriber: Redis;
  readonly #subscriptions = new Map<string, Subscription>();

  constructor(url: string, onError: (error: Error) => void) {
    // During an outage, fail at once: replaying a stale poker action later would be worse.
    this.#publisher = new Redis(url, { enableOfflineQueue: false, maxRetriesPerRequest: 0 });
    // Subscriptions are restored by ioredis after a reconnection.
    this.#subscriber = new Redis(url, { maxRetriesPerRequest: null });
    this.#publisher.on('error', onError);
    this.#subscriber.on('error', onError);
    this.#subscriber.on('message', (channel, payload) => {
      for (const handler of this.#subscriptions.get(channel)?.handlers ?? []) handler(payload);
    });
  }

  publish(channel: string, payload: string): Promise<number> {
    return this.#publisher.publish(channel, payload);
  }

  async subscribe(channel: string, handler: Handler): Promise<Unsubscribe> {
    let subscription = this.#subscriptions.get(channel);
    if (!subscription) {
      subscription = { handlers: new Set(), ready: this.#subscriber.subscribe(channel) };
      this.#subscriptions.set(channel, subscription);
    }
    const current = subscription;
    current.handlers.add(handler);

    const unsubscribe = () => {
      current.handlers.delete(handler);
      if (current.handlers.size > 0 || this.#subscriptions.get(channel) !== current) return;
      this.#subscriptions.delete(channel);
      // A failure here means the connection is gone, and the subscription with it.
      this.#subscriber.unsubscribe(channel).catch(() => {});
    };

    try {
      await current.ready;
      return unsubscribe;
    } catch (error) {
      unsubscribe();
      throw error;
    }
  }

  isReady(): boolean {
    return this.#publisher.status === 'ready' && this.#subscriber.status === 'ready';
  }

  async close(): Promise<void> {
    this.#subscriptions.clear();
    this.#publisher.disconnect();
    this.#subscriber.disconnect();
  }
}
