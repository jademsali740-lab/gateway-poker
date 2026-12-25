/** Token bucket: allows short bursts, then a sustained rate. */
export class TokenBucket {
  readonly #ratePerMs: number;
  readonly #capacity: number;
  readonly #now: () => number;
  #tokens: number;
  #updatedAt: number;

  constructor(ratePerSecond: number, capacity: number, now: () => number = () => performance.now()) {
    this.#ratePerMs = ratePerSecond / 1000;
    this.#capacity = capacity;
    this.#now = now;
    this.#tokens = capacity;
    this.#updatedAt = now();
  }

  tryTake(): boolean {
    this.#refill();
    if (this.#tokens < 1) return false;
    this.#tokens -= 1;
    return true;
  }

  isFull(): boolean {
    this.#refill();
    return this.#tokens >= this.#capacity;
  }

  #refill(): void {
    const now = this.#now();
    this.#tokens = Math.min(this.#capacity, this.#tokens + (now - this.#updatedAt) * this.#ratePerMs);
    this.#updatedAt = now;
  }
}

/**
 * One bucket per player, not per connection: opening more sockets or reconnecting
 * does not give a player more messages.
 */
export class PlayerRateLimiter {
  readonly #buckets = new Map<string, TokenBucket>();
  readonly #create: () => TokenBucket;

  constructor(ratePerSecond: number, burst: number, now?: () => number) {
    this.#create = () => new TokenBucket(ratePerSecond, burst, now);
  }

  tryTake(playerId: string): boolean {
    let bucket = this.#buckets.get(playerId);
    if (!bucket) this.#buckets.set(playerId, (bucket = this.#create()));
    return bucket.tryTake();
  }

  /** Forgets idle players. A full bucket is the same as a new one, so nothing is lost. */
  sweep(): void {
    for (const [id, bucket] of this.#buckets) if (bucket.isFull()) this.#buckets.delete(id);
  }

  get size(): number {
    return this.#buckets.size;
  }
}
