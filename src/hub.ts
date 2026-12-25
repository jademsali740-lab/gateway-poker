import type { Bus, Unsubscribe } from './bus.ts';

export interface Receiver {
  send(payload: string): void;
}

interface Room {
  members: Set<Receiver>;
  subscription: Promise<Unsubscribe>;
}

/**
 * Links local connections to bus channels. A channel is subscribed once per instance
 * whatever its number of local members, and released when the last one leaves.
 */
export class Hub {
  readonly #bus: Bus;
  readonly #rooms = new Map<string, Room>();

  constructor(bus: Bus) {
    this.#bus = bus;
  }

  /** Once resolved, the member receives everything published on the channel. */
  async join(channel: string, member: Receiver): Promise<void> {
    let room = this.#rooms.get(channel);
    if (!room) {
      const members = new Set<Receiver>();
      const subscription = this.#bus.subscribe(channel, (payload) => {
        for (const receiver of members) receiver.send(payload);
      });
      room = { members, subscription };
      this.#rooms.set(channel, room);
    }
    room.members.add(member);
    try {
      await room.subscription;
    } catch (error) {
      // Drop the failed room so that the next join tries again.
      if (this.#rooms.get(channel) === room) this.#rooms.delete(channel);
      throw error;
    }
  }

  leave(channel: string, member: Receiver): void {
    const room = this.#rooms.get(channel);
    if (!room?.members.delete(member) || room.members.size > 0) return;
    this.#rooms.delete(channel);
    room.subscription.then((unsubscribe) => unsubscribe()).catch(() => {});
  }

  has(channel: string, member: Receiver): boolean {
    return this.#rooms.get(channel)?.members.has(member) ?? false;
  }

  get size(): number {
    return this.#rooms.size;
  }
}
