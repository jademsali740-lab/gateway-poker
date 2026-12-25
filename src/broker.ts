import { EventEmitter } from 'node:events';
import { connect, type Socket } from 'node:net';

export type Listener = (channel: string, message: string) => void;

/** La gateway ne connaît que cette interface : mémoire en local, Redis dès qu'il y a plusieurs instances. */
export interface Broker {
  publish(channel: string, message: string): Promise<void>;
  subscribe(channel: string): Promise<void>;
  unsubscribe(channel: string): Promise<void>;
  onMessage(listener: Listener): void;
  close(): void;
}

export class MemoryBroker implements Broker {
  private bus = new EventEmitter();
  private channels = new Set<string>();
  async publish(channel: string, message: string) {
    if (this.channels.has(channel)) this.bus.emit('message', channel, message);
  }
  async subscribe(channel: string) { this.channels.add(channel); }
  async unsubscribe(channel: string) { this.channels.delete(channel); }
  onMessage(listener: Listener) { this.bus.on('message', listener); }
  close() { this.bus.removeAllListeners(); }
}

type Reply = string | number | null | Error | Reply[];

/** Décode une réponse RESP2 à partir de `at`. Renvoie undefined si elle n'est pas encore complète. */
export function parseReply(buf: Buffer, at = 0): { value: Reply; next: number } | undefined {
  const eol = buf.indexOf('\r\n', at);
  if (eol < 0) return undefined;
  const line = buf.toString('utf8', at + 1, eol);
  let next = eol + 2;
  switch (String.fromCharCode(buf[at]!)) {
    case '+': return { value: line, next };
    case '-': return { value: new Error(line), next };
    case ':': return { value: Number(line), next };
    case '$': {
      const length = Number(line);
      if (length < 0) return { value: null, next };
      if (buf.length < next + length + 2) return undefined;
      return { value: buf.toString('utf8', next, next + length), next: next + length + 2 };
    }
    case '*': {
      const items: Reply[] = [];
      for (let i = 0; i < Number(line); i++) {
        const item = parseReply(buf, next);
        if (!item) return undefined;
        items.push(item.value);
        next = item.next;
      }
      return { value: items, next };
    }
    default: throw new Error('Réponse Redis illisible');
  }
}

const encode = (args: string[]) =>
  `*${args.length}\r\n${args.map((a) => `$${Buffer.byteLength(a)}\r\n${a}\r\n`).join('')}`;

/**
 * Pub/Sub Redis écrit directement sur le protocole RESP.
 * Deux connexions : en RESP2, une connexion abonnée ne peut plus envoyer PUBLISH.
 */
export class RedisBroker implements Broker {
  private pub: Socket;
  private sub: Socket;
  private listeners: Listener[] = [];
  private waiting: { resolve: () => void; reject: (e: Error) => void }[] = [];
  private subWaiting: (() => void)[] = [];

  private constructor(pub: Socket, sub: Socket, onFatal: (error: Error) => void) {
    this.pub = pub;
    this.sub = sub;
    this.read(pub, (reply) => {
      const pending = this.waiting.shift();
      if (reply instanceof Error) pending?.reject(reply); else pending?.resolve();
    });
    this.read(sub, (reply) => {
      if (reply instanceof Error) return onFatal(reply);
      if (!Array.isArray(reply)) return;
      const [kind, channel, data] = reply;
      if (kind === 'message') for (const l of this.listeners) l(String(channel), String(data));
      else this.subWaiting.shift()?.();
    });
    for (const socket of [pub, sub]) {
      socket.on('error', onFatal);
      socket.on('close', (hadError) => {
        for (const p of this.waiting.splice(0)) p.reject(new Error('Connexion Redis fermée'));
        if (!hadError && !this.closed) onFatal(new Error('Connexion Redis fermée'));
      });
    }
  }
  private closed = false;

  static async connect(host: string, port: number, onFatal: (error: Error) => void): Promise<RedisBroker> {
    const open = () => new Promise<Socket>((resolve, reject) => {
      const socket = connect({ host, port, noDelay: true }, () => { socket.off('error', reject); resolve(socket); });
      socket.once('error', reject);
    });
    const [pub, sub] = await Promise.all([open(), open()]);
    return new RedisBroker(pub, sub, onFatal);
  }

  private read(socket: Socket, handle: (reply: Reply) => void) {
    let rest: Buffer = Buffer.alloc(0);
    socket.on('data', (chunk: Buffer) => {
      rest = rest.length ? Buffer.concat([rest, chunk]) : chunk;
      let at = 0;
      for (let r = parseReply(rest, at); r; r = at < rest.length ? parseReply(rest, at) : undefined) {
        at = r.next;
        handle(r.value);
      }
      rest = rest.subarray(at);
    });
  }

  publish(channel: string, message: string) {
    return new Promise<void>((resolve, reject) => {
      this.waiting.push({ resolve, reject });
      this.pub.write(encode(['PUBLISH', channel, message]));
    });
  }
  private subCommand(name: string, channel: string) {
    return new Promise<void>((resolve) => {
      this.subWaiting.push(resolve);
      this.sub.write(encode([name, channel]));
    });
  }
  subscribe(channel: string) { return this.subCommand('SUBSCRIBE', channel); }
  unsubscribe(channel: string) { return this.subCommand('UNSUBSCRIBE', channel); }
  onMessage(listener: Listener) { this.listeners.push(listener); }
  close() { this.closed = true; this.pub.destroy(); this.sub.destroy(); }
}
