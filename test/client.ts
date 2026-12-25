import { once } from 'node:events';
import { WebSocket } from 'ws';
import { signToken } from '../src/auth.ts';

export const SECRET = 'test-secret-that-is-long-enough-123';

type Message = Record<string, unknown>;

/** Small client that remembers what it received and can wait for a message. */
export class Client {
  readonly socket: WebSocket;
  readonly messages: Message[] = [];
  #waiters: (() => void)[] = [];

  constructor(socket: WebSocket) {
    this.socket = socket;
    socket.on('error', () => {});
    socket.on('message', (data) => {
      this.messages.push(JSON.parse(data.toString()));
      for (const wake of this.#waiters.splice(0)) wake();
    });
  }

  static async connect(port: number, playerId: string, expiresIn?: string): Promise<Client> {
    const token = await signToken(playerId, SECRET, expiresIn);
    const socket = new WebSocket(`ws://127.0.0.1:${port}`, { headers: { authorization: `Bearer ${token}` } });
    const client = new Client(socket);
    await once(socket, 'open');
    return client;
  }

  send(message: unknown): void {
    this.socket.send(typeof message === 'string' ? message : JSON.stringify(message));
  }

  async waitFor(expected: Message): Promise<Message> {
    const signal = AbortSignal.timeout(3000);
    for (;;) {
      const found = this.messages.find((m) => Object.entries(expected).every(([k, v]) => m[k] === v));
      if (found) return found;
      await new Promise<void>((resolve, reject) => {
        this.#waiters.push(resolve);
        signal.addEventListener('abort', () =>
          reject(new Error(`No ${JSON.stringify(expected)} in ${JSON.stringify(this.messages)}`)),
        );
      });
    }
  }

  async join(tableId: string): Promise<void> {
    const id = `join-${tableId}`;
    this.send({ type: 'join', id, tableId });
    await this.waitFor({ type: 'ok', id });
  }

  async closeCode(): Promise<number> {
    const [code] = await once(this.socket, 'close');
    return code;
  }
}
