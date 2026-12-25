import { z } from 'zod';

const schema = z.object({
  PORT: z.coerce.number().int().min(0).max(65535).default(8080),
  JWT_SECRET: z.string().min(32, 'JWT_SECRET must be at least 32 characters'),
  REDIS_URL: z.url().optional(),
  /** Sustained messages per second allowed for one player. */
  RATE_PER_SECOND: z.coerce.number().positive().default(10),
  /** Messages a player may send at once before the sustained rate applies. */
  RATE_BURST: z.coerce.number().int().positive().default(20),
  HEARTBEAT_MS: z.coerce.number().int().positive().default(30_000),
  /** Unsent bytes after which a client is considered too slow and is dropped. */
  MAX_BUFFERED_BYTES: z.coerce.number().int().positive().default(1_048_576),
  LOG_LEVEL: z.enum(['silent', 'debug', 'info', 'warn', 'error']).default('info'),
});

export type Config = z.infer<typeof schema>;

export function loadConfig(env: Record<string, string | undefined> = process.env): Config {
  const result = schema.safeParse(env);
  if (!result.success) throw new Error(`Invalid configuration:\n${z.prettifyError(result.error)}`);
  return result.data;
}
