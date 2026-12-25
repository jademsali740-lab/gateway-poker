import type { IncomingMessage } from 'node:http';
import { jwtVerify, SignJWT } from 'jose';

export interface Identity {
  playerId: string;
  /** Token expiry, in milliseconds since the epoch. */
  expiresAt: number;
}

const encode = (secret: string) => new TextEncoder().encode(secret);

/** Throws when the token is missing a claim, expired, or not signed with our secret. */
export async function verifyToken(token: string, secret: string): Promise<Identity> {
  const { payload } = await jwtVerify(token, encode(secret), {
    // Pinned so that a token cannot choose its own algorithm.
    algorithms: ['HS256'],
    requiredClaims: ['sub', 'exp'],
  });
  if (!payload.sub || !payload.exp) throw new Error('empty claim');
  return { playerId: payload.sub, expiresAt: payload.exp * 1000 };
}

/** Used by the demo, the tests and the benchmark. In production an account service signs tokens. */
export function signToken(playerId: string, secret: string, expiresIn = '1h'): Promise<string> {
  return new SignJWT()
    .setProtectedHeader({ alg: 'HS256' })
    .setSubject(playerId)
    .setIssuedAt()
    .setExpirationTime(expiresIn)
    .sign(encode(secret));
}

/**
 * Reads the token from `Authorization: Bearer <token>`, or from
 * `Sec-WebSocket-Protocol: bearer, <token>` because browsers cannot set headers on a WebSocket.
 * The query string is not supported on purpose: URLs end up in access logs.
 */
export function extractToken(req: IncomingMessage): string | undefined {
  const header = /^Bearer (\S+)$/i.exec(req.headers.authorization ?? '');
  if (header) return header[1];
  const [scheme, token] = (req.headers['sec-websocket-protocol'] ?? '').split(',').map((s) => s.trim());
  return scheme === 'bearer' ? token : undefined;
}
