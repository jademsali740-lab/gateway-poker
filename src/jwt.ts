import { createHmac, timingSafeEqual } from 'node:crypto';

export interface Claims { sub: string; exp: number }

const HEADER = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString('base64url');
const hmac = (data: string, secret: string) => createHmac('sha256', secret).update(data).digest();

export function sign(sub: string, secret: string, ttlSeconds = 3600, now = Date.now()): string {
  const claims: Claims = { sub, exp: Math.floor(now / 1000) + ttlSeconds };
  const body = `${HEADER}.${Buffer.from(JSON.stringify(claims)).toString('base64url')}`;
  return `${body}.${hmac(body, secret).toString('base64url')}`;
}

/** Renvoie les claims, ou null si le jeton est invalide, falsifié ou expiré. */
export function verify(token: string, secret: string, now = Date.now()): Claims | null {
  const [header, payload, signature, extra] = token.split('.');
  // Seul notre en-tête HS256 est accepté : cela bloque les attaques de type "alg: none".
  if (header !== HEADER || !payload || !signature || extra !== undefined) return null;
  const expected = hmac(`${header}.${payload}`, secret);
  const received = Buffer.from(signature, 'base64url');
  if (received.length !== expected.length || !timingSafeEqual(received, expected)) return null;
  try {
    const claims = JSON.parse(Buffer.from(payload, 'base64url').toString()) as Partial<Claims> | null;
    if (typeof claims?.sub !== 'string' || !claims.sub || typeof claims.exp !== 'number') return null;
    return claims.exp * 1000 > now ? { sub: claims.sub, exp: claims.exp } : null;
  } catch {
    return null;
  }
}
