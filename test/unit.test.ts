import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parseReply } from '../src/broker.ts';
import { sign, verify } from '../src/jwt.ts';
import { RateLimiter } from '../src/rate-limiter.ts';
import { Router } from '../src/router.ts';

test('jwt : accepte un jeton valide, refuse les autres', () => {
  const token = sign('alice', 's3cret', 60);
  assert.equal(verify(token, 's3cret')?.sub, 'alice');
  assert.equal(verify(token, 'autre'), null);
  assert.equal(verify(token, 's3cret', Date.now() + 61_000), null);
  const [, payload, signature] = token.split('.');
  const none = Buffer.from('{"alg":"none"}').toString('base64url');
  assert.equal(verify(`${none}.${payload}.${signature}`, 's3cret'), null);
  const forged = Buffer.from('{"sub":"bob","exp":9999999999}').toString('base64url');
  assert.equal(verify(token.replace(payload!, forged), 's3cret'), null);
  assert.equal(verify('nimporte.quoi', 's3cret'), null);
});

test('rate limiter : rafale, recharge, isolation, nettoyage', () => {
  const l = new RateLimiter(10, 2);
  assert.deepEqual([l.take('a', 0), l.take('a', 0), l.take('a', 0)], [true, true, false]);
  assert.equal(l.take('b', 0), true);
  assert.equal(l.take('a', 100), true);
  assert.equal(l.take('a', 100), false);
  l.sweep(10_000);
  assert.equal(l.size, 0);
});

test('router : un service bloqué finit en timeout', async () => {
  const router = new Router(20).add('lent', () => new Promise(() => {}));
  await assert.rejects(router.call('lent', {}, { playerId: 'a', publish: async () => {} }), { code: 'timeout' });
});

test('RESP : une réponse coupée à n’importe quel octet attend la suite', () => {
  const full = Buffer.from('*3\r\n$7\r\nmessage\r\n$1\r\nc\r\n$4\r\n♠x\r\n');
  for (let i = 0; i < full.length; i++) assert.equal(parseReply(full.subarray(0, i)), undefined);
  assert.deepEqual(parseReply(full)?.value, ['message', 'c', '♠x']);
});
