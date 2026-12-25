import { expect, test } from 'vitest';
import { PlayerRateLimiter } from '../src/rate-limiter.ts';

function setup() {
  let now = 0;
  const limiter = new PlayerRateLimiter(10, 3, () => now);
  const take = (player: string, times: number) => Array.from({ length: times }, () => limiter.tryTake(player));
  return { limiter, take, advance: (ms: number) => (now += ms) };
}

test('allows a burst, then refills at the sustained rate', () => {
  const { take, advance } = setup();
  expect(take('a', 4)).toEqual([true, true, true, false]);
  advance(100);
  expect(take('a', 2)).toEqual([true, false]);
});

test('never stores more than the burst', () => {
  const { take, advance } = setup();
  advance(60_000);
  expect(take('a', 4)).toEqual([true, true, true, false]);
});

test('players do not share their allowance', () => {
  const { take } = setup();
  take('a', 4);
  expect(take('b', 1)).toEqual([true]);
});

test('sweep forgets idle players only', () => {
  const { limiter, take, advance } = setup();
  take('idle', 1);
  advance(100);
  take('active', 1);
  limiter.sweep();
  expect(limiter.size).toBe(1);
  take('active', 2);
  expect(take('active', 1)).toEqual([false]);
});
