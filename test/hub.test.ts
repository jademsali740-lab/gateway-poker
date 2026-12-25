import { expect, test, vi } from 'vitest';
import { MemoryBus } from '../src/bus.ts';
import { Hub } from '../src/hub.ts';

const receiver = () => ({ send: vi.fn() });

test('subscribes once per channel and releases it with the last member', async () => {
  const bus = new MemoryBus();
  const subscribe = vi.spyOn(bus, 'subscribe');
  const hub = new Hub(bus);
  const [a, b] = [receiver(), receiver()];

  await Promise.all([hub.join('t', a), hub.join('t', b)]);
  expect(subscribe).toHaveBeenCalledTimes(1);

  hub.leave('t', a);
  expect(await bus.publish('t', 'x')).toBe(1);
  expect(a.send).not.toHaveBeenCalled();
  expect(b.send).toHaveBeenCalledWith('x');

  hub.leave('t', b);
  await Promise.resolve();
  expect(await bus.publish('t', 'y')).toBe(0);
  expect(hub.size).toBe(0);
});

test('leaving before the subscription is ready does not leak it', async () => {
  const bus = new MemoryBus();
  const hub = new Hub(bus);
  const a = receiver();
  const joining = hub.join('t', a);
  hub.leave('t', a);
  await joining;
  await Promise.resolve();
  expect(await bus.publish('t', 'x')).toBe(0);
});

test('a failed subscription can be retried', async () => {
  const bus = new MemoryBus();
  vi.spyOn(bus, 'subscribe').mockRejectedValueOnce(new Error('redis down'));
  const hub = new Hub(bus);
  const a = receiver();
  await expect(hub.join('t', a)).rejects.toThrow('redis down');
  expect(hub.has('t', a)).toBe(false);
  await hub.join('t', a);
  await bus.publish('t', 'x');
  expect(a.send).toHaveBeenCalledTimes(1);
});
