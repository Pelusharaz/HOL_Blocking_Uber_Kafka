import { describe, expect, it } from 'vitest';
import { KeySequencer } from '../src/core/key-sequencer.js';

describe('KeySequencer (ADR-0003)', () => {
  it('lets different keys run in parallel and serialises the same key in FIFO order', () => {
    const s = new KeySequencer<string>();
    expect(s.submit('a', 'a1')).toBe('ready');
    expect(s.submit('b', 'b1')).toBe('ready');
    expect(s.submit('a', 'a2')).toBe('queued');
    expect(s.submit('a', 'a3')).toBe('queued');
    expect(s.waitingCount('a')).toBe(2);
    expect(s.release('a')).toBe('a2');
    expect(s.release('a')).toBe('a3');
    expect(s.release('a')).toBeUndefined();
    expect(s.activeKeys).toBe(1); // only b is left
    expect(s.submit('a', 'a4')).toBe('ready');
  });

  it('release on an unknown key is a no-op', () => {
    expect(new KeySequencer<number>().release('x')).toBeUndefined();
  });
});
