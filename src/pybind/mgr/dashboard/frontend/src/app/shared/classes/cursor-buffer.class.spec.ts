import { CursorBuffer } from './cursor-buffer.class';

describe('CursorBuffer', () => {
  let buffer: CursorBuffer<number>;

  beforeEach(() => {
    buffer = new CursorBuffer<number>();
    buffer.sync('query');
  });

  it('should start empty and expect more items', () => {
    expect(buffer.length).toBe(0);
    expect(buffer.hasMore).toBe(true);
    expect(buffer.nextCursor).toBeUndefined();
    expect(buffer.needsMore(10)).toBe(true);
  });

  it('should only need more items until the requested end is buffered', () => {
    buffer.append([1, 2, 3], 't1');
    expect(buffer.needsMore(3)).toBe(false);
    expect(buffer.needsMore(4)).toBe(true);
    expect(buffer.nextCursor).toBe('t1');
  });

  it('should stop when the listing is complete', () => {
    buffer.append([1, 2, 3], 't1');
    buffer.append([4], undefined);
    expect(buffer.hasMore).toBe(false);
    expect(buffer.needsMore(100)).toBe(false);
    expect(buffer.nextCursor).toBeUndefined();
    expect(buffer.length).toBe(4);
  });

  it('should slice buffered items', () => {
    buffer.append([1, 2, 3, 4, 5], 't1');
    expect(buffer.slice(1, 3)).toEqual([2, 3]);
    expect(buffer.slice(4, 10)).toEqual([5]);
  });

  it('should reset only if the query changed or forced', () => {
    buffer.append([1, 2], 't1');
    expect(buffer.sync('query')).toBe(false);
    expect(buffer.length).toBe(2);
    expect(buffer.sync('other')).toBe(true);
    expect(buffer.length).toBe(0);
    expect(buffer.hasMore).toBe(true);
    buffer.append([1], 't1');
    expect(buffer.sync('other', true)).toBe(true);
    expect(buffer.length).toBe(0);
    expect(buffer.nextCursor).toBeUndefined();
  });

  describe('estimateTotal', () => {
    it('should be exact once the listing is complete', () => {
      buffer.append([1, 2, 3], undefined);
      expect(buffer.estimateTotal(100)).toBe(3);
    });

    it('should use the known total while more items exist', () => {
      buffer.append([1, 2, 3], 't1');
      expect(buffer.estimateTotal(100)).toBe(100);
    });

    it('should stay above the buffered items if the known total is stale', () => {
      buffer.append([1, 2, 3], 't1');
      expect(buffer.estimateTotal(2)).toBe(4);
      expect(buffer.estimateTotal(undefined)).toBe(4);
    });
  });
});
