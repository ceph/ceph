/**
 * Growing buffer for APIs that can only be listed forward with an opaque
 * cursor (e.g. S3 ListObjectsV2 continuation tokens or ListObjectVersions
 * key/version markers).
 *
 * Items are fetched in chunks, and only as far as the page the user asks
 * for: asking for page N loads the chunks up to N, going back to a page that
 * is already buffered needs no request. The total number of items is not
 * known by the API, so callers may provide one from another source (e.g. the
 * bucket statistics) to `estimateTotal()`.
 *
 * Cursors are only valid for the query they were issued for. Use `sync()`
 * with a key describing that query (bucket, prefix, ...) so the buffer is
 * dropped whenever the query changes.
 */
export class CursorBuffer<T, C = string> {
  private items: T[] = [];
  private cursor?: C;
  private more = true;
  private queryKey?: string;

  get length(): number {
    return this.items.length;
  }

  /** Whether the API reported more items after the buffered ones. */
  get hasMore(): boolean {
    return this.more;
  }

  /** Cursor to request the chunk following the buffered items. */
  get nextCursor(): C | undefined {
    return this.cursor;
  }

  /**
   * Drop the buffer if the query changed (or if forced, e.g. on refresh).
   * @returns true if the buffer was reset.
   */
  sync(queryKey: string, force = false): boolean {
    if (!force && queryKey === this.queryKey) {
      return false;
    }
    this.queryKey = queryKey;
    this.items = [];
    this.cursor = undefined;
    this.more = true;
    return true;
  }

  /** Whether more chunks have to be fetched to serve items up to `end`. */
  needsMore(end: number): boolean {
    return this.more && this.items.length < end;
  }

  /**
   * Add the next chunk. A missing cursor means the listing is complete.
   */
  append(chunk: T[], nextCursor?: C): void {
    for (const item of chunk) {
      this.items.push(item);
    }
    this.cursor = nextCursor ?? undefined;
    this.more = nextCursor !== undefined && nextCursor !== null;
  }

  slice(start: number, end: number): T[] {
    return this.items.slice(start, end);
  }

  /**
   * Exact once the listing is complete. Otherwise `knownTotal` (if any) is
   * used, but never less than one more than what is already buffered so the
   * paginator keeps allowing to go further.
   */
  estimateTotal(knownTotal?: number): number {
    if (!this.more) {
      return this.items.length;
    }
    return Math.max(knownTotal ?? 0, this.items.length + 1);
  }
}
