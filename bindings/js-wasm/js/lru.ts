/**
 * O(1) byte-bounded LRU cache backed by JS `Map` insertion order.
 */
export class ByteLruCache<K, V> {
  private readonly map = new Map<K, { value: V; bytes: number }>();
  private current = 0;

  constructor(private readonly maxBytes: number) {}

  get currentBytes(): number {
    return this.current;
  }

  get size(): number {
    return this.map.size;
  }

  get(key: K): V | undefined {
    const entry = this.map.get(key);
    if (!entry) return undefined;
    // Refresh recency by re-inserting at the end of the Map.
    this.map.delete(key);
    this.map.set(key, entry);
    return entry.value;
  }

  set(key: K, value: V, bytes: number): void {
    if (this.maxBytes <= 0 || bytes > this.maxBytes) {
      this.delete(key);
      return;
    }
    const existing = this.map.get(key);
    if (existing) {
      this.current -= existing.bytes;
      this.map.delete(key);
    }
    this.map.set(key, { value, bytes });
    this.current += bytes;

    while (this.current > this.maxBytes) {
      const oldestKey = this.map.keys().next().value;
      if (oldestKey === undefined) break;
      const oldest = this.map.get(oldestKey);
      this.map.delete(oldestKey);
      if (oldest) this.current -= oldest.bytes;
    }
  }

  delete(key: K): boolean {
    const entry = this.map.get(key);
    if (!entry) return false;
    this.current -= entry.bytes;
    return this.map.delete(key);
  }

  clear(): void {
    this.map.clear();
    this.current = 0;
  }
}
