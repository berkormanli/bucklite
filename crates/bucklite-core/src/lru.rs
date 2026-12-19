use std::collections::HashMap;
use std::hash::Hash;

#[derive(Debug)]
struct Entry<K, V> {
    key: K,
    value: V,
    size_bytes: usize,
    prev: Option<usize>,
    next: Option<usize>,
}

/// Pure-Rust, zero-`unsafe`, byte-bounded O(1) LRU cache backed by an arena `Vec`.
#[derive(Debug)]
pub struct ByteLruCache<K, V> {
    map: HashMap<K, usize>,
    entries: Vec<Option<Entry<K, V>>>,
    free_list: Vec<usize>,
    head: Option<usize>, // Most recently used
    tail: Option<usize>, // Least recently used
    current_bytes: usize,
    max_bytes: usize,
    len: usize,
}

impl<K: Eq + Hash + Clone, V> ByteLruCache<K, V> {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            map: HashMap::new(),
            entries: Vec::new(),
            free_list: Vec::new(),
            head: None,
            tail: None,
            current_bytes: 0,
            max_bytes,
            len: 0,
        }
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    pub fn current_bytes(&self) -> usize {
        self.current_bytes
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn contains(&self, key: &K) -> bool {
        self.map.contains_key(key)
    }

    pub fn peek(&self, key: &K) -> Option<&V> {
        let &idx = self.map.get(key)?;
        self.entries[idx].as_ref().map(|e| &e.value)
    }

    pub fn get(&mut self, key: &K) -> Option<&V> {
        let idx = *self.map.get(key)?;
        self.move_to_front(idx);
        self.entries[idx].as_ref().map(|e| &e.value)
    }

    pub fn insert(&mut self, key: K, value: V, size_bytes: usize) {
        if self.max_bytes == 0 || size_bytes > self.max_bytes {
            self.remove(&key);
            return;
        }

        if let Some(&idx) = self.map.get(&key) {
            if let Some(entry) = self.entries[idx].as_mut() {
                self.current_bytes = self
                    .current_bytes
                    .saturating_sub(entry.size_bytes)
                    .saturating_add(size_bytes);
                entry.value = value;
                entry.size_bytes = size_bytes;
            }
            self.move_to_front(idx);
        } else {
            let entry = Entry {
                key: key.clone(),
                value,
                size_bytes,
                prev: None,
                next: self.head,
            };
            let idx = if let Some(slot) = self.free_list.pop() {
                self.entries[slot] = Some(entry);
                slot
            } else {
                let slot = self.entries.len();
                self.entries.push(Some(entry));
                slot
            };
            if let Some(old_head) = self.head {
                if let Some(h) = self.entries[old_head].as_mut() {
                    h.prev = Some(idx);
                }
            } else {
                self.tail = Some(idx);
            }
            self.head = Some(idx);
            self.map.insert(key, idx);
            self.current_bytes = self.current_bytes.saturating_add(size_bytes);
            self.len += 1;
        }

        while self.current_bytes > self.max_bytes {
            if !self.evict_lru() {
                break;
            }
        }
    }

    pub fn remove(&mut self, key: &K) -> Option<V> {
        let idx = self.map.remove(key)?;
        self.unlink(idx);
        let entry = self.entries[idx].take()?;
        self.free_list.push(idx);
        self.current_bytes = self.current_bytes.saturating_sub(entry.size_bytes);
        self.len -= 1;
        Some(entry.value)
    }

    pub fn clear(&mut self) {
        self.map.clear();
        self.entries.clear();
        self.free_list.clear();
        self.head = None;
        self.tail = None;
        self.current_bytes = 0;
        self.len = 0;
    }

    fn evict_lru(&mut self) -> bool {
        let Some(tail_idx) = self.tail else {
            return false;
        };
        let key = match self.entries[tail_idx].as_ref() {
            Some(e) => e.key.clone(),
            None => return false,
        };
        self.remove(&key).is_some()
    }

    fn move_to_front(&mut self, idx: usize) {
        if self.head == Some(idx) {
            return;
        }
        self.unlink(idx);
        if let Some(entry) = self.entries[idx].as_mut() {
            entry.prev = None;
            entry.next = self.head;
        }
        if let Some(old_head) = self.head {
            if let Some(h) = self.entries[old_head].as_mut() {
                h.prev = Some(idx);
            }
        } else {
            self.tail = Some(idx);
        }
        self.head = Some(idx);
    }

    fn unlink(&mut self, idx: usize) {
        let (prev, next) = match self.entries[idx].as_ref() {
            Some(e) => (e.prev, e.next),
            None => return,
        };
        if let Some(p) = prev {
            if let Some(pe) = self.entries[p].as_mut() {
                pe.next = next;
            }
        } else if self.head == Some(idx) {
            self.head = next;
        }
        if let Some(n) = next {
            if let Some(ne) = self.entries[n].as_mut() {
                ne.prev = prev;
            }
        } else if self.tail == Some(idx) {
            self.tail = prev;
        }
        if let Some(entry) = self.entries[idx].as_mut() {
            entry.prev = None;
            entry.next = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evicts_least_recently_used_by_byte_budget() {
        let mut cache = ByteLruCache::new(10);
        cache.insert("a", vec![1u8; 4], 4);
        cache.insert("b", vec![2u8; 4], 4);
        assert_eq!(cache.current_bytes(), 8);

        // Touch "a" so "b" becomes LRU.
        assert_eq!(cache.get(&"a").unwrap(), &vec![1u8; 4]);

        cache.insert("c", vec![3u8; 4], 4);
        assert!(!cache.contains(&"b"));
        assert!(cache.contains(&"a"));
        assert!(cache.contains(&"c"));
        assert_eq!(cache.current_bytes(), 8);
        assert_eq!(cache.len(), 2);

        // Oversized item is skipped without panicking.
        cache.insert("huge", vec![9u8; 20], 20);
        assert!(!cache.contains(&"huge"));

        // Overwrite shrinks/grows correctly.
        cache.insert("a", vec![5u8; 6], 6);
        assert_eq!(cache.current_bytes(), 10);
        assert!(cache.contains(&"c"));
    }
}
