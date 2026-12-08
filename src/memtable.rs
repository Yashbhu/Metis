use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::Bound;

const REPACK_MIN_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy)]
struct Value {
    offset: usize,
    len: usize,
}

// Offsets stay valid when the backing buffer grows.
#[derive(Default)]
struct Arena(Vec<u8>);

impl Arena {
    fn allocate(&mut self, bytes: &[u8]) -> Value {
        let offset = self.0.len();
        self.0.extend_from_slice(bytes);
        Value {
            offset,
            len: bytes.len(),
        }
    }

    fn get(&self, value: Value) -> &[u8] {
        &self.0[value.offset..value.offset + value.len]
    }
}

#[derive(Default)]
pub(crate) struct Memtable {
    entries: BTreeMap<Vec<u8>, Option<Value>>,
    arena: Arena,
    obsolete_bytes: usize,
}

impl Memtable {
    pub(crate) fn insert(&mut self, key: Cow<'_, [u8]>, bytes: Option<&[u8]>) {
        let value = bytes.map(|bytes| self.arena.allocate(bytes));
        if let Some(existing) = self.entries.get_mut(key.as_ref()) {
            if let Some(old) = *existing {
                self.obsolete_bytes += old.len;
            }
            *existing = value;
        } else {
            self.entries.insert(key.into_owned(), value);
        }

        let live_bytes = self.arena.0.len() - self.obsolete_bytes;
        if self.obsolete_bytes >= REPACK_MIN_BYTES && self.obsolete_bytes >= live_bytes {
            let mut arena = Arena(Vec::with_capacity(live_bytes));
            for value in self.entries.values_mut().flatten() {
                *value = arena.allocate(self.arena.get(*value));
            }
            self.arena = arena;
            self.obsolete_bytes = 0;
        }
    }

    pub(crate) fn get(&self, key: &[u8]) -> Option<Option<&[u8]>> {
        self.entries
            .get(key)
            .map(|value| value.map(|value| self.arena.get(value)))
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&[u8], Option<&[u8]>)> {
        self.entries
            .iter()
            .map(|(key, value)| (key.as_slice(), value.map(|value| self.arena.get(value))))
    }

    pub(crate) fn range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> impl Iterator<Item = (&[u8], Option<&[u8]>)> + use<'_> {
        self.entries
            .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
            .map(|(key, value)| (key.as_slice(), value.map(|value| self.arena.get(value))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reclaims_overwritten_values_and_preserves_other_entries() {
        let mut memtable = Memtable::default();
        memtable.insert(Cow::Borrowed(b"keep"), Some(b"survivor"));
        memtable.insert(Cow::Borrowed(b"empty"), Some(b""));
        memtable.insert(Cow::Borrowed(b"deleted"), None);
        let mut value = vec![0; REPACK_MIN_BYTES];
        for i in 0..16 {
            value[0] = i;
            memtable.insert(Cow::Borrowed(b"hot"), Some(&value));
            assert_eq!(memtable.get(b"hot"), Some(Some(value.as_slice())));
        }
        assert!(memtable.arena.0.len() < 3 * REPACK_MIN_BYTES);
        memtable.insert(Cow::Borrowed(b"hot"), None);
        assert_eq!(memtable.arena.0.len(), b"survivor".len());
        assert_eq!(memtable.get(b"keep"), Some(Some(&b"survivor"[..])));
        assert_eq!(memtable.get(b"empty"), Some(Some(&[][..])));
        assert_eq!(memtable.get(b"deleted"), Some(None));
        assert_eq!(memtable.get(b"hot"), Some(None));
        assert_eq!(memtable.get(b"missing"), None);
    }
}
