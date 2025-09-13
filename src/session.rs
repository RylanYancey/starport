use bytes::BufMut;

#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Debug, Default)]
pub struct Session {
    pub idx: u32,
    pub tag: u32,
}

impl Session {
    pub const ZERO: Self = Self { idx: 0, tag: 0 };

    pub fn new(index: usize, tag: u32) -> Self {
        Self { idx: index as u32, tag }
    }

    pub fn index(self) -> usize {
        self.idx as usize
    }

    pub fn tag(self) -> u32 {
        self.tag
    }

    pub fn to_bytes(self) -> [u8; 8] {
        let mut buf = [0u8; 8];
        let mut ptr = &mut buf[..];
        ptr.put_u32_le(self.idx);
        ptr.put_u32_le(self.tag);
        buf
    }
}

impl std::hash::Hash for Session {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        state.write_u32(self.tag());
    }
}

/// HashMap that just uses the tag (generated with getrandom) without hashing.
pub type SessionMap<V> = std::collections::HashMap<Session, V, nohash_hasher::BuildNoHashHasher<u32>>;

/// Modified Generational Arena that uses an RNG tag instead of a generation.
/// Credit goes to https://github.com/fitzgen/generational-arena/blob/master/src/lib.rs#L815
pub struct SessionArena<T> {
    slots: Vec<Slot<T>>,
    free_head: Option<usize>,
    len: usize,
    rng: SessionRng,
}

impl<T> SessionArena<T> {
    pub fn new() -> Self {
        Self {
            slots: Vec::new(),
            free_head: None,
            len: 0,
            rng: SessionRng::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn capacity(&self) -> usize {
        self.slots.capacity()
    }

    pub fn reserve(&mut self, additional: usize) {
        let start = self.slots.len();
        let end = self.slots.len() + additional;
        let old_head = self.free_head;
        self.slots.reserve_exact(additional);
        self.slots.extend((start..end).map(|i| {
            if i == end - 1 {
                Slot::Free { next_free: old_head }
            } else {
                Slot::Free { next_free: Some(i + 1) }
            }
        }));
        self.free_head = Some(start);
    }

    pub fn insert(&mut self, item: T) -> Session {
        let i = self.alloc_slot();
        let tag = self.rng.next();
        self.slots[i] = Slot::Occupied { item, tag };
        Session::new(i, tag)
    }

    pub fn insert_with<F>(&mut self, f: F) -> Session
    where
        F: FnOnce(Session) -> T
    {
        let i = self.alloc_slot();
        let tag = self.rng.next();
        let session = Session::new(i, tag);
        let item = (f)(session);
        self.slots[i] = Slot::Occupied { item, tag };
        session
    }

    pub fn remove(&mut self, session: Session) -> Option<T> {
        let index = session.index();
        
        if index >= self.slots.len() {
            return None;
        }

        match self.slots[index] {
            Slot::Occupied { tag, .. } if tag == session.tag() => {
                let slot = std::mem::replace(
                    &mut self.slots[index],
                    Slot::Free { next_free: self.free_head }
                );
                self.free_head = Some(index);
                self.len -= 1;

                match slot {
                    Slot::Occupied { item, .. } => Some(item),
                    _ => unreachable!()
                }
            },
            _ => None,
        }
    }

    fn alloc_slot(&mut self) -> usize {
        match self.free_head {
            None => {
                let additional = if self.capacity() == 0 { 1 } else {
                    self.slots.len()
                };

                self.reserve(additional);
                self.alloc_slot()
            },
            Some(i) => match self.slots[i] {
                Slot::Occupied { .. } => panic!("Free List Corruption"),
                Slot::Free { next_free } => {
                    self.free_head = next_free;
                    self.len += 1;
                    i
                }
            }
        }
    }

    pub fn get(&self, s: Session) -> Option<&T> {
        match self.slots.get(s.index()) {
            Some(Slot::Occupied { item, tag }) if *tag == s.tag() => {
                Some(item)
            },
            _ => None
        }
    }

    pub fn get_mut(&mut self, s: Session) -> Option<&mut T> {
        match self.slots.get_mut(s.index()) {
            Some(Slot::Occupied { item, tag }) if *tag == s.tag() => {
                Some(item)
            },
            _ => None
        }
    }

    pub fn iter(&self) -> impl Iterator<Item=(Session, &T)> {
        self.slots.iter().enumerate().filter_map(|(i, slot)| {
            if let Slot::Occupied { item, tag } = slot {
                let session = Session::new(i, *tag);
                Some((session, item))
            } else {
                None
            }
        })
    }

    pub fn iter_mut(&mut self) -> impl Iterator<Item=(Session, &mut T)> {
        self.slots.iter_mut().enumerate().filter_map(|(i, slot)| {
            if let Slot::Occupied { item, tag } = slot {
                let session = Session::new(i, *tag);
                Some((session, item))
            } else {
                None
            }
        })
    }

    pub fn values(&self) -> impl Iterator<Item=&T> {
        self.slots.iter().filter_map(|slot| {
            if let Slot::Occupied { item, .. } = slot {
                Some(item)
            } else {
                None
            }
        })
    }

    pub fn values_mut(&mut self) -> impl Iterator<Item=&mut T> {
        self.slots.iter_mut().filter_map(|slot| {
            if let Slot::Occupied { item, .. } = slot {
                Some(item)
            } else {
                None
            }
        })
    }

    pub fn retain<F>(&mut self, mut f: F)
    where
        F: FnMut(Session, &mut T) -> bool
    {
        for (i, slot) in self.slots.iter_mut().enumerate() {
            if let Slot::Occupied { item, tag } = slot {
                let session = Session::new(i, *tag);
                if !(f)(session, item) {
                    *slot = Slot::Free { next_free: self.free_head };
                    self.free_head = Some(i);
                    self.len -= 1;
                }
            }
        }
    }

    pub fn extract<F>(&mut self, f: F) -> ExtractIf<'_, T, F>
    where
        F: FnMut(Session, &mut T) -> bool
    {
        ExtractIf {
            f, 
            arena: self,
            curr: 0
        }
    }
}

enum Slot<T> {
    Occupied { item: T, tag: u32 },
    Free { next_free: Option<usize> },
}

/// RNG for session tag generation that re-seeds with getrandom every 16 tags. 
/// Uses a 32-bit wyrand impl.
struct SessionRng {
    state: u32,
    count: u32,  
}

impl SessionRng {
    fn new() -> Self {
        Self { state: 0x94b9_5bdb, count: 0 }
    }

    fn next(&mut self) -> u32 {
        if self.count & 15 == 0 {
            self.reseed()
        } else {
            self.state = self.state.wrapping_add(0x78bd_642f);
        }
        self.count += 1;
        let r = u64::from(self.state).wrapping_mul(u64::from(self.state ^ 0xa0b4_28db));
        ((r >> 32) ^ r) as u32
    }

    fn reseed(&mut self) {
        self.state ^= getrandom::u32().unwrap_or_else(|e| {
            #[cfg(debug_assertions)]
            log::warn!("getrandom failed with error: '{e}'");
            (web_time::SystemTime::now()
                .duration_since(web_time::UNIX_EPOCH)
                .unwrap()
                .as_nanos() & 0xFFFFFFFF) as u32
        });
    }
}

pub struct ExtractIf<'a, T, F>
where
    F: FnMut(Session, &mut T) -> bool
{
    f: F,
    arena: &'a mut SessionArena<T>,
    curr: usize,
}

impl<'a, T, F> Iterator for ExtractIf<'a, T, F>
where
    F: FnMut(Session, &mut T) -> bool
{
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        while self.curr < self.arena.slots.len() {
            if let Slot::Occupied { item, tag } = &mut self.arena.slots[self.curr] {
                let session = Session::new(self.curr, *tag);
                if (self.f)(session, item) {
                    self.curr += 1;
                    return self.arena.remove(session);
                }
            }  
            self.curr += 1;
        }

        None
    }
}

#[cfg(test)]
mod tests {
    use super::SessionArena;
    use std::collections::HashMap;

    #[test]
    fn session_arena_get() {
        let mut arena = SessionArena::new();
        let s1 = arena.insert(8);
        let s2 = arena.insert(16);
        let s3 = arena.insert(32);
        let s4 = arena.insert(64);
        assert_eq!(Some(8), arena.get(s1).copied());
        assert_eq!(Some(16), arena.get(s2).copied());
        assert_eq!(Some(32), arena.get(s3).copied());
        assert_eq!(Some(64), arena.get(s4).copied());
    }

    #[test]
    fn session_arena_remove() {
        let mut arena = SessionArena::new();
        let s1 = arena.insert(8);
        let s2 = arena.insert(16);
        let s3 = arena.insert(32);
        assert_eq!(Some(16), arena.remove(s2));
        let s4 = arena.insert(64);
        assert_eq!(Some(8), arena.remove(s1));
        let s5 = arena.insert(128);
        let s6 = arena.insert(256);
        assert_eq!(4, arena.len());
        assert_eq!(Some(64), arena.get(s4).copied());
        assert_eq!(Some(32), arena.remove(s3));
        assert_eq!(Some(128), arena.get(s5).copied());
        let s7 = arena.insert(512);
        assert_eq!(Some(128), arena.remove(s5));
        assert_eq!(Some(512), arena.remove(s7));
        assert_eq!(Some(256), arena.remove(s6));
    }

    #[test]
    fn session_arena_iter() {
        let mut arena = SessionArena::new();
        let mut check = HashMap::new();

        for i in 0..1024 {
            let session = arena.insert(i);
            check.insert(i, session);
        }

        assert_eq!(arena.len(), 1024);

        for (session, item) in arena.iter() {
            assert_eq!(Some(session), check.remove(item));
        }

        assert_eq!(check.len(), 0);
    }

    #[test]
    fn session_arena_extract() {
        let mut arena = SessionArena::new();
        for i in 0..1024 {
            arena.insert(i);
        }
        for _ in arena.extract(|_, i| *i % 2 == 0) {}
        assert_eq!(arena.len(), 512);
        for item in arena.values() {
            assert_ne!(*item % 2, 0, "{item}");
        }
    }
}