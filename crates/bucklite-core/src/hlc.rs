use crate::error::{BuckliteError, Result};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::cmp::Ordering;
use std::fmt;
use std::str::FromStr;

/// Hybrid Logical Clock tuple `(wall_ms, counter, node_id)` per `docs/wire-format-v1.md` Section 7.
///
/// Ordered lexicographically by `(wall_ms, counter, node_id)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hlc {
    pub wall_ms: u64,
    pub counter: u16,
    pub node_id: String,
}

impl Hlc {
    pub fn new(wall_ms: u64, counter: u16, node_id: impl Into<String>) -> Self {
        Self {
            wall_ms,
            counter,
            node_id: node_id.into(),
        }
    }

    /// Advances this clock for a local event given the current wall-clock time in epoch ms.
    pub fn tick(&mut self, now_ms: u64) -> Hlc {
        if now_ms > self.wall_ms {
            self.wall_ms = now_ms;
            self.counter = 0;
        } else {
            self.counter = self.counter.saturating_add(1);
        }
        self.clone()
    }

    /// Merges a remote HLC timestamp into this clock given the current wall-clock time in epoch ms.
    pub fn receive(&mut self, remote: &Hlc, now_ms: u64) -> Hlc {
        if now_ms > self.wall_ms && now_ms > remote.wall_ms {
            self.wall_ms = now_ms;
            self.counter = 0;
        } else if self.wall_ms == remote.wall_ms {
            self.counter = self.counter.max(remote.counter).saturating_add(1);
        } else if remote.wall_ms > self.wall_ms {
            self.wall_ms = remote.wall_ms;
            self.counter = remote.counter.saturating_add(1);
        } else {
            self.counter = self.counter.saturating_add(1);
        }
        self.clone()
    }
}

impl Ord for Hlc {
    fn cmp(&self, other: &Self) -> Ordering {
        self.wall_ms
            .cmp(&other.wall_ms)
            .then_with(|| self.counter.cmp(&other.counter))
            .then_with(|| self.node_id.cmp(&other.node_id))
    }
}

impl PartialOrd for Hlc {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for Hlc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{:04x}:{}", self.wall_ms, self.counter, self.node_id)
    }
}

impl FromStr for Hlc {
    type Err = BuckliteError;

    fn from_str(s: &str) -> Result<Self> {
        let mut parts = s.splitn(3, ':');
        let wall_str = parts
            .next()
            .ok_or_else(|| BuckliteError::invalid_input(format!("invalid HLC string: {s:?}")))?;
        let ctr_str = parts
            .next()
            .ok_or_else(|| BuckliteError::invalid_input(format!("invalid HLC string: {s:?}")))?;
        let node_id = parts
            .next()
            .ok_or_else(|| BuckliteError::invalid_input(format!("invalid HLC string: {s:?}")))?;
        if node_id.is_empty() {
            return Err(BuckliteError::invalid_input(format!(
                "invalid HLC string (empty node_id): {s:?}"
            )));
        }
        let wall_ms = wall_str
            .parse::<u64>()
            .map_err(|_| BuckliteError::invalid_input(format!("invalid HLC wall_ms in {s:?}")))?;
        let counter = u16::from_str_radix(ctr_str, 16)
            .map_err(|_| BuckliteError::invalid_input(format!("invalid HLC counter in {s:?}")))?;
        Ok(Self {
            wall_ms,
            counter,
            node_id: node_id.to_string(),
        })
    }
}

impl Serialize for Hlc {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for Hlc {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hlc_tick_receive_and_ordering() {
        let mut a = Hlc::new(1000, 0, "node-a");
        let t1 = a.tick(1000);
        assert_eq!(t1.counter, 1);
        let t2 = a.tick(900); // clock regression
        assert_eq!(t2.wall_ms, 1000);
        assert_eq!(t2.counter, 2);

        let remote = Hlc::new(1000, 5, "node-b");
        let t3 = a.receive(&remote, 950);
        assert_eq!(t3.wall_ms, 1000);
        assert_eq!(t3.counter, 6);
        assert_eq!(t3.node_id, "node-a");

        assert!(t1 < t2);
        assert!(t2 < remote);
        assert!(remote < t3);

        let s = t3.to_string();
        assert_eq!(s, "1000:0006:node-a");
        assert_eq!(s.parse::<Hlc>().unwrap(), t3);
    }
}
