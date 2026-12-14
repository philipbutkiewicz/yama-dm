// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! A set of byte offsets, kept as sorted, separate half-open ranges.

use std::ops::Range;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Vec<(u64, u64)>", into = "Vec<(u64, u64)>")]
pub struct RangeSet(Vec<Range<u64>>);

impl TryFrom<Vec<(u64, u64)>> for RangeSet {
    type Error = String;

    fn try_from(pairs: Vec<(u64, u64)>) -> Result<Self, String> {
        let mut set = RangeSet::default();
        for (start, end) in pairs {
            if start > end {
                return Err(format!("range {start}..{end} is backwards"));
            }
            set.insert(start..end);
        }
        Ok(set)
    }
}

impl From<RangeSet> for Vec<(u64, u64)> {
    fn from(set: RangeSet) -> Self {
        set.0.into_iter().map(|r| (r.start, r.end)).collect()
    }
}

impl RangeSet {
    /// Adds `r`, merging it with ranges it overlaps or touches.
    pub fn insert(&mut self, r: Range<u64>) {
        if r.start >= r.end {
            return;
        }
        let first = self.0.partition_point(|x| x.end < r.start);
        let last = self.0.partition_point(|x| x.start <= r.end);
        let mut merged = r;
        if first < last {
            merged.start = merged.start.min(self.0[first].start);
            merged.end = merged.end.max(self.0[last - 1].end);
        }
        self.0.splice(first..last, [merged]);
    }

    pub fn covered(&self) -> u64 {
        self.0.iter().map(|r| r.end - r.start).sum()
    }

    pub fn covered_in(&self, r: Range<u64>) -> u64 {
        let first = self.0.partition_point(|x| x.end <= r.start);
        self.0[first..]
            .iter()
            .take_while(|x| x.start < r.end)
            .map(|x| x.end.min(r.end).saturating_sub(x.start.max(r.start)))
            .sum()
    }

    /// The gaps within `0..total`.
    pub fn missing(&self, total: u64) -> Vec<Range<u64>> {
        let mut gaps = Vec::new();
        let mut at = 0;
        for r in &self.0 {
            if r.start >= total {
                break;
            }
            if r.start > at {
                gaps.push(at..r.start);
            }
            at = r.end;
        }
        if at < total {
            gaps.push(at..total);
        }
        gaps
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge() {
        let mut s = RangeSet::default();
        s.insert(0..10);
        s.insert(20..30);
        s.insert(10..20);
        assert_eq!(s.covered(), 30);
        assert_eq!(s.missing(40), vec![30..40]);
    }

    #[test]
    fn overlaps_and_queries() {
        let mut s = RangeSet::default();
        s.insert(5..10);
        s.insert(30..40);
        s.insert(8..32);
        s.insert(3..3);
        assert_eq!(s.covered(), 35);
        assert_eq!(s.covered_in(0..7), 2);
        assert_eq!(s.missing(50), vec![0..5, 40..50]);
        assert_eq!(s.missing(7), vec![0..5]);
    }

    #[test]
    fn serializes_as_pairs_and_normalises() {
        let s: RangeSet = serde_json::from_str("[[10,20],[0,10],[5,5]]").unwrap();
        assert_eq!(serde_json::to_string(&s).unwrap(), "[[0,20]]");
        assert!(serde_json::from_str::<RangeSet>("[[9,3]]").is_err());
    }
}
