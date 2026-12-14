// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Hands out pieces of one file to connections.

use std::collections::HashMap;
use std::ops::Range;

use crate::ranges::RangeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Claim {
    pub id: usize,
    pub start: u64,
    pub end: u64,
}

/// The piece size for a drive written from the front: an even share of the
/// file for each connection, so a small one still splits, but no more than
/// `largest`, which bounds how far ahead any connection can be.
pub fn ordered_piece(total: u64, split: usize, largest: u64) -> u64 {
    (total / split.max(1) as u64).clamp((1 << 20).min(largest), largest)
}

#[derive(Debug)]
pub struct Scheduler {
    pending: Vec<Range<u64>>,
    active: HashMap<usize, Range<u64>>,
    next_id: usize,
    min_piece: u64,
}

impl Scheduler {
    pub fn new(total: u64, done: &RangeSet, split: usize, min_piece: u64) -> Self {
        let min_piece = min_piece.max(1);
        let mut pending = done.missing(total);
        while pending.len() < split {
            let Some((i, len)) = pending
                .iter()
                .enumerate()
                .map(|(i, r)| (i, r.end - r.start))
                .max_by_key(|&(_, len)| len)
            else {
                break;
            };
            if len < 2 * min_piece {
                break;
            }
            let mid = pending[i].start + len / 2;
            let tail = mid..pending[i].end;
            pending[i].end = mid;
            pending.insert(i + 1, tail);
        }
        Self { pending, active: HashMap::new(), next_id: 0, min_piece }
    }

    /// Pieces of at most `piece` bytes handed out from the front, so the file
    /// is written nearly in order.
    pub fn in_order(total: u64, done: &RangeSet, piece: u64) -> Self {
        let piece = piece.max(1);
        let pending = done
            .missing(total)
            .into_iter()
            .flat_map(|gap| {
                (gap.start..gap.end)
                    .step_by(piece as usize)
                    .map(move |start| start..(start + piece).min(gap.end))
            })
            .collect();
        Self { pending, active: HashMap::new(), next_id: 0, min_piece: (piece / 4).max(1) }
    }

    /// The next waiting piece, or else the second half of the largest active one.
    pub fn claim(&mut self) -> Option<Claim> {
        let range = if self.pending.is_empty() {
            self.steal()?
        } else {
            self.pending.remove(0)
        };
        let id = self.next_id;
        self.next_id += 1;
        self.active.insert(id, range.clone());
        Some(Claim { id, start: range.start, end: range.end })
    }

    fn steal(&mut self) -> Option<Range<u64>> {
        let victim = self.active.values_mut().max_by_key(|r| r.end - r.start)?;
        let left = victim.end - victim.start;
        if left < 2 * self.min_piece {
            return None;
        }
        let mid = victim.start + left / 2;
        let tail = mid..victim.end;
        victim.end = mid;
        Some(tail)
    }

    /// Records `n` received bytes and returns how many still belong to this claim.
    pub fn advance(&mut self, id: usize, n: u64) -> u64 {
        let Some(r) = self.active.get_mut(&id) else {
            return 0;
        };
        let accepted = n.min(r.end - r.start);
        r.start += accepted;
        accepted
    }

    pub fn end_of(&self, id: usize) -> u64 {
        self.active.get(&id).map_or(0, |r| r.end)
    }

    /// Ends a claim; anything it did not receive waits for another.
    pub fn release(&mut self, id: usize) {
        if let Some(r) = self.active.remove(&id)
            && r.start < r.end
        {
            let at = self.pending.partition_point(|p| p.start < r.start);
            self.pending.insert(at, r);
        }
    }

    pub fn is_complete(&self) -> bool {
        self.pending.is_empty() && self.active.values().all(|r| r.start == r.end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ranges::RangeSet;

    const M: u64 = 1 << 20;

    #[test]
    fn steals_half() {
        let mut s = Scheduler::new(8 * M, &RangeSet::default(), 1, M);
        let a = s.claim().unwrap();
        let b = s.claim().unwrap();
        assert_eq!((b.start, b.end), (4 * M, 8 * M));
        assert_eq!(s.end_of(a.id), 4 * M);
        assert_eq!(s.advance(a.id, 5 * M), 4 * M);
    }

    #[test]
    fn no_steal_below_min() {
        let mut s = Scheduler::new(M, &RangeSet::default(), 1, M);
        s.claim().unwrap();
        assert!(s.claim().is_none());
    }

    #[test]
    fn initial_split() {
        let mut s = Scheduler::new(8 * M, &RangeSet::default(), 4, M);
        let starts: Vec<u64> = (0..4).map(|_| s.claim().unwrap().start).collect();
        assert_eq!(starts, vec![0, 2 * M, 4 * M, 6 * M]);
    }

    #[test]
    fn in_order_pieces_stay_at_the_front() {
        let mut done = RangeSet::default();
        done.insert(0..M);
        let mut s = Scheduler::in_order(64 * M, &done, 4 * M);
        let claims: Vec<Claim> = (0..3).map(|_| s.claim().unwrap()).collect();
        let spans: Vec<(u64, u64)> = claims.iter().map(|c| (c.start, c.end)).collect();
        assert_eq!(spans, [(M, 5 * M), (5 * M, 9 * M), (9 * M, 13 * M)]);
        // A released remainder is the next thing handed out.
        s.advance(claims[0].id, M);
        s.release(claims[0].id);
        assert_eq!(s.claim().unwrap().start, 2 * M);
    }

    #[test]
    fn in_order_covers_the_whole_file() {
        let mut s = Scheduler::in_order(10 * M + 5, &RangeSet::default(), 4 * M);
        let mut got = RangeSet::default();
        while let Some(c) = s.claim() {
            let n = s.advance(c.id, u64::MAX);
            got.insert(c.start..c.start + n);
            s.release(c.id);
        }
        assert!(s.is_complete());
        assert_eq!(got.covered(), 10 * M + 5);
    }

    #[test]
    fn small_files_still_split_when_written_in_order() {
        assert_eq!(ordered_piece(6 * M, 8, 16 * M), M);
        assert_eq!(ordered_piece(64 * M, 8, 16 * M), 8 * M);
        assert_eq!(ordered_piece(4096 * M, 8, 16 * M), 16 * M);
        assert_eq!(ordered_piece(100, 8, 4 * M), M);
    }

    #[test]
    fn only_missing_is_handed_out() {
        let mut done = RangeSet::default();
        done.insert(M..3 * M);
        let mut s = Scheduler::new(4 * M, &done, 8, M);
        let mut got = RangeSet::default();
        while let Some(c) = s.claim() {
            let n = s.advance(c.id, u64::MAX);
            got.insert(c.start..c.start + n);
        }
        assert!(s.is_complete());
        assert_eq!(got.covered(), 2 * M);
        assert_eq!(got.covered_in(M..3 * M), 0);
    }

    #[test]
    fn random_operations_never_overlap() {
        let total = 64 * M + 12_345;
        let mut s = Scheduler::new(total, &RangeSet::default(), 8, M);
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut rand = move |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        // (claim id, next offset)
        let mut live: Vec<(usize, u64)> = Vec::new();
        let mut got = RangeSet::default();
        let mut accepted = 0;
        for _ in 0..100_000 {
            if s.is_complete() {
                break;
            }
            match rand(10) {
                0 | 1 => {
                    if live.len() < 8
                        && let Some(c) = s.claim()
                    {
                        live.push((c.id, c.start));
                    }
                }
                2 => {
                    if !live.is_empty() {
                        let i = rand(live.len() as u64) as usize;
                        s.release(live.swap_remove(i).0);
                    }
                }
                _ => {
                    if !live.is_empty() {
                        let i = rand(live.len() as u64) as usize;
                        let (id, at) = live[i];
                        let n = s.advance(id, rand(M) + 1);
                        assert_eq!(got.covered_in(at..at + n), 0, "overlap at {at}");
                        got.insert(at..at + n);
                        accepted += n;
                        live[i].1 += n;
                        if live[i].1 == s.end_of(id) {
                            s.release(id);
                            live.swap_remove(i);
                        }
                    }
                }
            }
        }
        assert!(s.is_complete());
        assert_eq!(accepted, total);
        assert_eq!(got.covered(), total);
    }
}
