//! Compact representation of a range of chunk hashes with O(log n) storage.
//!
//! # Background: The Aggregated Hash Algorithm
//!
//! The existing [`aggregated_node_hash`] algorithm computes a file-level hash
//! from a sequence of chunk hashes `[(hash, size)]` by iteratively collapsing
//! groups of nodes into parent nodes.  Each pass scans left-to-right, using
//! [`next_merge_cut`] to decide where to split the sequence into groups:
//!
//! ```text
//! next_merge_cut(slice) → group_len:
//!     if len ≤ 2:            return len          (MIN_GROUP_SIZE = 2)
//!     for i in 2..MAX_GROUP_SIZE:                 (MAX_GROUP_SIZE = 9)
//!         if hash[i] % 4 == 0: return i + 1      (natural cut)
//!     return MAX_GROUP_SIZE                       (forced cut at max)
//! ```
//!
//! Each group is merged into a single parent node via [`merged_hash_of_sequence`],
//! which hashes the textual representation of `"hash : size\n"` for each child.
//! The pass is repeated on the resulting shorter sequence until one node remains.
//! With a mean branching factor of 4, this converges in O(log₄ n) passes.
//!
//! The key properties of `next_merge_cut` that this module exploits:
//!
//! - **Hash-dependent cuts**: a group boundary at position `i` is triggered when `hash[i] % 4 == 0` ("natural cut") --
//!   determined solely by that node's hash, independent of neighbors.
//! - **Bounded groups**: every group has at least `MIN_GROUP_SIZE=2` and at most `MAX_GROUP_SIZE=9` nodes.
//! - **Forward-only scanning**: `next_merge_cut` scans forward from the group start.  A group boundary depends only on
//!   nodes within the group (at most `MAX_GROUP_SIZE` nodes ahead of the start).
//!
//! # Problem
//!
//! `aggregated_node_hash` requires all chunks in memory at once -- O(n) storage.
//! For files with 100M+ chunks, this is impractical.  We want to:
//!
//! 1. Represent a sub-range of chunks compactly in O(log n) space.
//! 2. Merge adjacent sub-ranges without reconstructing the full list.
//! 3. Compute the final hash identically to `aggregated_node_hash` when all sub-ranges covering the file are merged.
//!
//! # Solution: The Hump Representation
//!
//! A `MerkleHashSubtree` stores the partially-aggregated state of a contiguous
//! range of chunks as a "hump" -- a structure that ascends in aggregation
//! level from left to right, peaks, then descends:
//!
//! ```text
//!   Level 3:            [  peak  ]
//!   Level 2:        [left] [peak] [right]
//!   Level 1:    [left  ]   [peak]   [  right]
//!   Level 0: [left     ]   [peak]   [     right]
//!
//! Flat storage: [L0_left, L1_left, L2_left, L3_peak, L2_right, L1_right, L0_right]
//! Levels:       [(l0, r0),  (l1, r1),  (l2, r2),  (l3, r3)]
//! ```
//!
//! At each level:
//! - **left** = unstable prefix: nodes before the first stable group boundary.
//! - **right** = unstable suffix: nodes after the last complete group.
//! - **promoted** nodes (the merged groups between the boundaries) move to the next level up, becoming the input for
//!   the next iteration.
//!
//! This is stored as a flat `Vec<Node>` with a `Vec<(left_count, right_count)>`
//! index.  Since both left and right at each level are bounded by O(1) nodes
//! (due to stable cut points), and there are O(log n) levels, total storage
//! is O(log n).
//!
//! ## Measured scaling (100M hashes streamed in batches of 1000):
//!
//! ```text
//!    total_chunks      nodes   levels   worst_nodes
//!            1000         40        4            92
//!           10000        115        5           202
//!          100000        323        5           323
//!         1000000        175        8           450
//!        10000000        318        9           567
//!       100000000        439       10           726
//! ```
//!
//! # Stable Cut Points
//!
//! The central algorithmic challenge: when a range doesn't start at position 0
//! (`at_start=false`) or doesn't end at the file boundary (`at_end=false`),
//! how do we know which groups are safe to merge?
//!
//! ## Forward stability (`find_stable_start`)
//!
//! A "stable start" is a position `m` in the sequence such that `m` is always
//! a group boundary regardless of what nodes precede it.  This lets us merge
//! everything from `m` onward without knowing the left context.
//!
//! **Algorithm**:  Scan left-to-right for positions where `is_natural_cut(hash)`
//! is true (ignoring the min/max group size bounds).  Call these "unbounded cuts".
//! When we find three consecutive unbounded cuts `c0, c1, c2` where both gaps
//! `c1-c0` and `c2-c1` are in the range `(MIN_GROUP_SIZE, MAX_GROUP_SIZE-1)`,
//! then `c1+1` is a stable group boundary.
//!
//! **Why this works**: `next_merge_cut` scans forward from a group start and
//! cuts at the first natural cut in `[MIN_GROUP_SIZE, MAX_GROUP_SIZE)`.  The
//! gap constraints ensure that `c1` cannot be absorbed into an earlier group
//! (the group starting before `c0` can reach at most `c0`, since `c0` is a
//! natural cut within the valid window).  The group starting after `c0` will
//! see `c1` within its valid window.  So `c1` is always the cut point, and
//! `c1+1` always starts a new group.
//!
//! ```text
//! Pseudocode:
//!     prev_prev_cut = None
//!     prev_cut = None
//!     for each position with is_natural_cut(hash):
//!         if prev_cut and prev_prev_cut:
//!             if valid_gap(pos - prev_cut) and valid_gap(prev_cut - prev_prev_cut):
//!                 return prev_cut + 1
//!         prev_prev_cut = prev_cut
//!         prev_cut = pos
//!     return None
//! ```
//!
//! ## Backward stability (`find_stable_end`)
//!
//! The mirror of `find_stable_start`: scans right-to-left for natural cuts
//! and finds three consecutive ones with valid gaps.  Returns `c1+1` as the
//! last position where group boundaries are stable regardless of what comes
//! after.
//!
//! ```text
//! Pseudocode:
//!     next_next_cut = None
//!     next_cut = None
//!     for each position with is_natural_cut(hash), scanning right-to-left:
//!         if next_cut and next_next_cut:
//!             if valid_gap(next_cut - pos) and valid_gap(next_next_cut - next_cut):
//!                 return next_cut + 1
//!         next_next_cut = next_cut
//!         next_cut = pos
//!     return None
//! ```
//!
//! # Building a Hump (`build_hump`)
//!
//! Given a slice of level-0 chunks and boundary flags, iteratively applies
//! `split_and_promote` to produce the hump:
//!
//! ```text
//! build_hump(chunks, at_start, at_end):
//!     current = chunks
//!     left_levels = []
//!     right_levels = []
//!
//!     loop:
//!         level_at_start = at_start AND all previous lefts are empty
//!         level_at_end   = at_end   AND all previous rights are empty
//!
//!         (prefix, promoted, suffix) = split_and_promote(current, level_at_start, level_at_end)
//!
//!         left_levels.push(prefix)
//!         right_levels.push(suffix)
//!
//!         if promoted is empty:   break
//!         if promoted.len() == 1: push to top level, break
//!         current = promoted
//!
//!     return flatten_hump(left_levels, right_levels)
//! ```
//!
//! # Split and Promote (`split_and_promote`)
//!
//! The core per-level operation.  Given a sequence of nodes at the same
//! aggregation level, partitions them into three parts:
//!
//! ```text
//! split_and_promote(nodes, at_start, at_end) → (prefix, promoted, suffix):
//!     if len ≤ 1: return (nodes, [], [])
//!
//!     // Find the mergeable region
//!     stable_start = 0              if at_start
//!                  = find_stable_start(nodes)  otherwise
//!     stable_end   = len            if at_end
//!                  = find_stable_end(nodes[stable_start..]) + stable_start  otherwise
//!
//!     if no stable region found: return (nodes, [], [])
//!
//!     prefix = nodes[..stable_start]
//!     suffix = nodes[stable_end..]
//!     mergeable = nodes[stable_start..stable_end]
//!
//!     // Merge groups within the stable region
//!     promoted = []
//!     pos = 0
//!     while pos < mergeable.len():
//!         cut_len = next_merge_cut(mergeable[pos..])
//!         promoted.push(merged_hash_of_sequence(mergeable[pos..pos+cut_len]))
//!         pos += cut_len
//!
//!     return (prefix, promoted, suffix)
//! ```
//!
//! # Merging Two Humps (`merge_into`)
//!
//! Given two adjacent `MerkleHashSubtree`s (self = left, other = right),
//! merges `other` into `self` in place.  At each level, the full node
//! sequence at that level from both humps, plus any carry-up from the
//! level below, is reassembled and re-split:
//!
//! ```text
//! merge_into(self, other):
//!     carry = []
//!
//!     for level in 0..max(self.num_levels, other.num_levels):
//!         full = self.left_at(level)
//!              + self.right_at(level)
//!              + carry
//!              + other.left_at(level)
//!              + other.right_at(level)
//!
//!         level_at_start = combined_at_start AND all lower lefts empty
//!         level_at_end   = combined_at_end   AND all lower rights empty
//!
//!         (prefix, promoted, suffix) = split_and_promote(full, level_at_start, level_at_end)
//!
//!         new_left[level]  = prefix
//!         new_right[level] = suffix
//!         carry = promoted
//!
//!     // Handle remaining carry (may need additional levels)
//!     while carry.len() > 1:
//!         (prefix, promoted, suffix) = split_and_promote(carry, ...)
//!         push prefix/suffix as new level
//!         carry = promoted
//!     if carry.len() == 1:
//!         push as top level
//!
//!     self = flatten_hump(new_left, new_right)
//! ```
//!
//! **Complexity**: The total number of nodes across all levels in each hump
//! is O(log n), so the merge processes O(log n) nodes total -- not O(n).
//!
//! # Computing the Final Hash (`final_hash`)
//!
//! When both `at_start` and `at_end` are true, `build_hump` fully collapses
//! the sequence: every level has empty left and right except the topmost,
//! which contains a single node.  That node's hash equals
//! `aggregated_node_hash(all_chunks)`.
//!
//! ```text
//! final_hash():
//!     if not (at_start and at_end): return None
//!     if empty: return default_hash
//!     // Invariant: fully-closed hump has a single node at the top level
//!     return top_level.left[0].hash
//! ```
//!
//! # Flat Storage Layout (`flatten_hump`)
//!
//! The hump is stored as a single flat `Vec<Node>` with all lefts first
//! (ascending by level), then all rights (descending by level):
//!
//! ```text
//! nodes = [L0_left..., L1_left..., ..., Lk_left..., Lk_right..., ..., L1_right..., L0_right...]
//! levels = [(l0_count, r0_count), (l1_count, r1_count), ..., (lk_count, rk_count)]
//! ```
//!
//! Access is via `left_offset(level)` and `right_offset(level)` computed
//! from the cumulative sums of the level counts.

use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};

use super::MerkleHash;
#[cfg(debug_assertions)]
use super::aggregated_hashes::aggregated_node_hash;
use super::aggregated_hashes::{
    MAX_GROUP_SIZE, MAX_MERGE_BUF_SIZE, MIN_GROUP_SIZE, is_natural_cut, merged_hash_of_sequence_buf, next_merge_cut,
};
use crate::error::CoreError;

type Node = (MerkleHash, u64);

/// Human-readable serialization wrapper for a `Node` that renders the hash as
/// a hex string.  Used only when the serializer is human-readable (JSON, YAML,
/// etc.); binary formats serialize `Node` tuples directly.
#[derive(Serialize, Deserialize)]
struct HexNode {
    #[serde(with = "super::data_hash::hex::serde")]
    hash: MerkleHash,
    size: u64,
}

/// Scan forward for the first position where `is_natural_cut(hash)` is true,
/// ignoring `MIN_GROUP_SIZE` / `MAX_GROUP_SIZE` bounds.  Returns the index
/// within the slice, or `None` if no natural cut exists.
#[inline]
fn next_cut_unbounded(hashes: &[Node]) -> Option<usize> {
    for (i, &(h, _)) in hashes.iter().enumerate() {
        if is_natural_cut(h) {
            return Some(i);
        }
    }
    None
}

/// Scan backward for the last position where `is_natural_cut(hash)` is true,
/// ignoring `MIN_GROUP_SIZE` / `MAX_GROUP_SIZE` bounds.  Returns the index
/// within the slice, or `None` if no natural cut exists.
#[inline]
fn prev_cut_unbounded(hashes: &[Node]) -> Option<usize> {
    (0..hashes.len()).rev().find(|&i| is_natural_cut(hashes[i].0))
}

/// Find the first stable group boundary scanning left-to-right.
///
/// A position `m` is "stable" if it is always a group boundary regardless
/// of what nodes precede this slice.  This requires three consecutive
/// natural-cut positions `c0 < c1 < c2` where both gaps are in the range
/// `(MIN_GROUP_SIZE, MAX_GROUP_SIZE - 1)`.  The stable point is `c1 + 1`.
///
/// The two-gap requirement is necessary because `next_merge_cut` skips the
/// first `MIN_GROUP_SIZE` positions -- a natural cut at `c0` could be
/// absorbed into a group that started before the slice.  The gap from `c0`
/// to `c1` ensures that `c1` falls within the scan window of any group that
/// could contain `c0`.  The gap from `c1` to `c2` provides the same
/// guarantee for `c1` itself, making `c1 + 1` unconditionally stable.
///
/// Returns `None` if the slice is too short or lacks the required pattern.
pub fn find_stable_start(nodes: &[Node]) -> Option<usize> {
    if nodes.len() < MIN_GROUP_SIZE + 1 {
        return None;
    }

    let valid_gap = |gap: usize| gap > MIN_GROUP_SIZE && gap < MAX_GROUP_SIZE - 1;

    let mut prev_prev_cut: Option<usize> = None;
    let mut prev_cut: Option<usize> = None;
    let mut pos = 0;

    while pos < nodes.len() {
        if let Some(offset) = next_cut_unbounded(&nodes[pos..]) {
            let cut_pos = pos + offset;

            if let Some(pc) = prev_cut
                && valid_gap(cut_pos - pc)
                && let Some(ppc) = prev_prev_cut
                && valid_gap(pc - ppc)
            {
                return Some(pc + 1);
            }

            prev_prev_cut = prev_cut;
            prev_cut = Some(cut_pos);
            pos = cut_pos + 1;
        } else {
            break;
        }
    }

    None
}

/// Find the last stable group boundary scanning right-to-left.
///
/// The mirror of [`find_stable_start`].  A position `m` is "stable from
/// the right" if it is always a group boundary regardless of what nodes
/// are appended after this slice.  This lets us merge everything before
/// `m` without knowing the right context.
///
/// Scans right-to-left for natural-cut positions and requires three
/// consecutive ones `c0 < c1 < c2` with both gaps in the valid range.
/// Returns `c1 + 1` as the stable end point; everything from `c1 + 1`
/// onward is the unstable suffix that cannot yet be merged.
///
/// The reason that the logic there is a bit more complicated is that
/// we don't actually know whether or not that last cut point was due
/// to the end of the sequence, i.e. the end of the file.  In the
/// chunking case, we know this contextually, but here if we append to
/// a file, we load the last chunk hashes as a MerkleSubTree where the
/// end is not fixed, but it turns out the last chunk cut point is
/// actually only there cause it was the end in that case and we don't
/// know that here.
pub fn find_stable_end(nodes: &[Node]) -> Option<usize> {
    if nodes.len() < MIN_GROUP_SIZE + 1 {
        return None;
    }

    let valid_gap = |gap: usize| gap > MIN_GROUP_SIZE && gap < MAX_GROUP_SIZE - 1;

    let mut next_next_cut: Option<usize> = None;
    let mut next_cut: Option<usize> = None;
    let mut pos = nodes.len();

    while pos > 0 {
        if let Some(offset) = prev_cut_unbounded(&nodes[..pos]) {
            let cut_pos = offset;

            if let Some(nc) = next_cut
                && valid_gap(nc - cut_pos)
                && let Some(nnc) = next_next_cut
                && valid_gap(nnc - nc)
            {
                return Some(nc + 1);
            }

            next_next_cut = next_cut;
            next_cut = Some(cut_pos);
            pos = cut_pos;
        } else {
            break;
        }
    }

    None
}

/// Compactly represents a contiguous range of chunk hashes that have been
/// partially aggregated using the hierarchical merging algorithm.
///
/// See the [module-level documentation](self) for the full algorithmic
/// description, pseudocode, and storage analysis.
///
/// # Fields
///
/// - `nodes`:  Flat storage of all hump nodes.  Layout is all left-side nodes ascending by level, then all right-side
///   nodes descending by level.  See [`flatten_hump`] for details.
/// - `levels`: Per-level `(left_count, right_count)` pairs indexing into `nodes`.
/// - `left_offsets`: Pre-computed cumulative left offsets for O(1) access.
/// - `right_offsets`: Pre-computed cumulative right offsets for O(1) access.
/// - `at_start`: `true` if this range begins at position 0 of the full chunk sequence (left boundary is known).
/// - `at_end`: `true` if this range ends at the last chunk of the full sequence (right boundary is known).
/// - `debug_chunks`: (debug builds only) the original level-0 chunks, retained to verify that `final_hash()` matches
///   `aggregated_node_hash`. Populated by [`from_chunks`] and empty after [`deserialize`] (the chunk list is not
///   recoverable from the hump). A merge keeps `debug_chunks` only when both operands tracked theirs; otherwise it is
///   cleared so the partial list never drives a false-positive invariant check.
#[derive(Clone, Debug)]
pub struct MerkleHashSubtree {
    nodes: Vec<Node>,
    levels: Vec<(usize, usize)>,
    /// Pre-computed: left_offsets[i] = sum of levels[0..i].0
    left_offsets: Vec<usize>,
    /// Pre-computed: right_offsets[i] = total_left + sum of levels[i+1..].1
    right_offsets: Vec<usize>,
    at_start: bool,
    at_end: bool,

    #[cfg(debug_assertions)]
    debug_chunks: Vec<Node>,
}

/// Pre-compute left and right offset arrays into existing buffers.
#[inline]
fn compute_offsets_into(levels: &[(usize, usize)], left_offsets: &mut Vec<usize>, right_offsets: &mut Vec<usize>) {
    let n = levels.len();
    left_offsets.clear();
    left_offsets.reserve(n);
    right_offsets.clear();
    right_offsets.reserve(n);

    // left_offsets[i] = sum of levels[0..i].0
    let mut cumulative_left: usize = 0;
    for &(lc, _) in levels {
        left_offsets.push(cumulative_left);
        cumulative_left += lc;
    }

    // right_offsets[i] = total_left + sum of levels[i+1..].1
    let total_left = cumulative_left;
    let mut cumulative_right_after: usize = levels.iter().map(|&(_, rc)| rc).sum();
    for &(_, rc) in levels {
        cumulative_right_after -= rc;
        right_offsets.push(total_left + cumulative_right_after);
    }
}

/// Pre-compute left and right offset arrays from levels.
#[inline]
fn compute_offsets(levels: &[(usize, usize)]) -> (Vec<usize>, Vec<usize>) {
    let n = levels.len();
    let mut left_offsets = Vec::with_capacity(n);
    let mut right_offsets = Vec::with_capacity(n);
    compute_offsets_into(levels, &mut left_offsets, &mut right_offsets);
    (left_offsets, right_offsets)
}

impl Serialize for MerkleHashSubtree {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let human_readable = serializer.is_human_readable();
        let mut state = serializer.serialize_struct("MerkleHashSubtree", 4)?;

        if human_readable {
            let hex_nodes: Vec<HexNode> = self.nodes.iter().map(|&(hash, size)| HexNode { hash, size }).collect();
            state.serialize_field("nodes", &hex_nodes)?;
        } else {
            state.serialize_field("nodes", &self.nodes)?;
        }
        state.serialize_field("levels", &self.levels)?;
        state.serialize_field("at_start", &self.at_start)?;
        state.serialize_field("at_end", &self.at_end)?;
        state.end()
    }
}

impl<'de> Deserialize<'de> for MerkleHashSubtree {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let is_human_readable = deserializer.is_human_readable();

        #[derive(Deserialize)]
        struct HexRaw {
            nodes: Vec<HexNode>,
            levels: Vec<(usize, usize)>,
            at_start: bool,
            at_end: bool,
        }

        #[derive(Deserialize)]
        struct BinRaw {
            nodes: Vec<Node>,
            levels: Vec<(usize, usize)>,
            at_start: bool,
            at_end: bool,
        }

        let (nodes, levels, at_start, at_end) = if is_human_readable {
            let raw = HexRaw::deserialize(deserializer)?;
            let nodes = raw.nodes.into_iter().map(|hn| (hn.hash, hn.size)).collect();
            (nodes, raw.levels, raw.at_start, raw.at_end)
        } else {
            let raw = BinRaw::deserialize(deserializer)?;
            (raw.nodes, raw.levels, raw.at_start, raw.at_end)
        };

        let (left_offsets, right_offsets) = compute_offsets(&levels);

        Ok(MerkleHashSubtree {
            nodes,
            levels,
            left_offsets,
            right_offsets,
            at_start,
            at_end,
            #[cfg(debug_assertions)]
            debug_chunks: Vec::new(),
        })
    }
}

impl MerkleHashSubtree {
    /// Create a new `MerkleHashSubtree` from a slice of level-0 chunk hashes.
    ///
    /// - `at_start`: set `true` if `chunks[0]` is the first chunk of the entire file (left boundary is known).
    /// - `at_end`: set `true` if the last element of `chunks` is the final chunk (right boundary is known).
    ///
    /// Internally calls [`build_hump`] to produce the O(log n) hump
    /// representation.  In debug builds, retains the original chunks
    /// and verifies `final_hash()` against `aggregated_node_hash()`.
    pub fn from_chunks(at_start: bool, chunks: &[Node], at_end: bool) -> Self {
        let (nodes, levels) = build_hump(chunks, at_start, at_end);
        let (left_offsets, right_offsets) = compute_offsets(&levels);
        let result = Self {
            nodes,
            levels,
            left_offsets,
            right_offsets,
            at_start,
            at_end,
            #[cfg(debug_assertions)]
            debug_chunks: chunks.to_vec(),
        };

        #[cfg(debug_assertions)]
        result.verify_invariants();

        result
    }

    pub fn num_nodes(&self) -> usize {
        self.nodes.len()
    }

    pub fn num_levels(&self) -> usize {
        self.levels.len()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Slice of the left-side (prefix) nodes at the given level.
    #[inline]
    fn left_at(&self, level: usize) -> &[Node] {
        let start = self.left_offsets[level];
        &self.nodes[start..start + self.levels[level].0]
    }

    /// Slice of the right-side (suffix) nodes at the given level.
    #[inline]
    fn right_at(&self, level: usize) -> &[Node] {
        let start = self.right_offsets[level];
        &self.nodes[start..start + self.levels[level].1]
    }

    /// Merge an adjacent `MerkleHashSubtree` into this one, consuming it on the right.
    ///
    /// After the call, `self` represents the combined range: it inherits
    /// its own `at_start` and `other`'s `at_end`.
    ///
    /// Returns `Err(InvalidArguments)` if `self.at_end` is true (nothing
    /// can follow the end) or `other.at_start` is true (the start cannot
    /// appear on the right side of a merge).
    ///
    /// Internally delegates to [`merge_into_impl`] with a temporary buffer.
    /// When merging many ranges in a loop, prefer [`merge`] which reuses
    /// a single buffer across all iterations.
    pub fn merge_into(&mut self, other: &MerkleHashSubtree) -> crate::error::Result<()> {
        let mut buffers = CHRMergeBuffers::new();
        self.merge_into_impl(other, &mut buffers)
    }

    /// Merge multiple adjacent ranges via left-to-right iterative merge.
    ///
    /// Reuses a single [`CHRMergeBuffers`] across all iterations to
    /// avoid repeated allocation when merging hundreds of small ranges.
    /// Returns an empty fully-closed range if `ranges` is empty.
    pub fn merge(ranges: &[MerkleHashSubtree]) -> crate::error::Result<MerkleHashSubtree> {
        match ranges.len() {
            0 => Ok(MerkleHashSubtree::from_chunks(true, &[], true)),
            1 => Ok(ranges[0].clone()),
            _ => {
                let mut result = ranges[0].clone();
                let mut buffers = CHRMergeBuffers::new();
                for range in &ranges[1..] {
                    result.merge_into_impl(range, &mut buffers)?;
                }
                Ok(result)
            },
        }
    }

    /// Core merge implementation using caller-provided reusable buffers.
    ///
    /// Merges `other` (the right neighbor) into `self` (the left neighbor).
    /// After the call, `self` represents the combined range with
    /// `self.at_start` unchanged and `self.at_end` taken from `other`.
    ///
    /// At each level, the full node sequence from both humps plus any
    /// carry from the level below is reassembled:
    ///
    /// ```text
    /// full = self.left_at(l) + self.right_at(l) + carry + other.left_at(l) + other.right_at(l)
    /// ```
    ///
    /// This is then passed to [`split_and_promote`] which produces the
    /// new level's prefix, promoted nodes (carry to next level), and
    /// suffix.  The total work is O(total nodes across all levels) =
    /// O(log n).
    fn merge_into_impl(&mut self, other: &MerkleHashSubtree, buf: &mut CHRMergeBuffers) -> crate::error::Result<()> {
        if self.at_end {
            return Err(CoreError::InvalidArguments);
        }
        if other.at_start {
            return Err(CoreError::InvalidArguments);
        }

        // A subtree with nodes but no `debug_chunks` was deserialized rather than built
        // via `from_chunks` (its chunk list is unrecoverable from the hump). Capture this
        // for `self` now, before its node array is rebuilt below; see the `debug_chunks`
        // merge block at the end of this function.
        #[cfg(debug_assertions)]
        let self_untracked = !self.nodes.is_empty() && self.debug_chunks.is_empty();

        let combined_at_start = self.at_start;
        let combined_at_end = other.at_end;

        let max_levels = self.num_levels().max(other.num_levels());

        let estimated_total = self.num_nodes() + other.num_nodes() + 16;
        let estimated_levels = max_levels + 2;

        buf.out_left_nodes.clear();
        buf.out_left_nodes.reserve(estimated_total);
        buf.out_right_nodes.clear();
        buf.out_right_nodes.reserve(estimated_total / 2);
        buf.levels.clear();
        buf.levels.reserve(estimated_levels);
        buf.carry.clear();
        buf.promoted.clear();

        let mut all_lefts_empty = true;
        let mut all_rights_empty = true;

        for level in 0..max_levels {
            let lr_left = if level < self.num_levels() {
                self.left_at(level)
            } else {
                &[]
            };
            let lr_right = if level < self.num_levels() {
                self.right_at(level)
            } else {
                &[]
            };
            let rr_left = if level < other.num_levels() {
                other.left_at(level)
            } else {
                &[]
            };
            let rr_right = if level < other.num_levels() {
                other.right_at(level)
            } else {
                &[]
            };

            buf.full.clear();
            buf.full.extend_from_slice(lr_left);
            buf.full.extend_from_slice(lr_right);
            buf.full.extend_from_slice(&buf.carry);
            buf.full.extend_from_slice(rr_left);
            buf.full.extend_from_slice(rr_right);

            let level_at_start = combined_at_start && all_lefts_empty;
            let level_at_end = combined_at_end && all_rights_empty;

            buf.promoted.clear();
            let (prefix_len, suffix_len) =
                split_and_promote(&buf.full, level_at_start, level_at_end, &mut buf.promoted, &mut buf.merge_buf);

            buf.out_left_nodes.extend_from_slice(&buf.full[..prefix_len]);
            buf.out_right_nodes.extend_from_slice(&buf.full[buf.full.len() - suffix_len..]);

            if prefix_len > 0 {
                all_lefts_empty = false;
            }
            if suffix_len > 0 {
                all_rights_empty = false;
            }

            buf.levels.push((prefix_len, suffix_len));
            std::mem::swap(&mut buf.carry, &mut buf.promoted);
        }

        while !buf.carry.is_empty() {
            if buf.carry.len() == 1 {
                buf.out_left_nodes.extend_from_slice(&buf.carry);
                buf.levels.push((buf.carry.len(), 0));
                buf.carry.clear();
            } else {
                let at_start_here = combined_at_start && all_lefts_empty;
                let at_end_here = combined_at_end && all_rights_empty;

                buf.promoted.clear();
                let (prefix_len, suffix_len) =
                    split_and_promote(&buf.carry, at_start_here, at_end_here, &mut buf.promoted, &mut buf.merge_buf);

                buf.out_left_nodes.extend_from_slice(&buf.carry[..prefix_len]);
                buf.out_right_nodes
                    .extend_from_slice(&buf.carry[buf.carry.len() - suffix_len..]);

                if prefix_len > 0 {
                    all_lefts_empty = false;
                }
                if suffix_len > 0 {
                    all_rights_empty = false;
                }

                buf.levels.push((prefix_len, suffix_len));
                std::mem::swap(&mut buf.carry, &mut buf.promoted);
            }
        }

        // Trim empty trailing levels
        while buf.levels.len() > 1 && buf.levels.last() == Some(&(0, 0)) {
            buf.levels.pop();
        }

        // Build final flat node array: all lefts, then rights in reverse level order.
        self.nodes.clear();
        self.nodes.reserve(buf.out_left_nodes.len() + buf.out_right_nodes.len());
        self.nodes.extend_from_slice(&buf.out_left_nodes);
        {
            let mut end = buf.out_right_nodes.len();
            for &(_, rc) in buf.levels.iter().rev() {
                let start = end - rc;
                self.nodes.extend_from_slice(&buf.out_right_nodes[start..end]);
                end = start;
            }
        }

        self.levels.clear();
        self.levels.extend_from_slice(&buf.levels);
        compute_offsets_into(&self.levels, &mut self.left_offsets, &mut self.right_offsets);
        self.at_start = combined_at_start;
        self.at_end = combined_at_end;

        #[cfg(debug_assertions)]
        {
            // `debug_chunks` only reconstructs the full chunk list end-to-end when BOTH
            // operands tracked theirs. If either side was deserialized (nodes present but
            // no `debug_chunks`), the concatenation would be incomplete and
            // `verify_invariants` would compare `final_hash()` (over the full merged tree)
            // against `aggregated_node_hash` of a partial list — a guaranteed false
            // positive. In that case, drop `debug_chunks` so the invariant disables itself.
            let other_untracked = !other.nodes.is_empty() && other.debug_chunks.is_empty();
            if self_untracked || other_untracked {
                self.debug_chunks.clear();
            } else {
                self.debug_chunks.extend_from_slice(&other.debug_chunks);
            }
            self.verify_invariants();
        }

        Ok(())
    }

    /// Returns the final aggregated hash if both boundaries are known.
    ///
    /// Requires `at_start == true` and `at_end == true`.  When both are
    /// set, [`build_hump`] fully collapses the sequence: all lower levels
    /// have `left_count == 0` and `right_count == 0`, and the topmost
    /// level contains exactly one node whose hash equals
    /// `aggregated_node_hash(all_original_chunks)`.
    ///
    /// Returns `None` if either boundary is unknown.
    pub fn final_hash(&self) -> Option<MerkleHash> {
        if !self.at_start || !self.at_end {
            return None;
        }

        if self.nodes.is_empty() {
            return Some(MerkleHash::default());
        }

        let top = self.levels.len() - 1;

        debug_assert!(
            self.levels.iter().take(top).all(|(l, r)| *l == 0 && *r == 0),
            "Fully-closed hump should have empty lower levels, but found: {:?}",
            &self.levels[..top]
        );

        let top_left = self.left_at(top);
        debug_assert!(self.right_at(top).is_empty());
        debug_assert_eq!(top_left.len(), 1);

        Some(top_left[0].0)
    }

    /// (Debug only) Verify that `final_hash()` matches `aggregated_node_hash`
    /// applied to the stored `debug_chunks`.  Only runs when both boundaries
    /// are known, providing an end-to-end correctness check.
    #[cfg(debug_assertions)]
    fn verify_invariants(&self) {
        if !self.at_start || !self.at_end {
            return;
        }
        if self.debug_chunks.is_empty() {
            return;
        }

        let expected = aggregated_node_hash(&self.debug_chunks);
        let got = self.final_hash().expect("at_start and at_end both true");
        assert_eq!(
            expected,
            got,
            "MerkleHashSubtree invariant: final_hash mismatch.\n\
             Expected: {expected:x}\nGot: {got:x}\n\
             Num debug_chunks: {}, num_nodes: {}",
            self.debug_chunks.len(),
            self.nodes.len(),
        );
    }
}

/// Reusable scratch buffers for [`MerkleHashSubtree::merge_into_impl`].
///
/// Creating one of these and passing it to repeated `merge_into_impl`
/// calls avoids re-allocating the working vectors on every merge.
/// The buffers grow to their high-water mark and are reused via
/// `clear()` + `reserve()` on each call.
struct CHRMergeBuffers {
    out_left_nodes: Vec<Node>,
    out_right_nodes: Vec<Node>,
    levels: Vec<(usize, usize)>,
    carry: Vec<Node>,
    full: Vec<Node>,
    promoted: Vec<Node>,
    merge_buf: [u8; MAX_MERGE_BUF_SIZE],
}

impl CHRMergeBuffers {
    fn new() -> Self {
        Self {
            out_left_nodes: Vec::new(),
            out_right_nodes: Vec::new(),
            levels: Vec::new(),
            carry: Vec::new(),
            full: Vec::new(),
            promoted: Vec::new(),
            merge_buf: [0u8; MAX_MERGE_BUF_SIZE],
        }
    }
}

/// Build the hump representation from a flat slice of nodes.
///
/// Iteratively applies [`split_and_promote`] to partition nodes into
/// prefix (left), promoted (next level's input), and suffix (right).
/// The `at_start` / `at_end` flags propagate upward: a level is
/// `level_at_start` only if `at_start` is true AND all lower left
/// levels are empty (meaning no prefix was carved off below, so this
/// level truly starts at the beginning of the sequence).  Similarly
/// for `level_at_end`.
///
/// Terminates when promotion produces 0 nodes (everything went to
/// prefix/suffix) or exactly 1 node (the root of the hump).
fn build_hump(chunks: &[Node], at_start: bool, at_end: bool) -> (Vec<Node>, Vec<(usize, usize)>) {
    if chunks.len() <= 1 {
        return (chunks.to_vec(), vec![(chunks.len(), 0)]);
    }

    let est_side = (chunks.len() / 4).clamp(8, MAX_GROUP_SIZE * 12);
    let mut out_left_nodes: Vec<Node> = Vec::with_capacity(est_side);
    let mut out_right_nodes: Vec<Node> = Vec::with_capacity(est_side);
    let mut levels: Vec<(usize, usize)> = Vec::with_capacity(12);
    let mut promoted: Vec<Node> = Vec::with_capacity(chunks.len() / 2 + 1);
    let mut merge_buf = [0u8; MAX_MERGE_BUF_SIZE];

    let mut all_lefts_empty = true;
    let mut all_rights_empty = true;

    // Level 0 reads directly from `chunks` without cloning the full input slice.
    let (prefix_len, suffix_len) = split_and_promote(chunks, at_start, at_end, &mut promoted, &mut merge_buf);
    out_left_nodes.extend_from_slice(&chunks[..prefix_len]);
    out_right_nodes.extend_from_slice(&chunks[chunks.len() - suffix_len..]);
    if prefix_len > 0 {
        all_lefts_empty = false;
    }
    if suffix_len > 0 {
        all_rights_empty = false;
    }
    levels.push((prefix_len, suffix_len));

    if promoted.len() == 1 {
        out_left_nodes.extend_from_slice(&promoted);
        levels.push((promoted.len(), 0));
    } else if promoted.len() > 1 {
        let mut current = Vec::with_capacity(promoted.len() / 2 + 1);
        std::mem::swap(&mut current, &mut promoted);

        loop {
            let level_at_start = at_start && all_lefts_empty;
            let level_at_end = at_end && all_rights_empty;

            promoted.clear();
            let (prefix_len, suffix_len) =
                split_and_promote(&current, level_at_start, level_at_end, &mut promoted, &mut merge_buf);

            out_left_nodes.extend_from_slice(&current[..prefix_len]);
            out_right_nodes.extend_from_slice(&current[current.len() - suffix_len..]);

            if prefix_len > 0 {
                all_lefts_empty = false;
            }
            if suffix_len > 0 {
                all_rights_empty = false;
            }

            levels.push((prefix_len, suffix_len));

            if promoted.is_empty() {
                break;
            }
            if promoted.len() == 1 {
                out_left_nodes.extend_from_slice(&promoted);
                levels.push((promoted.len(), 0));
                break;
            }

            std::mem::swap(&mut current, &mut promoted);
        }
    }

    // Build final flat node array: all lefts, then rights in reverse level order
    let mut nodes = out_left_nodes;
    {
        let mut end = out_right_nodes.len();
        for &(_, rc) in levels.iter().rev() {
            let start = end - rc;
            nodes.extend_from_slice(&out_right_nodes[start..end]);
            end = start;
        }
    }

    (nodes, levels)
}

/// The core per-level operation: partition nodes into `(prefix_len, suffix_len)`,
/// appending promoted nodes to the caller-provided `promoted` buffer.
///
/// 1. **Determine the mergeable region**:
///    - Left boundary: position 0 if `at_start`, else [`find_stable_start`].
///    - Right boundary: `len` if `at_end`, else [`find_stable_end`].
///    - If no stable boundaries found, all nodes go to prefix (no promotion).
///
/// 2. **Merge groups within the stable region** using [`next_merge_cut`] and [`merged_hash_of_sequence`].  Each group
///    of 2-9 nodes becomes one promoted node appended to `promoted`.
///
/// 3. **Return**:
///    - `prefix_len`: number of nodes before the left stable boundary (hump's left side).
///    - `suffix_len`: number of nodes after the right stable boundary (hump's right side).
///
/// The prefix and suffix are each bounded by `O(MAX_GROUP_SIZE * K)` where
/// `K` is the number of natural cuts needed for stability (typically 3),
/// so they contribute O(1) nodes per level.
///
/// The caller can slice `nodes[..prefix_len]` and
/// `nodes[nodes.len()-suffix_len..]` to get the actual data.
#[inline]
fn split_and_promote(
    nodes: &[Node],
    at_start: bool,
    at_end: bool,
    promoted: &mut Vec<Node>,
    merge_buf: &mut [u8; MAX_MERGE_BUF_SIZE],
) -> (usize, usize) {
    if nodes.len() <= 1 {
        return (nodes.len(), 0);
    }

    let stable_start = if at_start {
        0
    } else {
        match find_stable_start(nodes) {
            Some(idx) => idx,
            None => return (nodes.len(), 0),
        }
    };

    let stable_end = if at_end {
        nodes.len()
    } else {
        match find_stable_end(&nodes[stable_start..]) {
            Some(idx) => stable_start + idx,
            None => return (nodes.len(), 0),
        }
    };

    if stable_start >= stable_end {
        return (nodes.len(), 0);
    }

    let prefix_len = stable_start;
    let suffix_len = nodes.len() - stable_end;
    let mergeable = &nodes[stable_start..stable_end];

    let mut pos = 0;
    while pos < mergeable.len() {
        let remaining = &mergeable[pos..];
        let cut_len = next_merge_cut(remaining);
        promoted.push(merged_hash_of_sequence_buf(&remaining[..cut_len], merge_buf));
        pos += cut_len;
    }

    (prefix_len, suffix_len)
}

#[cfg(test)]
mod tests {
    use rand::rngs::SmallRng;
    use rand::{RngExt, SeedableRng};

    use super::*;
    use crate::merklehash::xorb_hash;

    fn random_chunks(rng: &mut SmallRng, n: usize) -> Vec<Node> {
        (0..n)
            .map(|_| {
                let seed = rng.random::<u64>();
                (MerkleHash::random_from_seed(seed), rng.random_range(100..10000))
            })
            .collect()
    }

    fn compute_cuts_from(nodes: &[Node], start: usize) -> Vec<usize> {
        let mut cuts = Vec::new();
        let mut pos = start;
        while pos < nodes.len() {
            let remaining = &nodes[pos..];
            if remaining.is_empty() {
                break;
            }
            let cut_len = next_merge_cut(remaining);
            pos += cut_len;
            cuts.push(pos);
        }
        cuts
    }

    fn verify_stable_with_random_prefixes(nodes: &[Node], m: usize, rng: &mut SmallRng, num_prefixes: usize) -> bool {
        for _ in 0..num_prefixes {
            let prefix_len = rng.random_range(1..50);
            let prefix = random_chunks(rng, prefix_len);

            let mut combined = prefix;
            combined.extend_from_slice(nodes);

            let adjusted_m = prefix_len + m;
            let cuts = compute_cuts_from(&combined, 0);

            if !cuts.contains(&adjusted_m) {
                return false;
            }
        }
        true
    }

    fn verify_stable_end_with_random_suffixes(
        nodes: &[Node],
        m: usize,
        rng: &mut SmallRng,
        num_suffixes: usize,
    ) -> bool {
        for _ in 0..num_suffixes {
            let suffix_len = rng.random_range(1..50);
            let suffix = random_chunks(rng, suffix_len);

            let mut combined = nodes.to_vec();
            combined.extend_from_slice(&suffix);

            let cuts = compute_cuts_from(&combined, 0);

            if !cuts.contains(&m) {
                return false;
            }
        }
        true
    }

    // ========================================================================
    // Stability verification tests
    // ========================================================================

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_find_stable_start_with_random_prefixes() {
        let mut rng = SmallRng::seed_from_u64(42);
        let mut tested = 0;

        for _ in 0..1000 {
            let n = rng.random_range(15..100);
            let nodes = random_chunks(&mut rng, n);

            if let Some(stable) = find_stable_start(&nodes) {
                tested += 1;
                assert!(
                    verify_stable_with_random_prefixes(&nodes, stable, &mut rng, 500),
                    "find_stable_start returned {stable} for n={n}, but it is NOT stable under random prefixes"
                );
            }
        }

        assert!(tested > 100, "Too few sequences had stable points: {tested}");
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_stability_exhaustive_prefix_lengths() {
        let mut rng = SmallRng::seed_from_u64(123);

        for trial in 0..500 {
            let n = rng.random_range(15..60);
            let nodes = random_chunks(&mut rng, n);

            if let Some(stable) = find_stable_start(&nodes) {
                for prefix_len in 1..=(2 * MAX_GROUP_SIZE + 2) {
                    for _ in 0..20 {
                        let prefix = random_chunks(&mut rng, prefix_len);
                        let mut combined = prefix;
                        combined.extend_from_slice(&nodes);

                        let adjusted = prefix_len + stable;
                        let cuts = compute_cuts_from(&combined, 0);

                        assert!(
                            cuts.contains(&adjusted),
                            "Trial {trial}: stable={stable} not a cut with {prefix_len}-element prefix. \
                             n={n}, adjusted={adjusted}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_find_stable_end_with_random_suffixes() {
        let mut rng = SmallRng::seed_from_u64(44);
        let mut tested = 0;

        for _ in 0..1000 {
            let n = rng.random_range(15..100);
            let nodes = random_chunks(&mut rng, n);

            if let Some(stable_end) = find_stable_end(&nodes) {
                tested += 1;
                assert!(
                    verify_stable_end_with_random_suffixes(&nodes, stable_end, &mut rng, 500),
                    "find_stable_end returned {stable_end} for n={n}, but it is NOT stable under random suffixes"
                );
            }
        }

        assert!(tested > 100, "Too few sequences had stable end points: {tested}");
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_stable_end_exhaustive_suffix_lengths() {
        let mut rng = SmallRng::seed_from_u64(125);

        for trial in 0..500 {
            let n = rng.random_range(15..60);
            let nodes = random_chunks(&mut rng, n);

            if let Some(stable_end) = find_stable_end(&nodes) {
                for suffix_len in 1..=(2 * MAX_GROUP_SIZE + 2) {
                    for _ in 0..20 {
                        let suffix = random_chunks(&mut rng, suffix_len);
                        let mut combined = nodes.clone();
                        combined.extend_from_slice(&suffix);

                        let cuts = compute_cuts_from(&combined, 0);

                        assert!(
                            cuts.contains(&stable_end),
                            "Trial {trial}: stable_end={stable_end} not a cut with {suffix_len}-element suffix. n={n}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_stable_start_implies_correct_merge() {
        let mut rng = SmallRng::seed_from_u64(555);

        for _trial in 0..500 {
            let n = rng.random_range(30..500);
            let chunks = random_chunks(&mut rng, n);

            let offset = rng.random_range(0..n.saturating_sub(20).max(1));
            if let Some(s) = find_stable_start(&chunks[offset..]) {
                let abs_stable = offset + s;
                if abs_stable < n && abs_stable > 0 {
                    let expected = xorb_hash(&chunks);
                    let mut merged = MerkleHashSubtree::from_chunks(true, &chunks[..abs_stable], false);
                    let r2 = MerkleHashSubtree::from_chunks(false, &chunks[abs_stable..], true);
                    merged.merge_into(&r2).unwrap();
                    assert_eq!(merged.final_hash().unwrap(), expected);
                }
            }
        }
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_stable_cut_found_in_long_sequences() {
        let mut rng = SmallRng::seed_from_u64(777);
        let mut found = 0;
        let trials = 1000;

        for _ in 0..trials {
            let n = rng.random_range(30..100);
            let nodes = random_chunks(&mut rng, n);
            if find_stable_start(&nodes).is_some() {
                found += 1;
            }
        }

        let rate = found as f64 / trials as f64;
        assert!(rate > 0.7, "Expected stable points in >70% of sequences of length 30-100, got {rate:.1}%");
    }

    // ========================================================================
    // MerkleHashSubtree correctness tests
    // ========================================================================

    #[test]
    fn test_empty() {
        let r = MerkleHashSubtree::from_chunks(true, &[], true);
        assert_eq!(r.final_hash(), Some(MerkleHash::default()));
    }

    #[test]
    fn test_single_chunk() {
        let h = MerkleHash::random_from_seed(42);
        let chunks = vec![(h, 1000u64)];
        let r = MerkleHashSubtree::from_chunks(true, &chunks, true);
        assert_eq!(r.final_hash(), Some(xorb_hash(&chunks)));
    }

    #[test]
    fn test_small_full_range() {
        let mut rng = SmallRng::seed_from_u64(12345);
        for n in 2..=30 {
            let chunks = random_chunks(&mut rng, n);
            let expected = xorb_hash(&chunks);
            let r = MerkleHashSubtree::from_chunks(true, &chunks, true);
            assert_eq!(r.final_hash().unwrap(), expected, "Failed for n={n}");
        }
    }

    #[test]
    fn test_no_final_hash_without_boundaries() {
        let chunks = vec![(MerkleHash::random_from_seed(1), 100)];
        assert!(MerkleHashSubtree::from_chunks(false, &chunks, true).final_hash().is_none());
        assert!(MerkleHashSubtree::from_chunks(true, &chunks, false).final_hash().is_none());
        assert!(MerkleHashSubtree::from_chunks(false, &chunks, false).final_hash().is_none());
    }

    #[test]
    fn test_two_way_merge_basic() {
        let mut rng = SmallRng::seed_from_u64(99);
        let chunks = random_chunks(&mut rng, 16);
        let expected = xorb_hash(&chunks);

        for split in 1..16 {
            let mut merged = MerkleHashSubtree::from_chunks(true, &chunks[..split], false);
            let r2 = MerkleHashSubtree::from_chunks(false, &chunks[split..], true);
            merged.merge_into(&r2).unwrap();
            assert_eq!(merged.final_hash().unwrap(), expected, "Failed split={split}");
        }
    }

    /// Merging a `from_chunks`-built subtree with a deserialized one (whose `debug_chunks`
    /// were stripped crossing the wire) must not trip the debug-only `verify_invariants`
    /// check. Regression for a false positive where the invariant compared the full merged
    /// `final_hash()` against `aggregated_node_hash` of only the tracked half.
    #[test]
    fn test_merge_with_deserialized_operand_no_false_positive() {
        let mut rng = SmallRng::seed_from_u64(0xDE6B6F);
        let chunks = random_chunks(&mut rng, 16);
        let expected = xorb_hash(&chunks);

        for split in 1..16 {
            let left = MerkleHashSubtree::from_chunks(true, &chunks[..split], false);
            let right = MerkleHashSubtree::from_chunks(false, &chunks[split..], true);

            // Round-trip `right` through serde exactly as a CAS stable subtree does: the
            // nodes survive, but `debug_chunks` is reset to empty on deserialize.
            let right_wire: MerkleHashSubtree = serde_json::from_str(&serde_json::to_string(&right).unwrap()).unwrap();

            let mut merged = left;
            merged.merge_into(&right_wire).unwrap();
            assert_eq!(merged.final_hash().unwrap(), expected, "split={split}");
        }
    }

    #[test]
    fn test_find_stable_start_basic() {
        let mut rng = SmallRng::seed_from_u64(777);
        let chunks = random_chunks(&mut rng, 200);

        if let Some(stable) = find_stable_start(&chunks) {
            assert!(stable >= MIN_GROUP_SIZE);
            assert!(stable <= chunks.len());
        }
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_two_way_merge_sweep_16() {
        let mut rng = SmallRng::seed_from_u64(42);
        for trial in 0..800 {
            let chunks = random_chunks(&mut rng, 16);
            let expected = xorb_hash(&chunks);

            let split = rng.random_range(1..16);
            let mut merged = MerkleHashSubtree::from_chunks(true, &chunks[..split], false);
            let r2 = MerkleHashSubtree::from_chunks(false, &chunks[split..], true);
            merged.merge_into(&r2).unwrap();
            assert_eq!(merged.final_hash().unwrap(), expected, "Failed trial {trial}, split at {split}");
        }
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_two_way_merge_scaling() {
        let mut rng = SmallRng::seed_from_u64(123);
        for n in (20..=200).step_by(4) {
            for _ in 0..200 {
                let chunks = random_chunks(&mut rng, n);
                let expected = xorb_hash(&chunks);

                let split = rng.random_range(1..n);
                let mut merged = MerkleHashSubtree::from_chunks(true, &chunks[..split], false);
                let r2 = MerkleHashSubtree::from_chunks(false, &chunks[split..], true);
                merged.merge_into(&r2).unwrap();
                assert_eq!(merged.final_hash().unwrap(), expected, "Failed n={n}, split={split}");
            }
        }
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_multi_way_merge() {
        let mut rng = SmallRng::seed_from_u64(987);
        for n in (16..=200).step_by(8) {
            for _ in 0..100 {
                let chunks = random_chunks(&mut rng, n);
                let expected = xorb_hash(&chunks);

                let num_splits = rng.random_range(2..=5usize.min(n - 1));
                let mut split_points: Vec<usize> = (0..num_splits).map(|_| rng.random_range(1..n)).collect();
                split_points.sort();
                split_points.dedup();
                if split_points.is_empty() {
                    split_points.push(n / 2);
                }

                let mut ranges = Vec::new();
                let mut prev = 0;
                for &sp in &split_points {
                    let is_start = prev == 0;
                    ranges.push(MerkleHashSubtree::from_chunks(is_start, &chunks[prev..sp], false));
                    prev = sp;
                }
                ranges.push(MerkleHashSubtree::from_chunks(false, &chunks[prev..], true));

                let merged = MerkleHashSubtree::merge(&ranges).unwrap();
                assert_eq!(merged.final_hash().unwrap(), expected, "Multi-way failed n={n}, splits={split_points:?}");
            }
        }
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_storage_is_log_n() {
        let mut rng = SmallRng::seed_from_u64(456);
        for n in [100, 500, 1000, 5000] {
            let chunks = random_chunks(&mut rng, n);

            let r = MerkleHashSubtree::from_chunks(false, &chunks, false);

            let log_n = (n as f64).log2().ceil() as usize;
            let max_expected = MAX_GROUP_SIZE * log_n * 3;

            assert!(r.num_nodes() <= max_expected, "n={n}, nodes={}, max={max_expected}", r.num_nodes());
        }
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_merge_with_existing_reference_hashes() {
        fn rh(h: u64) -> MerkleHash {
            if h == 0 {
                [0; 4].into()
            } else {
                MerkleHash::random_from_seed(h)
            }
        }

        let test_cases: Vec<Vec<u64>> = vec![
            vec![1, 2, 3],
            vec![1, 2, 1, 2, 3, 4],
            (0..8).collect(),
            (0..8).chain([1, 1, 1, 1]).collect(),
            (0..8).flat_map(|h| [h, h]).collect(),
        ];

        for seeds in &test_cases {
            let chunks: Vec<Node> = seeds.iter().map(|&s| (rh(s), s * 100)).collect();
            let expected = xorb_hash(&chunks);

            for split in 1..chunks.len() {
                let mut merged = MerkleHashSubtree::from_chunks(true, &chunks[..split], false);
                let r2 = MerkleHashSubtree::from_chunks(false, &chunks[split..], true);
                merged.merge_into(&r2).unwrap();
                assert_eq!(merged.final_hash().unwrap(), expected, "Reference failed: seeds={seeds:?}, split={split}");
            }
        }
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_three_way_merge_all_splits() {
        let mut rng = SmallRng::seed_from_u64(321);

        for n in [8, 12, 16, 20, 24] {
            let chunks = random_chunks(&mut rng, n);
            let expected = xorb_hash(&chunks);

            for s1 in 1..n - 1 {
                for s2 in s1 + 1..n {
                    let r1 = MerkleHashSubtree::from_chunks(true, &chunks[..s1], false);
                    let r2 = MerkleHashSubtree::from_chunks(false, &chunks[s1..s2], false);
                    let r3 = MerkleHashSubtree::from_chunks(false, &chunks[s2..], true);
                    let merged = MerkleHashSubtree::merge(&[r1, r2, r3]).unwrap();
                    assert_eq!(merged.final_hash().unwrap(), expected, "Three-way failed: n={n}, s1={s1}, s2={s2}");
                }
            }
        }
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_merge_preserves_log_storage() {
        let mut rng = SmallRng::seed_from_u64(789);

        for n in [100, 500, 1000] {
            let chunks = random_chunks(&mut rng, n);
            let split = n / 2;

            let mut merged = MerkleHashSubtree::from_chunks(true, &chunks[..split], false);
            let r2 = MerkleHashSubtree::from_chunks(false, &chunks[split..], true);
            merged.merge_into(&r2).unwrap();

            let log_n = (n as f64).log2().ceil() as usize;
            let max_expected = MAX_GROUP_SIZE * log_n * 3;

            assert!(
                merged.num_nodes() <= max_expected,
                "Merged n={n}: nodes={}, max={max_expected}",
                merged.num_nodes()
            );
        }
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_hump_invariants() {
        let mut rng = SmallRng::seed_from_u64(654);

        for n in [20, 50, 100, 200] {
            let chunks = random_chunks(&mut rng, n);

            for &(at_start, at_end) in &[(true, true), (true, false), (false, true), (false, false)] {
                let r = MerkleHashSubtree::from_chunks(at_start, &chunks, at_end);

                if r.levels.is_empty() {
                    continue;
                }

                for level in 0..r.num_levels() {
                    let left = r.left_at(level);
                    let right = r.right_at(level);
                    assert!(
                        left.len() + right.len() <= n,
                        "Level {level} has too many nodes: left={}, right={}",
                        left.len(),
                        right.len()
                    );
                }
            }
        }
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_merge_preserves_log_storage_multi() {
        let mut rng = SmallRng::seed_from_u64(790);

        for total in [200, 500, 1000, 2000] {
            let chunks = random_chunks(&mut rng, total);
            let expected = xorb_hash(&chunks);
            let log_n = (total as f64).log2().ceil() as usize;
            let max_expected = MAX_GROUP_SIZE * log_n * 3;

            let chunk_size = rng.random_range(10..50);
            let mut ranges: Vec<MerkleHashSubtree> = Vec::new();
            let mut pos = 0;
            while pos < total {
                let end = (pos + chunk_size).min(total);
                let is_start = pos == 0;
                let is_end = end == total;
                ranges.push(MerkleHashSubtree::from_chunks(is_start, &chunks[pos..end], is_end));
                pos = end;
            }

            let mut merged = ranges[0].clone();
            for range in &ranges[1..] {
                merged.merge_into(range).unwrap();
                assert!(
                    merged.num_nodes() <= max_expected,
                    "After merging, n={total}: nodes={}, max={max_expected}",
                    merged.num_nodes()
                );
            }

            assert_eq!(merged.final_hash().unwrap(), expected);
        }
    }

    /// Verify logarithmic storage growth by streaming millions of hashes
    /// in fixed-size batches. Measures node counts at milestones AND
    /// tracks worst-case node count across the entire streaming process.
    /// Uses at_end=false throughout to measure the open-ended streaming
    /// case (the one that actually matters for storage bounds).
    ///
    /// Run with: `cargo test --release -- test_storage_scaling_large --ignored --nocapture`
    #[test]
    #[ignore]
    fn test_storage_scaling_large() {
        let mut rng = SmallRng::seed_from_u64(12321);
        let batch_size = 1000;
        let milestones: Vec<usize> = vec![1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000];
        let max_milestone = *milestones.last().unwrap();

        let mut accumulated = MerkleHashSubtree::from_chunks(true, &random_chunks(&mut rng, batch_size), false);
        let mut total_chunks: usize = batch_size;
        let mut milestone_idx = 0;

        let mut results: Vec<(usize, usize, usize, usize)> = Vec::new();
        let mut worst_since_last: usize = accumulated.num_nodes();

        while total_chunks < max_milestone && milestone_idx < milestones.len() {
            let batch = random_chunks(&mut rng, batch_size);
            let batch_range = MerkleHashSubtree::from_chunks(false, &batch, false);
            accumulated.merge_into(&batch_range).unwrap();
            total_chunks += batch_size;

            worst_since_last = worst_since_last.max(accumulated.num_nodes());

            if total_chunks >= milestones[milestone_idx] {
                results.push((total_chunks, accumulated.num_nodes(), accumulated.num_levels(), worst_since_last));
                worst_since_last = 0;
                milestone_idx += 1;
            }
        }

        eprintln!("\n=== Storage scaling (batch_size={batch_size}, at_end=false throughout) ===");
        eprintln!("{:>15} {:>10} {:>8} {:>12} {:>12}", "total_chunks", "nodes", "levels", "nodes/log2", "worst/log2");
        for &(n, nodes, levels, worst) in &results {
            let log2_n = (n as f64).log2();
            eprintln!(
                "{n:>15} {nodes:>10} {levels:>8} {:>12.2} {:>12.2}",
                nodes as f64 / log2_n,
                worst as f64 / log2_n,
            );
        }

        for &(n, _nodes, _levels, worst) in &results {
            let log2_n = (n as f64).log2();
            let ratio = worst as f64 / log2_n;
            let bound = (MAX_GROUP_SIZE as f64) * 4.0;
            assert!(ratio < bound, "n={n}: worst_nodes={worst}, ratio={ratio:.1}, exceeds {bound:.0} * log2(n)",);
        }
    }

    // ========================================================================
    // Serialization tests
    // ========================================================================

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_json_round_trip() {
        let mut rng = SmallRng::seed_from_u64(42);

        for n in [0, 1, 5, 20, 100] {
            for &(at_start, at_end) in &[(true, true), (true, false), (false, true), (false, false)] {
                let chunks = random_chunks(&mut rng, n);
                let original = MerkleHashSubtree::from_chunks(at_start, &chunks, at_end);

                let json = serde_json::to_string(&original).unwrap();
                let deserialized: MerkleHashSubtree = serde_json::from_str(&json).unwrap();

                assert_eq!(original.nodes, deserialized.nodes, "n={n}");
                assert_eq!(original.levels, deserialized.levels, "n={n}");
                assert_eq!(original.left_offsets, deserialized.left_offsets, "n={n}");
                assert_eq!(original.right_offsets, deserialized.right_offsets, "n={n}");
                assert_eq!(original.at_start, deserialized.at_start, "n={n}");
                assert_eq!(original.at_end, deserialized.at_end, "n={n}");
            }
        }
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_json_format_has_hex_hashes() {
        let h = MerkleHash::random_from_seed(42);
        let chunks = vec![(h, 1000u64)];
        let r = MerkleHashSubtree::from_chunks(true, &chunks, true);

        let json = serde_json::to_string_pretty(&r).unwrap();

        assert!(json.contains(&h.hex()), "JSON should contain hex hash string:\n{json}");
        assert!(json.contains("\"hash\""), "JSON should have 'hash' field:\n{json}");
        assert!(json.contains("\"size\""), "JSON should have 'size' field:\n{json}");
        assert!(!json.contains("[0,"), "JSON should not contain raw u64 array for hash:\n{json}");
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_json_round_trip_preserves_merge_result() {
        let mut rng = SmallRng::seed_from_u64(99);
        let chunks = random_chunks(&mut rng, 50);
        let expected = xorb_hash(&chunks);

        let mut r1 = MerkleHashSubtree::from_chunks(true, &chunks[..20], false);
        let r2 = MerkleHashSubtree::from_chunks(false, &chunks[20..], true);
        r1.merge_into(&r2).unwrap();

        let json = serde_json::to_string(&r1).unwrap();
        let deserialized: MerkleHashSubtree = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.final_hash().unwrap(), expected);
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_postcard_round_trip() {
        let mut rng = SmallRng::seed_from_u64(42);

        for n in [0, 1, 5, 20, 100] {
            for &(at_start, at_end) in &[(true, true), (true, false), (false, true), (false, false)] {
                let chunks = random_chunks(&mut rng, n);
                let original = MerkleHashSubtree::from_chunks(at_start, &chunks, at_end);

                let bytes = postcard::to_allocvec(&original).unwrap();
                let deserialized: MerkleHashSubtree = postcard::from_bytes(&bytes).unwrap();

                assert_eq!(original.nodes, deserialized.nodes, "n={n}");
                assert_eq!(original.levels, deserialized.levels, "n={n}");
                assert_eq!(original.left_offsets, deserialized.left_offsets, "n={n}");
                assert_eq!(original.right_offsets, deserialized.right_offsets, "n={n}");
                assert_eq!(original.at_start, deserialized.at_start, "n={n}");
                assert_eq!(original.at_end, deserialized.at_end, "n={n}");
            }
        }
    }

    #[test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    fn test_postcard_smaller_than_json() {
        let mut rng = SmallRng::seed_from_u64(77);
        let chunks = random_chunks(&mut rng, 100);
        let r = MerkleHashSubtree::from_chunks(true, &chunks, true);

        let json_bytes = serde_json::to_string(&r).unwrap().len();
        let bin_bytes = postcard::to_allocvec(&r).unwrap().len();
        assert!(bin_bytes < json_bytes, "postcard ({bin_bytes}) should be smaller than JSON ({json_bytes})");
    }
}
