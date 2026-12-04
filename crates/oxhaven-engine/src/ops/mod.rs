//! Table operations, one module per operation family.

pub mod agg;
pub mod asof;
pub mod columns_to_rows;
#[cfg(test)]
mod copied_tests;
pub mod crossjoin;
pub mod distinct;
pub mod filter;
#[cfg(test)]
mod flat_select_tests;
pub mod head_by;
pub mod hierarchical;
pub mod ide;
pub mod join;
pub mod key_table;
#[cfg(test)]
mod list_columns;
pub mod merge;
pub mod multi_join;
#[cfg(test)]
pub(crate) mod oracle;
pub mod partitioned;
pub mod range_join;
pub mod select;
pub mod snapshot;
pub mod sort;
pub mod transpose;
pub mod ungroup;
pub mod update_by;
pub(crate) mod zoned;

/// Makes room in `list` for `additional` more items, growing its capacity by a quarter at a
/// time instead of doubling it. For lists with an item per group or key, which can hold tens
/// of millions: doubling leaves up to half of such a list unused for good.
#[inline]
pub(crate) fn reserve_gently<T>(list: &mut Vec<T>, additional: usize) {
    let needed = list.len() + additional;
    if needed > list.capacity() {
        grow_gently(list, needed);
    }
}

/// Kept out of line, so that the callers in loops stay small.
#[cold]
#[inline(never)]
fn grow_gently<T>(list: &mut Vec<T>, needed: usize) {
    let target = needed.max(list.capacity() + list.capacity() / 4);
    list.reserve_exact(target - list.len());
}

/// Resizes `list` to `len` items, filling with `value`, with the growth of
/// [`reserve_gently`].
#[inline]
pub(crate) fn resize_gently<T: Clone>(list: &mut Vec<T>, len: usize, value: T) {
    reserve_gently(list, len.saturating_sub(list.len()));
    list.resize(len, value);
}

#[cfg(test)]
mod reserve_tests {
    use super::*;

    /// Growing a list one item at a time leaves at most a quarter of it unused, and holds
    /// every item.
    #[test]
    fn a_list_grown_gently_wastes_at_most_a_quarter() {
        let mut list: Vec<u32> = Vec::new();
        for len in 1..=200_000u32 {
            resize_gently(&mut list, len as usize, len);
            assert!(
                list.capacity() <= (len as usize) * 5 / 4 + 1,
                "{} for {len}",
                list.capacity()
            );
        }
        assert_eq!(list.len(), 200_000);
        assert_eq!(list[99], 100);
    }
}
