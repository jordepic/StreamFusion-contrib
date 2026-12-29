use super::flink_tree::FlinkTree;
use super::*;
use std::cmp::Ordering;
use std::collections::BTreeMap;

pub(super) const SORT_KEY_FIELD: &str = "__window_rank_sort_key";

/// Tracks the released WindowBytesMultiMap page boundaries without storing an extra row copy.
pub(super) struct WindowBufferPages {
    descriptor: Vec<i32>,
    partition_descriptor: Vec<i32>,
    budget: usize,
    page_size: usize,
    buckets: usize,
    keys: usize,
    values: usize,
}

impl WindowBufferPages {
    pub(super) fn new(
        descriptor: Vec<i32>,
        partition_descriptor: Vec<i32>,
        bytes: usize,
        page_size: usize,
    ) -> Self {
        Self {
            descriptor,
            partition_descriptor,
            budget: bytes / page_size,
            page_size,
            buckets: (1024 * 1024 / page_size).max(1),
            keys: 0,
            values: 0,
        }
    }

    pub(super) fn reset(&mut self) {
        self.keys = 0;
        self.values = 0;
    }

    fn pages(&self, offset: usize) -> usize {
        offset.div_ceil(self.page_size).max(1)
    }

    fn advance(&self, offset: usize, contiguous: usize, length: usize) -> usize {
        let remaining = self.page_size - offset % self.page_size;
        offset + if remaining < contiguous { remaining } else { 0 } + length
    }

    fn append(
        &mut self,
        owners: usize,
        new_owner: bool,
        key: (usize, usize),
        value: (usize, usize),
    ) -> bool {
        let (key_fixed, key_length) = key;
        let (value_fixed, value_length) = value;
        let (keys, values) = if new_owner {
            // Flink allocates the replacement bucket area before releasing the old one.
            if owners >= (self.buckets * self.page_size / 8) * 3 / 4 {
                if self.buckets * 3 + self.pages(self.keys) + self.pages(self.values) > self.budget
                {
                    return false;
                }
                self.buckets *= 2;
            }
            let key = self.advance(self.keys + 8, key_fixed, key_length);
            let tail = self.advance(key, 4, 4);
            let head = self.advance(tail, 4, 4);
            (self.advance(head, value_fixed, value_length), self.values)
        } else {
            let pointer = self.advance(self.values, 4, 4);
            (self.keys, self.advance(pointer, value_fixed, value_length))
        };
        if self.buckets + self.pages(keys) + self.pages(values) > self.budget
            || keys > i32::MAX as usize
            || values > i32::MAX as usize
        {
            return false;
        }
        self.keys = keys;
        self.values = values;
        true
    }
}

pub(super) fn push_with_pages(
    operator: &mut WindowRanker,
    batch: &RecordBatch,
    pages: &mut WindowBufferPages,
) -> Result<(), DataFusionError> {
    let arity = data_arity(batch);
    let columns = (0..arity).collect::<Vec<_>>();
    let mut values = BinaryRowBatchEncoder::new(batch, &columns, &pages.descriptor);
    let mut keys = BinaryRowBatchEncoder::new(
        batch,
        &operator.partition_columns,
        &pages.partition_descriptor,
    )
    .projected();
    let fixed_key = keys.fixed_encoded_length();
    let fixed_value = values.fixed_encoded_length();
    let key_fixed = serialized_fixed_size(operator.partition_columns.len());
    let value_fixed = serialized_fixed_size(arity);
    let start = rt_to_millis(batch.column(operator.window_start_col));
    let end = rt_to_millis(batch.column(operator.window_end_col));
    let deadlines = operator
        .calendar
        .as_ref()
        .map(|calendar| calendar.end_thresholds(end.values().iter().copied()));
    let partitions = operator
        .partition_columns
        .iter()
        .map(|&index| batch.column(index))
        .collect::<Vec<_>>();
    let mut begin = 0;
    let mut new_owners = std::collections::HashSet::new();
    for row in 0..batch.num_rows() {
        let window_end = end.value(row);
        if deadlines
            .as_ref()
            .map_or(window_end, |values| values[&window_end])
            <= operator.current_watermark
        {
            continue;
        }
        let owner = (window_end, start.value(row), read_key(&partitions, row));
        let new_owner = !operator.pending.contains_key(&owner) && !new_owners.contains(&owner);
        let key = (
            key_fixed,
            fixed_key.unwrap_or_else(|| keys.encode(row).len()) + 4,
        );
        let value = (
            value_fixed,
            fixed_value.unwrap_or_else(|| values.encode(row).len()) + 4,
        );
        if !pages.append(
            operator.pending.len() + new_owners.len(),
            new_owner,
            key,
            value,
        ) {
            if row > begin {
                operator.push_window_rows(&batch.slice(begin, row - begin), false)?;
            }
            operator.commit_stock_pending()?;
            pages.reset();
            new_owners.clear();
            begin = row;
            if !pages.append(0, true, key, value) {
                return Err(DataFusionError::ResourcesExhausted(
                    "window rank row exceeds Flink's managed window buffer".into(),
                ));
            }
            new_owners.insert(owner);
        } else if new_owner {
            new_owners.insert(owner);
        }
    }
    operator.push_window_rows(&batch.slice(begin, batch.num_rows() - begin), false)
}

fn serialized_fixed_size(arity: usize) -> usize {
    4 + (arity + 8).div_ceil(64) * 8 + arity * 8
}

pub(super) fn sort_key(row: &JoinRow, arity: usize) -> Option<&[u8]> {
    match row.get(arity) {
        Some(ScalarValue::Binary(Some(bytes))) => Some(bytes),
        _ => None,
    }
}

pub(super) fn commit_rows(
    mut stored: Vec<JoinRow>,
    pending: Vec<JoinRow>,
    arity: usize,
    limit: usize,
    sort: &[SortColumn],
) -> Vec<JoinRow> {
    let boundary = stored.len();
    stored.extend(pending);
    let mut buckets = WindowRankBuckets::default();
    for (index, row) in stored[..boundary].iter().enumerate() {
        if let Some(key) = sort_key(row, arity) {
            buckets
                .buckets
                .entry((key.len(), key.to_vec()))
                .or_default()
                .push(index);
        }
    }
    buckets.combine(
        boundary..stored.len(),
        limit,
        |left, right| compare_rows(&stored[left], &stored[right], sort),
        |row| {
            sort_key(&stored[row], arity)
                .expect("pending window rank key")
                .to_vec()
        },
    );
    // Older native snapshots have pre-ranked rows without MapState representatives.
    // Preserve their surviving candidates when upgrading those snapshots in place.
    let mut rows = stored.into_iter().map(Some).collect::<Vec<_>>();
    let mut committed = Vec::new();
    for row in &mut rows[..boundary] {
        if row
            .as_ref()
            .is_some_and(|row| sort_key(row, arity).is_none())
        {
            committed.push(row.take().unwrap());
        }
    }
    for ((_, key), indices) in buckets.buckets {
        for index in indices {
            let mut row = rows[index].take().unwrap();
            row[arity] = ScalarValue::Binary(Some(key.clone()));
            committed.push(row);
        }
    }
    committed
}

pub(super) fn selected_rows(
    rows: &[JoinRow],
    arity: usize,
    limit: usize,
    sort: &[SortColumn],
) -> Vec<usize> {
    let mut buckets = WindowRankBuckets::default();
    let mut legacy = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        if let Some(key) = sort_key(row, arity) {
            buckets
                .buckets
                .entry((key.len(), key.to_vec()))
                .or_default()
                .push(index);
        } else {
            legacy.push(index);
        }
    }
    if buckets.buckets.is_empty() {
        legacy.truncate(limit);
        return legacy;
    }
    let compare = |left: usize, right: usize| {
        compare_rows(rows[left].as_slice(), rows[right].as_slice(), sort)
    };
    let mut selected = buckets.selected(limit, compare);
    if !legacy.is_empty() {
        for row in legacy {
            let position = selected.partition_point(|&existing| !compare(existing, row).is_gt());
            selected.insert(position, row);
        }
        selected.truncate(limit);
    }
    selected
}

/// One released window rank map. The serialized sort key identifies the RocksDB entry
/// even when its rows have different keys that compare equal to its representative.
#[derive(Default)]
struct WindowRankBuckets {
    buckets: BTreeMap<(usize, Vec<u8>), Vec<usize>>,
}

impl WindowRankBuckets {
    fn retain(&mut self, serialized_key: Vec<u8>, rows: Vec<usize>) {
        self.buckets
            .entry((serialized_key.len(), serialized_key))
            .or_default()
            .extend(rows);
    }

    /// Combines one batch bounded by a stock buffer flush. Rows from other flushes
    /// enter the same retained list only if their representative has the same bytes.
    fn combine(
        &mut self,
        pending: impl IntoIterator<Item = usize>,
        limit: usize,
        compare: impl Fn(usize, usize) -> Ordering,
        mut serialized_key: impl FnMut(usize) -> Vec<u8>,
    ) {
        let mut tree = FlinkTree::<usize, Vec<usize>>::default();
        let compare = |left: &usize, right: &usize| compare(*left, *right);
        let mut count = 0;
        for row in pending {
            if can_enter(&tree, row, count, limit, compare) {
                tree.get_or_insert_default(row, compare).push(row);
                count += 1;
            }
        }
        for (&representative, rows) in tree.iter() {
            self.retain(serialized_key(representative), rows.clone());
        }
    }

    /// Flink iterates the serialized RocksDB keys, replacing comparator-equal
    /// entries in its firing tree. A retained list's first row owns the original key.
    fn selected(&self, limit: usize, compare: impl Fn(usize, usize) -> Ordering) -> Vec<usize> {
        let mut tree = FlinkTree::default();
        let compare = |left: &usize, right: &usize| compare(*left, *right);
        let mut count = 0;
        for rows in self.buckets.values() {
            let representative = rows[0];
            if can_enter(&tree, representative, count, limit, compare) {
                if let Some(previous) = tree.put(representative, rows.as_slice(), compare) {
                    count -= previous.len();
                }
                count += rows.len();
            }
        }
        tree.iter()
            .flat_map(|(_, rows)| rows.iter().copied())
            .take(limit)
            .collect()
    }
}

fn can_enter<V>(
    tree: &FlinkTree<usize, V>,
    row: usize,
    count: usize,
    limit: usize,
    compare: impl Fn(&usize, &usize) -> Ordering,
) -> bool {
    count < limit
        || tree
            .last()
            .is_none_or(|(worst, _)| compare(&row, worst).is_lt())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stock_groups_keep_nan_under_the_finite_representative() {
        let scores = [0.0_f64, f64::NAN, 2.0, 0.0, -2.0, 1.0];
        let compare =
            |a: usize, b: usize| scores[a].partial_cmp(&scores[b]).unwrap_or(Ordering::Equal);
        let key = |row: usize| scores[row].to_le_bytes().to_vec();
        let mut retained = WindowRankBuckets::default();
        retained.retain(key(0), vec![0, 1]);
        retained.retain(key(2), vec![2]);
        retained.combine(3..6, 3, compare, key);
        assert_eq!(retained.selected(3, compare), vec![4, 0, 1]);
    }

    #[test]
    fn signed_zero_bucket_can_replace_an_earlier_bucket_at_firing() {
        let scores = [0.0_f32, -0.0, 2.0, -0.0, -2.0, 1.0];
        let compare = |a: usize, b: usize| scores[a].partial_cmp(&scores[b]).unwrap();
        let key = |row: usize| scores[row].to_le_bytes().to_vec();
        let mut retained = WindowRankBuckets::default();
        retained.combine(0..3, 3, compare, key);
        retained.combine(3..6, 3, compare, key);
        assert_eq!(retained.selected(3, compare), vec![4, 3, 5]);
    }

    #[test]
    fn released_pages_flush_when_key_or_value_area_runs_out() {
        let page_size = 32 * 1024;
        let mut pages =
            WindowBufferPages::new(vec![], vec![], 1024 * 1024 + 3 * page_size, page_size);
        let fixed = serialized_fixed_size(1);
        let small = (fixed, fixed);
        assert!(pages.append(0, true, small, small));
        assert!(pages.append(1, false, small, (fixed, 2 * page_size - 4)));
        assert!(!pages.append(1, false, small, small));
        pages.reset();
        assert!(pages.append(0, true, small, (fixed, 2 * page_size - 8 - fixed - 8)));
        assert!(!pages.append(1, true, small, small));
    }
}
