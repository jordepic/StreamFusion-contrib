use super::flink_tree::FlinkTree;
use super::retract_state::{Emissions, RankEvent, RankOptions, RetainedList, RetainedRow};
use super::*;

#[derive(Default)]
pub(super) struct FloatingAppendBuffer {
    groups: FlinkTree<OwnedRow, Vec<RetainedRow>>,
    rows: usize,
}

impl FloatingAppendBuffer {
    pub(super) fn restore(
        lists: impl IntoIterator<Item = (OwnedRow, Vec<RetainedRow>)>,
        order: &FloatingTop1Order<'_>,
    ) -> Self {
        let mut buffer = Self::default();
        for (key, list) in lists {
            buffer.rows += list.len();
            if let Some(old) = buffer
                .groups
                .put(key, list, |a, b| order.compare(a.row(), b.row()))
            {
                buffer.rows -= old.len();
            }
        }
        buffer
    }

    fn from_map(
        lists: &BTreeMap<OwnedRow, RetainedList>,
        sort: &RowConverter,
        sort_schema: SchemaRef,
        descriptor: &[i32],
        order: &FloatingTop1Order<'_>,

        heap: Option<(&update_cache::HeapOrder, i64, &ByteKey)>,
        stamp: i64,
    ) -> Result<Self, DataFusionError> {
        if lists.is_empty() {
            return Ok(Self::default());
        }
        let binary = binary_sort_keys(sort, lists.keys(), sort_schema, descriptor)?;
        let entries: Vec<_> = lists.iter().collect();
        let order_indices = if let Some((heap, token, key)) = heap {
            let keys: Vec<_> = binary
                .iter()
                .map(|key| ByteKey::from(key.as_slice()))
                .collect();
            let entries: Vec<_> = keys
                .iter()
                .zip(&entries)
                .map(|(key, (_, list))| (key, list.written_at))
                .collect();
            let indices = heap.restore_keys(token, key, &entries, stamp)?;
            heap.save(token, key, &[], std::iter::empty(), stamp, true)?;
            indices
        } else {
            // RocksDB MapState walks the length-prefixed BinaryRow serializer keys in byte order.
            let mut indices: Vec<_> = (0..entries.len()).collect();
            indices.sort_unstable_by(|&left, &right| {
                let (a, b) = (&binary[left], &binary[right]);
                a.len().cmp(&b.len()).then_with(|| a.cmp(b))
            });
            indices
        };
        Ok(Self::restore(
            order_indices.into_iter().map(|index| {
                let (key, list) = entries[index];
                let rows = if heap.is_some() {
                    list.rows.iter().map(RetainedRow::alias).collect()
                } else {
                    list.rows.clone()
                };
                (key.clone(), rows)
            }),
            order,
        ))
    }

    fn bytes(&self) -> usize {
        self.groups.index_bytes()
            + self
                .groups
                .iter()
                .map(|(key, rows)| {
                    key.row().data().len()
                        + rows
                            .iter()
                            .map(|row| {
                                std::mem::size_of::<RetainedRow>() + row.payload.row().data().len()
                            })
                            .sum::<usize>()
                })
                .sum::<usize>()
    }

    pub(super) fn process(
        &mut self,
        lists: &mut BTreeMap<OwnedRow, RetainedList>,
        key: OwnedRow,
        input: RetainedRow,
        stamp: i64,
        default_end: i64,
        options: RankOptions,
        order: &FloatingTop1Order<'_>,
        edits: &mut Vec<(OwnedRow, bool)>,
    ) -> Result<Vec<RankEvent>, DataFusionError> {
        let compare = |a: &OwnedRow, b: &OwnedRow| order.compare(a.row(), b.row());
        if self.groups.last().is_some_and(|(worst, _)| {
            !compare(&key, worst).is_lt() && self.rows as i64 >= default_end
        }) {
            return Ok(Vec::new());
        }
        let copy = |rows: &[RetainedRow]| RetainedList {
            rows: rows
                .iter()
                .map(|row| {
                    if options.serializes_values {
                        row.clone()
                    } else {
                        row.alias()
                    }
                })
                .collect(),
            written_at: stamp,
        };
        self.groups
            .get_or_insert_default(key.clone(), compare)
            .push(input.clone());
        self.rows += 1;
        let live = self.groups.get(&key, compare).ok_or_else(|| {
            DataFusionError::Execution(
                "Flink append rank sort key is absent after insertion".into(),
            )
        })?;
        lists.insert(key.clone(), copy(live));
        if !options.serializes_values {
            edits.push((key.clone(), true));
        }
        let mut out = Emissions {
            options,
            events: Vec::new(),
        };
        if options.output_rank || options.start > 1 {
            let mut groups = self.groups.iter();
            let mut rank = 0;
            let mut current = None;
            while out.in_end(rank) {
                let Some((sort, rows)) = groups.next() else {
                    break;
                };
                if let Some(mut previous) = current.take() {
                    for row in rows {
                        if !out.in_end(rank) {
                            break;
                        }
                        out.collect(row, 1, rank);
                        out.collect(previous, 2, rank);
                        previous = row;
                        rank += 1;
                    }
                    current = Some(previous);
                } else {
                    rank += rows.len() as i64;
                    if sort == &key {
                        current = Some(&input);
                    }
                }
            }
            if rank >= options.start && out.in_end(rank) {
                let row = current.ok_or_else(|| DataFusionError::Execution(
                    "Flink append rank comparator tied a distinct binary key before the buffer filled".into()
                ))?;
                out.collect(row, 0, rank);
            }
            let evicted: Vec<_> = groups.map(|(sort, _)| sort.clone()).collect();
            for sort in evicted {
                lists.remove(&sort);
                if !options.serializes_values {
                    edits.push((sort.clone(), false));
                }
                if let Some(rows) = self.groups.remove(&sort, compare) {
                    self.rows -= rows.len();
                }
            }
        } else {
            if self.rows as i64 > options.end {
                let (last_key, rows) = self.groups.last_mut().expect("populated append rank");
                let last_key = last_key.clone();
                let last = if rows.len() <= 1 {
                    let row = rows.last().map(RetainedRow::alias);
                    lists.remove(&last_key);
                    if !options.serializes_values {
                        edits.push((last_key.clone(), false));
                    }
                    if let Some(removed) = self.groups.remove(&last_key, compare) {
                        self.rows -= removed.len();
                    }
                    row
                } else {
                    let row = rows.pop();
                    self.rows -= 1;
                    if !options.serializes_values {
                        edits.push((last_key.clone(), true));
                    }
                    lists.insert(last_key, copy(rows));
                    row
                };
                let Some(last) = last.filter(|last| !input.equals(last)) else {
                    return Ok(out.events);
                };
                out.unranked(&last, 3, 0);
            }
            out.unranked(&input, 0, 0);
        }
        Ok(out.events)
    }
}

pub(super) fn binary_sort_keys<'a>(
    sort: &RowConverter,
    rows: impl Iterator<Item = &'a OwnedRow>,
    schema: SchemaRef,
    descriptor: &[i32],
) -> Result<Vec<Vec<u8>>, DataFusionError> {
    let keys = sort.convert_rows(rows.map(OwnedRow::row))?;
    let batch = RecordBatch::try_new(schema, keys)?;
    let columns: Vec<_> = (0..batch.num_columns()).collect();
    let mut binary = BinaryRowBatchEncoder::new(&batch, &columns, descriptor).projected();
    Ok((0..batch.num_rows())
        .map(|row| binary.encode(row).to_vec())
        .collect())
}

pub(super) struct AppendCache {
    policy: update_cache::PartitionCachePolicy,
    sort_descriptor: Vec<i32>,
    heap_order: Option<update_cache::HeapOrder>,
    partitions: HashMap<i64, FloatingAppendBuffer>,
    pub(super) bytes: usize,
}

impl<S: KeyedStateStore<TopNPartition>> TopNRanker<S> {
    pub(super) fn enable_floating_append(
        &mut self,
        policy: jni::objects::GlobalRef,
        sort_descriptor: Vec<i32>,
        heap_order: Option<jni::objects::GlobalRef>,
    ) {
        self.net_diff = false;
        self.floating_append = Some(AppendCache {
            policy: update_cache::PartitionCachePolicy(policy),
            sort_descriptor,
            heap_order: heap_order.map(update_cache::HeapOrder),
            partitions: HashMap::default(),
            bytes: 0,
        });
    }

    pub(super) fn push_floating_append(
        &mut self,
        batch: &RecordBatch,
        now_ms: i64,
    ) -> Result<RecordBatch, DataFusionError> {
        let arity = data_arity(batch);
        let schema = data_schema(batch);
        self.schema = Some(schema.clone());
        self.ensure_converters(batch, arity);
        let converters = self.converters.as_ref().unwrap();
        let order = FloatingTop1Order::Compound(&converters.sort);
        let ttl = StateTtl::new(self.ttl_ms, now_ms);
        let stamp = if ttl.enabled() { now_ms } else { 0 };
        let mut partitions = BinaryRowBatchEncoder::new(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        );
        let cache = self.floating_append.as_mut().unwrap();
        let actions = cache.policy.plan(&mut partitions, batch.num_rows())?;
        let sort_arrays: Vec<_> = self
            .sort_columns
            .iter()
            .map(|sort| binary_sort_array(batch.column(sort.index)))
            .collect();
        let sorts = encode_group_keys(&converters.sort, &sort_arrays, batch.num_rows());
        let payloads = converters
            .payload
            .convert_columns(&batch.columns()[..arity])?;
        let sort_schema = Arc::new(Schema::new(
            self.sort_columns
                .iter()
                .map(|sort| schema.field(sort.index).clone())
                .collect::<Vec<_>>(),
        ));
        let ends = self
            .rank_end_column
            .map(|index| integral_rank_ends(batch.column(index)));
        let mut options = RankOptions {
            start: self.offset as i64 + 1,
            end: self.limit,
            output_rank: self.output_rank_number,
            before: self.generate_update_before,
            serializes_values: self.groups.serializes_values(),
        };
        let default_end = if ends.is_some() { 100 } else { self.limit };
        self.groups.begin_batch(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        )?;
        let mut rows = Vec::new();
        let mut kinds = Vec::new();
        let mut ranks = Vec::new();
        let track = self.memory.tracking();
        let track_groups = track && !self.groups.owns_memory();
        let mut delta = 0isize;
        let mut cursor = 0;
        let result = (|| {
            for row in 0..batch.num_rows() {
                let token = actions[cursor];
                let evictions = actions[cursor + 1] as usize;
                cursor += 2;
                for &eviction in &actions[cursor..cursor + evictions] {
                    if let Some(old) = cache.partitions.remove(&eviction.abs()) {
                        if track {
                            delta -= old.bytes() as isize;
                            cache.bytes -= old.bytes();
                        }
                    }
                }
                cursor += evictions;
                let key = partitions.encode(row);
                let partition = match self.groups.get_mut(key) {
                    Some(partition) => partition,
                    None => {
                        if track_groups {
                            delta += (byte_key_bytes(key) + TOPN_BOUND_BYTES) as isize;
                        }
                        self.groups
                            .insert(ByteKey::from(key), TopNPartition::default())
                    }
                };
                if !partition.rows.is_empty() || partition.first_rank_end.is_some() {
                    return Err(DataFusionError::Execution(
                        "cannot infer stock append maps from a legacy buffer".into(),
                    ));
                }
                let state = partition.retract.get_or_insert_with(Default::default);
                let before = if track_groups {
                    state.resident_bytes()
                } else {
                    0
                };
                let working = match cache.partitions.entry(token) {
                    std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        state.lists.retain(|_, list| !ttl.expired(list.written_at));
                        let owner = cache.heap_order.as_ref().map(|_| ByteKey::from(key));
                        let heap = cache
                            .heap_order
                            .as_ref()
                            .zip(owner.as_ref())
                            .map(|(heap, owner)| (heap, token, owner));
                        let buffer = FloatingAppendBuffer::from_map(
                            &state.lists,
                            &converters.sort,
                            sort_schema.clone(),
                            &cache.sort_descriptor,
                            &order,
                            heap,
                            stamp,
                        )?;
                        if track {
                            let bytes = buffer.bytes();
                            delta += bytes as isize;
                            cache.bytes += bytes;
                        }
                        entry.insert(buffer)
                    }
                };
                if let Some(ends) = &ends {
                    if state
                        .bound
                        .is_some_and(|bound| ttl.expired(bound.written_at))
                    {
                        state.bound = None;
                    }
                    let proposed = ends.value(row);
                    let bound = state.bound.get_or_insert(FirstRankEnd {
                        value: proposed,
                        written_at: stamp,
                    });
                    options.end = bound.value;
                    self.invalid_top_size += u64::from(proposed != bound.value);
                }
                let working_before = if track { working.bytes() } else { 0 };
                let mut edits = Vec::new();
                let events = working.process(
                    &mut state.lists,
                    sorts.row(row).owned(),
                    RetainedRow::new(Arc::new(payloads.row(row).owned()), 0),
                    stamp,
                    default_end,
                    options,
                    &order,
                    &mut edits,
                );
                if track {
                    let change = working.bytes() as isize - working_before as isize;
                    cache.bytes = cache.bytes.saturating_add_signed(change);
                    delta += change;
                }
                if track_groups {
                    delta += state.resident_bytes() as isize - before as isize;
                }
                if let Some(heap) = cache.heap_order.as_ref().filter(|_| !edits.is_empty()) {
                    let binary = binary_sort_keys(
                        &converters.sort,
                        edits.iter().map(|(key, _)| key),
                        sort_schema.clone(),
                        &cache.sort_descriptor,
                    )?;
                    heap.edit_map(
                        &ByteKey::from(key),
                        binary
                            .iter()
                            .zip(edits)
                            .map(|(key, (_, insert))| (ByteKey::from(key.as_slice()), insert)),
                        stamp,
                    )?;
                }
                for event in events? {
                    rows.push(event.payload);
                    kinds.push(event.kind);
                    ranks.push(event.rank);
                }
            }
            Ok(())
        })();
        let accounted = self.account(delta);
        let cleanup = self.groups.end_bundle();
        let released = self.account(0);
        result.and(accounted).and(cleanup).and(released)?;
        Ok(self.emit(rows, kinds, ranks))
    }
}
