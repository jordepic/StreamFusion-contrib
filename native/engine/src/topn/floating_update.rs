use super::flink_tree::FlinkTree;
use super::retract_state::{RankEvent, RankOptions};
use super::*;

#[derive(Default)]
pub(super) struct FloatingUpdateBuffer {
    groups: FlinkTree<OwnedRow, Vec<ByteKey>>,
    rows: i64,
}

impl FloatingUpdateBuffer {
    pub(super) fn restore(
        groups: impl IntoIterator<Item = (OwnedRow, BTreeMap<i32, ByteKey>)>,
        order: &FloatingTop1Order<'_>,
    ) -> Self {
        let mut buffer = Self::default();
        for (sort, keys) in groups {
            for (_, key) in keys {
                buffer.put(sort.clone(), key, order);
            }
        }
        buffer
    }

    pub(super) fn bytes(&self) -> usize {
        self.groups.index_bytes()
            + self
                .groups
                .iter()
                .map(|(sort, keys)| {
                    sort.row().data().len()
                        + keys.iter().map(|key| byte_key_bytes(&key.0)).sum::<usize>()
                })
                .sum::<usize>()
    }

    fn put(&mut self, sort: OwnedRow, key: ByteKey, order: &FloatingTop1Order<'_>) -> i32 {
        self.rows += 1;
        let keys = self
            .groups
            .get_or_insert_default(sort, |a, b| order.compare(a.row(), b.row()));
        if !keys.contains(&key) {
            keys.push(key);
        }
        keys.len() as i32
    }

    fn remove(&mut self, sort: &OwnedRow, key: &ByteKey, order: &FloatingTop1Order<'_>) {
        let compare = |a: &OwnedRow, b: &OwnedRow| order.compare(a.row(), b.row());
        if let Some(keys) = self.groups.get_mut(sort, compare) {
            if let Some(index) = keys.iter().position(|candidate| candidate == key) {
                keys.remove(index);
                self.rows -= 1;
            }
            if keys.is_empty() {
                self.groups.remove(sort, compare);
            }
        }
    }

    fn rank(&self, sort: &OwnedRow, key: &ByteKey) -> Result<(i64, i32), DataFusionError> {
        let mut rank = 1;
        for (candidate, keys) in self.groups.iter() {
            if candidate == sort {
                if let Some(inner) = keys.iter().position(|candidate| candidate == key) {
                    return Ok((rank + inner as i64, inner as i32 + 1));
                }
            }
            rank += keys.len() as i64;
        }
        Err(update_state_error(
            "sort key and unique key are absent from the ranking buffer",
        ))
    }

    pub(super) fn process(
        &mut self,
        working: &mut UpdatableTopNPartition,
        mut input: UpdatableRow,
        options: RankOptions,
        default_end: i64,
        order: &FloatingTop1Order<'_>,
    ) -> Result<(Vec<RankEvent>, Vec<ByteKey>), DataFusionError> {
        let compare = |a: &OwnedRow, b: &OwnedRow| order.compare(a.row(), b.row());
        let positional = options.output_rank || options.start > 1;
        let mut output = Vec::new();
        let mut removed = Vec::new();
        let key = input.row_key.clone();
        let sort = input.sort.clone();
        let mut old = None;
        let mut old_rank = -1;
        if let Some(index) = working.iter().position(|row| row.row_key == key) {
            let previous = &working[index];
            let comparison = compare(&sort, &previous.sort);
            if positional && comparison.is_eq() {
                let (position, inner) = self.rank(&sort, &key)?;
                input.inner_rank = inner;
                let mut previous = std::mem::replace(&mut working[index], input.clone());
                collect(options, &mut output, &mut previous, 1, position);
                collect(options, &mut output, &mut input, 2, position);
                return Ok((output, removed));
            }
            if positional {
                (old_rank, _) = self.rank(&previous.sort, &key)?;
            }
            let reposition = positional || sort != previous.sort;
            if reposition {
                self.remove(&previous.sort, &key, order);
                input.inner_rank = self.put(sort.clone(), key.clone(), order);
            } else {
                input.inner_rank = previous.inner_rank;
            }
            let mut previous = std::mem::replace(&mut working[index], input.clone());
            if reposition {
                if let Some(peers) = self.groups.get(&previous.sort, compare) {
                    for (index, peer) in peers.iter().enumerate() {
                        let peer = retained(working, peer)?;
                        if peer.inner_rank != index as i32 + 1 {
                            peer.inner_rank = index as i32 + 1;
                            peer.dirty = true;
                        }
                    }
                }
            }
            if !positional {
                collect(options, &mut output, &mut previous, 1, 0);
                collect(options, &mut output, &mut input, 2, 0);
                return Ok((output, removed));
            }
            if comparison.is_gt() {
                let (new_rank, _) = self.rank(&sort, &key)?;
                collect(options, &mut output, &mut previous, 1, old_rank);
                let peers = self.groups.iter().flat_map(|(_, keys)| keys);
                for (index, peer) in peers.enumerate() {
                    let rank = index as i64 + 1;
                    if rank == new_rank {
                        break;
                    }
                    if old_rank <= rank {
                        let peer = retained(working, peer)?;
                        collect(options, &mut output, peer, 1, rank + 1);
                        collect(options, &mut output, peer, 2, rank);
                    }
                }
                collect(options, &mut output, &mut input, 2, new_rank);
                return Ok((output, removed));
            }
            old = Some(previous);
        } else {
            if self.groups.last().is_some_and(|(worst, _)| {
                !compare(&sort, worst).is_lt() && self.rows >= default_end
            }) {
                return Ok((output, removed));
            }
            input.inner_rank = self.put(sort.clone(), key, order);
            working.push(input.clone());
            if !positional {
                if self.rows > options.end {
                    if let Some((last_sort, keys)) = self.groups.last_mut() {
                        if let Some(last_key) = keys.pop() {
                            self.rows -= 1;
                            if keys.is_empty() {
                                let last_sort = last_sort.clone();
                                self.groups.remove(&last_sort, compare);
                            }
                            let mut last = discard(working, &last_key)?;
                            collect(options, &mut output, &mut last, 3, 0);
                            removed.push(last_key);
                        }
                    }
                }
                collect(options, &mut output, &mut input, 0, 0);
                return Ok((output, removed));
            }
        }

        let mut groups = self.groups.iter();
        let mut rank = 0;
        let mut found = false;
        let mut retracted_old = false;
        let mut current: Option<&ByteKey> = None;
        while rank <= options.end {
            let Some((candidate, keys)) = groups.next() else {
                break;
            };
            if !found && candidate == &sort {
                rank += keys.len() as i64;
                found = true;
            } else if found {
                if old
                    .as_ref()
                    .is_some_and(|old| compare(candidate, &old.sort).is_gt())
                {
                    break;
                }
                let end = if old.is_some() {
                    old_rank - 1
                } else {
                    options.end
                };
                for peer in keys {
                    if rank > end {
                        break;
                    }
                    collect(options, &mut output, retained(working, peer)?, 1, rank);
                    if let Some(old) = old.as_mut().filter(|_| current.is_none() && !retracted_old)
                    {
                        collect(options, &mut output, old, 1, old_rank);
                        retracted_old = true;
                    }
                    let pending = match current {
                        Some(key) => retained(working, key)?,
                        None => &mut input,
                    };
                    collect(options, &mut output, pending, 2, rank);
                    current = Some(peer);
                    rank += 1;
                }
            } else {
                rank += keys.len() as i64;
            }
        }
        if rank <= options.end {
            if found {
                let pending = match current {
                    Some(key) => retained(working, key)?,
                    None => &mut input,
                };
                if let Some(mut old) = old {
                    if rank != old_rank {
                        return Err(update_state_error(
                            "updated row did not reach its previous rank",
                        ));
                    }
                    if !retracted_old {
                        collect(options, &mut output, &mut old, 1, old_rank);
                    }
                    collect(options, &mut output, pending, 2, rank);
                } else {
                    collect(options, &mut output, pending, 0, rank);
                }
            } else if rank >= options.start {
                return Err(update_state_error(
                    "comparator tied a distinct binary key before the buffer filled",
                ));
            }
        } else {
            let mut sort_keys = Vec::new();
            for (sort, keys) in groups {
                for key in keys {
                    if let Some(index) = working.iter().position(|row| row.row_key == *key) {
                        working.swap_remove(index);
                    }
                    removed.push(key.clone());
                }
                sort_keys.push(sort.clone());
            }
            for sort in sort_keys {
                if let Some(keys) = self.groups.remove(&sort, compare) {
                    self.rows -= keys.len() as i64;
                }
            }
        }
        Ok((output, removed))
    }
}

fn retained<'a>(
    rows: &'a mut UpdatableTopNPartition,
    key: &ByteKey,
) -> Result<&'a mut UpdatableRow, DataFusionError> {
    rows.iter_mut()
        .find(|row| row.row_key == *key)
        .ok_or_else(|| update_state_error("unique key is absent from retained rows"))
}

fn discard(
    rows: &mut UpdatableTopNPartition,
    key: &ByteKey,
) -> Result<UpdatableRow, DataFusionError> {
    let index = rows
        .iter()
        .position(|row| row.row_key == *key)
        .ok_or_else(|| update_state_error("unique key is absent from retained rows"))?;
    Ok(rows.swap_remove(index))
}

fn collect(
    options: RankOptions,
    output: &mut Vec<RankEvent>,
    row: &mut UpdatableRow,
    kind: i8,
    rank: i64,
) {
    if (kind == 1 && !options.before)
        || ((options.output_rank || options.start > 1)
            && !(options.start..=options.end).contains(&rank))
    {
        return;
    }
    if !options.output_rank {
        row.stored_kind = kind;
    }
    output.push(RankEvent {
        payload: Arc::clone(&row.payload),
        kind,
        rank,
    });
}

fn update_state_error(message: &str) -> DataFusionError {
    DataFusionError::Execution(format!("Flink floating update rank: {message}"))
}
