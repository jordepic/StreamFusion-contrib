use arrow::array::{
    ArrayRef, BooleanArray, Int64Array, Int8Array, ListArray, StringArray, UInt32Array,
};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::compute::{concat_batches, filter_record_batch, take};
use arrow::datatypes::{DataType as ArrowType, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use futures::{stream, StreamExt, TryStreamExt};
use paimon::catalog::Identifier;
use paimon::io::FileIO;
use paimon::resource::{MemoryPool, ResourceContext};
use paimon::spec::{
    BigIntType, BinaryRow, DataField, DataFileMeta, DataType, TableSchema, VarCharType,
    ROW_KIND_FIELD_ID, ROW_KIND_FIELD_NAME, SEQUENCE_NUMBER_FIELD_ID, SEQUENCE_NUMBER_FIELD_NAME,
};
use paimon::table::{
    ArrowRecordBatchStream, AuditLogRead, DataSplit, DeletionFile, RowRange, Table,
};
use serde::Deserialize;
use std::sync::Arc;
use tokio::runtime::Runtime;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Task {
    schema: TableSchema,
    projection: Vec<DataField>,
    location: String,
    partition: Vec<u8>,
    bucket: i32,
    snapshot: i64,
    bucket_path: String,
    streaming: bool,
    raw: bool,
    files: Vec<File>,
    deletion_files: Option<Vec<Option<DeletionFile>>>,
    row_ranges: Option<Vec<[i64; 2]>>,
    snapshot_sequences: Option<Vec<i64>>,
    orc_batch_rows: Option<usize>,
    physical: Option<Physical>,
    #[serde(default)]
    audit_log: bool,
    #[serde(default)]
    binlog: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Physical {
    keys: Vec<usize>,
    drop_delete: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct File {
    name: String,
    size: i64,
    rows: i64,
    schema: i64,
    level: i32,
    min_key: Vec<u8>,
    max_key: Vec<u8>,
    min_sequence: i64,
    max_sequence: i64,
    snapshot_sequence: Option<i64>,
    deletes: Option<i64>,
    first_row_id: Option<i64>,
    write_cols: Option<Vec<String>>,
    path: String,
}

impl File {
    fn metadata(self) -> DataFileMeta {
        // Java retains query filters; no data predicates use these omitted pruning statistics.
        let stats = serde_json::json!({"_MIN_VALUES": BinaryRow::new(0).to_serialized_bytes(), "_MAX_VALUES": BinaryRow::new(0).to_serialized_bytes(), "_NULL_COUNTS": []});
        DataFileMeta {
            file_name: self.name,
            file_size: self.size,
            row_count: self.rows,
            min_key: self.min_key,
            max_key: self.max_key,
            key_stats: serde_json::from_value(stats.clone()).expect("Unpruned key stats"),
            value_stats: serde_json::from_value(stats).expect("Unpruned value stats"),
            min_sequence_number: self.min_sequence,
            max_sequence_number: self.max_sequence,
            schema_id: self.schema,
            level: self.level,
            extra_files: vec![],
            creation_time: None,
            delete_row_count: self.deletes,
            embedded_index: None,
            file_source: None,
            value_stats_cols: None,
            external_path: Some(self.path),
            first_row_id: self.first_row_id,
            write_cols: self.write_cols,
            column_max_sequence_numbers: None,
        }
    }
}

pub(crate) struct Reader {
    stream: ArrowRecordBatchStream,
    runtime: Runtime,
    output: SchemaRef,
    kinds: bool,
    filter_deletes: bool,
    physical: Option<Physical>,
    audit_log: bool,
    binlog: Option<Binlog>,
    resources: ResourceContext,
}

struct Binlog {
    streaming: bool,
    pending: Option<RecordBatch>,
}

fn replace_sequence(batch: RecordBatch, sequences: Int64Array) -> RecordBatch {
    let schema = batch.schema();
    let index = schema
        .index_of(SEQUENCE_NUMBER_FIELD_NAME)
        .expect("Paimon audit sequence projection");
    let mut columns = batch.columns().to_vec();
    columns[index] = Arc::new(sequences);
    RecordBatch::try_new(schema, columns).expect("Paimon audit sequence batch")
}

impl Binlog {
    fn pack(&mut self, batch: Option<RecordBatch>, output: &SchemaRef) -> Option<RecordBatch> {
        let more = batch.is_some();
        let batch = match (self.pending.take(), batch) {
            (Some(first), Some(rest)) => concat_batches(&rest.schema(), [&first, &rest])
                .expect("Paimon binlog input batches"),
            (Some(batch), None) | (None, Some(batch)) => batch,
            (None, None) => return None,
        };
        let kinds = batch
            .column_by_name(ROW_KIND_FIELD_NAME)
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .expect("Paimon binlog row kinds");
        let mut offsets = vec![0];
        let mut end = 0;
        while end < batch.num_rows() {
            if self.streaming && kinds.value(end) == "-U" {
                if end + 1 == batch.num_rows() && more {
                    self.pending = Some(batch.slice(end, 1));
                    break;
                }
                if end + 1 < batch.num_rows() {
                    end += 1;
                }
            }
            end += 1;
            offsets.push(i32::try_from(end).expect("Paimon binlog Arrow offset"));
        }
        if end == 0 {
            return None;
        }
        let rows = offsets.len() - 1;
        let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
        let columns = output
            .fields()
            .iter()
            .map(|field| {
                let column = batch
                    .column_by_name(field.name())
                    .expect("Paimon binlog output column");
                let values = match field.name().as_str() {
                    ROW_KIND_FIELD_NAME => {
                        let last = UInt32Array::from_iter_values(
                            offsets.iter().skip(1).map(|end| (*end - 1) as u32),
                        );
                        take(column, &last, None).expect("Paimon binlog row kind")
                    }
                    SEQUENCE_NUMBER_FIELD_NAME => {
                        let first = UInt32Array::from_iter_values(
                            offsets.iter().take(rows).map(|start| *start as u32),
                        );
                        take(column, &first, None).expect("Paimon binlog sequence")
                    }
                    _ => {
                        let ArrowType::List(element) = field.data_type() else {
                            panic!("Paimon binlog payload must be an Arrow list");
                        };
                        let values = streamfusion_bridge::timestamp::cast_array(
                            &column.slice(0, end),
                            element.data_type(),
                        )
                        .expect("Paimon binlog payload schema");
                        Arc::new(ListArray::new(
                            element.clone(),
                            offsets.clone(),
                            values,
                            None,
                        ))
                    }
                };
                streamfusion_bridge::timestamp::cast_array(&values, field.data_type())
                    .expect("Paimon binlog output schema")
            })
            .collect();
        Some(
            RecordBatch::try_new_with_options(
                output.clone(),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )
            .expect("Paimon binlog output batch"),
        )
    }
}

impl Reader {
    pub fn new(
        io: FileIO,
        json: &str,
        output: SchemaRef,
        rows: usize,
        budget: usize,
        kinds: bool,
        compact_pool: Option<Arc<dyn MemoryPool>>,
    ) -> Self {
        let task: Task = serde_json::from_str(json).expect("Paimon read descriptor");
        let audit_log = task.audit_log || task.binlog;
        let binlog = task.binlog.then_some(Binlog {
            streaming: task.streaming,
            pending: None,
        });
        let physical = task.physical;
        let filter_deletes = physical
            .as_ref()
            .map_or(kinds && !task.raw && !task.streaming, |physical| {
                physical.drop_delete
            });
        let audit = physical.is_some() || filter_deletes;
        let mut resources = ResourceContext::builder();
        let compact = compact_pool.is_some();
        if !task.raw || compact {
            resources = resources.memory_limit(budget);
        }
        if let Some(pool) = compact_pool {
            resources = resources.memory_pool(pool);
        }
        let resources = resources.build().expect("Paimon read resources");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("Paimon reader runtime");
        let decode_rows = rows.max(task.orc_batch_rows.unwrap_or(rows));
        let stream = runtime.block_on(async {
            let mut options = task.schema.options().clone();
            options.insert("read.batch-size".into(), decode_rows.to_string());
            if kinds
                && task.raw
                && !task.streaming
                && task.row_ranges.is_some()
                && task.files.iter().any(|file| file.level == 0)
            {
                // The released planner admitted a delete-free raw snapshot file.
                // The split still carries its deletion vectors for the positional reader.
                options.insert("deletion-vectors.enabled".into(), "false".into());
            }
            if compact {
                options.insert("read.parquet.row-group.parallelism".into(), "1".into());
                options.insert(
                    "read.parquet.row-group.max-inflight-bytes".into(),
                    budget.to_string(),
                );
            }
            if physical.is_some() {
                options.insert("table-read.sequence-number.enabled".into(), "true".into());
            }
            let schema = task.schema.copy_with_options(options);
            let table = Table::from_resolved_schema(
                io,
                Identifier::new("streamfusion", "source"),
                task.location,
                schema,
                "main",
            )
            .expect("Resolved Paimon table");
            let file_sequences = task
                .files
                .iter()
                .any(|file| file.snapshot_sequence.is_some())
                .then(|| {
                    task.files
                        .iter()
                        .map(|file| file.snapshot_sequence)
                        .collect::<Vec<_>>()
                });
            let mut files: Vec<_> = task.files.into_iter().map(File::metadata).collect();
            if !task.raw && task.row_ranges.is_some() {
                // The merge reader uses a file's base to interpret split-relative ranges.
                // These bases exist only in the read task and are never written to Paimon.
                let mut offset = 0;
                for file in &mut files {
                    file.first_row_id = Some(offset);
                    offset += file.row_count;
                }
            }
            let partition =
                BinaryRow::from_serialized_bytes(&task.partition).expect("Paimon partition");
            let data_split = |files, deletes, ranges| {
                let mut split = DataSplit::builder()
                    .with_snapshot(task.snapshot)
                    .with_partition(partition.clone())
                    // Java append tables use -1; explicit file paths need no bucket lookup.
                    .with_bucket(task.bucket.max(0))
                    .with_bucket_path(task.bucket_path.clone())
                    .with_data_files(files)
                    .with_streaming(task.streaming)
                    .with_raw_convertible(task.raw);
                if let Some(files) = deletes {
                    split = split.with_data_deletion_files(files);
                }
                if let Some(ranges) = ranges {
                    split = split.with_row_ranges(ranges);
                }
                split.build().expect("Paimon data split")
            };
            let mut builder = table.new_read_builder();
            let mut projection = task.projection;
            if task.binlog
                && projection
                    .iter()
                    .all(|field| field.id() != ROW_KIND_FIELD_ID)
            {
                projection.insert(
                    0,
                    DataField::new(
                        ROW_KIND_FIELD_ID,
                        ROW_KIND_FIELD_NAME.into(),
                        DataType::VarChar(VarCharType::string_type()),
                    ),
                );
            }
            let streaming_audit = audit_log && task.streaming;
            let audit_kinds = streaming_audit
                && projection
                    .iter()
                    .any(|field| field.id() == ROW_KIND_FIELD_ID);
            if streaming_audit {
                projection.retain(|field| field.id() != ROW_KIND_FIELD_ID);
            }
            if physical.is_some() {
                projection.insert(
                    0,
                    DataField::new(
                        SEQUENCE_NUMBER_FIELD_ID,
                        SEQUENCE_NUMBER_FIELD_NAME.into(),
                        DataType::BigInt(BigIntType::new()),
                    ),
                );
            }
            if audit {
                projection.insert(
                    0,
                    DataField::new(
                        ROW_KIND_FIELD_ID,
                        ROW_KIND_FIELD_NAME.into(),
                        DataType::VarChar(VarCharType::string_type()),
                    ),
                );
            }
            builder
                .with_read_type(projection)
                .with_resources(resources.clone());
            let read = builder.new_read().expect("Paimon table reader");
            if let Some(file_sequences) = file_sequences {
                // Raw changelogs retain the file order. Stamp rows before binlog packs pairs.
                let mut offset = 0;
                let mut streams = Vec::new();
                let mut deletes = task.deletion_files.map(Vec::into_iter);
                for (file, sequence) in files.into_iter().zip(file_sequences) {
                    let end = offset + file.row_count;
                    let ranges = task.row_ranges.as_ref().map(|ranges| {
                        let first = ranges.partition_point(|range| range[1] < offset);
                        ranges[first..]
                            .iter()
                            .take_while(|range| range[0] < end)
                            .map(|[first, last]| {
                                RowRange::new(
                                    (*first).max(offset) - offset,
                                    (*last).min(end - 1) - offset,
                                )
                            })
                            .collect::<Vec<_>>()
                    });
                    offset = end;
                    let delete = deletes.as_mut().map(|files| {
                        vec![files
                            .next()
                            .expect("Paimon deletion file for each data file")]
                    });
                    if ranges.as_ref().is_some_and(Vec::is_empty) {
                        continue;
                    }
                    let split = data_split(vec![file], delete, ranges);
                    let rows = if audit_kinds {
                        read.to_arrow_with_row_kind(&[split])
                    } else {
                        read.to_arrow(&[split])
                    }
                    .expect("Paimon audit changelog stream");
                    streams.push(rows.map_ok(move |batch| {
                        if let Some(sequence) = sequence {
                            let values = Int64Array::from_value(sequence, batch.num_rows());
                            replace_sequence(batch, values)
                        } else {
                            batch
                        }
                    }));
                }
                return stream::iter(streams).flatten().boxed();
            }
            let ranges = task.row_ranges.map(|ranges| {
                ranges
                    .into_iter()
                    .map(|[first, last]| RowRange::new(first, last))
                    .collect()
            });
            let split = data_split(files, task.deletion_files, ranges);
            if streaming_audit {
                if audit_kinds {
                    read.to_arrow_with_row_kind(&[split])
                } else {
                    read.to_arrow(&[split])
                }
            } else if audit || audit_log {
                AuditLogRead::new(read)
                    .expect("Paimon snapshot audit reader")
                    .to_arrow(&[split])
            } else if kinds {
                read.to_arrow_with_row_kind(&[split])
            } else {
                read.to_arrow(&[split])
            }
            .expect("Paimon Arrow stream")
        });
        let stream = if let Some(sequences) = task.snapshot_sequences {
            // The selected rows are emitted in the same primary-key order as the winner scan.
            stream::unfold(
                (stream, sequences, 0),
                |(mut stream, sequences, offset)| async move {
                    let Some(batch) = stream.next().await else {
                        assert_eq!(
                            offset,
                            sequences.len(),
                            "Incomplete Paimon snapshot selection"
                        );
                        return None;
                    };
                    let end = offset + batch.as_ref().map_or(0, RecordBatch::num_rows);
                    let batch = batch.map(|batch| {
                        let values =
                            Int64Array::from_iter_values(sequences[offset..end].iter().copied());
                        replace_sequence(batch, values)
                    });
                    Some((batch, (stream, sequences, end)))
                },
            )
            .boxed()
        } else {
            stream
        };
        // Preserve the operator's batch sizes when ORC must decode a larger range at once.
        let stream = if decode_rows > rows {
            stream
                .map_ok(move |batch| {
                    stream::iter((0..batch.num_rows()).step_by(rows).map(move |offset| {
                        Ok(batch.slice(offset, rows.min(batch.num_rows() - offset)))
                    }))
                })
                .try_flatten()
                .boxed()
        } else {
            stream
        };
        Self {
            stream,
            runtime,
            output,
            kinds,
            filter_deletes,
            physical,
            audit_log,
            binlog,
            resources,
        }
    }

    pub fn next(&mut self) -> Option<RecordBatch> {
        if let Some(binlog) = &mut self.binlog {
            loop {
                let batch = self
                    .runtime
                    .block_on(self.stream.next())
                    .map(|batch| batch.expect("Paimon binlog file read"));
                let exhausted = batch.is_none();
                if batch.as_ref().is_some_and(|batch| batch.num_rows() == 0) {
                    continue;
                }
                let packed = binlog.pack(batch, &self.output);
                if packed.is_some() || exhausted {
                    return packed;
                }
            }
        }
        let batch = loop {
            let mut batch = self
                .runtime
                .block_on(self.stream.next())?
                .expect("Paimon file read");
            if self.filter_deletes {
                let kinds = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("Paimon snapshot row kinds");
                let keep = BooleanArray::from_iter(
                    kinds.iter().map(|kind| matches!(kind, Some("+I" | "+U"))),
                );
                batch =
                    filter_record_batch(&batch, &keep).expect("Paimon snapshot delete selection");
            }
            if batch.num_rows() != 0 {
                break batch;
            }
        };
        let kind_column = if self.kinds {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("Paimon row kinds");
            let kinds = Int8Array::from_iter_values(values.iter().map(|kind| match kind {
                Some("+I") => 0,
                Some("-U") => 1,
                Some("+U") => 2,
                Some("-D") => 3,
                _ => panic!("Invalid Paimon row kind"),
            }));
            Some(Arc::new(kinds) as ArrayRef)
        } else {
            None
        };
        let columns: Vec<ArrayRef> = if self.audit_log {
            self.output
                .fields()
                .iter()
                .map(|field| {
                    let column = batch
                        .column_by_name(field.name())
                        .expect("Paimon audit output column");
                    streamfusion_bridge::timestamp::cast_array(column, field.data_type())
                        .expect("Paimon audit output schema")
                })
                .collect()
        } else if let Some(physical) = &self.physical {
            // The public audit reader chooses winners. Only arrange their stored columns here.
            physical
                .keys
                .iter()
                .map(|key| batch.column(key + 2).clone())
                .chain(std::iter::once(batch.column(1).clone()))
                .chain(kind_column)
                .chain(batch.columns()[2..].iter().cloned())
                .zip(self.output.fields())
                .map(|(column, field)| {
                    streamfusion_bridge::timestamp::cast_array(&column, field.data_type())
                        .expect("Paimon physical output schema")
                })
                .collect()
        } else {
            let offset = usize::from(self.kinds);
            let mut columns: Vec<ArrayRef> = self.output.fields()
                [..self.output.fields().len() - offset]
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    streamfusion_bridge::timestamp::cast_array(
                        batch.column(index + offset),
                        field.data_type(),
                    )
                    .expect("Paimon output schema")
                })
                .collect();
            columns.extend(kind_column);
            columns
        };
        Some(
            RecordBatch::try_new_with_options(
                self.output.clone(),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
            )
            .expect("Paimon output batch"),
        )
    }

    pub fn reserved(&self) -> usize {
        self.resources.metrics().reserved_memory_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::{Field, Schema};

    #[test]
    fn binlog_pairs_across_batches_and_keeps_the_first_sequence() {
        let input = Arc::new(Schema::new(vec![
            Field::new(ROW_KIND_FIELD_NAME, ArrowType::Utf8, false),
            Field::new(SEQUENCE_NUMBER_FIELD_NAME, ArrowType::Int64, false),
            Field::new("v", ArrowType::Int64, true),
        ]));
        let element = Arc::new(Field::new("item", ArrowType::Int64, true));
        let output = Arc::new(Schema::new(vec![
            Field::new("v", ArrowType::List(element), false),
            input.field(1).clone(),
            input.field(0).clone(),
        ]));
        let batch = |kinds: Vec<&str>, sequences: Vec<i64>, values: Vec<Option<i64>>| {
            RecordBatch::try_new(
                input.clone(),
                vec![
                    Arc::new(StringArray::from(kinds)),
                    Arc::new(Int64Array::from(sequences)),
                    Arc::new(Int64Array::from(values)),
                ],
            )
            .unwrap()
        };
        let mut reader = Binlog {
            streaming: true,
            pending: None,
        };
        let insert = batch(vec!["+I", "-U"], vec![11, 12], vec![Some(5), None]);
        assert_eq!(reader.pack(Some(insert), &output).unwrap().num_rows(), 1);

        let update = batch(vec!["+U", "-U"], vec![13, 14], vec![Some(7), Some(9)]);
        let packed = reader.pack(Some(update), &output).unwrap();
        let values = packed
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(values.value_offsets(), &[0, 2]);
        let child = values
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(child.iter().collect::<Vec<_>>(), vec![None, Some(7)]);
        assert_eq!(packed.column(1).as_ref(), &Int64Array::from(vec![12]));
        assert_eq!(packed.column(2).as_ref(), &StringArray::from(vec!["+U"]));

        let last = reader.pack(None, &output).unwrap();
        assert_eq!(last.num_rows(), 1);
        assert_eq!(last.column(1).as_ref(), &Int64Array::from(vec![14]));
        assert_eq!(last.column(2).as_ref(), &StringArray::from(vec!["-U"]));
        assert!(reader.pack(None, &output).is_none());
    }
}
