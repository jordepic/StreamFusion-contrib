package tech.streamfusion.paimon;

import java.io.EOFException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeChecks;
import org.apache.paimon.KeyValue;
import org.apache.paimon.flink.LogicalTypeConversion;
import org.apache.paimon.fs.ByteArraySeekableStream;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.system.AuditLogTable;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.SerializationUtils;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.arrow.ArrowFileBatch;
import tech.streamfusion.operator.NativeAllocator;
import tech.streamfusion.operator.RowDataArrowConverter;
import tech.streamfusion.paimon.NativePaimonSource.ReadMode;

/** Released paimon-rust reads Java-selected files through Java's authenticated FileIO. */
final class PaimonRustReader implements AutoCloseable {
  private final Input io;
  private long handle;

  static boolean supports(FileStoreTable table, DataFileMeta file) {
    return supports(table, file, table.rowType());
  }

  static boolean supports(FileStoreTable table, DataSplit split, DataFileMeta file) {
    var physical = PaimonVersion.schemaForFileStatistics(split, file);
    return supports(table, file, physical == null ? table.rowType() : physical.logicalRowType());
  }

  private static boolean supports(
      FileStoreTable table, DataFileMeta file, org.apache.paimon.types.RowType physicalType) {
    return (PaimonCodecs.available(file.fileFormat())
            || ("blob".equals(file.fileFormat()) && PaimonVersion.readsBlobFilesNatively(table)))
        && file.externalPath().map(path -> path.endsWith("." + file.fileFormat())).orElse(true)
        && (!file.fileFormat().equals("orc")
            || (!hasChar(LogicalTypeConversion.toLogicalType(physicalType))
                && timestampsInRange(physicalType, file)));
  }

  private static boolean timestampsInRange(
      org.apache.paimon.types.RowType physicalType, DataFileMeta file) {
    var fields = physicalType.getFields();
    var stats = file.valueStats();
    var names = file.valueStatsCols();
    for (int field = 0; field < fields.size(); field++) {
      var type = LogicalTypeConversion.toLogicalType(fields.get(field).type());
      if (!hasTimestamp(type)) continue;
      if (!type.getChildren().isEmpty()) return false;
      int index = names == null ? field : names.indexOf(fields.get(field).name());
      if (index < 0 || index >= stats.minValues().getFieldCount()) return false;
      if (stats.minValues().isNullAt(index) || stats.maxValues().isNullAt(index)) {
        if (index < stats.nullCounts().size()
            && !stats.nullCounts().isNullAt(index)
            && stats.nullCounts().getLong(index) == file.rowCount()) continue;
        return false;
      }
      int precision = LogicalTypeChecks.getPrecision(type);
      // Released orc-rust decodes nanoseconds before casting to the requested precision.
      if (stats.minValues().getTimestamp(index, precision).getMillisecond() < -9_000_000_000_000L
          || stats.maxValues().getTimestamp(index, precision).getMillisecond() > 9_000_000_000_000L)
        return false;
    }
    return true;
  }

  private static boolean hasTimestamp(LogicalType type) {
    return type.getTypeRoot() == LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE
        || type.getTypeRoot() == LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE
        || type.getChildren().stream().anyMatch(PaimonRustReader::hasTimestamp);
  }

  private static boolean hasChar(LogicalType type) {
    return type.getTypeRoot() == LogicalTypeRoot.CHAR
        || type.getChildren().stream().anyMatch(PaimonRustReader::hasChar);
  }

  PaimonRustReader(FileStoreTable table, DataSplit split, RowType output, int rows, boolean raw)
      throws IOException {
    this(table, split, output, rows, raw, ReadMode.DATA);
  }

  PaimonRustReader(
      FileStoreTable table, DataSplit split, RowType output, int rows, boolean raw, ReadMode mode)
      throws IOException {
    this(table, split, output, rows, raw, mode, null);
  }

  PaimonRustReader(
      FileStoreTable table,
      DataSplit split,
      RowType output,
      int rows,
      boolean raw,
      ReadMode mode,
      PaimonFileSelection.Selection selection)
      throws IOException {
    this(table, split, output, output, rows, raw, mode, null, false, null, selection);
  }

  static PaimonRustReader appendCompaction(
      FileStoreTable table, DataSplit split, RowType output, int rows, PaimonCompactMemory memory)
      throws IOException {
    return new PaimonRustReader(
        table, split, output, output, rows, true, ReadMode.DATA, null, false, memory, null);
  }

  static PaimonRustReader compaction(
      FileStoreTable table,
      DataSplit split,
      PaimonKeyValueLayout layout,
      int rows,
      boolean dropDelete,
      PaimonFileSelection.Selection selection)
      throws IOException {
    return new PaimonRustReader(
        table,
        split,
        LogicalTypeConversion.toLogicalType(table.rowType()),
        layout.flinkWriteType,
        rows,
        false,
        ReadMode.DATA,
        layout.keyColumns,
        dropDelete,
        null,
        selection);
  }

  private PaimonRustReader(
      FileStoreTable table,
      DataSplit split,
      RowType projection,
      RowType output,
      int rows,
      boolean raw,
      ReadMode mode,
      int[] physicalKeys,
      boolean dropDelete,
      PaimonCompactMemory memory,
      PaimonFileSelection.Selection selection)
      throws IOException {
    boolean kinds = mode == ReadMode.DATA && !table.primaryKeys().isEmpty();
    io = new Input(table.fileIO(), memory, schemaImages(table, split, raw && kinds));
    List<Field> fields =
        new ArrayList<>(ArrowFileBatch.schema(ArrowConversion.toArrowSchema(output)).getFields());
    if (kinds && physicalKeys == null)
      fields.add(Field.nullable(RowDataArrowConverter.ROW_KIND_COLUMN, new ArrowType.Int(8, true)));
    try (ArrowSchema schema = ArrowSchema.allocateNew(NativeAllocator.SHARED)) {
      Data.exportSchema(
          NativeAllocator.SHARED, new Schema(fields), NativeAllocator.DICTIONARIES, schema);
      handle =
          NativePaimon.createReader(
              io,
              descriptor(table, split, projection, raw, mode, physicalKeys, dropDelete, selection),
              schema.memoryAddress(),
              rows,
              memory == null ? table.coreOptions().sortSpillBufferSize() : memory.readerBytes,
              kinds,
              memory);
    } catch (Throwable failure) {
      try {
        io.close();
      } catch (Throwable closing) {
        failure.addSuppressed(closing);
      }
      throw failure;
    }
  }

  VectorSchemaRoot next() throws IOException {
    if (handle == 0) throw new IllegalStateException("Paimon reader is closed");
    if (Thread.currentThread().isInterrupted())
      throw new InterruptedIOException("Paimon read cancelled");
    return NativePaimonFileReader.importBatch(
        (array, schema) -> NativePaimon.readerNext(handle, array, schema));
  }

  long reservedBytes() {
    if (handle == 0) throw new IllegalStateException("Paimon reader is closed");
    return NativePaimon.readerReservedBytes(handle);
  }

  int filesOpened() {
    return io.opened.size();
  }

  private static String descriptor(
      FileStoreTable table,
      DataSplit split,
      RowType output,
      boolean raw,
      ReadMode mode,
      int[] physicalKeys,
      boolean dropDelete,
      PaimonFileSelection.Selection selection) {
    Map<String, Object> value = new LinkedHashMap<>();
    Map<String, Object> schema = JsonSerdeUtil.fromJson(table.schema().toString(), Map.class);
    schema.putIfAbsent("timeMillis", 0L);
    value.put("schema", schema);
    value.put("location", table.location().toString());
    // Binlog on disk has the same columns as audit. Rust wraps payload values after decoding.
    var fields =
        (mode != ReadMode.DATA ? new AuditLogTable(table).rowType() : table.rowType()).getFields();
    value.put(
        "projection",
        output.getFieldNames().stream()
            .map(
                name ->
                    fields.stream()
                        .filter(field -> field.name().equals(name))
                        .findFirst()
                        .orElseThrow())
            .collect(Collectors.toList()));
    value.put("partition", bytes(SerializationUtils.serializeBinaryRow(split.partition())));
    value.put("bucket", split.bucket());
    value.put("snapshot", split.snapshotId());
    value.put("bucketPath", split.bucketPath());
    value.put("streaming", split.isStreaming());
    value.put("raw", raw);
    if (selection != null) {
      value.put("rowRanges", selection.ranges);
      if (selection.orcBatchRows > 0) value.put("orcBatchRows", selection.orcBatchRows);
      if (selection.snapshotSequences != null)
        value.put("snapshotSequences", selection.snapshotSequences);
    }
    if (mode == ReadMode.AUDIT_LOG) value.put("auditLog", true);
    if (mode == ReadMode.BINLOG) value.put("binlog", true);
    if (physicalKeys != null)
      value.put("physical", Map.of("keys", physicalKeys, "dropDelete", dropDelete));
    boolean stampStreamingSequence =
        raw
            && split.isStreaming()
            && mode != ReadMode.DATA
            && output.getFieldIndex(org.apache.paimon.table.SpecialFields.SEQUENCE_NUMBER.name())
                >= 0
            && PaimonVersion.snapshotSequenceOrdering(table.coreOptions());
    value.put(
        "files",
        split.dataFiles().stream()
            .map(file -> file(file, split, stampStreamingSequence))
            .collect(Collectors.toList()));
    split
        .deletionFiles()
        .ifPresent(
            files ->
                value.put(
                    "deletionFiles",
                    files.stream()
                        .map(PaimonRustReader::deletionFile)
                        .collect(Collectors.toList())));
    return JsonSerdeUtil.toJson(value);
  }

  private static Map<String, Object> deletionFile(DeletionFile file) {
    if (file == null) return null;
    Map<String, Object> value = new LinkedHashMap<>();
    value.put("path", file.path());
    value.put("offset", file.offset());
    value.put("length", file.length());
    value.put("cardinality", file.cardinality());
    return value;
  }

  private static Map<String, Object> file(
      DataFileMeta file, DataSplit split, boolean stampStreamingSequence) {
    Map<String, Object> value = new LinkedHashMap<>();
    value.put("name", file.fileName());
    value.put("size", file.fileSize());
    value.put("rows", file.rowCount());
    value.put("schema", file.schemaId());
    value.put("level", file.level());
    value.put("minKey", bytes(SerializationUtils.serializeBinaryRow(file.minKey())));
    value.put("maxKey", bytes(SerializationUtils.serializeBinaryRow(file.maxKey())));
    value.put("minSequence", file.minSequenceNumber());
    value.put("maxSequence", file.maxSequenceNumber());
    if (stampStreamingSequence
        && file.fileSource().orElseThrow() == org.apache.paimon.manifest.FileSource.APPEND)
      value.put("snapshotSequence", file.minSequenceNumber());
    value.put("deletes", file.deleteRowCount().orElse(null));
    PaimonVersion.addReadFileMetadata(file, value);
    value.put("path", file.externalPath().orElse(split.bucketPath() + "/" + file.fileName()));
    return value;
  }

  private static List<Integer> bytes(byte[] bytes) {
    List<Integer> result = new ArrayList<>(bytes.length);
    for (byte value : bytes) result.add(Byte.toUnsignedInt(value));
    return result;
  }

  @Override
  public void close() throws IOException {
    try (Input ignored = io) {
      if (handle != 0) {
        long closing = handle;
        handle = 0;
        NativePaimon.closeReader(closing);
      }
    }
  }

  private static Map<String, byte[]> schemaImages(
      FileStoreTable table, DataSplit split, boolean rawKeyed) {
    var schemas = PaimonVersion.historicalKeyedSchemas(split);
    if (schemas.isEmpty()) return Map.of();
    var images = new java.util.HashMap<String, byte[]>();
    var location = table.location().toString().replaceFirst("/+$", "");
    // Reuse paimon-rust's schema lookup through the reader's FileIO. These images
    // are kept in memory and are never written to the table or checkpoint.
    schemas.forEach(
        (id, schema) -> {
          String json = schema.toString();
          if (rawKeyed) {
            // The raw decoder resolves row kind against the historical file schema.
            Map<String, Object> image = JsonSerdeUtil.fromJson(json, Map.class);
            image.put(
                "fields",
                KeyValue.schema(org.apache.paimon.types.RowType.of(), schema.logicalRowType())
                    .getFields());
            json = JsonSerdeUtil.toJson(image);
          }
          images.put(location + "/schema/schema-" + id, json.getBytes(StandardCharsets.UTF_8));
        });
    return images;
  }

  static final class Input implements AutoCloseable {
    private final FileIO io;
    private final byte[] chunk;
    private final PaimonCompactMemory memory;
    private final Map<String, byte[]> schemaImages;
    private final AtomicLong ids = new AtomicLong();
    private final Map<Long, OpenFile> files = new ConcurrentHashMap<>();
    private final Set<String> opened = ConcurrentHashMap.newKeySet();

    Input(FileIO io) {
      this(io, null);
    }

    Input(FileIO io, PaimonCompactMemory memory) {
      this(io, memory, Map.of());
    }

    Input(FileIO io, PaimonCompactMemory memory, Map<String, byte[]> schemaImages) {
      this.io = io;
      this.memory = memory;
      this.schemaImages = Map.copyOf(schemaImages);
      this.chunk = memory == null ? new byte[64 * 1024] : null;
    }

    public long length(String path) throws IOException {
      var image = schemaImages.get(path);
      return image == null ? io.getFileStatus(new Path(path)).getLen() : image.length;
    }

    public long openFile(String path) throws IOException {
      if (Thread.currentThread().isInterrupted())
        throw new InterruptedIOException("Paimon read cancelled");
      long id = ids.incrementAndGet();
      var image = schemaImages.get(path);
      files.put(
          id,
          new OpenFile(
              image == null
                  ? io.newInputStream(new Path(path))
                  : new ByteArraySeekableStream(image)));
      if (image == null) opened.add(path);
      return id;
    }

    public synchronized void readFully(long id, long position, ByteBuffer target)
        throws IOException {
      if (Thread.currentThread().isInterrupted())
        throw new InterruptedIOException("Paimon read cancelled");
      OpenFile file = files.get(id);
      if (file == null) throw new IOException("Paimon input is closed");
      file.readFully(
          position, target, memory == null ? chunk : memory.inputChunk(target.remaining()));
    }

    public void closeFile(long id) throws IOException {
      OpenFile file = files.remove(id);
      if (file != null) file.stream.close();
    }

    @Override
    public void close() throws IOException {
      IOException failure = null;
      for (long id : List.copyOf(files.keySet())) {
        try {
          closeFile(id);
        } catch (IOException error) {
          if (failure == null) failure = error;
          else failure.addSuppressed(error);
        }
      }
      if (failure != null) throw failure;
    }
  }

  private static final class OpenFile {
    final SeekableInputStream stream;

    OpenFile(SeekableInputStream stream) {
      this.stream = stream;
    }

    synchronized void readFully(long position, ByteBuffer target, byte[] chunk) throws IOException {
      stream.seek(position);
      while (target.hasRemaining()) {
        int count = stream.read(chunk, 0, Math.min(chunk.length, target.remaining()));
        if (count < 0) throw new EOFException("Truncated Paimon input");
        if (count == 0) throw new IOException("Paimon input made no progress");
        target.put(chunk, 0, count);
      }
    }
  }
}
