package tech.streamfusion.paimon;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.mergetree.SortedRun;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.RowType;

/** Footer estimates shared by source and compaction admission policies. */
final class PaimonReadPreflight {
  private PaimonReadPreflight() {}

  /** Returns the extra physical columns read by the native partial-update merge. */
  static List<String> partialUpdateSequenceFields(FileStoreTable table) {
    var sequenceFields = new ArrayList<String>();
    var groupMembers = new HashSet<>(table.primaryKeys());
    var rowType = table.rowType();
    for (var option : table.options().entrySet()) {
      var key = option.getKey();
      if (!key.startsWith("fields.") || !key.endsWith(".sequence-group")) continue;
      var sequences = key.substring("fields.".length(), key.length() - ".sequence-group".length());
      for (var name : sequences.split(",", -1)) {
        var field = name.trim();
        int index = rowType.getFieldIndex(field);
        if (index < 0
            || !groupMembers.add(field)
            || !PaimonKeyValueLayout.comparableNatively(rowType.getTypeAt(index))
            || PaimonKeyValueLayout.timestampPrecision(rowType.getTypeAt(index)) > 6) return null;
        sequenceFields.add(field);
      }
      for (var name : option.getValue().split(",", -1)) {
        var field = name.trim();
        if (rowType.getFieldIndex(field) < 0 || !groupMembers.add(field)) return null;
      }
    }
    return sequenceFields;
  }

  static Map<Long, TableSchema> historicalKeyedSchemas(FileStoreTable table, DataSplit split) {
    if (table.coreOptions().mergeEngine() != CoreOptions.MergeEngine.DEDUPLICATE) return Map.of();
    var historical = new HashMap<Long, TableSchema>();
    for (var file : split.dataFiles()) {
      if (file.schemaId() == table.schema().id()) continue;
      TableSchema physical;
      try {
        physical = historical.computeIfAbsent(file.schemaId(), table.schemaManager()::schema);
      } catch (RuntimeException unavailable) {
        return Map.of();
      }
      if (!compatibleKeyedSchema(physical, table) || !matchesOrcTimestamps(table, file, physical))
        return Map.of();
    }
    return historical;
  }

  static boolean matchesOrcTimestamps(
      FileStoreTable table, DataFileMeta file, TableSchema physical) {
    return !file.fileFormat().equals("orc")
        || PaimonVersion.legacyOrcTimestamp(Options.fromMap(physical.options()))
            == PaimonVersion.legacyOrcTimestamp(table.coreOptions().toConfiguration());
  }

  static boolean compatibleKeyedSchema(TableSchema physical, FileStoreTable table) {
    var logical = table.schema();
    if (table.coreOptions().mergeEngine() != CoreOptions.MergeEngine.DEDUPLICATE
        || !physical.primaryKeys().equals(logical.primaryKeys())
        || !physical.partitionKeys().equals(logical.partitionKeys())) return false;
    var routingFields = new HashSet<>(logical.primaryKeys());
    routingFields.addAll(logical.partitionKeys());
    routingFields.addAll(table.coreOptions().sequenceField());
    var storedFields =
        physical.fields().stream().collect(Collectors.toMap(DataField::id, field -> field));
    for (var expected : logical.fields()) {
      var stored = storedFields.get(expected.id());
      if (routingFields.contains(expected.name())) {
        if (stored == null
            || !stored.name().equals(expected.name())
            || !stored.type().equals(expected.type())
            || !Objects.equals(
                PaimonVersion.fieldDefault(stored), PaimonVersion.fieldDefault(expected)))
          return false;
      } else if (stored == null) {
        if (!expected.type().isNullable() || PaimonVersion.hasFieldDefault(expected)) return false;
      } else if (!compatiblePayloadType(stored.type(), expected.type())
          || PaimonVersion.hasFieldDefault(stored)
          || PaimonVersion.hasFieldDefault(expected)) {
        return false;
      }
    }
    return true;
  }

  private static boolean compatiblePayloadType(DataType stored, DataType expected) {
    return stored.equals(expected)
        || (stored.is(DataTypeFamily.INTEGER_NUMERIC)
            && expected.is(DataTypeFamily.INTEGER_NUMERIC)
            && stored.getTypeRoot() != expected.getTypeRoot()
            && PaimonVersion.supportsImplicitCast(stored, expected));
  }

  static RowType physicalProjection(TableSchema logical, TableSchema physical, RowType readType) {
    var logicalFields =
        logical.fields().stream().collect(Collectors.toMap(DataField::name, DataField::id));
    var storedFields =
        physical.fields().stream().collect(Collectors.toMap(DataField::id, field -> field));
    var projection = new ArrayList<DataField>();
    for (var name : readType.getFieldNames()) {
      var stored = storedFields.get(logicalFields.get(name));
      if (stored != null) projection.add(stored);
    }
    return new RowType(projection);
  }

  static boolean overlappingSequences(List<SortedRun> section) {
    var files =
        section.stream()
            .flatMap(run -> run.files().stream())
            .sorted(java.util.Comparator.comparingLong(DataFileMeta::minSequenceNumber))
            .collect(java.util.stream.Collectors.toList());
    long maximum = -1;
    for (DataFileMeta file : files) {
      if (file.minSequenceNumber() <= maximum) return true;
      maximum = Math.max(maximum, file.maxSequenceNumber());
    }
    return false;
  }

  /** The prior append gate, retained for comparisons with the exact previous rewriter source. */
  static boolean rawWithinBudget(
      FileStoreTable table,
      List<DataFileMeta> files,
      Schema input,
      String[] names,
      String bucketPath,
      int batchRows)
      throws IOException {
    long budget = table.coreOptions().sortSpillBufferSize() / 2;
    for (var file : files)
      if (fileMemory(table, file, input, names, bucketPath, batchRows) > budget) return false;
    return true;
  }

  static Estimate appendEstimate(
      FileStoreTable table,
      List<DataFileMeta> files,
      Schema input,
      String[] names,
      String bucketPath,
      int batchRows)
      throws IOException {
    long maximum = 0;
    String largest = "";
    for (var file : files) {
      if (Thread.currentThread().isInterrupted())
        throw new java.io.InterruptedIOException("Paimon compact preflight cancelled");
      long bytes = fileMemory(table, file, input, names, bucketPath, batchRows);
      if (bytes < 0) bytes = Long.MAX_VALUE;
      if (bytes >= maximum) {
        maximum = bytes;
        largest = file.externalPath().orElse(bucketPath + "/" + file.fileName());
      }
    }
    return new Estimate(largest, maximum);
  }

  static final class Estimate {
    final String file;
    final long bytes;

    Estimate(String file, long bytes) {
      this.file = file;
      this.bytes = bytes;
    }
  }

  private static long fileMemory(
      FileStoreTable table,
      DataFileMeta file,
      Schema input,
      String[] names,
      String bucketPath,
      int batchRows)
      throws IOException {
    try (var reader =
        new NativePaimonFileReader(
            PaimonCodecs.reader(
                file.fileFormat(),
                PaimonVersion.legacyOrcTimestamp(table.coreOptions().toConfiguration())),
            table.fileIO(),
            new Path(file.externalPath().orElse(bucketPath + "/" + file.fileName())),
            file.fileSize(),
            input,
            names,
            batchRows)) {
      return reader.readerMemory();
    }
  }

  static boolean withinBudget(
      FileStoreTable table,
      List<List<SortedRun>> sections,
      Schema input,
      String[] names,
      String bucketPath,
      int batchRows)
      throws IOException {
    return withinBudget(table, sections, input, names, bucketPath, batchRows, Map.of());
  }

  static boolean withinBudget(
      FileStoreTable table,
      List<List<SortedRun>> sections,
      Schema input,
      String[] names,
      String bucketPath,
      int batchRows,
      Map<Long, Schema> historicalInputs)
      throws IOException {
    long budget = table.coreOptions().sortSpillBufferSize();
    for (List<SortedRun> section : sections) {
      long total = 0;
      for (SortedRun run : section) {
        long maximum = 0;
        for (var file : run.files()) {
          var physical = historicalInputs.get(file.schemaId());
          long estimate =
              physical == null
                  ? fileMemory(table, file, input, names, bucketPath, batchRows)
                  : fileMemory(
                      table,
                      file,
                      physical,
                      physical.getFields().stream()
                          .map(field -> field.getName())
                          .toArray(String[]::new),
                      bucketPath,
                      batchRows);
          maximum = Math.max(maximum, estimate);
        }
        if (maximum > budget / 2 - total) return false;
        total += maximum;
      }
    }
    return true;
  }
}
