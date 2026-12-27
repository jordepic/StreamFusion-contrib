package tech.streamfusion.state;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RawValueData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RawType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.StructuredType;
import org.apache.flink.table.types.logical.VarBinaryType;

/** Translates Flink's LAG accumulator history into the existing native LAG snapshot columns. */
final class StockOverLagState implements Serializable {
  private final LogicalType valueType;
  private final TypeSerializer<?> historySerializer;
  private final int offset;
  private final boolean text;
  private final boolean lengthField;

  StockOverLagState(int kind, LogicalType accumulatorType) {
    if (!(accumulatorType instanceof StructuredType)
        || ((StructuredType) accumulatorType)
            .getImplementationClass()
            .map(Class::getName)
            .filter(
                "org.apache.flink.table.runtime.functions.aggregate.LagAggFunction$LagAcc"::equals)
            .isEmpty()
        || accumulatorType.getChildren().size() != 3
        || !accumulatorType.getChildren().get(0).is(LogicalTypeRoot.INTEGER)
        || !(accumulatorType.getChildren().get(2) instanceof RawType)) {
      throw new IllegalArgumentException("Unqualified released LAG accumulator");
    }
    valueType = accumulatorType.getChildren().get(1).copy(true);
    historySerializer = ((RawType<?>) accumulatorType.getChildren().get(2)).getTypeSerializer();
    int encoded = kind < -(1 << 30) ? -1 : -1 - kind;
    offset = encoded < 0 ? -1 : encoded % 65;
    lengthField = encoded >= 65;
    text = valueType.is(LogicalTypeRoot.VARCHAR) || valueType.is(LogicalTypeRoot.CHAR);
  }

  int addFields(List<RowType.RowField> fields, int nativeSlot) {
    LogicalType value = offset < 0 ? new ArrayType(false, valueType) : valueType;
    LogicalType cache = new VarBinaryType(VarBinaryType.MAX_LENGTH);
    if (offset < 0) cache = new ArrayType(false, cache);
    int width = Math.max(1, offset);
    for (int i = 0; i < width; i++) fields.add(new RowType.RowField("state" + nativeSlot++, value));
    if (text)
      for (int i = 0; i < width; i++)
        fields.add(new RowType.RowField("state" + nativeSlot++, cache));
    if (lengthField)
      fields.add(new RowType.RowField("state" + nativeSlot++, new BigIntType(false)));
    return nativeSlot;
  }

  @SuppressWarnings("unchecked")
  void encode(RowData accumulator, int field, GenericRowData target, int first) {
    if (accumulator.isNullAt(field)) throw new IllegalStateException("Missing LAG accumulator");
    var lag = accumulator.getRow(field, 3);
    if (lag.isNullAt(0) || lag.isNullAt(2)) throw new IllegalStateException("Invalid LAG fields");
    int previousOffset = lag.getInt(0);
    var value = lag.getRawValue(2).toObject((TypeSerializer<Object>) historySerializer);
    if (previousOffset < 0
        || !(value instanceof List)
        || ((List<?>) value).size() > (long) previousOffset + 1
        || (offset >= 0 && previousOffset != offset)) {
      throw new IllegalStateException("Inconsistent released LAG history");
    }
    List<?> history =
        value instanceof java.util.RandomAccess
            ? (List<?>) value
            : new ArrayList<>((List<?>) value);
    if (offset < 0) {
      target.setField(first, new GenericArrayData(history.toArray()));
      if (text) {
        target.setField(
            first + 1,
            new GenericArrayData(history.stream().map(StockOverLagState::stringCache).toArray()));
      }
      return;
    }
    int width = Math.max(1, offset);
    int retained = Math.min(offset, history.size());
    for (int index = 0; index < retained; index++) {
      Object cell = history.get(history.size() - retained + index);
      int destination = first + width - retained + index;
      target.setField(destination, cell);
      if (text) target.setField(destination + width, stringCache(cell));
    }
    if (lengthField) target.setField(first + width * (text ? 2 : 1), (long) retained);
  }

  private static byte[] stringCache(Object value) {
    if (value == null) return null;
    var text = value.toString();
    byte[] utf16 = new byte[2 * text.length()];
    for (int i = 0; i < text.length(); i++) {
      char unit = text.charAt(i);
      utf16[2 * i] = (byte) unit;
      utf16[2 * i + 1] = (byte) (unit >>> 8);
    }
    return utf16;
  }

  RowData decode(RowData encoded, int first) {
    var values = new LinkedList<>();
    int effectiveOffset = offset;
    if (offset < 0) {
      var history = encoded.getArray(first);
      var get = ArrayData.createElementGetter(valueType);
      for (int index = 0; index < history.size(); index++)
        values.add(get.getElementOrNull(history, index));
      // The next stock input supplies its own offset and default before reading the history.
      effectiveOffset = Math.max(0, values.size() - 1);
    } else {
      int width = Math.max(1, offset);
      long size = lengthField ? encoded.getLong(first + width * (text ? 2 : 1)) : offset;
      if (size < 0 || size > offset) throw new IllegalStateException("Invalid native LAG history");
      for (int index = width - (int) size; index < width; index++) {
        Object value = RowData.createFieldGetter(valueType, first + index).getFieldOrNull(encoded);
        if (text && value != null && !encoded.isNullAt(first + width + index)) {
          byte[] cache = encoded.getBinary(first + width + index);
          if (cache.length % 2 != 0) throw new IllegalStateException("Invalid LAG string cache");
          char[] units = new char[cache.length / 2];
          for (int i = 0; i < units.length; i++)
            units[i] = (char) ((cache[2 * i] & 255) | ((cache[2 * i + 1] & 255) << 8));
          value = StringData.fromString(new String(units));
        }
        values.add(value);
      }
    }
    return GenericRowData.of(effectiveOffset, null, RawValueData.fromObject(values));
  }
}
