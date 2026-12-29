package tech.streamfusion.paimon;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.util.IOUtils;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.data.BlobView;
import org.apache.paimon.data.BlobViewResolver;
import org.apache.paimon.data.BlobViewStruct;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.AbstractDataTableRead;
import org.apache.paimon.table.source.DataEvolutionTableRead;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.BlobViewLookup;
import tech.streamfusion.operator.NativeAllocator;

final class PaimonBlobViews {
  private PaimonBlobViews() {}

  static UnaryOperator<VectorSchemaRoot> capture(
      FileStoreTable table, TableRead stock, Split split, RowType projection) throws IOException {
    var options = table.coreOptions();
    if (!(stock instanceof DataEvolutionTableRead) || !options.blobViewResolveEnabled())
      return null;
    var fields = projection.getFieldNames();
    var viewFields = options.blobViewField();
    int[] views =
        java.util.stream.IntStream.range(0, fields.size())
            .filter(index -> viewFields.contains(fields.get(index)))
            .toArray();
    if (views.length == 0) return null;

    // Use the released BLOB-reference projection and catalog to pin the lookup for this split.
    try {
      var catalog =
          (CatalogContext)
              PaimonFileSelection.field(DataEvolutionTableRead.class, stock, "catalogContext");
      if (catalog == null) return null;
      @SuppressWarnings("unchecked")
      var factory =
          (Supplier<InnerTableRead>)
              PaimonFileSelection.field(DataEvolutionTableRead.class, stock, "readFactory");
      var predicate =
          (Predicate) PaimonFileSelection.field(AbstractDataTableRead.class, stock, "predicate");
      var references = new LinkedHashSet<BlobViewStruct>();
      var read = factory.get().withReadType(projection.project(views));
      if (predicate != null) read.withFilter(predicate);
      try (var prescan = read.createReader(split)) {
        prescan.forEachRemaining(
            row -> {
              for (int index = 0; index < views.length; index++) {
                if (!row.isNullAt(index))
                  references.add(((BlobView) row.getBlob(index)).viewStruct());
              }
            });
      }
      var resolver = BlobViewLookup.createResolver(catalog, new ArrayList<>(references));
      return input -> resolve(input, views, resolver, options.blobAsDescriptor());
    } catch (ReflectiveOperationException incompatible) {
      throw new IOException("Cannot bind the released Paimon BLOB view reader", incompatible);
    }
  }

  private static VectorSchemaRoot resolve(
      VectorSchemaRoot input, int[] views, BlobViewResolver resolver, boolean descriptors) {
    var vectors = new ArrayList<>(input.getFieldVectors());
    var replacements = new ArrayList<VarBinaryVector>(views.length);
    try {
      for (int index : views) {
        var source = (VarBinaryVector) input.getVector(index);
        var target = (VarBinaryVector) source.getField().createVector(NativeAllocator.SHARED);
        replacements.add(target);
        target.setInitialCapacity(input.getRowCount());
        target.allocateNew();
        for (int row = 0; row < input.getRowCount(); row++) {
          if (source.isNull(row)) {
            target.setNull(row);
            continue;
          }
          var reference = new BlobView(BlobViewStruct.deserialize(source.get(row)));
          if (resolver.resolvesToNull(reference)) {
            target.setNull(row);
          } else {
            resolver.resolve(reference);
            target.setSafe(
                row, descriptors ? reference.toDescriptor().serialize() : reference.toData());
          }
        }
        target.setValueCount(input.getRowCount());
        vectors.set(index, target);
      }
      for (int index : views) input.getVector(index).close();
      return new VectorSchemaRoot(input.getSchema(), vectors, input.getRowCount());
    } catch (RuntimeException | Error failure) {
      try {
        IOUtils.closeAll(input, () -> IOUtils.closeAll(replacements));
      } catch (Exception | Error cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }
}
