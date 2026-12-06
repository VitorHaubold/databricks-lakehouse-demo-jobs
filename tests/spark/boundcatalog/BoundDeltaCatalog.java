package boundcatalog;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.NoSuchViewException;
import org.apache.spark.sql.catalyst.analysis.ViewAlreadyExistsException;
import org.apache.spark.sql.connector.catalog.DelegatingCatalogExtension;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Relation;
import org.apache.spark.sql.connector.catalog.RelationCatalog;
import org.apache.spark.sql.connector.catalog.View;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * Layer catalogs for the local Spark tests.
 *
 * <p>Spark calls {@code setDelegateCatalog} only for {@code spark_catalog}. A second
 * {@code DeltaCatalog} then has a null delegate. This catalog keeps the name it was registered
 * under ({@code dev_silver}, {@code dev_gold}, ...) and forwards every table lookup to the session
 * catalog, so {@code dev_silver.sample_retail.sales_daily} resolves the way {@code resolve()}
 * names it. The schemas themselves are the session catalog's: {@code sample_retail} is shared by
 * silver, conformed and ops, and the table names do not overlap.
 *
 * <p>The session catalog does not implement {@link ViewCatalog}, so views are kept here. A view's
 * query still names tables with the layer catalog, which this class can load.
 */
public class BoundDeltaCatalog extends DelegatingCatalogExtension implements RelationCatalog {
  private static final Map<String, View> VIEWS = new ConcurrentHashMap<>();

  private String catalogName;

  @Override
  public void initialize(String name, CaseInsensitiveStringMap options) {
    this.catalogName = name;
    setDelegateCatalog(SparkSession.active().sessionState().catalogManager().v2SessionCatalog());
  }

  @Override
  public String name() {
    return catalogName;
  }

  @Override
  public Relation loadRelation(Identifier ident) throws NoSuchTableException {
    try {
      return super.loadTable(ident);
    } catch (NoSuchTableException missing) {
      View view = VIEWS.get(key(ident));
      if (view == null) {
        throw missing;
      }
      return view;
    }
  }

  private String key(Identifier ident) {
    return catalogName + "." + String.join(".", ident.namespace()) + "." + ident.name();
  }

  @Override
  public Identifier[] listViews(String[] namespace) {
    String prefix = catalogName + "." + String.join(".", namespace) + ".";
    return VIEWS.keySet().stream()
        .filter(key -> key.startsWith(prefix))
        .map(key -> Identifier.of(namespace, key.substring(prefix.length())))
        .toArray(Identifier[]::new);
  }

  @Override
  public View loadView(Identifier ident) throws NoSuchViewException {
    View view = VIEWS.get(key(ident));
    if (view == null) {
      throw new NoSuchViewException(ident);
    }
    return view;
  }

  @Override
  public View createView(Identifier ident, View view) throws ViewAlreadyExistsException {
    if (VIEWS.putIfAbsent(key(ident), view) != null) {
      throw new ViewAlreadyExistsException(ident);
    }
    return view;
  }

  @Override
  public View replaceView(Identifier ident, View view) throws NoSuchViewException {
    if (VIEWS.replace(key(ident), view) == null) {
      throw new NoSuchViewException(ident);
    }
    return view;
  }

  @Override
  public boolean dropView(Identifier ident) {
    return VIEWS.remove(key(ident)) != null;
  }

  @Override
  public void renameView(Identifier oldIdent, Identifier newIdent)
      throws NoSuchViewException, ViewAlreadyExistsException {
    View view = VIEWS.get(key(oldIdent));
    if (view == null) {
      throw new NoSuchViewException(oldIdent);
    }
    if (VIEWS.putIfAbsent(key(newIdent), view) != null) {
      throw new ViewAlreadyExistsException(newIdent);
    }
    VIEWS.remove(key(oldIdent));
  }
}
