package ru.praktikum.analytics.spark;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DataType;

import java.util.Arrays;
import java.util.List;

import static org.apache.spark.sql.functions.asc;
import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.collect_list;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.countDistinct;
import static org.apache.spark.sql.functions.current_timestamp;
import static org.apache.spark.sql.functions.date_format;
import static org.apache.spark.sql.functions.desc;
import static org.apache.spark.sql.functions.explode;
import static org.apache.spark.sql.functions.greatest;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.min;
import static org.apache.spark.sql.functions.round;
import static org.apache.spark.sql.functions.row_number;
import static org.apache.spark.sql.functions.sort_array;
import static org.apache.spark.sql.functions.struct;

/**
 * Spark-задача аналитики: читает сырые данные из HDFS, считает отчёты и персональные рекомендации,
 * результаты пишет обратно в HDFS.
 * <pre>
 *   вход:  /data/raw/products-filtered     — товары (после фильтрации запрещённых)
 *          /data/raw/client-requests       — запросы клиентов (поиск, рекомендации)
 *   выход: /data/analytics/category_stats  — отчёт по категориям
 *          /data/analytics/top_products    — популярность товаров
 *          /data/analytics/user_interests  — интересы пользователей по категориям
 *          /data/analytics/recommendations — рекомендации (публикуются в Kafka отдельным producer'ом)
 * </pre>
 * Алгоритм рекомендаций:
 * <ol>
 *     <li>«Просмотр» — товар, показанный пользователю в результатах поиска;</li>
 *     <li>интерес пользователя к категории = число просмотров в ней;</li>
 *     <li>кандидаты — товары интересных категорий (score = 10·интерес + популярность)
 *         и общий топ популярных товаров (score = популярность) — для новых пользователей;</li>
 *     <li>уже просмотренные товары исключаются, остаются {@value #TOP_N} лучших,
 *         score нормируется в [0; 1].</li>
 * </ol>
 */
public final class RecommendationJob {

    public static final int TOP_N = 5;
    static final int POPULAR_POOL = 10;

    static final String RAW_PRODUCTS = "/data/raw/products-filtered";
    static final String RAW_EVENTS = "/data/raw/client-requests";
    static final String OUT = "/data/analytics";

    private RecommendationJob() {
    }

    public record Result(Dataset<Row> recommendations,
                         Dataset<Row> categoryStats,
                         Dataset<Row> topProducts,
                         Dataset<Row> userInterests) {
    }

    public static void main(String[] args) throws Exception {
        String base = args.length > 0 ? args[0] : System.getenv().getOrDefault("HDFS_URL", "hdfs://namenode:9000");

        SparkSession spark = SparkSession.builder()
                .appName("marketplace-analytics")
                .config("spark.sql.session.timeZone", "UTC")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");

        FileSystem fs = FileSystem.get(java.net.URI.create(base), spark.sparkContext().hadoopConfiguration());
        if (!fs.exists(new Path(RAW_PRODUCTS)) || !fs.exists(new Path(RAW_EVENTS))) {
            System.out.println("В HDFS ещё нет данных (" + RAW_PRODUCTS + ", " + RAW_EVENTS + ") — расчёт пропущен");
            spark.stop();
            return;
        }

        Dataset<Row> rawProducts = spark.read().json(base + RAW_PRODUCTS);
        Dataset<Row> rawEvents = spark.read().json(base + RAW_EVENTS);
        System.out.printf("Прочитано из HDFS: товаров %d, событий %d%n", rawProducts.count(), rawEvents.count());

        Result result = compute(rawProducts, rawEvents, TOP_N);

        System.out.println("=== Категории ===");
        result.categoryStats().show(false);
        System.out.println("=== Популярные товары ===");
        result.topProducts().show(10, false);
        System.out.println("=== Интересы пользователей ===");
        result.userInterests().orderBy("user_id", "category").show(50, false);
        System.out.println("=== Рекомендации ===");
        result.recommendations().select(col("user_id"), col("items.product_id").as("products"))
                .orderBy("user_id").show(50, false);

        write(result.categoryStats(), base + OUT + "/category_stats");
        write(result.topProducts(), base + OUT + "/top_products");
        write(result.userInterests(), base + OUT + "/user_interests");
        write(result.recommendations(), base + OUT + "/recommendations");
        System.out.printf("Рекомендаций рассчитано: %d -> %s%n", result.recommendations().count(), base + OUT);

        spark.stop();
    }

    private static void write(Dataset<Row> ds, String path) {
        ds.coalesce(1).write().mode(SaveMode.Overwrite).json(path);
    }

    public static Result compute(Dataset<Row> rawProducts, Dataset<Row> rawEvents, int topN) {
        Dataset<Row> products = latestProducts(rawProducts).cache();

        Dataset<Row> events = withColumn(rawEvents, "product_ids", DataTypes.createArrayType(DataTypes.StringType));
        events = withColumn(events, "type", DataTypes.StringType)
                .filter(col("user_id").isNotNull());

        // Просмотры: товары, показанные пользователю в ответ на поиск (только существующие товары)
        Dataset<Row> views = events
                .filter(col("type").equalTo("SEARCH"))
                .select(col("user_id"), explode(col("product_ids")).as("product_id"))
                .join(products.select("product_id", "category"), "product_id")
                .cache();

        Dataset<Row> popularity = views.groupBy("product_id")
                .agg(count(lit(1)).as("views"), countDistinct("user_id").as("users"));

        Dataset<Row> productsWithViews = products
                .join(popularity, seq("product_id"), "left")
                .na().fill(0L, new String[]{"views", "users"});

        Dataset<Row> topProducts = productsWithViews
                .select("product_id", "name", "category", "price", "views", "users")
                .orderBy(desc("views"), asc("product_id"));

        Dataset<Row> categoryStats = products.groupBy("category")
                .agg(count("product_id").as("products"),
                        round(avg("price"), 2).as("avg_price"),
                        round(min("price"), 2).as("min_price"),
                        round(max("price"), 2).as("max_price"))
                .join(views.groupBy("category").agg(count(lit(1)).as("views")), seq("category"), "left")
                .na().fill(0L, new String[]{"views"})
                .orderBy(desc("views"), asc("category"));

        Dataset<Row> userInterests = views.groupBy("user_id", "category").agg(count(lit(1)).as("weight"));

        // Кандидаты 1: товары интересных пользователю категорий
        Dataset<Row> byCategory = userInterests.join(productsWithViews, "category")
                .select(col("user_id"), col("product_id"), col("name"), col("category"),
                        col("weight").multiply(10).plus(col("views")).cast("double").as("raw_score"));

        // Кандидаты 2: общий топ популярных — для новых пользователей и добивки до topN
        Dataset<Row> users = events.select("user_id").distinct();
        Dataset<Row> popular = productsWithViews.orderBy(desc("views"), asc("product_id")).limit(POPULAR_POOL);
        Dataset<Row> byPopularity = users.crossJoin(popular)
                .select(col("user_id"), col("product_id"), col("name"), col("category"),
                        col("views").cast("double").as("raw_score"));

        Dataset<Row> seen = views.select("user_id", "product_id").distinct();

        Dataset<Row> candidates = byCategory.unionByName(byPopularity)
                .join(seen, seq("user_id", "product_id"), "left_anti")
                .groupBy("user_id", "product_id", "name", "category")
                .agg(max("raw_score").as("raw_score"));

        WindowSpec byScore = Window.partitionBy("user_id").orderBy(desc("raw_score"), asc("product_id"));
        WindowSpec perUser = Window.partitionBy("user_id");

        Dataset<Row> ranked = candidates
                .withColumn("rank", row_number().over(byScore))
                .filter(col("rank").leq(topN))
                .withColumn("score", round(col("raw_score")
                        .divide(greatest(max("raw_score").over(perUser), lit(1.0))), 3));

        Dataset<Row> recommendations = ranked.groupBy("user_id")
                .agg(sort_array(collect_list(struct(
                        col("rank"), col("product_id"), col("name"), col("category"), col("score")))).as("items"))
                .withColumn("generated_at", date_format(current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'"));

        return new Result(recommendations, categoryStats, topProducts, userInterests);
    }

    /** Последняя версия каждого товара (по updated_at). */
    static Dataset<Row> latestProducts(Dataset<Row> raw) {
        Dataset<Row> ds = raw;
        for (String c : List.of("name", "category", "updated_at")) {
            ds = withColumn(ds, c, DataTypes.StringType);
        }
        ds = withColumn(ds, "price", DataTypes.createStructType(List.of(
                DataTypes.createStructField("amount", DataTypes.DoubleType, true))));

        WindowSpec latest = Window.partitionBy("product_id").orderBy(col("updated_at").desc_nulls_last());
        return ds.filter(col("product_id").isNotNull())
                .withColumn("rn", row_number().over(latest))
                .filter(col("rn").equalTo(1))
                .select(col("product_id"), col("name"), col("category"),
                        col("price.amount").cast("double").as("price"));
    }

    /** Если в данных не встретилось поле (например, product_ids), добавляем его как null. */
    private static Dataset<Row> withColumn(Dataset<Row> ds, String name, DataType type) {
        return Arrays.asList(ds.columns()).contains(name) ? ds : ds.withColumn(name, lit(null).cast(type));
    }

    /** Список колонок для join'а по именам (Scala 2.12 API Spark). */
    @SuppressWarnings("deprecation")
    private static scala.collection.Seq<String> seq(String... columns) {
        List<String> list = Arrays.asList(columns);
        return scala.collection.JavaConverters.asScalaBufferConverter(list).asScala().toSeq();
    }
}
