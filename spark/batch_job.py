import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType, TimestampType
from pyspark.sql.window import Window

PG_HOST = os.environ.get("POSTGRES_HOST", "postgres")
PG_PORT = os.environ.get("POSTGRES_PORT", "5432")
PG_DB = os.environ.get("POSTGRES_DB", "ecommerce")
PG_USER = os.environ.get("POSTGRES_USER", "batch_user")
PG_PASS = os.environ.get("POSTGRES_PASSWORD", "")

MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET = os.environ.get("MINIO_SECRET_KEY", "minioadmin")
RAW_BUCKET = os.environ.get("RAW_BUCKET", "raw-data")

JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
JDBC_PROPS = {"user": PG_USER, "password": PG_PASS, "driver": "org.postgresql.Driver"}


def get_spark():
    spark = SparkSession.builder \
        .appName("ecommerce-batch-etl") \
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS) \
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.jars", "/opt/spark/extra-jars/postgresql-42.7.1.jar,"
                "/opt/spark/extra-jars/hadoop-aws-3.3.4.jar,"
                "/opt/spark/extra-jars/aws-java-sdk-bundle-1.12.262.jar") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.default.parallelism", "4") \
        .config("spark.memory.fraction", "0.6") \
        .config("spark.memory.storageFraction", "0.3") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_raw_data(spark):
    path = f"s3a://{RAW_BUCKET}/"
    print(f"reading from {path}")
    df = spark.read.csv(path, header=True, inferSchema=True)
    print(f"schema: {df.schema.simpleString()}")
    return df


def clean_data(df):
    df = df.dropna(subset=["user_id", "product_id", "event_time", "event_type"])
    df = df.filter(F.col("price") > 0)
    df = df.dropDuplicates()

    # parse event_time if it's a string
    if "event_time" in [f.name for f in df.schema.fields]:
        df = df.withColumn("event_time",
            F.to_timestamp(F.col("event_time"), "yyyy-MM-dd HH:mm:ss z"))

    print("cleaning transforms applied")
    return df


def build_customer_segments(df):
    purchases = df.filter(F.col("event_type") == "purchase")

    if purchases.count() == 0:
        print("no purchase events found, using all events for segmentation")
        purchases = df

    max_date = purchases.agg(F.max("event_time")).collect()[0][0]

    segments = purchases.groupBy("user_id").agg(
        F.count("*").alias("total_purchases"),
        F.sum("price").alias("total_spent"),
        F.avg("price").alias("avg_order_value"),
        F.min("event_time").alias("first_purchase"),
        F.max("event_time").alias("last_purchase"),
        F.countDistinct("product_id").alias("unique_products"),
        F.countDistinct("category_code").alias("unique_categories"),
        F.countDistinct("brand").alias("unique_brands"),
    )

    segments = segments.withColumn("days_since_last_purchase",
        F.datediff(F.lit(max_date), F.col("last_purchase")))

    # simple RFM scoring
    segments = segments.withColumn("rfm_segment",
        F.when(
            (F.col("days_since_last_purchase") <= 7) & (F.col("total_purchases") >= 5),
            F.lit("champion")
        ).when(
            (F.col("days_since_last_purchase") <= 14) & (F.col("total_purchases") >= 3),
            F.lit("loyal")
        ).when(
            F.col("days_since_last_purchase") <= 14,
            F.lit("recent")
        ).when(
            F.col("total_purchases") >= 3,
            F.lit("at_risk")
        ).otherwise(F.lit("dormant"))
    )

    print(f"built segments for {segments.count()} customers")
    return segments


def build_product_analytics(df):
    views = df.filter(F.col("event_type") == "view") \
        .groupBy("product_id").agg(F.count("*").alias("total_views"))

    carts = df.filter(F.col("event_type") == "cart") \
        .groupBy("product_id").agg(F.count("*").alias("total_cart_adds"))

    buys = df.filter(F.col("event_type") == "purchase") \
        .groupBy("product_id").agg(
            F.count("*").alias("total_purchases"),
            F.sum("price").alias("revenue"),
        )

    # get category and brand from the most recent event per product
    product_info = df.groupBy("product_id").agg(
        F.first("category_code").alias("category"),
        F.first("brand").alias("brand"),
        F.avg("price").alias("avg_price"),
    )

    products = product_info \
        .join(views, "product_id", "left") \
        .join(carts, "product_id", "left") \
        .join(buys, "product_id", "left") \
        .fillna(0, subset=["total_views", "total_cart_adds", "total_purchases", "revenue"])

    products = products.withColumn("conversion_rate",
        F.when(F.col("total_views") > 0,
               F.col("total_purchases") / F.col("total_views"))
        .otherwise(0.0))

    print(f"built analytics for {products.count()} products")
    return products


def build_ml_features(df):
    purchases = df.filter(F.col("event_type") == "purchase")

    if purchases.count() == 0:
        purchases = df

    max_date = purchases.agg(F.max("event_time")).collect()[0][0]

    features = purchases.groupBy("user_id").agg(
        F.datediff(F.lit(max_date), F.max("event_time")).alias("recency"),
        F.count("*").alias("frequency"),
        F.sum("price").alias("monetary"),
        F.avg("price").alias("avg_basket_size"),
    )

    # days between first and last purchase / number of purchases
    date_range = purchases.groupBy("user_id").agg(
        F.datediff(F.max("event_time"), F.min("event_time")).alias("active_days"),
        F.count("*").alias("n_purchases"),
    )
    date_range = date_range.withColumn("purchase_frequency_days",
        F.when(F.col("n_purchases") > 1,
               F.col("active_days") / (F.col("n_purchases") - 1))
        .otherwise(0.0))

    features = features.join(
        date_range.select("user_id", "purchase_frequency_days"), "user_id", "left")

    # preferred category and brand (most frequent) — window function guarantees determinism
    cat_counts = purchases.groupBy("user_id", "category_code") \
        .count().withColumnRenamed("count", "cat_cnt")
    w_cat = Window.partitionBy("user_id").orderBy(F.desc("cat_cnt"))
    top_cats = cat_counts.withColumn("rn", F.row_number().over(w_cat)) \
        .filter(F.col("rn") == 1) \
        .select("user_id", F.col("category_code").alias("preferred_category"))

    brand_counts = purchases.groupBy("user_id", "brand") \
        .count().withColumnRenamed("count", "brand_cnt")
    w_brand = Window.partitionBy("user_id").orderBy(F.desc("brand_cnt"))
    top_brands = brand_counts.withColumn("rn", F.row_number().over(w_brand)) \
        .filter(F.col("rn") == 1) \
        .select("user_id", F.col("brand").alias("preferred_brand"))

    features = features.join(top_cats, "user_id", "left") \
                       .join(top_brands, "user_id", "left")

    # simple price sensitivity label
    median_price = features.approxQuantile("avg_basket_size", [0.33, 0.66], 0.05)
    if len(median_price) == 2:
        low, high = median_price
        features = features.withColumn("price_sensitivity",
            F.when(F.col("avg_basket_size") <= low, F.lit("budget"))
            .when(F.col("avg_basket_size") <= high, F.lit("mid_range"))
            .otherwise(F.lit("premium")))
    else:
        features = features.withColumn("price_sensitivity", F.lit("unknown"))

    print(f"built features for {features.count()} users")
    return features


def write_to_postgres(df, table_name):
    print(f"writing {table_name}...")
    # truncate=true keeps the existing table schema (preserves created_at, indexes)
    # instead of DROP+CREATE that plain overwrite would do
    df.write \
        .mode("overwrite") \
        .option("truncate", "true") \
        .jdbc(url=JDBC_URL, table=table_name, properties=JDBC_PROPS)
    print(f"done writing {table_name}")


def main():
    print("starting batch ETL job")
    spark = get_spark()

    try:
        raw = load_raw_data(spark)
        cleaned = clean_data(raw)
        cleaned.cache()

        segments = build_customer_segments(cleaned)
        write_to_postgres(segments, "customer_segments")

        products = build_product_analytics(cleaned)
        write_to_postgres(products, "product_analytics")

        features = build_ml_features(cleaned)
        write_to_postgres(features, "ml_features")

        cleaned.unpersist()
        print("batch ETL job completed successfully")

    except Exception as e:
        print(f"batch job failed: {e}")
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
