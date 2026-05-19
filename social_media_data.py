from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("GenZ Social Media Analysis").getOrCreate()

INPUT_PATH = "gs://social-media-use/data/genz_social_media_usage_1M.csv"
OUTPUT_DATASET = "project-bad2bf27-d410-468a-acf.social_media_ds"
TEMP_BUCKET = "social-media-use"

df = spark.read.csv(INPUT_PATH, header=True, inferSchema=True)

# Fail fast if expected columns are missing
required_cols = [
    "age",
    "gender",
    "country",
    "daily_usage_hours",
    "primary_platform",
    "avg_session_minutes",
    "mental_health_score",
    "addiction_level",
    "screen_time_before_sleep"
]
missing = [c for c in required_cols if c not in df.columns]
if missing:
    raise ValueError(f"Missing required columns: {missing}. Found: {df.columns}")

# Simple cleaned base dataset
base_df = (
    df.select(
        F.col("age").cast("int").alias("age"),
        F.col("gender").alias("gender"),
        F.col("country").alias("country"),
        F.col("primary_platform").alias("platform"),
        F.col("daily_usage_hours").cast("double").alias("usage_hours"),
        F.col("avg_session_minutes").cast("double").alias("avg_session_minutes"),
        F.col("mental_health_score").cast("double").alias("mental_health_score"),
        F.col("addiction_level").cast("double").alias("addiction_level"),
        F.col("screen_time_before_sleep").cast("double").alias("screen_time_before_sleep")
    )
    .filter(
        (F.col("age").between(13, 30)) &
        (F.col("usage_hours").isNotNull()) &
        (F.col("usage_hours") >= 0)
    )
    .withColumn(
        "age_band",
        F.when(F.col("age").between(13, 17), "13-17")
         .when(F.col("age").between(18, 22), "18-22")
         .when(F.col("age").between(23, 26), "23-26")
         .otherwise("27-30")
    )
    .withColumn(
        "engagement_per_hour",
        F.when(F.col("usage_hours") > 0, F.col("avg_session_minutes") / F.col("usage_hours"))
         .otherwise(None)
    )
)

# Insight 1: Engagement quality
engagement_quality = (
    base_df.groupBy("platform", "age_band")
    .agg(
        F.count("*").alias("users"),
        F.avg("usage_hours").alias("avg_usage_hours"),
        F.avg("engagement_per_hour").alias("avg_engagement_per_hour"),
        F.avg("addiction_level").alias("avg_addiction_level"),
        F.avg("screen_time_before_sleep").alias("avg_screen_time_before_sleep")
    )
)

# Insight 2: Heavy usage hotspots by geography + age
heavy_usage_hotspots = (
    base_df.withColumn(
        "heavy_usage_flag",
        F.when(
            (F.col("usage_hours") >= 4) | (F.col("screen_time_before_sleep") >= 60),
            1
        ).otherwise(0)
    )
    .groupBy("country", "age_band")
    .agg(
        F.count("*").alias("users"),
        F.avg("heavy_usage_flag").alias("heavy_usage_ratio"),
        F.avg("addiction_level").alias("avg_addiction_level"),
        F.avg("screen_time_before_sleep").alias("avg_screen_time_before_sleep")
    )
    .orderBy(F.desc("heavy_usage_ratio"))
)

engagement_quality.write.format("bigquery") \
    .option("table", f"{OUTPUT_DATASET}.insight_engagement_quality") \
    .option("temporaryGcsBucket", TEMP_BUCKET) \
    .mode("overwrite") \
    .save()

heavy_usage_hotspots.write.format("bigquery") \
    .option("table", f"{OUTPUT_DATASET}.insight_heavy_usage_hotspots") \
    .option("temporaryGcsBucket", TEMP_BUCKET) \
    .mode("overwrite") \
    .save()

spark.stop()