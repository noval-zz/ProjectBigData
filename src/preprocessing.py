import time
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel


def clean_and_select_videos(sdf_videos: DataFrame) -> DataFrame:
    """Tahap Select (column pruning), casting tipe data, dan Filter baris valid."""
    sdf_selected = sdf_videos.select(
        F.trim(F.col("display_id")).alias("video_id"),
        F.trim(F.col("channel_id")).alias("channel_id"),
        F.coalesce(F.col("categories"), F.lit("Unknown")).alias("category"),
        F.col("title"),
        F.col("upload_date"),
        F.col("view_count").cast("long").alias("views"),
        F.coalesce(F.col("like_count"), F.lit(0.0)).cast("long").alias("likes"),
        F.coalesce(F.col("dislike_count"), F.lit(0.0)).cast("long").alias("dislikes"),
        F.coalesce(F.col("duration"), F.lit(0.0)).cast("long").alias("duration_sec"),
    )

    sdf_filtered = sdf_selected.filter(
        (F.col("video_id").isNotNull())
        & (F.col("video_id") != "")
        & (F.col("channel_id").isNotNull())
        & (F.col("channel_id") != "")
        & (F.col("views") > 0)
        & (F.col("duration_sec") > 0)
        & (F.col("likes") >= 0)
        & (F.col("dislikes") >= 0)
    )
    return sdf_filtered


def engineer_interaction_metrics(sdf_filtered: DataFrame) -> DataFrame:
    """Menambahkan fitur metrik interaksi melalui kalkulasi aritmatika PySpark."""
    return (
        sdf_filtered
        .withColumn("total_reactions", F.col("likes") + F.col("dislikes"))
        .withColumn(
            "engagement_rate_pct",
            F.round(((F.col("likes") + F.col("dislikes")) / F.col("views")) * 100, 4),
        )
        .withColumn(
            "like_ratio",
            F.when(
                F.col("total_reactions") > 0,
                F.round(F.col("likes") / F.col("total_reactions"), 4),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "views_per_second",
            F.round(F.col("views") / F.col("duration_sec"), 2),
        )
    )


def enrich_with_channel_data(sdf_videos: DataFrame, sdf_channels: DataFrame) -> DataFrame:
    """Menggabungkan tabel video dengan tabel profil channel (Operasi Join)."""
    sdf_channels_clean = (
        sdf_channels.select(
            F.trim(F.col("channel")).alias("ch_id"),
            F.coalesce(F.col("name_cc"), F.lit("Unknown Channel")).alias("channel_name"),
            F.coalesce(F.col("subscribers_cc"), F.lit(0)).cast("long").alias("subscribers"),
        )
        .filter(F.col("ch_id").isNotNull() & (F.col("ch_id") != ""))
        .dropDuplicates(["ch_id"])
    )

    sdf_joined = sdf_videos.join(
        sdf_channels_clean,
        sdf_videos.channel_id == sdf_channels_clean.ch_id,
        how="inner",
    ).drop("ch_id")

    return sdf_joined


def save_to_parquet(
    sdf_ready: DataFrame,
    output_path: str = "/content/output/youtube_etl.parquet",
    num_partitions: int = 16,
) -> tuple[DataFrame, float]:
    """Mengatur partisi, in-memory caching, dan mengekspor hasil ETL ke Apache Parquet."""
    sdf_partitioned = sdf_ready.repartition(num_partitions).persist(
        StorageLevel.MEMORY_AND_DISK
    )

    start_time = time.time()
    sdf_partitioned.write.mode("overwrite").parquet(output_path)
    elapsed_sec = time.time() - start_time

    return sdf_partitioned, elapsed_sec


def aggregate_by_category(sdf_ready: DataFrame) -> DataFrame:
    """Menjalankan GroupBy dan Aggregation untuk menghasilkan ringkasan statistik per kategori."""
    return (
        sdf_ready.groupBy("category")
        .agg(
            F.count("video_id").alias("total_videos"),
            F.sum("views").alias("total_views"),
            F.round(F.avg("engagement_rate_pct"), 3).alias("avg_engagement_pct"),
            F.round(F.avg("like_ratio"), 3).alias("avg_like_ratio"),
            F.max("likes").alias("max_likes"),
        )
        .orderBy(F.desc("total_views"))
    )
