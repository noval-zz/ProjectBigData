<<<<<<< HEAD
import os
import time
from typing import Any
import matplotlib.pyplot as plt
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.ingestion import get_video_schema
from src.preprocessing import aggregate_by_category


def get_path_size_mb(path: str) -> float:
    """Menghitung total ukuran file atau direktori (seperti folder Parquet) dalam MB."""
    if os.path.isfile(path):
        return os.path.getsize(path) / (1024**2)
=======
import gc
import os
import time
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from src.ingestion import load_raw_videos


def get_path_size_mb(path: str) -> float:
    """Menghitung ukuran fisik file tunggal (JSONL) atau direktori (Parquet) dalam MB."""
    if os.path.isfile(path):
        return os.path.getsize(path) / (1024 * 1024)
>>>>>>> 26e7fd044f9155b9ed384a266ea8be8f5aa6eacf

    total_bytes = 0
    for root, _, files in os.walk(path):
        for fname in files:
<<<<<<< HEAD
            if fname.endswith(".crc") or fname == "_SUCCESS":
                continue
            total_bytes += os.path.getsize(os.path.join(root, fname))
    return total_bytes / (1024**2)
=======
            if fname.endswith(".parquet"):
                total_bytes += os.path.getsize(os.path.join(root, fname))
    return total_bytes / (1024 * 1024)
>>>>>>> 26e7fd044f9155b9ed384a266ea8be8f5aa6eacf


def benchmark_format_comparison(
    spark: SparkSession,
<<<<<<< HEAD
    raw_jsonl_path: str,
    parquet_path: str,
) -> dict[str, Any]:
    """Benchmark 1: Membandingkan ukuran penyimpanan dan waktu agregasi JSONL mentah vs Apache Parquet."""
    raw_size_mb = get_path_size_mb(raw_jsonl_path)
    parquet_size_mb = get_path_size_mb(parquet_path)
    compression_ratio = raw_size_mb / parquet_size_mb if parquet_size_mb > 0 else 0.0
    size_reduction_pct = ((raw_size_mb - parquet_size_mb) / raw_size_mb * 100) if raw_size_mb > 0 else 0.0

    # Uji waktu baca + agregasi pada JSONL mentah
    t0 = time.time()
    sdf_raw = spark.read.schema(get_video_schema()).json(raw_jsonl_path)
    raw_rows = sdf_raw.count()
    _ = (
        sdf_raw.filter((F.col("view_count") > 0) & (F.col("duration") > 0))
        .groupBy(F.coalesce(F.col("categories"), F.lit("Unknown")).alias("category"))
        .agg(
            F.count("display_id").alias("total_videos"),
            F.sum(F.col("view_count").cast("long")).alias("total_views"),
        )
        .collect()
    )
    jsonl_time_sec = time.time() - t0

    # Uji waktu baca + agregasi pada Apache Parquet
    t1 = time.time()
    sdf_pq = spark.read.parquet(parquet_path)
    parquet_rows = sdf_pq.count()
    _ = (
        sdf_pq.groupBy("category")
        .agg(
            F.count("video_id").alias("total_videos"),
            F.sum("views").alias("total_views"),
        )
        .collect()
    )
    parquet_time_sec = time.time() - t1

    speedup = jsonl_time_sec / parquet_time_sec if parquet_time_sec > 0 else 0.0
=======
    jsonl_path: str,
    parquet_path: str,
) -> dict:
    """Membandingkan ukuran fisik dan waktu kueri agregasi antara JSONL mentah vs Apache Parquet."""
    raw_size_mb = get_path_size_mb(jsonl_path)
    parquet_size_mb = get_path_size_mb(parquet_path)

    # 1. Pengujian JSONL mentah (filter + groupBy + aggregasi dalam satu scan)
    spark.catalog.clearCache()
    t0 = time.perf_counter()
    sdf_raw = load_raw_videos(spark, jsonl_path)
    raw_agg = (
        sdf_raw.select("categories", "view_count", "like_count")
        .filter(F.col("view_count") > 0)
        .groupBy("categories")
        .agg(
            F.count("*").alias("total_videos"),
            F.sum("view_count").alias("total_views"),
            F.avg("like_count").alias("avg_likes"),
        )
        .collect()
    )
    raw_time_sec = time.perf_counter() - t0
    raw_valid_rows = sum(row["total_videos"] for row in raw_agg)

    # 2. Pengujian Apache Parquet hasil ETL
    spark.catalog.clearCache()
    t1 = time.perf_counter()
    sdf_pq = spark.read.parquet(parquet_path)
    pq_agg = (
        sdf_pq.select("category", "views", "likes")
        .filter(F.col("views") > 0)
        .groupBy("category")
        .agg(
            F.count("*").alias("total_videos"),
            F.sum("views").alias("total_views"),
            F.avg("likes").alias("avg_likes"),
        )
        .collect()
    )
    parquet_time_sec = time.perf_counter() - t1
    parquet_rows = sum(row["total_videos"] for row in pq_agg)
>>>>>>> 26e7fd044f9155b9ed384a266ea8be8f5aa6eacf

    return {
        "raw_size_mb": round(raw_size_mb, 2),
        "parquet_size_mb": round(parquet_size_mb, 2),
<<<<<<< HEAD
        "compression_ratio": round(compression_ratio, 2),
        "size_reduction_pct": round(size_reduction_pct, 2),
        "raw_rows": raw_rows,
        "parquet_rows": parquet_rows,
        "jsonl_time_sec": round(jsonl_time_sec, 2),
        "parquet_time_sec": round(parquet_time_sec, 2),
        "speedup_x": round(speedup, 2),
=======
        "compression_ratio": round(raw_size_mb / parquet_size_mb, 2) if parquet_size_mb > 0 else 0.0,
        "raw_time_sec": round(raw_time_sec, 2),
        "parquet_time_sec": round(parquet_time_sec, 2),
        "speedup": round(raw_time_sec / parquet_time_sec, 2) if parquet_time_sec > 0 else 0.0,
        "raw_valid_rows": int(raw_valid_rows),
        "parquet_rows": int(parquet_rows),
>>>>>>> 26e7fd044f9155b9ed384a266ea8be8f5aa6eacf
    }


def benchmark_partitioning(
    spark: SparkSession,
    parquet_path: str,
<<<<<<< HEAD
    partition_counts: list[int] | None = None,
) -> list[dict[str, Any]]:
    """Benchmark 2: Menguji waktu agregasi pada variasi jumlah partisi (AQE dimatikan sementara)."""
    if partition_counts is None:
        partition_counts = [1, 4, 8, 16, 32]

    prev_aqe = spark.conf.get("spark.sql.adaptive.enabled", "true")
    prev_shuffle = spark.conf.get("spark.sql.shuffle.partitions", "16")
    results: list[dict[str, Any]] = []

    try:
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        sdf_pq = spark.read.parquet(parquet_path)

        for num_parts in partition_counts:
            spark.conf.set("spark.sql.shuffle.partitions", str(num_parts))
            t0 = time.time()
            _ = (
                sdf_pq.repartition(num_parts)
=======
    partition_counts: tuple[int, ...] = (1, 4, 8, 16, 32),
) -> list[dict]:
    """Menguji pengaruh jumlah partisi terhadap waktu eksekusi agregasi terdistribusi."""
    prev_aqe = spark.conf.get("spark.sql.adaptive.enabled")
    prev_shuffle = spark.conf.get("spark.sql.shuffle.partitions")
    results = []

    try:
        # Matikan AQE sementara agar jumlah partisi tidak diubah otomatis oleh Spark
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        for n_part in partition_counts:
            spark.catalog.clearCache()
            spark.conf.set("spark.sql.shuffle.partitions", str(n_part))

            t0 = time.perf_counter()
            (
                spark.read.parquet(parquet_path)
                .repartition(n_part)
>>>>>>> 26e7fd044f9155b9ed384a266ea8be8f5aa6eacf
                .groupBy("category")
                .agg(
                    F.count("video_id").alias("total_videos"),
                    F.sum("views").alias("total_views"),
<<<<<<< HEAD
                    F.avg("engagement_rate_pct").alias("avg_engagement_pct"),
                )
                .collect()
            )
            elapsed = time.time() - t0
            results.append({"partitions": num_parts, "time_sec": round(elapsed, 3)})
=======
                    F.avg("engagement_rate_pct").alias("avg_engagement"),
                )
                .collect()
            )
            elapsed = time.perf_counter() - t0
            results.append({"partitions": int(n_part), "time_sec": round(elapsed, 2)})
            print(f"Partisi = {n_part:2d} -> Waktu eksekusi: {elapsed:.2f} detik", flush=True)
>>>>>>> 26e7fd044f9155b9ed384a266ea8be8f5aa6eacf
    finally:
        spark.conf.set("spark.sql.adaptive.enabled", prev_aqe)
        spark.conf.set("spark.sql.shuffle.partitions", prev_shuffle)

    return results


<<<<<<< HEAD
def benchmark_pandas_vs_pyspark(
    spark: SparkSession,
    parquet_path: str,
    sample_sizes: list[int] | None = None,
    sample_dir: str = "/content/output/benchmark_samples",
) -> list[dict[str, Any]]:
    """Benchmark 3: Membandingkan waktu Pandas vs PySpark pada sampel kecil (50rb-200rb baris)."""
    import pandas as pd

    if sample_sizes is None:
        sample_sizes = [50_000, 100_000, 200_000]

    os.makedirs(sample_dir, exist_ok=True)
    sdf_base = spark.read.parquet(parquet_path).select(
        "video_id", "category", "views", "likes", "dislikes", "engagement_rate_pct"
    )
    results: list[dict[str, Any]] = []

    for n_rows in sample_sizes:
        sample_path = os.path.join(sample_dir, f"sample_{n_rows}.jsonl")
        if not os.path.exists(sample_path):
            # Mengambil sampel kecil secara terukur sebelum menguji pembacaan Pandas vs PySpark
            pdf_seed = sdf_base.limit(n_rows).toPandas()
            pdf_seed.to_json(sample_path, orient="records", lines=True)
            del pdf_seed

        # Pengujian Pandas (Single-node & Eager)
        t_pd = time.time()
        pdf = pd.read_json(sample_path, lines=True)
        _ = pdf.groupby("category", as_index=False).agg(
            total_videos=("video_id", "count"),
            total_views=("views", "sum"),
            avg_engagement_pct=("engagement_rate_pct", "mean"),
        )
        pandas_sec = time.time() - t_pd
        del pdf

        # Pengujian PySpark (Distributed & Lazy)
        t_sp = time.time()
        sdf_sample = spark.read.json(sample_path)
        _ = (
            sdf_sample.groupBy("category")
            .agg(
                F.count("video_id").alias("total_videos"),
                F.sum("views").alias("total_views"),
                F.avg("engagement_rate_pct").alias("avg_engagement_pct"),
            )
            .collect()
        )
        pyspark_sec = time.time() - t_sp

        results.append({
            "rows": n_rows,
            "pandas_sec": round(pandas_sec, 3),
            "pyspark_sec": round(pyspark_sec, 3),
        })
=======
def create_jsonl_sample(source_jsonl: str, sample_path: str, max_rows: int) -> float:
    """Membuat file sampel JSONL kecil untuk pengujian aman Pandas vs PySpark."""
    os.makedirs(os.path.dirname(sample_path), exist_ok=True)
    written_bytes = 0
    with open(source_jsonl, "rb") as src, open(sample_path, "wb") as dst:
        for idx, line in enumerate(src):
            if idx >= max_rows:
                break
            dst.write(line)
            written_bytes += len(line)
    return written_bytes / (1024 * 1024)


def benchmark_pandas_vs_pyspark_samples(
    spark: SparkSession,
    source_jsonl: str,
    sample_sizes: tuple[int, ...] = (50_000, 100_000, 200_000),
    temp_dir: str = "/content/output/tmp_samples",
) -> list[dict]:
    """Membandingkan Pandas vs PySpark KHUSUS pada sampel kecil (tidak pada file >5 GB)."""
    import pandas as pd  # Dibatasi khusus di dalam fungsi benchmark sampel kecil

    results = []
    for n_rows in sample_sizes:
        sample_path = os.path.join(temp_dir, f"sample_{n_rows}.jsonl")
        try:
            sample_mb = create_jsonl_sample(source_jsonl, sample_path, n_rows)

            # 1. Pengujian Pandas (aman hanya karena memakai sampel kecil)
            spark.catalog.clearCache()
            gc.collect()
            t0 = time.perf_counter()
            pdf = pd.read_json(sample_path, lines=True)
            pdf["view_count"] = pd.to_numeric(pdf["view_count"], errors="coerce").fillna(0.0)
            pdf["like_count"] = pd.to_numeric(pdf["like_count"], errors="coerce").fillna(0.0)
            pdf["categories"] = pdf["categories"].fillna("Unknown").astype(str)
            _ = (
                pdf.loc[pdf["view_count"] > 0, ["categories", "view_count", "like_count"]]
                .groupby("categories", as_index=False)
                .agg(
                    total_videos=("view_count", "count"),
                    total_views=("view_count", "sum"),
                    avg_likes=("like_count", "mean"),
                )
            )
            pandas_time = time.perf_counter() - t0
            del pdf
            gc.collect()

            # 2. Pengujian PySpark pada file sampel yang persis sama
            spark.catalog.clearCache()
            t1 = time.perf_counter()
            sdf_s = load_raw_videos(spark, sample_path)
            _ = (
                sdf_s.select("categories", "view_count", "like_count")
                .filter(F.col("view_count") > 0)
                .withColumn("categories", F.coalesce(F.col("categories"), F.lit("Unknown")))
                .groupBy("categories")
                .agg(
                    F.count("*").alias("total_videos"),
                    F.sum("view_count").alias("total_views"),
                    F.avg("like_count").alias("avg_likes"),
                )
                .collect()
            )
            pyspark_time = time.perf_counter() - t1

            results.append({
                "sample_rows": int(n_rows),
                "sample_mb": round(sample_mb, 2),
                "pandas_time_sec": round(pandas_time, 2),
                "pyspark_time_sec": round(pyspark_time, 2),
            })
            print(
                f"Sampel {n_rows:,} baris ({sample_mb:.1f} MB) -> "
                f"Pandas: {pandas_time:.2f} dtk | PySpark: {pyspark_time:.2f} dtk",
                flush=True,
            )
        finally:
            if os.path.exists(sample_path):
                os.remove(sample_path)
>>>>>>> 26e7fd044f9155b9ed384a266ea8be8f5aa6eacf

    return results


<<<<<<< HEAD
def plot_format_comparison(fmt_result: dict[str, Any], out_path: str = "assets/benchmark_format_comparison.png") -> str:
    """Membuat grafik perbandingan ukuran (MB) dan waktu agregasi JSONL vs Parquet."""
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.5))

    formats = ["Raw JSONL", "Apache Parquet"]
    sizes = [fmt_result["raw_size_mb"], fmt_result["parquet_size_mb"]]
    times = [fmt_result["jsonl_time_sec"], fmt_result["parquet_time_sec"]]
    colors = ["#ef4444", "#10b981"]

    bars1 = axes[0].bar(formats, sizes, color=colors, width=0.5)
    axes[0].set_title("Perbandingan Ukuran Penyimpanan (MB)")
    axes[0].set_ylabel("Ukuran (MB)")
    axes[0].bar_label(bars1, fmt="%.1f MB", padding=3)

    bars2 = axes[1].bar(formats, times, color=colors, width=0.5)
    axes[1].set_title("Waktu Baca & Agregasi (Detik)")
    axes[1].set_ylabel("Waktu Eksekusi (Detik)")
    axes[1].bar_label(bars2, fmt="%.2f s", padding=3)

    fig.suptitle("Benchmark 1: Raw JSONL (>5 GB) vs Apache Parquet", fontweight="bold")
    plt.tight_layout()
    plt.savefig(out_path, dpi=150)
    plt.close(fig)
    return out_path


def plot_partitioning_benchmark(
    part_results: list[dict[str, Any]],
    out_path: str = "assets/benchmark_partitioning.png",
) -> str:
    """Membuat grafik garis pengaruh jumlah partisi terhadap waktu eksekusi PySpark."""
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    parts = [str(r["partitions"]) for r in part_results]
    times = [r["time_sec"] for r in part_results]

    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.plot(parts, times, marker="o", linewidth=2.2, color="#0284c7")
    for x, y in zip(parts, times):
        ax.annotate(f"{y:.2f}s", (x, y), textcoords="offset points", xytext=(0, 8), ha="center")

    ax.set_title("Benchmark 2: Pengaruh Jumlah Partisi terhadap Waktu Agregasi (AQE Off)", fontweight="bold")
    ax.set_xlabel("Jumlah Partisi")
    ax.set_ylabel("Waktu Eksekusi (Detik)")
    ax.grid(True, linestyle="--", alpha=0.4)
    plt.tight_layout()
    plt.savefig(out_path, dpi=150)
    plt.close(fig)
    return out_path


def plot_pandas_vs_pyspark(
    sample_results: list[dict[str, Any]],
    out_path: str = "assets/benchmark_pandas_vs_pyspark.png",
) -> str:
    """Membuat grafik perbandingan waktu Pandas vs PySpark pada sampel kecil."""
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    labels = [f"{r['rows']:,}" for r in sample_results]
    pd_times = [r["pandas_sec"] for r in sample_results]
    sp_times = [r["pyspark_sec"] for r in sample_results]

    x = range(len(labels))
    width = 0.35

    fig, ax = plt.subplots(figsize=(8.5, 4.5))
    b1 = ax.bar([i - width / 2 for i in x], pd_times, width, label="Pandas (Single-Node)", color="#f59e0b")
    b2 = ax.bar([i + width / 2 for i in x], sp_times, width, label="PySpark (Distributed)", color="#3b82f6")

    ax.bar_label(b1, fmt="%.2fs", padding=3)
    ax.bar_label(b2, fmt="%.2fs", padding=3)
    ax.set_xticks(list(x))
    ax.set_xticklabels(labels)
    ax.set_xlabel("Jumlah Baris Sampel")
    ax.set_ylabel("Waktu Eksekusi (Detik)")
    ax.set_title("Benchmark 3: Pandas vs PySpark pada Sampel Kecil (50rb–200rb Baris)", fontweight="bold")
    ax.legend()
    plt.tight_layout()
    plt.savefig(out_path, dpi=150)
    plt.close(fig)
    return out_path


def plot_top_categories(
    sdf_parquet: DataFrame,
    out_path: str = "assets/top_categories_views.png",
    top_n: int = 10,
) -> DataFrame:
    """Membuat grafik Top N kategori video YouTube berdasarkan total views."""
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    sdf_agg = aggregate_by_category(sdf_parquet)
    pdf_top = sdf_agg.limit(top_n).toPandas()

    pdf_plot = pdf_top.iloc[::-1]
    fig, ax = plt.subplots(figsize=(9.5, 5.2))
    bars = ax.barh(pdf_plot["category"], pdf_plot["total_views"] / 1e9, color="#0ea5e9")
    ax.bar_label(bars, fmt="%.2f B", padding=4)
    ax.set_xlabel("Total Penayangan (Miliar Views)")
    ax.set_title(f"Top {top_n} Kategori Video YouTube Berdasarkan Total Views", fontweight="bold")
    plt.tight_layout()
    plt.savefig(out_path, dpi=150)
    plt.close(fig)
    return sdf_agg


def save_benchmark_summary(
    fmt_result: dict[str, Any],
    part_results: list[dict[str, Any]],
    sample_results: list[dict[str, Any]],
    sdf_agg: DataFrame,
    out_path: str = "assets/benchmark_summary.md",
) -> str:
    """Menyimpan seluruh hasil benchmark dan insight ke file Markdown (.md)."""
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    top_rows = sdf_agg.limit(10).collect()

    lines = [
        "# Ringkasan Hasil Benchmark & Insight Pipeline PySpark",
        "",
        "## 1. Benchmark Format Penyimpanan: Raw JSONL vs Apache Parquet",
        "| Metrik | Raw JSONL | Apache Parquet | Keterangan |",
        "| :--- | ---: | ---: | :--- |",
        f"| Ukuran Penyimpanan (MB) | {fmt_result['raw_size_mb']:,.2f} | {fmt_result['parquet_size_mb']:,.2f} | Hemat **{fmt_result['size_reduction_pct']}%** ({fmt_result['compression_ratio']}x kompresi) |",
        f"| Jumlah Baris | {fmt_result['raw_rows']:,} | {fmt_result['parquet_rows']:,} | Pasca-filter valid & inner join channel |",
        f"| Waktu Baca & Agregasi (detik) | {fmt_result['jsonl_time_sec']:.2f} | {fmt_result['parquet_time_sec']:.2f} | Parquet **{fmt_result['speedup_x']}x lebih cepat** |",
        "",
        "> **Catatan Analisa:** Selain kompresi kolumnar & *column pruning* Apache Parquet, selisih waktu eksekusi juga dipengaruhi oleh penyusutan jumlah baris pasca-*filtering* dan *inner join* pada tahap ETL.",
        "",
        "## 2. Benchmark Variasi Jumlah Partisi (AQE Nonaktif)",
        "| Jumlah Partisi | Waktu Agregasi (detik) |",
        "| ---: | ---: |",
    ]
    for r in part_results:
        lines.append(f"| {r['partitions']} | {r['time_sec']:.3f} |")

    lines.extend([
        "",
        "## 3. Benchmark Sampel Kecil: Pandas vs PySpark",
        "| Jumlah Baris Sampel | Pandas (detik) | PySpark (detik) |",
        "| ---: | ---: | ---: |",
    ])
    for r in sample_results:
        lines.append(f"| {r['rows']:,} | {r['pandas_sec']:.3f} | {r['pyspark_sec']:.3f} |")

    lines.extend([
        "",
        "> **Catatan Analisa:** Pada sampel kecil (50rb–200rb baris), Pandas wajar lebih cepat karena PySpark menanggung *startup overhead* JVM dan penjadwalan task. Namun Pandas akan *crash* (*Out of Memory*) jika dipaksa membaca file mentah > 5.000 MB di RAM Colab (~12,7 GB).",
        "",
        "## 4. Top 10 Kategori Video YouTube (Hasil Agregasi PySpark)",
        "| Kategori | Total Video | Total Views | Avg Engagement (%) | Avg Like Ratio | Max Likes |",
        "| :--- | ---: | ---: | ---: | ---: | ---: |",
    ])
    for row in top_rows:
        lines.append(
            f"| {row['category']} | {row['total_videos']:,} | {row['total_views']:,} | "
            f"{row['avg_engagement_pct']:.3f}% | {row['avg_like_ratio']:.3f} | {row['max_likes']:,} |"
        )

    with open(out_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")

    return out_path
=======
def get_top_categories_data(
    spark: SparkSession,
    parquet_path: str,
    top_n: int = 10,
) -> list[dict]:
    """Mengambil hasil agregasi kecil (Top N kategori) tanpa konversi dataset mentah ke Pandas."""
    rows = (
        spark.read.parquet(parquet_path)
        .groupBy("category")
        .agg(
            F.count("video_id").alias("total_videos"),
            F.sum("views").alias("total_views"),
            F.round(F.avg("engagement_rate_pct"), 3).alias("avg_engagement_pct"),
        )
        .orderBy(F.desc("total_views"))
        .limit(top_n)
        .collect()
    )
    return [
        {
            "category": str(r["category"]),
            "total_videos": int(r["total_videos"]),
            "total_views": int(r["total_views"]),
            "avg_engagement_pct": float(r["avg_engagement_pct"]),
        }
        for r in rows
    ]


def save_benchmark_plots(
    format_res: dict,
    part_res: list[dict],
    engine_res: list[dict],
    top_cat_res: list[dict],
    assets_dir: str = "/content/ProjectBigData/assets",
) -> list[str]:
    """Membuat dan menyimpan 4 grafik hasil benchmark & insight dalam format PNG."""
    os.makedirs(assets_dir, exist_ok=True)
    saved_paths = []

    # 1. Grafik Perbandingan JSONL Mentah vs Apache Parquet
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.6))
    labels = ["JSONL Mentah", "Apache Parquet\n(Hasil ETL)"]
    colors = ["#E07A5F", "#2A9D8F"]

    bars_size = axes[0].bar(labels, [format_res["raw_size_mb"], format_res["parquet_size_mb"]], color=colors, width=0.55)
    axes[0].set_title(f"Ukuran Penyimpanan\n({format_res['compression_ratio']}x lebih ringkas)", fontweight="bold")
    axes[0].set_ylabel("Ukuran (MB)")
    axes[0].bar_label(bars_size, fmt="%.1f MB", padding=4)
    axes[0].set_ylim(0, max(format_res["raw_size_mb"], format_res["parquet_size_mb"]) * 1.18)
    axes[0].grid(axis="y", linestyle="--", alpha=0.4)

    bars_time = axes[1].bar(labels, [format_res["raw_time_sec"], format_res["parquet_time_sec"]], color=colors, width=0.55)
    axes[1].set_title(f"Waktu Kueri Agregasi\n({format_res['speedup']}x lebih cepat)", fontweight="bold")
    axes[1].set_ylabel("Waktu Eksekusi (detik)")
    axes[1].bar_label(bars_time, fmt="%.2f dtk", padding=4)
    axes[1].set_ylim(0, max(format_res["raw_time_sec"], format_res["parquet_time_sec"]) * 1.18)
    axes[1].grid(axis="y", linestyle="--", alpha=0.4)

    fig.suptitle("Benchmark 1: Format Mentah JSONL vs Kolumnar Apache Parquet", fontsize=13, fontweight="bold")
    plt.tight_layout()
    p1 = os.path.join(assets_dir, "benchmark_format_comparison.png")
    fig.savefig(p1, dpi=150, bbox_inches="tight")
    plt.close(fig)
    saved_paths.append(p1)

    # 2. Grafik Pengaruh Jumlah Partisi
    p_labels = [str(item["partitions"]) for item in part_res]
    p_times = [item["time_sec"] for item in part_res]
    best_idx = p_times.index(min(p_times))
    bar_colors = ["#2A9D8F" if i == best_idx else "#457B9D" for i in range(len(p_times))]

    fig, ax = plt.subplots(figsize=(8.2, 4.6))
    bars_p = ax.bar(p_labels, p_times, color=bar_colors, width=0.55)
    ax.plot(p_labels, p_times, color="#1D3557", marker="o", linewidth=1.8)
    ax.bar_label(bars_p, fmt="%.2f dtk", padding=6)
    ax.set_title(
        f"Benchmark 2: Pengaruh Jumlah Partisi (Optimal: {p_labels[best_idx]} Partisi)",
        fontsize=12,
        fontweight="bold",
    )
    ax.set_xlabel("Jumlah Partisi (repartition & shuffle.partitions)")
    ax.set_ylabel("Waktu Eksekusi Agregasi (detik)")
    ax.set_ylim(0, max(p_times) * 1.2)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    plt.tight_layout()
    p2 = os.path.join(assets_dir, "benchmark_partitioning.png")
    fig.savefig(p2, dpi=150, bbox_inches="tight")
    plt.close(fig)
    saved_paths.append(p2)

    # 3. Grafik Pandas vs PySpark pada Sampel Kecil
    s_labels = [f"{item['sample_rows'] // 1000}rb baris\n({item['sample_mb']:.0f} MB)" for item in engine_res]
    pd_times = [item["pandas_time_sec"] for item in engine_res]
    sp_times = [item["pyspark_time_sec"] for item in engine_res]
    x = list(range(len(s_labels)))
    width = 0.36

    fig, ax = plt.subplots(figsize=(8.8, 4.8))
    b_pd = ax.bar([i - width / 2 for i in x], pd_times, width=width, label="Pandas (Single-Node)", color="#E76F51")
    b_sp = ax.bar([i + width / 2 for i in x], sp_times, width=width, label="PySpark (Distributed)", color="#264653")
    ax.bar_label(b_pd, fmt="%.2f", padding=3, fontsize=9)
    ax.bar_label(b_sp, fmt="%.2f", padding=3, fontsize=9)
    ax.set_xticks(x)
    ax.set_xticklabels(s_labels)
    ax.set_ylabel("Waktu Eksekusi (detik)")
    ax.set_title(
        "Benchmark 3: Pandas vs PySpark pada Sampel Kecil\n(Dataset penuh >5 GB wajib PySpark agar tidak RAM Crash)",
        fontsize=11.5,
        fontweight="bold",
    )
    ax.set_ylim(0, max(max(pd_times), max(sp_times)) * 1.25)
    ax.legend()
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    plt.tight_layout()
    p3 = os.path.join(assets_dir, "benchmark_pandas_vs_pyspark.png")
    fig.savefig(p3, dpi=150, bbox_inches="tight")
    plt.close(fig)
    saved_paths.append(p3)

    # 4. Grafik Top 10 Kategori Video Berdasarkan Total Views
    cats = [item["category"] for item in top_cat_res][::-1]
    raw_views = [item["total_views"] for item in top_cat_res][::-1]
    max_v = max(raw_views) if raw_views else 1
    if max_v >= 1e9:
        scale, unit = 1e9, "Miliar"
    else:
        scale, unit = 1e6, "Juta"
    scaled_views = [v / scale for v in raw_views]

    fig, ax = plt.subplots(figsize=(9.2, 5.2))
    bars_c = ax.barh(cats, scaled_views, color="#457B9D", height=0.65)
    ax.bar_label(bars_c, fmt=f"%.1f {unit}", padding=4, fontsize=9)
    ax.set_xlabel(f"Total Views ({unit})")
    ax.set_title("Top 10 Kategori Video YouTube Berdasarkan Total Views (Hasil ETL)", fontsize=12, fontweight="bold")
    ax.set_xlim(0, max(scaled_views) * 1.22)
    ax.grid(axis="x", linestyle="--", alpha=0.4)
    plt.tight_layout()
    p4 = os.path.join(assets_dir, "top_categories_views.png")
    fig.savefig(p4, dpi=150, bbox_inches="tight")
    plt.close(fig)
    saved_paths.append(p4)

    return saved_paths


def save_benchmark_summary_md(
    format_res: dict,
    part_res: list[dict],
    engine_res: list[dict],
    output_path: str = "/content/ProjectBigData/assets/benchmark_summary.md",
) -> str:
    """Menyimpan angka hasil benchmark dalam tabel Markdown (aman dari blokir .gitignore *.json)."""
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    best_part = min(part_res, key=lambda x: x["time_sec"])

    lines = [
        "# Ringkasan Angka Hasil Benchmarking",
        "",
        "## 1. JSONL Mentah vs Apache Parquet (Hasil ETL)",
        "| Metrik | JSONL Mentah | Apache Parquet | Perbandingan |",
        "| :--- | ---: | ---: | :--- |",
        f"| Ukuran Penyimpanan | {format_res['raw_size_mb']:.2f} MB | {format_res['parquet_size_mb']:.2f} MB | **{format_res['compression_ratio']}x lebih ringkas** |",
        f"| Waktu Kueri Agregasi | {format_res['raw_time_sec']:.2f} detik | {format_res['parquet_time_sec']:.2f} detik | **{format_res['speedup']}x lebih cepat** |",
        f"| Jumlah Baris Valid | {format_res['raw_valid_rows']:,} | {format_res['parquet_rows']:,} | Hasil Parquet telah melalui filter & inner join channel |",
        "",
        "## 2. Optimalisasi Jumlah Partisi (PySpark)",
        "| Jumlah Partisi | Waktu Eksekusi Agregasi (detik) |",
        "| :---: | ---: |",
    ]
    for item in part_res:
        mark = " **(Optimal)**" if item["partitions"] == best_part["partitions"] else ""
        lines.append(f"| {item['partitions']} | {item['time_sec']:.2f}{mark} |")

    lines.extend([
        "",
        "## 3. Pandas vs PySpark pada Sampel Kecil",
        "| Jumlah Baris Sampel | Ukuran File | Pandas (detik) | PySpark (detik) |",
        "| ---: | ---: | ---: | ---: |",
    ])
    for item in engine_res:
        lines.append(
            f"| {item['sample_rows']:,} | {item['sample_mb']:.2f} MB | "
            f"{item['pandas_time_sec']:.2f} | {item['pyspark_time_sec']:.2f} |"
        )

    with open(output_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")

    return output_path
>>>>>>> 26e7fd044f9155b9ed384a266ea8be8f5aa6eacf
