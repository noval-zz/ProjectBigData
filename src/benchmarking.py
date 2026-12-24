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

    total_bytes = 0
    for root, _, files in os.walk(path):
        for fname in files:
            if fname.endswith(".crc") or fname == "_SUCCESS":
                continue
            total_bytes += os.path.getsize(os.path.join(root, fname))
    return total_bytes / (1024**2)


def benchmark_format_comparison(
    spark: SparkSession,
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

    return {
        "raw_size_mb": round(raw_size_mb, 2),
        "parquet_size_mb": round(parquet_size_mb, 2),
        "compression_ratio": round(compression_ratio, 2),
        "size_reduction_pct": round(size_reduction_pct, 2),
        "raw_rows": raw_rows,
        "parquet_rows": parquet_rows,
        "jsonl_time_sec": round(jsonl_time_sec, 2),
        "parquet_time_sec": round(parquet_time_sec, 2),
        "speedup_x": round(speedup, 2),
    }


def benchmark_partitioning(
    spark: SparkSession,
    parquet_path: str,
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
                .groupBy("category")
                .agg(
                    F.count("video_id").alias("total_videos"),
                    F.sum("views").alias("total_views"),
                    F.avg("engagement_rate_pct").alias("avg_engagement_pct"),
                )
                .collect()
            )
            elapsed = time.time() - t0
            results.append({"partitions": num_parts, "time_sec": round(elapsed, 3)})
    finally:
        spark.conf.set("spark.sql.adaptive.enabled", prev_aqe)
        spark.conf.set("spark.sql.shuffle.partitions", prev_shuffle)

    return results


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

    return results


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
