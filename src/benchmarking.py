import gc
import os
import time
from typing import Any
import matplotlib.pyplot as plt
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.ingestion import load_raw_videos
from src.preprocessing import aggregate_by_category


def _ensure_parent_dir(path: str) -> None:
    """Membuat direktori induk jika path memiliki folder."""
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)


def get_path_size_mb(path: str) -> float:
    """Menghitung total ukuran file tunggal (JSONL) atau direktori (Parquet) dalam MB."""
    if os.path.isfile(path):
        return os.path.getsize(path) / (1024 * 1024)

    total_bytes = 0
    for root, _, files in os.walk(path):
        for fname in files:
            if fname.endswith(".crc") or fname == "_SUCCESS":
                continue
            total_bytes += os.path.getsize(os.path.join(root, fname))
    return total_bytes / (1024 * 1024)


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

    # 1. Uji waktu baca + agregasi pada JSONL mentah (satu scan dengan StructType eksplisit)
    spark.catalog.clearCache()
    t0 = time.perf_counter()
    sdf_raw = load_raw_videos(spark, raw_jsonl_path)
    raw_agg = (
        sdf_raw.select("categories", "view_count", "like_count", "duration")
        .filter((F.col("view_count") > 0) & (F.col("duration") > 0))
        .groupBy(F.coalesce(F.col("categories"), F.lit("Unknown")).alias("category"))
        .agg(
            F.count("*").alias("total_videos"),
            F.sum(F.col("view_count").cast("long")).alias("total_views"),
            F.avg("like_count").alias("avg_likes"),
        )
        .collect()
    )
    jsonl_time_sec = time.perf_counter() - t0
    raw_rows = sum(int(row["total_videos"]) for row in raw_agg)

    # 2. Uji waktu baca + agregasi pada Apache Parquet hasil ETL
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
    parquet_rows = sum(int(row["total_videos"]) for row in pq_agg)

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
    partition_counts: list[int] | tuple[int, ...] | None = None,
) -> list[dict[str, Any]]:
    """Benchmark 2: Menguji waktu agregasi pada variasi jumlah partisi (AQE dimatikan sementara)."""
    if partition_counts is None:
        partition_counts = [1, 4, 8, 16, 32]

    prev_aqe = spark.conf.get("spark.sql.adaptive.enabled", "true")
    prev_shuffle = spark.conf.get("spark.sql.shuffle.partitions", "16")
    results: list[dict[str, Any]] = []

    try:
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        for num_parts in partition_counts:
            spark.catalog.clearCache()
            spark.conf.set("spark.sql.shuffle.partitions", str(num_parts))
            t0 = time.perf_counter()
            (
                spark.read.parquet(parquet_path)
                .repartition(num_parts)
                .groupBy("category")
                .agg(
                    F.count("video_id").alias("total_videos"),
                    F.sum("views").alias("total_views"),
                    F.avg("engagement_rate_pct").alias("avg_engagement_pct"),
                )
                .collect()
            )
            elapsed = time.perf_counter() - t0
            results.append({"partitions": int(num_parts), "time_sec": round(elapsed, 2)})
            print(f"Partisi = {num_parts:2d} -> Waktu eksekusi: {elapsed:.2f} detik", flush=True)
    finally:
        if prev_aqe is not None:
            spark.conf.set("spark.sql.adaptive.enabled", prev_aqe)
        if prev_shuffle is not None:
            spark.conf.set("spark.sql.shuffle.partitions", prev_shuffle)

    return results


def _write_sample_jsonl_from_source(
    spark: SparkSession,
    source_path: str,
    sample_path: str,
    n_rows: int,
) -> float:
    """Menulis file sampel JSONL kecil secara hemat RAM dari file mentah atau Parquet."""
    _ensure_parent_dir(sample_path)
    if os.path.isfile(source_path):
        written_bytes = 0
        with open(source_path, "rb") as src, open(sample_path, "wb") as dst:
            for idx, line in enumerate(src):
                if idx >= n_rows:
                    break
                dst.write(line)
                written_bytes += len(line)
        return written_bytes / (1024 * 1024)

    # Jika sumber berupa folder Parquet, ambil sampel kecil tanpa menumpuk cache
    sdf_sample = (
        spark.read.parquet(source_path)
        .select("video_id", "category", "views", "likes", "dislikes", "engagement_rate_pct")
        .limit(n_rows)
    )
    with open(sample_path, "w", encoding="utf-8") as dst:
        for json_line in sdf_sample.toJSON().toLocalIterator():
            dst.write(json_line + "\n")
    return os.path.getsize(sample_path) / (1024 * 1024)


def benchmark_pandas_vs_pyspark(
    spark: SparkSession,
    parquet_path: str,
    sample_sizes: list[int] | tuple[int, ...] | None = None,
    sample_dir: str = "/content/output/benchmark_samples",
) -> list[dict[str, Any]]:
    """Benchmark 3: Membandingkan waktu Pandas vs PySpark pada sampel kecil (50rb-200rb baris)."""
    import pandas as pd  # Dibatasi khusus di dalam fungsi benchmark sampel kecil

    if sample_sizes is None:
        sample_sizes = [50_000, 100_000, 200_000]

    os.makedirs(sample_dir, exist_ok=True)
    results: list[dict[str, Any]] = []

    for n_rows in sample_sizes:
        sample_path = os.path.join(sample_dir, f"sample_{n_rows}.jsonl")
        try:
            if not os.path.exists(sample_path):
                sample_mb = _write_sample_jsonl_from_source(spark, parquet_path, sample_path, n_rows)
            else:
                sample_mb = os.path.getsize(sample_path) / (1024 * 1024)

            # 1. Pengujian Pandas (Single-node & Eager)
            spark.catalog.clearCache()
            gc.collect()
            t_pd = time.perf_counter()
            pdf = pd.read_json(sample_path, lines=True)
            cat_col = "category" if "category" in pdf.columns else "categories"
            id_col = "video_id" if "video_id" in pdf.columns else "display_id"
            views_col = "views" if "views" in pdf.columns else "view_count"
            metric_col = "engagement_rate_pct" if "engagement_rate_pct" in pdf.columns else "like_count"
            pdf[cat_col] = pdf[cat_col].fillna("Unknown").astype(str)
            pdf[views_col] = pd.to_numeric(pdf[views_col], errors="coerce").fillna(0)
            pdf[metric_col] = pd.to_numeric(pdf[metric_col], errors="coerce").fillna(0)
            _ = pdf.groupby(cat_col, as_index=False).agg(
                total_videos=(id_col, "count"),
                total_views=(views_col, "sum"),
                avg_metric=(metric_col, "mean"),
            )
            pandas_sec = time.perf_counter() - t_pd
            del pdf
            gc.collect()

            # 2. Pengujian PySpark (Distributed & Lazy)
            spark.catalog.clearCache()
            t_sp = time.perf_counter()
            sdf_sample = spark.read.json(sample_path)
            cols = set(sdf_sample.columns)
            s_cat = "category" if "category" in cols else "categories"
            s_id = "video_id" if "video_id" in cols else "display_id"
            s_views = "views" if "views" in cols else "view_count"
            s_metric = "engagement_rate_pct" if "engagement_rate_pct" in cols else "like_count"
            _ = (
                sdf_sample.groupBy(F.coalesce(F.col(s_cat), F.lit("Unknown")).alias("cat"))
                .agg(
                    F.count(s_id).alias("total_videos"),
                    F.sum(F.col(s_views).cast("long")).alias("total_views"),
                    F.avg(F.col(s_metric).cast("double")).alias("avg_metric"),
                )
                .collect()
            )
            pyspark_sec = time.perf_counter() - t_sp

            results.append({
                "rows": int(n_rows),
                "sample_mb": round(sample_mb, 2),
                "pandas_sec": round(pandas_sec, 2),
                "pyspark_sec": round(pyspark_sec, 2),
            })
            print(
                f"Sampel {n_rows:,} baris ({sample_mb:.1f} MB) -> "
                f"Pandas: {pandas_sec:.2f} dtk | PySpark: {pyspark_sec:.2f} dtk",
                flush=True,
            )
        finally:
            if os.path.exists(sample_path):
                os.remove(sample_path)

    return results


def plot_format_comparison(
    fmt_result: dict[str, Any],
    out_path: str = "assets/benchmark_format_comparison.png",
) -> str:
    """Membuat grafik perbandingan ukuran (MB) dan waktu agregasi JSONL vs Parquet."""
    _ensure_parent_dir(out_path)
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.6))

    formats = ["JSONL Mentah", "Apache Parquet\n(Hasil ETL)"]
    sizes = [fmt_result["raw_size_mb"], fmt_result["parquet_size_mb"]]
    times = [fmt_result["jsonl_time_sec"], fmt_result["parquet_time_sec"]]
    colors = ["#E07A5F", "#2A9D8F"]

    bars1 = axes[0].bar(formats, sizes, color=colors, width=0.55)
    axes[0].set_title(
        f"Ukuran Penyimpanan\n({fmt_result['compression_ratio']}x lebih ringkas)",
        fontweight="bold",
    )
    axes[0].set_ylabel("Ukuran (MB)")
    axes[0].bar_label(bars1, fmt="%.1f MB", padding=4)
    axes[0].set_ylim(0, max(sizes) * 1.18 if max(sizes) > 0 else 1)
    axes[0].grid(axis="y", linestyle="--", alpha=0.4)

    bars2 = axes[1].bar(formats, times, color=colors, width=0.55)
    axes[1].set_title(
        f"Waktu Kueri Agregasi\n({fmt_result['speedup_x']}x lebih cepat)",
        fontweight="bold",
    )
    axes[1].set_ylabel("Waktu Eksekusi (detik)")
    axes[1].bar_label(bars2, fmt="%.2f dtk", padding=4)
    axes[1].set_ylim(0, max(times) * 1.18 if max(times) > 0 else 1)
    axes[1].grid(axis="y", linestyle="--", alpha=0.4)

    fig.suptitle("Benchmark 1: Raw JSONL (>5 GB) vs Apache Parquet", fontsize=13, fontweight="bold")
    plt.tight_layout()
    plt.savefig(out_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return out_path


def plot_partitioning_benchmark(
    part_results: list[dict[str, Any]],
    out_path: str = "assets/benchmark_partitioning.png",
) -> str:
    """Membuat grafik pengaruh jumlah partisi terhadap waktu eksekusi PySpark."""
    _ensure_parent_dir(out_path)
    parts = [str(r["partitions"]) for r in part_results]
    times = [r["time_sec"] for r in part_results]
    best_idx = times.index(min(times))
    bar_colors = ["#2A9D8F" if i == best_idx else "#457B9D" for i in range(len(times))]

    fig, ax = plt.subplots(figsize=(8.2, 4.6))
    bars = ax.bar(parts, times, color=bar_colors, width=0.55)
    ax.plot(parts, times, color="#1D3557", marker="o", linewidth=1.8)
    ax.bar_label(bars, fmt="%.2f dtk", padding=6)

    ax.set_title(
        f"Benchmark 2: Pengaruh Jumlah Partisi (Optimal: {parts[best_idx]} Partisi)",
        fontsize=12,
        fontweight="bold",
    )
    ax.set_xlabel("Jumlah Partisi (repartition & shuffle.partitions)")
    ax.set_ylabel("Waktu Eksekusi Agregasi (detik)")
    ax.set_ylim(0, max(times) * 1.2 if max(times) > 0 else 1)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    plt.tight_layout()
    plt.savefig(out_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return out_path


def plot_pandas_vs_pyspark(
    sample_results: list[dict[str, Any]],
    out_path: str = "assets/benchmark_pandas_vs_pyspark.png",
) -> str:
    """Membuat grafik perbandingan waktu Pandas vs PySpark pada sampel kecil."""
    _ensure_parent_dir(out_path)
    labels = [
        f"{r['rows'] // 1000}rb baris\n({r['sample_mb']:.0f} MB)" if r["rows"] >= 1000 and "sample_mb" in r else f"{r['rows']:,}"
        for r in sample_results
    ]
    pd_times = [r["pandas_sec"] for r in sample_results]
    sp_times = [r["pyspark_sec"] for r in sample_results]

    x = list(range(len(labels)))
    width = 0.36

    fig, ax = plt.subplots(figsize=(8.8, 4.8))
    b1 = ax.bar([i - width / 2 for i in x], pd_times, width, label="Pandas (Single-Node)", color="#E76F51")
    b2 = ax.bar([i + width / 2 for i in x], sp_times, width, label="PySpark (Distributed)", color="#264653")

    ax.bar_label(b1, fmt="%.2f", padding=3, fontsize=9)
    ax.bar_label(b2, fmt="%.2f", padding=3, fontsize=9)
    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.set_ylabel("Waktu Eksekusi (detik)")
    ax.set_title(
        "Benchmark 3: Pandas vs PySpark pada Sampel Kecil\n(Dataset penuh >5 GB wajib PySpark agar tidak RAM Crash)",
        fontsize=11.5,
        fontweight="bold",
    )
    max_t = max(max(pd_times, default=0), max(sp_times, default=0))
    ax.set_ylim(0, max_t * 1.25 if max_t > 0 else 1)
    ax.legend()
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    plt.tight_layout()
    plt.savefig(out_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return out_path


def plot_top_categories(
    sdf_parquet: DataFrame,
    out_path: str = "assets/top_categories_views.png",
    top_n: int = 10,
) -> DataFrame:
    """Membuat grafik Top N kategori video YouTube berdasarkan total views."""
    _ensure_parent_dir(out_path)
    sdf_agg = aggregate_by_category(sdf_parquet)
    rows = sdf_agg.limit(top_n).collect()

    cats = [str(r["category"]) for r in rows][::-1]
    raw_views = [int(r["total_views"] or 0) for r in rows][::-1]
    max_v = max(raw_views) if raw_views else 1
    scale, unit = (1e9, "Miliar") if max_v >= 1e9 else (1e6, "Juta")
    scaled_views = [v / scale for v in raw_views]

    fig, ax = plt.subplots(figsize=(9.2, 5.2))
    bars = ax.barh(cats, scaled_views, color="#457B9D", height=0.65)
    ax.bar_label(bars, fmt=f"%.1f {unit}", padding=4, fontsize=9)
    ax.set_xlabel(f"Total Views ({unit})")
    ax.set_title(f"Top {top_n} Kategori Video YouTube Berdasarkan Total Views (Hasil ETL)", fontsize=12, fontweight="bold")
    ax.set_xlim(0, max(scaled_views) * 1.22 if max(scaled_views) > 0 else 1)
    ax.grid(axis="x", linestyle="--", alpha=0.4)
    plt.tight_layout()
    plt.savefig(out_path, dpi=150, bbox_inches="tight")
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
    _ensure_parent_dir(out_path)
    best_part = min(part_results, key=lambda x: x["time_sec"])
    top_rows = sdf_agg.limit(10).collect()

    lines = [
        "# Ringkasan Angka Hasil Benchmarking",
        "",
        "## 1. JSONL Mentah vs Apache Parquet (Hasil ETL)",
        "| Metrik | JSONL Mentah | Apache Parquet | Perbandingan |",
        "| :--- | ---: | ---: | :--- |",
        f"| Ukuran Penyimpanan | {fmt_result['raw_size_mb']:.2f} MB | {fmt_result['parquet_size_mb']:.2f} MB | **{fmt_result['compression_ratio']}x lebih ringkas** (hemat {fmt_result['size_reduction_pct']}%) |",
        f"| Waktu Kueri Agregasi | {fmt_result['jsonl_time_sec']:.2f} detik | {fmt_result['parquet_time_sec']:.2f} detik | **{fmt_result['speedup_x']}x lebih cepat** |",
        f"| Jumlah Baris Valid | {fmt_result['raw_rows']:,} | {fmt_result['parquet_rows']:,} | Hasil Parquet telah melalui filter & inner join channel |",
        "",
        "> **Catatan Analisa:** Selain kompresi kolumnar & *column pruning* Apache Parquet, selisih waktu eksekusi juga dipengaruhi oleh penyusutan jumlah baris pasca-*filtering* dan *inner join* pada tahap ETL.",
        "",
        "## 2. Optimalisasi Jumlah Partisi (PySpark)",
        "| Jumlah Partisi | Waktu Eksekusi Agregasi (detik) |",
        "| :---: | ---: |",
    ]
    for r in part_results:
        mark = " **(Optimal)**" if r["partitions"] == best_part["partitions"] else ""
        lines.append(f"| {r['partitions']} | {r['time_sec']:.2f}{mark} |")

    lines.extend([
        "",
        "## 3. Pandas vs PySpark pada Sampel Kecil",
        "| Jumlah Baris Sampel | Ukuran File | Pandas (detik) | PySpark (detik) |",
        "| ---: | ---: | ---: | ---: |",
    ])
    for r in sample_results:
        size_col = f"{r['sample_mb']:.2f} MB" if "sample_mb" in r else "-"
        lines.append(f"| {r['rows']:,} | {size_col} | {r['pandas_sec']:.2f} | {r['pyspark_sec']:.2f} |")

    lines.extend([
        "",
        "> **Catatan Analisa:** Pada sampel kecil (50rb–200rb baris), Pandas tetap *single-node* di memori lokal, sedangkan PySpark menjalankan arsitektur terdistribusi yang tetap skalabel hingga dataset penuh > 5.000 MB tanpa *Out of Memory*.",
        "",
        "## 4. Top 10 Kategori Video YouTube (Hasil Agregasi PySpark)",
        "| Kategori | Total Video | Total Views | Avg Engagement (%) | Avg Like Ratio | Max Likes |",
        "| :--- | ---: | ---: | ---: | ---: | ---: |",
    ])
    for row in top_rows:
        lines.append(
            f"| {row['category']} | {int(row['total_videos'] or 0):,} | {int(row['total_views'] or 0):,} | "
            f"{float(row['avg_engagement_pct'] or 0.0):.3f}% | {float(row['avg_like_ratio'] or 0.0):.3f} | {int(row['max_likes'] or 0):,} |"
        )

    with open(out_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")

    return out_path
