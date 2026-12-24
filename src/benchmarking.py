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

    total_bytes = 0
    for root, _, files in os.walk(path):
        for fname in files:
            if fname.endswith(".parquet"):
                total_bytes += os.path.getsize(os.path.join(root, fname))
    return total_bytes / (1024 * 1024)


def benchmark_format_comparison(
    spark: SparkSession,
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

    return {
        "raw_size_mb": round(raw_size_mb, 2),
        "parquet_size_mb": round(parquet_size_mb, 2),
        "compression_ratio": round(raw_size_mb / parquet_size_mb, 2) if parquet_size_mb > 0 else 0.0,
        "raw_time_sec": round(raw_time_sec, 2),
        "parquet_time_sec": round(parquet_time_sec, 2),
        "speedup": round(raw_time_sec / parquet_time_sec, 2) if parquet_time_sec > 0 else 0.0,
        "raw_valid_rows": int(raw_valid_rows),
        "parquet_rows": int(parquet_rows),
    }


def benchmark_partitioning(
    spark: SparkSession,
    parquet_path: str,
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
                .groupBy("category")
                .agg(
                    F.count("video_id").alias("total_videos"),
                    F.sum("views").alias("total_views"),
                    F.avg("engagement_rate_pct").alias("avg_engagement"),
                )
                .collect()
            )
            elapsed = time.perf_counter() - t0
            results.append({"partitions": int(n_part), "time_sec": round(elapsed, 2)})
            print(f"Partisi = {n_part:2d} -> Waktu eksekusi: {elapsed:.2f} detik", flush=True)
    finally:
        spark.conf.set("spark.sql.adaptive.enabled", prev_aqe)
        spark.conf.set("spark.sql.shuffle.partitions", prev_shuffle)

    return results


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

    return results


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
