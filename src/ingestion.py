import gzip
import os
import urllib.request
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType


def download_youtube_dataset(
    output_dir: str = "/content/dataset_youtube",
    target_mb: int = 5200,
    force: bool = False,
) -> tuple[str, str]:
    """Mengunduh secara streaming metadata video (>5000 MB) dan profil channel dari Zenodo."""
    os.makedirs(output_dir, exist_ok=True)
    out_meta = os.path.join(output_dir, "yt_metadata_raw.jsonl")
    out_channel = os.path.join(output_dir, "df_channels_raw.tsv")

    url_meta = "https://zenodo.org/record/4650046/files/yt_metadata_en.jsonl.gz"
    url_channel = "https://zenodo.org/record/4650046/files/df_channels_en.tsv.gz"

    if not force and os.path.exists(out_meta) and os.path.getsize(out_meta) >= target_mb * 1024 * 1024:
        print(f"File metadata sudah tersedia ({os.path.getsize(out_meta) / (1024**2):.2f} MB), melewati unduhan.")
    else:
        target_bytes = target_mb * 1024 * 1024
        written_bytes = 0
        line_count = 0

        print(f"Memulai streaming & ekstraksi parsial menuju target {target_mb} MB...")
        with (
            urllib.request.urlopen(url_meta) as response,
            gzip.GzipFile(fileobj=response) as gz_file,
            open(out_meta, "wb") as out_file,
        ):
            for line in gz_file:
                out_file.write(line)
                written_bytes += len(line)
                line_count += 1

                if line_count % 500000 == 0:
                    print(f"Progres: {written_bytes / (1024**2):.2f} MB ({line_count:,} baris)...")

                if written_bytes >= target_bytes:
                    break
        print(f"Unduhan metadata selesai: {written_bytes / (1024**2):.2f} MB ({line_count:,} baris).")

    if not force and os.path.exists(out_channel) and os.path.getsize(out_channel) > 0:
        print("File profil channel sudah tersedia, melewati unduhan.")
    else:
        print("Mengunduh tabel profil channel (df_channels_en.tsv.gz)...")
        with (
            urllib.request.urlopen(url_channel) as resp_ch,
            gzip.GzipFile(fileobj=resp_ch) as gz_ch,
            open(out_channel, "wb") as out_ch,
        ):
            out_ch.write(gz_ch.read())
        print(f"Unduhan channel selesai: {os.path.getsize(out_channel) / (1024**2):.2f} MB.")

    return out_meta, out_channel


def get_video_schema() -> StructType:
    """Skema eksplisit metadata video untuk mencegah overhead pembacaan ulang pada file >5 GB."""
    return StructType([
        StructField("categories", StringType(), True),
        StructField("channel_id", StringType(), True),
        StructField("crawl_date", StringType(), True),
        StructField("description", StringType(), True),
        StructField("dislike_count", DoubleType(), True),
        StructField("display_id", StringType(), True),
        StructField("duration", DoubleType(), True),
        StructField("like_count", DoubleType(), True),
        StructField("tags", StringType(), True),
        StructField("title", StringType(), True),
        StructField("upload_date", StringType(), True),
        StructField("view_count", DoubleType(), True),
    ])


def load_raw_videos(spark: SparkSession, json_path: str) -> DataFrame:
    """Membaca file JSONL mentah ke dalam PySpark DataFrame tanpa Pandas."""
    return spark.read.schema(get_video_schema()).json(json_path)


def load_raw_channels(spark: SparkSession, tsv_path: str) -> DataFrame:
    """Membaca file TSV profil channel ke dalam PySpark DataFrame."""
    return (
        spark.read
        .option("header", "true")
        .option("sep", "\t")
        .option("inferSchema", "true")
        .csv(tsv_path)
    )
