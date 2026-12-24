import gzip
import io
import os
import urllib.request
from typing import Optional
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType


DEFAULT_GDRIVE_FOLDER_ID = "14Q1XmifdC2upH04S6l0IO4YhtRde4aN0"
DEFAULT_GDRIVE_ZST_FILE_ID = "1hAQtcUD2GQbqsCchk_niTnZS1x4oH55a"
DEFAULT_GDRIVE_ZST_NAME = "_raw_yt_metadata.jsonl.zst"


def _download_channels_from_zenodo(out_channel: str, force: bool = False) -> str:
    """Mengunduh tabel profil channel (df_channels_en.tsv.gz) dari Zenodo."""
    url_channel = "https://zenodo.org/record/4650046/files/df_channels_en.tsv.gz"
    if not force and os.path.exists(out_channel) and os.path.getsize(out_channel) > 0:
        print(
            f"File profil channel sudah tersedia ({os.path.getsize(out_channel) / (1024**2):.2f} MB), melewati unduhan."
        )
        return out_channel

    print("Mengunduh tabel profil channel (df_channels_en.tsv.gz) dari Zenodo...")
    with (
        urllib.request.urlopen(url_channel) as resp_ch,
        gzip.GzipFile(fileobj=resp_ch) as gz_ch,
        open(out_channel, "wb") as out_ch,
    ):
        out_ch.write(gz_ch.read())
    print(f"Unduhan channel selesai: {os.path.getsize(out_channel) / (1024**2):.2f} MB.")
    return out_channel


def _stream_extract_zst_to_jsonl(
    zst_path: str,
    out_meta: str,
    target_mb: int = 5200,
) -> tuple[int, int]:
    """Mengekstrak file .jsonl.zst secara streaming hingga target_mb dengan batas baris JSON utuh."""
    import zstandard as zstd

    target_bytes = target_mb * 1024 * 1024
    written_bytes = 0
    line_count = 0

    print(f"Memulai ekstraksi streaming dari {zst_path} menuju target {target_mb} MB...")
    dctx = zstd.ZstdDecompressor()
    with (
        open(zst_path, "rb") as compressed_f,
        dctx.stream_reader(compressed_f) as reader,
        io.BufferedReader(reader, buffer_size=4 * 1024 * 1024) as text_stream,
        open(out_meta, "wb") as out_file,
    ):
        for line in text_stream:
            out_file.write(line)
            written_bytes += len(line)
            line_count += 1

            if line_count % 500000 == 0:
                print(f"Progres ekstraksi: {written_bytes / (1024**2):.2f} MB ({line_count:,} baris)...")

            if written_bytes >= target_bytes:
                break

    print(f"Ekstraksi metadata selesai: {written_bytes / (1024**2):.2f} MB ({line_count:,} baris).")
    return written_bytes, line_count


def prepare_dataset_from_gdrive(
    output_dir: str = "/content/dataset_youtube",
    target_mb: int = 5200,
    drive_zst_path: Optional[str] = None,
    drive_file_id: str = DEFAULT_GDRIVE_ZST_FILE_ID,
    keep_zst: bool = False,
    force: bool = False,
) -> tuple[str, str]:
    """Menyiapkan metadata video (>5000 MB) dari Google Drive (.jsonl.zst) dan profil channel.

    Jika `drive_zst_path` tersedia (misalnya hasil mount Google Drive di Colab), ekstraksi
    streaming langsung dilakukan tanpa menyalin file .zst 14,7 GB ke penyimpanan lokal Colab.
    Jika tidak tersedia, file diunduh dari Google Drive via gdown lalu diekstrak parsial.
    """
    os.makedirs(output_dir, exist_ok=True)
    out_meta = os.path.join(output_dir, "yt_metadata_raw.jsonl")
    out_channel = os.path.join(output_dir, "df_channels_raw.tsv")

    if not force and os.path.exists(out_meta) and os.path.getsize(out_meta) >= target_mb * 1024 * 1024:
        print(f"File metadata sudah tersedia ({os.path.getsize(out_meta) / (1024**2):.2f} MB), melewati ekstraksi.")
    else:
        downloaded_temp_zst = False
        source_zst = drive_zst_path

        if source_zst and os.path.exists(source_zst):
            print(f"Menggunakan file .zst dari Google Drive mount: {source_zst}")
            _stream_extract_zst_to_jsonl(source_zst, out_meta, target_mb=target_mb)
        else:
            import gdown

            source_zst = os.path.join(output_dir, DEFAULT_GDRIVE_ZST_NAME)
            try:
                if force or not os.path.exists(source_zst) or os.path.getsize(source_zst) == 0:
                    print(
                        f"Mengunduh {DEFAULT_GDRIVE_ZST_NAME} dari Google Drive (ID: {drive_file_id})..."
                    )
                    downloaded = gdown.download(id=drive_file_id, output=source_zst, quiet=False)
                    if not downloaded or not os.path.exists(source_zst):
                        raise RuntimeError("gdown gagal mengunduh file dari Google Drive.")
                    downloaded_temp_zst = True

                _stream_extract_zst_to_jsonl(source_zst, out_meta, target_mb=target_mb)
            except Exception as err:
                print(
                    f"Gagal mengunduh/mengekstrak dari Google Drive ({err}). "
                    "Beralih ke streaming langsung dari Zenodo..."
                )
                return download_youtube_dataset(output_dir=output_dir, target_mb=target_mb, force=force)
            finally:
                if downloaded_temp_zst and not keep_zst and os.path.exists(source_zst):
                    os.remove(source_zst)
                    print(f"File sementara {source_zst} dihapus untuk menghemat ruang disk Colab.")

    _download_channels_from_zenodo(out_channel, force=force)
    return out_meta, out_channel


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

    _download_channels_from_zenodo(out_channel, force=force)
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
