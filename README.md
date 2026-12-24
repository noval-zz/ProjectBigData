# Rancang Bangun Distributed ETL Pipeline Berbasis Pure PySpark untuk Pengolahan Dataset Interaksi YouTube (> 5000 MB) dengan Optimalisasi Partitioning dan Benchmarking Format Mentah vs Apache Parquet

Repositori Proyek Akhir Mata Kuliah **Big Data & Distributed Computing**.

---

## 1. Anggota Kelompok & Pembagian Peran
| No | Nama Mahasiswa | NIM | Kelas |
| :--- | :--- | :--- | :--- |
| 1 | Muhammad Fiqri Sinrang | 241011119 | IK24A |
| 2 | Muhammad Bintang | 24011083 | IK24A |
| 3 | Muhammad Arkan Naim | 241011123 | IK24C |
| 4 | Muhammad Akmal Ahsan | 241011124 | IK24C |
| 5 | Andi Ahmad Naufal Madani | 241011128 | IK24C |

---

## 2. Deskripsi Dataset & Kepatuhan Aturan Teknis
* **Sumber Dataset:** YouNiverse Dataset — Zenodo Record 4650046 (`yt_metadata_en.jsonl.gz` / `_raw_yt_metadata.jsonl.zst` Google Drive & `df_channels_en.tsv.gz`).
* **Format & Ukuran Mentah:** JSON Lines (`.jsonl`) dan TSV (`.tsv`) dengan ukuran fisik **5.200 MB (> 5.000 MB)**.
* **Lingkungan Komputasi:** Google Colaboratory (PySpark).
* **Aturan Emas:** Seluruh tahap *ingestion*, *filtering*, *join*, *groupBy*, *aggregation*, dan kalkulasi aritmatika dijalankan 100% menggunakan **PySpark / Spark SQL API** tanpa konversi ke Pandas DataFrame pada tahap awal prapemrosesan.

---

## 3. Arsitektur Data Pipeline
1. **Ingestion Layer (`src/ingestion.py`):** Ekstraksi *streaming* file mentah hingga **5.200 MB** (`yt_metadata_raw.jsonl`) menggunakan skema eksplisit (`StructType` 12 kolom) untuk mencegah *double scan* dan *memory overhead*.
2. **In-Memory & Partitioning Layer (`src/spark_config.py`, `src/preprocessing.py`):** Konfigurasi `SparkSession` (`local[*]`, `KryoSerializer`, AQE aktif), pembagian beban paralel menggunakan `.repartition(16)`, dan penyimpanan sementara menggunakan `.persist(StorageLevel.MEMORY_AND_DISK)`.
3. **Transformation Layer (`src/preprocessing.py`):** Pembersihan teks (`trim`), *column pruning* (`select`), penyaringan baris valid (`filter`), kalkulasi 4 metrik interaksi (`total_reactions`, `engagement_rate_pct`, `like_ratio`, `views_per_second`), penggabungan tabel video & *channel* (`inner join`), serta agregasi per kategori (`groupBy`).
4. **Storage & Benchmarking Layer (`src/benchmarking.py`):** Ekspor ke format kolumnar **Apache Parquet** dan pengujian performa (*JSONL vs Parquet*, *variasi partisi*, serta *sampel kecil Pandas vs PySpark*).

---

## 4. Hasil Benchmarking & Visualisasi

### A. Perbandingan Format Penyimpanan (Raw JSONL vs Apache Parquet)
| Metrik | JSONL Mentah | Apache Parquet (Hasil ETL) | Perbandingan |
| :--- | ---: | ---: | :--- |
| Ukuran Penyimpanan | 5.200,00 MB | 321,48 MB | **16,18x lebih ringkas** |
| Waktu Kueri Agregasi | 37,97 detik | 2,20 detik | **17,28x lebih cepat** |
| Jumlah Baris Valid | 3.996.755 | 3.996.755 | Pasca-*filtering* & *inner join* channel |

![Perbandingan JSONL vs Apache Parquet](assets/benchmark_format_comparison.png)

> **Insight:** Kompresi kolumnar Snappy dan *column pruning* pada Apache Parquet membuat ruang penyimpanan menyusut drastis dari **5.200 MB** menjadi **321,48 MB** serta mempercepat pembacaan kueri agregasi hingga **17,28x**.

### B. Pengujian Variasi Jumlah Partisi (PySpark)
| Jumlah Partisi | Waktu Eksekusi Agregasi (detik) |
| :---: | ---: |
| 1 | 7,90 **(Optimal pada pengujian ini)** |
| 4 | 11,09 |
| 8 | 12,92 |
| 16 | 8,48 |
| 32 | 13,42 |

![Benchmark Variasi Partisi](assets/benchmark_partitioning.png)

### C. Perbandingan Pandas vs PySpark pada Sampel Kecil
| Jumlah Baris Sampel | Ukuran File | Pandas (detik) | PySpark (detik) |
| ---: | ---: | ---: | ---: |
| 50.000 | 78,96 MB | 1,17 | 0,84 |
| 100.000 | 142,68 MB | 2,03 | 1,08 |
| 200.000 | 279,74 MB | 6,08 | 1,62 |

![Benchmark Pandas vs PySpark](assets/benchmark_pandas_vs_pyspark.png)

### D. Top 10 Kategori Video YouTube Berdasarkan Total Views
![Top 10 Kategori Video YouTube](assets/top_categories_views.png)

*(Rincian angka lengkap juga tersimpan di [assets/benchmark_summary.md](assets/benchmark_summary.md)).*

---

## 5. Cara Menjalankan Proyek di Google Colab
1. Simpan Personal Access Token (PAT) GitHub Anda di **Colab Secrets** dengan nama `GITHUB_TOKEN` dan aktifkan akses notebook.
2. Buka berurutan notebook di folder `notebooks/`:
   * [`notebooks/01_eda_awal.ipynb`](notebooks/01_eda_awal.ipynb) — *Mount* Google Drive (atau *fallback* streaming Zenodo), ekstrak dataset mentah 5.200 MB, cek skema & *missing values*.
   * [`notebooks/02_etl_preprocessing.ipynb`](notebooks/02_etl_preprocessing.ipynb) — Jalankan seluruh ETL Pure PySpark dan ekspor hasil ke `/content/output/youtube_etl.parquet`.
   * [`notebooks/03_benchmarking_dan_visualisasi.ipynb`](notebooks/03_benchmarking_dan_visualisasi.ipynb) — Jalankan 3 skenario benchmark dan simpan grafik ke `assets/`.

---

## 6. Log Progres Mingguan (Milestones)
- [x] **Pekan 9:** Pembentukan kelompok (5 orang), penetapan topik, dan inisiasi kerangka repositori GitHub.
- [x] **Pekan 10:** *Data Ingestion* (> 5000 MB) dan *Exploratory Data Analysis* (EDA) awal menggunakan PySpark.
- [x] **Pekan 11–12:** Implementasi *ETL Pipeline* penuh, ekspor ke Apache Parquet, dan *Pipeline Benchmarking*.
- [ ] **Pekan 13:** Penambahan screenshot bukti eksekusi Colab (`bukti_ukuran_dataset.png` & `bukti_etl_parquet.png`) serta finalisasi laporan akhir.
- [ ] **Pekan 14–15:** Unggah video demo YouTube (5 menit) dan sesi *Live Q&A*.
