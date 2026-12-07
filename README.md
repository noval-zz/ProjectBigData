# Rancang Bangun Distributed ETL Pipeline Berbasis Pure PySpark untuk Pengolahan Dataset Interaksi YouTube (> 5000 MB) dengan Optimalisasi Partitioning dan Benchmarking Format Mentah vs Apache Parquet

Repositori Proyek Akhir Mata Kuliah **Big Data & Distributed Computing**.

---

## 1. Anggota Kelompok & Pembagian Peran
| No | Nama Mahasiswa | NIM | Kelas |
| :--- | :--- | :--- | :--- |
| 1 | Muhammad Fiqri Sinrang | 241011119 | IK24A
| 2 | Muhammad Bintang | NIM 24011083 | IK24A
| 3 | Muhammad Arkan Naim | 241011123 | IK24C
| 4 | Muhammad Akmal Ahsan | 241011124 | IK24C
| 5 | Andi Ahmad Naufal Madani | 241011128 | IK24C

---

## 2. Deskripsi Dataset & Kepatuhan Aturan Teknis
* **Sumber Dataset:** YouNiverse Dataset — Zenodo Record 4650046 (`yt_metadata_en.jsonl.gz` & `df_channels_en.tsv.gz`).
* **Format & Ukuran Mentah:** JSON Lines (`.jsonl`) dan TSV (`.tsv`) dengan ukuran fisik **> 5000 MB (5+ GB)**.
* **Lingkungan Komputasi:** Google Colaboratory (PySpark).
* **Aturan Emas:** Seluruh tahap *ingestion*, *filtering*, *join*, *groupBy*, *aggregation*, dan kalkulasi aritmatika dijalankan 100% menggunakan **PySpark / Spark SQL API** tanpa konversi ke Pandas DataFrame pada tahap awal prapemrosesan.

---

## 3. Arsitektur Data Pipeline
1. **Ingestion Layer:** Pembacaan file mentah JSONL (> 5000 MB) menggunakan skema eksplisit (`StructType`) untuk mencegah *memory overhead*.
2. **In-Memory & Partitioning Layer:** Pembagian beban paralel menggunakan `.repartition()` dan penyimpanan sementara di RAM menggunakan `.persist(StorageLevel.MEMORY_AND_DISK)`.
3. **Transformation Layer (Pure PySpark):** Pembersihan data, seleksi kolom (`select`), penyaringan data valid (`filter`), kalkulasi metrik interaksi (*engagement rate* & *like ratio*), penggabungan tabel video & *channel* (`join`), serta agregasi per kategori (`groupBy`).
4. **Storage & Benchmarking Layer:** Penyimpanan hasil akhir ke format kolumnar **Apache Parquet** dan pengujian komparasi kecepatan eksekusi.

---

## 4. Log Progres Mingguan (Milestones)
- [x] **Pekan 9:** Pembentukan kelompok (5 orang), penetapan topik, dan inisiasi kerangka repositori GitHub.
- [ ] **Pekan 10:** *Data Ingestion* (> 5000 MB) dan *Exploratory Data Analysis* (EDA) awal menggunakan PySpark.
- [ ] **Pekan 11–12:** Implementasi *ETL Pipeline* penuh, ekspor ke Apache Parquet, dan *Pipeline Benchmarking*.
- [ ] **Pekan 13:** Penambahan grafik visualisasi hasil *benchmark* dan finalisasi laporan akhir `README.md`.
- [ ] **Pekan 14–15:** Unggah video demo YouTube (5 menit) dan sesi *Live Q&A*.
