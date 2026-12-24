# Ringkasan Angka Hasil Benchmarking

## 1. JSONL Mentah vs Apache Parquet (Hasil ETL)
| Metrik | JSONL Mentah | Apache Parquet | Perbandingan |
| :--- | ---: | ---: | :--- |
| Ukuran Penyimpanan | 5200.00 MB | 321.48 MB | **16.18x lebih ringkas** |
| Waktu Kueri Agregasi | 37.97 detik | 2.20 detik | **17.28x lebih cepat** |
| Jumlah Baris Valid | 3,996,755 | 3,996,755 | Hasil Parquet telah melalui filter & inner join channel |

## 2. Optimalisasi Jumlah Partisi (PySpark)
| Jumlah Partisi | Waktu Eksekusi Agregasi (detik) |
| :---: | ---: |
| 1 | 7.90 **(Optimal)** |
| 4 | 11.09 |
| 8 | 12.92 |
| 16 | 8.48 |
| 32 | 13.42 |

## 3. Pandas vs PySpark pada Sampel Kecil
| Jumlah Baris Sampel | Ukuran File | Pandas (detik) | PySpark (detik) |
| ---: | ---: | ---: | ---: |
| 50,000 | 78.96 MB | 1.17 | 0.84 |
| 100,000 | 142.68 MB | 2.03 | 1.08 |
| 200,000 | 279.74 MB | 6.08 | 1.62 |
