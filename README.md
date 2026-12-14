# Sistem Rekomendasi Musik

Proyek ini merekomendasikan lagu berdasarkan riwayat dengar Last.fm dan menampilkan metadata lagu dari dataset yang menyertakan informasi Spotify. Apache Spark melatih model **Alternating Least Squares (ALS)** secara berkala. Kafka dan Spark Structured Streaming mencatat play terbaru sehingga API bisa menyesuaikan ranking sebelum pelatihan berikutnya.

## Arsitektur

| Lapisan | Komponen | Fungsi |
| --- | --- | --- |
| **Batch layer** (pemrosesan berkala) | Spark, HDFS, [scheduler](app/schedule.py), dan [job batch](app/jobs/) | Membersihkan dan menggabungkan riwayat, melatih ALS, memprediksi kandidat lagu, serta memublikasikan katalog dan rekomendasi ke MongoDB. |
| **Speed layer** (pemrosesan event) | Kafka dan [Spark Structured Streaming](app/stream.py) | Menerima event play dan menyimpan riwayat baru ke MongoDB dalam mikrobatch. |
| **Serving layer** (penyajian) | MongoDB, [FastAPI](app/api/api.py), dan [halaman web](index.html) | Mengambil rekomendasi dan metadata, menerapkan penalti berdasarkan play terbaru, lalu menampilkan ranking kepada pengguna. |

Proyek memakai **arsitektur Lambda** karena riwayat dengar berukuran besar diproses berkala, sementara pengaruh play terbaru perlu terlihat sebelum batch berikutnya. MongoDB menghubungkan ketiga lapisan melalui koleksi `recommendations`, `musics`, dan `histories`.

## Penyiapan proyek

1. **Jalankan Docker.** Gunakan Docker Desktop atau Docker Engine dengan Docker Compose.
2. **Siapkan dataset.** Letakkan kedua CSV di folder `data/` pada root proyek. Metadata membawa `track_id`, judul, artis, durasi, dan atribut lain. Riwayat membawa `user_id`, `track_id`, dan `playcount`. Jika nama file berbeda, atur `MUSIC_INFO_FILENAME` dan `DATASET_FILENAME` di `.env`. [Million Song Dataset + Spotify + Last.fm](https://www.kaggle.com/datasets/undefinenull/million-song-dataset-spotify-lastfm?select=User+Listening+History.csv)
3. **Jalankan MongoDB.** Compose mengharapkan MongoDB di host atau instans yang bisa dijangkau dari container. Untuk mengubah URI, salin `.env.example` ke `.env` jika belum ada dan atur `MONGO_URI`. Sertakan nama database di URI.

```text
data/
├── Music Info.csv
└── User Listening History.csv
```

```dotenv
MONGO_URI=mongodb://host.docker.internal:27017/music
```

### Menjalankan otomatis

Jalankan dari root proyek menggunakan PowerShell.

```powershell
docker compose up -d --build
docker compose ps -a
docker compose logs -f batch
```

Service `batch` langsung memulai urutan `extract → transform → load → train → predict → publish`. Jeda bawaan adalah **6 jam** (`BATCH_INTERVAL_SECONDS=21600`) setelah satu siklus berhasil selesai, baik lewat Compose maupun saat `schedule.py` dijalankan langsung. Jika suatu job keluar dengan kode gagal, scheduler menghentikan siklus dan mencoba lagi dari awal setelah menunggu maksimal 60 detik. [Konfigurasi Compose](compose.yaml) · [Kode scheduler](app/schedule.py)

Spark menjalankan pelatihan ALS iteratif melalui MLlib, sedangkan HDFS menyimpan data dan hasil batch. Agregasi playcount juga bisa dijalankan dengan Hadoop MapReduce. Untuk menjalankan ALS dengan MapReduce, setiap iterasi perlu dirangkai dari beberapa job yang bertukar hasil perantara. [Dokumentasi ALS](https://spark.apache.org/docs/3.5.6/api/scala/org/apache/spark/ml/recommendation/ALS.html) · [Dokumentasi Hadoop MapReduce](https://hadoop.apache.org/docs/stable/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html)

Gunakan durasi `Batch job ... completed in ...s` di log untuk melihat apakah waktu habis di `load`, `train`, `predict`, atau `publish`. Jika percobaan lokal hanya memerlukan 30 kandidat per pengguna, atur `BATCH_CANDIDATES=30` di `.env` dan jalankan ulang service `batch` dengan `docker compose up -d --build batch`. Daftar yang lebih pendek mengurangi data top-K yang diolah dan ditulis. ALS tetap menghitung skor untuk pasangan pengguna dan lagu yang memiliki faktor model. Rekomendasi baru masuk ke MongoDB saat `publish` menulis hasil, dan log menyertakan `model_version` serta `updated_at` setelah penulisan selesai.

Executor Spark lokal dan DataNode HDFS berjalan di container terpisah. Scheduler mengatur `spark.locality.wait=0s` sehingga task batch bisa langsung membaca blok HDFS dari container DataNode. Pada pengujian lokal, job `load` sebelumnya berhenti dengan sejumlah partisi belum dijadwalkan. Setelah konfigurasi ini diterapkan, job membaca seluruh partisi riwayat dan menyelesaikan encoding. [Kode scheduler](app/schedule.py)

### Hasil uji batch penuh

Pada 14 Desember 2026, satu siklus selesai dalam **1 jam 25 menit 54 detik** dengan Spark 3.5.6, `local[4]`, heap driver 4 GiB, dan hingga 100 kandidat per pengguna. Job memakai ulang riwayat statis yang sudah tersedia di HDFS. CSV sumber memuat 9.711.301 baris, dan tidak ada event MongoDB baru yang perlu diekstrak pada siklus tersebut. Durasi tiap tahap mencakup waktu startup Spark. Log percobaan lama berhenti di `load`, sehingga tersedia durasi tuntas untuk siklus baru ini saja.

| Tahap | Durasi dari scheduler |
| --- | ---: |
| `extract` | 7,9 detik |
| `transform` | 24,6 detik |
| `load` | 305,0 detik |
| `train` | 138,7 detik |
| `predict` | 979,3 detik |
| `publish` | 3722,6 detik |

Setelah publish, MongoDB melaporkan 962.037 dokumen rekomendasi. Semua 200 dokumen yang diambil secara acak memakai versi baru. API untuk pengguna yang diuji mengembalikan peringkat 1–100, `model_version` yang sama dengan log batch, dan `updated_at` pada 14 Desember 2026 pukul 13.50.45 WIB. Publish menjadi tahap terlama pada uji ini.

### Menjalankan setiap job secara manual

Mulai API dan stream beserta dependensi Kafka dan HDFS. Pastikan HDFS keluar dari safe mode dan pemeriksaan MongoDB mengembalikan `mongodb: connected`.

```powershell
docker compose up -d --build api stream
docker compose exec -T namenode hdfs dfsadmin -safemode get

# Kunjungi http://localhost:8000/health/mongodb
```

Jika scheduler sudah berjalan, tunggu siklus aktif selesai, lalu hentikan dengan `docker compose stop batch` sebelum menjalankan job manual. Jalankan satu perintah berikut setiap kali dan lanjutkan setelah job sebelumnya selesai. `--no-deps` menggunakan layanan HDFS yang sudah berjalan. `--driver-memory 4g` mengatur heap JVM Spark, sehingga Docker juga perlu menyediakan memori untuk proses Python, Kafka, HDFS, dan layanan lain.

```powershell
$spark = @('/opt/spark/bin/spark-submit', '--master', 'local[2]', '--driver-memory', '4g', '--conf', 'spark.locality.wait=0s')

docker compose run --rm --no-deps batch @spark /app/jobs/extract.py
docker compose run --rm --no-deps batch @spark /app/jobs/transform.py
docker compose run --rm --no-deps batch @spark /app/jobs/load.py
docker compose run --rm --no-deps batch @spark /app/jobs/train.py
docker compose run --rm --no-deps batch @spark --conf spark.sql.shuffle.partitions=256 /app/jobs/predict.py
docker compose run --rm --no-deps batch @spark /app/jobs/publish.py
```

Jika kode job berubah setelah image dibuat, jalankan `docker compose build batch` sebelum eksekusi manual. Perintah berikut memasang folder skrip lokal saat menjalankan publish.

```powershell
docker compose run --rm --no-deps -v "$($PWD.Path)/app/jobs:/app/jobs:ro" batch @spark /app/jobs/publish.py
```

Untuk mengisi atau menyegarkan **katalog lagu saja** dari `silver/music_info` yang sudah tersedia, gunakan `--music-only`. Opsi ini menjaga `model_version` dan `updated_at` rekomendasi yang sudah tersimpan.

```powershell
docker compose run --rm --no-deps batch @spark /app/jobs/publish.py --music-only
```

| Job | Masukan | Hasil |
| --- | --- | --- |
| [`extract.py`](app/jobs/extract.py) | CSV lokal dan MongoDB `histories` | CSV mentah dan Parquet event di `/music/bronze`. |
| [`transform.py`](app/jobs/transform.py) | Data Bronze | Parquet bersih di `/music/silver`. |
| [`load.py`](app/jobs/load.py) | Riwayat statis dan event bersih dari Silver | Direktori `als_training`, `user_mapping`, dan `track_mapping` di `/music/gold`. |
| [`train.py`](app/jobs/train.py) | `/music/gold/als_training` | Model ALS di `/music/models/als`. |
| [`predict.py`](app/jobs/predict.py) | Model ALS dan pemetaan ID | `/music/gold/recommendations`. |
| [`publish.py`](app/jobs/publish.py) | `silver/music_info` dan `gold/recommendations` | Koleksi MongoDB `musics` dan `recommendations`. |

## Visualisasi dan kode ETL

```mermaid
flowchart TD
    M["CSV metadata lagu"] --> E1["Extract katalog"]
    R["CSV riwayat dengar"] --> E2["Extract dataset statis"]
    H["MongoDB histories"] --> E3["Extract event baru sampai batas waktu batch"]
    E1 --> B1["Bronze CSV katalog"]
    E2 --> B2["Bronze CSV riwayat"]
    E3 --> B3["Bronze histories per tanggal dan batch"]
    B1 --> T1["Transform merapikan ID lagu dan menghapus duplikat"]
    B2 --> T2["Transform memvalidasi ID dan playcount"]
    B3 --> T3["Transform memvalidasi dan mendeduplikasi event"]
    T1 --> S1["Silver music_info"]
    T2 --> S2["Silver listening_history"]
    T3 --> S3["Silver histories"]
    S2 --> L["Load menggabungkan riwayat dan menjumlahkan playcount"]
    S3 --> L
    L --> I["Buat indeks numerik pengguna dan lagu"]
    I --> G["Gold als_training dan pemetaan ID"]
    S1 --> P1["Publish katalog ke MongoDB musics"]
    G --> A["Train ALS dan predict"]
    A --> P2["Publish rekomendasi ke MongoDB"]
```

### Extract (Bronze)

- `extract.py` menyalin ulang metadata lagu ke Bronze setiap siklus. CSV riwayat statis disalin jika file dengan nama tersebut belum tersedia di Bronze.
- Dari `histories`, job mengambil event dengan `is_extracted: false` dan `created_at` sampai waktu mulai ekstraksi. Setiap iterasi mengambil hingga 10.000 dokumen.
- Event disimpan sebagai Parquet di `/music/bronze/histories/date=YYYY-MM-DD/batch_id=…`. Setelah penulisan selesai, MongoDB menandai event dengan `is_extracted: true` dan `extracted_at`. Event setelah batas waktu menunggu siklus berikutnya. [Kode extract](app/jobs/extract.py) · [Skema event batch](app/jobs/schema_config.py)

Kueri berikut mengambil event yang belum diekstrak, dimulai dari event paling lama.

```python
collection.find({
    "is_extracted": False,
    "created_at": {"$lte": batch_cutoff},
}).sort([("created_at", 1), ("_id", 1)]).limit(batch_size)
```

### Transform (Silver)

- **Metadata.** Rapikan `track_id`, buang ID kosong, dan ambil satu rekaman per ID. Simpan hasilnya di `/music/silver/music_info`.
- **Riwayat statis.** Rapikan `user_id` dan `track_id`, ubah `playcount` menjadi bilangan bulat, lalu buang ID kosong atau baris dengan `playcount` yang tidak positif. Jika hasil statis sudah memiliki `_SUCCESS`, job melewati transformasi tersebut.
- **Event play.** Terapkan validasi riwayat, pastikan `_id` dan `created_at` tersedia, lalu hapus duplikat berdasarkan `_id`. Job memproses partisi Bronze yang memiliki `_SUCCESS` dan melewati partisi yang sudah selesai ditulis ke Silver. [Kode transform](app/jobs/transform.py)

Potongan kode pembersihan katalog.

```python
def clean_music_info(df):
    return (
        df.withColumn("track_id", F.trim(F.col("track_id").cast("string")))
        .dropna(subset=["track_id"])
        .filter(F.col("track_id") != "")
        .dropDuplicates(["track_id"])
    )
```

### Load (Gold)

Job membaca riwayat statis dan seluruh partisi event Silver yang selesai. Event dideduplikasi kembali berdasarkan `_id` sebelum riwayat digabung. Untuk setiap pasangan pengguna dan lagu, job menjumlahkan `playcount`. Contohnya, 3 putaran dari CSV ditambah 2 event play baru menghasilkan `playcount = 5`. Spark menyimpan agregasi sementara di RAM atau disk dan memakainya kembali saat encoding. Satu `fit` dari `StringIndexer` mengubah kedua kolom ID teks menjadi `user_index` dan `track_index` bilangan bulat sesuai urutan alfabet. Pemetaan disimpan agar prediksi bisa dikembalikan ke ID asli. [Kode load](app/jobs/load.py)

```python
def aggregate_playcount(df):
    return (
        df.groupBy("user_id", "track_id")
        .agg(F.sum("playcount").alias("playcount"))
    )
```

### Train, predict, dan publish

1. **Train.** ALS memakai `playcount` sebagai sinyal preferensi implisit. Model mempelajari faktor laten pengguna dan lagu dengan `implicitPrefs=True`, `rank=10`, dan `maxIter=10`. Parameter `rank=10` berarti jumlah faktor laten pada model. Spark menyimpan hasil antara ALS di RAM dan memakai disk ketika diperlukan. [Kode train](app/jobs/train.py)
2. **Predict.** `recommendForAllUsers()` menghasilkan hingga `BATCH_CANDIDATES` lagu per pengguna, dengan nilai bawaan 100. Job memulihkan `track_id`, mengelompokkan kandidat berdasarkan `user_index`, lalu memulihkan `user_id` pada satu baris per pengguna. Hasil terurut disimpan sebagai Parquet. [Kode predict](app/jobs/predict.py)
3. **Publish.** Job memeriksa bahwa output prediksi memiliki penanda `_SUCCESS`. Katalog ditulis ke `musics` dengan `_id = track_id`, lalu rekomendasi ditulis ke `recommendations` dengan `_id = user_id`. Tiap partisi mengirim penulisan MongoDB dalam kelompok hingga 1.000 operasi. Publish penuh mencatat UUID `model_version` dan `updated_at` pada dokumen yang ditulis. Dokumen pengguna atau lagu yang absen dari hasil terbaru tetap tersimpan. Jika publish terhenti di tengah jalan, koleksi rekomendasi bisa memuat beberapa versi. [Kode publish](app/jobs/publish.py)

## Alur rekomendasi ketika lagu diputar

```mermaid
sequenceDiagram
    participant U as Halaman web
    participant A as FastAPI
    participant K as Kafka
    participant S as Spark Streaming
    participant M as MongoDB

    U->>A: GET /recommendations/{user_id}
    A->>M: Ambil kandidat, metadata,<br/>dan riwayat
    M-->>A: Kandidat dan play tersimpan
    A-->>U: Ranking dan detail lagu
    U->>A: POST /plays<br/>user_id dan track_id
    A->>K: Kirim ke<br/>music.listening.raw
    K-->>A: Konfirmasi penerimaan
    A-->>U: 202 Accepted dan event_id
    K->>S: Baca event
    S->>M: Upsert event ke histories
    U->>A: GET ulang
    A->>M: Ambil kandidat dan play terbaru
    M-->>A: Data batch dan event
    A-->>U: Ranking setelah penalti
```

### Pencatatan play di speed layer

1. Setelah pengguna memasukkan `user_id` dan memutar preview, halaman mengirim `POST /plays` ketika audio mulai diputar. Tombol **Log play** tersedia jika preview tidak ada atau gagal diputar. [Kode halaman](index.html)
2. API membuat `event_id` dan waktu UTC dalam milidetik, lalu mengirim JSON ke `music.listening.raw` dengan `user_id` sebagai kunci Kafka. Status `202 Accepted` berarti broker mengonfirmasi penerimaan. Perubahan ranking mengikuti saat Spark selesai menyimpan event. [Kode producer](app/api/api.py)
3. Spark menyimpan event ke `histories`. `_id = event_id` dan `$setOnInsert` mencegah event yang sama dihitung dua kali ketika diproses ulang. Setiap event baru membawa `playcount: 1` dan `is_extracted: false`. Progres Kafka disimpan di `/music/checkpoints/listening-plays` pada HDFS. [Kode consumer](app/stream.py)
4. Halaman mencoba mengambil ranking ulang hingga delapan kali dengan jeda satu detik. Jika perubahan belum terlihat, tombol **Refresh** mengambil data terbaru. [Kode halaman](index.html)

### Perhitungan penalti di serving layer

`GET /recommendations/{user_id}` membaca dokumen pengguna berdasarkan `_id` dan mengambil metadata semua kandidat dalam satu kueri ke `musics`. Lagu tanpa metadata tetap tampil dengan `track: null`. Untuk penalti, API memilih event yang memiliki `kafka_offset`, berasal dari pengguna tersebut, merujuk pada lagu dalam daftar kandidat, dan memiliki `created_at >= updated_at`. [Kode GET dan perangkingan](app/api/api.py)

API menyisakan satu event terbaru untuk setiap lagu. Jika beberapa event memiliki waktu yang sama, API menggunakan offset Kafka dan ID event sebagai pembeda. Lagu dengan play paling baru ditempatkan terakhir.

```mermaid
flowchart TD
    A["Baca daftar kandidat dan skor ALS"] --> B["Pilih play pengguna sejak updated_at untuk lagu kandidat"]
    B --> C{"Ada kandidat yang sudah diputar?"}
    C -->|Tidak| D["Kembalikan skor dan urutan batch"]
    C -->|Ya| E["Ambil play terbaru per lagu"]
    E --> F["Urutkan kandidat yang diputar dari waktu play terlama ke terbaru"]
    F --> G["Pertahankan skor dan urutan lagu yang belum diputar"]
    G --> H["Tambahkan lagu yang diputar ke bagian bawah"]
    H --> I["Terapkan penalti dan nomori ulang peringkat dari 1"]
```

Skor lagu yang diputar ditetapkan di bawah skor terendah dari batch. `position` dimulai dari 1 dan bertambah untuk setiap lagu dalam kelompok yang sudah diputar.

```python
lowest_score = min(item["score"] for item in recommendations)
demoted = [
    {**item, "score": lowest_score - position}
    for position, item in enumerate(played_tracks, start=1)
]
```

Misalnya, skor awal A = 0,90, B = 0,75, C = 0,50, dan D = 0,20. Skor terendah batch tetap 0,20 sepanjang contoh.

| Peristiwa | Peringkat 1 | Peringkat 2 | Peringkat 3 | Peringkat 4 |
| --- | --- | --- | --- | --- |
| Sebelum ada play | A (0,90) | B (0,75) | C (0,50) | D (0,20) |
| B diputar | A (0,90) | C (0,50) | D (0,20) | B (−0,80) |
| A kemudian diputar | C (0,50) | D (0,20) | B (−0,80) | A (−1,80) |
| B diputar lagi | C (0,50) | D (0,20) | A (−0,80) | B (−1,80) |

Setiap lagu muncul sekali di kelompok penalti. Jika diputar ulang, play terbaru menentukan posisinya. Lagu di luar kandidat tidak masuk ranking saat ini, tetapi event-nya tetap dapat dipakai pada pelatihan berikutnya. Penalti dihitung saat GET dan tidak mengubah skor dasar di MongoDB. Publish baru menetapkan `updated_at` baru untuk pengguna yang diperbarui. Riwayat tetap tersimpan dan dapat diambil batch sesuai status ekstraksinya.

## Mencoba API dan halaman web

| Alamat atau metode | Fungsi |
| --- | --- |
| `GET /` | Membuka halaman rekomendasi. Masukkan `user_id` dari dataset yang sudah punya hasil publish. Pemilihan ID ini tidak memverifikasi identitas pengguna. |
| `GET /docs` | Membuka Swagger UI. |
| `GET /health/mongodb` | Memeriksa koneksi ke MongoDB. |
| `GET /recommendations/{user_id}` | Mengambil ranking, skor, dan detail lagu. Mengembalikan `404` jika pengguna belum memiliki rekomendasi. |
| `POST /plays` | Mengirim event dengan `user_id` dan `track_id`. Mengembalikan `202` serta `event_id` setelah Kafka menerima event. |

Buka [halaman rekomendasi lokal](http://localhost:8000/) atau coba API dari PowerShell. Contoh ini mengambil `user_id` dari baris pertama CSV dan menggunakan `track_id` pertama dari rekomendasinya. Jika pengguna belum punya hasil, pilih ID lain dari CSV yang sudah dipublikasikan.

## Pemeriksaan saat menjalankan proyek

| Situasi | Cara memeriksa |
| --- | --- |
| Batch belum menghasilkan rekomendasi | Jalankan `docker compose logs --tail 100 batch`. Cari `Running batch job` untuk tahap aktif, `Music catalog published to MongoDB.` untuk katalog, dan `Recommendation partitions published to MongoDB.` untuk rekomendasi. |
| Memeriksa hasil ETL atau model di HDFS | Jalankan `docker compose exec -T namenode hdfs dfs -ls /music`. Lihat direktori `bronze`, `silver`, `gold`, atau `models/als`. |
| API gagal terhubung ke MongoDB | Periksa `MONGO_URI` dan panggil `GET /health/mongodb`. Respons `503` berarti API belum bisa menjangkau MongoDB. |
| Play diterima, tetapi ranking belum berubah | Jalankan `docker compose ps stream kafka` dan `docker compose logs --tail 100 stream`. Pastikan lagu ada di daftar kandidat dan play dibuat sejak `updated_at`. |
| Menghentikan pemrosesan | Jalankan `docker compose stop batch` untuk menghentikan scheduler, atau `docker compose down` untuk menghentikan seluruh stack. Volume HDFS dan Kafka serta data MongoDB di luar Compose tetap tersimpan. |
