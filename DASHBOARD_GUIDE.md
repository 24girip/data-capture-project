# Panduan Lengkap Dashboard Web (Konteks Aplikasi & Saham)

Dokumen ini menjelaskan **setiap menu, angka, grafik, dan tabel** yang tampil di Dashboard Web **Stockbit Data Capture**—baik dari sisi cara kerja aplikasinya maupun **artinya dalam dunia investasi/trading saham Indonesia (BEI / IDX)**, khusus disusun agar mudah dipahami oleh pemula.

> **Catatan:** Seluruh penjelasan di bawah bertujuan untuk edukasi membaca data pasar modal, bukan rekomendasi beli atau jual saham tertentu.

---

## 1. Bekal Istilah Saham untuk Pemula

Sebelum masuk ke tiap menu, pahami beberapa istilah dasar yang sering muncul di seluruh dashboard:

| Istilah | Penjelasan Singkat (Konteks Saham Indonesia) |
| :--- | :--- |
| **IDX / BEI** | Bursa Efek Indonesia — tempat resmi jual-beli saham perusahaan terbuka di Indonesia. |
| **Emiten & Ticker** | **Emiten** adalah perusahaan yang sahamnya terdaftar di bursa. **Ticker** adalah kode unik 4 hurufnya, misalnya `BBCA` (Bank Central Asia), `BBRI` (Bank Rakyat Indonesia), `BUMI` (Bumi Resources). |
| **Lot** | Satuan beli/jual saham di Indonesia. **1 lot = 100 lembar saham**. Jika harga saham Rp 1.000/lembar, maka 1 lot bernilai Rp 100.000. |
| **Broker / Sekuritas** | Perusahaan perantara resmi tempat investor membuka rekening dan bertransaksi saham. Setiap broker punya kode 2 huruf (mis. `AK` = UBS, `ZP` = Maybank, `PD` = Indo Premier, `YP` = Mirae Asset, `XC` = Ajaib). |
| **Tipe Broker (`Asing` / `Lokal` / `Pemerintah`)** | Klasifikasi asal modal/institusi broker: **Asing** (investor/sekuritas asing), **Lokal** (investor ritel atau institusi dalam negeri), **Pemerintah** (sekuritas BUMN seperti `CC` Mandiri Sekuritas, `OD` BRI Danareksa). |
| **Turnover / Value (IDR)** | Total nilai uang (Rupiah) dari saham yang berhasil diperjualbelikan. Makin besar turnover, makin ramai dan likuid saham tersebut. |
| **VWAP / Avg Price** | *Volume-Weighted Average Price* — harga rata-rata transaksi yang dibobot berdasarkan jumlah lot. Ini menggambarkan "harga rata-rata modal" pasar atau broker tertentu pada hari itu. |
| **Net vs. Gross** | **Gross** = total seluruh transaksi beli atau jual (termasuk jika satu broker bolak-balik beli-jual di hari yang sama). **Net** = selisih bersihnya (`Total Beli - Total Jual`). Jika Net Beli positif, broker tersebut berakhir sebagai **pembeli bersih (Buyer)**; jika negatif, ia **penjual bersih (Seller)**. |
| **Akumulasi vs. Distribusi** | **Akumulasi**: sedikit broker besar/institusi menampung (membeli) barang dalam jumlah besar dari banyak penjual kecil. **Distribusi**: kebalikannya — sedikit broker besar menjual (melepas) barang dalam jumlah besar ke banyak pembeli kecil. |
| **Bid & Ask (Offer)** | **Bid**: antrean harga yang *ditawar* oleh calon pembeli. **Ask / Offer**: antrean harga yang *diminta* oleh calon penjual. Transaksi terjadi ketika pembeli bersedia membayar harga Ask, atau penjual bersedia melepas di harga Bid. |

---

## 2. Peta Navigasi Dashboard Web

Saat membuka `http://localhost:8080`, navigasi dibagi menjadi dua kelompok:

1. **Sidebar Kiri (Menu Analitik Saham):**
   - **Dashboard (`/`)** — Ringkasan pasar harian, saham teraktif, pulsa order book, dan grafik tren emiten.
   - **Broker Summary (`/broksum`)** — Bedah detail siapa broker pembeli dan penjual terbesar di suatu saham pada tanggal tertentu.
   - **Order Book (`/orderbook`)** — Melihat antrean harga beli (Bid) dan jual (Ask) hingga 10 tingkat harga.
2. **Tombol Hamburger Kanan Atas — Menu System (Operasional Aplikasi):**
   - **Command Runner (`/commands`)** — Menjalankan pengambilan data (*capture* / *backfill*) langsung dari browser.
   - **Capture Logs (`/logs`)** — Memantau riwayat status pengambilan data per tanggal & per saham.
   - **Master Tickers (`/tickers`)** — Daftar seluruh kode saham BEI yang dikenal aplikasi.
   - **Auth Token (`/token`)** — Memeriksa masa berlaku & memperbarui token login Stockbit.

*(Di layar desktop, sidebar kiri bisa diperkecil/diperbesar lewat tombol panah di pojok kiri atas.)*

---

## 3. Menu Dashboard (`/` — IDX Market Overview)

Halaman utama untuk melihat kondisi pasar secara cepat. Di pojok kanan atas terdapat indikator **`Live 10s`** yang menandakan kartu KPI dan ringkasan pasar otomatis diperbarui setiap 10 detik tanpa perlu *reload* halaman.

### A. Empat Kartu KPI Utama (Baris Atas)

1. **Market Turnover**
   - **Tanggal di pojok kanan (mis. `2026-11-24`)**: Tanggal perdagangan terbaru yang datanya sudah tersimpan di database.
   - **Angka utama (mis. `Rp 12.45T`)**: Total nilai transaksi seluruh saham yang terekam pada tanggal tersebut.
   - **`X tickers`**: Jumlah emiten yang memiliki data transaksi pada tanggal tersebut.
   - **`Total Broksum Rows`**: Total seluruh baris data broker summary yang tersimpan lintas semua tanggal di database (metrik teknis kapasitas data).
   - *Konteks saham:* Menggambarkan seberapa "ramai" bursa pada hari itu. Nilai turnover tinggi berarti minat transaksi pasar sedang besar.

2. **Foreign Net Flow (Asing)**
   - **Angka utama (`+Rp ...` hijau atau `-Rp ...` merah)**: Selisih bersih antara total pembelian broker **Asing** dikurangi total penjualan broker **Asing** di seluruh pasar pada tanggal terbaru.
     - **Positif (Hijau / *Net Buy*)**: Dana asing lebih banyak **masuk** ke pasar saham Indonesia. Sering dianggap sentimen positif karena investor asing umumnya mengelola dana institusi besar.
     - **Negatif (Merah / *Net Sell*)**: Dana asing lebih banyak **keluar** dari pasar.
   - **`Buy Lot`**: Total volume saham (dalam satuan lot) yang berpindah tangan di seluruh pasar pada tanggal tersebut.

3. **Order Book Pulse**
   - **`X tracked`**: Jumlah saham yang saat ini memiliki rekaman *snapshot* order book terbaru (maksimal 5 ditampilkan di ringkasan).
   - **`X active`**: Total saham berstatus aktif di tabel `master_tickers`.
   - **Timestamp di bawah**: Waktu terakhir data order book diambil.

4. **Pipeline & Token** *(Status Kesehatan Aplikasi)*
   - **Badge `ACTIVE` (hijau) / `EXPIRED` (merah)**: Status token otentikasi Stockbit. Jika `EXPIRED`, pengambilan data live akan berhenti sementara hingga token diperbarui.
   - **`DONE` / `PEND` / `FAIL`**: Jumlah saham pada tanggal capture terbaru yang sudah selesai diambil (`DONE`), masih antre (`PEND`), atau gagal (`FAIL`).
   - **Baris bawah (`YYYY-MM-DD · TTL ...`)**: Tanggal capture terakhir dan sisa masa berlaku token (`TTL` = *Time To Live*).

### B. Ringkasan 2 Kolom (Tengah)

1. **Top Active Emitters**
   - Menampilkan **6 saham dengan nilai transaksi (Turnover) terbesar** pada tanggal perdagangan terbaru.
   - Tiap baris berisi:
     - **Ticker & Nama Perusahaan** (klik barisnya untuk langsung membuka halaman detail *Broker Summary* saham tersebut).
     - **`Top: <Kode Broker>`**: Broker dengan nilai pembelian bersih terbesar di saham itu pada hari tersebut.
     - **Angka atas (putih)**: Total nilai transaksi harian saham tersebut.
     - **Angka bawah (hijau/merah)**: *Foreign Net Flow* khusus untuk saham tersebut (`+` = asing net buy, `-` = asing net sell).
   - *Konteks saham:* Saham yang masuk *Top Active* biasanya sedang menjadi sorotan pasar (ada berita besar, laporan keuangan, atau aksi bandar/institusi).

2. **Order Book Snapshots**
   - Menampilkan ringkasan hingga 5 saham yang memiliki rekaman Order Book terakhir:
     - **Ticker & Harga Terakhir (`LastPrice`)** beserta persentase perubahan harga (`+` hijau / `-` merah) dibanding harga penutupan hari sebelumnya (`PrevClose`).
     - **Batang Horizontal Hijau vs. Merah**: Rasio perbandingan antara total antrean beli (**Bid**, hijau) dan total antrean jual (**Ask**, merah).
     - **`Bid ...` & `Ask ...`**: Jumlah total lot yang sedang mengantre di sisi beli dan sisi jual.

### C. Panel Grafik Emiten (Bagian Bawah)

Panel ini menampilkan satu emiten secara acak setiap kali halaman di-*refresh*, atau Anda bisa mengetik kode saham apa saja di kotak **`Inspect`** (mis. `BBCA`) lalu klik **Inspect** untuk membedahnya. Klik **`Open Broksum →`** untuk melihat tabel broker lengkapnya.

#### 1. Strip Ringkasan di Atas Grafik
- **`Turnover`**: Nilai transaksi saham tersebut pada tanggal terbaru.
- **`Foreign`**: Aliran dana asing bersih (`Asing`) pada tanggal terbaru.
- **`VWAP`**: Harga rata-rata tertimbang volume pada tanggal terbaru.
- **`+/- X.XX% (30d)`**: Persentase perubahan harga VWAP dari hari pertama hingga hari terakhir dalam rentang grafik (maksimal 30 hari perdagangan terakhir).

#### 2. Pemilih 3 Mode Grafik (Tombol di Kanan Atas Grafik)
Saat saham memiliki data minimal 2 hari perdagangan, tersedia 3 pilihan grafik yang masing-masing menjawab pertanyaan berbeda:

- **`Top 5 Flow` (Default — Akumulasi vs. Distribusi):**
  - **Garis Hijau Solid (`Top 5 Buyers`)**: Total nilai beli dari **5 broker pembeli terbesar** setiap hari.
  - **Garis Merah Putus-putus (`Top 5 Sellers`)**: Total nilai jual dari **5 broker penjual terbesar** setiap hari.
  - *Cara membacanya dalam saham:* Walaupun total beli seluruh pasar selalu sama dengan total jual seluruh pasar, **konsentrasi 5 broker teratas** tidak sama!
    - Jika **garis hijau jauh di atas garis merah**, artinya pembelian terkonsentrasi di sedikit broker besar (indikasi **akumulasi**).
    - Jika **garis merah jauh di atas garis hijau**, artinya penjualan terkonsentrasi di sedikit broker besar dan ditampung banyak pembeli kecil (indikasi **distribusi**).
- **`Foreign Flow` (Aliran Dana Asing):**
  - **Garis Hijau (`Foreign Buy`)** vs. **Garis Merah Putus-putus (`Foreign Sell`)**.
  - *Cara membacanya:* Jika garis hijau konsisten di atas merah selama beberapa hari berturut-turut, investor asing sedang rajin mengoleksi saham ini (*foreign inflow*), dan sebaliknya jika merah di atas hijau (*foreign outflow*).
- **`Turnover & VWAP` (Keramaian Transaksi vs. Harga):**
  - **Garis Hijau (`Turnover`, sumbu kiri dalam Rp)**: Besarnya nilai transaksi harian.
  - **Garis Biru (`VWAP`, sumbu kanan dalam Rp/lembar)**: Pergerakan harga rata-rata harian.
  - *Cara membacanya:* Kenaikan harga (garis biru naik) yang dibarengi lonjakan turnover (garis hijau tinggi) umumnya menandakan tren kenaikan yang kuat karena didukung volume besar. Sebaliknya, harga naik tapi turnover sangat kecil menandakan minat pasar tipis.

*(Catatan: Jika sebuah saham baru memiliki data **1 hari** saja, grafik otomatis berubah menjadi diagram batang perbandingan 5 Buyer terbesar vs. 5 Seller terbesar pada hari itu.)*

#### 3. Kolom Kanan: `Top Brokers (Tanggal Terbaru)`
- Menampilkan 5 **Buyers** terbesar (hijau) dan 5 **Sellers** terbesar (merah) lengkap dengan tipe brokernya (`Asing` / `Lokal` / `Pemerintah`) dan nilai transaksinya pada tanggal terbaru.

---

## 4. Menu Broker Summary Explorer (`/broksum`)

Di pasar saham Indonesia, **Broker Summary (*Broksum*)** adalah rekap transaksi harian yang menunjukkan sekuritas mana saja yang paling banyak membeli dan menjual suatu saham. Banyak trader memakainya untuk melacak jejak dana besar (*smart money* / *bandarmologi*).

### A. Panel `Filters & Sort` (Bisa Dilipat / Dibuka)
Klik bar **`Filters & Sort`** (dengan ikon panah di kanan) untuk membuka opsi penyaringan:
- **`Ticker`**: Kode emiten 4 huruf (mis. `BBCA`, `BUMI`).
- **`Trade Date`**: Tanggal perdagangan yang ingin dilihat.
- **`Broker Type`**: Saring hanya broker `Asing`, `Lokal`, `Pemerintah`, atau `All Types`.
- **`Broker Code`**: Cari kode broker tertentu (mis. ketik `AK` untuk melacak aktivitas UBS saja).
- **`Side`**: Tampilkan `Buy & Sell` (berdampingan), `Buy Only`, atau `Sell Only`.
- **`Sort By` & `Order`**: Urutkan tabel naik (`Ascending`) atau turun (`Descending`) berdasarkan `Net Value`, `Net Lot`, `Gross Value`, `Avg Price`, `Frequency`, `Broker Code`, atau `Broker Type`.

### B. Panel `Captured Dates` (Bisa Dilipat / Dibuka)
Klik bar `Showing <TICKER> on <DATE>` untuk menampilkan tombol-tombol tanggal yang datanya sudah tersimpan di database. Klik tanggal mana saja untuk berpindah hari dengan cepat.

### C. Empat Kartu Ringkasan
1. **`Total Buy Value` & `lot`**: Total nilai beli & lot dari seluruh broker yang lolos filter.
2. **`Total Sell Value` & `lot`**: Total nilai jual & lot dari seluruh broker yang lolos filter.
   - *Kenapa saat tanpa filter, `Total Buy Value` dan `Total Sell Value` selalu sama persis?* Karena di bursa saham, **setiap 1 lembar yang dibeli pasti berasal dari 1 lembar yang dijual** di harga yang sama. Keduanya baru akan berbeda jika Anda mengaktifkan filter (misalnya memfilter `Broker Type = Asing` saja atau `Broker Code = AK` saja).
3. **`Foreign Net (Asing)`**: Selisih beli bersih dikurangi jual bersih khusus broker asing pada saham & tanggal tersebut.
4. **`Matched Brokers` (`Buyers / Sellers`)**: Jumlah broker unik yang menjadi pembeli bersih dibanding penjual bersih.
   - *Petunjuk pemula:* Jika jumlah **Buyers jauh lebih sedikit daripada Sellers** (misalnya `12 / 45`), artinya sedikit broker memborong barang dari banyak broker lain (tanda klasik **akumulasi**). Sebaliknya, jika `50 / 10`, banyak broker kecil membeli barang yang dilepas sedikit broker besar (tanda **distribusi**).

### D. Tabel `Top Buyers` & `Top Sellers`
Anda bisa mengklik judul kolom mana saja untuk mengurutkan data:
- **`Broker`**: Kode 2 huruf sekuritas.
- **`Type`**: Kategori broker (`Asing`, `Lokal`, `Pemerintah`).
- **`Lot`**: Jumlah bersih lot yang dibeli (di tabel Buyers) atau dijual (di tabel Sellers).
- **`Value (IDR)`**: Nilai bersih transaksi dalam Rupiah (`Lot × 100 × Avg Price`).
- **`Avg`**: Harga rata-rata beli atau jual broker tersebut pada hari itu.
  - *Tips membaca `Avg`:* Bandingkan `Avg` pembeli terbesar dengan harga penutupan saham hari itu. Jika harga pasar saat ini masih dekat atau sedikit di bawah `Avg` pembeli besar, artinya kita bisa tahu di kisaran harga berapa "modal" broker besar tersebut masuk.
- **`Freq`**: Frekuensi (berapa kali transaksi terjadi). *(Catatan: data hasil `backfill` mode cepat `broker` menampilkan `Freq = 0` dan `Gross Value = 0`; keduanya terisi penuh pada data hasil `broksum daily` atau `backfill --mode ticker`.)*
- **Hover baris tabel**: Arahkan kursor ke baris broker untuk melihat tooltip **`Gross Value`** (total transaksi kotor sebelum diselisihkan).

---

## 5. Menu Order Book Ladder (`/orderbook`)

Jika *Broker Summary* menunjukkan transaksi yang **sudah terjadi**, maka **Order Book** menunjukkan **antrean transaksi yang sedang menunggu** pada satu titik waktu (*snapshot*). Bayangkan seperti papan lelang: di sebelah kiri adalah orang-orang yang menawar beli, di sebelah kanan adalah orang-orang yang menawarkan jual.

### A. Kontrol Atas
- **`Ticker`**: Kode saham yang ingin dilihat antreannya.
- **`Snapshot`**: Memilih titik waktu rekaman order book (pilih `Latest` untuk yang terbaru, atau pilih waktu historis sebelumnya).
- **`Auto-refresh (5s)`**: Jika dicentang, tampilan otomatis diperbarui tiap 5 detik (berguna saat `orderbook capture` sedang berjalan live di jam bursa).

### B. Lima Kartu Ringkasan
1. **`Ticker / Last`**: Harga transaksi terakhir yang terjadi beserta perubahan `%` dibanding harga penutupan kemarin.
2. **`Prev Close`**: Harga penutupan hari perdagangan sebelumnya (patokan untuk menghitung naik/turun `%` hari ini).
3. **`Total Bid Lot`**: Total seluruh lot yang sedang mengantre beli di semua level harga.
4. **`Total Ask Lot`**: Total seluruh lot yang sedang mengantre jual di semua level harga.
5. **`Captured At`**: Waktu persis kapan data antrean ini diambil.

### C. Batang `Order Book Imbalance`
Menampilkan persentase **`Bid Depth %`** (hijau) vs. **`Ask Depth %`** (merah):
- **Bid Depth lebih besar**: Antrean pembeli lebih tebal daripada penjual (sering memberi kesan ada penahan harga di bawah / *support* sementara).
- **Ask Depth lebih besar**: Antrean penjual lebih tebal daripada pembeli (tekanan jual / *resistance* sementara).
- *Catatan penting untuk pemula:* Antrean di Order Book bisa dibatalkan (*withdraw*) kapan saja sebelum terjadi transaksi. Jadi antrean Bid tebal tidak selalu menjamin harga pasti naik (kadang ada fenomena *fake bid* / tembok palsu).

### D. Tabel Tangga Harga (10 Level Bid & Ask)
Tabel terbagi dua di tengah: sisi kiri berwarna hijau (**Bid / Pembeli**), sisi kanan berwarna merah (**Ask / Penjual**):
- **`Bid Queue`**: Jumlah order/antrean individu yang mengantre beli di level harga tersebut.
- **`Bid Lot`**: Total jumlah lot yang ingin dibeli di level harga tersebut (disertai batang visual proporsional).
- **`Bid Price`**: Harga yang ditawar pembeli, diurutkan dari yang **paling mahal di baris teratas** (karena pembeli yang menawar paling tinggi mendapat prioritas pertama).
- **`Ask Price`**: Harga yang diminta penjual, diurutkan dari yang **paling murah di baris teratas** (karena penjual yang memberi harga termurah mendapat prioritas pertama).
- **`Ask Lot`**: Total jumlah lot yang ditawarkan penjual di level harga tersebut.
- **`Ask Queue`**: Jumlah order/antrean individu di level harga jual tersebut.
- **Konsep Spread**: Selisih antara **Bid Price teratas** dan **Ask Price teratas**. Makin sempit selisihnya (misal hanya beda 1 fraksi harga), makin likuid sahamnya.

---

## 6. Menu System (Operasional & Pemeliharaan Aplikasi)

Keempat menu ini berada di balik tombol hamburger (☰) di pojok kanan atas. Fungsinya untuk mengelola pengambilan data dan kesehatan sistem, bukan analisis grafik saham.

### A. Command Runner (`/commands`)
Menjalankan perintah CLI aplikasi langsung dari browser tanpa perlu membuka terminal:
- **`broksum daily`**: Mengambil data Broker Summary terbaru (jika kolom `Date` dikosongkan, memakai endpoint cepat *latest* milik Stockbit untuk hari bursa terakhir).
- **`broksum backfill`**: Mengambil data historis dalam rentang `From Date` – `To Date`.
  - **`Auto (Fast Broker)` / `Broker`**: Mode super cepat (~20 detik per hari bursa untuk seluruh ~950 saham) dengan mengambil data per-broker.
  - **`Ticker (Gross + Freq)`**: Mode per-saham (jauh lebih lambat karena batas rate-limit Stockbit, tetapi menyertakan data `Gross Value` dan `Freq`).
- **`broksum retry`**: Mengulang hanya saham/tanggal yang sebelumnya berstatus `FAILED`.
- **`orderbook capture`**: Mengambil snapshot antrean Bid/Ask.
  - `Mock Provider`: Menggunakan data simulasi offline (tanpa token Stockbit).
  - `Ignore Market Hours`: Tetap mengambil data meski di luar jam buka BEI.
  - `All Active Tickers` / `Tickers (CSV)`: Pilih semua saham aktif atau beberapa kode saja (mis. `BBCA,BBRI`).
  - `Interval (sec)`: Jika `0`, ambil sekali saja; jika > 0 (mis. `60`), polling berulang tiap 60 detik.
- **`migrate`**: Menjalankan migrasi skema tabel PostgreSQL.
- **`Recheck 0-row DONE entries`**: Memaksa aplikasi mengecek ulang saham yang sebelumnya tercatat selesai dengan 0 baris.
- **`Workers`**: Jumlah pekerja paralel yang mengambil data bersamaan (default `6`).
- **Panel Status di Bawah**: Menampilkan progres bar, kotak status tiap worker (`W1`, `W2`, dst.), log terminal secara *real-time*, dan tombol **Cancel** untuk menghentikan proses yang sedang berjalan.

### B. Capture Logs & Diagnostics (`/logs`)
Buku catatan permanen (`capture_logs`) untuk setiap percobaan pengambilan data per `(trade_date, ticker, data_type)`:
- **Status:**
  - `DONE`: Data berhasil diambil dan disimpan.
  - `PENDING`: Sudah dijadwalkan tetapi belum selesai diambil.
  - `FAILED`: Gagal (misalnya karena gangguan jaringan, rate-limit habis, atau saham tidak ditemukan).
- **Row Count (`Non-Zero` vs. `Zero`)**: Jumlah baris data yang didapat. Jika sebuah saham berstatus `DONE` dengan `0` baris, artinya saham tersebut memang **tidak ada transaksi sama sekali** pada hari itu (saham tidur/suspensi) — bukan error aplikasi.
- **Attempts & Captured At**: Berapa kali aplikasi mencoba mengambil data tersebut dan kapan terakhir berhasil.

### C. Master IDX Tickers (`/tickers`)
Daftar seluruh emiten BEI yang tersimpan di tabel `master_tickers`:
- Menampilkan **Ticker**, **Company Name** (nama resmi PT), **Listed Date** (tanggal pencatatan perdana / IPO di bursa), dan **Status** (`ACTIVE` / `INACTIVE`).
- Saham yang sudah *delisting* atau bukan ekuitas (sehingga Stockbit mengembalikan `HTTP 404`) akan otomatis diubah menjadi **`INACTIVE`** agar pengambilan data berikutnya berjalan lebih cepat tanpa membuang kuota.

### D. Stockbit Auth Token (`/token`)
Halaman untuk mengelola kredensial akses ke API Stockbit:
- **Panel Kiri (`Current Session Status`)**: Menunjukkan apakah token `ACTIVE` atau `EXPIRED`, keberadaan `Access Token` / `Refresh Token`, tanggal kedaluwarsa (`JWT Expires At`), dan sisa waktu (`Time Remaining`).
- **Panel Kanan (`Update Session Token`)**: Tempelkan `Access Token (JWT)` baru dari sesi Stockbit Anda lalu klik **Save Token to DB**. Perubahan langsung aktif di database tanpa perlu me-restart server web.

---

## 7. Contoh Alur Praktis Membaca Satu Saham (Untuk Pemula)

Jika Anda ingin mulai berlatih membaca data di dashboard ini, coba ikuti urutan sederhana berikut:

1. **Mulai di Dashboard (`/`)**: Lihat **Market Turnover** dan **Foreign Net Flow** untuk tahu apakah pasar hari ini sedang ramai dan asing sedang masuk atau keluar. Lalu lirik **Top Active Emitters** untuk melihat saham apa yang sedang ramai diperdagangkan.
2. **Cek Tren 30 Hari di Panel Emitter Trend**: Ketik kode sahamnya di kotak `Inspect`, lalu klik bergantian 3 tombol grafik:
   - **`Turnover & VWAP`**: Apakah harganya sedang tren naik atau turun? Apakah didukung nilai transaksi besar?
   - **`Top 5 Flow`**: Dalam beberapa hari terakhir, apakah 5 broker teratas lebih dominan membeli (akumulasi) atau menjual (distribusi)?
   - **`Foreign Flow`**: Apakah investor asing ikut masuk atau justru sedang jualan?
3. **Bedah Detail di Broker Summary (`/broksum`)**: Klik **`Open Broksum →`**. Perhatikan rasio jumlah `Buyers / Sellers`, lihat siapa 3–5 broker teratas di sisi pembeli dan penjual, dan bandingkan angka `Avg` mereka dengan harga saham saat ini.
4. **Cek Antrean di Order Book (`/orderbook`)** *(jika Anda mengambil snapshot saat jam bursa)*: Lihat `Spread` (jarak Bid dan Ask teratas) serta ketebalan antrean di tiap level harga untuk memahami kondisi likuiditas saat itu.
