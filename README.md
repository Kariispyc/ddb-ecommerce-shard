# Sistem E-Commerce Database Terdistribusi (3 Shard)

Aplikasi backend API Node.js/Express berbasis arsitektur database terdistribusi dengan 3 shard MySQL (`db_shard_0`, `db_shard_1`, `db_shard_2`).

## Fitur Utama
1. **Fragmentasi Horizontal (Sharding):** Tabel `customers` dan `orders` di-shard menggunakan metode modulo (`customer_id % ACTIVE_SHARDS`).
2. **Replikasi Tabel Referensi:** Tabel `products` direplikasi di ketiga shard untuk mempercepat operasi baca.
3. **Query Single-Shard:** `GET /customers/:id` (langsung menargetkan 1 shard).
4. **Query Scatter-Gather & Agregasi:** `GET /customers` (mengambil data seluruh shard secara paralel dengan `Promise.allSettled` dan menghitung `total_customers` serta `total_revenue`).
5. **Transaksi Lintas Shard (Pola Saga):** `POST /orders` mengurangi stok produk di Shard 0 dan menyimpan transaksi di shard tujuan pelanggan, dilengkapi *compensating transaction* jika terjadi kegagalan.

## Cara Menjalankan

### A. Menggunakan Docker Compose
```bash
docker compose up -d
npm install
node server.js