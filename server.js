const express = require('express');
const mysql = require('mysql2/promise');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static('public'));

// Jumlah shard aktif: bisa diubah lewat env ACTIVE_SHARDS=1, 2, atau 3 untuk benchmark
const ACTIVE_SHARDS = parseInt(process.env.ACTIVE_SHARDS || '3', 10);

const pools = [
  mysql.createPool({ host: '127.0.0.1', user: 'root', password: '', database: 'db_shard_0', connectionLimit: 10 }),
  mysql.createPool({ host: '127.0.0.1', user: 'root', password: '', database: 'db_shard_1', connectionLimit: 10 }),
  mysql.createPool({ host: '127.0.0.1', user: 'root', password: '', database: 'db_shard_2', connectionLimit: 10 })
];

const getShardIndex = (id) => Number(id) % ACTIVE_SHARDS;

// 1. Single-Shard Query: GET /customers/:id
app.get('/customers/:id', async (req, res) => {
  const id = parseInt(req.params.id, 10);
  const shardIdx = getShardIndex(id);
  try {
    const [rows] = await pools[shardIdx].query('SELECT * FROM customers WHERE id = ?', [id]);
    if (rows.length === 0) return res.status(404).json({ error: 'Customer tidak ditemukan', shard: shardIdx });
    res.json({ shard: shardIdx, data: rows[0] });
  } catch (err) {
    res.status(503).json({ error: `Shard ${shardIdx} gagal diakses`, detail: err.message });
  }
});

// 2. Scatter-Gather + Agregasi Lintas Shard: GET /customers
app.get('/customers', async (req, res) => {
  const activePools = pools.slice(0, ACTIVE_SHARDS);
  const results = await Promise.allSettled(
    activePools.map((pool, idx) =>
      pool.query('SELECT * FROM customers').then(([rows]) => ({ shard: idx, rows }))
    )
  );

  const customers = [];
  const failedShards = [];
  results.forEach((r, idx) => {
    if (r.status === 'fulfilled') {
      r.value.rows.forEach((row) => customers.push({ ...row, shard: r.value.shard }));
    } else {
      failedShards.push(idx);
    }
  });

  const totalRevenue = customers.reduce((sum, c) => sum + Number(c.total_spent || 0), 0);

  res.json({
    active_shards: ACTIVE_SHARDS,
    failed_shards: failedShards,
    total_customers: customers.length,
    total_revenue: totalRevenue,
    data: customers
  });
});

// 3. Tabel Replikasi (Global Read): GET /products
app.get('/products', async (req, res) => {
  for (let i = 0; i < ACTIVE_SHARDS; i++) {
    try {
      const [rows] = await pools[i].query('SELECT * FROM products');
      return res.json({ source_shard: i, data: rows });
    } catch (_) {
      continue;
    }
  }
  res.status(503).json({ error: 'Semua shard produk tidak tersedia' });
});

// 4. Transaksi Lintas Shard (Pola Saga + Kompensasi): POST /orders
app.post('/orders', async (req, res) => {
  const { customer_id, product_id, qty } = req.body;
  const orderShard = getShardIndex(customer_id);
  const productShard = 0; // Sumber otoritatif stok produk di Shard 0

  try {
    // Langkah Saga 1: Kurangi stok di Shard 0
    const [prodRows] = await pools[productShard].query('SELECT * FROM products WHERE id = ?', [product_id]);
    if (prodRows.length === 0) return res.status(404).json({ error: 'Produk tidak ditemukan' });
    const product = prodRows[0];
    if (product.stock < qty) return res.status(400).json({ error: 'Stok tidak mencukupi' });

    await pools[productShard].query('UPDATE products SET stock = stock - ? WHERE id = ?', [qty, product_id]);
    const totalPrice = product.price * qty;

    try {
      // Langkah Saga 2: Simpan order & update total_spent di Shard tujuan customer
      await pools[orderShard].query(
        'INSERT INTO orders (customer_id, product_id, qty, total_price, status) VALUES (?, ?, ?, ?, ?)',
        [customer_id, product_id, qty, totalPrice, 'SUCCESS']
      );
      await pools[orderShard].query(
        'UPDATE customers SET total_spent = total_spent + ? WHERE id = ?',
        [totalPrice, customer_id]
      );
      res.json({
        status: 'SAGA_COMMITTED',
        product_shard: productShard,
        order_shard: orderShard,
        total_price: totalPrice
      });
    } catch (step2Err) {
      // Compensating Transaction: Kembalikan stok di Shard 0 jika Langkah 2 gagal
      await pools[productShard].query('UPDATE products SET stock = stock + ? WHERE id = ?', [qty, product_id]);
      res.status(500).json({
        status: 'SAGA_COMPENSATED',
        message: 'Order gagal di shard tujuan, stok di Shard 0 telah dikembalikan',
        detail: step2Err.message
      });
    }
  } catch (err) {
    res.status(500).json({ status: 'SAGA_FAILED', detail: err.message });
  }
});

app.listen(3000, () => {
  console.log(`Server DDB E-Commerce berjalan di http://localhost:3000 (${ACTIVE_SHARDS} shard aktif)`);
});