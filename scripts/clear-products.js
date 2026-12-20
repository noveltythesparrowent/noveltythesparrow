// Removes every product, with the stock and price records that belong to products, so the product
// import can be run again. Users, customers, shops, settings and the business-portal account stay.
// Sales already recorded keep their receipts (they hold their own copy of what was sold).
//
// Before deleting, every product row is saved to a file (backup-products-<date>.json in --out),
// so nothing is lost for good.
//   node scripts/clear-products.js                 dry run: shows what would go, deletes nothing
//   node scripts/clear-products.js --commit        saves the backup, then deletes
//   --out <folder>  where the backup goes (default: legacy-import)
require('dotenv').config({ path: require('path').join(__dirname, '..', '.env') });
const fs = require('fs');
const path = require('path');
const { Client } = require('pg');

// Stock and price records that only make sense with the products they point at
const PRODUCT_RECORDS = ['company_prices', 'product_batches', 'shelf_inventory', 'shelf_movements', 'reorder_alerts',
    'product_performance', 'price_list_items', 'pricelist_entries', 'inventory_audit_log', 'stock_adjustments',
    'stock_take_items', 'stock_transfer_items'];
const arg = (name, def) => { const i = process.argv.indexOf(`--${name}`); return i > -1 && process.argv[i + 1] && !process.argv[i + 1].startsWith('--') ? process.argv[i + 1] : def; };

(async () => {
    const commit = process.argv.includes('--commit');
    const connStr = String(process.env.DATABASE_URL || '').trim().replace(/^["']|["']$/g, '');
    if (!connStr) throw new Error('No DATABASE_URL in .env');
    const sslSetting = String(process.env.DB_SSL || '').trim().toLowerCase(); // same rule as server.js
    const ssl = sslSetting === 'false' ? false
        : (sslSetting === 'true' || process.env.NODE_ENV === 'production' || connStr.includes('supabase')) ? { rejectUnauthorized: false } : false;
    const db = new Client({ connectionString: connStr.replace(/[?&]sslmode=[^&]*/g, ''), ssl, connectionTimeoutMillis: 15000 });
    await db.connect();
    try {
        const exists = new Set((await db.query(`SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'`)).rows.map(r => r.table_name));
        const count = async t => Number((await db.query(`SELECT COUNT(*) n FROM "${t}"`)).rows[0].n);
        const products = await count('products');
        const sales = exists.has('transactions') ? await count('transactions') : 0;
        console.log(`\nProducts: ${products}`);
        const plan = [];
        for (const t of PRODUCT_RECORDS) if (exists.has(t)) { const n = await count(t); if (n) plan.push([t, n]); }
        for (const [t, n] of plan) console.log(`  + ${t}: ${n} rows`);
        console.log(`Kept: users, customers, shops, settings, business-portal account, categories${sales ? `, and ${sales} recorded sales (their receipts keep what was sold)` : ''}`);
        if (!commit) { console.log('\nDRY RUN: nothing was deleted. Run again with --commit to save a backup and delete.'); return; }

        const outDir = path.resolve(arg('out', 'legacy-import'));
        fs.mkdirSync(outDir, { recursive: true });
        const file = path.join(outDir, `backup-products-${new Date().toISOString().replace(/[:T]/g, '-').slice(0, 16)}.json`);
        const rows = (await db.query('SELECT * FROM products ORDER BY id')).rows;
        fs.writeFileSync(file, JSON.stringify(rows));
        console.log(`\nBackup: ${rows.length} products saved to ${file}`);

        await db.query('BEGIN');
        for (const [t] of plan) await db.query(`DELETE FROM "${t}"`);
        // Anything else still pointing at a product would stop the delete: say what it is
        const blockers = (await db.query(`
            SELECT c.conrelid::regclass::text AS t FROM pg_constraint c
            WHERE c.contype = 'f' AND c.confrelid = 'products'::regclass`)).rows.map(r => r.t);
        for (const t of blockers) {
            const n = await count(t.replace(/^public\./, '').replace(/"/g, ''));
            if (n) throw new Error(`${t} still has ${n} rows that point at products; nothing was deleted`);
        }
        const done = await db.query('DELETE FROM products');
        await db.query('COMMIT');
        console.log(`Deleted ${done.rowCount} products${plan.length ? ' and their ' + plan.map(([t, n]) => `${n} ${t}`).join(', ') : ''}.`);
        console.log('Run the product import again to load them fresh.');
    } catch (e) {
        await db.query('ROLLBACK').catch(() => {});
        throw e;
    } finally {
        await db.end();
    }
})().catch(e => { console.error('Clearing products failed:', e.message); process.exit(1); });
