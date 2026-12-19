// Imports products from the old POS export (Products.csv, Categories.csv, Shops.csv).
//
// The old system kept a separate copy of every product for each shop. Here each product
// (same barcode + same name) becomes ONE row, with:
//   stock_levels  { "<branch name>": qty }       one entry per shop that had it (negatives kept)
//   price / cost  the price most shops charged
//   branch_prices { "<branch name>": { price, cost_price } }  only for shops that charged differently
// Products that share a barcode but have different names (small/large, flavours) stay separate,
// and the till asks which one when that barcode is scanned.
// Deleted rows (IsDeleted = 1) are left out. Products without a barcode get one: NTS + old ProductId.
//
// Dry run (default): does everything inside a transaction, prints the counts, then rolls back.
//   node scripts/import-legacy-products.js --dir "/path/to/csvs"
// Write it for real:
//   node scripts/import-legacy-products.js --dir "/path/to/csvs" --commit
// Options: --tenant 1 (default 1)   --products/--categories/--shops <file> to name files one by one
//          --out <folder> for the review reports (default: the --dir folder)   --reports-only (no database)
//          --allow-negative DZORWULU  shops (comma-separated words in the name) allowed to sell below zero,
//                                     as in the old system. Every other shop, the main shop included, is
//                                     set not to. Default: DZORWULU
require('dotenv').config({ path: require('path').join(__dirname, '..', '.env') });
const fs = require('fs');
const path = require('path');

const BRAND = 'NOVELTY THE SPARROW ENTERPRISE';
const SHOP_NAME_FALLBACK = { '3': `${BRAND} SHOP 3` };

function arg(name, def) {
    const i = process.argv.indexOf(`--${name}`);
    return i > -1 && process.argv[i + 1] && !process.argv[i + 1].startsWith('--') ? process.argv[i + 1] : def;
}
const flag = (name) => process.argv.includes(`--${name}`);

// Minimal RFC 4180 CSV reader. Every value stays a string, so barcodes keep their leading zeros.
function readCsv(file) {
    const text = fs.readFileSync(file, 'utf8').replace(/^\uFEFF/, '');
    const rows = [];
    let row = [], field = '', q = false;
    for (let i = 0; i < text.length; i++) {
        const c = text[i];
        if (q) {
            if (c === '"') { if (text[i + 1] === '"') { field += '"'; i++; } else q = false; }
            else field += c;
        } else if (c === '"') q = true;
        else if (c === ',') { row.push(field); field = ''; }
        else if (c === '\n' || c === '\r') {
            if (c === '\r' && text[i + 1] === '\n') i++;
            row.push(field); field = '';
            if (row.length > 1 || row[0] !== '') rows.push(row);
            row = [];
        } else field += c;
    }
    if (field !== '' || row.length) { row.push(field); rows.push(row); }
    const head = rows.shift().map(h => h.trim());
    return rows.map(r => Object.fromEntries(head.map((h, i) => [h, r[i] === undefined ? '' : r[i]])));
}

const clean = (s) => String(s || '').replace(/\s+/g, ' ').trim();
const num = (s) => { const n = Number(String(s).trim()); return Number.isFinite(n) ? n : 0; };
const money = (n) => Math.round(n * 100) / 100;
const csvCell = (v) => { const s = v === null || v === undefined ? '' : String(v); return /[",\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s; };
const writeCsv = (file, header, rows) => fs.writeFileSync(file, [header, ...rows].map(r => r.map(csvCell).join(',')).join('\n') + '\n');

// Most frequent value; ties go to the value on the most recently created row.
function mostCommon(rows, pick) {
    const counts = new Map();
    for (const r of rows) {
        const v = pick(r);
        const e = counts.get(v) || { n: 0, latest: '' };
        e.n++; if (r.DateCreated > e.latest) e.latest = r.DateCreated;
        counts.set(v, e);
    }
    return [...counts.entries()].sort((a, b) => b[1].n - a[1].n || (b[1].latest > a[1].latest ? 1 : -1))[0][0];
}

function buildPlan(files) {
    const categories = new Map(readCsv(files.categories).map(r => [clean(r.CategoryId), clean(r.Name) || 'UNKNOWN']));
    const shops = new Map(readCsv(files.shops).map(r => [clean(r.ShopId), {
        id: clean(r.ShopId),
        name: clean(r.Description) || SHOP_NAME_FALLBACK[clean(r.ShopId)] || `${BRAND} SHOP ${clean(r.ShopId)}`,
        address: clean(r.Address), phone: clean(r.PhoneNumber)
    }]));

    const all = readCsv(files.products);
    const live = all.filter(r => clean(r.IsDeleted) !== '1');
    const groups = new Map();
    for (const r of live) {
        if (!shops.has(clean(r.ShopId))) throw new Error(`Product ${r.ProductId} uses ShopId ${r.ShopId}, which is not in the shops file`);
        const key = `${clean(r.Code)}\u0000${clean(r.Name).toUpperCase()}`;
        if (!groups.has(key)) groups.set(key, []);
        groups.get(key).push(r);
    }

    const products = [], dupRows = [], generated = [], corrupt = [];
    // -2147483648 is the smallest whole number the old system could store: a broken counter, not a stock count.
    // It is imported as 0 and listed in review-corrupt-stock.csv. Every other negative is kept as it is.
    const CORRUPT_QTY = -2147483648;
    for (const r of live) if (num(r.Quantity) === CORRUPT_QTY) { corrupt.push([clean(r.Code), clean(r.Name), shops.get(clean(r.ShopId)).name, r.Quantity]); r.Quantity = '0'; }
    for (const rows of groups.values()) {
        rows.sort((a, b) => num(a.ProductId) - num(b.ProductId));
        const first = rows[0];
        let barcode = clean(first.Code);
        if (!barcode) { barcode = `NTS${String(num(first.ProductId)).padStart(6, '0')}`; generated.push([barcode, clean(first.Name)]); }

        const byShop = new Map();
        for (const r of rows) {
            const s = clean(r.ShopId);
            if (!byShop.has(s)) byShop.set(s, []);
            byShop.get(s).push(r);
        }
        // Per shop: stock adds up duplicate rows; the price is the one on the newest row.
        const shopVals = [...byShop.entries()].map(([s, rs]) => {
            const newest = rs.reduce((a, b) => (b.DateCreated > a.DateCreated ? b : a));
            if (rs.length > 1) dupRows.push([barcode, clean(first.Name), shops.get(s).name, rs.length, rs.map(r => r.ProductId).join(' '), rs.map(r => r.Quantity).join(' + ')]);
            return { shop: shops.get(s).name, qty: rs.reduce((t, r) => t + num(r.Quantity), 0), price: money(num(newest.Price)), cost: money(num(newest.CostPrice)), DateCreated: newest.DateCreated };
        });
        const price = mostCommon(shopVals, v => v.price);
        const cost = mostCommon(shopVals, v => v.cost);
        const stockLevels = {}, branchPrices = {};
        for (const v of shopVals) {
            stockLevels[v.shop] = v.qty;
            if (v.price !== price || v.cost !== cost) branchPrices[v.shop] = { price: v.price, cost_price: v.cost };
        }
        products.push({
            barcode,
            name: clean(first.Name),
            category: categories.get(mostCommon(rows, r => clean(r.CategoryId))) || 'UNKNOWN',
            price, cost_price: cost,
            reorder_level: Math.max(0, Math.round(num(mostCommon(rows, r => clean(r.ReorderLevel))))),
            stock: Object.values(stockLevels).reduce((a, b) => a + b, 0),
            stock_levels: stockLevels,
            branch_prices: branchPrices,
            not_for_selling: rows.some(r => clean(r.IsDiscontinued) === '1'),
            created_at: rows.map(r => r.DateCreated).sort()[0].slice(0, 23) || null,
            shopVals
        });
    }
    return { categories, shops, all, live, products, dupRows, generated, corrupt };
}

function writeReports(plan, outDir) {
    fs.mkdirSync(outDir, { recursive: true });
    const byBarcode = new Map();
    for (const p of plan.products) {
        if (!byBarcode.has(p.barcode)) byBarcode.set(p.barcode, []);
        byBarcode.get(p.barcode).push(p);
    }
    const shared = [...byBarcode.entries()].filter(([, ps]) => ps.length > 1)
        .flatMap(([bc, ps]) => ps.map(p => [bc, ps.length, p.name, p.category, p.price]));
    const below = [], zero = [], differing = [];
    for (const p of plan.products) for (const v of p.shopVals) {
        if (v.price === 0) zero.push([p.barcode, p.name, v.shop, v.cost, v.price]);
        else if (v.price < v.cost) below.push([p.barcode, p.name, v.shop, v.cost, v.price, money(v.price - v.cost)]);
    }
    for (const p of plan.products) for (const [shop, bp] of Object.entries(p.branch_prices)) differing.push([p.barcode, p.name, p.price, p.cost_price, shop, bp.price, bp.cost_price]);

    const files = {
        'review-shared-barcodes.csv': [['Barcode', 'Products on this barcode', 'Product name', 'Category', 'Price'], shared],
        'review-merged-duplicates.csv': [['Barcode', 'Product name', 'Shop', 'Rows merged', 'Old ProductIds', 'Quantities added'], plan.dupRows],
        'review-below-cost.csv': [['Barcode', 'Product name', 'Shop', 'Cost price', 'Selling price', 'Loss per unit'], below],
        'review-zero-price.csv': [['Barcode', 'Product name', 'Shop', 'Cost price', 'Selling price'], zero],
        'review-branch-prices.csv': [['Barcode', 'Product name', 'Base price', 'Base cost', 'Shop', 'Shop price', 'Shop cost'], differing],
        'review-new-barcodes.csv': [['New barcode', 'Product name'], plan.generated],
        'review-corrupt-stock.csv': [['Barcode', 'Product name', 'Shop', 'Old quantity (imported as 0)'], plan.corrupt]
    };
    for (const [f, [h, rows]] of Object.entries(files)) writeCsv(path.join(outDir, f), h, rows);
    return Object.fromEntries(Object.entries(files).map(([f, [, rows]]) => [f, rows.length]));
}

async function columnsOf(client, table) {
    const r = await client.query(`SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1`, [table]);
    return new Set(r.rows.map(x => x.column_name));
}

async function importPlan(plan, tenantId, commit) {
    const connStr = String(process.env.DATABASE_URL || '').trim().replace(/^["']|["']$/g, '');
    if (!connStr) throw new Error('DATABASE_URL is not configured in .env');
    const { Pool } = require('pg');
    // Same TLS rule as server.js
    const sslSetting = String(process.env.DB_SSL || '').trim().toLowerCase(); // same rule as server.js
    const ssl = sslSetting === 'false' ? false
        : (sslSetting === 'true' || process.env.NODE_ENV === 'production' || connStr.includes('supabase')) ? { rejectUnauthorized: false } : false;
    const adminPool = new Pool({ connectionString: connStr.replace(/[?&]sslmode=[^&]*/g, ''), ssl, max: 1, connectionTimeoutMillis: 15000 });
    const client = await adminPool.connect();
    const summary = {};
    try {
        await client.query('BEGIN');
        // The same columns the app's start-up adds (routes/schema.js), in case the new version has not started yet
        await client.query(`ALTER TABLE products ADD COLUMN IF NOT EXISTS branch_prices JSONB DEFAULT '{}'::jsonb`);
        await client.query(`ALTER TABLE branches ADD COLUMN IF NOT EXISTS allow_negative_stock BOOLEAN`);
        await client.query(`UPDATE branches SET allow_negative_stock = (is_main = TRUE) WHERE allow_negative_stock IS NULL`);

        // Branches: reuse one that already exists for the location, else create it.
        const bCols = await columnsOf(client, 'branches');
        const existing = (await client.query(
            `SELECT id, name, location FROM branches WHERE ${bCols.has('tenant_id') ? 'COALESCE(tenant_id, 1) = $1' : '$1::int IS NOT NULL'}${bCols.has('deleted_at') ? ' AND deleted_at IS NULL' : ''}`,
            [tenantId])).rows;
        // Keep the id counter ahead of existing rows (rows added with explicit ids leave it behind).
        await client.query(`SELECT setval(pg_get_serial_sequence('branches', 'id'), COALESCE((SELECT MAX(id) FROM branches), 0) + 1, false)`);
        await client.query(`SELECT setval(pg_get_serial_sequence('categories', 'id'), COALESCE((SELECT MAX(id) FROM categories), 0) + 1, false)`);
        await client.query(`SELECT setval(pg_get_serial_sequence('products', 'id'), COALESCE((SELECT MAX(id) FROM products), 0) + 1, false)`);
        const rename = new Map();
        summary.branches = [];
        for (const shop of plan.shops.values()) {
            const loc = shop.name.replace(BRAND, '').replace(/^[\s-]+/, '').trim().toLowerCase();
            const hit = existing.find(b => clean(b.name).toLowerCase() === shop.name.toLowerCase())
                || existing.find(b => loc && clean(b.name).toLowerCase().endsWith(loc) && clean(b.name).toLowerCase().includes('sparrow'));
            if (hit) { rename.set(shop.name, hit.name); summary.branches.push(`${shop.name} -> existing branch "${hit.name}"`); continue; }
            const cols = ['name', 'location'], vals = [shop.name, shop.address || shop.name];
            if (bCols.has('phone')) { cols.push('phone'); vals.push(shop.phone || null); }
            if (bCols.has('tenant_id')) { cols.push('tenant_id'); vals.push(tenantId); }
            if (bCols.has('status')) { cols.push('status'); vals.push('Active'); }
            if (bCols.has('is_main')) { cols.push('is_main'); vals.push(false); }
            await client.query(`INSERT INTO branches (${cols.join(', ')}) VALUES (${cols.map((_, i) => `$${i + 1}`).join(', ')})`, vals);
            rename.set(shop.name, shop.name);
            summary.branches.push(`${shop.name} -> new branch`);
        }
        // Branches that may sell into negative stock (only Dzorwulu did in the old system).
        const negWords = String(arg('allow-negative', 'DZORWULU')).split(',').map(w => w.trim().toLowerCase()).filter(Boolean);
        summary.allowNegativeStock = [];
        const allBranches = (await client.query(`SELECT id, name FROM branches${bCols.has('deleted_at') ? ' WHERE deleted_at IS NULL' : ''}`)).rows;
        for (const b of allBranches) {
            const allow = negWords.some(w => String(b.name).toLowerCase().includes(w));
            await client.query('UPDATE branches SET allow_negative_stock = $1 WHERE id = $2', [allow, b.id]);
            if (allow) summary.allowNegativeStock.push(b.name);
        }
        summary.cannotSellBelowZero = allBranches.filter(b => !summary.allowNegativeStock.includes(b.name)).map(b => b.name);
        const mapKeys = (o) => Object.fromEntries(Object.entries(o).map(([k, v]) => [rename.get(k) || k, v]));

        // Categories
        const cCols = await columnsOf(client, 'categories');
        let catNew = 0;
        for (const name of new Set(plan.products.map(p => p.category))) {
            const found = await client.query(
                `SELECT 1 FROM categories WHERE LOWER(TRIM(name)) = LOWER($1)${cCols.has('tenant_id') ? ' AND COALESCE(tenant_id, 1) = $2' : ' AND $2::int IS NOT NULL'} LIMIT 1`, [name, tenantId]);
            if (found.rows.length) continue;
            if (cCols.has('tenant_id')) await client.query('INSERT INTO categories (name, tenant_id) VALUES ($1, $2)', [name, tenantId]);
            else await client.query('INSERT INTO categories (name) VALUES ($1)', [name]);
            catNew++;
        }
        summary.categoriesCreated = catNew;

        // Products already in the database (same barcode + name) are left untouched.
        const have = new Set((await client.query(
            `SELECT barcode, UPPER(REGEXP_REPLACE(TRIM(name), '\\s+', ' ', 'g')) AS n FROM products WHERE COALESCE(tenant_id, 1) = $1 AND deleted_at IS NULL`, [tenantId]
        )).rows.map(r => `${r.barcode}\u0000${r.n}`));
        const todo = plan.products.filter(p => !have.has(`${p.barcode}\u0000${p.name.toUpperCase()}`));
        summary.alreadyInDatabase = plan.products.length - todo.length;

        const pCols = await columnsOf(client, 'products');
        const allCols = ['tenant_id', 'barcode', 'name', 'category', 'price', 'cost_price', 'reorder_level', 'stock', 'stock_levels', 'branch_prices', 'not_for_selling', 'track_batch', 'track_expiry', 'created_at'];
        const keep = allCols.map(c => pCols.has(c));
        const cols = allCols.filter((_, i) => keep[i]);
        const BATCH = 500;
        for (let i = 0; i < todo.length; i += BATCH) {
            const chunk = todo.slice(i, i + BATCH);
            const params = [];
            const tuples = chunk.map(p => {
                const v = [tenantId, p.barcode, p.name, p.category, p.price, p.cost_price, p.reorder_level, p.stock,
                    JSON.stringify(mapKeys(p.stock_levels)), JSON.stringify(mapKeys(p.branch_prices)), p.not_for_selling, false, false, p.created_at].filter((_, j) => keep[j]);
                const start = params.length;
                params.push(...v);
                return `(${v.map((_, j) => `$${start + j + 1}`).join(', ')})`;
            });
            await client.query(`INSERT INTO products (${cols.join(', ')}) VALUES ${tuples.join(', ')}`, params);
        }
        summary.productsInserted = todo.length;
        await client.query(commit ? 'COMMIT' : 'ROLLBACK');
        summary.committed = commit;
        return summary;
    } catch (e) {
        await client.query('ROLLBACK').catch(() => {});
        throw e;
    } finally {
        client.release();
        await adminPool.end().catch(() => {});
    }
}

async function main() {
    const dir = arg('dir', process.cwd());
    const pick = (opt, pattern) => {
        const given = arg(opt);
        if (given) return path.resolve(given);
        const f = fs.readdirSync(dir).find(n => pattern.test(n));
        if (!f) throw new Error(`No ${opt} file found in ${dir} (pass --${opt} <file>)`);
        return path.join(dir, f);
    };
    const files = { products: pick('products', /products.*\.csv$/i), categories: pick('categories', /categor.*\.csv$/i), shops: pick('shops', /shops?.*\.csv$/i) };
    const tenantId = parseInt(arg('tenant', '1'), 10);
    const plan = buildPlan(files);
    const reports = writeReports(plan, path.resolve(arg('out', dir)));

    const multiShop = plan.products.filter(p => Object.keys(p.branch_prices).length).length;
    console.log(`Old rows: ${plan.all.length} (deleted, left out: ${plan.all.length - plan.live.length})`);
    console.log(`Products after merging shop copies: ${plan.products.length}`);
    console.log(`  with a shop-specific price: ${multiShop}`);
    console.log(`  with negative stock in a shop: ${plan.products.filter(p => Object.values(p.stock_levels).some(q => q < 0)).length}`);
    console.log(`  given a new barcode (had none): ${plan.generated.length}`);
    console.log(`Shops: ${[...plan.shops.values()].map(s => s.name).join(' | ')}`);
    console.log('Review files written:', reports);
    if (flag('reports-only')) return;

    const summary = await importPlan(plan, tenantId, flag('commit'));
    console.log('Database:', JSON.stringify(summary, null, 2));
    if (!summary.committed) console.log('\nDRY RUN: nothing was saved. Run again with --commit to import.');
}

if (require.main === module) {
    main().catch(e => { console.error('Import failed:', e.message); process.exit(1); });
}
module.exports = { buildPlan, readCsv };
