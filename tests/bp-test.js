// Shop prices, selling below zero, shared barcodes, and the old-POS import (scripts/import-legacy-products.js)
const fs = require('fs'), os = require('os'), path = require('path');
const { execFileSync } = require('child_process');
const { Client } = require('pg');
const bcrypt = require('bcryptjs');
const B = 'http://127.0.0.1:5099'; let fails = 0;
const ok = (name, cond, extra = '') => { if (!cond) fails++; console.log((cond ? 'PASS ' : 'FAIL ') + name + (cond ? '' : ' ' + extra)); };
const req = async (t, m, p, b) => { const r = await fetch(B + p, { method: m, headers: { 'Content-Type': 'application/json', ...(t && { Authorization: 'Bearer ' + t }) }, body: b && JSON.stringify(b), redirect: 'manual' }); let j = {}; try { j = await r.json(); } catch { } return { s: r.status, j }; };
const login = async e => (await req(null, 'POST', '/login', { email: e, password: 'secret123' })).j.token;
// Only ever the throwaway test database: the import writes to whatever DATABASE_URL names
const DB = process.env.TEST_DB_URL || 'postgres://app_owner@127.0.0.1:55432/pos';
if (!['127.0.0.1', 'localhost'].includes(new URL(DB).hostname)) throw new Error('bp-test only runs against a database on this computer');
const LEGON = 'NOVELTY THE SPARROW ENTERPRISE -LEGON', DZ = 'NOVELTY THE SPARROW ENTERPRISE -DZORWULU';

(async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'legacy-'));
  fs.writeFileSync(path.join(dir, 'Shops.csv'), `ShopId,Description,Address,PhoneNumber,IsDeleted,CompanyId\n1,${LEGON},CENTRAL CAFETERIA,0550000000,0,1\n2,${DZ},DZORWULU,0500000000,0,1\n3,,,,1,1\n`);
  fs.writeFileSync(path.join(dir, 'Categories.csv'), 'CategoryId,Name\n1,UNKNOWN\n2,"GROCERY "\n');
  const row = (id, code, name, qty, cost, price, del, cat, shop, date = '2022-08-05 09:44:39.47') => `${id},${code},${name},${qty},${cost},${price},0,${del},10,${date},${cat},${shop}`;
  fs.writeFileSync(path.join(dir, 'Products.csv'), ['ProductId,Code,Name,Quantity,CostPrice,Price,IsDiscontinued,IsDeleted,ReorderLevel,DateCreated,CategoryId,ShopId',
    row(1, '9001', 'MUSHROOMS 400G', 10, 7, 15, 0, 2, 1), row(2, '9001', 'MUSHROOMS 400G', 10, 7, 20, 0, 2, 2), row(3, '9001', 'MUSHROOMS 400G', 5, 7, 15, 0, 2, 3),
    row(4, '9002', 'PEPSI CAN', 10, 5, 6, 0, 2, 1), row(5, '9002', 'PEPSI CAN', 10, 5, 6, 0, 2, 2),
    row(6, '9002', 'PEPSI TRAY', 3, 120, 140, 0, 2, 1), row(7, '9002', 'PEPSI TRAY', 3, 120, 140, 0, 2, 2),
    row(8, '9003', 'NEGATIVE ITEM', -2, 8, 10, 0, 1, 1), row(9, '9003', 'NEGATIVE ITEM', -4, 8, 10, 0, 1, 2),
    row(10, '', 'LOOSE SUGAR', 1, 4, 5, 0, 2, 1),
    row(11, '9004', 'SOAP', 2, 3, 4, 0, 1, 2), row(12, '9004', 'SOAP', 3, 3, 4, 0, 1, 2, '2023-01-01 10:00:00.00'),
    row(13, '9005', 'GONE ITEM', 9, 1, 2, 1, 1, 1)].join('\n') + '\n');

  const run = args => execFileSync(process.execPath, ['scripts/import-legacy-products.js', '--dir', dir, ...args], { cwd: path.join(__dirname, '..'), env: { ...process.env, DATABASE_URL: DB, NODE_ENV: 'test' }, encoding: 'utf8' });
  let out = run([]);
  ok('dry run saves nothing', /DRY RUN/.test(out) && /"productsInserted": 6/.test(out), out.slice(-600));
  const db = new Client({ connectionString: DB }); await db.connect();
  ok('dry run left the database alone', Number((await db.query("SELECT COUNT(*) n FROM products WHERE barcode LIKE '900%'")).rows[0].n) === 0);
  out = run(['--commit']);
  ok('import adds 6 products (shop copies merged, deleted left out)', /"productsInserted": 6/.test(out), out.slice(-600));
  ok('running it again adds nothing', /"productsInserted": 0/.test(run(['--commit'])));

  const p = async name => (await db.query('SELECT * FROM products WHERE name = $1', [name])).rows[0];
  const mush = await p('MUSHROOMS 400G'), can = await p('PEPSI CAN'), tray = await p('PEPSI TRAY'), neg = await p('NEGATIVE ITEM'), sugar = await p('LOOSE SUGAR'), soap = await p('SOAP');
  ok('stock kept per shop, shop 3 named', mush.stock_levels[LEGON] === 10 && mush.stock_levels[DZ] === 10 && mush.stock_levels['NOVELTY THE SPARROW ENTERPRISE SHOP 3'] === 5, JSON.stringify(mush.stock_levels));
  ok('price most shops charged, Dzorwulu keeps its own', Number(mush.price) === 15 && Number(mush.branch_prices[DZ].price) === 20 && !mush.branch_prices[LEGON], JSON.stringify(mush.branch_prices));
  ok('negative stock imported as it is', neg.stock_levels[DZ] === -4 && neg.stock_levels[LEGON] === -2);
  ok('duplicate rows in one shop are added up', soap.stock_levels[DZ] === 5);
  ok('product without a barcode gets one', sugar.barcode === 'NTS000010', sugar.barcode);
  ok('category name trimmed', mush.category === 'GROCERY', mush.category);
  const flags = Object.fromEntries((await db.query('SELECT name, allow_negative_stock FROM branches')).rows.map(r => [r.name, r.allow_negative_stock]));
  ok('only Dzorwulu may sell below zero', flags[DZ] === true && flags[LEGON] === false && Object.values(flags).filter(Boolean).length === 1, JSON.stringify(flags));

  const shop = async name => (await db.query('SELECT id FROM branches WHERE name = $1', [name])).rows[0].id;
  const hash = await bcrypt.hash('secret123', 8);
  for (const [email, role, br] of [['dz@a.com', 'cashier', DZ], ['dzm@a.com', 'manager', DZ], ['lg@a.com', 'cashier', LEGON]])
    await db.query("INSERT INTO users (name,email,password,role,store_id,store_location,status) VALUES ($1,$1,$2,$3,$4,$5,'Active')", [email, hash, role, await shop(br), br]);
  const dz = await login('dz@a.com'), dzm = await login('dzm@a.com'), lg = await login('lg@a.com'), admin = await login('admin@a.com');

  const tillPrice = async (t, id) => { const r = await req(t, 'GET', '/api/products/full?limit=all'); return (Array.isArray(r.j) ? r.j : []).find(x => x.id === id); };
  ok('Dzorwulu till shows its own price', Number((await tillPrice(dz, mush.id))?.price) === 20);
  ok('Legon till shows the normal price', Number((await tillPrice(lg, mush.id))?.price) === 15);
  ok('admin sees the normal price', Number((await tillPrice(admin, mush.id))?.price) === 15);
  const seen = await tillPrice(dz, mush.id);
  ok('cashiers do not see any cost', seen && seen.cost_price === undefined && seen.base_cost_price === undefined && JSON.stringify(seen).indexOf('cost') === -1, JSON.stringify(seen));

  const sell = (t, prod, qty, total) => req(t, 'POST', '/api/transactions', { items: [{ id: prod.id, barcode: prod.barcode, name: prod.name, qty }], total, paymentMethod: 'cash', status: 'completed' });
  let r = await sell(dz, mush, 2, 30);
  ok('Dzorwulu sale at the normal price is refused', r.s === 422, JSON.stringify(r));
  r = await sell(dz, mush, 2, 40);
  ok('Dzorwulu sells at its own price', r.s === 200 && r.j.total === 40, JSON.stringify(r));
  ok('Dzorwulu stock goes down, Legon untouched', (await p('MUSHROOMS 400G')).stock_levels[DZ] === 8 && (await p('MUSHROOMS 400G')).stock_levels[LEGON] === 10);
  r = await sell(lg, mush, 1, 15); ok('Legon sells at the normal price', r.s === 200, JSON.stringify(r));

  r = await sell(dz, tray, 1, 140);
  ok('shared barcode: the picked product is sold', r.s === 200 && (await p('PEPSI TRAY')).stock_levels[DZ] === 2 && (await p('PEPSI CAN')).stock_levels[DZ] === 10, JSON.stringify(r));

  ok('Dzorwulu till may sell below zero', (await req(dz, 'GET', '/api/session')).j.user.can_sell_negative === true);
  ok('Legon till may not', (await req(lg, 'GET', '/api/session')).j.user.can_sell_negative === false);
  ok('main shop no longer may (admins follow it)', (await req(admin, 'GET', '/api/session')).j.user.can_sell_negative === false);
  r = await sell(dz, neg, 1, 10); ok('Dzorwulu sells below zero', r.s === 200 && (await p('NEGATIVE ITEM')).stock_levels[DZ] === -5, JSON.stringify(r));
  r = await sell(lg, neg, 1, 10); ok('Legon cannot sell below zero', r.s === 409, JSON.stringify(r));

  const body = (prod, price) => ({ barcode: prod.barcode, name: prod.name, category: prod.category, price, cost_price: 7, selling_unit: 'Unit', packaging_unit: 'Box', conversion_rate: 1, reorder_level: 10, stock_levels: (prod.stock_levels) });
  r = await req(dzm, 'PUT', '/api/products/' + mush.id, body(await p('MUSHROOMS 400G'), 22));
  let m = await p('MUSHROOMS 400G');
  ok('Dzorwulu manager changes only Dzorwulu price', r.s === 200 && Number(m.price) === 15 && Number(m.branch_prices[DZ].price) === 22, r.s + ' ' + m.price + ' ' + JSON.stringify(m.branch_prices));
  r = await req(admin, 'PUT', '/api/products/' + mush.id, body(m, 16));
  m = await p('MUSHROOMS 400G');
  ok('admin changes the normal price, Dzorwulu keeps its own', r.s === 200 && Number(m.price) === 16 && Number(m.branch_prices[DZ].price) === 22, r.s + ' ' + m.price);

  await db.end();
  console.log('failures ' + fails);
  process.exit(fails ? 1 : 0);
})().catch(e => { console.log('FAIL crashed ' + (e.stack || e.message)); console.log('failures 1'); process.exit(1); });
