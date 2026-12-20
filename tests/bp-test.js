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
  // The test database starts with sample products: the import refuses until they are cleared
  ok('import refuses while other products are there', /clear-products/.test((() => { try { return run([]); } catch (e) { return String(e.stderr || e.stdout); } })()));
  const clear = execFileSync(process.execPath, ['scripts/clear-products.js', '--commit', '--out', dir], { cwd: path.join(__dirname, '..'), env: { ...process.env, DATABASE_URL: DB, NODE_ENV: 'test' }, encoding: 'utf8' });
  ok('clear-products backs up then deletes', /Backup: \d+ products saved/.test(clear) && /Deleted \d+ products/.test(clear), clear.slice(-300));
  let out = run([]);
  ok('dry run saves nothing', /DRY RUN/.test(out), out.slice(-600));
  const db = new Client({ connectionString: DB }); await db.connect();
  ok('dry run left the database alone', Number((await db.query("SELECT COUNT(*) n FROM products WHERE barcode LIKE '900%'")).rows[0].n) === 0);
  out = run(['--commit']);
  ok('import adds one product per row (deleted row too, hidden)', /"deletedRowsImportedHidden": 1/.test(out) && Number((await db.query('SELECT COUNT(*) n FROM products WHERE legacy_id IS NOT NULL')).rows[0].n) === 13, out.slice(-700));
  ok('running it again adds nothing', Number((await db.query('SELECT COUNT(*) n FROM products WHERE legacy_id IS NOT NULL')).rows[0].n) === 13 && /"alreadyInDatabase": 13/.test(run(['--commit'])));

  const prow = async id => (await db.query('SELECT * FROM products WHERE legacy_id = $1', [id])).rows[0];
  const mushLg = await prow(1), mushDz = await prow(2), mush3 = await prow(3), canDz = await prow(5), trayDz = await prow(7);
  const negLg = await prow(8), negDz = await prow(9), sugar = await prow(10), soap1 = await prow(11), soap2 = await prow(12), gone = await prow(13);
  ok('each row belongs to its shop with its own price and stock', mushLg.shop === LEGON && Number(mushLg.price) === 15 && mushLg.stock_levels[LEGON] === 10
    && mushDz.shop === DZ && Number(mushDz.price) === 20 && mushDz.stock === 10 && mush3.shop === 'NOVELTY THE SPARROW ENTERPRISE SHOP 3', JSON.stringify([mushLg.shop, mushLg.price, mushDz.shop, mushDz.price]));
  ok('negative stock imported as it is', negDz.stock === -4 && negLg.stock === -2);
  ok('duplicate rows in one shop stay separate', soap1.stock === 2 && soap2.stock === 3 && soap1.shop === DZ && soap2.shop === DZ);
  ok('blank barcode stays blank', sugar.barcode === '', JSON.stringify(sugar.barcode));
  ok('deleted row comes in hidden', gone && gone.deleted_at !== null);
  ok('category name trimmed', mushLg.category === 'GROCERY', mushLg.category);
  const flags = Object.fromEntries((await db.query('SELECT name, allow_negative_stock FROM branches')).rows.map(r => [r.name, r.allow_negative_stock]));
  ok('only Dzorwulu may sell below zero', flags[DZ] === true && flags[LEGON] === false && Object.values(flags).filter(Boolean).length === 1, JSON.stringify(flags));

  const shop = async name => (await db.query('SELECT id FROM branches WHERE name = $1', [name])).rows[0].id;
  const hash = await bcrypt.hash('secret123', 8);
  for (const [email, role, br] of [['dz@a.com', 'cashier', DZ], ['dzm@a.com', 'manager', DZ], ['lg@a.com', 'cashier', LEGON]])
    await db.query("INSERT INTO users (name,email,password,role,store_id,store_location,status) VALUES ($1,$1,$2,$3,$4,$5,'Active')", [email, hash, role, await shop(br), br]);
  const dz = await login('dz@a.com'), dzm = await login('dzm@a.com'), lg = await login('lg@a.com'), admin = await login('admin@a.com');

  const till = async (t, extra = '') => { const r = await req(t, 'GET', '/api/products/full?limit=all&forTill=1' + extra); return Array.isArray(r.j) ? r.j : []; };
  const dzTill = await till(dz), lgTill = await till(lg);
  ok('Dzorwulu till lists only Dzorwulu products (and shared ones)', dzTill.some(x => x.id === mushDz.id) && !dzTill.some(x => x.id === mushLg.id || x.id === mush3.id), dzTill.length);
  ok('Legon till lists only Legon products', lgTill.some(x => x.id === mushLg.id) && !lgTill.some(x => x.id === mushDz.id));
  ok('Dzorwulu till shows its own price', Number(dzTill.find(x => x.id === mushDz.id)?.price) === 20);
  ok('Legon till shows its own price', Number(lgTill.find(x => x.id === mushLg.id)?.price) === 15);
  const adminAll = (await req(admin, 'GET', '/api/products/full?limit=all')).j;
  ok('admin inventory lists every shop\'s products', [mushLg.id, mushDz.id, mush3.id].every(id => adminAll.some(x => x.id === id)));
  const seen = dzTill.find(x => x.id === mushDz.id);
  ok('cashiers do not see any cost', seen && JSON.stringify(seen).indexOf('cost') === -1, JSON.stringify(seen));
  const stockList = (await req(lg, 'GET', '/api/products?limit=all')).j;
  ok('Legon inventory list has only Legon products', Array.isArray(stockList) && stockList.some(x => x.id === mushLg.id) && !stockList.some(x => x.id === mushDz.id));

  const sell = (t, prod, qty, total) => req(t, 'POST', '/api/transactions', { items: [{ id: prod.id, barcode: prod.barcode, name: prod.name, qty }], total, paymentMethod: 'cash', status: 'completed' });
  let r = await sell(dz, mushDz, 2, 40);
  ok('Dzorwulu sells its own product at its price', r.s === 200 && r.j.total === 40, JSON.stringify(r));
  ok('Dzorwulu stock goes down, Legon\'s copy untouched', (await prow(2)).stock === 8 && (await prow(1)).stock === 10);
  r = await sell(dz, mushLg, 1, 15); ok('a shop cannot sell another shop\'s product', r.s === 400 && /belongs to/.test(r.j.message || ''), JSON.stringify(r));
  r = await sell(lg, mushLg, 1, 15); ok('Legon sells its own product', r.s === 200, JSON.stringify(r));
  r = await sell(dz, trayDz, 1, 140);
  ok('shared barcode: the picked product is sold', r.s === 200 && (await prow(7)).stock === 2 && (await prow(5)).stock === 10, JSON.stringify(r));

  ok('Dzorwulu till may sell below zero', (await req(dz, 'GET', '/api/session')).j.user.can_sell_negative === true);
  ok('Legon till may not', (await req(lg, 'GET', '/api/session')).j.user.can_sell_negative === false);
  r = await sell(dz, negDz, 1, 10); ok('Dzorwulu sells below zero', r.s === 200 && (await prow(9)).stock === -5, JSON.stringify(r));
  r = await sell(lg, negLg, 1, 10); ok('Legon cannot sell below zero', r.s === 409, JSON.stringify(r));

  const m = await prow(2);
  r = await req(dzm, 'PUT', '/api/products/' + m.id, { barcode: m.barcode, name: m.name, category: m.category, price: 22, cost_price: 7, selling_unit: 'Unit', packaging_unit: 'Box', conversion_rate: 1, reorder_level: 10, stock_levels: m.stock_levels });
  ok('Dzorwulu manager changes the Dzorwulu product\'s price only', r.s === 200 && Number((await prow(2)).price) === 22 && Number((await prow(1)).price) === 15, r.s);

  // ---- stock screens change one product, the right shop's
  const lgm = await (async () => { await db.query("INSERT INTO users (name,email,password,role,store_id,store_location,status) VALUES ('lgm','lgm@a.com',$1,'manager',$2,$3,'Active')", [hash, await shop(LEGON), LEGON]); return login('lgm@a.com'); })();
  // shared barcode 9002 across shops: an adjustment at Legon by barcode changes only... it is ambiguous (CAN and TRAY): refused
  r = await req(lgm, 'POST', '/api/stock-adjustments', { product_barcode: '9002', adjustment_type: 'Damage', quantity_adjusted: -1, reason: 't', branch_id: await shop(LEGON) });
  ok('adjustment on a shared barcode asks which product', r.s === 409 && /pick/.test(r.j.message || ''), JSON.stringify(r));
  const canLg = await prow(4), canDzB = await prow(5);
  r = await req(lgm, 'POST', '/api/stock-adjustments', { product_id: canLg.id, product_barcode: '9002', adjustment_type: 'Damage', quantity_adjusted: -1, reason: 't', branch_id: await shop(LEGON) });
  ok('adjustment by product changes that product only', r.s === 200 && (await prow(4)).stock === canLg.stock - 1 && (await prow(5)).stock === canDzB.stock && (await prow(6)).stock === 3, JSON.stringify(r));
  r = await req(lgm, 'POST', '/api/stock-adjustments', { product_barcode: '9001', adjustment_type: 'Found', quantity_adjusted: 2, reason: 't', branch_id: await shop(LEGON) });
  ok('adjustment by barcode changes this shop\'s copy only', r.s === 200 && (await prow(1)).stock === 11 && (await prow(2)).stock === 8 && (await prow(3)).stock === 5, JSON.stringify(r));
  r = await req(lgm, 'POST', '/api/stock-adjustments', { product_barcode: '', adjustment_type: 'Found', quantity_adjusted: 1, reason: 't', branch_id: await shop(LEGON) });
  ok('no barcode: refused, nothing changes', r.s === 409 && (await prow(10)).stock === 1, JSON.stringify(r));
  // stock take by id
  r = await req(lgm, 'POST', '/api/stock-take', { adjustments: [{ id: mushLg.id, barcode: '9001', physicalQty: 20 }, { id: sugar.id, barcode: '', physicalQty: 7 }] });
  ok('stock take sets the counted product only', r.s === 200 && (await prow(1)).stock === 20 && (await prow(2)).stock === 8 && (await prow(10)).stock === 7, JSON.stringify(r));
  // transfer Legon -> Dzorwulu lands on Dzorwulu's own copy; sugar (Legon only) gets a Dzorwulu copy
  r = await req(lgm, 'POST', '/api/transfers', { from: LEGON, to: DZ, items: [{ product_id: mushLg.id, barcode: '9001', qty: 5 }, { product_id: sugar.id, barcode: '', qty: 2 }] });
  ok('transfer from Legon takes Legon stock', r.s === 200 && (await prow(1)).stock === 15 && (await prow(10)).stock === 5, JSON.stringify(r));
  r = await req(lgm, 'POST', '/api/transfers', { from: LEGON, to: DZ, items: [{ product_id: mushDz.id, barcode: '9001', qty: 1 }] });
  ok('a shop cannot send another shop\'s product', r.s >= 400 && /cannot be sent/.test(r.j.message || ''), JSON.stringify(r));
  const tr = (await db.query("SELECT id FROM stock_transfers ORDER BY id DESC LIMIT 1")).rows[0];
  r = await req(dzm, 'POST', `/api/transfers/${tr.id}/receive`, {});
  const sugarDz = (await db.query("SELECT * FROM products WHERE name = 'LOOSE SUGAR' AND shop = $1", [DZ])).rows[0];
  ok('received stock lands on Dzorwulu\'s own copies', r.s === 200 && (await prow(2)).stock === 13 && (await prow(1)).stock === 15 && sugarDz && sugarDz.stock === 2 && Number(sugarDz.price) === 5, JSON.stringify(r) + ' ' + JSON.stringify(sugarDz && sugarDz.stock));
  ok('Dzorwulu till now has the sugar', (await till(dz)).some(x => sugarDz && x.id === sugarDz.id));
  // the warehouse works with the main shop's products
  const wh = (await req(admin, 'GET', '/api/warehouse/overview')).j;
  ok('warehouse lists only the main shop\'s and shared products', Array.isArray(wh.products) && !wh.products.some(x => x.id === mushLg.id), wh.products && wh.products.length);

  // ---- tills fetch only what changed; admins can pick a shop
  const head = await fetch(B + '/api/products/full?limit=1&forTill=1', { headers: { Authorization: 'Bearer ' + dz } });
  const since = head.headers.get('x-server-time');
  ok('the till is told the time its list is true as of', !!since && !Number.isNaN(Date.parse(since)), since);
  await new Promise(x => setTimeout(x, 50));
  r = await sell(dz, await prow(2), 1, 22);
  const delta = (await req(dz, 'GET', '/api/products/full?limit=all&forTill=1&changedSince=' + encodeURIComponent(since))).j;
  ok('changes since then: just the product sold', Array.isArray(delta) && delta.length >= 1 && delta.length <= 3 && delta.some(x => x.id === mushDz.id && x.stock === 12), JSON.stringify(Array.isArray(delta) ? delta.map(x => [x.id, x.stock]) : delta));
  const lgOnly = (await req(admin, 'GET', '/api/products/full?limit=all&shop=' + encodeURIComponent(LEGON))).j;
  ok('admin inventory filtered to one shop', Array.isArray(lgOnly) && lgOnly.some(x => x.id === mushLg.id) && !lgOnly.some(x => x.id === mushDz.id));

  await db.end();
  console.log('failures ' + fails);
  process.exit(fails ? 1 : 0);
})().catch(e => { console.log('FAIL crashed ' + (e.stack || e.message)); console.log('failures 1'); process.exit(1); });
