/**
 * Warehouse: the stock room the shop draws from. Warehouse stock is kept in
 * products.stock_levels['Main Warehouse']; products.stock stays the total of
 * every location. Goods arrive here, move to the shop by transfer, and the
 * shop's sales reduce shop stock.
 */
const WAREHOUSE = 'Main Warehouse';
const { copyInShop } = require('./shop-products');

class StockError extends Error {
    constructor(message, status = 400) { super(message); this.status = status; }
}

const whole = (v, min = 1) => {
    const n = Number(v);
    if (v === '' || v === null || !Number.isInteger(n) || n < min || n > 1000000) throw new StockError(`Quantity must be a whole number of at least ${min}`);
    return n;
};
const text = (v, max) => String(v ?? '').trim().slice(0, max);
const date = v => {
    if (!v) return null;
    if (!/^\d{4}-\d{2}-\d{2}$/.test(v) || Number.isNaN(Date.parse(v))) throw new StockError('Expiry date is not valid');
    return v;
};
const list = items => {
    if (!Array.isArray(items) || !items.length || items.length > 200) throw new StockError('Add between 1 and 200 items');
    return items;
};

async function shopName(db) {
    const row = (await db.query(
        'SELECT name FROM branches WHERE deleted_at IS NULL ORDER BY is_main DESC NULLS LAST, id LIMIT 1')).rows[0];
    return row ? row.name : process.env.MAIN_BRANCH_LOCATION || 'Amasaman';
}

/** Every shop a delivery can go to, the main one first. */
async function shopNames(db) {
    const rows = (await db.query('SELECT name FROM branches WHERE deleted_at IS NULL ORDER BY is_main DESC NULLS LAST, id')).rows;
    return rows.length ? rows.map(r => r.name) : [await shopName(db)];
}

/** Locks the row until the transaction ends, so two people cannot move the same units. */
async function lockProduct(db, user, id) {
    const row = (await db.query(
        `SELECT id, barcode, name, stock_levels FROM products
         WHERE id = $1 AND COALESCE(tenant_id, 1) = $2 AND deleted_at IS NULL FOR UPDATE`,
        [parseInt(id) || 0, user.tenant_id || 1])).rows[0];
    if (!row) throw new StockError('Product not found', 404);
    const levels = typeof row.stock_levels === 'string' ? JSON.parse(row.stock_levels) : row.stock_levels || {};
    return { ...row, at: place => parseInt(levels[place]) || 0 };
}

async function move(db, user, product, place, change, action, reference, referenceType, notes) {
    await db.query(
        `UPDATE products SET stock = COALESCE(stock, 0) + $1::int,
            stock_levels = jsonb_set(COALESCE(stock_levels, '{}'::jsonb), ARRAY[$2::text],
                to_jsonb(COALESCE((stock_levels->>$2::text)::int, 0) + $1::int))
         WHERE id = $3`, [change, place, product.id]);
    const before = product.at(place);
    await db.query(
        `INSERT INTO inventory_audit_log (action_type, product_barcode, quantity_before, quantity_after, reference_id, reference_type, user_id, branch_id, notes)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
        [action, product.barcode, before, before + change, reference, referenceType, user.id, user.store_id || 1, `${place}${notes ? ': ' + notes : ''}`]);
}

async function overview(db, user) {
    const shops = await shopNames(db);
    const shop = shops[0];
    const products = (await db.query(
        `SELECT id, barcode, name, category, (COALESCE(price, 0) <= 0) AS needs_price, selling_unit, packaging_unit, conversion_rate, reorder_level, stock_levels,
            COALESCE((stock_levels->>$2)::int, 0) AS warehouse, COALESCE((stock_levels->>$3)::int, 0) AS shop
         FROM products WHERE COALESCE(tenant_id, 1) = $1 AND deleted_at IS NULL
           AND (shop IS NULL OR LOWER(shop) = LOWER($3)) ORDER BY name`,
        [user.tenant_id || 1, WAREHOUSE, shop])).rows; // the warehouse stocks the main shop's products
    const transfers = (await db.query(
        `SELECT id, transfer_date, status, items, from_location, to_location, notes FROM stock_transfers
         WHERE from_location = $1 AND COALESCE(tenant_id, 1) = $2 ORDER BY id DESC LIMIT 50`,
        [WAREHOUSE, user.tenant_id || 1])).rows;
    for (const p of products) {
        const levels = typeof p.stock_levels === 'string' ? JSON.parse(p.stock_levels) : p.stock_levels || {};
        p.at = Object.fromEntries(shops.map(name => [name, parseInt(levels[name]) || 0]));
        delete p.stock_levels;
    }
    return { shop, shops, warehouse: WAREHOUSE, products, transfers };
}

async function history(db, user) {
    return (await db.query(
        `SELECT a.created_at, a.action_type, a.quantity_before, a.quantity_after, a.notes, u.name AS staff,
            (SELECT p.name FROM products p WHERE p.barcode = a.product_barcode AND COALESCE(p.tenant_id, 1) = $1 LIMIT 1) AS product
         FROM inventory_audit_log a JOIN users u ON u.id = a.user_id AND COALESCE(u.tenant_id, 1) = $1
         ORDER BY a.id DESC LIMIT 200`, [user.tenant_id || 1])).rows;
}

const tenantOf = user => user.tenant_id || 1;
const SEES_MONEY = ['admin', 'ceo', 'manager', 'store_manager'];
const price = v => {
    if (v === undefined || v === null || v === '') return null;
    const n = Math.round(Number(v) * 100) / 100;
    if (!(n >= 0 && n <= 10000000)) throw new StockError('Cost is not valid');
    return n;
};

async function supplier(db, user, id) {
    const row = (await db.query('SELECT * FROM suppliers WHERE id = $1 AND COALESCE(tenant_id, 1) = $2 AND deleted_at IS NULL',
        [parseInt(id) || 0, tenantOf(user)])).rows[0];
    if (!row) throw new StockError('Supplier not found', 404);
    return row;
}

async function suppliers(db, user) {
    const rows = (await db.query(
        `SELECT s.id, s.name, s.contact_person, s.phone, s.email, s.address,
            COALESCE((SELECT SUM(g.quantity_received * g.unit_cost) FROM goods_received g WHERE g.supplier_id = s.id), 0) AS bought,
            COALESCE((SELECT SUM(amount) FROM supplier_entries e WHERE e.supplier_id = s.id AND e.kind = 'return'), 0) AS returned,
            COALESCE((SELECT SUM(amount) FROM supplier_entries e WHERE e.supplier_id = s.id AND e.kind = 'payment'), 0) AS paid,
            (SELECT MAX(g.received_at) FROM goods_received g WHERE g.supplier_id = s.id) AS last_delivery
         FROM suppliers s WHERE COALESCE(s.tenant_id, 1) = $1 AND s.deleted_at IS NULL ORDER BY s.name`, [tenantOf(user)])).rows;
    return SEES_MONEY.includes(user.role) ? rows : rows.map(({ bought, returned, paid, ...rest }) => rest);
}

async function supplierRecord(db, user, id) {
    const who = await supplier(db, user, id);
    const money = SEES_MONEY.includes(user.role);
    const name = `(SELECT p.name FROM products p WHERE p.barcode = g.product_barcode AND COALESCE(p.tenant_id, 1) = $2 LIMIT 1)`;
    const deliveries = (await db.query(
        `SELECT g.received_at AS at, g.invoice_number, g.quantity_received AS qty, g.unit_cost, ${name} AS product
         FROM goods_received g WHERE g.supplier_id = $1 ORDER BY g.id DESC LIMIT 200`, [who.id, tenantOf(user)])).rows;
    const entries = (await db.query('SELECT kind, items, amount, note, created_at AS at FROM supplier_entries WHERE supplier_id = $1 ORDER BY id DESC LIMIT 200', [who.id])).rows;
    const orders = (await db.query('SELECT id, status, total_amount, created_at AS at FROM purchase_orders WHERE supplier_id = $1 ORDER BY id DESC LIMIT 100', [who.id])).rows;
    if (!money) {
        deliveries.forEach(d => delete d.unit_cost);
        entries.forEach(e => delete e.amount);
        orders.forEach(o => delete o.total_amount);
    }
    return { deliveries, entries: money ? entries : entries.filter(e => e.kind === 'return'), orders };
}

async function saveSupplier(db, user, id, body) {
    const name = text(body.name, 255).replace(/[<>]/g, '');
    if (!name) throw new StockError('The supplier needs a name');
    const values = [name, text(body.contact_person, 100), text(body.phone, 50), text(body.email, 255), text(body.address, 500)];
    if (id) {
        await supplier(db, user, id);
        await db.query('UPDATE suppliers SET name = $1, contact_person = $2, phone = $3, email = $4, address = $5 WHERE id = $6', [...values, parseInt(id)]);
    } else {
        await db.query('INSERT INTO suppliers (name, contact_person, phone, email, address, branch_id, tenant_id) VALUES ($1, $2, $3, $4, $5, $6, $7)',
            [...values, user.store_id || 1, tenantOf(user)]);
    }
}

/** Sends goods back: takes them out of the warehouse and records their value against the supplier. */
async function supplierReturn(db, user, body) {
    const who = await supplier(db, user, body.supplier_id);
    const note = text(body.reason, 500);
    if (!note) throw new StockError('Say why the goods are going back');
    const sent = [];
    let value = 0;
    for (const item of list(body.items)) {
        const qty = whole(item.qty);
        const product = await lockProduct(db, user, item.id);
        if (product.at(WAREHOUSE) < qty) throw new StockError(`Only ${Math.max(product.at(WAREHOUSE), 0)} of ${product.name} in the warehouse`, 409);
        const cost = (await db.query(
            `SELECT COALESCE((SELECT unit_cost FROM goods_received WHERE supplier_id = $1 AND product_barcode = $2 AND unit_cost IS NOT NULL ORDER BY id DESC LIMIT 1),
                (SELECT cost_price FROM products WHERE id = $3), 0) AS cost`, [who.id, product.barcode, product.id])).rows[0].cost;
        value += qty * Number(cost);
        await move(db, user, product, WAREHOUSE, -qty, 'Returned to supplier', who.id, 'Supplier', note);
        sent.push({ name: product.name, barcode: product.barcode, qty });
    }
    await db.query("INSERT INTO supplier_entries (supplier_id, tenant_id, kind, items, amount, note, created_by) VALUES ($1, $2, 'return', $3, $4, $5, $6)",
        [who.id, tenantOf(user), JSON.stringify(sent), Math.round(value * 100) / 100, note, user.id]);
}

async function supplierPayment(db, user, id, body) {
    const who = await supplier(db, user, id);
    const amount = price(body.amount);
    if (!(amount > 0)) throw new StockError('Enter the amount paid');
    await db.query("INSERT INTO supplier_entries (supplier_id, tenant_id, kind, amount, note, created_by) VALUES ($1, $2, 'payment', $3, $4, $5)",
        [who.id, tenantOf(user), amount, text(body.note, 500), user.id]);
}

async function receive(db, user, body) {
    const from = body.supplier_id ? (await supplier(db, user, body.supplier_id)).id : null;
    const invoice = text(body.invoice, 100);
    for (const item of list(body.items)) {
        const qty = whole(item.qty);
        const expiry = date(item.expiry);
        const batch = text(item.batch, 100) || null;
        const product = await lockProduct(db, user, item.id);
        const row = (await db.query(
            `INSERT INTO goods_received (product_barcode, quantity_received, batch_number, expiry_date, received_by, invoice_number, branch_id, supplier_id, unit_cost)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING id`,
            [product.barcode, qty, batch, expiry, user.id, invoice || null, user.store_id || 1, from, price(item.cost)])).rows[0];
        if (expiry) {
            await db.query(
                `INSERT INTO product_batches (product_barcode, batch_number, quantity, quantity_available, quantity_received, expiry_date, branch_id, status)
                 VALUES ($1, $2, $3, $3, $3, $4, $5, 'Active')`,
                [product.barcode, batch || `WH-${row.id}`, qty, expiry, user.store_id || 1]);
        }
        await move(db, user, product, WAREHOUSE, qty, 'Goods received', row.id, 'Goods Received', invoice && `invoice ${invoice}`);
    }
}

async function send(db, user, body) {
    const shops = await shopNames(db);
    const shop = text(body.to, 255) || shops[0];
    if (!shops.includes(shop)) throw new StockError('Choose which shop this is going to');
    const sent = [];
    const transfer = (await db.query(
        `INSERT INTO stock_transfers (from_location, to_location, items, status, created_by, branch_id, notes, tenant_id)
         VALUES ($1, $2, '[]', 'In Transit', $3, $4, $5, $6) RETURNING id`,
        [WAREHOUSE, shop, user.id, user.store_id || 1, text(body.notes, 500) || null, user.tenant_id || 1])).rows[0];
    for (const item of list(body.items)) {
        const qty = whole(item.qty);
        const product = await lockProduct(db, user, item.id);
        if (product.at(WAREHOUSE) < qty) throw new StockError(`Only ${Math.max(product.at(WAREHOUSE), 0)} of ${product.name} in the warehouse`, 409);
        await move(db, user, product, WAREHOUSE, -qty, 'Sent to shop', transfer.id, 'Transfer', `to ${shop}`);
        sent.push({ product_id: product.id, barcode: product.barcode, name: product.name, qty });
    }
    await db.query('UPDATE stock_transfers SET items = $1 WHERE id = $2', [JSON.stringify(sent), transfer.id]);
    return { id: transfer.id };
}

/** Puts an in-transit delivery on the shop shelf ('Received') or back in the warehouse ('Cancelled'). */
async function settle(db, user, id, outcome) {
    const transfer = (await db.query(
        `SELECT id, status, items, to_location FROM stock_transfers
         WHERE id = $1 AND from_location = $2 AND COALESCE(tenant_id, 1) = $3 FOR UPDATE`,
        [parseInt(id) || 0, WAREHOUSE, user.tenant_id || 1])).rows[0];
    if (!transfer) throw new StockError('Delivery not found', 404);
    if (transfer.status !== 'In Transit') throw new StockError('This delivery was already dealt with', 409);
    const place = outcome === 'Received' ? transfer.to_location : WAREHOUSE;
    const items = typeof transfer.items === 'string' ? JSON.parse(transfer.items) : transfer.items;
    for (const item of items) {
        // Received: onto the receiving shop's own copy of the product (made if it has none yet)
        const id = outcome === 'Received' ? await copyInShop(db, item.product_id, place, user.tenant_id || 1) : item.product_id;
        const product = await lockProduct(db, user, id);
        await move(db, user, product, place, item.qty, outcome === 'Received' ? 'Received at shop' : 'Delivery cancelled', transfer.id, 'Transfer');
    }
    await db.query('UPDATE stock_transfers SET status = $1, confirmed_by = $2, confirmed_at = NOW() WHERE id = $3', [outcome, user.id, transfer.id]);
}

async function count(db, user, body) {
    const counted = whole(body.counted, 0);
    const reason = text(body.reason, 500);
    const product = await lockProduct(db, user, body.id);
    const change = counted - product.at(WAREHOUSE);
    if (!change) return { change };
    if (!reason) throw new StockError('Say why the count differs');
    const row = (await db.query(
        `INSERT INTO stock_adjustments (product_barcode, adjustment_type, quantity_adjusted, reason, approver_id, branch_id, approved_at)
         VALUES ($1, 'Warehouse count', $2, $3, $4, $5, NOW()) RETURNING id`,
        [product.barcode, change, reason, user.id, user.store_id || 1])).rows[0];
    await move(db, user, product, WAREHOUSE, change, 'Stock count', row.id, 'Adjustment', reason);
    return { change };
}

/**
 * A new item on the warehouse list. Made by the warehouse it is shared (every shop can stock it), like the
 * products an admin adds. Only a manager sets its price and cost; the warehouse can add an opening quantity,
 * which is recorded as goods received.
 */
async function addItem(db, user, body) {
    const name = text(body.name, 255).replace(/[<>]/g, '');
    if (!name) throw new StockError('The item needs a name');
    let barcode = text(body.barcode, 50);
    const tenant = tenantOf(user);
    if (barcode) {
        const taken = (await db.query(
            `SELECT name FROM products WHERE barcode = $1 AND COALESCE(tenant_id, 1) = $2 AND deleted_at IS NULL
               AND (shop IS NULL OR LOWER(shop) = LOWER($3)) LIMIT 1`, [barcode, tenant, await shopName(db)])).rows[0];
        if (taken) throw new StockError(`Barcode ${barcode} is already on the list as ${taken.name}. Use Receive goods to add stock to it.`, 409);
    }
    const reorder = whole(body.reorder_level ?? 10, 0);
    const perPack = Number(body.conversion_rate || 1);
    if (!(perPack > 0 && perPack <= 100000)) throw new StockError('Units per pack must be more than 0');
    const money = SEES_MONEY.includes(user.role);
    const sell = money ? price(body.price) : null;
    const cost = money ? price(body.cost) : null;
    const row = (await db.query(
        `INSERT INTO products (barcode, name, category, price, cost_price, stock, stock_levels, selling_unit, packaging_unit,
            conversion_rate, reorder_level, track_batch, track_expiry, tenant_id, shop)
         VALUES ($1, $2, $3, $4, $5, 0, $6, $7, $8, $9, $10, TRUE, TRUE, $11, NULL) RETURNING id`,
        [barcode || `TMP-${Date.now()}`, name, text(body.category, 100) || null, sell ?? 0, cost ?? 0, JSON.stringify({ [WAREHOUSE]: 0 }),
            text(body.selling_unit, 50) || 'Unit', text(body.packaging_unit, 50) || 'Box', perPack, reorder, tenant])).rows[0];
    // No barcode yet: give it one the labels and scanner can use
    if (!barcode) {
        barcode = `NTS${String(row.id).padStart(7, '0')}`;
        await db.query('UPDATE products SET barcode = $1 WHERE id = $2', [barcode, row.id]);
    }
    const qty = body.qty === undefined || body.qty === null || body.qty === '' ? 0 : whole(body.qty, 0);
    if (qty > 0) {
        await receive(db, user, { supplier_id: body.supplier_id, invoice: body.invoice,
            items: [{ id: row.id, qty, batch: body.batch, expiry: body.expiry, cost: money ? body.cost : undefined }] });
    }
    return { id: row.id, barcode, needs_price: !(sell > 0) };
}

/** Descriptive details only. Prices and costs stay with the manager. */
async function updateItem(db, user, id, body) {
    const name = text(body.name, 255);
    if (!name) throw new StockError('The item needs a name');
    const reorder = whole(body.reorder_level, 0);
    const perPack = Number(body.conversion_rate);
    if (!(perPack > 0 && perPack <= 100000)) throw new StockError('Units per pack must be more than 0');
    await lockProduct(db, user, id);
    await db.query(
        `UPDATE products SET name = $1, category = $2, selling_unit = $3, packaging_unit = $4, conversion_rate = $5, reorder_level = $6 WHERE id = $7`,
        [name, text(body.category, 100) || null, text(body.selling_unit, 50) || 'Unit', text(body.packaging_unit, 50) || 'Box', perPack, reorder, parseInt(id)]);
}

function register(app, { pool, authenticateToken, inTransaction, logActivity }) {
    const fail = (res, err) => {
        if (err instanceof StockError) return res.status(err.status).json({ message: err.message });
        if (err.code === '23505') return res.status(409).json({ message: 'That name or batch is already in use' });
        console.error('Warehouse:', err.message);
        res.status(500).json({ message: 'Something went wrong. Nothing was changed.' });
    };
    const read = fn => async (req, res) => {
        try { res.json(await fn(pool, req.user)); } catch (err) { fail(res, err); }
    };
    const write = (action, fn) => async (req, res) => {
        try {
            const out = await inTransaction(db => fn(db, req));
            await logActivity(req, action, { id: req.params.id });
            res.json({ success: true, ...out });
        } catch (err) { fail(res, err); }
    };

    app.get('/api/warehouse/suppliers', authenticateToken, read(suppliers));
    app.get('/api/warehouse/suppliers/:id', authenticateToken, async (req, res) => {
        try { res.json(await supplierRecord(pool, req.user, req.params.id)); } catch (err) { fail(res, err); }
    });
    app.post('/api/warehouse/suppliers', authenticateToken, write('SUPPLIER_CREATE', (db, req) => saveSupplier(db, req.user, null, req.body)));
    app.put('/api/warehouse/suppliers/:id', authenticateToken, write('SUPPLIER_UPDATE', (db, req) => saveSupplier(db, req.user, req.params.id, req.body)));
    app.post('/api/warehouse/supplier-return', authenticateToken, write('SUPPLIER_RETURN', (db, req) => supplierReturn(db, req.user, req.body)));
    app.post('/api/warehouse/suppliers/:id/payment', authenticateToken, write('SUPPLIER_PAYMENT', (db, req) => supplierPayment(db, req.user, req.params.id, req.body)));
    app.get('/api/warehouse/overview', authenticateToken, read(overview));
    app.get('/api/warehouse/history', authenticateToken, read(history));
    app.post('/api/warehouse/receive', authenticateToken, write('WAREHOUSE_RECEIVE', (db, req) => receive(db, req.user, req.body)));
    app.post('/api/warehouse/send', authenticateToken, write('WAREHOUSE_SEND', (db, req) => send(db, req.user, req.body)));
    app.post('/api/warehouse/count', authenticateToken, write('WAREHOUSE_COUNT', (db, req) => count(db, req.user, req.body)));
    app.post('/api/warehouse/items', authenticateToken, write('WAREHOUSE_ITEM_CREATE', (db, req) => addItem(db, req.user, req.body)));
    app.put('/api/warehouse/items/:id', authenticateToken, write('WAREHOUSE_ITEM_UPDATE', (db, req) => updateItem(db, req.user, req.params.id, req.body)));
    app.post('/api/warehouse/deliveries/:id/receive', authenticateToken, write('WAREHOUSE_DELIVERY_RECEIVED', (db, req) => settle(db, req.user, req.params.id, 'Received')));
    app.post('/api/warehouse/deliveries/:id/cancel', authenticateToken, write('WAREHOUSE_DELIVERY_CANCELLED', (db, req) => settle(db, req.user, req.params.id, 'Cancelled')));
}

module.exports = { register, WAREHOUSE };
