/**
 * Warehouse: the stock room the shop draws from. Warehouse stock is kept in
 * products.stock_levels['Main Warehouse']; products.stock stays the total of
 * every location. Goods arrive here, move to the shop by transfer, and the
 * shop's sales reduce shop stock.
 */
const WAREHOUSE = 'Main Warehouse';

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
    const shop = await shopName(db);
    const products = (await db.query(
        `SELECT id, barcode, name, category, selling_unit, packaging_unit, conversion_rate, reorder_level,
            COALESCE((stock_levels->>$2)::int, 0) AS warehouse, COALESCE((stock_levels->>$3)::int, 0) AS shop
         FROM products WHERE COALESCE(tenant_id, 1) = $1 AND deleted_at IS NULL ORDER BY name`,
        [user.tenant_id || 1, WAREHOUSE, shop])).rows;
    const transfers = (await db.query(
        `SELECT id, transfer_date, status, items, from_location, to_location, notes FROM stock_transfers
         WHERE from_location = $1 AND COALESCE(tenant_id, 1) = $2 ORDER BY id DESC LIMIT 50`,
        [WAREHOUSE, user.tenant_id || 1])).rows;
    return { shop, warehouse: WAREHOUSE, products, transfers };
}

async function history(db, user) {
    return (await db.query(
        `SELECT a.created_at, a.action_type, a.quantity_before, a.quantity_after, a.notes, u.name AS staff,
            (SELECT p.name FROM products p WHERE p.barcode = a.product_barcode AND COALESCE(p.tenant_id, 1) = $1 LIMIT 1) AS product
         FROM inventory_audit_log a JOIN users u ON u.id = a.user_id AND COALESCE(u.tenant_id, 1) = $1
         ORDER BY a.id DESC LIMIT 200`, [user.tenant_id || 1])).rows;
}

async function receive(db, user, body) {
    const invoice = text(body.invoice, 100);
    for (const item of list(body.items)) {
        const qty = whole(item.qty);
        const expiry = date(item.expiry);
        const batch = text(item.batch, 100) || null;
        const product = await lockProduct(db, user, item.id);
        const row = (await db.query(
            `INSERT INTO goods_received (product_barcode, quantity_received, batch_number, expiry_date, received_by, invoice_number, branch_id)
             VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id`,
            [product.barcode, qty, batch, expiry, user.id, invoice || null, user.store_id || 1])).rows[0];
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
    const shop = await shopName(db);
    const sent = [];
    const transfer = (await db.query(
        `INSERT INTO stock_transfers (from_location, to_location, items, status, created_by, branch_id, notes, tenant_id)
         VALUES ($1, $2, '[]', 'In Transit', $3, $4, $5, $6) RETURNING id`,
        [WAREHOUSE, shop, user.id, user.store_id || 1, text(body.notes, 500) || null, user.tenant_id || 1])).rows[0];
    for (const item of list(body.items)) {
        const qty = whole(item.qty);
        const product = await lockProduct(db, user, item.id);
        if (product.at(WAREHOUSE) < qty) throw new StockError(`Only ${Math.max(product.at(WAREHOUSE), 0)} of ${product.name} in the warehouse`, 409);
        await move(db, user, product, WAREHOUSE, -qty, 'Sent to shop', transfer.id, 'Transfer');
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
        const product = await lockProduct(db, user, item.product_id);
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

    app.get('/api/warehouse/overview', authenticateToken, read(overview));
    app.get('/api/warehouse/history', authenticateToken, read(history));
    app.post('/api/warehouse/receive', authenticateToken, write('WAREHOUSE_RECEIVE', (db, req) => receive(db, req.user, req.body)));
    app.post('/api/warehouse/send', authenticateToken, write('WAREHOUSE_SEND', (db, req) => send(db, req.user, req.body)));
    app.post('/api/warehouse/count', authenticateToken, write('WAREHOUSE_COUNT', (db, req) => count(db, req.user, req.body)));
    app.put('/api/warehouse/items/:id', authenticateToken, write('WAREHOUSE_ITEM_UPDATE', (db, req) => updateItem(db, req.user, req.params.id, req.body)));
    app.post('/api/warehouse/deliveries/:id/receive', authenticateToken, write('WAREHOUSE_DELIVERY_RECEIVED', (db, req) => settle(db, req.user, req.params.id, 'Received')));
    app.post('/api/warehouse/deliveries/:id/cancel', authenticateToken, write('WAREHOUSE_DELIVERY_CANCELLED', (db, req) => settle(db, req.user, req.params.id, 'Cancelled')));
}

module.exports = { register, WAREHOUSE };
