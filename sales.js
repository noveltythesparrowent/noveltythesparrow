/**
 * Sales and returns. The server decides prices, discounts, tax, refunds and
 * stock; the browser only says which products, how many, and which promo codes.
 * All functions take a client that is already inside a database transaction.
 */
// Date plus a database counter: never repeats, and short enough for the barcode to fit
const receiptNo = async (db, prefix) => {
    const { rows } = await db.query("SELECT to_char(NOW(), 'YYMMDD') AS day, nextval('receipt_number_seq') AS n");
    return prefix + rows[0].day + rows[0].n;
};
const IMMEDIATE = ['cash', 'momo', 'card']; // methods a quick sale can complete with
const METHODS = [...IMMEDIATE, 'credit'];
const MANAGERS = ['admin', 'ceo', 'manager', 'store_manager'];
const LEGACY_DEFAULT_CODE = '123456'; // shipped with the app, so never accepted

const branchPrices = require('./branch-prices');

class SaleError extends Error {
    constructor(message, status = 400) { super(message); this.status = status; }
}

const money = n => Math.round((n + Number.EPSILON) * 100) / 100;
const num = v => Number(v) || 0;
const parseJson = v => (typeof v === 'string' ? JSON.parse(v || '[]') : v || []);
const wholeQty = v => {
    const qty = Number(v);
    if (!Number.isInteger(qty) || qty < 1 || qty > 100000) throw new SaleError('Quantity must be a whole number of at least 1');
    return qty;
};

async function activeTaxes(db, user) {
    const branchId = user.store_id || 1;
    const rules = (await db.query(
        `SELECT id, name, rate FROM tax_rules WHERE status = 'Active' AND (branch_id = $1 OR branch_id = 1)
         AND deleted_at IS NULL ORDER BY name ASC`, [branchId])).rows;
    let settings = await db.query('SELECT vat_rate FROM system_settings WHERE branch_id = $1', [branchId]);
    if (!settings.rows.length) settings = await db.query('SELECT vat_rate FROM system_settings WHERE branch_id = 1');
    const vat = num(settings.rows[0] && settings.rows[0].vat_rate);
    if (vat > 0 && !rules.some(r => r.name.toUpperCase() === 'VAT')) rules.unshift({ id: 'vat', name: 'VAT', rate: vat, status: 'Active' });
    return rules;
}

async function findPromo(db, user, code) {
    const params = [code];
    let sql = 'SELECT discount_percentage FROM promotions WHERE code = $1 AND deleted_at IS NULL';
    if (user.role !== 'admin' && user.role !== 'ceo' && user.store_id) {
        sql += ' AND (branch_id = $2 OR branch_id IS NULL)';
        params.push(user.store_id);
    }
    const row = (await db.query(sql, params)).rows[0];
    return row ? { percent: Math.min(Math.max(num(row.discount_percentage), 0), 100) } : null;
}

// Typed discounts ("10%", "SAVE5", "2.50") are open to every till operator; the sale keeps the code and the amount taken off
function manualDiscount(code) {
    const percent = code.match(/^(\d+(?:\.\d+)?)%$/);
    if (percent) return { percent: Math.min(Number(percent[1]), 100) };
    const fixed = code.match(/^(?:SAVE|DISCOUNT)?(\d+(?:\.\d+)?)$/);
    return fixed ? { fixed: Number(fixed[1]) } : null;
}

async function lineDiscount(db, user, code, gross) {
    if (!code) return 0;
    const key = String(code).trim().toUpperCase();
    let promo = await findPromo(db, user, key);
    if (!promo) {
        promo = manualDiscount(key);
        if (!promo) throw new SaleError(`Invalid promo code: ${key}`);
    }
    return Math.min(promo.fixed !== undefined ? promo.fixed : gross * promo.percent / 100, gross);
}

// One row per way money was taken, so a split sale counts under each method
const PAID_PARTS = `CROSS JOIN LATERAL jsonb_to_recordset(COALESCE(t.payments,
    jsonb_build_array(jsonb_build_object('method', t.payment_method, 'amount', t.total_amount)))) AS p(method text, amount numeric)`;
const SPLIT_METHODS = ['cash', 'momo', 'card'];

function splitParts(payments, total) {
    const parts = (Array.isArray(payments) ? payments : []).map(p => ({ method: String(p.method), amount: money(Number(p.amount)) }))
        .filter(p => p.amount);
    if (parts.length < 2 || new Set(parts.map(p => p.method)).size !== parts.length
        || parts.some(p => !SPLIT_METHODS.includes(p.method) || !(p.amount > 0))) {
        throw new SaleError('A split payment needs at least two of cash, MoMo and card');
    }
    if (Math.abs(parts.reduce((s, p) => s + p.amount, 0) - total) > 0.001) throw new SaleError(`The parts must add up to ${total.toFixed(2)}`, 422);
    return parts;
}

// A sale made offline keeps the time it was made, not the time it uploaded
function saleTime(value) {
    const at = Date.parse(value);
    return at && at <= Date.now() + 60000 && at > Date.now() - 7 * 86400000 ? new Date(at) : null;
}

/** Price a cart from the database. Prices include tax. */
async function quote(db, user, items, promoCode) {
    if (!Array.isArray(items) || !items.length) throw new SaleError('The cart is empty');
    const sellingShop = await branchFor(db, user);
    // Shop staff sell at their shop's own price where it has one (the till shows the same price)
    const shopNames = branchPrices.appliesTo(user) ? [user.store_location, sellingShop.name] : [];
    const lines = [];
    for (const item of items) {
        const qty = wholeQty(item.qty);
        const byId = item.id !== undefined && item.id !== null && item.id !== '';
        const found = await db.query(
            `SELECT id, barcode, name, category, price, cost_price, selling_unit, branch_prices, shop FROM products
             WHERE ${byId ? 'id' : 'barcode'} = $1 AND deleted_at IS NULL ORDER BY id LIMIT 1`,
            [byId ? item.id : item.barcode]);
        const product = found.rows[0];
        if (!product) throw new SaleError(`Product not found: ${item.name || item.barcode || item.id}`);
        // A product brought over from the old POS belongs to one shop and is sold only there
        if (product.shop && String(product.shop).toLowerCase() !== String(sellingShop.name).toLowerCase()) {
            throw new SaleError(`${product.name} belongs to ${product.shop}, not ${sellingShop.name}`);
        }
        if (shopNames.length) branchPrices.apply(product, shopNames);
        const gross = num(product.price) * qty;
        const discount = await lineDiscount(db, user, item.promoCode, gross);
        lines.push({ product, qty, net: gross - discount, promoCode: item.promoCode || undefined });
    }

    let rate = 0;
    if (promoCode) {
        const promo = await findPromo(db, user, String(promoCode).trim().toUpperCase());
        if (!promo) throw new SaleError(`Invalid promo code: ${promoCode}`);
        rate = promo.percent / 100;
    }

    const before = lines.reduce((sum, l) => sum + l.net, 0);
    const total = money(before * (1 - rate));
    let left = total;
    const priced = lines.map((l, i) => {
        const lineTotal = i === lines.length - 1 ? money(left) : money(l.net * (1 - rate));
        left -= lineTotal;
        const p = l.product;
        return {
            id: p.id, barcode: p.barcode, name: p.name, category: p.category, selling_unit: p.selling_unit,
            qty: l.qty, price: Number((lineTotal / l.qty).toFixed(4)), total: lineTotal,
            cost_price: num(p.cost_price), promoCode: l.promoCode
        };
    });

    const rules = await activeTaxes(db, user);
    const combined = rules.reduce((sum, r) => sum + num(r.rate) / 100, 0);
    const taxBreakdown = rules.map(r => ({ name: r.name, rate: r.rate, amount: money(total * (num(r.rate) / 100) / (1 + combined)) }));
    return { items: priced, total, discount: money(before - total), taxBreakdown };
}

async function branchFor(db, user) {
    // Sales always leave a shop, never the warehouse
    // Admins and CEOs belong to the main shop, so what they sell comes off its shelf
    const ownsMain = user.role === 'admin' || user.role === 'ceo';
    const location = (!ownsMain && user.store_location) || (await db.query(
        'SELECT name FROM branches WHERE deleted_at IS NULL ORDER BY is_main DESC NULLS LAST, id LIMIT 1')).rows[0]?.name || 'Main Warehouse';
    const row = (await db.query(
        `SELECT id, name, is_main, to_jsonb(branches) -> 'allow_negative_stock' AS allow_negative
         FROM branches WHERE name = $1 OR location = $1`, [location])).rows[0];
    const main = row ? row.is_main === true : true;
    // Shops set to sell below zero (allow_negative_stock); before that setting existed, only the main shop could
    const allowNegative = row && typeof row.allow_negative === 'boolean' ? row.allow_negative : main;
    return { id: row ? row.id : user.store_id || 1, name: row ? row.name : location, main, allowNegative };
}

/** direction -1 sells stock, +1 puts returned stock back. */
async function moveStock(db, user, items, direction, transactionId) {
    const branch = await branchFor(db, user);
    for (const item of items) {
        const productId = item.id || (await db.query('SELECT id FROM products WHERE barcode = $1 ORDER BY id LIMIT 1', [item.barcode])).rows[0]?.id;
        if (!productId) continue;
        const change = direction * item.qty;
        // Only a shop allowed to sell below zero may sell stock it does not have; every other shop sells what is on its shelf
        if (direction < 0 && !branch.allowNegative) {
            const held = (await db.query('SELECT name, COALESCE((stock_levels->>$2::text)::int, 0) AS held FROM products WHERE id = $1 FOR UPDATE', [productId, branch.name])).rows[0];
            if (held && held.held < item.qty) throw new SaleError(`Only ${Math.max(held.held, 0)} of ${held.name} left at ${branch.name}`, 409);
        }
        await db.query(
            `UPDATE products SET stock = COALESCE(stock, 0) + $1::int,
                stock_levels = jsonb_set(COALESCE(stock_levels, '{}'::jsonb), ARRAY[$3::text],
                    to_jsonb(COALESCE((stock_levels->>$3::text)::int, 0) + $1::int))
             WHERE id = $2`, [change, productId, branch.name]);

        // Batches: sell the earliest expiry first; returns go back to the first batch
        const batches = (await db.query(
            `SELECT id, quantity FROM product_batches WHERE product_barcode = $1
             ${direction < 0 ? 'AND quantity > 0' : ''} ORDER BY expiry_date ASC FOR UPDATE`, [item.barcode])).rows;
        let remaining = item.qty;
        for (const batch of batches) {
            if (remaining <= 0) break;
            const take = direction < 0 ? Math.min(remaining, batch.quantity) : remaining;
            await db.query(
                `UPDATE product_batches SET quantity = quantity + $1::int,
                    quantity_available = GREATEST(COALESCE(quantity_available, 0) + $1::int, 0) WHERE id = $2`,
                [direction * take, batch.id]);
            remaining -= take;
        }

        await db.query(
            `INSERT INTO inventory_audit_log (action_type, product_barcode, quantity_before, quantity_after, reference_id, reference_type, user_id, branch_id)
             SELECT $1, $2, stock - $3::int, stock, $4, 'Transaction', $5, $6 FROM products WHERE id = $7`,
            [direction < 0 ? 'Sale' : 'Return', item.barcode, change, transactionId, user.id, branch.id, productId]);
    }
}

/** Effects that happen once, when a sale is actually paid. */
async function completeSale(db, user, sale) {
    await moveStock(db, user, parseJson(sale.items), -1, sale.id);
    const discount = num(sale.discount_amount);
    if (sale.promo_code && discount > 0) {
        await db.query('UPDATE promotions SET total_discounted = COALESCE(total_discounted, 0) + $1 WHERE code = $2', [discount, sale.promo_code]);
        await db.query(
            `INSERT INTO promotion_usage (promotion_code, branch_id, total_discounted) VALUES ($1, $2, $3)
             ON CONFLICT (promotion_code, branch_id) DO UPDATE SET total_discounted = promotion_usage.total_discounted + $3`,
            [sale.promo_code, user.store_id || 1, discount]);
    }
}

async function createSale(db, user, body, idempotencyKey) {
    const priced = await quote(db, user, body.items, body.promoCode);
    // Never record a different amount from the one the cashier collected
    if (!(Math.abs(Number(body.total) - priced.total) <= 0.011)) {
        throw new SaleError(`Prices or discounts have changed. The correct total is ${priced.total.toFixed(2)}. Refresh products and try again.`, 422);
    }
    const parts = body.paymentMethod === 'split' ? splitParts(body.payments, priced.total) : null;
    const completed = body.status === 'completed' && (!!parts || IMMEDIATE.includes(body.paymentMethod));
    const method = completed || body.paymentMethod === 'credit' ? body.paymentMethod : 'pending';
    const customerId = parseInt(body.customerId) || null;
    const customer = customerId && (await db.query('SELECT name FROM customers WHERE id = $1 AND deleted_at IS NULL', [customerId])).rows[0];
    if (customerId && !customer) throw new SaleError('Customer not found');

    const receiptNumber = await receiptNo(db, 'RCP');
    const sale = (await db.query(
        `INSERT INTO transactions
            (user_id, store_location, total_amount, original_total, current_total, payment_method, receipt_number, items, created_at,
             customer_id, customer_name, status, tax_breakdown, is_return, idempotency_key, stock_applied, promo_code, discount_amount, payments)
         VALUES ($1, $2, $3, $3, $3, $4, $5, $6, COALESCE($15::timestamptz, NOW()), $7, $8, $9, $10, FALSE, $11, $12, $13, $14, $16) RETURNING *`,
        [user.id, user.store_location, priced.total, method, receiptNumber, JSON.stringify(priced.items),
            customerId, customer ? customer.name : null, completed ? 'completed' : 'pending', JSON.stringify(priced.taxBreakdown),
            idempotencyKey, completed, body.promoCode || null, priced.discount, saleTime(body.soldAt), parts && JSON.stringify(parts)])).rows[0];
    if (completed) await completeSale(db, user, sale);
    return { transactionId: sale.id, receiptNumber, total: priced.total, itemCount: priced.items.length };
}

/** What is still returnable on each line of a completed sale. */
async function returnable(db, sale) {
    const lines = parseJson(sale.items).map(line => ({ ...line, qty: num(line.qty), left: num(line.qty) }));
    const earlier = await db.query(
        "SELECT items FROM transactions WHERE original_transaction_id = $1 AND is_return = TRUE AND status = 'completed'", [sale.id]);
    for (const row of earlier.rows) {
        for (const returned of parseJson(row.items)) {
            let qty = num(returned.qty);
            for (const line of lines) {
                const same = returned.id ? line.id === returned.id : line.barcode === returned.barcode;
                if (!same) continue;
                const used = Math.min(qty, line.left);
                line.left -= used;
                qty -= used;
            }
        }
    }
    return lines;
}

async function createReturn(db, user, body, idempotencyKey) {
    // Money leaves the till, so a cashier needs a manager's approval code
    if (!MANAGERS.includes(user.role) && await checkOverrideCode(db, user, body.overrideCode) !== 'valid') {
        throw new SaleError('A manager approval code is needed for a return', 403);
    }
    const sale = (await db.query('SELECT * FROM transactions WHERE id = $1 FOR UPDATE', [parseInt(body.originalTransactionId) || 0])).rows[0];
    if (!sale || sale.is_return || sale.status !== 'completed') throw new SaleError('Only a completed sale can be returned', 409);
    if (body.originalReceiptNumber && body.originalReceiptNumber !== sale.receipt_number) throw new SaleError('Receipt does not match this sale', 409);
    if (!Array.isArray(body.items) || !body.items.length) throw new SaleError('No items selected for return');

    const lines = await returnable(db, sale);
    const items = [];
    for (const wanted of body.items) {
        let qty = wholeQty(wanted.qty);
        for (const line of lines) {
            const same = wanted.id ? line.id === Number(wanted.id) : line.barcode === wanted.barcode;
            if (!same || !line.left || !qty) continue;
            const take = Math.min(qty, line.left);
            line.left -= take;
            qty -= take;
            const unit = num(line.price);
            items.push({ ...line, left: undefined, qty: take, price: unit, total: money(unit * take) });
        }
        if (qty) throw new SaleError(`More than was bought, or already returned: ${wanted.name || wanted.barcode || wanted.id}`, 409);
    }

    const paid = num(sale.total_amount);
    const refunded = num((await db.query(
        "SELECT COALESCE(SUM(-total_amount), 0) AS n FROM transactions WHERE original_transaction_id = $1 AND is_return = TRUE AND status = 'completed'", [sale.id])).rows[0].n);
    const everything = lines.every(l => !l.left);
    // The last return takes whatever is left, so rounding never over- or under-refunds
    const refund = money(everything ? paid - refunded : Math.min(items.reduce((s, i) => s + i.total, 0), paid - refunded));
    const share = paid ? refund / paid : 0;
    const tax = parseJson(sale.tax_breakdown).map(t => ({ ...t, amount: -money(num(t.amount) * share) }));
    const method = sale.payment_method; // money goes back the way it came
    const receiptNumber = await receiptNo(db, 'REF');
    let back = null;
    if (sale.payments) {
        let left = refund;
        back = parseJson(sale.payments).map((p, i, all) => {
            const amount = i === all.length - 1 ? money(left) : money(refund * num(p.amount) / paid);
            left = money(left - amount);
            return { method: p.method, amount: -amount };
        });
    }

    const row = (await db.query(
        `INSERT INTO transactions
            (user_id, store_location, total_amount, original_total, current_total, payment_method, receipt_number, items, created_at,
             customer_id, customer_name, status, tax_breakdown, is_return, original_transaction_id, return_items, idempotency_key, stock_applied, payments)
         VALUES ($1, $2, $3, 0, $3, $4, $5, $6, NOW(), $7, $8, 'completed', $9, TRUE, $10, $6, $11, TRUE, $12) RETURNING id`,
        [user.id, user.store_location, -refund, method, receiptNumber, JSON.stringify(items), sale.customer_id, sale.customer_name,
            JSON.stringify(tax), sale.id, idempotencyKey, back && JSON.stringify(back)])).rows[0];

    await db.query('UPDATE transactions SET has_returns = TRUE, original_total = total_amount, current_total = $1 WHERE id = $2',
        [money(paid - refunded - refund), sale.id]);
    await db.query(
        `INSERT INTO refunds (transaction_id, original_receipt_number, refund_receipt_number, refund_amount, payment_method, processed_by)
         VALUES ($1, $2, $3, $4, $5, $6)`, [sale.id, sale.receipt_number, receiptNumber, refund, method, user.id]);
    await moveStock(db, user, items, 1, row.id);

    if (method === 'credit' && sale.customer_id) {
        const balance = (await db.query('UPDATE customers SET current_balance = current_balance - $1 WHERE id = $2 RETURNING current_balance',
            [refund, sale.customer_id])).rows[0].current_balance;
        await db.query(
            `INSERT INTO customer_ledger (customer_id, date, description, type, debit, credit, balance, transaction_id)
             VALUES ($1, NOW(), $2, 'RETURN', 0, $3, $4, $5)`, [sale.customer_id, `Credit Return - ${receiptNumber}`, refund, balance, row.id]);
    }
    return { transactionId: row.id, receiptNumber, refundAmount: refund, refundMethod: method, total: -refund, itemCount: items.length, isReturn: true };
}

/** 'valid', 'expired' or false. */
async function checkOverrideCode(db, user, code) {
    const input = String(code || '').trim();
    if (!input || input === LEGACY_DEFAULT_CODE) return false;
    const own = (await db.query('SELECT store_id FROM users WHERE id = $1', [user.id])).rows[0];
    const branchId = (own && own.store_id) || user.store_id || 1;
    const rows = (await db.query(
        'SELECT credit_auth_code, credit_auth_code_expiry FROM system_settings WHERE branch_id = $1 OR branch_id = 1', [branchId])).rows;
    let result = false;
    for (const row of rows) {
        if (String(row.credit_auth_code || '').trim() !== input) continue;
        if (row.credit_auth_code_expiry && new Date() > new Date(row.credit_auth_code_expiry)) result = 'expired';
        else return 'valid';
    }
    return result;
}

/** Take payment for a pending sale. Safe to repeat. */
async function finalizeSale(db, user, id, { paymentMethod, receiptNumber, customerId, overrideCode }) {
    if (!METHODS.includes(paymentMethod)) throw new SaleError('Unknown payment method');
    const sale = (await db.query('SELECT * FROM transactions WHERE id = $1 FOR UPDATE', [parseInt(id) || 0])).rows[0];
    if (!sale) throw new SaleError('Sale not found', 404);
    if (sale.status === 'completed' && !sale.is_return && sale.payment_method === paymentMethod) return { alreadyDone: true };
    if (sale.status !== 'pending' || sale.is_return) throw new SaleError('This sale has already been processed', 409);

    const buyerId = parseInt(customerId) || sale.customer_id || null;
    let buyer = null;
    if (buyerId) {
        buyer = (await db.query('SELECT name, status, current_balance, credit_limit FROM customers WHERE id = $1 AND deleted_at IS NULL FOR UPDATE', [buyerId])).rows[0];
        if (!buyer) throw new SaleError('Customer not found', 404);
    }

    if (paymentMethod === 'credit') {
        if (!buyer) throw new SaleError('Choose a customer for a credit sale');
        if (buyer.status && buyer.status !== 'Active') throw new SaleError('This credit account is not active', 403);
        const total = num(sale.total_amount);
        const over = num(buyer.current_balance) + total > num(buyer.credit_limit) + 0.001;
        if (over && !MANAGERS.includes(user.role) && await checkOverrideCode(db, user, overrideCode) !== 'valid') {
            throw new SaleError('Credit limit exceeded. A manager code is required.', 403);
        }
        const balance = (await db.query('UPDATE customers SET current_balance = current_balance + $1 WHERE id = $2 RETURNING current_balance', [total, buyerId])).rows[0].current_balance;
        await db.query(
            `INSERT INTO customer_ledger (customer_id, date, description, type, debit, credit, balance, transaction_id)
             VALUES ($1, NOW(), $2, 'SALE', $3, 0, $4, $5)`, [buyerId, `Credit Sale - ${sale.receipt_number}`, total, balance, sale.id]);
    }

    // The receipt number stays; the card / momo reference is stored beside it
    await db.query(
        `UPDATE transactions SET payment_method = $1, payment_reference = $2, customer_id = $3, customer_name = $4,
            status = 'completed', stock_applied = TRUE WHERE id = $5`,
        [paymentMethod, receiptNumber || null, buyerId, buyer ? buyer.name : sale.customer_name, sale.id]);
    // Sales created before this change already moved stock (stock_applied is NULL)
    if (sale.stock_applied === false) await completeSale(db, user, sale);
    return { alreadyDone: false };
}

module.exports = { branchFor, PAID_PARTS, SaleError, activeTaxes, quote, createSale, createReturn, finalizeSale, checkOverrideCode };
