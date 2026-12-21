/**
 * Business accounts, each run by a staff member in charge of it. They, the
 * manager or the CEO set its prices; it quotes and sells at those prices, and only ever sees its own records.
 * Shop prices are never changed from here. The server does all the pricing.
 */
class CompanyError extends Error {
    constructor(message, status = 400) { super(message); this.status = status; }
}

const money = n => Math.round((n + Number.EPSILON) * 100) / 100;
const num = v => Number(v) || 0;
const clean = (v, max = 200) => String(v ?? '').replace(/[<>]/g, '').trim().slice(0, max);
const id = v => parseInt(v) || 0;
const tenant = user => user.tenant_id || 1;
const SETTINGS_KEYS = ['storeName', 'taxId', 'phone', 'monthlyTarget', 'bankName', 'bankAccountName', 'bankAccountNumber', 'bankBranch', 'momoNumber', 'momoName'];
const SETTINGS_COLUMNS = ['store_name', 'tax_id', 'phone', 'monthly_target', 'bank_name', 'bank_account_name', 'bank_account_number', 'bank_branch', 'momo_number', 'momo_name'];

async function setup(pool) {
    // ALTER TABLE needs a table-wide lock even when nothing changes, and on every cold start it queued behind
    // running queries and stalled sales and reports for many seconds. Do it only when this file has changed.
    const version = require('crypto').createHash('sha256').update(require('fs').readFileSync(__filename)).digest('hex');
    const done = await pool.query("SELECT 1 FROM schema_state WHERE step = 'company' AND version = $1", [version]).catch(() => ({ rowCount: 0 }));
    if (done.rowCount) return;
    await pool.query('CREATE SEQUENCE IF NOT EXISTS receipt_number_seq START 100001');
    await pool.query('ALTER TABLE transactions ADD COLUMN IF NOT EXISTS payments JSONB');
    await pool.query('ALTER TABLE goods_received ADD COLUMN IF NOT EXISTS supplier_id INTEGER');
    await pool.query('ALTER TABLE goods_received ADD COLUMN IF NOT EXISTS unit_cost NUMERIC(12,2)');
    await pool.query(`CREATE TABLE IF NOT EXISTS supplier_entries (
        id SERIAL PRIMARY KEY, supplier_id INTEGER NOT NULL, tenant_id INTEGER NOT NULL, kind VARCHAR(10) NOT NULL,
        items JSONB, amount NUMERIC(12,2) NOT NULL DEFAULT 0, note TEXT, created_by INTEGER, created_at TIMESTAMP NOT NULL DEFAULT NOW())`);
    await pool.query('ALTER TABLE supplier_entries ENABLE ROW LEVEL SECURITY');
    await pool.query(`CREATE TABLE IF NOT EXISTS company_prices (
        company_user_id INTEGER NOT NULL, product_id INTEGER NOT NULL, price DECIMAL(12,2) NOT NULL CHECK (price > 0),
        set_by INTEGER, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (company_user_id, product_id))`);
    await pool.query('CREATE TABLE IF NOT EXISTS company_settings (company_user_id INTEGER PRIMARY KEY, data JSONB NOT NULL)');
    await pool.query('ALTER TABLE customers ADD COLUMN IF NOT EXISTS company_user_id INTEGER');
    // created_by holds a company login here, which is not a row in the staff table
    for (const table of ['proforma_invoices', 'sales_invoices', 'company_transactions']) {
        await pool.query(`ALTER TABLE ${table} DROP CONSTRAINT IF EXISTS ${table}_created_by_fkey`);
    }
    await pool.query('CREATE TABLE IF NOT EXISTS schema_state (step TEXT PRIMARY KEY, version TEXT NOT NULL)');
    await pool.query("INSERT INTO schema_state VALUES ('company', $1) ON CONFLICT (step) DO UPDATE SET version = $1", [version]);
}

/** The company record invoices hang on. Made the first time an account needs one. */
async function companyRecord(db, user) {
    const account = (await db.query('SELECT company_id, company_name, email FROM company_users WHERE id = $1 FOR UPDATE', [user.id])).rows[0];
    if (!account) throw new CompanyError('Company account not found', 404);
    if (account.company_id) return account.company_id;
    const made = (await db.query('INSERT INTO companies (name, email) VALUES ($1, $2) RETURNING id', [account.company_name || account.email, account.email])).rows[0];
    await db.query('UPDATE company_users SET company_id = $1 WHERE id = $2', [made.id, user.id]);
    return made.id;
}

/** Company price where one is set, otherwise the shop price. Costs and other branches are removed. */
async function catalogueFor(db, user, rows) {
    const set = await db.query('SELECT product_id, price FROM company_prices WHERE company_user_id = $1', [user.id]);
    const prices = new Map(set.rows.map(r => [r.product_id, Number(r.price)]));
    return rows.map(p => ({
        id: p.id, barcode: p.barcode, name: p.name, category: p.category, selling_unit: p.selling_unit,
        packaging_unit: p.packaging_unit, conversion_rate: p.conversion_rate,
        stock: p.stock, stock_for_branch: p.stock_for_branch,
        price: prices.has(p.id) ? prices.get(p.id) : num(p.price),
        custom_price: prices.has(p.id)
    }));
}

async function ownProforma(db, user, proformaId, lock = '') {
    const row = (await db.query(`SELECT * FROM proforma_invoices WHERE id = $1 AND created_by = $2 ${lock}`, [id(proformaId), user.id])).rows[0];
    if (!row) throw new CompanyError('Proforma not found', 404);
    return row;
}

/** Prices a cart. A proforma of the company's own, still in date, keeps the prices it quoted. */
async function priceCart(db, user, items, proformaId) {
    if (!Array.isArray(items) || !items.length || items.length > 200) throw new CompanyError('Add between 1 and 200 items');
    let quoted = new Map();
    if (proformaId) {
        const quote = await ownProforma(db, user, proformaId, 'FOR UPDATE');
        if (quote.status === 'Completed') throw new CompanyError('That proforma has already been used', 409);
        if (quote.expiry_date && new Date(quote.expiry_date) < new Date()) throw new CompanyError('That proforma has expired', 409);
        const lines = await db.query('SELECT product_id, unit_price FROM proforma_invoice_items WHERE proforma_id = $1', [quote.id]);
        quoted = new Map(lines.rows.map(l => [l.product_id, Number(l.unit_price)]));
    }
    const lines = [];
    for (const item of items) {
        const qty = Number(item.quantity);
        if (!Number.isInteger(qty) || qty < 1 || qty > 100000) throw new CompanyError('Quantity must be a whole number of at least 1');
        const product = (await db.query(
            `SELECT p.id, p.barcode, p.name, COALESCE(cp.price, p.price) AS price
             FROM products p LEFT JOIN company_prices cp ON cp.product_id = p.id AND cp.company_user_id = $2
             WHERE p.id = $1 AND COALESCE(p.tenant_id, 1) = $3 AND p.deleted_at IS NULL`,
            [id(item.product_id), user.id, tenant(user)])).rows[0];
        if (!product) throw new CompanyError(`Product not found: ${clean(item.product_name)}`);
        // The person in charge may raise or lower a line; otherwise the quoted or company price applies
        const asked = money(Number(item.unit_price));
        const price = asked > 0 && asked <= 10000000 ? asked : quoted.has(product.id) ? quoted.get(product.id) : Number(product.price);
        lines.push({ ...product, qty, price, total: money(price * qty) });
    }
    return { lines, total: money(lines.reduce((s, l) => s + l.total, 0)) };
}

function taxesOn(total, details) {
    const rules = (Array.isArray(details) ? details : []).slice(0, 20)
        .map(t => ({ name: clean(t.name, 50), rate: Number(t.rate) }))
        .filter(t => t.name && t.rate > 0 && t.rate <= 100);
    const sum = rules.reduce((s, t) => s + t.rate, 0);
    const breakdown = rules.map(t => ({ ...t, amount: money(total * t.rate / (100 + sum)) }));
    return { breakdown, tax: money(breakdown.reduce((s, t) => s + t.amount, 0)) };
}

/** Takes sold units off the shop shelf, one locked row at a time. */
async function takeFromShop(db, user, lines, invoiceId) {
    const branch = (await db.query('SELECT id, name FROM branches WHERE deleted_at IS NULL ORDER BY is_main DESC NULLS LAST, id LIMIT 1')).rows[0];
    const shop = branch ? branch.name : process.env.MAIN_BRANCH_LOCATION || 'Amasaman';
    for (const line of lines) {
        const row = (await db.query(
            `UPDATE products SET stock = COALESCE(stock, 0) - $1::int,
                stock_levels = jsonb_set(COALESCE(stock_levels, '{}'::jsonb), ARRAY[$2::text],
                    to_jsonb(COALESCE((stock_levels->>$2::text)::int, 0) - $1::int))
             WHERE id = $3 RETURNING (stock_levels->>$2::text)::int AS after`, [line.qty, shop, line.id])).rows[0];
        // user_id is left empty: a company login's number could match a staff member's
        await db.query(
            `INSERT INTO inventory_audit_log (action_type, product_barcode, quantity_before, quantity_after, reference_id, reference_type, branch_id, notes)
             VALUES ('Company sale', $1, $2, $3, $4, 'Sales Invoice', $5, $6)`,
            [line.barcode, row.after + line.qty, row.after, invoiceId, branch ? branch.id : 1, `Company account ${user.id}`]);
    }
}

async function quickSale(db, user, body) {
    const quoteOnly = body.type === 'proforma';
    const method = clean(body.payment_method, 50) || 'Cash';
    const onCredit = method.toLowerCase() === 'credit';
    const proformaId = quoteOnly ? null : id(body.proforma_id) || null;
    const { lines, total } = await priceCart(db, user, body.items, proformaId);
    if (!(Math.abs(Number(body.total) - total) <= 0.011)) {
        throw new CompanyError(`Prices have changed. The correct total is ${total.toFixed(2)}. Refresh and try again.`, 422);
    }
    const { breakdown, tax } = taxesOn(total, body.tax_details);
    const customerName = clean(body.customer_name) || user.company_name || 'Company';
    const invoiceNumber = (quoteOnly ? 'PRO-Q-' : 'INV-Q-') + Date.now() + '-' + user.id + '-' + require('crypto').randomBytes(3).toString('hex').toUpperCase();
    const companyId = await companyRecord(db, user);

    let customerId = null;
    if (onCredit && !quoteOnly) {
        const customer = (await db.query(
            `SELECT id, status, current_balance, credit_limit FROM customers
             WHERE id = $1 AND company_user_id = $2 AND deleted_at IS NULL FOR UPDATE`,
            [id(body.customer_id), user.id])).rows[0];
        if (!customer) throw new CompanyError('Choose one of your credit accounts', 403);
        if (customer.status && customer.status !== 'Active') throw new CompanyError('This credit account is not active', 403);
        if (num(customer.current_balance) + total > num(customer.credit_limit) + 0.001) throw new CompanyError('Credit limit exceeded', 403);
        customerId = customer.id;
        await db.query('UPDATE customers SET current_balance = current_balance + $1 WHERE id = $2', [total, customerId]);
    }

    // A generated invoice or a credit sale is still owed; only a paid sale is marked paid
    const paidNow = !body.skip_stock && !onCredit;
    const [header, itemTable, key] = quoteOnly
        ? ['proforma_invoices', 'proforma_invoice_items', 'proforma_id']
        : ['sales_invoices', 'sales_invoice_items', 'invoice_id'];
    const columns = ['company_id', 'invoice_number', 'subtotal', 'discount_amount', 'tax_amount', 'tax_details', 'total_amount', 'notes', 'created_by', 'client_name', 'payment_method', 'customer_id'];
    const values = [companyId, invoiceNumber, money(total - tax), 0, tax, JSON.stringify(breakdown), total, `Quick Document for ${customerName}`, user.id, customerName, method, customerId];
    if (!quoteOnly) {
        columns.push('status', 'paid_amount', 'proforma_id');
        values.push(paidNow ? 'Paid' : 'Unpaid', paidNow ? total : 0, proformaId);
    }
    const newId = (await db.query(
        `INSERT INTO ${header} (${columns.join(', ')}, issue_date, ${quoteOnly ? 'expiry_date' : 'due_date'})
         VALUES (${values.map((_, i) => '$' + (i + 1)).join(', ')}, NOW(), NOW() + INTERVAL '30 days') RETURNING id`, values)).rows[0].id;
    for (const line of lines) {
        await db.query(
            `INSERT INTO ${itemTable} (${key}, product_name, quantity, unit_price, line_total, product_id, barcode) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
            [newId, line.name, line.qty, line.price, line.total, line.id, line.barcode]);
    }
    if (!quoteOnly) {
        await db.query(
            `INSERT INTO company_transactions (company_id, invoice_id, transaction_type, amount, created_by) VALUES ($1, $2, 'Sale', $3, $4)`,
            [companyId, newId, total, user.id]);
        if (proformaId) await db.query("UPDATE proforma_invoices SET status = 'Completed' WHERE id = $1", [proformaId]);
        if (!body.skip_stock) await takeFromShop(db, user, lines, newId);
    }
    return { invoice_number: invoiceNumber, id: newId, total };
}

async function dashboard(db, user) {
    const mine = [user.id];
    const one = async (sql, params = mine) => (await db.query(sql, params)).rows[0];
    const [proforma, sales, credit, recent] = await Promise.all([
        one('SELECT COUNT(*)::int AS n, COUNT(*) FILTER (WHERE status ILIKE \'Draft\')::int AS draft FROM proforma_invoices WHERE created_by = $1'),
        one(`SELECT COUNT(*)::int AS n, COALESCE(SUM(total_amount), 0) AS total,
            COALESCE(SUM(total_amount - COALESCE(paid_amount, 0)) FILTER (WHERE status <> 'Paid'), 0) AS due FROM sales_invoices WHERE created_by = $1`),
        one(`SELECT COALESCE(SUM(current_balance), 0) AS owed, COALESCE(SUM(credit_limit), 0) AS cap,
            COUNT(*) FILTER (WHERE current_balance > 0)::int AS debtors FROM customers WHERE company_user_id = $1 AND deleted_at IS NULL`),
        db.query(
            `SELECT 'Proforma' AS type, invoice_number, issue_date AS date, total_amount AS amount, status FROM proforma_invoices WHERE created_by = $1
             UNION ALL SELECT 'Sales', invoice_number, issue_date, total_amount, status FROM sales_invoices WHERE created_by = $1
             ORDER BY date DESC LIMIT 10`, mine)
    ]);
    return {
        totalProforma: proforma.n, totalSales: sales.n, totalRevenue: num(sales.total), outstandingBalance: num(sales.due),
        pendingPayments: proforma.draft, totalCreditOwed: num(credit.owed),
        creditUsageRate: (num(credit.cap) ? num(credit.owed) / num(credit.cap) * 100 : 0).toFixed(1),
        activeDebtors: credit.debtors, recentActivity: recent.rows
    };
}

async function settingsFor(db, user) {
    const shop = (await db.query('SELECT * FROM system_settings ORDER BY branch_id LIMIT 1')).rows[0] || {};
    const own = (await db.query('SELECT data FROM company_settings WHERE company_user_id = $1', [user.id])).rows[0]?.data || {};
    const out = {};
    for (const column of [...SETTINGS_COLUMNS, 'currency_symbol', 'vat_rate', 'address', 'receipt_footer']) out[column] = shop[column];
    delete out.monthly_target; // the shop's own target is not the company's business
    SETTINGS_KEYS.forEach((key, i) => { if (own[key] !== undefined && own[key] !== null && own[key] !== '') out[SETTINGS_COLUMNS[i]] = own[key]; });
    return out;
}

async function companyAccount(db, user, companyId) {
    const row = (await db.query('SELECT id, company_name FROM company_users WHERE id = $1 AND COALESCE(tenant_id, 1) = $2', [id(companyId), tenant(user)])).rows[0];
    if (!row) throw new CompanyError('Company account not found', 404);
    return row;
}

async function priceList(db, user, accountId) {
    return { products: (await db.query(
        `SELECT p.id, p.barcode, p.name, p.category, p.price AS shop_price, cp.price AS company_price
         FROM products p LEFT JOIN company_prices cp ON cp.product_id = p.id AND cp.company_user_id = $1
         WHERE COALESCE(p.tenant_id, 1) = $2 AND p.deleted_at IS NULL ORDER BY p.name`, [accountId, tenant(user)])).rows };
}

// set_by is the staff member, or the account itself when its own person in charge sets a price
async function setPrice(db, user, accountId, productParam, value) {
    const productId = id(productParam);
    if (value === null || value === '') {
        await db.query('DELETE FROM company_prices WHERE company_user_id = $1 AND product_id = $2', [accountId, productId]);
        return;
    }
    const price = money(Number(value));
    if (!(price > 0 && price <= 10000000)) throw new CompanyError('Price must be more than 0');
    const found = await db.query('SELECT id FROM products WHERE id = $1 AND COALESCE(tenant_id, 1) = $2 AND deleted_at IS NULL', [productId, tenant(user)]);
    if (!found.rows.length) throw new CompanyError('Product not found', 404);
    await db.query(
        `INSERT INTO company_prices (company_user_id, product_id, price, set_by) VALUES ($1, $2, $3, $4)
         ON CONFLICT (company_user_id, product_id) DO UPDATE SET price = $3, set_by = $4, updated_at = NOW()`,
        [accountId, productId, price, user.id]);
}

/** Every item at once: shop price plus or minus a percentage. null puts all back to shop price. */
async function adjustPrices(db, user, accountId, value) {
    const percent = Number(value);
    if (value !== null && (value === '' || !(percent > -90 && percent <= 500))) throw new CompanyError('Enter a percentage between -89 and 500');
    await db.query('DELETE FROM company_prices WHERE company_user_id = $1', [accountId]);
    if (value === null) return;
    await db.query(
        `INSERT INTO company_prices (company_user_id, product_id, price, set_by)
         SELECT $1, id, ROUND(price * (1 + $2::numeric / 100), 2), $3 FROM products
         WHERE COALESCE(tenant_id, 1) = $4 AND deleted_at IS NULL AND ROUND(price * (1 + $2::numeric / 100), 2) > 0`,
        [accountId, percent, user.id, tenant(user)]);
}

async function recordPayment(db, accountId, invoiceId, value) {
    const invoice = (await db.query('SELECT id, total_amount, paid_amount FROM sales_invoices WHERE id = $1 AND created_by = $2 FOR UPDATE',
        [id(invoiceId), accountId])).rows[0];
    if (!invoice) throw new CompanyError('Invoice not found', 404);
    const amount = money(Number(value));
    const due = money(num(invoice.total_amount) - num(invoice.paid_amount));
    if (!(amount > 0 && amount <= due)) throw new CompanyError(`Enter an amount between 0.01 and ${due.toFixed(2)}`);
    const paid = money(num(invoice.paid_amount) + amount);
    await db.query('UPDATE sales_invoices SET paid_amount = $1, status = $2 WHERE id = $3',
        [paid, paid >= num(invoice.total_amount) ? 'Paid' : 'Partially Paid', invoice.id]);
}

function register(app, { pool, authenticateToken, inTransaction, logActivity }) {
    const fail = (res, err) => {
        if (err instanceof CompanyError) return res.status(err.status).json({ message: err.message });
        console.error('Company:', err.message);
        res.status(500).json({ message: 'Something went wrong. Nothing was changed.' });
    };
    const get = (path, fn) => app.get(path, authenticateToken, async (req, res) => {
        try { res.json(await fn(pool, req.user, req)); } catch (err) { fail(res, err); }
    });
    const change = (method, path, action, fn) => app[method](path, authenticateToken, async (req, res) => {
        try {
            const out = await inTransaction(db => fn(db, req.user, req));
            await logActivity(req, action, { id: req.params.id });
            res.json({ success: true, ...out });
        } catch (err) { fail(res, err); }
    });

    // Proforma and transaction lists: filters, sort and paging run in the database. The totals
    // (KPI cards) and the filter choices always cover all of the company's rows, not just the page.
    const TAB = {
        proforma: {
            from: 'proforma_invoices p', cols: 'p.*', owner: 'p.created_by', date: 'p.issue_date', choice: 'p.status',
            search: ['p.invoice_number', 'p.client_name', 'p.notes'],
            sort: { invoice_number: 'p.invoice_number', client_name: 'p.client_name', issue_date: 'p.issue_date', expiry_date: 'p.expiry_date', total_amount: 'p.total_amount', status: 'p.status' },
            order: 'p.issue_date DESC, p.id DESC'
        },
        transactions: {
            from: 'company_transactions ct LEFT JOIN sales_invoices si ON ct.invoice_id = si.id', cols: 'ct.*, si.invoice_number', owner: 'ct.created_by', date: 'ct.created_at', choice: 'ct.transaction_type',
            search: ['si.invoice_number', 'ct.transaction_type', 'ct.amount'],
            sort: { created_at: 'ct.created_at', invoice_number: 'si.invoice_number', transaction_type: 'ct.transaction_type', amount: 'ct.amount' },
            order: 'ct.created_at DESC, ct.id DESC'
        }
    };
    const DAY = /^\d{4}-\d{2}-\d{2}$/;
    const tabTotals = async (db, userId, kind) => {
        if (kind === 'proforma') {
            const summary = (await db.query(
                `SELECT COUNT(*)::int AS count, COALESCE(SUM(total_amount), 0) AS value,
                 COALESCE(SUM(total_amount) FILTER (WHERE status = 'Completed'), 0) AS converted,
                 COUNT(*) FILTER (WHERE expiry_date < CURRENT_DATE AND status <> 'Completed')::int AS expired
                 FROM proforma_invoices WHERE created_by = $1`, [userId])).rows[0];
            const choices = (await db.query(
                'SELECT DISTINCT status FROM proforma_invoices WHERE created_by = $1 AND status IS NOT NULL ORDER BY status', [userId])).rows.map(r => r.status);
            return { summary, choices };
        }
        const summary = (await db.query(
            `SELECT COUNT(*)::int AS count, COALESCE(SUM(amount), 0) AS total,
             COALESCE(SUM(amount) FILTER (WHERE created_at >= date_trunc('month', CURRENT_DATE)), 0) AS month
             FROM company_transactions WHERE created_by = $1`, [userId])).rows[0];
        const choices = (await db.query(
            'SELECT DISTINCT transaction_type FROM company_transactions WHERE created_by = $1 AND transaction_type IS NOT NULL ORDER BY transaction_type', [userId])).rows.map(r => r.transaction_type);
        return { summary, choices };
    };
    const pagedTab = async (db, user, req, kind) => {
        const t = TAB[kind], q = req.query, args = [user.id], where = [`${t.owner} = $1`];
        const arg = v => { args.push(v); return `$${args.length}`; };
        const choice = String(q.status ?? q.type ?? '').trim().slice(0, 60);
        if (choice) {
            if (kind === 'proforma' && choice === 'Expired') where.push("p.expiry_date < CURRENT_DATE AND p.status <> 'Completed'");
            else where.push(`${t.choice} = ${arg(choice)}`);
        }
        if (DAY.test(q.from || '')) where.push(`${t.date}::date >= ${arg(q.from)}::date`);
        if (DAY.test(q.to || '')) where.push(`${t.date}::date <= ${arg(q.to)}::date`);
        const search = String(q.search || '').trim().slice(0, 100);
        if (search) { const p = arg(`%${search}%`); where.push(`(${t.search.map(c => `${c}::text ILIKE ${p}`).join(' OR ')})`); }
        const sortCol = t.sort[q.key];
        const order = sortCol ? `${sortCol} ${q.dir === 'asc' ? 'ASC' : 'DESC'} NULLS LAST, ${t.order}` : t.order;
        const base = `FROM ${t.from} WHERE ${where.join(' AND ')}`;
        if (q.limit === undefined || q.limit === 'all') return (await db.query(`SELECT ${t.cols} ${base} ORDER BY ${order}`, args)).rows;
        const limit = Math.min(Math.max(parseInt(q.limit, 10) || 10, 1), 200);
        const page = Math.max(parseInt(q.page, 10) || 1, 1);
        const total = (await db.query(`SELECT COUNT(*)::int AS n ${base}`, args)).rows[0].n;
        const rows = (await db.query(`SELECT ${t.cols} ${base} ORDER BY ${order} LIMIT ${limit} OFFSET ${(page - 1) * limit}`, args)).rows;
        const { summary, choices } = await tabTotals(db, user.id, kind);
        return { rows, total, page, limit, pages: Math.max(1, Math.ceil(total / limit)), summary, choices };
    };

    // Paged list: with ?limit=N returns { rows, total, page, limit, pages } and filters by ?search=;
    // without a limit (or limit=all) returns the plain array, as before.
    const listPage = async (db, req, build, params, searchCols, order) => {
        const q = String(req.query.search || '').trim().slice(0, 100);
        const args = [...params];
        let where = '';
        if (q) {
            args.push(`%${q}%`);
            where = ` AND (${searchCols.map(c => `${c}::text ILIKE $${args.length}`).join(' OR ')})`;
        }
        const base = build(where);
        if (req.query.limit === undefined || req.query.limit === 'all') return (await db.query(`${base} ORDER BY ${order}`, args)).rows;
        const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 25, 1), 200);
        const page = Math.max(parseInt(req.query.page, 10) || 1, 1);
        const total = (await db.query(`SELECT COUNT(*)::int AS n FROM (${base}) x`, args)).rows[0].n;
        const rows = (await db.query(`${base} ORDER BY ${order} LIMIT ${limit} OFFSET ${(page - 1) * limit}`, args)).rows;
        return { rows, total, page, limit, pages: Math.max(1, Math.ceil(total / limit)) };
    };

    // ---- the company's own portal ----
    get('/api/company/dashboard', dashboard);
    get('/api/company/settings', settingsFor);
    change('post', '/api/company/settings', 'COMPANY_SETTINGS_SAVED', async (db, user, req) => {
        const data = {};
        for (const key of SETTINGS_KEYS) if (req.body[key] !== undefined) data[key] = clean(req.body[key]);
        await db.query(
            `INSERT INTO company_settings (company_user_id, data) VALUES ($1, $2)
             ON CONFLICT (company_user_id) DO UPDATE SET data = company_settings.data || $2`, [user.id, JSON.stringify(data)]);
    });
    get('/api/company/customers', (db, user, req) => listPage(db, req,
        w => `SELECT id, name, phone, email, status, credit_limit, current_balance, account_number FROM customers
         WHERE company_user_id = $1 AND deleted_at IS NULL${w}`, [user.id], ['name', 'phone', 'email'], 'name'));
    for (const [path, table, items, key] of [
        ['proforma-invoices', 'proforma_invoices', 'proforma_invoice_items', 'proforma_id'],
        ['sales-invoices', 'sales_invoices', 'sales_invoice_items', 'invoice_id']
    ]) {
        get(`/api/company/${path}`, path === 'proforma-invoices'
            ? (db, user, req) => pagedTab(db, user, req, 'proforma')
            : (db, user, req) => listPage(db, req, w => `SELECT * FROM ${table} WHERE created_by = $1${w}`, [user.id], ['invoice_number'], 'issue_date DESC'));
        get(`/api/company/${path}/:id`, async (db, user, req) => {
            const row = (await db.query(`SELECT * FROM ${table} WHERE id = $1 AND created_by = $2`, [id(req.params.id), user.id])).rows[0];
            if (!row) throw new CompanyError('Not found', 404);
            row.items = (await db.query(`SELECT * FROM ${items} WHERE ${key} = $1 ORDER BY id`, [row.id])).rows;
            return row;
        });
    }
    get('/api/company/transactions', (db, user, req) => pagedTab(db, user, req, 'transactions'));
    change('post', '/api/company/quick-sale', 'COMPANY_QUICK_SALE', (db, user, req) => quickSale(db, user, req.body));
    change('post', '/api/company/proforma-invoices/:id/send', 'COMPANY_PROFORMA_SENT', async (db, user, req) => {
        const quote = await ownProforma(db, user, req.params.id, 'FOR UPDATE');
        await db.query("UPDATE proforma_invoices SET status = 'Sent' WHERE id = $1 AND status <> 'Completed'", [quote.id]);
    });
    change('post', '/api/company/sales-invoices/:id/payment', 'COMPANY_PAYMENT_RECORDED',
        (db, user, req) => recordPayment(db, user.id, req.params.id, req.body.amount));

    // ---- the person in charge of an account sets that account's prices ----
    get('/api/company/prices', (db, user) => priceList(db, user, user.id));
    change('put', '/api/company/prices/:productId', 'COMPANY_PRICE_SET', (db, user, req) => setPrice(db, user, user.id, req.params.productId, req.body.price));
    change('post', '/api/company/prices-adjust', 'COMPANY_PRICES_ADJUSTED', (db, user, req) => adjustPrices(db, user, user.id, req.body.percent));

    // ---- managers and CEO: what has been paid ----
    get('/api/company-admin/:id/invoices', async (db, user, req) => {
        const account = await companyAccount(db, user, req.params.id);
        return (await db.query(
            `SELECT id, invoice_number, issue_date, client_name, total_amount, paid_amount, status FROM sales_invoices
             WHERE created_by = $1 ORDER BY issue_date DESC LIMIT 200`, [account.id])).rows;
    });
    change('post', '/api/company-admin/:id/invoices/:invoiceId/payment', 'COMPANY_PAYMENT_RECORDED', async (db, user, req) => {
        const account = await companyAccount(db, user, req.params.id);
        await recordPayment(db, account.id, req.params.invoiceId, req.body.amount);
    });

    // ---- managers: which credit accounts each company holds ----
    get('/api/company-admin/accounts', async (db, user) => (await db.query(
        'SELECT id, company_name, contact_person, email, status FROM company_users WHERE COALESCE(tenant_id, 1) = $1 ORDER BY company_name', [tenant(user)])).rows);
    get('/api/company-admin/:id/customers', async (db, user, req) => {
        const account = await companyAccount(db, user, req.params.id);
        return (await db.query(
            `SELECT id, name, phone, company_user_id FROM customers
             WHERE deleted_at IS NULL AND COALESCE(tenant_id, 1) = $1 AND (company_user_id IS NULL OR company_user_id = $2)
             ORDER BY name`, [tenant(user), account.id])).rows;
    });
    change('put', '/api/company-admin/:id/customers/:customerId', 'COMPANY_CUSTOMER_LINK', async (db, user, req) => {
        const account = await companyAccount(db, user, req.params.id);
        const done = await db.query(
            `UPDATE customers SET company_user_id = $1 WHERE id = $2 AND deleted_at IS NULL AND (company_user_id IS NULL OR company_user_id = $3) RETURNING id`,
            [req.body.linked ? account.id : null, id(req.params.customerId), account.id]);
        if (!done.rows.length) throw new CompanyError('Customer not found', 404);
    });
}

module.exports = { register, setup, catalogueFor };
