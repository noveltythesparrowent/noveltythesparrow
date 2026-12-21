/**
 * Report centre. Each report is one query plus the columns and headline figures
 * to show for it; the page draws them all the same way. Every query is limited
 * to the signed-in user's business ($TENANT), optional branch ($BRANCH_ID /
 * $BRANCH_NAME / $BRANCH_LOC), and, where it is about a period, to $FROM..$TO.
 */
const { PAID_PARTS } = require('./sales');

const TOP = ['admin', 'ceo'];
const num = v => Number(v) || 0;
const sum = (rows, key) => Math.round(rows.reduce((s, r) => s + num(r[key]), 0) * 100) / 100;
const money = (label, value) => ({ label, value, type: 'money' });
const count = (label, value) => ({ label, value, type: 'number' });
const col = (key, label, type = 'text', filter = false) => ({ key, label, type, filter });

const inRange = c => `${c}::date BETWEEN $FROM::date AND $TO::date`;
const TX_BRANCH = `($BRANCH_NAME IS NULL OR LOWER(TRIM(COALESCE(t.store_location, ''))) IN (LOWER($BRANCH_NAME), LOWER($BRANCH_LOC)))`;
const AT_BRANCH = alias => `($BRANCH_ID IS NULL OR ${alias}.branch_id = $BRANCH_ID)`;
const SHOP_STOCK = `CASE WHEN $BRANCH_NAME IS NOT NULL THEN COALESCE((p.stock_levels->>$BRANCH_NAME)::int, 0)
    ELSE COALESCE((SELECT SUM((v.value)::int) FROM jsonb_each_text(COALESCE(p.stock_levels, '{}'::jsonb)) v WHERE v.key <> 'Main Warehouse' AND v.value ~ '^-?\\d+$'), 0) END`;
const TOTAL_STOCK = `CASE WHEN $BRANCH_NAME IS NOT NULL THEN COALESCE((p.stock_levels->>$BRANCH_NAME)::int, 0) ELSE COALESCE(p.stock, 0) END`;

const SALES = `FROM transactions t WHERE COALESCE(t.tenant_id, 1) = $TENANT AND t.status = 'completed' AND ${inRange('t.created_at')} AND ${TX_BRANCH}`;
// One row per item sold; returns count backwards
const LINES = `FROM transactions t
    CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(t.items::jsonb) = 'array' THEN t.items::jsonb ELSE '[]'::jsonb END) i
    WHERE COALESCE(t.tenant_id, 1) = $TENANT AND t.status = 'completed' AND ${inRange('t.created_at')} AND ${TX_BRANCH}`;
const SIGN = `(CASE WHEN t.is_return THEN -1 ELSE 1 END)`;
const QTY = `SUM(${SIGN} * (i->>'qty')::numeric)::float`;
const VALUE = `SUM(${SIGN} * COALESCE((i->>'total')::numeric, (i->>'qty')::numeric * (i->>'price')::numeric))`;
const COST = `SUM(${SIGN} * (i->>'qty')::numeric * COALESCE((i->>'cost_price')::numeric, 0))`;
const STAFF = id => `COALESCE((SELECT COALESCE(u.name, u.email) FROM users u WHERE u.id = ${id}), 'Unknown')`;
const PRODUCT = barcode => `COALESCE((SELECT p.name FROM products p WHERE p.barcode = ${barcode} AND COALESCE(p.tenant_id, 1) = $TENANT LIMIT 1), ${barcode})`;
const CATEGORY = `COALESCE((SELECT p.category FROM products p WHERE p.barcode = i->>'barcode' AND COALESCE(p.tenant_id, 1) = $TENANT LIMIT 1), i->>'category', 'None')`;
const MINE = alias => `COALESCE(${alias}.tenant_id, 1) = $TENANT`;

const salesKpis = rows => [money('Net sales', sum(rows, 'amount')), count('Units sold', sum(rows, 'qty')), count('Lines', rows.length)];

const REPORTS = {
    'profit-loss': {
        title: 'Profit and loss', group: 'Money', top: true,
        columns: [col('line', 'Line'), col('amount', 'Amount', 'money')],
        async run(q) {
            const [s] = await q(`SELECT COALESCE(SUM(total_amount) FILTER (WHERE NOT COALESCE(is_return, FALSE)), 0) AS gross,
                COALESCE(-SUM(total_amount) FILTER (WHERE is_return), 0) AS returns, COALESCE(SUM(discount_amount), 0) AS discounts ${SALES}`);
            const [c] = await q(`SELECT COALESCE(${COST}, 0) AS cost ${LINES}`);
            const [tax] = await q(`SELECT COALESCE(SUM((x->>'amount')::numeric), 0) AS tax FROM transactions t
                CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(t.tax_breakdown::jsonb) = 'array' THEN t.tax_breakdown::jsonb ELSE '[]'::jsonb END) x
                WHERE COALESCE(t.tenant_id, 1) = $TENANT AND t.status = 'completed' AND ${inRange('t.created_at')} AND ${TX_BRANCH}`);
            const [e] = await q(`SELECT COALESCE(SUM(amount), 0) AS n FROM expenses e WHERE ${MINE('e')} AND ${inRange('e.expense_date')} AND ${AT_BRANCH('e')}`);
            const net = num(s.gross) - num(s.returns);
            const gross = net - num(tax.tax) - num(c.cost);
            const rows = [
                ['Sales', num(s.gross)], ['Less returns', -num(s.returns)], ['Less tax collected', -num(tax.tax)],
                ['Less cost of goods sold', -num(c.cost)], ['Gross profit', gross], ['Less expenses', -num(e.n)], ['Net profit', gross - num(e.n)]
            ].map(([line, amount]) => ({ line, amount: Math.round(amount * 100) / 100, strong: /profit/.test(line) }));
            return { rows, kpis: [money('Net sales', net), money('Gross profit', gross), money('Net profit', gross - num(e.n))], note: `Discounts already taken off sales: ${num(s.discounts).toFixed(2)}` };
        }
    },
    'purchase-sale': {
        title: 'Purchase and sale', group: 'Money', top: true,
        columns: [col('day', 'Day', 'date'), col('purchases', 'Purchases', 'money'), col('sales', 'Sales', 'money'), col('difference', 'Sales less purchases', 'money')],
        sql: `SELECT day, COALESCE(SUM(purchases), 0) AS purchases, COALESCE(SUM(sales), 0) AS sales, COALESCE(SUM(sales), 0) - COALESCE(SUM(purchases), 0) AS difference FROM (
                SELECT g.received_at::date AS day, g.quantity_received * COALESCE(g.unit_cost, 0) AS purchases, 0 AS sales FROM goods_received g WHERE ${MINE('g')} AND ${inRange('g.received_at')} AND ${AT_BRANCH('g')}
                UNION ALL SELECT t.created_at::date, 0, t.total_amount ${SALES}) x GROUP BY day ORDER BY day DESC`,
        kpis: r => [money('Purchases', sum(r, 'purchases')), money('Sales', sum(r, 'sales')), money('Difference', sum(r, 'difference'))]
    },
    'tax': {
        title: 'Tax', group: 'Money', top: true,
        columns: [col('tax', 'Tax', 'text', true), col('day', 'Day', 'date'), col('amount', 'Tax amount', 'money')],
        sql: `SELECT x->>'name' AS tax, t.created_at::date AS day, SUM((x->>'amount')::numeric) AS amount FROM transactions t
              CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(t.tax_breakdown::jsonb) = 'array' THEN t.tax_breakdown::jsonb ELSE '[]'::jsonb END) x
              WHERE COALESCE(t.tenant_id, 1) = $TENANT AND t.status = 'completed' AND ${inRange('t.created_at')} AND ${TX_BRANCH} GROUP BY 1, 2 ORDER BY 2 DESC, 1`,
        kpis: r => [money('Total tax', sum(r, 'amount')), ...[...new Set(r.map(x => x.tax))].slice(0, 2).map(n => money(n, sum(r.filter(x => x.tax === n), 'amount')))]
    },
    'expenses': {
        title: 'Expenses', group: 'Money', form: 'expense',
        columns: [col('day', 'Date', 'date'), col('branch', 'Branch', 'text', true), col('category', 'Category', 'text', true), col('note', 'Note'), col('staff', 'Recorded by', 'text', true), col('amount', 'Amount', 'money')],
        sql: `SELECT e.id, e.branch_id, e.expense_date AS day, COALESCE((SELECT b.name FROM branches b WHERE b.id = e.branch_id), '') AS branch,
              e.category, e.description AS note, ${STAFF('e.created_by')} AS staff, e.amount
              FROM expenses e WHERE ${MINE('e')} AND ${inRange('e.expense_date')} AND ${AT_BRANCH('e')} ORDER BY e.expense_date DESC, e.id DESC`,
        kpis: r => [money('Total spent', sum(r, 'amount')), count('Entries', r.length)], chart: { label: 'category', value: 'amount' }
    },
    'profit-item': {
        title: 'Profit by item', group: 'Money', top: true,
        columns: [col('name', 'Item'), col('category', 'Category', 'text', true), col('qty', 'Units', 'number'), col('amount', 'Sales', 'money'), col('cost', 'Cost', 'money'), col('profit', 'Profit', 'money'), col('margin', 'Margin %', 'number')],
        sql: `SELECT i->>'name' AS name, ${CATEGORY} AS category, ${QTY} AS qty, ${VALUE} AS amount, ${COST} AS cost, ${VALUE} - ${COST} AS profit,
              ROUND(100 * (${VALUE} - ${COST}) / NULLIF(${VALUE}, 0), 1) AS margin ${LINES} GROUP BY 1, 2 ORDER BY profit DESC`,
        kpis: r => [money('Sales', sum(r, 'amount')), money('Cost', sum(r, 'cost')), money('Profit before tax', sum(r, 'profit'))], chart: { label: 'name', value: 'profit' }
    },
    'purchase-payments': {
        title: 'Purchase payments', group: 'Money', top: true, noBranch: true,
        columns: [col('day', 'Date', 'date'), col('supplier', 'Supplier', 'text', true), col('note', 'Reference'), col('staff', 'Recorded by', 'text', true), col('amount', 'Amount', 'money')],
        sql: `SELECT e.created_at AS day, (SELECT s.name FROM suppliers s WHERE s.id = e.supplier_id) AS supplier, e.note, ${STAFF('e.created_by')} AS staff, e.amount
              FROM supplier_entries e WHERE ${MINE('e')} AND e.kind = 'payment' AND ${inRange('e.created_at')} ORDER BY e.id DESC`,
        kpis: r => [money('Paid to suppliers', sum(r, 'amount')), count('Payments', r.length)], chart: { label: 'supplier', value: 'amount' }
    },
    'sell-payments': {
        title: 'Sale payments', group: 'Money', top: true,
        columns: [col('day', 'When', 'datetime'), col('receipt', 'Receipt'), col('method', 'Method', 'text', true), col('staff', 'Cashier', 'text', true), col('amount', 'Amount', 'money')],
        sql: `SELECT t.created_at AS day, t.receipt_number AS receipt, p.method, ${STAFF('t.user_id')} AS staff, p.amount
              FROM transactions t ${PAID_PARTS} WHERE COALESCE(t.tenant_id, 1) = $TENANT AND t.status = 'completed' AND ${inRange('t.created_at')} AND ${TX_BRANCH} ORDER BY t.created_at DESC LIMIT 5000`,
        kpis: r => [money('Received', sum(r, 'amount')), ...['cash', 'momo'].map(m => money(m === 'momo' ? 'MoMo' : m[0].toUpperCase() + m.slice(1), sum(r.filter(x => x.method === m), 'amount')))]
    },

    'transactions': {
        title: 'Transaction history', group: 'Sales',
        columns: [col('day', 'When', 'datetime'), col('receipt', 'Receipt'), col('branch', 'Branch', 'text', true), col('kind', 'Type', 'text', true), col('staff', 'Cashier', 'text', true), col('method', 'Paid by', 'text', true), col('customer', 'Customer'), col('amount', 'Amount', 'money')],
        sql: `SELECT t.created_at AS day, t.receipt_number AS receipt, COALESCE(t.store_location, '') AS branch, CASE WHEN t.is_return THEN 'Return' ELSE 'Sale' END AS kind, ${STAFF('t.user_id')} AS staff,
              t.payment_method AS method, t.customer_name AS customer, t.total_amount AS amount ${SALES} ORDER BY t.created_at DESC LIMIT 5000`,
        kpis: r => [money('Net total', sum(r, 'amount')), count('Sales', r.filter(x => x.kind === 'Sale').length), count('Returns', r.filter(x => x.kind === 'Return').length)]
    },
    'daily-summary': {
        title: 'Daily summary', group: 'Sales',
        columns: [col('day', 'Day', 'date'), col('count', 'Sales', 'number'), col('returns', 'Returns', 'number'), col('discounts', 'Discounts', 'money'), col('amount', 'Net sales', 'money')],
        sql: `SELECT t.created_at::date AS day, COUNT(*) FILTER (WHERE NOT COALESCE(t.is_return, FALSE))::int AS count, COUNT(*) FILTER (WHERE t.is_return)::int AS returns,
              COALESCE(SUM(t.discount_amount), 0) AS discounts, SUM(t.total_amount) AS amount ${SALES} GROUP BY 1 ORDER BY 1 DESC`,
        kpis: r => [money('Net sales', sum(r, 'amount')), count('Sales', sum(r, 'count')), money('Best day', Math.max(0, ...r.map(x => num(x.amount))))], chart: { label: 'day', value: 'amount' }
    },
    'by-category': {
        title: 'Sales by category', group: 'Sales',
        columns: [col('name', 'Category'), col('qty', 'Units', 'number'), col('amount', 'Sales', 'money')],
        sql: `SELECT ${CATEGORY} AS name, ${QTY} AS qty, ${VALUE} AS amount ${LINES} GROUP BY 1 ORDER BY amount DESC`,
        kpis: salesKpis, chart: { label: 'name', value: 'amount' }
    },
    'by-method': {
        title: 'By payment method', group: 'Sales',
        columns: [col('method', 'Method'), col('count', 'Payments', 'number'), col('amount', 'Amount', 'money')],
        sql: `SELECT p.method, COUNT(*)::int AS count, SUM(p.amount) AS amount FROM transactions t ${PAID_PARTS}
              WHERE COALESCE(t.tenant_id, 1) = $TENANT AND t.status = 'completed' AND ${inRange('t.created_at')} AND ${TX_BRANCH} GROUP BY 1 ORDER BY amount DESC`,
        kpis: r => [money('Total', sum(r, 'amount')), count('Payments', sum(r, 'count'))], chart: { label: 'method', value: 'amount' }
    },
    'hourly': {
        title: 'Hourly sales', group: 'Sales',
        columns: [col('hour', 'Hour'), col('count', 'Sales', 'number'), col('amount', 'Amount', 'money')],
        sql: `SELECT LPAD(EXTRACT(HOUR FROM t.created_at)::int::text, 2, '0') || ':00' AS hour, COUNT(*)::int AS count, SUM(t.total_amount) AS amount ${SALES} GROUP BY 1 ORDER BY 1`,
        kpis: r => { const best = [...r].sort((a, b) => num(b.amount) - num(a.amount))[0]; return [money('Total', sum(r, 'amount')), { label: 'Busiest hour', value: best ? best.hour : 'None', type: 'text' }]; },
        chart: { label: 'hour', value: 'amount', keepOrder: true }
    },
    'register': {
        title: 'Register (shifts)', group: 'Sales',
        columns: [col('staff', 'Cashier', 'text', true), col('opened', 'Opened', 'datetime'), col('closed', 'Closed', 'datetime'), col('start_cash', 'Float', 'money'), col('cash', 'Cash sales', 'money'), col('end_cash', 'Counted', 'money'), col('difference', 'Difference', 'money'), col('status', 'Status', 'text', true)],
        sql: `SELECT ${STAFF('s.user_id')} AS staff, s.start_time AS opened, s.end_time AS closed, s.start_cash, c.cash, s.end_cash,
              s.end_cash - (COALESCE(s.start_cash, 0) + c.cash) AS difference, CASE WHEN s.end_time IS NULL THEN 'Open' ELSE 'Closed' END AS status
              FROM shifts s CROSS JOIN LATERAL (SELECT COALESCE(SUM(p.amount), 0) AS cash FROM transactions t ${PAID_PARTS}
                  WHERE t.user_id = s.user_id AND t.status = 'completed' AND LOWER(p.method) = 'cash' AND t.created_at >= s.start_time AND t.created_at <= COALESCE(s.end_time, NOW()) AND ${TX_BRANCH}) c
              WHERE ${MINE('s')} AND ${inRange('s.start_time')}
                AND ($BRANCH_ID IS NULL
                     OR EXISTS (SELECT 1 FROM users u WHERE u.id = s.user_id AND (u.store_id = $BRANCH_ID OR LOWER(TRIM(COALESCE(u.store_location, ''))) IN (LOWER($BRANCH_NAME), LOWER($BRANCH_LOC))))
                     OR EXISTS (SELECT 1 FROM transactions tx WHERE tx.user_id = s.user_id AND tx.created_at >= s.start_time AND tx.created_at <= COALESCE(s.end_time, NOW()) AND LOWER(TRIM(COALESCE(tx.store_location, ''))) IN (LOWER($BRANCH_NAME), LOWER($BRANCH_LOC))))
              ORDER BY s.start_time DESC`,
        kpis: r => [count('Shifts', r.length), money('Cash sales', sum(r, 'cash')), money('Over or short', sum(r.filter(x => x.difference !== null), 'difference'))]
    },
    'sales-rep': {
        title: 'Sales representative', group: 'Sales',
        columns: [col('staff', 'Staff'), col('count', 'Sales', 'number'), col('returns', 'Returns', 'number'), col('average', 'Average sale', 'money'), col('amount', 'Net sales', 'money')],
        sql: `SELECT ${STAFF('t.user_id')} AS staff, COUNT(*) FILTER (WHERE NOT COALESCE(t.is_return, FALSE))::int AS count, COUNT(*) FILTER (WHERE t.is_return)::int AS returns,
              ROUND(AVG(t.total_amount) FILTER (WHERE NOT COALESCE(t.is_return, FALSE)), 2) AS average, SUM(t.total_amount) AS amount ${SALES} GROUP BY t.user_id ORDER BY amount DESC`,
        kpis: r => [money('Net sales', sum(r, 'amount')), count('Staff selling', r.length)], chart: { label: 'staff', value: 'amount' }
    },
    'quotations': {
        title: 'Quotations', group: 'Sales', noBranch: true,
        columns: [col('day', 'Date', 'date'), col('number', 'Number'), col('account', 'Account', 'text', true), col('client', 'Client'), col('status', 'Status', 'text', true), col('expires', 'Expires', 'date'), col('amount', 'Amount', 'money')],
        sql: `SELECT q.issue_date AS day, q.invoice_number AS number, c.company_name AS account, q.client_name AS client, q.status, q.expiry_date AS expires, q.total_amount AS amount
              FROM proforma_invoices q JOIN company_users c ON c.id = q.created_by WHERE COALESCE(c.tenant_id, 1) = $TENANT AND ${inRange('q.issue_date')} ORDER BY q.id DESC`,
        kpis: r => [count('Quotations', r.length), money('Quoted', sum(r, 'amount')), money('Turned into sales', sum(r.filter(x => x.status === 'Completed'), 'amount'))]
    },
    'parties': {
        title: 'Suppliers and customers', group: 'Sales', top: true, anyDate: true, noBranch: true,
        columns: [col('name', 'Name'), col('type', 'Type', 'text', true), col('bought', 'We bought', 'money'), col('sold', 'We sold', 'money'), col('owed_by_us', 'We owe', 'money'), col('owed_to_us', 'Owes us', 'money')],
        sql: `SELECT s.name, 'Supplier' AS type, b.bought, 0 AS sold, b.bought - b.back - b.paid AS owed_by_us, 0 AS owed_to_us FROM suppliers s CROSS JOIN LATERAL (SELECT
                  COALESCE((SELECT SUM(g.quantity_received * g.unit_cost) FROM goods_received g WHERE g.supplier_id = s.id), 0) AS bought,
                  COALESCE((SELECT SUM(amount) FROM supplier_entries e WHERE e.supplier_id = s.id AND e.kind = 'return'), 0) AS back,
                  COALESCE((SELECT SUM(amount) FROM supplier_entries e WHERE e.supplier_id = s.id AND e.kind = 'payment'), 0) AS paid) b
              WHERE ${MINE('s')} AND s.deleted_at IS NULL
              UNION ALL SELECT c.name, 'Customer', 0, COALESCE((SELECT SUM(t.total_amount) FROM transactions t WHERE t.customer_id = c.id AND t.status = 'completed'), 0), 0, c.current_balance
              FROM customers c WHERE ${MINE('c')} AND c.deleted_at IS NULL ORDER BY 1`,
        kpis: r => [money('We owe suppliers', sum(r, 'owed_by_us')), money('Customers owe us', sum(r, 'owed_to_us'))]
    },

    'stock': {
        title: 'Stock', group: 'Stock', anyDate: true,
        columns: [col('name', 'Item'), col('category', 'Category', 'text', true), col('shop', 'Shop', 'number'), col('warehouse', 'Warehouse', 'number'), col('total', 'Total', 'number'), col('price', 'Price', 'money'), col('value', 'Value at price', 'money'), col('state', 'State', 'text', true)],
        sql: `SELECT p.name, p.category, (${SHOP_STOCK}) AS shop, COALESCE((p.stock_levels->>'Main Warehouse')::int, 0) AS warehouse, (${TOTAL_STOCK}) AS total,
              p.price, GREATEST((${TOTAL_STOCK}), 0) * p.price AS value,
              CASE WHEN (${TOTAL_STOCK}) <= 0 THEN 'Out' WHEN (${TOTAL_STOCK}) <= COALESCE(p.reorder_level, 0) THEN 'Low' ELSE 'Enough' END AS state
              FROM products p
              WHERE ${MINE('p')} AND p.deleted_at IS NULL ORDER BY p.name`,
        kpis: r => [count('Items', r.length), count('Units', sum(r, 'total')), money('Stock value', sum(r, 'value')), count('Out', r.filter(x => x.state === 'Out').length), count('Low', r.filter(x => x.state === 'Low').length)]
    },
    'adjustments': {
        title: 'Stock adjustments', group: 'Stock',
        columns: [col('day', 'When', 'datetime'), col('name', 'Item'), col('type', 'Type', 'text', true), col('qty', 'Change', 'number'), col('reason', 'Reason'), col('staff', 'By', 'text', true)],
        sql: `SELECT a.created_at AS day, ${PRODUCT('a.product_barcode')} AS name, a.adjustment_type AS type, a.quantity_adjusted AS qty, a.reason, ${STAFF('a.approver_id')} AS staff
              FROM stock_adjustments a WHERE ${MINE('a')} AND ${inRange('a.created_at')} AND ${AT_BRANCH('a')} ORDER BY a.id DESC`,
        kpis: r => [count('Adjustments', r.length), count('Units added', sum(r.filter(x => x.qty > 0), 'qty')), count('Units removed', -sum(r.filter(x => x.qty < 0), 'qty'))]
    },
    'trending': {
        title: 'Trending products', group: 'Stock',
        columns: [col('name', 'Item'), col('qty', 'Units sold', 'number'), col('amount', 'Sales', 'money')],
        sql: `SELECT i->>'name' AS name, ${QTY} AS qty, ${VALUE} AS amount ${LINES} GROUP BY 1 ORDER BY qty DESC LIMIT 50`,
        kpis: salesKpis, chart: { label: 'name', value: 'qty' }
    },
    'slow-movers': {
        title: 'Slow movers (30 days or more)', group: 'Stock', anyDate: true,
        columns: [col('name', 'Item'), col('category', 'Category', 'text', true), col('stock', 'In stock', 'number'), col('value', 'Value at price', 'money'), col('last_sold', 'Last sold', 'date')],
        sql: `WITH sold AS (SELECT i->>'barcode' AS barcode, MAX(t.created_at) AS at FROM transactions t
                  CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(t.items::jsonb) = 'array' THEN t.items::jsonb ELSE '[]'::jsonb END) i
                  WHERE COALESCE(t.tenant_id, 1) = $TENANT AND t.status = 'completed' AND NOT COALESCE(t.is_return, FALSE) AND ${TX_BRANCH} GROUP BY 1)
              SELECT p.name, p.category, (${TOTAL_STOCK}) AS stock, (${TOTAL_STOCK}) * p.price AS value, sold.at AS last_sold
              FROM products p LEFT JOIN sold ON sold.barcode = p.barcode
              WHERE ${MINE('p')} AND p.deleted_at IS NULL AND (${TOTAL_STOCK}) > 0 AND (sold.at IS NULL OR sold.at < NOW() - INTERVAL '30 days')
              AND p.created_at < NOW() - INTERVAL '30 days' ORDER BY value DESC`,
        kpis: r => [count('Slow items', r.length), money('Money sitting in them', sum(r, 'value'))]
    },
    'items': {
        title: 'Items', group: 'Stock', anyDate: true,
        columns: [col('barcode', 'Barcode'), col('name', 'Item'), col('category', 'Category', 'text', true), col('unit', 'Unit', 'text', true), col('price', 'Price', 'money'), col('stock', 'Stock', 'number'), col('reorder', 'Reorder at', 'number')],
        sql: `SELECT p.barcode, p.name, p.category, p.selling_unit AS unit, p.price, (${TOTAL_STOCK}) AS stock, p.reorder_level AS reorder FROM products p WHERE ${MINE('p')} AND p.deleted_at IS NULL ORDER BY p.name`,
        kpis: r => [count('Items', r.length), count('Categories', new Set(r.map(x => x.category)).size)]
    },
    'product-purchases': {
        title: 'Product purchases', group: 'Stock', top: true,
        columns: [col('day', 'When', 'datetime'), col('name', 'Item'), col('supplier', 'Supplier', 'text', true), col('invoice', 'Invoice'), col('qty', 'Units', 'number'), col('cost', 'Unit cost', 'money'), col('amount', 'Amount', 'money')],
        sql: `SELECT g.received_at AS day, ${PRODUCT('g.product_barcode')} AS name, (SELECT s.name FROM suppliers s WHERE s.id = g.supplier_id) AS supplier, g.invoice_number AS invoice,
              g.quantity_received AS qty, g.unit_cost AS cost, g.quantity_received * COALESCE(g.unit_cost, 0) AS amount FROM goods_received g WHERE ${MINE('g')} AND ${inRange('g.received_at')} AND ${AT_BRANCH('g')} ORDER BY g.id DESC`,
        kpis: r => [money('Purchased', sum(r, 'amount')), count('Units', sum(r, 'qty')), count('Deliveries', r.length)]
    },
    'product-sales': {
        title: 'Product sales', group: 'Stock',
        columns: [col('day', 'When', 'datetime'), col('name', 'Item'), col('receipt', 'Receipt'), col('staff', 'Cashier', 'text', true), col('qty', 'Units', 'number'), col('amount', 'Amount', 'money')],
        sql: `SELECT t.created_at AS day, i->>'name' AS name, t.receipt_number AS receipt, ${STAFF('t.user_id')} AS staff, ${SIGN} * (i->>'qty')::numeric AS qty,
              ${SIGN} * COALESCE((i->>'total')::numeric, (i->>'qty')::numeric * (i->>'price')::numeric) AS amount ${LINES} ORDER BY t.created_at DESC LIMIT 5000`,
        kpis: salesKpis
    },
    'daily-by-product': {
        title: 'Daily sales by product', group: 'Stock',
        columns: [col('day', 'Day', 'date'), col('name', 'Item'), col('qty', 'Units', 'number'), col('amount', 'Sales', 'money')],
        sql: `SELECT t.created_at::date AS day, i->>'name' AS name, ${QTY} AS qty, ${VALUE} AS amount ${LINES} GROUP BY 1, 2 ORDER BY 1 DESC, amount DESC LIMIT 5000`,
        kpis: salesKpis
    },
    'purchase-sale-product': {
        title: 'Purchase and sale by product', group: 'Stock', top: true,
        columns: [col('name', 'Item'), col('bought', 'Units bought', 'number'), col('spent', 'Spent', 'money'), col('sold', 'Units sold', 'number'), col('earned', 'Sales', 'money')],
        sql: `SELECT name, SUM(bought)::float AS bought, SUM(spent) AS spent, SUM(sold)::float AS sold, SUM(earned) AS earned FROM (
                SELECT ${PRODUCT('g.product_barcode')} AS name, g.quantity_received AS bought, g.quantity_received * COALESCE(g.unit_cost, 0) AS spent, 0 AS sold, 0 AS earned FROM goods_received g WHERE ${MINE('g')} AND ${inRange('g.received_at')} AND ${AT_BRANCH('g')}
                UNION ALL SELECT i->>'name', 0, 0, ${SIGN} * (i->>'qty')::numeric, ${SIGN} * COALESCE((i->>'total')::numeric, (i->>'qty')::numeric * (i->>'price')::numeric) ${LINES}) x
              GROUP BY name ORDER BY earned DESC`,
        kpis: r => [money('Spent', sum(r, 'spent')), money('Sales', sum(r, 'earned'))]
    }
};

const allowed = (report, role) => !report.top || TOP.includes(role);

async function resolveBranch(pool, user, rawBranch) {
    const id = parseInt(rawBranch, 10);
    if (!id) return null;
    const { rows } = await pool.query(
        'SELECT id, name, location FROM branches WHERE id = $1 AND COALESCE(tenant_id, 1) = $2 AND deleted_at IS NULL',
        [id, user.tenant_id || 1]
    );
    return rows[0] || null;
}

async function run(pool, user, report, query) {
    const day = v => (/^\d{4}-\d{2}-\d{2}$/.test(v || '') && !Number.isNaN(Date.parse(v)) ? v : null);
    const to = day(query.to) || new Date().toISOString().slice(0, 10);
    const from = day(query.from) || to.slice(0, 8) + '01';
    const branch = report.noBranch ? null : await resolveBranch(pool, user, query.branch);

    // Only the placeholders a query mentions are sent to the database
    const q = async text => {
        const values = [];
        const given = {
            TENANT: user.tenant_id || 1,
            FROM: from,
            TO: to,
            BRANCH_ID: branch ? branch.id : null,
            BRANCH_NAME: branch ? branch.name : null,
            BRANCH_LOC: branch ? (branch.location || branch.name) : null
        };
        const sql = text.replace(/\$(TENANT|FROM|TO|BRANCH_ID|BRANCH_NAME|BRANCH_LOC)\b/g, (_, name) => {
            let at = values.findIndex(v => v.name === name);
            if (at < 0) at = values.push({ name, value: given[name] }) - 1;
            const cast = (name === 'TENANT' || name === 'BRANCH_ID') ? '::int'
                : (name === 'BRANCH_NAME' || name === 'BRANCH_LOC') ? '::text' : '';
            return '$' + (at + 1) + cast;
        });
        return (await pool.query(sql, values.map(v => v.value))).rows;
    };
    let result;
    if (report.run) result = await report.run(q);
    else {
        const rows = await q(report.sql);
        result = { rows, kpis: report.kpis(rows) };
    }
    // Dates without a time go out as calendar days, so no browser can shift them
    const dates = report.columns.filter(c => c.type === 'date').map(c => c.key);
    for (const row of result.rows) for (const key of dates) {
        const d = row[key];
        if (d instanceof Date) row[key] = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
    }
    return {
        title: report.title, columns: report.columns, chart: report.chart, form: report.form,
        anyDate: !!report.anyDate, noBranch: !!report.noBranch, branch: branch ? branch.name : null,
        from, to, ...result
    };
}

function parseExpenseInput(body) {
    const amount = Math.round(Number(body?.amount) * 100) / 100;
    const category = String(body?.category || '').replace(/[<>]/g, '').trim().slice(0, 60);
    const on = /^\d{4}-\d{2}-\d{2}$/.test(body?.date || '') && !Number.isNaN(Date.parse(body.date)) ? body.date : null;
    const note = String(body?.note || '').slice(0, 300);
    return { amount, category, on, note, valid: amount > 0 && amount <= 10000000 && !!category && !!on };
}

function register(app, { pool, authenticateToken, logActivity }) {
    app.get('/api/reports-centre', authenticateToken, (req, res) => {
        res.json(Object.entries(REPORTS).filter(([, r]) => allowed(r, req.user.role)).map(([key, r]) => ({ key, title: r.title, group: r.group })));
    });
    app.get('/api/reports-centre/:key', authenticateToken, async (req, res) => {
        const report = Object.hasOwn(REPORTS, req.params.key) ? REPORTS[req.params.key] : null;
        if (!report) return res.status(404).json({ message: 'No such report' });
        if (!allowed(report, req.user.role)) return res.status(403).json({ message: 'That report is for the CEO' });
        try {
            res.json(await run(pool, req.user, report, req.query));
        } catch (err) {
            console.error('Report', req.params.key, err.message);
            res.status(500).json({ message: 'The report could not be built' });
        }
    });
    app.get('/api/expenses', authenticateToken, async (req, res) => {
        try {
            const { rows } = await pool.query(
                `SELECT e.id, e.branch_id, to_char(e.expense_date, 'YYYY-MM-DD') AS day,
                        COALESCE((SELECT b.name FROM branches b WHERE b.id = e.branch_id), '') AS branch,
                        e.category, e.description AS note, ${STAFF('e.created_by')} AS staff, e.amount
                 FROM expenses e WHERE COALESCE(e.tenant_id, 1) = $1
                 ORDER BY e.expense_date DESC, e.id DESC LIMIT 2000`,
                [req.user.tenant_id || 1]
            );
            res.json(rows);
        } catch (err) {
            console.error('Expenses list:', err.message);
            res.status(500).json({ message: 'Could not load expenses' });
        }
    });
    app.post('/api/expenses', authenticateToken, async (req, res) => {
        const { amount, category, on, note, valid } = parseExpenseInput(req.body);
        if (!valid) return res.status(400).json({ message: 'Enter a date, a category and an amount' });
        try {
            const branch = await resolveBranch(pool, req.user, req.body.branch_id || req.user.store_id);
            const branchId = branch ? branch.id : (req.user.store_id || 1);
            await pool.query(
                'INSERT INTO expenses (tenant_id, branch_id, expense_date, category, amount, description, created_by) VALUES ($1, $2, $3, $4, $5, $6, $7)',
                [req.user.tenant_id || 1, branchId, on, category, amount, note, req.user.id]
            );
            await logActivity(req, 'EXPENSE_RECORDED', { category, amount, branch_id: branchId });
            res.json({ success: true });
        } catch (err) {
            console.error('Expense:', err.message);
            res.status(500).json({ message: 'Could not save the expense' });
        }
    });
    app.put('/api/expenses/:id', authenticateToken, async (req, res) => {
        const expenseId = parseInt(req.params.id, 10);
        if (!expenseId) return res.status(400).json({ message: 'Invalid expense ID' });
        const { amount, category, on, note, valid } = parseExpenseInput(req.body);
        if (!valid) return res.status(400).json({ message: 'Enter a date, a category and an amount' });
        try {
            const branch = await resolveBranch(pool, req.user, req.body.branch_id);
            const result = branch
                ? await pool.query(
                    'UPDATE expenses SET expense_date = $1, category = $2, amount = $3, description = $4, branch_id = $5 WHERE id = $6 AND COALESCE(tenant_id, 1) = $7 RETURNING id',
                    [on, category, amount, note, branch.id, expenseId, req.user.tenant_id || 1]
                )
                : await pool.query(
                    'UPDATE expenses SET expense_date = $1, category = $2, amount = $3, description = $4 WHERE id = $5 AND COALESCE(tenant_id, 1) = $6 RETURNING id',
                    [on, category, amount, note, expenseId, req.user.tenant_id || 1]
                );
            if (!result.rows.length) return res.status(404).json({ message: 'Expense not found' });
            await logActivity(req, 'EXPENSE_UPDATED', { id: expenseId, category, amount });
            res.json({ success: true });
        } catch (err) {
            console.error('Expense update:', err.message);
            res.status(500).json({ message: 'Could not update the expense' });
        }
    });
    app.delete('/api/expenses/:id', authenticateToken, async (req, res) => {
        const expenseId = parseInt(req.params.id, 10);
        if (!expenseId) return res.status(400).json({ message: 'Invalid expense ID' });
        try {
            const result = await pool.query(
                'DELETE FROM expenses WHERE id = $1 AND COALESCE(tenant_id, 1) = $2 RETURNING id, category, amount',
                [expenseId, req.user.tenant_id || 1]
            );
            if (!result.rows.length) return res.status(404).json({ message: 'Expense not found' });
            await logActivity(req, 'EXPENSE_DELETED', result.rows[0]);
            res.json({ success: true });
        } catch (err) {
            console.error('Expense delete:', err.message);
            res.status(500).json({ message: 'Could not delete the expense' });
        }
    });
}

module.exports = { register, REPORTS };
