/** End-of-day and period report. Read only; managers and the CEO. */
const num = v => Number(v) || 0;
const money = n => Math.round((n + Number.EPSILON) * 100) / 100;
const isDate = v => /^\d{4}-\d{2}-\d{2}$/.test(v) && !Number.isNaN(Date.parse(v));

const { PAID_PARTS } = require('./sales');
async function report(db, user, from, to) {
    const tenant = user.tenant_id || 1;
    const run = async (sql, params = [tenant, from, to]) => (await db.query(sql, params)).rows;
    // Every query takes: tenant, first day, last day (the last day is included)
    const during = col => `${col} >= $2::date AND ${col} < $3::date + 1`;
    const sold = `FROM transactions t WHERE COALESCE(t.tenant_id, 1) = $1 AND t.status = 'completed' AND ${during('t.created_at')}`;

    const [totals] = await run(`SELECT COUNT(*) FILTER (WHERE NOT COALESCE(is_return, FALSE))::int AS count,
        COALESCE(SUM(total_amount), 0) AS net,
        COALESCE(SUM(total_amount) FILTER (WHERE NOT COALESCE(is_return, FALSE)), 0) AS gross,
        COALESCE(-SUM(total_amount) FILTER (WHERE is_return), 0) AS returned,
        COALESCE(SUM(discount_amount), 0) AS discounts ${sold}`);
    const lines = `FROM transactions t CROSS JOIN LATERAL jsonb_array_elements(COALESCE(t.items::jsonb, '[]'::jsonb)) i
        WHERE COALESCE(t.tenant_id, 1) = $1 AND t.status = 'completed' AND ${during('t.created_at')}`;
    const sign = `CASE WHEN t.is_return THEN -1 ELSE 1 END`;
    const items = await run(`SELECT i->>'name' AS name, SUM(${sign} * (i->>'qty')::numeric)::float AS qty,
        SUM(${sign} * COALESCE((i->>'total')::numeric, (i->>'qty')::numeric * (i->>'price')::numeric)) AS amount ${lines}
        GROUP BY 1 ORDER BY amount DESC LIMIT 20`);
    const [cost] = await run(`SELECT COALESCE(SUM(${sign} * (i->>'qty')::numeric * COALESCE((i->>'cost_price')::numeric, 0)), 0) AS cost ${lines}`);
    const methods = await run(`SELECT p.method, COUNT(*)::int AS count, SUM(p.amount) AS amount ${sold.replace(/WHERE/, `${PAID_PARTS} WHERE`)} GROUP BY 1 ORDER BY amount DESC`);
    const by = m => `COALESCE(SUM((SELECT SUM(p.amount) FROM (SELECT 1) one ${PAID_PARTS} WHERE LOWER(p.method) = '${m}')), 0) AS ${m}`;
    const cashiers = await run(`SELECT COALESCE(u.name, u.email, 'Unknown') AS name,
        COUNT(*) FILTER (WHERE NOT COALESCE(t.is_return, FALSE))::int AS count, COUNT(*) FILTER (WHERE t.is_return)::int AS returns,
        ${by('cash')}, ${by('momo')}, ${by('card')}, ${by('credit')}, SUM(t.total_amount) AS net
        FROM transactions t LEFT JOIN users u ON u.id = t.user_id
        WHERE COALESCE(t.tenant_id, 1) = $1 AND t.status = 'completed' AND ${during('t.created_at')} GROUP BY 1 ORDER BY net DESC`);
    const shifts = await run(`SELECT COALESCE(u.name, u.email) AS name, s.start_time, s.end_time, s.start_cash, s.end_cash,
        COALESCE((SELECT SUM(p.amount) FROM transactions t ${PAID_PARTS} WHERE t.user_id = s.user_id AND t.status = 'completed'
            AND LOWER(p.method) = 'cash' AND t.created_at >= s.start_time AND t.created_at <= COALESCE(s.end_time, NOW())), 0) AS cash_sales
        FROM shifts s JOIN users u ON u.id = s.user_id
        WHERE COALESCE(u.tenant_id, 1) = $1 AND ${during('s.start_time')} ORDER BY s.start_time`);
    const hours = await run(`SELECT EXTRACT(HOUR FROM t.created_at)::int AS hour, COUNT(*)::int AS count, SUM(total_amount) AS amount ${sold} GROUP BY 1 ORDER BY 1`);
    const returns = await run(`SELECT t.receipt_number, COALESCE(u.name, u.email) AS name, t.created_at, -t.total_amount AS amount
        FROM transactions t LEFT JOIN users u ON u.id = t.user_id
        WHERE COALESCE(t.tenant_id, 1) = $1 AND t.is_return AND t.status = 'completed' AND ${during('t.created_at')} ORDER BY t.created_at`);
    const company = await run(`SELECT c.company_name AS name, COUNT(*)::int AS count, SUM(s.total_amount) AS total,
        SUM(s.total_amount - COALESCE(s.paid_amount, 0)) AS owed
        FROM sales_invoices s JOIN company_users c ON c.id = s.created_by
        WHERE COALESCE(c.tenant_id, 1) = $1 AND ${during('s.issue_date')} GROUP BY 1 ORDER BY total DESC`);
    const stock = await run(`SELECT a.action_type AS action, COUNT(*)::int AS count, SUM(ABS(COALESCE(a.quantity_after - a.quantity_before, 0)))::int AS units
        FROM inventory_audit_log a JOIN users u ON u.id = a.user_id
        WHERE COALESCE(u.tenant_id, 1) = $1 AND a.action_type NOT IN ('Sale', 'Return') AND ${during('a.created_at')} GROUP BY 1 ORDER BY 1`);
    const low = await run(`WITH shop AS (SELECT name FROM branches WHERE deleted_at IS NULL ORDER BY is_main DESC NULLS LAST, id LIMIT 1)
        SELECT p.name, COALESCE((p.stock_levels->>shop.name)::int, 0) AS shop, COALESCE((p.stock_levels->>'Main Warehouse')::int, 0) AS warehouse, p.reorder_level
        FROM products p, shop WHERE COALESCE(p.tenant_id, 1) = $1 AND p.deleted_at IS NULL
        AND COALESCE((p.stock_levels->>shop.name)::int, 0) <= COALESCE(p.reorder_level, 0) ORDER BY 2 LIMIT 100`, [tenant]);

    for (const s of shifts) {
        s.expected = money(num(s.start_cash) + num(s.cash_sales));
        s.difference = s.end_cash === null ? null : money(num(s.end_cash) - s.expected);
    }
    return {
        from, to,
        totals: {
            count: totals.count, net: num(totals.net), returned: num(totals.returned), discounts: num(totals.discounts),
            average: totals.count ? money(num(totals.gross) / totals.count) : 0,
            profit: money(num(totals.net) - num(cost.cost))
        },
        methods, cashiers, shifts, items, hours, returns, company, stock, low
    };
}

function register(app, { pool, authenticateToken }) {
    app.get('/api/insights/customers', authenticateToken, async (req, res) => {
        try {
            res.json((await pool.query(
                `SELECT c.id, c.name, c.phone, c.email, c.credit_limit, c.current_balance, c.created_at,
                    COUNT(t.id) FILTER (WHERE NOT COALESCE(t.is_return, FALSE))::int AS visits,
                    COALESCE(SUM(t.total_amount), 0) AS spent, MAX(t.created_at) AS last_visit
                 FROM customers c LEFT JOIN transactions t ON t.customer_id = c.id AND t.status = 'completed'
                 WHERE c.deleted_at IS NULL AND COALESCE(c.tenant_id, 1) = $1
                 GROUP BY c.id ORDER BY spent DESC, c.name`, [req.user.tenant_id || 1])).rows);
        } catch (err) { console.error('Customer list:', err.message); res.status(500).json({ message: 'Server error' }); }
    });
    app.get('/api/insights/day', authenticateToken, async (req, res) => {
        const today = new Date().toISOString().slice(0, 10);
        const from = String(req.query.from || today), to = String(req.query.to || from);
        if (!isDate(from) || !isDate(to) || from > to) return res.status(400).json({ message: 'Choose a valid date range' });
        try {
            res.json(await report(pool, req.user, from, to));
        } catch (err) {
            console.error('Report:', err.message);
            res.status(500).json({ message: 'The report could not be built' });
        }
    });
}

module.exports = { register, report };
