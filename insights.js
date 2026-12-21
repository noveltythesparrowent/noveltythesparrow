/** End-of-day and period report. Read only; managers and the CEO. Supports optional branch filter. */
const num = v => Number(v) || 0;
const money = n => Math.round((n + Number.EPSILON) * 100) / 100;
const isDate = v => /^\d{4}-\d{2}-\d{2}$/.test(v) && !Number.isNaN(Date.parse(v));

const { PAID_PARTS } = require('./sales');

async function resolveBranch(db, tenant, rawBranch) {
    const id = parseInt(rawBranch, 10);
    if (!id) return null;
    const { rows } = await db.query(
        'SELECT id, name, location FROM branches WHERE id = $1 AND COALESCE(tenant_id, 1) = $2 AND deleted_at IS NULL',
        [id, tenant]
    );
    return rows[0] || null;
}

async function report(db, user, from, to, rawBranch) {
    const tenant = user.tenant_id || 1;
    const branch = await resolveBranch(db, tenant, rawBranch);
    const given = {
        TENANT: tenant,
        FROM: from,
        TO: to,
        BRANCH_ID: branch ? branch.id : null,
        BRANCH_NAME: branch ? branch.name : null,
        BRANCH_LOC: branch ? (branch.location || branch.name) : null
    };
    const run = async text => {
        const values = [];
        const sql = text.replace(/\$(TENANT|FROM|TO|BRANCH_ID|BRANCH_NAME|BRANCH_LOC)\b/g, (_, name) => {
            let at = values.findIndex(v => v.name === name);
            if (at < 0) at = values.push({ name, value: given[name] }) - 1;
            const cast = (name === 'TENANT' || name === 'BRANCH_ID') ? '::int'
                : (name === 'BRANCH_NAME' || name === 'BRANCH_LOC') ? '::text' : '';
            return '$' + (at + 1) + cast;
        });
        return (await db.query(sql, values.map(v => v.value))).rows;
    };

    const during = col => `${col} >= $FROM::date AND ${col} < $TO::date + 1`;
    const txBranch = `($BRANCH_NAME IS NULL OR LOWER(TRIM(COALESCE(t.store_location, ''))) IN (LOWER($BRANCH_NAME), LOWER($BRANCH_LOC)))`;
    const sold = `FROM transactions t WHERE COALESCE(t.tenant_id, 1) = $TENANT AND t.status = 'completed' AND ${during('t.created_at')} AND ${txBranch}`;
    const lines = `FROM transactions t CROSS JOIN LATERAL jsonb_array_elements(COALESCE(t.items::jsonb, '[]'::jsonb)) i
        WHERE COALESCE(t.tenant_id, 1) = $TENANT AND t.status = 'completed' AND ${during('t.created_at')} AND ${txBranch}`;
    const sign = `CASE WHEN t.is_return THEN -1 ELSE 1 END`;
    const by = m => `COALESCE(SUM((SELECT SUM(p.amount) FROM (SELECT 1) one ${PAID_PARTS} WHERE LOWER(p.method) = '${m}')), 0) AS ${m}`;
    const shopExpr = `CASE WHEN $BRANCH_NAME IS NOT NULL THEN COALESCE((p.stock_levels->>$BRANCH_NAME)::int, 0)
        ELSE COALESCE((SELECT SUM((v.value)::int) FROM jsonb_each_text(COALESCE(p.stock_levels, '{}'::jsonb)) v WHERE v.key <> 'Main Warehouse' AND v.value ~ '^-?\\d+$'), 0) END`;

    const [
        [totals],
        items,
        [cost],
        methods,
        cashiers,
        shifts,
        hours,
        returns,
        company,
        stock,
        low
    ] = await Promise.all([
        run(`SELECT COUNT(*) FILTER (WHERE NOT COALESCE(is_return, FALSE))::int AS count,
            COALESCE(SUM(total_amount), 0) AS net,
            COALESCE(SUM(total_amount) FILTER (WHERE NOT COALESCE(is_return, FALSE)), 0) AS gross,
            COALESCE(-SUM(total_amount) FILTER (WHERE is_return), 0) AS returned,
            COALESCE(SUM(discount_amount), 0) AS discounts ${sold}`),
        run(`SELECT i->>'name' AS name, SUM(${sign} * (i->>'qty')::numeric)::float AS qty,
            SUM(${sign} * COALESCE((i->>'total')::numeric, (i->>'qty')::numeric * (i->>'price')::numeric)) AS amount ${lines}
            GROUP BY 1 ORDER BY amount DESC LIMIT 20`),
        run(`SELECT COALESCE(SUM(${sign} * (i->>'qty')::numeric * COALESCE((i->>'cost_price')::numeric, 0)), 0) AS cost ${lines}`),
        run(`SELECT p.method, COUNT(*)::int AS count, SUM(p.amount) AS amount ${sold.replace(/WHERE/, `${PAID_PARTS} WHERE`)} GROUP BY 1 ORDER BY amount DESC`),
        run(`SELECT COALESCE(u.name, u.email, 'Unknown') AS name,
            COUNT(*) FILTER (WHERE NOT COALESCE(t.is_return, FALSE))::int AS count, COUNT(*) FILTER (WHERE t.is_return)::int AS returns,
            ${by('cash')}, ${by('momo')}, ${by('card')}, ${by('credit')}, SUM(t.total_amount) AS net
            FROM transactions t LEFT JOIN users u ON u.id = t.user_id
            WHERE COALESCE(t.tenant_id, 1) = $TENANT AND t.status = 'completed' AND ${during('t.created_at')} AND ${txBranch} GROUP BY 1 ORDER BY net DESC`),
        run(`SELECT COALESCE(u.name, u.email) AS name, s.start_time, s.end_time, s.start_cash, s.end_cash,
            COALESCE((SELECT SUM(p.amount) FROM transactions t ${PAID_PARTS} WHERE t.user_id = s.user_id AND t.status = 'completed'
                AND LOWER(p.method) = 'cash' AND t.created_at >= s.start_time AND t.created_at <= COALESCE(s.end_time, NOW()) AND ${txBranch}), 0) AS cash_sales
            FROM shifts s JOIN users u ON u.id = s.user_id
            WHERE COALESCE(u.tenant_id, 1) = $TENANT AND ${during('s.start_time')}
              AND ($BRANCH_ID IS NULL
                   OR u.store_id = $BRANCH_ID
                   OR LOWER(TRIM(COALESCE(u.store_location, ''))) IN (LOWER($BRANCH_NAME), LOWER($BRANCH_LOC))
                   OR EXISTS (SELECT 1 FROM transactions tx WHERE tx.user_id = s.user_id AND tx.created_at >= s.start_time AND tx.created_at <= COALESCE(s.end_time, NOW()) AND LOWER(TRIM(COALESCE(tx.store_location, ''))) IN (LOWER($BRANCH_NAME), LOWER($BRANCH_LOC))))
            ORDER BY s.start_time`),
        run(`SELECT EXTRACT(HOUR FROM t.created_at)::int AS hour, COUNT(*)::int AS count, SUM(total_amount) AS amount ${sold} GROUP BY 1 ORDER BY 1`),
        run(`SELECT t.receipt_number, COALESCE(u.name, u.email) AS name, t.created_at, -t.total_amount AS amount
            FROM transactions t LEFT JOIN users u ON u.id = t.user_id
            WHERE COALESCE(t.tenant_id, 1) = $TENANT AND t.is_return AND t.status = 'completed' AND ${during('t.created_at')} AND ${txBranch} ORDER BY t.created_at`),
        run(`SELECT c.company_name AS name, COUNT(*)::int AS count, SUM(s.total_amount) AS total,
            SUM(s.total_amount - COALESCE(s.paid_amount, 0)) AS owed
            FROM sales_invoices s JOIN company_users c ON c.id = s.created_by
            WHERE COALESCE(c.tenant_id, 1) = $TENANT AND ${during('s.issue_date')} GROUP BY 1 ORDER BY total DESC`),
        run(`SELECT a.action_type AS action, COUNT(*)::int AS count, SUM(ABS(COALESCE(a.quantity_after - a.quantity_before, 0)))::int AS units
            FROM inventory_audit_log a JOIN users u ON u.id = a.user_id
            WHERE COALESCE(u.tenant_id, 1) = $TENANT AND a.action_type NOT IN ('Sale', 'Return') AND ${during('a.created_at')}
              AND ($BRANCH_ID IS NULL OR a.branch_id = $BRANCH_ID)
            GROUP BY 1 ORDER BY 1`),
        run(`SELECT p.name, (${shopExpr}) AS shop, COALESCE((p.stock_levels->>'Main Warehouse')::int, 0) AS warehouse, p.reorder_level
            FROM products p WHERE COALESCE(p.tenant_id, 1) = $TENANT AND p.deleted_at IS NULL
            AND (${shopExpr}) <= COALESCE(p.reorder_level, 0) ORDER BY 2 LIMIT 100`)
    ]);

    for (const s of shifts) {
        s.expected = money(num(s.start_cash) + num(s.cash_sales));
        s.difference = s.end_cash === null ? null : money(num(s.end_cash) - s.expected);
    }
    return {
        from, to, branch: branch ? branch.name : null,
        totals: {
            count: totals.count, net: num(totals.net), returned: num(totals.returned), discounts: num(totals.discounts),
            average: totals.count ? money(num(totals.gross) / totals.count) : 0,
            profit: money(num(totals.net) - num(cost.cost))
        },
        methods, cashiers, shifts, items, hours, returns, company, stock, low
    };
}

function register(app, { pool, authenticateToken }) {
    // Customers with their visits and spending. limit=all: the whole list (for the CSV). limit=N: one page,
    // searched by name or phone, with the totals for every customer in summary. No limit: the whole list.
    app.get('/api/insights/customers', authenticateToken, async (req, res) => {
        try {
            const tenant = req.user.tenant_id || 1;
            const base = `SELECT c.id, c.name, c.phone, c.email, c.credit_limit, c.current_balance, c.created_at,
                    COUNT(t.id) FILTER (WHERE NOT COALESCE(t.is_return, FALSE))::int AS visits,
                    COALESCE(SUM(t.total_amount), 0) AS spent, MAX(t.created_at) AS last_visit
                 FROM customers c LEFT JOIN transactions t ON t.customer_id = c.id AND t.status = 'completed'
                 WHERE c.deleted_at IS NULL AND COALESCE(c.tenant_id, 1) = $1
                 GROUP BY c.id`;
            if (req.query.limit === undefined || req.query.limit === 'all') {
                const all = (await pool.query(`SELECT * FROM (${base}) x ORDER BY spent DESC, name`, [tenant])).rows;
                return res.json(all);
            }
            const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 25, 1), 100);
            const page = Math.max(parseInt(req.query.page, 10) || 1, 1);
            const q = String(req.query.search || '').trim().slice(0, 80).toLowerCase().replace(/[%_\\]/g, c => '\\' + c);
            const params = [tenant];
            let filter = '';
            if (q) { params.push(`%${q}%`); filter = ` WHERE (LOWER(name) LIKE $2 OR phone LIKE $2)`; }
            const total = (await pool.query(`SELECT COUNT(*)::int AS n FROM (${base}) x${filter}`, params)).rows[0].n;
            const rows = (await pool.query(
                `SELECT * FROM (${base}) x${filter} ORDER BY spent DESC, name LIMIT ${limit} OFFSET ${(page - 1) * limit}`, params)).rows;
            const sum = (await pool.query(
                `SELECT COUNT(*)::int AS count, COUNT(*) FILTER (WHERE visits >= 2)::int AS repeat,
                        COALESCE(SUM(spent), 0) AS spent, COALESCE(SUM(current_balance), 0) AS owed,
                        COUNT(*) FILTER (WHERE COALESCE(current_balance, 0) > 0)::int AS with_balance,
                        COALESCE(SUM(credit_limit), 0) AS limit_total
                 FROM (${base}) x`, [tenant])).rows[0];
            res.json({
                rows, total, page, limit, pages: Math.max(1, Math.ceil(total / limit)),
                summary: { count: sum.count, repeat: sum.repeat, spent: Number(sum.spent), owed: Number(sum.owed),
                    withBalance: sum.with_balance, limitTotal: Number(sum.limit_total) }
            });
        } catch (err) { console.error('Customer list:', err.message); res.status(500).json({ message: 'Server error' }); }
    });
    app.get('/api/insights/day', authenticateToken, async (req, res) => {
        const today = new Date().toISOString().slice(0, 10);
        const from = String(req.query.from || today), to = String(req.query.to || from);
        if (!isDate(from) || !isDate(to) || from > to) return res.status(400).json({ message: 'Choose a valid date range' });
        try {
            res.json(await report(pool, req.user, from, to, req.query.branch));
        } catch (err) {
            console.error('Report:', err.message);
            res.status(500).json({ message: 'The report could not be built' });
        }
    });
}

module.exports = { register, report };
