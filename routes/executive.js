/** Routes: executive. */
module.exports = (app, { authenticateToken, logActivity, pool }) => {
// 1. Executive Financial Pulse (Global View)
app.get('/api/ceo/financials', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') return res.status(403).json({ message: 'Unauthorized' });

    const { branch, startDate, endDate } = req.query;

    try {
        // Build Dynamic Filters
        let txnWhere = "LOWER(status) = 'completed'";
        let txnParams = [];
        let expenseWhere = "1=1";
        let expenseParams = [];

        // Date Filtering
        if (startDate && endDate) {
            txnWhere += ` AND created_at >= $${txnParams.length + 1} AND created_at <= $${txnParams.length + 2}::date + INTERVAL '1 day' - INTERVAL '1 second'`;
            txnParams.push(startDate, endDate);

            expenseWhere += ` AND expense_date >= $${expenseParams.length + 1} AND expense_date <= $${expenseParams.length + 2}`;
            expenseParams.push(startDate, endDate);
        } else {
            // Default to current month if no dates provided
            txnWhere += " AND created_at >= date_trunc('month', CURRENT_DATE)";
            expenseWhere += " AND expense_date >= date_trunc('month', CURRENT_DATE)";
        }

        if (branch && branch !== 'All Branches') {
            txnWhere += ` AND store_location = $${txnParams.length + 1}`;
            txnParams.push(branch);

            // Resolve branch_id for expenses (Expenses use ID, Transactions use Location Name)
            const branchRes = await pool.query("SELECT id FROM branches WHERE location = $1 OR name = $1", [branch]);
            if (branchRes.rows.length > 0) {
                expenseWhere += ` AND branch_id = $${expenseParams.length + 1}`;
                expenseParams.push(branchRes.rows[0].id);
            }
        }

        const [
            revenueRes,
            costRes,
            expensesRes,
            companyRevRes,
            assetsRes,
            branchRes,
            targetRes,
            topProductsRes,
            slowMovingRes,
            paymentRes
        ] = await Promise.all([
            pool.query(`SELECT COALESCE(SUM(total_amount), 0) as revenue FROM transactions WHERE ${txnWhere}`, txnParams),
            pool.query(`
                SELECT COALESCE(SUM((CASE WHEN is_return THEN -1 ELSE 1 END) * (i->>'qty')::numeric * COALESCE((i->>'cost_price')::numeric, 0)), 0) AS cost
                FROM (SELECT items, is_return FROM transactions WHERE ${txnWhere}) x
                CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(x.items::jsonb) = 'array' THEN x.items::jsonb ELSE '[]'::jsonb END) i
            `, txnParams),
            pool.query(`SELECT COALESCE(SUM(amount), 0) as total FROM expenses WHERE ${expenseWhere}`, expenseParams),
            pool.query('SELECT COALESCE(SUM(total_amount), 0) as total FROM sales_invoices'),
            (branch && branch !== 'All Branches')
                ? pool.query(`SELECT SUM(COALESCE((stock_levels->>$1)::int, 0) * cost_price) as asset_value FROM products WHERE deleted_at IS NULL`, [branch])
                : pool.query(`SELECT SUM(stock * cost_price) as asset_value FROM products WHERE deleted_at IS NULL`),
            pool.query("SELECT COUNT(*) as count FROM branches WHERE deleted_at IS NULL"),
            pool.query("SELECT monthly_target FROM system_settings WHERE id = 1"),
            pool.query(`
                SELECT 
                    item->>'name' as name,
                    SUM(CASE WHEN is_return = TRUE THEN -1 ELSE 1 END * (item->>'qty')::int) as units_sold,
                    SUM(CASE WHEN is_return = TRUE THEN -1 ELSE 1 END * ((item->>'qty')::int * (item->>'price')::numeric)) as revenue
                FROM transactions, jsonb_array_elements(items) as item
                WHERE ${txnWhere}
                GROUP BY item->>'name'
                ORDER BY revenue DESC
                LIMIT 5
            `, txnParams),
            pool.query(`
                SELECT 
                    item->>'name' as name,
                    SUM(CASE WHEN is_return = TRUE THEN -1 ELSE 1 END * (item->>'qty')::int) as units_sold,
                    SUM(CASE WHEN is_return = TRUE THEN -1 ELSE 1 END * ((item->>'qty')::int * (item->>'price')::numeric)) as revenue
                FROM transactions, jsonb_array_elements(items) as item
                WHERE ${txnWhere}
                GROUP BY item->>'name'
                ORDER BY units_sold ASC
                LIMIT 5
            `, txnParams),
            pool.query(`
                SELECT p.method AS payment_method, SUM(p.amount) as total
                FROM transactions t ${require('../sales').PAID_PARTS}
                WHERE ${txnWhere}
                GROUP BY p.method
            `, txnParams)
        ]);

        const revenue = parseFloat(revenueRes.rows[0].revenue || 0);
        const cogs = parseFloat(costRes.rows[0].cost || 0);
        const opex = parseFloat(expensesRes.rows[0].total || 0);
        const companyRevenue = parseFloat(companyRevRes.rows[0].total) || 0;
        const assetValue = parseFloat(assetsRes.rows[0].asset_value) || 0;
        const branchCount = parseInt(branchRes.rows[0].count || 0);
        let target = 50000;
        if (targetRes.rows.length > 0 && targetRes.rows[0].monthly_target) {
            target = parseFloat(targetRes.rows[0].monthly_target);
        }

        let slowMoving = slowMovingRes.rows;
        const topProducts = topProductsRes.rows;
        const topNames = new Set(topProducts.map(p => p.name));
        const allSlowAreTop = slowMoving.length > 0 && slowMoving.every(p => topNames.has(p.name));

        if (allSlowAreTop || slowMoving.length === 0) {
            const excludedNames = [...topNames];
            let deadStockQuery = "SELECT name, 0 as units_sold, 0 as revenue FROM products WHERE stock > 0 AND deleted_at IS NULL";
            let deadStockParams = [];
            if (excludedNames.length > 0) {
                const placeholders = excludedNames.map((_, i) => `$${i + 1}`).join(',');
                deadStockQuery += ` AND name NOT IN (${placeholders})`;
                deadStockParams = excludedNames;
            }
            deadStockQuery += " ORDER BY stock DESC LIMIT 5";
            const deadStockRes = await pool.query(deadStockQuery, deadStockParams);
            if (deadStockRes.rows.length > 0) slowMoving = deadStockRes.rows;
        }

        const grossProfit = revenue - cogs;
        const netProfit = grossProfit - opex;

        logActivity(req, 'VIEW_CEO_FINANCIALS').catch(() => {});
        res.json({
            revenue,
            companyRevenue,
            cogs,
            opex,
            grossProfit,
            netProfit,
            assetValue,
            branchCount,
            target,
            topProducts: topProductsRes.rows,
            slowMoving: slowMoving,
            paymentStats: paymentRes.rows
        });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// 1b. Update Monthly Revenue Target
app.post('/api/ceo/target', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') return res.status(403).json({ message: 'Unauthorized' });
    const { target } = req.body;
    try {
        await pool.query(`
            INSERT INTO system_settings (id, branch_id, store_name, currency_symbol, vat_rate, receipt_footer, monthly_target)
            VALUES (1, 1, 'Novelty The Sparrow', '₵ (GHS)', 0.00, 'Thank you!', $1)
            ON CONFLICT (id) DO UPDATE SET monthly_target = $1
        `, [target]);
        await logActivity(req, 'UPDATE_REVENUE_TARGET', { target });
        res.json({ success: true });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// 2. Branch Performance Matrix
app.get('/api/ceo/branches', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') return res.status(403).json({ message: 'Unauthorized' });

    const { startDate, endDate } = req.query;

    try {
        let whereClause = "LOWER(status) = 'completed'";
        let params = [];

        if (startDate && endDate) {
            whereClause += " AND created_at >= $1 AND created_at <= $2::date + INTERVAL '1 day' - INTERVAL '1 second'";
            params.push(startDate, endDate);
        }

        const result = await pool.query(`
            SELECT 
                COALESCE(store_location, 'Main Branch') as branch,
                COUNT(CASE WHEN is_return = FALSE THEN 1 END) as txn_count,
                SUM(total_amount) as revenue
            FROM transactions
            WHERE ${whereClause}
            GROUP BY store_location
            ORDER BY revenue DESC
        `, params);
        await logActivity(req, 'VIEW_CEO_BRANCHES');
        res.json(result.rows);
    } catch (err) {
        res.status(500).json({ message: 'Server error' });
    }
});

// 5. Pending Credit Approvals
app.get('/api/ceo/approvals/credit-customers', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') return res.status(403).json({ message: 'Unauthorized' });
    try {
        const result = await pool.query(`
            SELECT c.*, u.name as created_by_name, u.store_location as branch,
            CASE 
                WHEN c.pending_credit_limit IS NOT NULL THEN 'Limit Increase' 
                ELSE 'New Account' 
            END as request_type
            FROM customers c
            LEFT JOIN users u ON c.created_by = u.id
            WHERE c.status = 'Pending' OR c.pending_credit_limit IS NOT NULL
            ORDER BY c.created_at DESC
        `);
        await logActivity(req, 'VIEW_CEO_APPROVALS_PENDING');
        res.json(result.rows);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: "Server error" });
    }
});

// 5b. Credit Approval History: the newest 200 (the totals come from /summary, which covers every account)
const CREDIT_HISTORY_SQL = "FROM customers WHERE status IN ('Active', 'Rejected') AND deleted_at IS NULL";
app.get('/api/ceo/approvals/summary', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') return res.status(403).json({ message: 'Unauthorized' });
    try {
        const result = await pool.query(`
            SELECT COUNT(*)::int AS total,
                   COUNT(*) FILTER (WHERE status = 'Active')::int AS active,
                   COALESCE(SUM(credit_limit) FILTER (WHERE status = 'Active'), 0) AS approved_limit,
                   COALESCE(SUM(current_balance), 0) AS owed
            ${CREDIT_HISTORY_SQL}`);
        res.json(result.rows[0]);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: "Server error" });
    }
});
app.get('/api/ceo/approvals/history', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') return res.status(403).json({ message: 'Unauthorized' });
    try {
        const result = await pool.query(`SELECT * ${CREDIT_HISTORY_SQL} ORDER BY created_at DESC LIMIT 200`);
        await logActivity(req, 'VIEW_CEO_APPROVALS_HISTORY');
        res.json(result.rows);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: "Server error" });
    }
});

// 6. Approve Credit Customer
app.post('/api/ceo/approvals/credit-customers/:id/approve', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') return res.status(403).json({ message: 'Unauthorized' });
    try {
        const { id } = req.params;

        const client = await pool.connect();
        try {
            await client.query('BEGIN');
            // Apply pending limit if exists
            await client.query('UPDATE customers SET credit_limit = COALESCE(pending_credit_limit, credit_limit), pending_credit_limit = NULL WHERE id = $1 AND pending_credit_limit IS NOT NULL', [id]);
            // Activate if pending
            await client.query("UPDATE customers SET status = 'Active' WHERE id = $1 AND status = 'Pending'", [id]);
            await client.query('COMMIT');
        } catch (e) { await client.query('ROLLBACK'); throw e; } finally { client.release(); }

        await logActivity(req, 'APPROVE_CREDIT_CUSTOMER', { customerId: id });
        res.json({ success: true });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: "Server error" });
    }
});

// 7. Reject Credit Customer
app.post('/api/ceo/approvals/credit-customers/:id/reject', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') return res.status(403).json({ message: 'Unauthorized' });
    try {
        const { id } = req.params;

        const client = await pool.connect();
        try {
            await client.query('BEGIN');
            // Clear pending limit
            await client.query('UPDATE customers SET pending_credit_limit = NULL WHERE id = $1', [id]);
            // Reject if pending status
            await client.query("UPDATE customers SET status = 'Rejected' WHERE id = $1 AND status = 'Pending'", [id]);
            await client.query('COMMIT');
        } catch (e) { await client.query('ROLLBACK'); throw e; } finally { client.release(); }

        await logActivity(req, 'REJECT_CREDIT_CUSTOMER', { customerId: id });
        res.json({ success: true });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: "Server error" });
    }
});

// 13. High Value Transactions (New)
app.get('/api/ceo/transactions/high-value', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') return res.status(403).json({ message: 'Unauthorized' });
    try {
        const result = await pool.query(`
            SELECT t.*, u.name as cashier_name 
            FROM transactions t
            LEFT JOIN users u ON t.user_id = u.id
            WHERE t.status = 'completed' AND t.created_at >= date_trunc('month', CURRENT_DATE)
            ORDER BY t.total_amount DESC
            LIMIT 5
        `);
        await logActivity(req, 'VIEW_CEO_HIGH_VALUE_TXNS');
        res.json(result.rows);
    } catch (err) { res.status(500).json({ message: "Server error" }); }
});

// Calculate Tax Liability Report
app.get('/api/ceo/tax-report', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') return res.status(403).json({ message: 'Unauthorized' });

    const { startDate, endDate, branch } = req.query;

    try {
        // 1. Get Active Tax Rules (for Columns) - Isolated from Company Portal (branch_id < 1000)
        const branchId = req.user.store_id || 1;
        const rulesRes = await pool.query(
            "SELECT * FROM tax_rules WHERE status = 'Active' AND deleted_at IS NULL AND COALESCE(branch_id, 1) < 1000 AND (branch_id = $1 OR branch_id = 1) ORDER BY name ASC",
            [branchId]
        );
        const activeRules = rulesRes.rows.filter(r => String(r.name || '').trim().toUpperCase() !== 'VAT');

        // Fetch System VAT (Default to Branch 1)
        const settingsRes = await pool.query("SELECT vat_rate FROM system_settings WHERE branch_id = 1");
        const systemVat = settingsRes.rows.length > 0 ? parseFloat(settingsRes.rows[0].vat_rate) : 0.0;

        // Define Report Columns (VAT + Active non-VAT Rules, deduplicated by name)
        const reportRules = [...(systemVat > 0 ? [{ name: 'VAT', rate: systemVat }] : []), ...activeRules];

        // 2. Build Transaction Query
        let whereClause = "LOWER(status) = 'completed'";
        let params = [];

        if (startDate && endDate) {
            whereClause += ` AND created_at >= $${params.length + 1} AND created_at <= $${params.length + 2}::date + INTERVAL '1 day' - INTERVAL '1 second'`;
            params.push(startDate, endDate);
        }

        if (branch && branch !== 'All Branches') {
            whereClause += ` AND (LOWER(store_location) = LOWER($${params.length + 1}) OR store_location ILIKE '%' || $${params.length + 1} || '%')`;
            params.push(branch);
        }

        // 3. Aggregate Data from Transactions
        const txRes = await pool.query(`
            SELECT 
                COALESCE(store_location, 'Main Branch') as branch,
                total_amount,
                tax_breakdown
            FROM transactions
            WHERE ${whereClause}
        `, params);

        const branchData = {};
        const initBranch = (b) => { if (!branchData[b]) branchData[b] = { gross: 0, taxes: {} }; };

        txRes.rows.forEach(row => {
            const b = row.branch;
            const gross = parseFloat(row.total_amount) || 0;
            initBranch(b);
            branchData[b].gross += gross;

            let breakdown = row.tax_breakdown;
            if (typeof breakdown === 'string') {
                try { breakdown = JSON.parse(breakdown); } catch(e) { breakdown = []; }
            }

            if (Array.isArray(breakdown) && breakdown.length > 0) {
                breakdown.forEach(elem => {
                    const tName = elem.name || 'VAT';
                    const tAmt = parseFloat(elem.amount) || 0;
                    branchData[b].taxes[tName] = (branchData[b].taxes[tName] || 0) + tAmt;
                });
            } else if (systemVat > 0) {
                // If System VAT is configured, calculate VAT portion
                const net = gross / (1 + (systemVat / 100));
                const vat = gross - net;
                branchData[b].taxes['VAT'] = (branchData[b].taxes['VAT'] || 0) + vat;
            }
        });

        // 4. Format Output
        const report = Object.keys(branchData).map(bName => {
            const data = branchData[bName];
            const totalTax = Object.values(data.taxes).reduce((a, b) => a + b, 0);
            const netRevenue = data.gross - totalTax;

            // Map to columns defined in reportRules
            const breakdown = reportRules.map(rule => ({
                name: rule.name,
                rate: rule.rate,
                amount: data.taxes[rule.name] || 0
            }));

            return {
                branch: bName,
                grossRevenue: data.gross,
                netRevenue: netRevenue,
                totalTax: totalTax,
                breakdown: breakdown
            };
        });

        await logActivity(req, 'GENERATE_TAX_REPORT', { startDate, endDate, branch });

        res.json({
            period: { start: startDate || 'Month Start', end: endDate || 'Now' },
            rules: reportRules,
            report: report
        });

    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error generating tax report' });
    }
});
};
