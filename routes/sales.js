/** Routes: sales. */
module.exports = (app, { PAGE_ROLES, authenticateToken, guardPageRoute, hideCosts, inTransaction, logActivity, overrideLimiter, pool, sales }) => {
app.get('/sales-dashboard', guardPageRoute(PAGE_ROLES.MANAGERS, 'sales-dashboard.html'));

app.get('/promotions', guardPageRoute(PAGE_ROLES.MANAGERS, 'promotions.html'));

app.get('/transactions', guardPageRoute(PAGE_ROLES.STAFF_ALL, 'transactions.html'));

// Shift Management Endpoints
app.get('/api/shifts/active', authenticateToken, async (req, res) => {
    if (!req.user) return res.status(401).json({ message: 'Not authenticated' });

    try {
        const result = await pool.query(
            "SELECT * FROM shifts WHERE user_id = $1 AND end_time IS NULL",
            [req.user.id]
        );
        res.json({ active: result.rows.length > 0, shift: result.rows[0] });
    } catch (err) {
        res.status(500).json({ message: 'Server error' });
    }
});

app.post('/api/shifts/open', authenticateToken, async (req, res) => {
    if (!req.user) return res.status(401).json({ message: 'Not authenticated' });

    const { startCash, notes } = req.body;

    try {
        const opened = await pool.query(
            "INSERT INTO shifts (user_id, start_cash, notes) SELECT $1::int, $2::numeric, $3::text WHERE NOT EXISTS (SELECT 1 FROM shifts WHERE user_id = $1::int AND end_time IS NULL) RETURNING id",
            [req.user.id, startCash || 0, notes]
        );
        if (opened.rowCount) await logActivity(req, 'OPEN_SHIFT', { startCash });
        res.json({ success: true, alreadyOpen: !opened.rowCount });
    } catch (err) {
        console.error('Shift open error:', err);
        res.status(500).json({ message: 'Server error' });
    }
});

app.get('/api/shifts/summary', authenticateToken, async (req, res) => {
    if (!req.user) return res.status(401).json({ message: 'Not authenticated' });

    try {
        // Get active shift
        const shiftRes = await pool.query(
            "SELECT * FROM shifts WHERE user_id = $1 AND end_time IS NULL",
            [req.user.id]
        );

        if (shiftRes.rows.length === 0) {
            return res.status(404).json({ message: 'No active shift found' });
        }

        const shift = shiftRes.rows[0];

        // Calculate sales for this shift
        const salesRes = await pool.query(
            `SELECT p.method AS payment_method, COALESCE(SUM(p.amount), 0) as total
             FROM transactions t ${require('../sales').PAID_PARTS}
             WHERE t.user_id = $1 AND t.created_at >= $2 AND t.status = 'completed'
             GROUP BY p.method`,
            [req.user.id, shift.start_time]
        );

        let cashSales = 0;
        let momoSales = 0;
        let cardSales = 0;

        salesRes.rows.forEach(row => {
            const method = (row.payment_method || '').toLowerCase();
            const amount = parseFloat(row.total);
            if (method === 'cash') cashSales += amount;
            else if (method === 'momo' || method.includes('mobile')) momoSales += amount;
            else if (method === 'card') cardSales += amount;
        });

        const startCash = parseFloat(shift.start_cash || 0);
        const expectedCash = startCash + cashSales;

        res.json({ startCash, cashSales, momoSales, cardSales, expectedCash });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

app.post('/api/shifts/close', authenticateToken, async (req, res) => {
    if (!req.user) return res.status(401).json({ message: 'Not authenticated' });
    const { endCash, notes } = req.body;
    try {
        const result = await pool.query(
            "UPDATE shifts SET end_time = NOW(), end_cash = $1, notes = $2, status = 'closed' WHERE user_id = $3 AND end_time IS NULL RETURNING id",
            [endCash, notes, req.user.id]
        );
        await logActivity(req, 'CLOSE_SHIFT', { endCash });
        if (result.rowCount === 0) return res.status(400).json({ message: 'No active shift to close' });
        res.json({ success: true });
    } catch (err) { console.error(err); res.status(500).json({ message: 'Server error' }); }
});

// Promotions Endpoints
app.get('/api/promotions', authenticateToken, async (req, res) => {
    if (!req.user) return res.status(401).json({ message: 'Not authenticated' });
    try {
        let query;
        let params = [];

        // Filter by branch for non-CEO/Admin users if they are assigned to a store
        if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.store_id) {
            // For branch users, show only their branch's usage in 'total_discounted'
            query = `
                SELECT p.code, p.discount_percentage, p.created_at, p.branch_id,
                       COALESCE(b.name, 'Global') as branch_name,
                       COALESCE(pu.total_discounted, 0) as total_discounted
                FROM promotions p
                LEFT JOIN branches b ON p.branch_id = b.id
                LEFT JOIN promotion_usage pu ON p.code = pu.promotion_code AND pu.branch_id = $1
                WHERE p.tenant_id = $2 AND p.branch_id = $1 AND p.deleted_at IS NULL
                ORDER BY p.created_at DESC`;
            params.push(req.user.store_id, req.user.tenant_id);
        } else {
            // For Admin/CEO, show global total_discounted
            query = `
                SELECT p.*, COALESCE(b.name, 'Global') as branch_name 
                FROM promotions p
                LEFT JOIN branches b ON p.branch_id = b.id
                WHERE p.tenant_id = $1 AND p.deleted_at IS NULL
                ORDER BY p.created_at DESC`;
            params.push(req.user.tenant_id);
        }

        const result = await pool.query(query, params);
        res.json(result.rows);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

app.post('/api/promotions', authenticateToken, async (req, res) => {
    if (!req.user) return res.status(401).json({ message: 'Not authenticated' });
    const { code, discount } = req.body;
    const branchId = req.user.store_id;

    try {
        // Check if a soft-deleted promotion with the same code exists for this tenant
        const deletedRes = await pool.query(
            'SELECT id FROM promotions WHERE code = $1 AND tenant_id = $2 AND deleted_at IS NOT NULL LIMIT 1',
            [code, req.user.tenant_id]
        );

        if (deletedRes.rows.length > 0) {
            // RESTORE: clear deleted_at and update discount/branch with new values
            await pool.query(
                'UPDATE promotions SET discount_percentage = $1, branch_id = $2, deleted_at = NULL WHERE code = $3 AND tenant_id = $4',
                [discount, branchId, code, req.user.tenant_id]
            );
            await logActivity(req, 'RESTORE_PROMOTION', { code, discount, branchId });
            return res.json({ success: true, restored: true });
        }

        // Fresh INSERT — no deleted record found for this code
        await pool.query(
            'INSERT INTO promotions (code, discount_percentage, branch_id, tenant_id) VALUES ($1, $2, $3, $4)',
            [code, discount, branchId, req.user.tenant_id]
        );
        await logActivity(req, 'CREATE_PROMOTION', { code, discount, branchId, tenantId: req.user.tenant_id });
        res.json({ success: true });
    } catch (err) {
        if (err.code === '23505') {
            return res.status(409).json({ message: `Promotion code "${code}" already exists and is active.` });
        }
        console.error(err);
        res.status(500).json({ message: 'Error creating promotion' });
    }
});

app.delete('/api/promotions/:code', authenticateToken, async (req, res) => {
    if (!req.user) return res.status(401).json({ message: 'Not authenticated' });
    try {
        // Soft delete: hidden from frontend but kept for compliance
        let query = 'UPDATE promotions SET deleted_at = NOW() WHERE code = $1 AND tenant_id = $2 AND deleted_at IS NULL';
        let params = [req.params.code, req.user.tenant_id];

        if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.store_id) {
            query += ' AND branch_id = $3';
            params.push(req.user.store_id);
        }

        const result = await pool.query(query, params);
        if (result.rowCount === 0) {
            return res.status(404).json({ message: 'Promotion not found or access denied' });
        }

        await logActivity(req, 'SOFT_DELETE_PROMOTION', { code: req.params.code });
        res.json({ success: true });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error deleting promotion' });
    }
});

app.get('/api/promotions/validate/:code', authenticateToken, async (req, res) => {
    try {
        let query = 'SELECT * FROM promotions WHERE code = $1 AND tenant_id = $2 AND deleted_at IS NULL';
        let params = [req.params.code, req.user.tenant_id];

        // Validate branch applicability
        if (req.user && req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.store_id) {
            query += ' AND branch_id = $3';
            params.push(req.user.store_id);
        }

        const result = await pool.query(query, params);
        if (result.rows.length > 0) {
            res.json(result.rows[0]);
        } else {
            res.status(404).json({ message: 'Invalid promo code' });
        }
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// Transactions Endpoint
// Sales analytics for the dashboard and profitability pages: the totals, daily series and product,
// payment, cashier and branch breakdowns are worked out in the database for the chosen period.
// Same access rules as /transactions/all. The number rules follow the pages they replace.
const NUM = x => `(CASE WHEN ${x} ~ '^\\s*-?[0-9]+(\\.[0-9]+)?\\s*$' THEN (${x})::numeric END)`;
app.get('/api/sales/analytics', authenticateToken, async (req, res) => {
    if (!req.user || (req.user.role !== 'admin' && req.user.role !== 'manager' && req.user.role !== 'ceo')) {
        return res.status(403).json({ message: 'Unauthorized' });
    }
    try {
        const DAY = /^\d{4}-\d{2}-\d{2}$/;
        const params = [], where = ["t.status = 'completed'"];
        const arg = v => { params.push(v); return `$${params.length}`; };
        if (req.user.role !== 'ceo') where.push(`t.store_location = ${arg(req.user.store_location)}`);
        if (DAY.test(req.query.from || '')) where.push(`t.created_at >= ${arg(req.query.from)}::date`);
        if (DAY.test(req.query.to || '')) where.push(`t.created_at < (${arg(req.query.to)}::date + 1)`);
        if (req.query.exclude_returns === '1') where.push('NOT COALESCE(t.is_return, FALSE)');
        const sql = `
            WITH tx AS (
                SELECT t.id, t.created_at, t.total_amount, t.payment_method, t.items,
                       t.store_location, u.name AS cashier_name
                FROM transactions t LEFT JOIN users u ON t.user_id = u.id
                WHERE ${where.join(' AND ')}
            ),
            lines AS (
                SELECT tx.id, tx.created_at, tx.total_amount,
                       COALESCE(NULLIF(e->>'name', ''), NULLIF(e->>'barcode', ''), 'Unknown') AS ident,
                       COALESCE(NULLIF(e->>'name', ''), 'Item') AS name,
                       COALESCE(NULLIF(${NUM("e->>'qty'")}, 0), 1) AS qty,
                       COALESCE(${NUM("e->>'price'")}, 0) AS price,
                       COALESCE(${NUM("e->>'cost_price'")}, 0) AS cost
                FROM tx, LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(tx.items) = 'array' THEN tx.items ELSE '[]'::jsonb END) e
            ),
            subs AS (SELECT id, SUM(price * qty) AS sub FROM lines GROUP BY id)
            SELECT
                (SELECT COUNT(*)::int FROM tx) AS count,
                (SELECT COALESCE(SUM(total_amount), 0) FROM tx) AS revenue,
                (SELECT COALESCE(SUM(cost * qty), 0) FROM lines) AS cost,
                (SELECT COALESCE(json_agg(DISTINCT ident), '[]'::json) FROM lines WHERE cost = 0) AS missing_cost,
                (SELECT COALESCE(json_agg(d ORDER BY d.day), '[]'::json) FROM (
                    SELECT r.day, r.revenue, COALESCE(c.cost, 0) AS cost
                    FROM (SELECT created_at::date AS day, SUM(total_amount) AS revenue FROM tx GROUP BY 1) r
                    LEFT JOIN (SELECT created_at::date AS day, SUM(cost * qty) AS cost FROM lines GROUP BY 1) c ON c.day = r.day) d) AS daily,
                (SELECT COALESCE(json_agg(p), '[]'::json) FROM (
                    SELECT l.name, SUM(l.qty) AS qty,
                           SUM(l.price * l.qty * CASE WHEN s.sub > 0 AND l.total_amount > 0 THEN l.total_amount / s.sub ELSE 1 END) AS revenue
                    FROM lines l JOIN subs s ON s.id = l.id GROUP BY l.name) p) AS products,
                (SELECT COALESCE(json_agg(m), '[]'::json) FROM (
                    SELECT payment_method AS method, COUNT(*)::int AS count FROM tx GROUP BY payment_method) m) AS payments,
                (SELECT COALESCE(json_agg(c), '[]'::json) FROM (
                    SELECT COALESCE(cashier_name, 'Unknown') AS name, COUNT(*)::int AS count, SUM(total_amount) AS total
                    FROM tx GROUP BY 1) c) AS cashiers,
                (SELECT COALESCE(json_agg(b), '[]'::json) FROM (
                    SELECT COALESCE(store_location, 'Accra Main Branch') AS name, SUM(total_amount) AS total
                    FROM tx GROUP BY 1) b) AS stores`;
        const row = (await pool.query(sql, params)).rows[0];
        res.json({
            count: row.count, revenue: Number(row.revenue), cost: Number(row.cost),
            missingCost: row.missing_cost,
            daily: row.daily.map(d => ({ day: d.day, revenue: Number(d.revenue), cost: Number(d.cost) })),
            products: row.products.map(p => ({ name: p.name, qty: Number(p.qty), revenue: Number(p.revenue) })),
            payments: row.payments.map(m => ({ method: m.method, count: m.count })),
            cashiers: row.cashiers.map(c => ({ name: c.name, count: c.count, total: Number(c.total) })),
            stores: row.stores.map(b => ({ name: b.name, total: Number(b.total) }))
        });
    } catch (err) {
        console.error('Sales analytics error:', err);
        res.status(500).json({ message: 'Server error' });
    }
});

app.get('/transactions/all', authenticateToken, async (req, res) => {
    if (!req.user || (req.user.role !== 'admin' && req.user.role !== 'manager' && req.user.role !== 'ceo')) {
        return res.status(403).json({ message: 'Unauthorized' });
    }

    try {
        // CEO users see all branches; managers/admins see their location only
        const storeLocation = req.user.role === 'ceo' ? null : req.user.store_location;
        let query = `SELECT t.*, u.name as cashier_name 
             FROM transactions t 
             LEFT JOIN users u ON t.user_id = u.id
             WHERE t.status = 'completed'`;

        const params = [];
        if (storeLocation) {
            params.push(storeLocation);
            query += ` AND t.store_location = $${params.length}`;
        }
        // Optional period: from and to as YYYY-MM-DD, both days included
        const DAY = /^\d{4}-\d{2}-\d{2}$/;
        if (DAY.test(req.query.from || '')) {
            params.push(req.query.from);
            query += ` AND t.created_at >= $${params.length}::date`;
        }
        if (DAY.test(req.query.to || '')) {
            params.push(req.query.to);
            query += ` AND t.created_at < ($${params.length}::date + 1)`;
        }

        // Optional customer: the credit statement asks for one customer's sales only
        if (/^\d{1,10}$/.test(String(req.query.customer_id || ''))) {
            params.push(Number(req.query.customer_id));
            query += ` AND t.customer_id = $${params.length}`;
        }

        query += ` ORDER BY t.created_at DESC`;

        const result = await pool.query(query, params);
        await logActivity(req, 'VIEW_TRANSACTION_HISTORY');
        res.json(result.rows);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// User Transactions Endpoint
app.get('/transactions/me', authenticateToken, hideCosts, async (req, res) => {
    if (!req.user) return res.status(401).json({ message: 'Not authenticated' });

    try {
        // Get current shift for the user
        const shiftRes = await pool.query(
            "SELECT id, start_time FROM shifts WHERE user_id = $1 AND end_time IS NULL",
            [req.user.id]
        );

        // The user's own completed sales; on an open shift, only since the shift started
        const params = [req.user.id];
        let base = "t.user_id = $1 AND t.status = 'completed'";
        if (shiftRes.rows.length > 0) {
            params.push(shiftRes.rows[0].start_time);
            base += ` AND t.created_at >= $${params.length}`;
        }

        // Without limit: the whole list, as before
        if (req.query.limit === undefined) {
            const result = await pool.query(`SELECT t.* FROM transactions t WHERE ${base} ORDER BY t.created_at DESC`, params);
            return res.json(result.rows);
        }

        // With limit: one page, the search and payment filter applied, and the totals for the whole shift
        const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 25, 1), 100);
        const page = Math.max(parseInt(req.query.page, 10) || 1, 1);
        const q = String(req.query.q || '').trim().slice(0, 80).replace(/[%_\\]/g, c => '\\' + c);
        const method = String(req.query.method || '');

        const where = [base];
        const fp = [...params];
        if (q) {
            fp.push(`%${q}%`);
            const n = fp.length;
            where.push(`(t.receipt_number ILIKE $${n} OR t.customer_name ILIKE $${n} OR t.items::text ILIKE $${n})`);
        }
        if (method === 'return') where.push('t.is_return = TRUE');
        else if (method === 'split') where.push('t.payments IS NOT NULL');
        else if (['cash', 'momo', 'card', 'credit'].includes(method)) {
            fp.push(method);
            const n = fp.length;
            where.push(`(t.payment_method = $${n} OR t.payments @> jsonb_build_array(jsonb_build_object('method', $${n}::text)))`);
        }
        const W = where.join(' AND ');

        const total = (await pool.query(`SELECT COUNT(*)::int AS n FROM transactions t WHERE ${W}`, fp)).rows[0].n;
        const rows = (await pool.query(
            `SELECT t.* FROM transactions t WHERE ${W} ORDER BY t.created_at DESC LIMIT ${limit} OFFSET ${(page - 1) * limit}`, fp)).rows;

        // The totals shown above the list cover every sale on the shift, whatever the search
        const sum = (await pool.query(
            `SELECT COUNT(*) FILTER (WHERE NOT t.is_return)::int AS sales, COALESCE(SUM(t.total_amount), 0) AS net
             FROM transactions t WHERE ${base}`, params)).rows[0];
        const byMethod = (await pool.query(
            `SELECT p.method, COALESCE(SUM(p.amount), 0) AS amount
             FROM transactions t ${require('../sales').PAID_PARTS} WHERE ${base} GROUP BY p.method`, params)).rows;
        const methods = {};
        byMethod.forEach(r => { methods[r.method] = Number(r.amount); });

        res.json({
            rows, total, page, limit, pages: Math.max(1, Math.ceil(total / limit)),
            summary: { sales: sum.sales, net: Number(sum.net), methods }
        });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// Get Single Transaction Endpoint
app.get('/transactions/:id', authenticateToken, async (req, res) => {
    if (!req.user) return res.status(401).json({ message: 'Not authenticated' });

    let { id } = req.params;
    const isReceiptFormat = id.startsWith('RCP') || id.startsWith('REF') || (id.length > 10 && !isNaN(id));

    try {
        let result;
        if (isReceiptFormat) {
            // Query by receipt_number column
            const receiptNum = (id.startsWith('RCP') || id.startsWith('REF')) ? id : 'RCP' + id;
            result = await pool.query(`
                SELECT t.*, CASE WHEN t.is_return THEN 'RETURN' ELSE 'SALE' END as type, u.name AS cashier_name, u.store_id, c.name AS customer_name, c.current_balance, c.credit_limit
                FROM transactions t
                LEFT JOIN users u ON t.user_id = u.id
                LEFT JOIN customers c ON t.customer_id = c.id
                WHERE t.receipt_number = $1
            `, [receiptNum]);
        } else {
            // Query by numeric ID
            const numericId = parseInt(id);
            if (isNaN(numericId)) return res.status(400).json({ message: 'Invalid transaction ID format' });

            result = await pool.query(`
            SELECT t.*, CASE WHEN t.is_return THEN 'RETURN' ELSE 'SALE' END as type, u.name AS cashier_name, u.store_id, c.name AS customer_name, c.current_balance, c.credit_limit
            FROM transactions t
            LEFT JOIN users u ON t.user_id = u.id
            LEFT JOIN customers c ON t.customer_id = c.id
            WHERE t.id = $1
            `, [numericId]);
        }

        if (result.rows.length === 0) {
            return res.status(404).json({ message: 'Transaction not found' });
        }

        const txn = result.rows[0];
        let taxBreakdown = [];
        let totalTax = 0;
        let subtotal = 0;

        // Use stored breakdown if available (New System)
        // Check for non-null to distinguish new transactions (even with 0 tax) from legacy ones
        if (txn.tax_breakdown !== null) {
            taxBreakdown = Array.isArray(txn.tax_breakdown) ? txn.tax_breakdown : [];
            totalTax = taxBreakdown.reduce((sum, t) => sum + parseFloat(t.amount), 0);
            subtotal = parseFloat(txn.total_amount) - totalTax;
        } else {
            // Legacy Fallback (Only for old transactions where tax_breakdown is NULL)
            const branchId = txn.store_id || req.user.store_id || 1;
            let settingsRes = await pool.query('SELECT vat_rate FROM system_settings WHERE branch_id = $1', [branchId]);
            if (settingsRes.rows.length === 0) settingsRes = await pool.query('SELECT vat_rate FROM system_settings WHERE branch_id = 1');
            const vatRate = settingsRes.rows.length > 0 ? parseFloat(settingsRes.rows[0].vat_rate) : 0.0;

            const total = parseFloat(txn.total_amount);
            totalTax = total - (total / (1 + (vatRate / 100)));
            subtotal = total - totalTax;

            taxBreakdown = [{ name: `VAT (${vatRate}%)`, amount: totalTax }];
        }

        await logActivity(req, 'VIEW_TRANSACTION_DETAIL', { id });
        res.json({
            ...txn,
            subtotal,
            tax: totalTax,
            taxBreakdown,
            discount: 0
        });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// Finalize Transaction Endpoint
app.put('/transactions/:id/finalize', authenticateToken, overrideLimiter, async (req, res) => {
    try {
        const result = await inTransaction(client => sales.finalizeSale(client, req.user, req.params.id, req.body || {}));
        if (!result.alreadyDone) {
            await logActivity(req, 'FINALIZE_TRANSACTION', { id: req.params.id, paymentMethod: req.body.paymentMethod });
        }
        res.json({ success: true });
    } catch (err) {
        saleFailure(res, err, 'payment');
    }
});

// Get Transaction by Receipt Number (for returns)
app.get('/transactions/receipt/:receiptNumber', authenticateToken, hideCosts, async (req, res) => {
    if (!req.user) return res.status(401).json({ message: 'Not authenticated' });

    const { receiptNumber } = req.params;

    try {
        let result;

        // Try to determine if the input is numeric or text
        const isNumeric = /^\d+$/.test(receiptNumber);

        if (isNumeric) {
            // Search by ID if input is numeric
            result = await pool.query(`
                SELECT t.*, u.name AS cashier_name, u.store_id, c.name AS customer_name, c.current_balance, c.credit_limit
                FROM transactions t
                LEFT JOIN users u ON t.user_id = u.id
                LEFT JOIN customers c ON t.customer_id = c.id
                WHERE t.id = $1 AND t.status = 'completed'
            `, [receiptNumber]);
        } else {
            // Search by receipt_number if input contains letters
            result = await pool.query(`
                SELECT t.*, u.name AS cashier_name, u.store_id, c.name AS customer_name, c.current_balance, c.credit_limit
                FROM transactions t
                LEFT JOIN users u ON t.user_id = u.id
                LEFT JOIN customers c ON t.customer_id = c.id
                WHERE t.receipt_number = $1 AND t.status = 'completed'
            `, [receiptNumber]);
        }

        if (result.rows.length === 0) {
            // FALLBACK: Search in sales_invoices (Company Portal Quick Sales)
            const invoiceResult = await pool.query(`
                SELECT 
                    si.id, 
                    si.invoice_number as receipt_number, 
                    si.total_amount, 
                    si.subtotal, 
                    si.tax_amount as tax,
                    si.tax_details as tax_breakdown,
                    si.created_at, 
                    si.client_name as customer_name,
                    si.payment_method,
                    COALESCE(u.name, 'Admin') as cashier_name,
                    'SALE' as type,
                    (SELECT COALESCE(json_agg(json_build_object(
                        'name', product_name,
                        'qty', quantity,
                        'price', unit_price,
                        'barcode', barcode,
                        'total', line_total
                    )), '[]'::json) FROM sales_invoice_items WHERE invoice_id = si.id) as items
                FROM sales_invoices si
                LEFT JOIN users u ON si.created_by = u.id
                WHERE si.invoice_number = $1 OR si.id::text = $1
            `, [receiptNumber]);

            if (invoiceResult.rows.length > 0) {
                result = invoiceResult;
            } else {
                return res.status(404).json({ message: 'Transaction not found' });
            }
        }

        const txn = result.rows[0];
        let taxBreakdown = [];
        let totalTax = 0;
        let subtotal = 0;

        // Use stored breakdown if available (New System)
        if (txn.tax_breakdown !== null) {
            taxBreakdown = Array.isArray(txn.tax_breakdown) ? txn.tax_breakdown : [];
            totalTax = taxBreakdown.reduce((sum, t) => sum + parseFloat(t.amount), 0);
            subtotal = parseFloat(txn.total_amount) - totalTax;
        } else {
            // Legacy fallback
            totalTax = parseFloat(txn.tax) || 0;
            subtotal = parseFloat(txn.total_amount) - totalTax;
        }

        const finalTransaction = {
            ...txn,
            subtotal: subtotal,
            tax: totalTax,
            taxBreakdown: taxBreakdown
        };

        res.json(finalTransaction);
    } catch (err) {
        console.error('Error fetching transaction by receipt:', err);
        res.status(500).json({ message: 'Server error' });
    }
});

// Get Return Transactions. With ?limit=N: one page plus totals for every return (search, date range
// and page are applied in the database). Without a limit: all matching returns, as before.
const RETURN_DAY = /^\d{4}-\d{2}-\d{2}$/;
const RETURN_QTY = "(CASE WHEN COALESCE(e->>'returned_qty', e->>'qty', e->>'quantity', '0') ~ '^\\s*[0-9]+(\\.[0-9]+)?\\s*$' THEN COALESCE(e->>'returned_qty', e->>'qty', e->>'quantity', '0')::numeric ELSE 0 END)";
app.get('/api/transactions/returns', authenticateToken, async (req, res) => {
    if (!req.user) return res.status(401).json({ message: 'Not authenticated' });
    try {
        const q = req.query, args = [], where = ["t.is_return = TRUE AND t.status = 'completed'"];
        const arg = v => { args.push(v); return `$${args.length}`; };
        if (RETURN_DAY.test(q.from || '')) where.push(`t.created_at::date >= ${arg(q.from)}::date`);
        if (RETURN_DAY.test(q.to || '')) where.push(`t.created_at::date <= ${arg(q.to)}::date`);
        const search = String(q.search || '').trim().slice(0, 100);
        if (search) {
            const p = arg(`%${search}%`);
            where.push(`(t.receipt_number::text ILIKE ${p} OR c.name::text ILIKE ${p} OR u.name::text ILIKE ${p} OR t.return_items::text ILIKE ${p})`);
        }
        const base = `FROM transactions t
            LEFT JOIN users u ON t.user_id = u.id
            LEFT JOIN customers c ON t.customer_id = c.id
            WHERE ${where.join(' AND ')}`;
        const cols = 'SELECT t.*, u.name AS cashier_name, u.store_id, c.name AS customer_name, c.current_balance, c.credit_limit';
        if (q.limit === undefined || q.limit === 'all') {
            const result = await pool.query(`${cols} ${base} ORDER BY t.created_at DESC`, args);
            return res.json({ returns: result.rows });
        }
        const limit = Math.min(Math.max(parseInt(q.limit, 10) || 10, 1), 200);
        const page = Math.max(parseInt(q.page, 10) || 1, 1);
        const total = (await pool.query(`SELECT COUNT(*)::int AS n ${base}`, args)).rows[0].n;
        const rows = (await pool.query(`${cols} ${base} ORDER BY t.created_at DESC LIMIT ${limit} OFFSET ${(page - 1) * limit}`, args)).rows;
        const summary = (await pool.query(`
            SELECT COUNT(*)::int AS count,
                   COALESCE(SUM(t.total_amount), 0) AS amount,
                   COUNT(*) FILTER (WHERE t.created_at >= date_trunc('month', CURRENT_DATE))::int AS monthly,
                   COALESCE(SUM((SELECT COALESCE(SUM(${RETURN_QTY}), 0) FROM jsonb_array_elements(CASE WHEN jsonb_typeof(t.return_items) = 'array' THEN t.return_items ELSE '[]'::jsonb END) e)), 0) AS items
            FROM transactions t
            WHERE t.is_return = TRUE AND t.status = 'completed'`)).rows[0];
        res.json({ returns: rows, total, page, limit, pages: Math.max(1, Math.ceil(total / limit)), summary });
    } catch (err) {
        console.error('Error fetching returns:', err);
        res.status(500).json({ message: 'Server error' });
    }
});

const saleFailure = (res, err, what) => {
    if (err instanceof sales.SaleError) return res.status(err.status).json({ message: err.message });
    console.error(`${what} error:`, err);
    res.status(500).json({ message: `Error processing ${what}` });
};

app.post('/api/transactions', authenticateToken, async (req, res) => {
    if (!req.body) return res.status(400).json({ message: 'Invalid request: No body provided' });
    const key = String(req.headers['x-idempotency-key'] || req.body.idempotencyKey || '').slice(0, 100) || null;
    const replay = async () => key && (await pool.query(
        'SELECT id, receipt_number FROM transactions WHERE idempotency_key = $1', [key])).rows[0];
    const sendReplay = row => res.json({ success: true, isReplay: true, transactionId: row.id, receiptNumber: row.receipt_number });

    try {
        const existing = await replay();
        if (existing) return sendReplay(existing);

        const result = await inTransaction(client => req.body.isReturn
            ? sales.createReturn(client, req.user, req.body, key)
            : sales.createSale(client, req.user, req.body, key));

        await logActivity(req, result.isReturn ? 'RETURN_SALE' : 'POS_SALE', {
            total: result.total, receiptNumber: result.receiptNumber, itemCount: result.itemCount
        });
        res.json({ success: true, ...result });
    } catch (err) {
        // Two identical requests at once: the database lets only one in
        if (err.code === '23505' && key) {
            const winner = await replay();
            if (winner) return sendReplay(winner);
        }
        saleFailure(res, err, 'transaction');
    }
});
};
