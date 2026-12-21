/** Routes: purchasing. */
module.exports = (app, { authenticateToken, logActivity, pool, warehouse }) => {
// --- SUPPLIER MANAGEMENT ---
app.get('/api/suppliers', authenticateToken, async (req, res) => {
    try {
        let query = `SELECT s.*, b.name as branch_name, b.location as branch_location 
            FROM suppliers s
            LEFT JOIN branches b ON s.branch_id = b.id
            WHERE s.tenant_id = $1 AND s.deleted_at IS NULL`;
        let params = [req.user.tenant_id];

        if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.store_id) {
            query += ' AND s.branch_id = $2';
            params.push(req.user.store_id);
        }
        query += ' ORDER BY s.name';

        const result = await pool.query(query, params);
        await logActivity(req, 'VIEW_SUPPLIER_LIST');
        res.json(result.rows);
    } catch (err) { res.status(500).json({ message: 'Server error' }); }
});

app.post('/api/suppliers', authenticateToken, async (req, res) => {
    const { name, contact, phone, email, address } = req.body;
    const branchId = req.user.store_id;
    try {
        // Restore if soft-deleted supplier with same name exists in this branch
        const deletedRes = await pool.query(
            'SELECT id FROM suppliers WHERE name = $1 AND branch_id = $2 AND tenant_id = $3 AND deleted_at IS NOT NULL LIMIT 1',
            [name, branchId, req.user.tenant_id]
        );
        if (deletedRes.rows.length > 0) {
            await pool.query(
                'UPDATE suppliers SET contact_person=$1, phone=$2, email=$3, address=$4, deleted_at=NULL WHERE id=$5 AND tenant_id=$6',
                [contact, phone, email, address, deletedRes.rows[0].id, req.user.tenant_id]
            );
            await logActivity(req, 'RESTORE_SUPPLIER', { name, branchId });
            return res.json({ success: true, restored: true });
        }
        await pool.query(
            'INSERT INTO suppliers (name, contact_person, phone, email, address, branch_id, tenant_id) VALUES ($1, $2, $3, $4, $5, $6, $7)',
            [name, contact, phone, email, address, branchId, req.user.tenant_id]
        );
        await logActivity(req, 'CREATE_SUPPLIER', { name, branchId });
        res.json({ success: true });
    } catch (err) { res.status(500).json({ message: 'Error adding supplier' }); }
});

app.put('/api/suppliers/:id', authenticateToken, async (req, res) => {
    const { name, contact, phone, email, address } = req.body;
    try {
        let query = 'UPDATE suppliers SET name = $1, contact_person = $2, phone = $3, email = $4, address = $5 WHERE id = $6 AND tenant_id = $7';
        let params = [name, contact, phone, email, address, req.params.id, req.user.tenant_id];

        if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.store_id) {
            query += ' AND branch_id = $8';
            params.push(req.user.store_id);
        }

        const result = await pool.query(query, params);
        if (result.rowCount === 0) return res.status(404).json({ message: 'Supplier not found or access denied' });

        await logActivity(req, 'UPDATE_SUPPLIER', { id: req.params.id, name });
        res.json({ success: true });
    } catch (err) { res.status(500).json({ message: 'Error updating supplier' }); }
});

app.delete('/api/suppliers/:id', authenticateToken, async (req, res) => {
    try {
        // Soft delete: supplier hidden but retained for compliance
        let query = 'UPDATE suppliers SET deleted_at = NOW() WHERE id = $1 AND tenant_id = $2 AND deleted_at IS NULL';
        let params = [req.params.id, req.user.tenant_id];

        if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.store_id) {
            query += ' AND branch_id = $3';
            params.push(req.user.store_id);
        }

        const result = await pool.query(query, params);
        if (result.rowCount === 0) return res.status(404).json({ message: 'Supplier not found or access denied' });

        await logActivity(req, 'SOFT_DELETE_SUPPLIER', { id: req.params.id });
        res.json({ success: true });
    } catch (err) { 
        console.error(err);
        res.status(500).json({ message: 'Error deleting supplier' }); 
    }
});

// --- PROCUREMENT (Purchase Orders) ---
app.get('/api/purchase-orders', authenticateToken, async (req, res) => {
    try {
        const where = [];
        const params = [];
        if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.store_id) {
            params.push(req.user.store_id);
            where.push(`po.branch_id = $${params.length}`);
        }
        // status: Pending, Received (anything not pending) or all
        const status = String(req.query.status || 'all');
        if (status === 'Pending') where.push(`po.status = 'Pending'`);
        else if (status === 'Received') where.push(`po.status IS DISTINCT FROM 'Pending'`);
        const q = String(req.query.search || '').trim().slice(0, 80).replace(/[%_\\]/g, c => '\\' + c);
        if (q) {
            params.push(`%${q}%`);
            where.push(`(po.id::text ILIKE $${params.length} OR s.name ILIKE $${params.length})`);
        }
        const W = where.length ? 'WHERE ' + where.join(' AND ') : '';
        const FROM = `FROM purchase_orders po
            LEFT JOIN suppliers s ON po.supplier_id = s.id
            LEFT JOIN branches b ON po.branch_id = b.id`;
        const SELECT = `SELECT po.*, s.name as supplier_name, b.name as branch_name`;

        // Without limit: the whole list, as before
        if (req.query.limit === undefined) {
            const result = await pool.query(`${SELECT} ${FROM} ${W} ORDER BY po.created_at DESC`, params);
            return res.json(result.rows);
        }
        const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 10, 1), 100);
        const page = Math.max(parseInt(req.query.page, 10) || 1, 1);
        const total = (await pool.query(`SELECT COUNT(*)::int AS n ${FROM} ${W}`, params)).rows[0].n;
        const rows = (await pool.query(
            `${SELECT} ${FROM} ${W} ORDER BY po.created_at DESC LIMIT ${limit} OFFSET ${(page - 1) * limit}`, params)).rows;
        res.json({ rows, total, page, limit, pages: Math.max(1, Math.ceil(total / limit)) });
    } catch (err) { res.status(500).json({ message: 'Server error' }); }
});


app.get('/api/purchase-orders/:id', authenticateToken, async (req, res) => {
    const { id } = req.params;
    try {
        const poRes = await pool.query(`
            SELECT po.*, s.name as supplier_name, b.name as branch_name
            FROM purchase_orders po 
            LEFT JOIN suppliers s ON po.supplier_id = s.id 
            LEFT JOIN branches b ON po.branch_id = b.id
            WHERE po.id = $1
        `, [id]);

        if (poRes.rows.length === 0) return res.status(404).json({ message: 'PO not found' });

        const itemsRes = await pool.query(`
            SELECT poi.*, p.name 
            FROM purchase_order_items poi
            LEFT JOIN products p ON poi.product_barcode = p.barcode
            WHERE poi.po_id = $1
        `, [id]);

        const po = poRes.rows[0];
        po.items = itemsRes.rows;

        res.json(po);
    } catch (err) { res.status(500).json({ message: 'Server error' }); }
});

app.post('/api/purchase-orders', authenticateToken, async (req, res) => {
    const { supplierId, items, total } = req.body;
    let branchId = req.user.store_id;

    // Ensure branchId is set (fallback to location lookup or default)
    if (!branchId) {
        if (req.user.store_location) {
            try {
                const bRes = await pool.query('SELECT id FROM branches WHERE name = $1 OR location = $1', [req.user.store_location]);
                if (bRes.rows.length > 0) branchId = bRes.rows[0].id;
            } catch (e) { console.error('Branch lookup error in PO creation:', e); }
        }
        if (!branchId) branchId = 1; // Default to Main Warehouse
    }

    const client = await pool.connect();
    try {
        await client.query('BEGIN');
        const poRes = await client.query(
            'INSERT INTO purchase_orders (supplier_id, total_amount, status, branch_id) VALUES ($1, $2, $3, $4) RETURNING id',
            [supplierId, total, 'Pending', branchId]
        );
        const poId = poRes.rows[0].id;

        for (const item of items) {
            await client.query(
                'INSERT INTO purchase_order_items (po_id, product_barcode, quantity, unit_cost) VALUES ($1, $2, $3, $4)',
                [poId, item.barcode, item.qty, item.cost]
            );
        }
        await client.query('COMMIT');
        await logActivity(req, 'CREATE_PO', { supplierId, total, itemCount: items.length });
        res.json({ success: true });
    } catch (err) {
        await client.query('ROLLBACK');
        res.status(500).json({ message: 'Error creating PO' });
    } finally { client.release(); }
});

app.post('/api/purchase-orders/:id/receive', authenticateToken, async (req, res) => {
    const { id } = req.params;
    const { receivedItems } = req.body; // Array of { product_barcode, batch_number, expiry_date }
    const client = await pool.connect();
    try {
        await client.query('BEGIN');

        // Get PO details including supplier name for batch generation
        const poRes = await client.query(`
            SELECT po.*, s.name as supplier_name 
            FROM purchase_orders po
            LEFT JOIN suppliers s ON po.supplier_id = s.id
            WHERE po.id = $1
            FOR UPDATE OF po
        `, [id]);

        if (poRes.rows.length === 0) throw new Error('PO not found');
        const po = poRes.rows[0];
        if (po.status === 'Received') {
            await client.query('ROLLBACK');
            return res.status(409).json({ message: 'This order has already been received' });
        }

        // Get PO items
        const itemsRes = await client.query('SELECT * FROM purchase_order_items WHERE po_id = $1', [id]);

        const today = new Date();
        const dateStr = today.toISOString().slice(2, 10).replace(/-/g, ''); // YYMMDD
        const supplierCode = (po.supplier_name || 'SUP').substring(0, 3).toUpperCase().replace(/\s/g, '');

        // Update stock and create batches
        const branchId = req.user.store_id || 1;
        for (const item of itemsRes.rows) {
            // Fetch product details for conversion
            // One product: the main shop's (the warehouse stocks the main shop's products), never every copy of the barcode
            const mainShop = (await client.query('SELECT name FROM branches WHERE deleted_at IS NULL ORDER BY is_main DESC NULLS LAST, id LIMIT 1')).rows[0]?.name || '';
            const prodRes = await client.query(
                `SELECT id, name, conversion_rate FROM products WHERE barcode = $1 AND deleted_at IS NULL AND (shop IS NULL OR LOWER(shop) = LOWER($2))
                 ORDER BY (LOWER(COALESCE(shop, '')) = LOWER($2)) DESC, id LIMIT 1`, [item.product_barcode, mainShop]);
            const product = prodRes.rows[0] || { id: 0, name: 'ITEM', conversion_rate: 1 };

            // Determine quantity to receive (use user input if available, else PO quantity)
            let qtyToReceive = item.quantity;
            let finalBatchNum = null;
            let finalExpiry = null;

            if (receivedItems && Array.isArray(receivedItems)) {
                const provided = receivedItems.find(ri => ri.product_barcode === item.product_barcode);
                if (provided) {
                    if (provided.quantity_received) qtyToReceive = parseInt(provided.quantity_received);
                    if (provided.batch_number) finalBatchNum = provided.batch_number;
                    if (provided.expiry_date) finalExpiry = new Date(provided.expiry_date);
                }
            }

            // Use the Qty from Goods Receiving directly for Total Stock
            const totalUnits = qtyToReceive;

            // 1. Update Product Stock with Total Units (Update both total stock and stock_levels for User's Branch)
            const branchName = warehouse.WAREHOUSE;
            await client.query(`
                UPDATE products 
                SET stock = COALESCE(stock, 0) + $1,
                    stock_levels = jsonb_set(
                        COALESCE(stock_levels, '{}'::jsonb), 
                        ARRAY[$3::text], 
                        to_jsonb(COALESCE((stock_levels->>$3)::int, 0) + $1)
                    )
                WHERE id = $2
            `, [totalUnits, product.id, branchName]);

            // Auto-generate if missing
            const itemCode = product.name.substring(0, 3).toUpperCase().replace(/\s/g, '');
            if (!finalExpiry) {
                finalExpiry = new Date();
                finalExpiry.setFullYear(finalExpiry.getFullYear() + 1);
            }
            const expStr = finalExpiry.toISOString().slice(2, 10).replace(/-/g, '');
            if (!finalBatchNum) finalBatchNum = `${supplierCode}-${dateStr}-${itemCode}-${expStr}`;

            // Check for existing batch with same number but different expiry
            const existingBatchRes = await client.query(
                'SELECT expiry_date FROM product_batches WHERE product_barcode = $1 AND batch_number = $2 AND branch_id = $3',
                [item.product_barcode, finalBatchNum, branchId]
            );

            if (existingBatchRes.rows.length > 0) {
                const existingExpiry = new Date(existingBatchRes.rows[0].expiry_date);
                // Compare dates (ignoring time)
                if (existingExpiry.toISOString().slice(0, 10) !== finalExpiry.toISOString().slice(0, 10)) {
                    // Conflict: Same batch number, different expiry.
                    // Append expiry date to batch number to create a new batch record
                    finalBatchNum = `${finalBatchNum}-${expStr}`;
                }
            }

            await client.query(`
                INSERT INTO product_batches (product_barcode, batch_number, quantity, quantity_available, quantity_received, expiry_date, branch_id, status) 
                VALUES ($1, $2, $3, $3, $3, $4, $5, 'Active')
                ON CONFLICT (product_barcode, batch_number, branch_id) 
                DO UPDATE SET 
                    quantity = product_batches.quantity + $3,
                    quantity_available = product_batches.quantity_available + $3,
                    quantity_received = product_batches.quantity_received + $3
            `, [item.product_barcode, finalBatchNum, totalUnits, finalExpiry, branchId]);

            // Log to inventory_audit_log
            await client.query(`
                INSERT INTO inventory_audit_log (action_type, product_barcode, quantity_before, quantity_after, reference_id, reference_type, user_id, branch_id)
                SELECT 'Stock In', $1::varchar, stock - $2, stock, $3, 'Purchase Order', $4, $5 FROM products WHERE id = $6
            `, [item.product_barcode, totalUnits, id, req.user.id, branchId, product.id]);
        }

        // Update PO status
        await client.query("UPDATE purchase_orders SET status = 'Received' WHERE id = $1", [id]);

        await client.query('COMMIT');
        await logActivity(req, 'RECEIVE_GOODS', { poId: id, itemsReceived: itemsRes.rows.length });
        res.json({ success: true });
    } catch (err) {
        await client.query('ROLLBACK');
        console.error(err);
        res.status(500).json({ message: 'Error receiving goods' });
    } finally { client.release(); }
});
};
