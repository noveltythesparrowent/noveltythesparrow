/** Routes: inventory. */
const branchPrices = require('../branch-prices');

const { ownShopFor, productInShop, copyInShop } = require('../shop-products');
module.exports = (app, { PAGE_ROLES, authenticateToken, company, guardPageRoute, hideCosts, inTransaction, logActivity, pool, resolveBranchStockFromLevels, upload, xlsx }) => {
app.get('/warehouse', guardPageRoute(PAGE_ROLES.WAREHOUSE, 'warehouse.html'));

app.get('/inventory', guardPageRoute(PAGE_ROLES.MANAGERS, 'inventory.html'));

app.get('/categories', guardPageRoute(PAGE_ROLES.MANAGERS, 'categories.html'));

app.get('/negative-stock', guardPageRoute(PAGE_ROLES.MANAGERS, 'negative-stock.html'));

// Products Endpoints
app.get('/products', authenticateToken, async (req, res) => {
    try {
        const userBranch = req.user.store_location;
        const isRestricted = req.user.role !== 'admin' && req.user.role !== 'ceo';

        // Ensure all products have stock_levels initialized
        await pool.query(`
            UPDATE products 
            SET stock_levels = jsonb_build_object('Main Warehouse', COALESCE(stock, 0))
            WHERE stock_levels IS NULL OR stock_levels = '{}'::jsonb
        `);

        // Support Pagination & Search parameters
        const page = Math.max(1, parseInt(req.query.page) || 1);
        const limitParam = req.query.limit;
        const limit = limitParam === 'all' ? null : Math.max(1, parseInt(limitParam) || 20);
        const offset = limit ? (page - 1) * limit : 0;
        const search = req.query.search ? req.query.search.trim() : null;

        let queryParams = [req.user.tenant_id];
        let whereClause = `WHERE tenant_id = $1 AND deleted_at IS NULL`;

        if (search) {
            queryParams.push(`%${search}%`);
            whereClause += ` AND (name ILIKE $2 OR barcode ILIKE $2 OR category ILIKE $2)`;
        }
        // Products brought over from the old POS belong to one shop: shop staff see only theirs (and shared ones)
        if (isRestricted && userBranch) {
            queryParams.push(userBranch);
            whereClause += ` AND (shop IS NULL OR LOWER(shop) = LOWER($${queryParams.length}))`;
        }

        let limitClause = '';
        if (limit !== null) {
            queryParams.push(limit);
            limitClause = `LIMIT $${queryParams.length}`;
            queryParams.push(offset);
            limitClause += ` OFFSET $${queryParams.length}`;
        }

        // Get products and ensure total stock matches sum of location stocks
        const result = await pool.query(`
            SELECT 
                *,
                COUNT(*) OVER() AS total_count,
                COALESCE(
                    (SELECT SUM(CAST(value AS INTEGER)) 
                     FROM jsonb_each_text(COALESCE(stock_levels, '{}'))),
                    0
                ) as calculated_total
            FROM products 
            ${whereClause}
            ORDER BY name
            ${limitClause}
        `, queryParams);

        const totalItems = result.rows.length > 0 ? parseInt(result.rows[0].total_count) : 0;
        const totalPages = limit ? Math.ceil(totalItems / limit) : 1;

        // Process rows - recalculate stock from stock_levels to keep in sync
        const rows = result.rows.map(p => {
            if (isRestricted && userBranch) {
                // Branch View: Show only stock for this branch (dynamic — works for any branch name)
                const levels = p.stock_levels || {};
                const levelsObj = typeof levels === 'string' ? JSON.parse(levels) : levels;
                let bStock = 0;
                for (const key of Object.keys(levelsObj)) {
                    if (key.toLowerCase() === (userBranch || '').toLowerCase()) {
                        bStock += parseInt(levelsObj[key]) || 0;
                    }
                }
                p.stock = bStock;
            } else {
                // Admin/CEO View: Show total stock
                if (p.stock_levels && typeof p.stock_levels === 'object') {
                    p.stock = p.calculated_total;
                } else if (!p.stock_levels) {
                    p.stock_levels = { 'Main Warehouse': p.stock || 0 };
                }
            }
            delete p.calculated_total; // Remove the helper column
            return p;
        });

        // Pass Pagination Meta Data via Headers
        res.setHeader('X-Total-Count', totalItems);
        res.setHeader('X-Total-Pages', totalPages);
        res.setHeader('X-Current-Page', page);

        await logActivity(req, 'VIEW_INVENTORY_LIST');
        res.json(rows);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// API-prefixed routes for front-end compatibility
app.get('/api/products', authenticateToken, hideCosts, async (req, res) => {
    try {
        const userBranch = req.user.store_location;
        const isRestricted = req.user.role !== 'admin' && req.user.role !== 'ceo';

        // Ensure all products have stock_levels initialized
        await pool.query(`
            UPDATE products 
            SET stock_levels = jsonb_build_object('Main Warehouse', COALESCE(stock, 0))
            WHERE stock_levels IS NULL OR stock_levels = '{}'::jsonb
        `);

        // Support Pagination & Search parameters
        const page = Math.max(1, parseInt(req.query.page) || 1);
        const limitParam = req.query.limit;
        const limit = limitParam === 'all' ? null : Math.max(1, parseInt(limitParam) || 20);
        const offset = limit ? (page - 1) * limit : 0;
        const search = req.query.search ? req.query.search.trim() : null;

        let queryParams = [req.user.tenant_id || 1];
        let whereClause = `WHERE tenant_id = $1 AND deleted_at IS NULL`;

        if (search) {
            queryParams.push(`%${search}%`);
            whereClause += ` AND (name ILIKE $2 OR barcode ILIKE $2 OR category ILIKE $2)`;
        }
        // Products brought over from the old POS belong to one shop: shop staff see only theirs (and shared ones)
        if (isRestricted && userBranch) {
            queryParams.push(userBranch);
            whereClause += ` AND (shop IS NULL OR LOWER(shop) = LOWER($${queryParams.length}))`;
        }

        let limitClause = '';
        if (limit !== null) {
            queryParams.push(limit);
            limitClause = `LIMIT $${queryParams.length}`;
            queryParams.push(offset);
            limitClause += ` OFFSET $${queryParams.length}`;
        }

        const result = await pool.query(`
            SELECT 
                *,
                COUNT(*) OVER() AS total_count,
                COALESCE(
                    (SELECT SUM(CAST(value AS INTEGER)) 
                     FROM jsonb_each_text(COALESCE(stock_levels, '{}'))),
                    0
                ) as calculated_total
            FROM products 
            ${whereClause}
            ORDER BY name
            ${limitClause}
        `, queryParams);

        const totalItems = result.rows.length > 0 ? parseInt(result.rows[0].total_count) : 0;
        const totalPages = limit ? Math.ceil(totalItems / limit) : 1;

        const rows = result.rows.map(p => {
            if (isRestricted && userBranch) {
                const levels = p.stock_levels || {};
                const levelsObj = typeof levels === 'string' ? JSON.parse(levels) : levels;
                let bStock = 0;
                for (const key of Object.keys(levelsObj)) {
                    if (key.toLowerCase() === (userBranch || '').toLowerCase()) {
                        bStock += parseInt(levelsObj[key]) || 0;
                    }
                }
                p.stock = bStock;
                branchPrices.apply(p, [userBranch]);
            } else {
                if (p.stock_levels && typeof p.stock_levels === 'object') {
                    p.stock = p.calculated_total;
                } else if (!p.stock_levels) {
                    p.stock_levels = { 'Main Warehouse': p.stock || 0 };
                }
            }
            delete p.calculated_total;
            return p;
        });

        // Pass Pagination Meta Data via Headers
        res.setHeader('X-Total-Count', totalItems);
        res.setHeader('X-Total-Pages', totalPages);
        res.setHeader('X-Current-Page', page);

        await logActivity(req, 'VIEW_INVENTORY_LIST');
        res.json(rows);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// Get product by barcode (for returns)
app.get('/api/products/barcode/:barcode', authenticateToken, hideCosts, async (req, res) => {
    try {
        const { barcode } = req.params;

        const result = await pool.query(`
            SELECT p.*,
                COALESCE(
                    (SELECT stock_levels::jsonb ->> $2 
                     FROM products p2 
                     WHERE p2.id = p.id AND stock_levels::jsonb ? $2),
                    p.stock::text
                ) as stock_for_branch
            FROM products p
            WHERE p.barcode = $1 AND p.tenant_id = $3 AND p.deleted_at IS NULL
              AND ($4::boolean OR p.shop IS NULL OR LOWER(p.shop) = LOWER($2))
            ORDER BY (LOWER(COALESCE(p.shop, '')) = LOWER($2)) DESC, p.id
            LIMIT 1
        `, [barcode, req.user.store_location || 'Main Warehouse', req.user.tenant_id, !branchPrices.appliesTo(req.user)]);

        if (result.rows.length === 0) {
            return res.status(404).json({ message: 'Product not found' });
        }

        const found = result.rows[0];
        if (branchPrices.appliesTo(req.user)) branchPrices.apply(found, [req.user.store_location]);
        res.json(found);
    } catch (err) {
        console.error('Error fetching product by barcode:', err);
        res.status(500).json({ message: 'Server error' });
    }
});

// Full product endpoint with branch-specific stock_for_branch field
app.get('/api/products/full', authenticateToken, hideCosts, async (req, res) => {
    try {
        // Refresh user store info from DB to ensure accuracy
        const userRes = await pool.query('SELECT store_id, store_location FROM users WHERE id = $1', [req.user.id]);
        const dbUser = userRes.rows[0] || {};

        let userBranch = dbUser.store_location || req.user.store_location || 'Main Warehouse';
        // Admins and CEOs belong to the main shop
        if (req.user.role === 'admin' || req.user.role === 'ceo') {
            const mainShop = (await pool.query('SELECT name FROM branches WHERE deleted_at IS NULL ORDER BY is_main DESC NULLS LAST, id LIMIT 1')).rows[0];
            if (mainShop) userBranch = mainShop.name;
        }
        const isRestricted = req.user.role !== 'admin' && req.user.role !== 'ceo';

        // Core mapping: Always link external company portals directly to the primary/main warehouse
        if (req.user.role === 'business_client' || req.user.type === 'company') {
            // Resolve main branch name from DB so it matches actual stock_levels keys
            try {
                const mainBranchRes = await pool.query(
                    `SELECT name, location FROM branches WHERE is_main = TRUE AND deleted_at IS NULL LIMIT 1`
                );
                if (mainBranchRes.rows.length > 0) {
                    userBranch = mainBranchRes.rows[0].name || mainBranchRes.rows[0].location;
                } else {
                    // Fallback: use branch id=1
                    const fallbackRes = await pool.query('SELECT name, location FROM branches WHERE id = 1 LIMIT 1');
                    userBranch = fallbackRes.rows[0]?.name || process.env.MAIN_BRANCH_LOCATION || 'Main Branch';
                }
            } catch (branchErr) {
                userBranch = process.env.MAIN_BRANCH_LOCATION || 'Main Branch';
            }
        }


        // Ensure all products have stock_levels initialized
        await pool.query(`
            UPDATE products 
            SET stock_levels = jsonb_build_object('Main Warehouse', COALESCE(stock, 0))
            WHERE stock_levels IS NULL OR stock_levels = '{}'::jsonb
        `);

        // Support Pagination & Search parameters
        const page = Math.max(1, parseInt(req.query.page) || 1);
        const limitParam = req.query.limit;
        const lowStockOnly = req.query.lowStock === 'true';
        const outOfStockOnly = req.query.outOfStock === 'true';
        
        // When filtering for stock, we MUST fetch ALL products first (no DB-level pagination)
        // because low-stock items may be on any page and we can only filter after computing branch stock
        const limit = (lowStockOnly || outOfStockOnly || limitParam === 'all') ? null : Math.max(1, parseInt(limitParam) || 20);
        const requestedLimit = limitParam === 'all' ? null : Math.max(1, parseInt(limitParam) || 20);
        const offset = limit ? (page - 1) * limit : 0;
        const search = req.query.search ? req.query.search.trim() : null;

        let queryParams = [req.user.tenant_id || 1];
        let whereClause = `WHERE tenant_id = $1 AND deleted_at IS NULL`;

        if (search) {
            queryParams.push(`%${search}%`);
            whereClause += ` AND (name ILIKE $2 OR barcode ILIKE $2 OR category ILIKE $2)`;
        }
        // Products brought over from the old POS belong to one shop: shop staff, the company portal and every
        // till (forTill=1, admins' too: they sell from the main shop) see only that shop's products and shared ones
        if ((isRestricted || req.query.forTill === '1') && userBranch) {
            queryParams.push(userBranch);
            whereClause += ` AND (shop IS NULL OR LOWER(shop) = LOWER($${queryParams.length}))`;
        } else if (req.query.shop && !isRestricted) {
            // Admin inventory: one shop's products (and the shared ones)
            queryParams.push(String(req.query.shop));
            whereClause += ` AND (shop IS NULL OR LOWER(shop) = LOWER($${queryParams.length}))`;
        }
        // changedSince: only products changed after that moment, deleted ones included (with deleted_at), so a
        // till can keep its list current without downloading every product again
        const changedSince = req.query.changedSince && !Number.isNaN(Date.parse(req.query.changedSince)) ? new Date(req.query.changedSince) : null;
        if (changedSince) {
            whereClause = whereClause.replace(' AND deleted_at IS NULL', '');
            queryParams.push(changedSince.toISOString());
            whereClause += ` AND updated_at > $${queryParams.length}`;
        }
        // The moment this list is true as of (the database's clock), for the next changedSince
        res.setHeader('X-Server-Time', (await pool.query('SELECT NOW() AS t')).rows[0].t.toISOString());

        let limitClause = '';
        if (limit !== null) {
            queryParams.push(limit);
            limitClause = `LIMIT $${queryParams.length}`;
            queryParams.push(offset);
            limitClause += ` OFFSET $${queryParams.length}`;
        }

        // Execute Fetch — no LIMIT when lowStock=true so we get all products to filter
        const result = await pool.query(`
            SELECT 
                *,
                COUNT(*) OVER() AS total_count,
                COALESCE(
                    (SELECT SUM(CAST(value AS INTEGER)) 
                     FROM jsonb_each_text(COALESCE(stock_levels, '{}'))),
                    0
                ) as calculated_total,
                (SELECT COUNT(*) FROM product_batches pb WHERE pb.product_barcode = products.barcode AND pb.status = 'Active') as batch_count,
                (SELECT MIN(expiry_date) FROM product_batches pb WHERE pb.product_barcode = products.barcode AND pb.status = 'Active') as next_expiry
            FROM products 
            ${whereClause}
            ORDER BY name
            ${limitClause}
        `, queryParams);

        // Extract total_count from window function
        const totalItems = result.rows.length > 0 ? parseInt(result.rows[0].total_count) : 0;

        // Map branch name for stock lookup (match how stock_levels keys are stored)
        // Query BOTH name and location from branches — keys may be stored under either field
        const branchRes = await pool.query(
            'SELECT id, name, location FROM branches WHERE name = $1 OR location = $1',
            [userBranch]
        );
        const branchRow = branchRes.rows[0];
        const branchStockKey = branchRow?.name || userBranch;

        // Build candidate list for branch stock resolution (exact, case-insensitive, and fuzzy)
        const branchCandidates = [userBranch, branchStockKey, branchRow?.location].filter(Boolean);

        const rows = result.rows.map(p => {
            const branchStock = resolveBranchStockFromLevels(p.stock_levels, branchCandidates);

            // Add stock_for_branch field for frontend
            p.stock_for_branch = branchStock;

            if ((isRestricted && userBranch) || req.user.role === 'business_client') {
                // Branch View or Company Portal: Show only stock for this branch
                p.stock = branchStock;
                // Shop staff see their shop's own price; the company portal keeps its own pricing
                if (isRestricted && !PAGE_ROLES.COMPANY.includes(req.user.role)) branchPrices.apply(p, branchCandidates);
            } else {
                // Admin/CEO View: Show total stock
                if (p.stock_levels && typeof p.stock_levels === 'object') {
                    p.stock = p.calculated_total;
                }
            }
            delete p.calculated_total;
            return p;
        });

        // Apply lowStock filter AFTER branch stock is resolved for ALL products
        // Then re-apply pagination to the filtered set
        let finalRows = rows;
        let finalTotal = totalItems;

        if (lowStockOnly || outOfStockOnly) {
            // Use p.stock — already correctly set:
            //   - branch stock for restricted/business_client users
            //   - total stock for admin/CEO
            // This ensures the filter matches exactly what is displayed in the table.
            const filteredSet = rows.filter(p => {
                const s = Number(p.stock ?? 0);
                const reorder = (p.reorder_level !== null && p.reorder_level !== undefined)
                    ? Number(p.reorder_level)
                    : 10;

                if (outOfStockOnly && lowStockOnly) {
                    return s <= reorder;              // Both checked: all at or below reorder
                } else if (outOfStockOnly) {
                    return s <= 0;                    // Strictly zero or negative
                } else if (lowStockOnly) {
                    return s > 0 && s <= reorder;    // Positive but at or below reorder level
                }
                return true;
            });
            finalTotal = filteredSet.length;
            // Re-paginate the filtered results
            const startIdx = (page - 1) * (requestedLimit || finalTotal);
            finalRows = requestedLimit ? filteredSet.slice(startIdx, startIdx + requestedLimit) : filteredSet;
        }


        // Set header with branch key for frontend reference
        res.setHeader('X-Branch-Stock-Key', branchStockKey);
        
        // Pass Pagination Meta Data via Headers (filtered counts when lowStock=true)
        res.setHeader('X-Total-Count', finalTotal);
        res.setHeader('X-Total-Pages', requestedLimit ? Math.ceil(finalTotal / requestedLimit) : 1);
        res.setHeader('X-Current-Page', page);

        await logActivity(req, 'VIEW_INVENTORY_LIST');
        res.json(PAGE_ROLES.COMPANY.includes(req.user.role) ? await company.catalogueFor(pool, req.user, finalRows) : finalRows);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

app.post('/api/products', authenticateToken, async (req, res) => {
    const { barcode, name, category, price, stock, cost_price, selling_unit, packaging_unit, conversion_rate, reorder_level, track_batch, track_expiry, batch_number, expiry_date } = req.body;
    try {
        // Refresh store info from DB to ensure accuracy
        const userRes = await pool.query('SELECT store_id, store_location FROM users WHERE id = $1', [req.user.id]);
        const dbUser = userRes.rows[0];

        const userBranch = dbUser?.store_location || req.user.store_location || 'Main Warehouse';
        const branchId = dbUser?.store_id || req.user.store_id || 1;

        const stockValue = parseInt(stock) || 0;
        const stockLevels = JSON.stringify({ [userBranch]: stockValue });

        const ownShop = ownShopFor(req.user, userBranch);
        // Check if a soft-deleted product with the same barcode+name already exists (in this shop)
        const deletedRes = await pool.query(
            `SELECT id FROM products WHERE barcode = $1 AND name = $2 AND tenant_id = $3 AND deleted_at IS NOT NULL
               AND COALESCE(shop, '') = COALESCE($4, '') LIMIT 1`,
            [barcode, name, req.user.tenant_id, ownShop]
        );

        if (deletedRes.rows.length > 0) {
            // RESTORE: clear deleted_at and update all fields with the new values
            const existingId = deletedRes.rows[0].id;
            await pool.query(
                `UPDATE products SET
                    name = $1, category = $2, price = $3, stock = $4, stock_levels = $5,
                    cost_price = $6, selling_unit = $7, packaging_unit = $8,
                    conversion_rate = $9, reorder_level = $10,
                    track_batch = $11, track_expiry = $12,
                    deleted_at = NULL
                 WHERE id = $13 AND tenant_id = $14`,
                [name, category, price, stockValue, stockLevels,
                 cost_price || 0, selling_unit || 'Unit', packaging_unit || 'Box',
                 conversion_rate || 1, reorder_level || 10,
                 track_batch, track_expiry, existingId, req.user.tenant_id]
            );
            await logActivity(req, 'RESTORE_PRODUCT', { barcode, name, stock });
            return res.json({ success: true, restored: true });
        }

        // Fresh INSERT — no deleted record found for this barcode
        await pool.query(
            `INSERT INTO products (barcode, name, category, price, stock, stock_levels, cost_price, selling_unit, packaging_unit, conversion_rate, reorder_level, track_batch, track_expiry, tenant_id, shop) 
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)`,
            [barcode, name, category, price, stockValue, stockLevels, cost_price || 0, selling_unit || 'Unit', packaging_unit || 'Box', conversion_rate || 1, reorder_level || 10, track_batch, track_expiry, req.user.tenant_id, ownShop]
        );

        // Insert Batch if provided and stock > 0
        if (stockValue > 0 && (batch_number || expiry_date)) {
            const finalBatchNum = batch_number || `BATCH-${Date.now()}`;
            await pool.query(
                `INSERT INTO product_batches (product_barcode, batch_number, expiry_date, quantity, quantity_available, quantity_received, branch_id, status)
                 VALUES ($1, $2, $3, $4, $4, $4, $5, 'Active')
                 ON CONFLICT (product_barcode, batch_number, branch_id) 
                 DO UPDATE SET 
                     expiry_date = EXCLUDED.expiry_date,
                     quantity = EXCLUDED.quantity,
                     quantity_available = EXCLUDED.quantity_available,
                     quantity_received = EXCLUDED.quantity_received`,
                [barcode, finalBatchNum, expiry_date || null, stockValue, branchId]
            );
        }

        await logActivity(req, 'CREATE_PRODUCT', { barcode, name, stock });
        res.json({ success: true });
    } catch (err) {
        if (err.code === '23505' && err.constraint === 'products_barcode_active_idx') {
            return res.status(409).json({ message: `A product named "${name}" with barcode "${barcode}" already exists. Use a different barcode/name combination or edit the existing product.` });
        }
        console.error(err);
        res.status(500).json({ message: 'Error adding product' });
    }
});

// --- FLEXIBLE DATE PARSER HELPER ---
// Intelligently parses dates in format DD/MM/YYYY, MM/DD/YYYY, YYYY-MM-DD, etc.
// Handles any separator (/, -, .) and determines month/day based on numeric values
function parseFlexibleDate(dateInput) {
    if (!dateInput) return null;

    // If it's a number, it's likely an Excel date serial
    if (typeof dateInput === 'number') {
        const excelEpoch = new Date(1900, 0, 1);
        const date = new Date(excelEpoch.getTime() + (dateInput - 2) * 24 * 60 * 60 * 1000);
        if (!isNaN(date.getTime())) {
            return date.toISOString().split('T')[0];
        }
    }

    // If it's a string
    if (typeof dateInput === 'string') {
        dateInput = dateInput.trim();

        // Try common separators: /, -, .
        let parts = [];

        if (dateInput.includes('/')) {
            parts = dateInput.split('/').map(p => parseInt(p));
        } else if (dateInput.includes('-')) {
            parts = dateInput.split('-').map(p => parseInt(p));
        } else if (dateInput.includes('.')) {
            parts = dateInput.split('.').map(p => parseInt(p));
        }

        if (parts.length === 3 && parts.every(p => !isNaN(p))) {
            let day, month, year;
            const p0 = parts[0];
            const p1 = parts[1];
            const p2 = parts[2];

            // Smart detection based on numeric values
            // If any part > 31, it's definitely the year
            // If any part > 12, it must be the day

            if (p0 > 31) {
                // YYYY/MM/DD or YYYY/DD/MM - p0 is year
                year = p0;
                if (p1 > 12) {
                    day = p1;
                    month = p2;
                } else if (p2 > 12) {
                    day = p2;
                    month = p1;
                } else {
                    // Both <= 12, assume MM/DD
                    month = p1;
                    day = p2;
                }
            } else if (p2 > 31) {
                // MM/DD/YYYY or DD/MM/YYYY - p2 is year
                year = p2;
                if (p0 > 12) {
                    day = p0;
                    month = p1;
                } else if (p1 > 12) {
                    month = p0;
                    day = p1;
                } else {
                    // Both <= 12, assume first part is day (DD/MM format is common)
                    day = p0;
                    month = p1;
                }
            } else {
                // None > 31, year might be in different position or 2-digit
                // Check if any looks like a year (> current realistic year or < current year)
                if (p0 > 31 || (p0 > 12 && p1 <= 12 && p2 <= 31)) {
                    year = p0;
                    if (p1 > 12) {
                        day = p1; month = p2;
                    } else if (p2 > 12) {
                        day = p2; month = p1;
                    } else {
                        month = p1; day = p2;
                    }
                } else if (p1 > 31 || (p1 > 12 && p0 <= 12 && p2 <= 31)) {
                    year = p1;
                    day = p0; month = p2;
                } else if (p2 > 31 || p2 > 0) {
                    // p2 is most likely year (most common format)
                    year = p2;
                    if (p0 > 12) {
                        day = p0; month = p1;
                    } else if (p1 > 12) {
                        month = p0; day = p1;
                    } else {
                        day = p0; month = p1;
                    }
                }
            }

            // Validate ranges
            if (!day || !month || !year) return null;
            if (day < 1 || day > 31 || month < 1 || month > 12) {
                return null;
            }

            // Handle 2-digit years
            if (year < 100) {
                year += year < 50 ? 2000 : 1900;
            }

            // Create date (Date constructor: year, month (0-indexed), day)
            const date = new Date(year, month - 1, day);
            if (!isNaN(date.getTime())) {
                return date.toISOString().split('T')[0];
            }
        }
    }

    return null;
}

// --- BULK UPLOAD ENDPOINT ---
app.post('/api/products/bulk', authenticateToken, upload.single('file'), async (req, res) => {
    if (!req.user) return res.status(401).json({ message: 'Not authenticated' });

    try {
        if (!req.file) return res.status(400).json({ message: 'No file uploaded' });

        // Parse Excel/CSV File
        const fileExt = req.file.originalname?.toLowerCase() || '';
        const isCSV = fileExt.endsWith('.csv');

        const workbook = xlsx.read(req.file.buffer, {
            type: 'buffer',
            raw: isCSV
        });

        const sheetName = workbook.SheetNames[0];
        const data = xlsx.utils.sheet_to_json(workbook.Sheets[sheetName], {
            defval: '',
            raw: false
        });



        const results = { success: 0, failed: 0, errors: [] };
        const userBranch = req.user.store_location || 'Main Warehouse';
        const branchId = req.user.store_id || 1;

        // Helper to extract clean numeric value (handles "GHS 10.00", "₵5", "1,000")
        const cleanNum = (val) => {
            if (typeof val === 'number') return val;
            if (!val || typeof val !== 'string') return 0;
            return parseFloat(val.replace(/[^0-9.-]/g, '')) || 0;
        };

        // storage for stock-take items (barcode + physical count)
        const stockTakeItems = [];
        for (const rawRow of data) {
            // Normalize keys: trim and lowercase to handle CSV header variations
            const row = {};
            Object.keys(rawRow).forEach(k => {
                row[k.trim().toLowerCase()] = rawRow[k];
            });

            let name, category, cost, price, markup, stock, sellingUnit, packagingUnit, conversionRate, reorderLevel;
            let batchNumber, expiryDate, barcode, physicalCount, stockLevels;

            try {
                // Map Excel Columns to Database Fields
                // Handle encoding issues by stripping special chars and normalizing
                const normalizeKey = (k) => k.toLowerCase().replace(/[^a-z0-9]/g, '');
                const rowKeys = Object.keys(row);

                const findColumn = (patterns) => {
                    for (const pattern of patterns) {
                        const normalizedPattern = normalizeKey(pattern);
                        const match = rowKeys.find(k => normalizeKey(k).includes(normalizedPattern));
                        if (match) {
                            return row[match];
                        }
                    }
                    return '';
                };

                name = findColumn(['product name', 'name']).toString().trim();
                if (!name) {
                    continue; // Skip empty rows
                }

                category = findColumn(['category', 'type']).toString().trim() || 'General';
                // ensure category exists in categories table
                if (category) {
                    await pool.query(
                        `INSERT INTO categories (name, branch_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
                        [category, branchId]
                    );
                }

                cost = cleanNum(findColumn(['cost', 'costprice']));
                price = cleanNum(findColumn(['price', 'sellingprice']));
                markup = cleanNum(findColumn(['markup', 'margin']));

                // Auto-calculate price if missing but Cost & Markup exist
                if (price === 0 && cost > 0 && markup > 0) {
                    price = cost * (1 + (markup / 100));
                }

                stock = parseInt(findColumn(['currentstock', 'stock', 'quantity']) || 0);
                sellingUnit = findColumn(['sellingunit', 'unit']) || 'Unit';
                packagingUnit = findColumn(['packagingunit', 'box', 'pack']) || 'Box';
                conversionRate = cleanNum(findColumn(['itemsperpackage', 'conversion', 'perpackage']) || 1);
                reorderLevel = parseInt(findColumn(['reorderlevel', 'reorder', 'threshold']) || 10);

                // Extract Batch Information
                batchNumber = findColumn(['batchnumber', 'batch', 'lot']).toString().trim();
                expiryDate = findColumn(['expirydate', 'expiry', 'expirationdate', 'expires']);

                // Parse expiry date using flexible parser (handles any format/separator)
                if (expiryDate) {
                    const parsedDate = parseFlexibleDate(expiryDate);
                    expiryDate = parsedDate || '';
                }

                // --- SMART PRODUCT MATCHING ---
                let existingProduct = null;
                const barcodeProvided = findColumn(['barcode', 'sku', 'productcode']).toString().trim();

                if (barcodeProvided) {
                    const barcodeRes = await pool.query(
                        `SELECT * FROM products WHERE barcode = $1 AND tenant_id = $2 AND deleted_at IS NULL AND (shop IS NULL OR LOWER(shop) = LOWER($3))
                         ORDER BY (LOWER(COALESCE(shop, '')) = LOWER($3)) DESC, id LIMIT 1`, [barcodeProvided, req.user.tenant_id, userBranch]);
                    if (barcodeRes.rows.length > 0) {
                        existingProduct = barcodeRes.rows[0];
                        barcode = barcodeProvided;
                    }
                }

                // If not found by barcode, try finding by Name + Category (Case-Insensitive)
                if (!existingProduct) {
                    const nameCatRes = await pool.query(
                        `SELECT * FROM products WHERE LOWER(name) = LOWER($1) AND LOWER(category) = LOWER($2) AND tenant_id = $3 AND deleted_at IS NULL
                           AND (shop IS NULL OR LOWER(shop) = LOWER($4)) ORDER BY (LOWER(COALESCE(shop, '')) = LOWER($4)) DESC, id LIMIT 1`,
                        [name, category, req.user.tenant_id, userBranch]
                    );
                    if (nameCatRes.rows.length > 0) {
                        existingProduct = nameCatRes.rows[0];
                        barcode = existingProduct.barcode; // Use existing barcode
                    }
                }

                // Final Barcode Resolution for new products
                if (!existingProduct && !barcodeProvided) {
                    const prefix = name.substring(0, 3).toUpperCase().replace(/[^A-Z]/g, 'X');
                    barcode = `${prefix}-${Date.now().toString().slice(-6)}-${Math.floor(Math.random() * 1000)}`;
                } else if (!existingProduct && barcodeProvided) {
                    barcode = barcodeProvided;
                }

                // Optional physical count for stock take
                physicalCount = parseInt(findColumn(['physicalcount', 'stocktake', 'count', 'physical']) || 0);
                if (!isNaN(physicalCount) && physicalCount > 0) {
                    stockTakeItems.push({ barcode, name, physicalCount });
                }

                // --- STOCK LEVEL UPDATES ---
                if (existingProduct) {
                    // 1. Calculate NEW TOTAL STOCK
                    const currentTotalStock = parseInt(existingProduct.stock || 0);
                    const newTotalStock = currentTotalStock + stock;

                    // 2. Update BRANCH-SPECIFIC STOCK in JSONB
                    let currentLevels = existingProduct.stock_levels;
                    if (typeof currentLevels === 'string') {
                        try { currentLevels = JSON.parse(currentLevels); } catch (e) { currentLevels = {}; }
                    } else if (!currentLevels) {
                        currentLevels = {};
                    }

                    const currentBranchStock = parseInt(currentLevels[userBranch] || 0);
                    currentLevels[userBranch] = currentBranchStock + stock;
                    const newStockLevels = JSON.stringify(currentLevels);

                    // 3. Update existing product
                    await pool.query(
                        `UPDATE products SET 
                            name = $1, category = $2, price = $3, cost_price = $4, 
                            stock = $5, stock_levels = $6, selling_unit = $7, 
                            packaging_unit = $8, conversion_rate = $9, reorder_level = $10,
                            track_batch = true, track_expiry = true
                         WHERE id = $11`,
                        [name, category, price, cost, newTotalStock, newStockLevels, sellingUnit, packagingUnit, conversionRate, reorderLevel, existingProduct.id]
                    );
                } else {
                    // NEW: Calculate initial stock levels
                    stockLevels = JSON.stringify({ [userBranch]: stock });

                    // Insert brand new product
                    await pool.query(
                        `INSERT INTO products (barcode, name, category, price, cost_price, stock, stock_levels, selling_unit, packaging_unit, conversion_rate, reorder_level, track_batch, track_expiry, tenant_id, shop)
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, true, true, $12, $13)`,
                        [barcode, name, category, price, cost, stock, stockLevels, sellingUnit, packagingUnit, conversionRate, reorderLevel, req.user.tenant_id, ownShopFor(req.user, userBranch)]
                    );
                }

                // If batch number is provided, create/update batch record
                if (batchNumber) {
                    await pool.query(
                        `INSERT INTO product_batches (product_barcode, batch_number, expiry_date, quantity, quantity_available, quantity_received, branch_id, status)
                         VALUES ($1, $2, $3, $4, $4, $4, $5, 'Active')
                         ON CONFLICT (product_barcode, batch_number, branch_id) DO NOTHING`,
                        [barcode, batchNumber, expiryDate || null, stock, branchId]
                    );
                }

                // record barcode for stock take entry after product exists
                if (stockTakeItems.length && stockTakeItems[stockTakeItems.length - 1].name === name && !stockTakeItems[stockTakeItems.length - 1].barcode) {
                    stockTakeItems[stockTakeItems.length - 1].barcode = barcode;
                }

                results.success++;
            } catch (e) {
                results.failed++;
                const productName = name || 'Unknown Product';
                console.error(`[BULK UPLOAD] ERROR processing ${productName}:`, e.message);
                console.error(`[BULK UPLOAD] Full error:`, e);
                results.errors.push(`Error adding ${productName}: ${e.message}`);
            }
        }

        // if physical counts were provided, create a stock take record
        if (stockTakeItems.length) {
            try {
                const stRes = await pool.query(
                    `INSERT INTO stock_takes (stock_take_date, branch_id, created_by, status)
                     VALUES (CURRENT_DATE, $1, $2, 'In Progress') RETURNING id`,
                    [branchId, req.user.id]
                );
                const stId = stRes.rows[0].id;

                for (const item of stockTakeItems) {
                    // the count to compare with is this shop's own figure, not the total across shops
                    const sysRes = await pool.query(
                        `SELECT COALESCE((stock_levels->>$2)::int, 0) AS branch_stock FROM products WHERE barcode = $1 AND deleted_at IS NULL
                           AND (shop IS NULL OR LOWER(shop) = LOWER($2)) ORDER BY (LOWER(COALESCE(shop, '')) = LOWER($2)) DESC, id LIMIT 1`,
                        [item.barcode, userBranch]
                    );
                    const systemCount = (sysRes.rows[0] && sysRes.rows[0].branch_stock) || 0;
                    const variance = item.physicalCount - systemCount;
                    await pool.query(
                        `INSERT INTO stock_take_items (stock_take_id, product_barcode, physical_count, system_count, variance, counted_by, counted_at)
                         VALUES ($1,$2,$3,$4,$5,$6,CURRENT_TIMESTAMP)`,
                        [stId, item.barcode, item.physicalCount, systemCount, variance, req.user.id]
                    );
                }
            } catch (stErr) {
                console.error('Error creating stock take from bulk upload', stErr);
            }
        }

        await logActivity(req, 'BULK_PRODUCT_UPLOAD', { count: results.success, failed: results.failed });
        res.json({ success: true, results });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error processing bulk upload' });
    }
});

app.put('/api/products/:id', authenticateToken, async (req, res) => {
    const { barcode: newBarcode, name, category, price, stock, cost_price, selling_unit, packaging_unit, conversion_rate, reorder_level, track_batch, track_expiry, stock_levels: incomingStockLevels } = req.body;
    const { id } = req.params;
    try {
        const userRes = await pool.query('SELECT store_id, store_location FROM users WHERE id = $1', [req.user.id]);
        const dbUser = userRes.rows[0];
        const userBranch = dbUser?.store_location || 'Main Warehouse';
        const branchId = dbUser?.store_id || 1;

        const stockValue = parseInt(stock) || 0;

        // Get existing stock levels and tracking settings using ID
        const checkRes = await pool.query(
            'SELECT stock_levels, track_batch, track_expiry, barcode, price, cost_price, branch_prices FROM products WHERE id = $1',
            [id]
        );

        if (checkRes.rows.length === 0) {
            return res.status(404).json({ message: 'Product not found' });
        }
        const current = checkRes.rows[0];
        const currentBarcode = current.barcode; // old barcode from DB
        const finalBarcode = newBarcode || currentBarcode; // use new if provided, else keep old

        // Use incoming stock_levels if provided, otherwise merge with existing
        let stockLevels = incomingStockLevels || current.stock_levels || {};

        if (typeof stockLevels === 'string') {
            try {
                stockLevels = JSON.parse(stockLevels);
            } catch (e) {
                stockLevels = {};
            }
        }

        // Fallback: update branch stock manually using the 'stock' field if stock_levels wasn't explicitly provided
        if (!incomingStockLevels) {
            const existingBranches = Object.keys(stockLevels).filter(k => !isNaN(parseInt(stockLevels[k])));
            const targetBranch = existingBranches.length > 0 ? existingBranches[0] : userBranch;
            stockLevels[targetBranch] = stockValue;
        }

        // Recalculate total stock from all branches
        const totalStock = Object.values(stockLevels).reduce((sum, val) => sum + (parseInt(val) || 0), 0);

        // Shop staff are shown their shop's own price; saving changes that shop's price only,
        // never the price every other shop sells at
        let newPrice = price, newCost = cost_price;
        const shopPrices = branchPrices.parse(current.branch_prices);
        const shopKey = branchPrices.appliesTo(req.user) ? branchPrices.keyFor(shopPrices, [userBranch]) : null;
        if (shopKey !== null) {
            const own = { ...shopPrices[shopKey] };
            if (branchPrices.isNumber(price)) own.price = Number(price);
            if (branchPrices.isNumber(cost_price)) own.cost_price = Number(cost_price);
            shopPrices[shopKey] = own;
            newPrice = current.price;
            newCost = current.cost_price;
        }

        const result = await pool.query(
            `UPDATE products SET 
                barcode = $1, name = $2, category = $3, price = $4, stock = $5, 
                cost_price = $6, selling_unit = $7, packaging_unit = $8, 
                conversion_rate = $9, reorder_level = $10, track_batch = $11, 
                track_expiry = $12, stock_levels = $13, branch_prices = $15
             WHERE id = $14 RETURNING *`,
            [finalBarcode, name, category, newPrice, totalStock, newCost, selling_unit, packaging_unit,
                conversion_rate, reorder_level, track_batch ?? current.track_batch, track_expiry ?? current.track_expiry,
                JSON.stringify(stockLevels), id, JSON.stringify(shopPrices)]
        );
        if (shopKey !== null) branchPrices.apply(result.rows[0], [shopKey]);

        // Cascade barcode change to batches if barcode actually changed
        if (newBarcode && newBarcode !== currentBarcode) {
            await pool.query('UPDATE product_batches SET product_barcode = $1 WHERE product_barcode = $2', [newBarcode, currentBarcode]);
        }

        res.json({ message: 'Product updated successfully', product: result.rows[0] });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error updating product' });
    }
});

app.delete('/products/:barcode', authenticateToken, async (req, res) => {
    try {
        const tenantId = req.user.tenant_id || 1;
        const userBranch = req.user.store_location;
        const isGlobalAdmin = req.user.role === 'admin' || req.user.role === 'ceo';

        const productRes = await pool.query('SELECT name, stock_levels, stock FROM products WHERE (barcode = $1 OR id::text = $1) AND tenant_id = $2', [req.params.barcode, tenantId]);
        if (productRes.rows.length === 0) {
            return res.status(404).json({ message: 'Product not found or unauthorized' });
        }
        
        const product = productRes.rows[0];
        const productName = product.name || 'Unknown';

        if (isGlobalAdmin) {
            // Soft delete: product hidden globally but retained for 10-year compliance
            await pool.query('UPDATE products SET deleted_at = NOW() WHERE (barcode = $1 OR id::text = $1) AND tenant_id = $2', [req.params.barcode, tenantId]);
            await logActivity(req, 'SOFT_DELETE_PRODUCT_GLOBAL', { identifier: req.params.barcode, name: productName });
        } else {
             // Branch Managers ONLY remove their isolated branch stock keys
             let levels = typeof product.stock_levels === 'string' ? JSON.parse(product.stock_levels || '{}') : (product.stock_levels || {});
             
             const branchRes = await pool.query('SELECT name, location FROM branches WHERE name = $1 OR location = $1', [userBranch]);
             const branchRow = branchRes.rows[0] || {};
             const branchKeySet = new Set([userBranch, branchRow.name, branchRow.location].filter(Boolean));
             
             let branchStockDeduction = 0;
             const newLevels = { ...levels };
             for (const key of branchKeySet) {
                 if (newLevels[key] !== undefined) {
                     branchStockDeduction += parseInt(newLevels[key]) || 0;
                     delete newLevels[key];
                 }
             }

             await pool.query(`
                 UPDATE products 
                 SET stock_levels = $1, stock = COALESCE(stock, 0) - $2
                 WHERE (barcode = $3 OR id::text = $3) AND tenant_id = $4
             `, [JSON.stringify(newLevels), branchStockDeduction, req.params.barcode, tenantId]);

             await logActivity(req, 'DELETE_PRODUCT_LOCAL_BRANCH', { identifier: req.params.barcode, branch: userBranch, deductedStock: branchStockDeduction });
        }
        res.json({ success: true });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error deleting product' });
    }
});

// new API prefix delete route for front-end compatibility
app.delete('/api/products/:barcode', authenticateToken, async (req, res) => {
    try {
        const tenantId = req.user.tenant_id || 1;
        const userBranch = req.user.store_location;

        const productRes = await pool.query(
            'SELECT name, stock_levels, stock FROM products WHERE (barcode = $1 OR id::text = $1) AND tenant_id = $2 AND deleted_at IS NULL',
            [req.params.barcode, tenantId]
        );
        if (productRes.rows.length === 0) {
            return res.status(404).json({ message: 'Product not found or already deleted' });
        }

        const product = productRes.rows[0];
        const productName = product.name || 'Unknown';

        // Zero out this branch's stock from stock_levels before soft-deleting
        if (userBranch) {
            let levels = typeof product.stock_levels === 'string'
                ? JSON.parse(product.stock_levels || '{}')
                : (product.stock_levels || {});

            const branchRes = await pool.query(
                'SELECT name, location FROM branches WHERE (name = $1 OR location = $1) AND deleted_at IS NULL',
                [userBranch]
            );
            const branchRow = branchRes.rows[0] || {};
            const branchKeySet = new Set([userBranch, branchRow.name, branchRow.location].filter(Boolean));

            let branchStockDeduction = 0;
            const newLevels = { ...levels };
            for (const key of branchKeySet) {
                if (newLevels[key] !== undefined) {
                    branchStockDeduction += parseInt(newLevels[key]) || 0;
                    delete newLevels[key];
                }
            }

            // Update stock_levels first to accurately record the deduction
            await pool.query(`
                UPDATE products
                SET stock_levels = $1, stock = GREATEST(0, COALESCE(stock, 0) - $2)
                WHERE (barcode = $3 OR id::text = $3) AND tenant_id = $4
            `, [JSON.stringify(newLevels), branchStockDeduction, req.params.barcode, tenantId]);
        }

        // Soft-delete globally so the product disappears from all views
        await pool.query(
            'UPDATE products SET deleted_at = NOW() WHERE (barcode = $1 OR id::text = $1) AND tenant_id = $2',
            [req.params.barcode, tenantId]
        );

        await logActivity(req, 'SOFT_DELETE_PRODUCT', {
            identifier: req.params.barcode,
            name: productName,
            branch: userBranch || 'Global',
            role: req.user.role
        });

        res.json({ success: true });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error deleting product' });
    }
});

// --- CATEGORIES MANAGEMENT ---
app.get('/api/categories', authenticateToken, async (req, res) => {
    try {
        let query = 'SELECT * FROM categories WHERE tenant_id = $1 AND deleted_at IS NULL';
        let params = [req.user.tenant_id];

        // Filter by branch for non-CEO/Admin users
        if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.store_id) {
            query += ' AND branch_id = $2';
            params.push(req.user.store_id);
        }
        query += ' ORDER BY name';

        const result = await pool.query(query, params);
        res.json(result.rows);
    } catch (err) { console.error(err); res.status(500).json({ message: 'Server error' }); }
});

app.post('/api/categories', authenticateToken, async (req, res) => {
    const { name, description } = req.body;
    const branchId = req.user.store_id;
    try {
        // Restore if soft-deleted category with same name exists in this branch
        const deletedRes = await pool.query(
            'SELECT id FROM categories WHERE name = $1 AND branch_id = $2 AND tenant_id = $3 AND deleted_at IS NOT NULL LIMIT 1',
            [name, branchId, req.user.tenant_id]
        );
        if (deletedRes.rows.length > 0) {
            await pool.query(
                'UPDATE categories SET description = $1, deleted_at = NULL WHERE id = $2 AND tenant_id = $3',
                [description, deletedRes.rows[0].id, req.user.tenant_id]
            );
            await logActivity(req, 'RESTORE_CATEGORY', { name, branchId });
            return res.json({ success: true, restored: true });
        }
        await pool.query('INSERT INTO categories (name, description, branch_id, tenant_id) VALUES ($1, $2, $3, $4)', [name, description, branchId, req.user.tenant_id]);
        await logActivity(req, 'CREATE_CATEGORY', { name, branchId });
        res.json({ success: true });
    } catch (err) {
        if (err.code === '23505') return res.status(409).json({ message: `Category "${name}" already exists.` });
        console.error(err); res.status(500).json({ message: 'Error creating category' });
    }
});

app.delete('/api/categories/:id', authenticateToken, async (req, res) => {
    try {
        // Soft delete: category hidden but retained
        let query = 'UPDATE categories SET deleted_at = NOW() WHERE id = $1 AND tenant_id = $2 AND deleted_at IS NULL';
        let params = [req.params.id, req.user.tenant_id];

        if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.store_id) {
            query += ' AND branch_id = $3';
            params.push(req.user.store_id);
        }

        const result = await pool.query(query, params);
        if (result.rowCount === 0) return res.status(404).json({ message: 'Category not found or access denied' });

        await logActivity(req, 'SOFT_DELETE_CATEGORY', { id: req.params.id });
        res.json({ success: true });
    } catch (err) { console.error(err); res.status(500).json({ message: 'Error deleting category' }); }
});

app.put('/api/products/:identifier', authenticateToken, async (req, res) => {
    const { identifier: paramIdentifier } = req.params;
    const { barcode: newBarcode, name, category, price, stock, cost_price, selling_unit, packaging_unit, conversion_rate, reorder_level, track_batch, track_expiry, batch_number, expiry_date, stock_levels: incomingStockLevels } = req.body;

    try {
        const userRes = await pool.query('SELECT store_id, store_location FROM users WHERE id = $1', [req.user.id]);
        const dbUser = userRes.rows[0];
        const userBranch = dbUser?.store_location || 'Main Warehouse';
        const branchId = dbUser?.store_id || 1;

        const stockValue = parseInt(stock) || 0;

        // Determine if identifier is an ID (numeric) or barcode
        const isId = /^\d+$/.test(paramIdentifier);

        // Get current product to manage stock_levels
        let currentRes;
        if (isId) {
            currentRes = await pool.query('SELECT id, barcode, stock_levels, track_batch, track_expiry FROM products WHERE id = $1 AND tenant_id = $2', [paramIdentifier, req.user.tenant_id]);
        } else {
            currentRes = await pool.query('SELECT id, barcode, stock_levels, track_batch, track_expiry FROM products WHERE barcode = $1 AND tenant_id = $2', [paramIdentifier, req.user.tenant_id]);
        }

        if (currentRes.rows.length === 0) return res.status(404).json({ message: 'Product not found' });

        const product = currentRes.rows[0];
        const productId = product.id;
        const productBarcode = product.barcode;

        let stockLevels = incomingStockLevels || product.stock_levels || {};
        if (typeof stockLevels === 'string') stockLevels = JSON.parse(stockLevels);

        // Fallback: update branch stock manually using the 'stock' field if stock_levels wasn't explicitly provided
        if (!incomingStockLevels) {
            const existingBranches = Object.keys(stockLevels).filter(k => !isNaN(parseInt(stockLevels[k])));
            const targetBranch = existingBranches.length > 0 ? existingBranches[0] : userBranch;
            stockLevels[targetBranch] = stockValue;
        }

        const totalStock = Object.values(stockLevels).reduce((sum, val) => sum + (parseInt(val) || 0), 0);

        const oldBarcode = product.barcode;
        const finalBarcode = newBarcode || oldBarcode;

        await pool.query(
            'UPDATE products SET barcode = $1, name = $2, category = $3, price = $4, stock = $5, stock_levels = $6, cost_price = $7, selling_unit = $8, packaging_unit = $9, conversion_rate = $10, reorder_level = $11, track_batch = $12, track_expiry = $13 WHERE id = $14 AND tenant_id = $15',
            [finalBarcode, name, category, price, totalStock, JSON.stringify(stockLevels), cost_price, selling_unit, packaging_unit, conversion_rate, reorder_level, track_batch ?? product.track_batch, track_expiry ?? product.track_expiry, productId, req.user.tenant_id]
        );

        // Cascade barcode change to batches if needed
        if (newBarcode && newBarcode !== oldBarcode) {
            await pool.query('UPDATE product_batches SET product_barcode = $1 WHERE product_barcode = $2', [newBarcode, oldBarcode]);
        }

        if (batch_number) {
            await pool.query(`
                INSERT INTO product_batches (product_barcode, batch_number, expiry_date, quantity, quantity_available, quantity_received, branch_id, status)
                VALUES ($1, $2, $3, $4, $4, $4, $5, 'Active')
                ON CONFLICT (product_barcode, batch_number, branch_id) 
                DO UPDATE SET expiry_date = EXCLUDED.expiry_date, quantity_available = EXCLUDED.quantity_available
            `, [productBarcode, batch_number, expiry_date || null, stockValue, branchId]);
        }

        await logActivity(req, 'UPDATE_PRODUCT', { id: productId, barcode: productBarcode, name });
        res.json({ success: true });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error updating product' });
    }
});

// --- DISTRIBUTION ---
app.get('/api/transfers', authenticateToken, async (req, res) => {
    try {
        const where = [];
        const params = [];
        // Filter transfers relevant to the user's branch (either sending or receiving)
        if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.store_location) {
            params.push(await getBranchNameFromLocation(req.user.store_location, pool));
            where.push(`(from_location = $${params.length} OR to_location = $${params.length})`);
        }
        const q = String(req.query.search || '').trim().slice(0, 80).replace(/[%_\\]/g, c => '\\' + c);
        if (q) {
            params.push(`%${q}%`);
            const n = params.length;
            where.push(`(from_location ILIKE $${n} OR to_location ILIKE $${n} OR status ILIKE $${n} OR id::text ILIKE $${n})`);
        }
        const W = where.length ? 'WHERE ' + where.join(' AND ') : '';

        // Without limit: the whole list, as before
        if (req.query.limit === undefined) {
            const result = await pool.query(`SELECT * FROM stock_transfers ${W} ORDER BY transfer_date DESC`, params);
            return res.json(result.rows);
        }
        const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 10, 1), 100);
        const page = Math.max(parseInt(req.query.page, 10) || 1, 1);
        const total = (await pool.query(`SELECT COUNT(*)::int AS n FROM stock_transfers ${W}`, params)).rows[0].n;
        const rows = (await pool.query(
            `SELECT * FROM stock_transfers ${W} ORDER BY transfer_date DESC LIMIT ${limit} OFFSET ${(page - 1) * limit}`, params)).rows;
        res.json({ rows, total, page, limit, pages: Math.max(1, Math.ceil(total / limit)) });
    } catch (err) { 
        console.error('GET /api/transfers Error:', err.message);
        res.status(500).json({ message: 'Server error: ' + err.message }); 
    }
});

// One transfer, for the view screen (same branch rule as the list)
app.get('/api/transfers/:id', authenticateToken, async (req, res) => {
    if (!/^\d+$/.test(req.params.id)) return res.status(404).json({ message: 'Transfer not found' });
    try {
        const params = [req.params.id];
        let q = 'SELECT * FROM stock_transfers WHERE id = $1';
        if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.store_location) {
            params.push(await getBranchNameFromLocation(req.user.store_location, pool));
            q += ` AND (from_location = $2 OR to_location = $2)`;
        }
        const r = await pool.query(q, params);
        if (!r.rows[0]) return res.status(404).json({ message: 'Transfer not found' });
        res.json(r.rows[0]);
    } catch (err) { res.status(500).json({ message: 'Server error' }); }
});

app.post('/api/transfers', authenticateToken, async (req, res) => {
    const { from, to, items } = req.body;
    const client = await pool.connect();
    if (!Array.isArray(req.body.items) || !req.body.items.length || req.body.items.some(i => !(Number.isInteger(Number(i.qty)) && Number(i.qty) > 0))) {
        return res.status(400).json({ message: 'Each quantity to transfer must be a whole number of at least 1' });
    }
    try {
        await client.query('BEGIN');


        // Get branch mapping to find correct stock_levels keys
        const branchesRes = await client.query('SELECT id, name, location FROM branches WHERE deleted_at IS NULL');
        const branches = branchesRes.rows;

        // Map the 'from' location to the correct branch name
        let mappedFrom = from;
        const fromMatch = branches.find(b => b.name === from || b.location === from);
        if (fromMatch) mappedFrom = fromMatch.name;

        // Map the 'to' location to the canonical branch name as well
        let mappedTo = to;
        const toMatch = branches.find(b => b.name === to || b.location === to);
        if (toMatch) mappedTo = toMatch.name;


        if (mappedFrom === mappedTo) {
            throw new Error(`Invalid Transfer: Both the 'From' (${from}) and 'To' (${to}) locations map to the exact same physical branch (${mappedFrom}). You cannot transfer stock into the same store.`);
        }

        // Deduct Stock FIRST (validate and update)
        for (const item of items) {
            // Get current product stock data using product_id instead of barcode
            const checkRes = await client.query(`
                SELECT stock, stock_levels, barcode, id, shop FROM products WHERE id = $1 AND tenant_id = $2 FOR UPDATE
            `, [item.product_id, req.user.tenant_id]);

            if (checkRes.rows.length === 0) {
                throw new Error(`Product ${item.barcode || item.product_id} not found`);
            }

            const product = checkRes.rows[0];
            if (product.shop && String(product.shop).toLowerCase() !== String(mappedFrom).toLowerCase()) {
                throw new Error(`${item.barcode || product.barcode} at ${product.shop} cannot be sent from ${mappedFrom}: pick ${mappedFrom}'s own product`);
            }
            // Determine location stock - check multiple possible keys
            let stockLevels = product.stock_levels || {};
            if (typeof stockLevels === 'string') {
                try {
                    stockLevels = JSON.parse(stockLevels);
                } catch (e) {
                    stockLevels = {};
                }
            }

            // FIX: Use a Set to ensure each possible key/alias is only processed ONCE to prevent doubling stock
            const possibleKeys = [...new Set([mappedFrom, from, fromMatch?.location, fromMatch?.name].filter(Boolean))];
            let consolidatedStock = 0;
            let primaryKey = mappedFrom;

            // Consolidate all alias keys into the primary key to prevent split stock
            for (const key of possibleKeys) {
                if (stockLevels[key] !== undefined && stockLevels[key] !== null) {
                    consolidatedStock += parseInt(stockLevels[key]) || 0;
                    if (key !== primaryKey) delete stockLevels[key];
                }
            }
            stockLevels[primaryKey] = consolidatedStock;

            if (consolidatedStock < item.qty) {
                throw new Error(`Insufficient stock at ${from} for product ${item.barcode}. Available: ${consolidatedStock}, Requested: ${item.qty}`);
            }

            // Deduct from Total Stock and Source Location to keep values in sync
            // The items are "In Transit" and thus temporarily removed from available inventory

            await client.query('UPDATE products SET stock = stock - $1 WHERE id = $2', [item.qty, product.id]);

            stockLevels[primaryKey] = consolidatedStock - item.qty;

            await client.query('UPDATE products SET stock_levels = $1 WHERE id = $2', [JSON.stringify(stockLevels), product.id]);

        }

        // Insert Transfer AFTER validating and deducting stock
        await client.query(
            'INSERT INTO stock_transfers (from_location, to_location, items, status, branch_id) VALUES ($1, $2, $3, $4, $5)',
            [mappedFrom, mappedTo, JSON.stringify(items), 'In Transit', req.user.store_id || 1]
        );

        await client.query('COMMIT');
        await logActivity(req, 'CREATE_TRANSFER', { from, to, itemCount: items.length });
        res.json({ success: true });
    } catch (err) {
        await client.query('ROLLBACK');
        console.error(`Transfer error:`, err.message);
        res.status(500).json({ message: err.message || 'Error creating transfer' });
    } finally {
        client.release();
    }
});

app.post('/api/transfers/:id/receive', authenticateToken, async (req, res) => {
    const { id } = req.params;
    const client = await pool.connect();
    try {
        await client.query('BEGIN');

        // Get Transfer
        const resTr = await client.query('SELECT * FROM stock_transfers WHERE id = $1', [id]);
        if (resTr.rows.length === 0) throw new Error('Transfer not found');
        const transfer = resTr.rows[0];

        if (transfer.status !== 'In Transit') throw new Error('Transfer already processed');

        // FIX: Authorization - Allow Admin/CEO or the specific destination branch
        const userBranchName = await getBranchNameFromLocation(req.user.store_location, pool);
        const userRole = (req.user.role || '').toLowerCase();

        const isAuthorized = userRole === 'admin' || userRole === 'ceo' ||
            (userBranchName.toLowerCase().trim() === (transfer.to_location || '').toLowerCase().trim());

        if (!isAuthorized) {
            await client.query('ROLLBACK');
            return res.status(403).json({
                message: `Unauthorized: Only the destination branch (${transfer.to_location}) can receive this transfer. Your current branch is: ${userBranchName}`
            });
        }

        const items = typeof transfer.items === 'string' ? JSON.parse(transfer.items) : transfer.items;

        // Add Stock to Destination Location and restore to Global Total Stock
        for (const sent of items) {
            // Stock lands on the receiving shop's own copy of the product (made if it has none yet)
            const item = { ...sent, product_id: await copyInShop(client, sent.product_id, transfer.to_location, req.user.tenant_id || 1) };
            // Get current stock before update
            const currentStockRes = await client.query('SELECT stock, stock_levels FROM products WHERE id = $1 AND tenant_id = $2 FOR UPDATE', [item.product_id, req.user.tenant_id]);
            const currentStock = currentStockRes.rows[0];

            let currentBranchStock = 0;
            if (currentStock.stock_levels) {
                let levels = currentStock.stock_levels;
                if (typeof levels === 'string') {
                    try {
                        levels = JSON.parse(levels);
                    } catch (e) {
                        levels = {};
                    }
                }
                currentBranchStock = parseInt(levels[transfer.to_location]) || 0;
            }


            // Restore to total stock now that items are available in a branch again
            await client.query('UPDATE products SET stock = stock + $1 WHERE id = $2', [item.qty, item.product_id]);

            // Update destination location stock - ensure we use the exact branch name from the transfer
            await client.query(`
                UPDATE products 
                SET stock_levels = jsonb_set(
                    COALESCE(stock_levels, '{}'::jsonb), 
                    ARRAY[$1::text], 
                    to_jsonb(COALESCE((stock_levels->>$1::text)::int, 0) + $2)
                )
                WHERE id = $3
            `, [transfer.to_location, item.qty, item.product_id]);

            // Get updated stock after update
            const updatedStockRes = await client.query('SELECT stock, stock_levels FROM products WHERE id = $1 AND tenant_id = $2', [item.product_id, req.user.tenant_id]);
            const updatedStock = updatedStockRes.rows[0];

            let updatedBranchStock = 0;
            if (updatedStock.stock_levels) {
                let levels = updatedStock.stock_levels;
                if (typeof levels === 'string') {
                    try {
                        levels = JSON.parse(levels);
                    } catch (e) {
                        levels = {};
                    }
                }
                updatedBranchStock = parseInt(levels[transfer.to_location]) || 0;
            }

        }

        await client.query("UPDATE stock_transfers SET status = 'Received' WHERE id = $1", [id]);

        await client.query('COMMIT');
        await logActivity(req, 'RECEIVE_TRANSFER', { transferId: id });
        res.json({ success: true });
    } catch (err) {
        await client.query('ROLLBACK');
        console.error(err);
        res.status(500).json({ message: 'Error receiving transfer' });
    } finally {
        client.release();
    }
});

// Stock Take Adjustment
app.post('/api/stock-take', authenticateToken, async (req, res) => {
    if (!req.user) return res.status(401).json({ message: 'Not authenticated' });

    const { adjustments } = req.body; // Array of { barcode, physicalQty }
    if (!Array.isArray(adjustments) || !adjustments.length || adjustments.some(a => !/^\d{1,7}$/.test(String(a.physicalQty)))) {
        return res.status(400).json({ message: 'Each counted quantity must be a whole number, zero or more' });
    }
    const userBranch = req.user.store_location || 'Main Warehouse';
    const client = await pool.connect();

    try {
        await client.query('BEGIN');
        for (const adj of adjustments) {
            // Get current stock info to calculate variance
            // One product only: the one counted (by id), or this shop's product with that barcode
            const { product } = await productInShop(client, { id: parseInt(adj.id) || null, barcode: adj.barcode, shop: userBranch, tenantId: req.user.tenant_id || 1, lock: true });
            if (!product) continue;
            const stockLevels = product.stock_levels || {};
            const currentBranchStock = parseInt(stockLevels[userBranch] || 0);
            const newBranchStock = parseInt(adj.physicalQty);
            const variance = newBranchStock - currentBranchStock;

            if (variance !== 0) {
                await client.query(`
                    UPDATE products 
                    SET stock = COALESCE(stock, 0) + $1,
                        stock_levels = jsonb_set(
                            COALESCE(stock_levels, '{}'::jsonb), 
                            ARRAY[$2::text], 
                            to_jsonb($3::int)
                        )
                    WHERE id = $4
                `, [variance, userBranch, newBranchStock, product.id]);

                // Log audit
                await client.query(`
                    INSERT INTO inventory_audit_log (action_type, product_barcode, quantity_before, quantity_after, reference_id, reference_type, user_id, branch_id, notes)
                    VALUES ('Stock Take', $1, $2, $3, NULL, 'Stock Take', $4, $5, 'Quick Update')
                `, [product.barcode, currentBranchStock, newBranchStock, req.user.id, req.user.store_id || 1]);
            }
        }
        await client.query('COMMIT');
        await logActivity(req, 'STOCK_TAKE_UPDATE', { adjustmentsCount: adjustments.length });
        res.json({ success: true });
    } catch (err) {
        await client.query('ROLLBACK');
        console.error(err);
        res.status(500).json({ message: 'Error processing stock take' });
    } finally { client.release(); }
});

// Negative Stock Analysis
// Negative stock list, kept 30 seconds per user group (it reads every product)
const negativeCache = new Map();
app.get('/api/inventory/negative-analysis', authenticateToken, async (req, res) => {
    try {
        const isAdmin = req.user.role === 'admin' || req.user.role === 'ceo';
        const isCompany = req.user.type === 'company';

        let userBranch = req.user.store_location || 'Main Warehouse';
        const cacheKey = `${req.user.tenant_id || 1}|${isAdmin}|${isCompany}|${userBranch}`;
        const hit = negativeCache.get(cacheKey);
        if (hit && Date.now() - hit.at < 30000) return res.json(hit.value);
        const branchRes = await pool.query('SELECT name FROM branches WHERE name = $1 OR location = $1', [userBranch]);
        const branchStockKey = branchRes.rows[0]?.name || userBranch;

        // Fetch all products to safely parse JSON levels in Node.js
        const result = await pool.query(`SELECT id, barcode, name, stock, stock_levels, reorder_level, category FROM products`);

        let items = [];

        result.rows.forEach(row => {
            const levels = typeof row.stock_levels === 'string' ? JSON.parse(row.stock_levels) : (row.stock_levels || {});
            let checkStock = 0;

            if (isCompany || !isAdmin) {
                const candidates = [userBranch, branchStockKey, branchRes.rows[0]?.location].filter(Boolean);
                checkStock = resolveBranchStockFromLevels(levels, candidates);
            } else {
                checkStock = parseInt(row.stock || 0); // Admins check global stock
            }

            if (checkStock < 0) {
                items.push({
                    id: row.id,
                    name: row.name,
                    barcode: row.barcode,
                    category: row.category,
                    stock: checkStock,
                    units_owed: Math.abs(checkStock),
                    debt_value: Math.abs(checkStock) * 10 // Estimated value
                });
            }
        });

        items.sort((a, b) => a.stock - b.stock); // Most negative first

        // Calculate summary
        const summary = {
            negative_items: items.length,
            total_units_owed: items.reduce((sum, item) => sum + item.units_owed, 0),
            total_debt_value: items.reduce((sum, item) => sum + item.debt_value, 0)
        };

        const value = { items, summary };
        negativeCache.set(cacheKey, { at: Date.now(), value });
        res.json(value);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// Helper function to get branch name from user location
async function getBranchNameFromLocation(userLocation, pool) {
    try {
        const branchesRes = await pool.query('SELECT id, name, location FROM branches WHERE deleted_at IS NULL');
        const branches = branchesRes.rows;

        // Check if user location matches any branch name or location
        const match = branches.find(b =>
            b.name === userLocation ||
            b.location === userLocation
        );

        return match ? match.name : userLocation;
    } catch (err) {
        console.error('Error getting branch mapping:', err);
        return userLocation;
    }
}

// Get batches for a specific product (for dropdowns)
app.get('/api/batches/product/:barcode', authenticateToken, hideCosts, async (req, res) => {
    const { barcode } = req.params;
    try {
        const result = await pool.query(`
            SELECT * FROM product_batches 
            WHERE product_barcode = $1 AND quantity_available > 0 
            ORDER BY expiry_date ASC
        `, [barcode]);
        res.json(result.rows);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error fetching product batches' });
    }
});

// Get all batches for a user// Get shelf/batch inventory for a specific branch
app.get('/api/shelf/inventory/:branch_id', authenticateToken, hideCosts, async (req, res) => {
    try {
        const { branch_id } = req.params;
        const where = ['(b.branch_id = $1 OR b.branch_id IS NULL OR b.branch_id = 1)'];
        const params = [branch_id];
        const q = String(req.query.search || '').trim().slice(0, 80).replace(/[%_\\]/g, c => '\\' + c);
        if (q) {
            params.push(`%${q}%`);
            where.push(`(p.name ILIKE $${params.length} OR b.batch_number ILIKE $${params.length})`);
        }
        // expired / soon (within 30 days) / good; no expiry counts as good
        const f = String(req.query.filter || 'all');
        if (f === 'expired') where.push('b.expiry_date < CURRENT_DATE');
        else if (f === 'soon') where.push('b.expiry_date >= CURRENT_DATE AND b.expiry_date < CURRENT_DATE + 30');
        else if (f === 'good') where.push('(b.expiry_date IS NULL OR b.expiry_date >= CURRENT_DATE + 30)');
        const FROM = `FROM product_batches b JOIN products p ON b.product_barcode = p.barcode WHERE ${where.join(' AND ')}`;

        // Without limit: the whole list, as before
        const paged = req.query.limit !== undefined;
        const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 25, 1), 100);
        const page = Math.max(parseInt(req.query.page, 10) || 1, 1);
        const total = paged ? (await pool.query(`SELECT COUNT(*)::int AS n ${FROM}`, params)).rows[0].n : null;
        const result = await pool.query(
            `SELECT b.*, p.name, p.selling_unit, p.stock_levels ${FROM} ORDER BY b.created_at DESC`
            + (paged ? ` LIMIT ${limit} OFFSET ${(page - 1) * limit}` : ''), params);

        // Get exact branch name for stock map
        const branchRes = await pool.query('SELECT name FROM branches WHERE id = $1', [branch_id]);
        const branchName = branchRes.rows[0]?.name;

        const rows = result.rows.map(row => {
            const levels = typeof row.stock_levels === 'string' ? JSON.parse(row.stock_levels) : (row.stock_levels || {});

            let bStock = 0;
            if (req.user && req.user.type === 'company') {
                // Dynamically resolve stock for this branch — no hardcoded names
                const matchKey = Object.keys(levels).find(k => k.toLowerCase() === (branchName || '').toLowerCase());
                bStock = parseInt(matchKey ? levels[matchKey] : 0);
            } else {
                const manualFallback = req.user && req.user.store_location ? req.user.store_location : 'Main Warehouse';
                bStock = parseInt(levels[branchName] || levels[manualFallback] || levels['Main Warehouse'] || 0);
            }

            row.branch_stock = bStock;
            delete row.stock_levels;
            return row;
        });

        if (!paged) return res.json(rows);
        res.json({ rows, total, page, limit, pages: Math.max(1, Math.ceil(total / limit)) });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error fetching shelf inventory' });
    }
});

app.get('/api/batches', authenticateToken, hideCosts, async (req, res) => {
    try {
        // Optional barcodes=a,b,c: only the batches of those products (at most 200 at a time)
        const params = [];
        let where = '';
        if (req.query.barcodes !== undefined) {
            params.push(String(req.query.barcodes).split(',').map(s => s.trim()).filter(Boolean).slice(0, 200));
            where = 'WHERE b.product_barcode = ANY($1::text[])';
        }
        const result = await pool.query(`
            SELECT b.*, p.name 
            FROM product_batches b 
            JOIN products p ON b.product_barcode = p.barcode 
            ${where}
            ORDER BY b.created_at DESC
        `, params);
        res.json(result.rows || []);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error fetching batches' });
    }
});

// Create or update a batch
app.post('/api/batches', authenticateToken, async (req, res) => {
    const { product_barcode, batch_number, expiry_date, quantity, quantity_available } = req.body;

    if (!product_barcode || !batch_number) {
        return res.status(400).json({ message: 'product_barcode and batch_number are required' });
    }

    try {
        // Check if batch already exists
        const existing = await pool.query(`
            SELECT id FROM product_batches 
            WHERE product_barcode = $1 AND batch_number = $2
        `, [product_barcode, batch_number]);

        if (existing.rows.length > 0) {
            // Update existing batch
            const result = await pool.query(`
                UPDATE product_batches 
                SET expiry_date = $1, quantity = $2, quantity_available = $3
                WHERE product_barcode = $4 AND batch_number = $5
                RETURNING *
            `, [expiry_date || null, quantity || 0, quantity_available || quantity || 0, product_barcode, batch_number]);
            res.json(result.rows[0]);
        } else {
            // Create new batch
            const result = await pool.query(`
                INSERT INTO product_batches (product_barcode, batch_number, expiry_date, quantity, quantity_available, status)
                VALUES ($1, $2, $3, $4, $5, 'Active')
                RETURNING *
            `, [product_barcode, batch_number, expiry_date || null, quantity || 0, quantity_available || quantity || 0]);
            res.json(result.rows[0]);
        }
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error saving batch', error: err.message });
    }
});

// 10. Create stock adjustment
app.post('/api/stock-adjustments', authenticateToken, async (req, res) => {
    const { product_barcode, product_id, adjustment_type, quantity_adjusted, reason, branch_id } = req.body;
    const change = Number(quantity_adjusted);
    if (!Number.isInteger(change) || !change) return res.status(400).json({ message: 'Enter a whole quantity' });

    try {
        const result = await inTransaction(async client => {
            const branch = (await client.query('SELECT name FROM branches WHERE id = $1', [branch_id])).rows[0];
            const branchName = branch ? branch.name : 'Main Warehouse';
            // One product only: never every product that shares the barcode
            const found = await productInShop(client, { id: parseInt(product_id) || null, barcode: product_barcode, shop: branchName, tenantId: req.user.tenant_id || 1, lock: true });
            if (!found.product) throw Object.assign(new Error(found.reason || 'Unknown product'), { status: found.reason ? 409 : 404 });
            const target = found.product;
            if (change < 0) {
                const held = Number((target.stock_levels || {})[branchName] || 0);
                if (held + change < 0) throw Object.assign(new Error(`Only ${Math.max(held, 0)} at ${branchName}, so ${-change} cannot be taken off`), { status: 409 });
            }
            const saved = await client.query(`
                INSERT INTO stock_adjustments (product_barcode, adjustment_type, quantity_adjusted, reason, approver_id, branch_id, approved_at)
                VALUES ($1, $2, $3, $4, $5, $6, CURRENT_TIMESTAMP)
                RETURNING id
            `, [target.barcode, adjustment_type, change, reason, req.user.id, branch_id]);
            const updated = await client.query(`
                UPDATE products
                SET stock = COALESCE(stock, 0) + $1::int,
                    stock_levels = jsonb_set(
                        COALESCE(stock_levels, '{}'::jsonb),
                        ARRAY[$3::text],
                        to_jsonb(COALESCE((stock_levels->>$3::text)::int, 0) + $1::int)
                    )
                WHERE id = $2
                RETURNING stock
            `, [change, target.id, branchName]);
            if (!updated.rowCount) throw new Error('Unknown product');
            const after = Number(updated.rows[0].stock);
            await client.query(`
                INSERT INTO inventory_audit_log (action_type, product_barcode, quantity_before, quantity_after, reference_id, reference_type, user_id, branch_id, notes)
                VALUES ('Stock Adjustment', $1, $2, $3, $4, 'Adjustment', $5, $6, $7)
            `, [target.barcode, after - change, after, saved.rows[0].id, req.user.id, branch_id, reason]);
            return saved;
        });

        await logActivity(req, 'STOCK_ADJUSTMENT', { product_barcode, quantity_adjusted, reason });
        res.json({ success: true, id: result.rows[0].id });
    } catch (err) {
        console.error(err);
        if (err.status) return res.status(err.status).json({ message: err.message });
        res.status(500).json({ message: 'Error creating adjustment' });
    }
});

// Get Stock Adjustments History
app.get('/api/stock-adjustments', authenticateToken, async (req, res) => {
    try {
        let query = `
            SELECT sa.*, p.name as product_name, u.name as approver_name
            FROM stock_adjustments sa
            JOIN products p ON sa.product_barcode = p.barcode
            LEFT JOIN users u ON sa.approver_id = u.id
        `;
        let params = [];
        if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.store_id) {
            query += ` WHERE sa.branch_id = $1`;
            params.push(req.user.store_id);
        }
        query += ` ORDER BY sa.created_at DESC`;
        const result = await pool.query(query, params);
        res.json(result.rows);
    } catch (err) { res.status(500).json({ message: 'Server error' }); }
});
};
