/** Routes: admin. */
module.exports = (app, { MIN_PASSWORD, authenticateToken, bcrypt, canAssign, canManage, crypto, isSelf, loadTarget, logActivity, overrideLimiter, pool, requireUserManager, sales, validPassword, verifyAuditTrail }) => {
app.get('/api/users', authenticateToken, requireUserManager, async (req, res) => {
    try {
        let query = `
            SELECT id, username, name as "fullName", employee_id as "employeeId", 
                   phone, email, role, store_location as store, status, created_at 
            FROM users 
            WHERE deleted_at IS NULL AND COALESCE(tenant_id, 1) = $1
        `;
        const params = [req.actor.tenant_id];

        if (req.actor.role !== 'admin' && req.actor.role !== 'ceo' && req.actor.store_location) {
            query += ` AND store_location = $2`;
            params.push(req.actor.store_location);
        }

        query += ` ORDER BY created_at DESC`;

        const result = await pool.query(query, params);
        res.json(result.rows);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// Create user
app.post('/api/users', authenticateToken, requireUserManager, async (req, res) => {
    const { username, fullName, employeeId, phone, email, role, store, password } = req.body;

    try {
        if (!canAssign(req.actor, role)) return res.status(403).json({ message: 'You cannot create a user with that role' });
        if (!validPassword(password)) return res.status(400).json({ message: `Password must be at least ${MIN_PASSWORD} characters` });

        // Resolve store_id from branches table to ensure correct settings/VAT linkage
        let storeId = null;
        if (store) {
            const branchRes = await pool.query('SELECT id FROM branches WHERE (location = $1 OR name = $1) AND COALESCE(tenant_id, 1) = $2', [store, req.actor.tenant_id]);
            if (branchRes.rows.length > 0) storeId = branchRes.rows[0].id;
        }

        // Hash password
        const salt = await bcrypt.genSalt(10);
        const hashedPassword = await bcrypt.hash(password, salt);

        await pool.query(`
            INSERT INTO users (username, name, employee_id, phone, email, role, store_location, store_id, password, status, tenant_id)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'Active', $10)
        `, [username, fullName, employeeId, phone, email.toLowerCase(), role.toLowerCase(), store, storeId, hashedPassword, req.actor.tenant_id]);

        await logActivity(req, 'CREATE_USER', { username, role, store });

        res.json({ success: true, message: 'User created successfully' });
    } catch (err) {
        console.error(err);

        if (err.code === '23505') { // Unique violation
            return res.status(400).json({ message: 'Username, Email or Employee ID already exists' });
        }
        res.status(500).json({ message: 'Error creating user' });
    }
});

// Update user
app.put('/api/users/:id', authenticateToken, requireUserManager, loadTarget, async (req, res) => {
    const { id } = req.params;
    const { fullName, username, email, phone, role, store, status } = req.body;

    const keepsRole = String(role || '').toLowerCase() === String(req.targetUser.role).toLowerCase();
    const allowed = isSelf(req)
        ? keepsRole || canAssign(req.actor, role)
        : canManage(req.actor, req.targetUser) && canAssign(req.actor, role);
    if (!allowed) return res.status(403).json({ message: 'You cannot make that change to this user' });

    try {
        // Resolve store_id
        let storeId = null;
        if (store) {
            const branchRes = await pool.query('SELECT id FROM branches WHERE (location = $1 OR name = $1) AND COALESCE(tenant_id, 1) = $2', [store, req.actor.tenant_id]);
            if (branchRes.rows.length > 0) storeId = branchRes.rows[0].id;
        }

        // Current status determines the action type
        const currentStatus = req.targetUser.status;

        // Convert empty strings to null to prevent unique constraint violations on ''
        const dbUsername = username && username.trim() !== '' ? username.trim() : null;
        const dbPhone = phone && phone.trim() !== '' ? phone.trim() : null;
        
        await pool.query(`
            UPDATE users 
            SET name = $1, username = $2, email = $3, phone = $4, role = $5, store_location = $6, store_id = $7, status = $8
            WHERE id = $9
        `, [fullName, dbUsername, email, dbPhone, role.toLowerCase(), store, storeId, status, id]);

        let action = 'UPDATE_USER';
        if (status && currentStatus !== status) {
            if (status === 'Inactive') action = 'DEACTIVATE_USER';
            else if (status === 'Active') action = 'ACTIVATE_USER';
        }

        await logActivity(req, action, { id, username, role, status, previousStatus: currentStatus });

        res.json({ success: true, message: 'User updated successfully' });
    } catch (err) {
        console.error(err);
        if (err.code === '23505') {
            return res.status(400).json({ message: 'Username, Email or Employee ID already exists' });
        }
        res.status(500).json({ message: 'Error updating user: ' + err.message });
    }
});

// Delete user (Permanent delete)
app.delete('/api/users/:id', authenticateToken, requireUserManager, loadTarget, async (req, res) => {
    const { id } = req.params;
    if (isSelf(req)) return res.status(400).json({ message: 'You cannot delete your own account' });
    if (!canManage(req.actor, req.targetUser)) return res.status(403).json({ message: 'You cannot delete this user' });
    try {
        // Soft delete: mark as deleted, revoke access — record kept for data retention
        await pool.query(
            "UPDATE users SET deleted_at = NOW(), status = 'Deleted' WHERE id = $1",
            [id]
        );
        await logActivity(req, 'SOFT_DELETE_USER', { id });
        res.json({ success: true, message: 'User deactivated (data retained for compliance)' });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error deleting user' });
    }
});

// Reset Password
app.post('/api/users/:id/reset-password', authenticateToken, requireUserManager, loadTarget, async (req, res) => {
    const { id } = req.params;
    const { password } = req.body;
    if (!isSelf(req) && !canManage(req.actor, req.targetUser)) return res.status(403).json({ message: "You cannot reset this user's password" });
    if (!validPassword(password)) return res.status(400).json({ message: `Password must be at least ${MIN_PASSWORD} characters` });

    try {
        const salt = await bcrypt.genSalt(10);
        const hashedPassword = await bcrypt.hash(password, salt);

        await pool.query("UPDATE users SET password = $1 WHERE id = $2", [hashedPassword, id]);
        await logActivity(req, 'RESET_PASSWORD', { userId: id });
        res.json({ success: true, message: 'Password reset successfully' });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error resetting password' });
    }
});

app.get('/api/settings', authenticateToken, async (req, res) => {
    try {
        // Company portal users always manage the master settings (branch_id=1)
        let branchId = 1;
        if (req.user.type !== 'company') {
            const userRes = await pool.query('SELECT store_id FROM users WHERE id = $1', [req.user.id]);
            const dbStoreId = userRes.rows[0]?.store_id;
            branchId = dbStoreId || req.user.store_id || 1;
        }

        let result = await pool.query('SELECT * FROM system_settings WHERE branch_id = $1', [branchId]);
        if (result.rows.length === 0) {
            result = await pool.query('SELECT * FROM system_settings WHERE branch_id = 1');
        }

        // the manager approval code is only served by /api/settings/auth-code
        const { credit_auth_code, credit_auth_code_expiry, ...settings } = result.rows[0] || {};
        res.json(settings);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

app.post('/api/settings', authenticateToken, async (req, res) => {
    // Allow admin, ceo, manager, store_manager, or company users
    const userRole = (req.user.role || '').toLowerCase();
    if (userRole !== 'admin' && userRole !== 'ceo' && req.user.type !== 'company' && userRole !== 'manager' && userRole !== 'store_manager') {
        return res.status(403).json({ message: 'Unauthorized. Only authorized users can change settings.' });
    }

    const {
        storeName, currencySymbol, vatRate, receiptFooter, taxId, phone, monthlyTarget,
        bankName, bankAccountName, bankAccountNumber, bankBranch, momoNumber, momoName, address
    } = req.body;
    // Company portal users always manage the master settings (branch_id=1)
    const branchId = req.user.type === 'company' ? 1 : (req.user.store_id || 1);

    try {
        await pool.query(`
            INSERT INTO system_settings (id, branch_id, store_name, currency_symbol, vat_rate, receipt_footer, tax_id, phone, monthly_target, bank_name, bank_account_name, bank_account_number, bank_branch, momo_number, momo_name, address, updated_at)
            VALUES ($1, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, CURRENT_TIMESTAMP)
            ON CONFLICT (id) DO UPDATE SET 
                store_name = COALESCE($2, system_settings.store_name), 
                currency_symbol = COALESCE($3, system_settings.currency_symbol), 
                vat_rate = COALESCE($4, system_settings.vat_rate), 
                receipt_footer = COALESCE($5, system_settings.receipt_footer),
                tax_id = COALESCE($6, system_settings.tax_id),
                phone = COALESCE($7, system_settings.phone),
                monthly_target = COALESCE($8, system_settings.monthly_target),
                bank_name = COALESCE($9, system_settings.bank_name),
                bank_account_name = COALESCE($10, system_settings.bank_account_name),
                bank_account_number = COALESCE($11, system_settings.bank_account_number),
                bank_branch = COALESCE($12, system_settings.bank_branch),
                momo_number = COALESCE($13, system_settings.momo_number),
                momo_name = COALESCE($14, system_settings.momo_name),
                address = COALESCE($15, system_settings.address),
                updated_at = CURRENT_TIMESTAMP
        `, [branchId, storeName || null, currencySymbol || null, vatRate || null, receiptFooter ?? null, taxId || null, phone ?? null, monthlyTarget || null, bankName || null, bankAccountName || null, bankAccountNumber || null, bankBranch || null, momoNumber || null, momoName || null, address ?? null]);
        await logActivity(req, 'UPDATE_SETTINGS', { storeName, vatRate });
        res.json({ success: true });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error saving settings' });
    }
});

// Delete System VAT (Set to 0)
app.delete('/api/settings/vat', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') return res.status(403).json({ message: 'Unauthorized' });
    const branchId = req.user.store_id || 1;
    try {
        // Upsert to ensure row exists, setting VAT to 0
        await pool.query(`
            INSERT INTO system_settings (id, branch_id, vat_rate)
            VALUES ($1, $1, 0)
            ON CONFLICT (id) DO UPDATE SET vat_rate = 0
        `, [branchId]);
        await logActivity(req, 'DELETE_SYSTEM_VAT');
        res.json({ success: true });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error removing VAT' });
    }
});

// Add Branch Management Endpoints
app.get('/api/branches', authenticateToken, async (req, res) => {
    try {
        // Join with system_settings to get VAT
        const result = await pool.query(`
            SELECT b.*, COALESCE(ss.vat_rate, 0.00) as vat_rate, COALESCE(b.is_main, FALSE) as is_main 
            FROM branches b
            LEFT JOIN system_settings ss ON b.id = ss.branch_id
            WHERE b.deleted_at IS NULL
            ORDER BY b.id
        `);
        res.json(result.rows);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

app.post('/api/branches', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') return res.status(403).json({ message: 'Unauthorized' });
    const { name, location, vat_rate } = req.body;
    const client = await pool.connect();
    try {
        await client.query('BEGIN');
        const resBranch = await client.query(
            'INSERT INTO branches (name, location) VALUES ($1, $2) RETURNING id',
            [name, location]
        );
        const branchId = resBranch.rows[0].id;

        // Create settings for this branch
        await client.query(
            `INSERT INTO system_settings (id, branch_id, store_name, currency_symbol, vat_rate, receipt_footer)
             VALUES ($1, $1, $2, '₵ (GHS)', $3, 'Thank you for shopping with us!')`,
            [branchId, name, vat_rate || 0.0]
        );

        await client.query('COMMIT');
        await logActivity(req, 'CREATE_BRANCH', { name, branchId });
        res.json({ success: true, id: branchId });
    } catch (err) {
        await client.query('ROLLBACK');
        console.error(err);
        res.status(500).json({ message: 'Error creating branch' });
    } finally { client.release(); }
});

app.put('/api/branches/:id', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') return res.status(403).json({ message: 'Unauthorized' });
    const { id } = req.params;
    const { name, location, vat_rate } = req.body;
    const client = await pool.connect();
    try {
        await client.query('BEGIN');
        await client.query('UPDATE branches SET name = $1, location = $2 WHERE id = $3', [name, location, id]);

        // Update VAT in settings
        await client.query(`
            INSERT INTO system_settings (id, branch_id, store_name, currency_symbol, vat_rate, receipt_footer)
            VALUES ($1, $1, $2, '₵ (GHS)', $3, 'Thank you for shopping with us!')
            ON CONFLICT (id) DO UPDATE SET vat_rate = $3, store_name = $2
        `, [id, name, vat_rate]);

        await client.query('COMMIT');
        await logActivity(req, 'UPDATE_BRANCH', { id, vat_rate });
        res.json({ success: true });
    } catch (err) {
        await client.query('ROLLBACK');
        console.error(err);
        res.status(500).json({ message: 'Error updating branch' });
    } finally { client.release(); }
});

// Delete Branch
app.delete('/api/branches/:id', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') {
        return res.status(403).json({ success: false, message: 'Unauthorized' });
    }
    
    const branchId = parseInt(req.params.id, 10);
    
    if (branchId === 1) {
        return res.status(403).json({ success: false, message: 'Cannot delete the Main Warehouse (ID 1) as it is a core system requirement.' });
    }
    
    const client = await pool.connect();
    try {
        await client.query('BEGIN');
        
        const tenantId = req.user.tenant_id || 1;
        
        // Ensure this branch belongs to the user's tenant (or tenant_id is null)
        const checkBranch = await client.query('SELECT name FROM branches WHERE id = $1 AND (tenant_id = $2 OR tenant_id IS NULL)', [branchId, tenantId]);
        if (checkBranch.rows.length === 0) {
            await client.query('ROLLBACK');
            return res.status(404).json({ success: false, message: 'Branch not found.' });
        }
        
        await client.query('UPDATE branches SET deleted_at = NOW() WHERE id = $1', [branchId]);
        
        // If deleted branch was main, promote branch id=1 as fallback
        await client.query(`
            UPDATE branches SET is_main = TRUE
            WHERE id = 1 AND NOT EXISTS (SELECT 1 FROM branches WHERE is_main = TRUE AND deleted_at IS NULL)
        `);

        await client.query('COMMIT');
        
        await logActivity(req, 'DELETE_BRANCH', { branchId, branchName: checkBranch.rows[0].name });
        res.json({ success: true, message: 'Branch deleted successfully.' });
    } catch (err) {
        await client.query('ROLLBACK');
        console.error('Delete Branch Error:', err);
        
        // If a DB constrained error occurs (e.g. Sales exist pointing to branch ID)
        if (err.code === '23503') {
            return res.status(400).json({ success: false, message: 'Cannot delete branch because historical transaction data or active users are currently tied to it.' });
        }
        res.status(500).json({ success: false, message: 'Server error' });
    } finally {
        client.release();
    }
});

// Set a branch as the main branch (CEO/admin only)
app.patch('/api/branches/:id/set-main', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') {
        return res.status(403).json({ success: false, message: 'Unauthorized' });
    }
    const branchId = parseInt(req.params.id, 10);
    const client = await pool.connect();
    try {
        await client.query('BEGIN');
        // Verify branch exists and is not deleted
        const check = await client.query(
            'SELECT id, name FROM branches WHERE id = $1 AND deleted_at IS NULL', [branchId]
        );
        if (check.rows.length === 0) {
            await client.query('ROLLBACK');
            return res.status(404).json({ success: false, message: 'Branch not found.' });
        }
        // Atomically unset all mains, then set the chosen one
        await client.query('UPDATE branches SET is_main = FALSE WHERE is_main = TRUE');
        await client.query('UPDATE branches SET is_main = TRUE WHERE id = $1', [branchId]);
        await client.query('COMMIT');
        await logActivity(req, 'SET_MAIN_BRANCH', { branchId, branchName: check.rows[0].name });
        res.json({ success: true, message: `"${check.rows[0].name}" is now the main branch.` });
    } catch (err) {
        await client.query('ROLLBACK');
        console.error('Set Main Branch Error:', err);
        res.status(500).json({ success: false, message: 'Server error' });
    } finally {
        client.release();
    }
});

app.post('/api/verify-auth-code', authenticateToken, overrideLimiter, async (req, res) => {
    try {
        const status = await sales.checkOverrideCode(pool, req.user, req.body.code);
        if (status === 'valid') return res.json({ success: true });
        res.status(401).json({ success: false, message: status === 'expired' ? 'Authorization code has expired' : 'Invalid authorization code' });
    } catch (err) {
        console.error('[AUTH-VERIFY] Error:', err);
        res.status(500).json({ message: 'Server error' });
    }
});

app.get('/api/settings/auth-code', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'manager') return res.status(403).json({ message: 'Unauthorized' });
    const branchId = req.user.store_id || 1;
    try {
        const result = await pool.query('SELECT credit_auth_code, credit_auth_code_expiry FROM system_settings WHERE branch_id = $1', [branchId]);
        if (result.rows.length > 0) {
            res.json(result.rows[0]);
        } else {
            res.json({});
        }
    } catch (err) { res.status(500).json({ message: 'Server error' }); }
});

app.post('/api/settings/auth-code', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'manager') return res.status(403).json({ message: 'Unauthorized' });

    // Refresh store info from DB
    const userCheck = await pool.query('SELECT store_id FROM users WHERE id = $1', [req.user.id]);
    const branchId = userCheck.rows[0]?.store_id || req.user.store_id || 1;

    // Generate 6-digit code and set 24h expiry
    const code = crypto.randomInt(100000, 1000000).toString();
    const expiry = new Date(Date.now() + 24 * 60 * 60 * 1000); // 24 hours from now

    try {
        // Check if row exists
        const check = await pool.query('SELECT id FROM system_settings WHERE branch_id = $1', [branchId]);

        if (check.rows.length > 0) {
            await pool.query('UPDATE system_settings SET credit_auth_code = $1, credit_auth_code_expiry = $2 WHERE branch_id = $3', [code, expiry, branchId]);
        } else {
            // Insert new row if missing (Fix for new branches)
            const maxIdRes = await pool.query('SELECT MAX(id) as max_id FROM system_settings');
            const nextId = (maxIdRes.rows[0].max_id || 0) + 1;

            await pool.query(`
                INSERT INTO system_settings (id, branch_id, credit_auth_code, credit_auth_code_expiry, store_name, currency_symbol, vat_rate)
                VALUES ($1, $2, $3, $4, 'Novelty The Sparrow', '₵ (GHS)', 0.00)
            `, [nextId, branchId, code, expiry]);
        }

        await logActivity(req, 'GENERATE_AUTH_CODE');
        res.json({ success: true, code, expiry });
    } catch (err) {
        console.error('[AUTH-GEN] Error:', err);
        res.status(500).json({ message: 'Server error' });
    }
});

// ============ AUDIT LOGS ENDPOINT ============
// Is every line of the audit trail still as it was written?
app.get('/api/audit-logs/verify', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo') return res.status(403).json({ message: 'Unauthorized' });
    try {
        res.json(await verifyAuditTrail(pool));
    } catch (err) {
        console.error('Audit verify:', err.message);
        res.status(500).json({ message: 'Could not check the audit trail' });
    }
});

app.get('/api/audit-logs', authenticateToken, async (req, res) => {
    if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.role !== 'manager') {
        return res.status(403).json({ message: 'Unauthorized' });
    }
    try {
        const result = await pool.query(`
            SELECT a.*, 
                COALESCE(u.name, cu.company_name) as user_name, 
                CASE 
                    WHEN u.role IS NOT NULL THEN u.role
                    WHEN cu.id IS NOT NULL THEN 'Company'
                    ELSE 'System'
                END as user_role 
            FROM activity_logs a 
            LEFT JOIN users u ON a.user_id = u.id AND COALESCE(a.details->>'account', '') <> 'company'
            LEFT JOIN company_users cu ON a.user_id = cu.id AND a.details->>'account' = 'company'
            ORDER BY a.created_at DESC LIMIT 200
        `);
        await logActivity(req, 'VIEW_AUDIT_LOGS');
        res.json(result.rows);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// Generic Client-Side Logging Endpoint
app.post('/api/audit/log', authenticateToken, async (req, res) => {
    const { action, details } = req.body;
    try {
        await logActivity(req, action, details);
        res.json({ success: true });
    } catch (err) {
        res.status(500).json({ message: 'Error logging activity' });
    }
});

// Get active tax rules (Public for POS - isolated per branch)
app.get('/api/taxes/active', authenticateToken, async (req, res) => {
    try {
        const branchId = req.user.store_id || 1;
        const userType = req.user.type || 'staff';

        if (userType !== 'company') return res.json(await sales.activeTaxes(pool, req.user));

        // 1. Fetch Additional Taxes
        let query = "SELECT id, name, rate FROM tax_rules WHERE status = 'Active' AND branch_id = $1 AND deleted_at IS NULL ORDER BY name ASC";
        let params = [branchId];

        // Refined Isolation: Global taxes (Branch 1) flow to ALL physical branches but NOT to Company Portals
        if (userType !== 'company') {
            query = "SELECT id, name, rate FROM tax_rules WHERE status = 'Active' AND (branch_id = $1 OR branch_id = 1) AND deleted_at IS NULL ORDER BY name ASC";
        }

        const rulesRes = await pool.query(query, params);
        let rules = rulesRes.rows;

        // 2. Fetch System VAT (for consistency with POS expectations)
        let settingsRes = await pool.query("SELECT vat_rate FROM system_settings WHERE branch_id = $1", [branchId]);
        if (settingsRes.rows.length === 0) {
            settingsRes = await pool.query("SELECT vat_rate FROM system_settings WHERE branch_id = 1");
        }

        const vatRate = settingsRes.rows.length > 0 ? parseFloat(settingsRes.rows[0].vat_rate) : 0;

        // 3. Combine (add VAT if it's not already explicitly in the list)
        if (vatRate > 0 && !rules.some(r => r.name.toUpperCase() === 'VAT')) {
            rules.unshift({ id: 'vat', name: 'VAT', rate: vatRate, status: 'Active' });
        }

        res.json(rules);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// Get all tax rules for Management (isolated per portal)
app.get('/api/taxes', authenticateToken, async (req, res) => {
    // Admin, CEO and company users; a shop manager sees their own shop's taxes
    if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.role !== 'manager' && req.user.role !== 'store_manager' && req.user.type !== 'company') {
        return res.status(403).json({ message: 'Unauthorized' });
    }

    try {
        const branchId = req.user.store_id || 1;
        const userType = req.user.type || 'staff';

        let query = 'SELECT * FROM tax_rules WHERE branch_id = $1 AND deleted_at IS NULL ORDER BY name ASC';
        let params = [branchId];

        // Management Isolation: CEO/Admin see retail branch tax rules only (company portals use branch_id >= 1000)
        if (userType !== 'company' && (req.user.role === 'ceo' || req.user.role === 'admin')) {
            query = `SELECT * FROM tax_rules
                     WHERE (tenant_id = $1 OR tenant_id IS NULL)
                       AND COALESCE(branch_id, 1) < 1000
                       AND deleted_at IS NULL
                     ORDER BY name ASC`;
            params = [req.user.tenant_id || 1];
        }

        const result = await pool.query(query, params);
        res.json(result.rows);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// Add tax rule (auto-assign to current branch/portal)
app.post('/api/taxes', authenticateToken, async (req, res) => {
    // Admin, CEO and company users; a shop manager sets taxes for their own shop only
    if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.role !== 'manager' && req.user.role !== 'store_manager' && req.user.type !== 'company') {
        return res.status(403).json({ message: 'Unauthorized' });
    }

    const rawName = String(req.body?.name || '').trim();
    const rate = Number(req.body?.rate);
    if (!rawName || Number.isNaN(rate) || rate < 0 || rate > 100) {
        return res.status(400).json({ message: 'Enter a valid tax name and rate (0–100%).' });
    }
    try {
        const userType = req.user.type || (req.user.role === 'company' || req.user.role === 'business_client' ? 'company' : 'staff');
        const branchId = userType === 'company' ? (req.user.store_id || (1000 + req.user.id)) : (req.user.store_id || 1);

        // For retail branches, "VAT" lives in system_settings.vat_rate so it is never duplicated
        if (userType !== 'company' && rawName.toUpperCase() === 'VAT') {
            await pool.query(
                `INSERT INTO system_settings (id, branch_id, vat_rate) VALUES ($1, $1, $2)
                 ON CONFLICT (branch_id) DO UPDATE SET vat_rate = EXCLUDED.vat_rate, updated_at = NOW()`,
                [branchId, rate]
            );
            await logActivity(req, 'UPDATE_VAT_RATE', { rate, branchId });
            return res.json({ success: true, updatedVat: true });
        }

        // Update if active rule with same name already exists for this branch
        const existingActive = await pool.query(
            'SELECT id FROM tax_rules WHERE LOWER(TRIM(name)) = LOWER($1) AND branch_id = $2 AND deleted_at IS NULL LIMIT 1',
            [rawName, branchId]
        );
        if (existingActive.rows.length > 0) {
            await pool.query(
                'UPDATE tax_rules SET name = $1, rate = $2, status = $3 WHERE id = $4',
                [rawName, rate, 'Active', existingActive.rows[0].id]
            );
            await logActivity(req, 'UPDATE_TAX_RULE', { id: existingActive.rows[0].id, name: rawName, rate, branchId });
            return res.json({ success: true, updated: true });
        }

        // Restore if soft-deleted tax rule with same name exists for this branch
        const deletedRes = await pool.query(
            'SELECT id FROM tax_rules WHERE LOWER(TRIM(name)) = LOWER($1) AND branch_id = $2 AND deleted_at IS NOT NULL ORDER BY id DESC LIMIT 1',
            [rawName, branchId]
        );
        if (deletedRes.rows.length > 0) {
            await pool.query(
                'UPDATE tax_rules SET name = $1, rate = $2, deleted_at = NULL, status = $3 WHERE id = $4',
                [rawName, rate, 'Active', deletedRes.rows[0].id]
            );
            await logActivity(req, 'RESTORE_TAX_RULE', { name: rawName, rate, branchId });
            return res.json({ success: true, restored: true });
        }
        await pool.query('INSERT INTO tax_rules (name, rate, branch_id) VALUES ($1, $2, $3)', [rawName, rate, branchId]);
        await logActivity(req, 'CREATE_TAX_RULE', { name: rawName, rate, branchId });
        res.json({ success: true });
    } catch (err) {
        if (err.code === '23505') return res.status(409).json({ message: `Tax rule "${rawName}" already exists.` });
        console.error(err);
        res.status(500).json({ message: 'Error creating tax rule' });
    }
});

// Update tax rule
app.put('/api/taxes/:id', authenticateToken, async (req, res) => {
    const isManager = req.user.role === 'manager' || req.user.role === 'store_manager';
    if (req.user.role !== 'admin' && req.user.role !== 'ceo' && !isManager) return res.status(403).json({ message: 'Unauthorized' });
    const { id } = req.params;
    if (isManager && !(await pool.query('SELECT 1 FROM tax_rules WHERE id = $1 AND branch_id = $2', [id, req.user.store_id || 0])).rows.length) {
        return res.status(403).json({ message: 'You can only change your own shop\'s taxes' });
    }
    const { name, rate, status } = req.body;
    try {
        await pool.query(
            'UPDATE tax_rules SET name = COALESCE($1, name), rate = COALESCE($2, rate), status = COALESCE($3, status) WHERE id = $4',
            [name, rate, status, id]
        );
        await logActivity(req, 'UPDATE_TAX_RULE', { id, name, rate, status });
        res.json({ success: true });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error updating tax rule' });
    }
});

// Delete tax rule
app.delete('/api/taxes/:id', authenticateToken, async (req, res) => {
    const isManager = req.user.role === 'manager' || req.user.role === 'store_manager';
    if (req.user.role !== 'admin' && req.user.role !== 'ceo' && !isManager) return res.status(403).json({ message: 'Unauthorized' });
    const { id } = req.params;
    if (isManager && !(await pool.query('SELECT 1 FROM tax_rules WHERE id = $1 AND branch_id = $2', [id, req.user.store_id || 0])).rows.length) {
        return res.status(403).json({ message: 'You can only change your own shop\'s taxes' });
    }
    try {
        // Soft delete: tax rule hidden but retained for historical transaction accuracy
        await pool.query('UPDATE tax_rules SET deleted_at = NOW() WHERE id = $1', [id]);
        await logActivity(req, 'DELETE_TAX_RULE', { id });
        res.json({ success: true });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Error deleting tax rule' });
    }
});
};
