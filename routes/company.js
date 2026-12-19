/** Routes: company. */
module.exports = (app, { authenticateToken, bcrypt, logActivity, pool }) => {
// Get Company Profile
app.get('/api/company/profile', authenticateToken, async (req, res) => {
    try {
        const userId = req.user.id;
        const result = await pool.query(
            `SELECT cu.id, cu.company_name, cu.contact_person, cu.email, cu.phone, cu.address, cu.status, cu.role,
                    c.tax_id, c.registration_number
             FROM company_users cu
             LEFT JOIN companies c ON cu.company_id = c.id
             WHERE cu.id = $1`,
            [userId]
        );
        
        if (result.rows.length === 0) {
            return res.status(404).json({ message: 'Company profile not found' });
        }
        
        res.json({ profile: result.rows[0] });
    } catch (error) {
        console.error('Error fetching company profile:', error);
        res.status(500).json({ message: 'Error fetching company profile' });
    }
});

// Update Company Profile
app.put('/api/company/profile', authenticateToken, async (req, res) => {
    try {
        const userId = req.user.id;
        const { company_name, contact_person, phone, address, tax_id, registration_number } = req.body;
        
        // Update company_users table
        await pool.query(
            `UPDATE company_users 
             SET company_name = $1, contact_person = $2, phone = $3, address = $4
             WHERE id = $5`,
            [company_name, contact_person, phone, address, userId]
        );
        
        // Update companies table (tax_id, registration_number)
        const userRow = await pool.query('SELECT company_id FROM company_users WHERE id = $1', [userId]);
        if (userRow.rows.length > 0 && userRow.rows[0].company_id) {
            await pool.query(
                `UPDATE companies SET name = $1, phone = $2, address = $3, tax_id = $4, registration_number = $5
                 WHERE id = $6`,
                [company_name, phone, address, tax_id, registration_number, userRow.rows[0].company_id]
            );
        }
        
        res.json({ success: true, message: 'Profile updated successfully' });
    } catch (error) {
        console.error('Error updating company profile:', error);
        res.status(500).json({ message: 'Error updating company profile' });
    }
});

// Change Company Password
app.post('/api/company/change-password', authenticateToken, async (req, res) => {
    try {
        const userId = req.user.id;
        const { currentPassword, newPassword } = req.body;
        
        if (!currentPassword || !newPassword) {
            return res.status(400).json({ message: 'Current and new passwords are required' });
        }
        
        if (newPassword.length < 6) {
            return res.status(400).json({ message: 'New password must be at least 6 characters' });
        }
        
        // Verify current password
        const userResult = await pool.query('SELECT password FROM company_users WHERE id = $1', [userId]);
        if (userResult.rows.length === 0) {
            return res.status(404).json({ message: 'User not found' });
        }
        
        const validPassword = await bcrypt.compare(currentPassword, userResult.rows[0].password);
        if (!validPassword) {
            return res.status(401).json({ message: 'Current password is incorrect' });
        }
        
        // Hash and update new password
        const hashedPassword = await bcrypt.hash(newPassword, 10);
        await pool.query('UPDATE company_users SET password = $1 WHERE id = $2', [hashedPassword, userId]);
        
        res.json({ success: true, message: 'Password changed successfully' });
    } catch (error) {
        console.error('Error changing password:', error);
        res.status(500).json({ message: 'Error changing password' });
    }
});

// Company Tax Management Endpoints
const resolveCompanyBranchId = user => user?.store_id || (user?.id ? 1000 + Number(user.id) : null);

app.get('/api/company/taxes', authenticateToken, async (req, res) => {
    try {
        // Strict isolation: Only return taxes belonging to THIS company account
        const companyBranchId = resolveCompanyBranchId(req.user);
        if (!companyBranchId) {
            return res.json([]);
        }
        const result = await pool.query(
            'SELECT * FROM tax_rules WHERE branch_id = $1 AND deleted_at IS NULL ORDER BY name ASC',
            [companyBranchId]
        );
        res.json(result.rows);
    } catch (error) {
        console.error('Company taxes error:', error);
        res.status(500).json({ message: 'Error loading tax rules' });
    }
});

app.post('/api/company/taxes', authenticateToken, async (req, res) => {
    try {
        const rawName = String(req.body?.name || '').trim();
        const rate = Number(req.body?.rate);

        if (!rawName || Number.isNaN(rate) || rate < 0 || rate > 100) {
            return res.status(400).json({ message: 'Enter a valid tax name and rate (0–100%).' });
        }

        const companyBranchId = resolveCompanyBranchId(req.user);
        if (!companyBranchId) {
            return res.status(400).json({ message: 'No company context found. Please log out and log back in.' });
        }

        // Prevent duplicate tax rules with the same name for this company
        const existingActive = await pool.query(
            'SELECT id FROM tax_rules WHERE LOWER(TRIM(name)) = LOWER($1) AND branch_id = $2 AND deleted_at IS NULL LIMIT 1',
            [rawName, companyBranchId]
        );
        if (existingActive.rows.length > 0) {
            return res.status(409).json({ message: `A tax rule named "${rawName}" already exists.` });
        }

        // Restore soft-deleted rule if one existed under the same name
        const existingDeleted = await pool.query(
            'SELECT id FROM tax_rules WHERE LOWER(TRIM(name)) = LOWER($1) AND branch_id = $2 AND deleted_at IS NOT NULL ORDER BY id DESC LIMIT 1',
            [rawName, companyBranchId]
        );
        if (existingDeleted.rows.length > 0) {
            const restored = await pool.query(
                'UPDATE tax_rules SET name = $1, rate = $2, status = $3, deleted_at = NULL WHERE id = $4 RETURNING *',
                [rawName, rate, 'Active', existingDeleted.rows[0].id]
            );
            await logActivity(req, 'COMPANY_TAX_RESTORED', { name: rawName, rate });
            return res.json(restored.rows[0]);
        }

        const result = await pool.query(
            'INSERT INTO tax_rules (name, rate, branch_id, status, created_at) VALUES ($1, $2, $3, $4, NOW()) RETURNING *',
            [rawName, rate, companyBranchId, 'Active']
        );

        await logActivity(req, 'COMPANY_TAX_CREATED', { name: rawName, rate });

        res.json(result.rows[0]);
    } catch (error) {
        if (error.code === '23505') {
            return res.status(409).json({ message: 'A tax rule with that name already exists.' });
        }
        console.error('Add tax error:', error);
        res.status(500).json({ message: 'Error adding tax rule' });
    }
});

app.put('/api/company/taxes/:id/toggle', authenticateToken, async (req, res) => {
    try {
        const taxId = req.params.id;
        const companyBranchId = resolveCompanyBranchId(req.user);

        // Only allow toggling taxes that belong to THIS company
        const currentResult = await pool.query(
            'SELECT status FROM tax_rules WHERE id = $1 AND branch_id = $2 AND deleted_at IS NULL',
            [taxId, companyBranchId]
        );
        if (currentResult.rows.length === 0) {
            return res.status(404).json({ message: 'Tax rule not found' });
        }

        const currentStatus = currentResult.rows[0].status;
        const newStatus = currentStatus === 'Active' ? 'Inactive' : 'Active';

        const result = await pool.query(
            'UPDATE tax_rules SET status = $1 WHERE id = $2 AND branch_id = $3 RETURNING *',
            [newStatus, taxId, companyBranchId]
        );

        await logActivity(req, 'COMPANY_TAX_TOGGLED', { tax_id: taxId, new_status: newStatus });

        res.json(result.rows[0]);
    } catch (error) {
        console.error('Toggle tax error:', error);
        res.status(500).json({ message: 'Error updating tax rule' });
    }
});

app.delete('/api/company/taxes/:id', authenticateToken, async (req, res) => {
    try {
        const taxId = req.params.id;
        const companyBranchId = resolveCompanyBranchId(req.user);

        // Only allow deleting taxes that belong to THIS company
        const result = await pool.query(
            'UPDATE tax_rules SET deleted_at = NOW() WHERE id = $1 AND branch_id = $2 AND deleted_at IS NULL RETURNING *',
            [taxId, companyBranchId]
        );

        if (result.rows.length === 0) {
            return res.status(404).json({ message: 'Tax rule not found' });
        }

        res.json({ message: 'Tax rule deleted successfully' });
    } catch (error) {
        console.error('Delete tax error:', error);
        res.status(500).json({ message: 'Error deleting tax rule' });
    }
});

// Company Tax Report from this Company Account's Sales Invoices
app.get('/api/company/tax-report', authenticateToken, async (req, res) => {
    try {
        const { startDate, endDate } = req.query;
        const params = [req.user.id];
        let whereClause = 'si.created_by = $1';

        if (startDate && endDate) {
            whereClause += ` AND si.issue_date >= $2::date AND si.issue_date < $3::date + INTERVAL '1 day'`;
            params.push(startDate, endDate);
        }

        const result = await pool.query(`
            SELECT
                TO_CHAR(DATE_TRUNC('month', si.issue_date), 'Mon YYYY') AS period,
                DATE_TRUNC('month', si.issue_date) AS sort_month,
                COUNT(*)::int AS invoice_count,
                COALESCE(SUM(si.total_amount), 0) AS gross_sales,
                COALESCE(SUM(si.tax_amount), 0) AS total_tax,
                COALESCE(SUM(si.total_amount - COALESCE(si.tax_amount, 0)), 0) AS net_sales
            FROM sales_invoices si
            WHERE ${whereClause}
            GROUP BY 1, 2
            ORDER BY 2 DESC
        `, params);

        if (result.rows.length === 0) {
            return res.json([{
                period: startDate && endDate ? `${startDate} to ${endDate}` : 'No taxable invoices yet',
                invoice_count: 0,
                gross_sales: 0,
                net_sales: 0,
                total_tax: 0
            }]);
        }

        res.json(result.rows.map(row => ({
            period: row.period,
            invoice_count: row.invoice_count,
            gross_sales: parseFloat(row.gross_sales) || 0,
            net_sales: parseFloat(row.net_sales) || 0,
            total_tax: parseFloat(row.total_tax) || 0
        })));

    } catch (error) {
        console.error('Company tax report error:', error);
        res.status(500).json({ message: 'Error generating report' });
    }
});
};
