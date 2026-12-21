/** Routes: customers. */
module.exports = (app, { ADMINS, PDFDocument, authenticateToken, logActivity, nodemailer, pool, tenantContext }) => {
app.get('/api/customers', authenticateToken, async (req, res) => {
    try {
        const result = await pool.query('SELECT * FROM customers WHERE deleted_at IS NULL ORDER BY name');
        await logActivity(req, 'VIEW_CUSTOMER_LIST');
        res.json(result.rows);
    } catch (err) { res.status(500).json({ message: 'Server error' }); }
});

// Paged, searchable list for the credit page: only one page of rows is sent
app.get('/api/customers/page', authenticateToken, async (req, res) => {
    try {
        const q = String(req.query.q || '').trim().slice(0, 80).toLowerCase().replace(/[\\%_]/g, c => '\\' + c);
        const filter = ['debt', 'nodebt'].includes(req.query.filter) ? req.query.filter : 'all';
        const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 10, 1), 100);
        const page = Math.max(parseInt(req.query.page, 10) || 1, 1);
        const where = ['deleted_at IS NULL'];
        const params = [];
        if (q) { params.push('%' + q + '%'); where.push(`(LOWER(name) LIKE $${params.length} OR phone LIKE $${params.length})`); }
        if (filter === 'debt') where.push('COALESCE(current_balance, 0)::numeric > 0');
        if (filter === 'nodebt') where.push('COALESCE(current_balance, 0)::numeric <= 0');
        const w = where.join(' AND ');
        const total = (await pool.query(`SELECT COUNT(*)::int AS n FROM customers WHERE ${w}`, params)).rows[0].n;
        const rows = (await pool.query(
            `SELECT * FROM customers WHERE ${w} ORDER BY name LIMIT ${limit} OFFSET ${(page - 1) * limit}`, params)).rows;
        res.json({ rows, total, page, limit, pages: Math.max(1, Math.ceil(total / limit)) });
    } catch (err) { res.status(500).json({ message: 'Server error' }); }
});

app.post('/api/customers/quick', authenticateToken, async (req, res) => {
    const name = String(req.body.name || '').replace(/[<>]/g, '').trim().slice(0, 100);
    const phone = String(req.body.phone || '').replace(/[^0-9+]/g, '').slice(0, 20);
    if (!name || phone.length < 9) return res.status(400).json({ message: 'Enter a name and a phone number' });
    try {
        const tenant = req.user.tenant_id || 1;
        const found = await pool.query('SELECT id, name, phone FROM customers WHERE phone = $1 AND deleted_at IS NULL AND COALESCE(tenant_id, 1) = $2 LIMIT 1', [phone, tenant]);
        if (found.rows.length) return res.json({ ...found.rows[0], existing: true });
        const made = await pool.query(
            "INSERT INTO customers (name, phone, credit_limit, current_balance, status, tenant_id) VALUES ($1, $2, 0, 0, 'Active', $3) RETURNING id, name, phone",
            [name, phone, tenant]);
        await logActivity(req, 'QUICK_ADD_CUSTOMER', { id: made.rows[0].id });
        res.json(made.rows[0]);
    } catch (err) { console.error('Quick customer:', err.message); res.status(500).json({ message: 'Could not save the customer' }); }
});

app.post('/api/customers', authenticateToken, async (req, res) => {
    const { name, phone, email, creditLimit } = req.body;
    // Anyone else's new account waits for CEO approval, whatever the browser says
    const status = ADMINS.includes(req.user.role) ? req.body.status : 'Pending';
    try {
        const userCheck = await pool.query('SELECT id FROM users WHERE id = $1', [req.user.id]);
        if (userCheck.rows.length === 0) return res.status(401).json({ message: 'User session invalid. Please logout and login again.' });

        if (!name) return res.status(400).json({ message: 'Customer name is required' });

        const limit = parseFloat(creditLimit) || 0;

        // Restore if a soft-deleted customer with same phone exists
        if (phone) {
            const deletedRes = await pool.query(
                'SELECT id, account_number FROM customers WHERE phone = $1 AND deleted_at IS NOT NULL LIMIT 1',
                [phone]
            );
            if (deletedRes.rows.length > 0) {
                await pool.query(
                    'UPDATE customers SET name=$1, email=$2, credit_limit=$3, status=$4, deleted_at=NULL WHERE id=$5',
                    [name, email, limit, status || 'Active', deletedRes.rows[0].id]
                );
                await logActivity(req, 'RESTORE_CUSTOMER', { name, accountNumber: deletedRes.rows[0].account_number });
                return res.json({ success: true, restored: true, accountNumber: deletedRes.rows[0].account_number });
            }
        }

        // Generate 10-digit sequential account number
        // Account numbers are unique across all businesses, so this one lookup is deliberately unscoped
        const maxRes = await tenantContext.exit(() => pool.query("SELECT MAX(CAST(account_number AS BIGINT)) as max_acc FROM customers WHERE account_number ~ '^[0-9]+$'"));
        const currentMax = maxRes.rows[0].max_acc ? parseInt(maxRes.rows[0].max_acc) : 1000000000;
        const accountNumber = String(currentMax + 1);

        await pool.query(
            'INSERT INTO customers (name, phone, email, credit_limit, account_number, status, created_by) VALUES ($1, $2, $3, $4, $5, $6, $7)',
            [name, phone, email, limit, accountNumber, status || 'Active', req.user.id]
        );
        await logActivity(req, 'CREATE_CUSTOMER', { name, accountNumber });
        res.json({ success: true, accountNumber });
    } catch (err) {
        console.error('Error creating customer:', err);
        res.status(500).json({ message: 'Error creating customer', error: err.message });
    }
});

app.post('/api/customers/:id/payment', authenticateToken, async (req, res) => {
    const { id } = req.params;
    const amount = Number(req.body.amount);
    const userId = req.user.id;
    if (!Number.isFinite(amount) || amount <= 0) {
        return res.status(400).json({ message: 'Payment amount must be greater than zero' });
    }

    const client = await pool.connect();
    try {
        await client.query('BEGIN');

        // Update Balance and get new balance
        const custRes = await client.query(
            'UPDATE customers SET current_balance = current_balance - $1 WHERE id = $2 RETURNING current_balance',
            [amount, id]
        );
        const newBalance = custRes.rows[0].current_balance;

        // Record Payment for Statement
        await client.query(
            'INSERT INTO customer_payments (customer_id, amount, recorded_by) VALUES ($1, $2, $3)',
            [id, amount, userId]
        );

        // Add to Ledger (Part 2)
        await client.query(
            `INSERT INTO customer_ledger (customer_id, date, description, type, credit, balance) 
             VALUES ($1, NOW(), 'Payment Received', 'PAYMENT', $2, $3)`,
            [id, amount, newBalance]
        );

        await client.query('COMMIT');
        await logActivity(req, 'CUSTOMER_DEBT_PAYMENT', { customerId: id, amount });
        res.json({ success: true });
    } catch (err) {
        await client.query('ROLLBACK');
        res.status(500).json({ message: 'Error processing payment' });
    } finally {
        client.release();
    }
});

app.get('/api/customers/:id', authenticateToken, async (req, res) => {
    try {
        const result = await pool.query('SELECT * FROM customers WHERE id = $1 AND deleted_at IS NULL', [req.params.id]);
        if (result.rows.length === 0) return res.status(404).json({ message: 'Customer not found' });
        res.json(result.rows[0]);
    } catch (err) { res.status(500).json({ message: 'Server error' }); }
});

app.put('/api/customers/:id', authenticateToken, async (req, res) => {
    const { id } = req.params;
    const { name, phone, email, creditLimit } = req.body;

    try {
        const currentRes = await pool.query('SELECT * FROM customers WHERE id = $1 AND deleted_at IS NULL', [id]);
        if (currentRes.rows.length === 0) return res.status(404).json({ message: 'Customer not found' });

        const current = currentRes.rows[0];
        const newName = name || current.name;
        const newPhone = phone || current.phone;
        const newEmail = email || current.email;

        let message = 'Customer updated successfully';
        let newLimit = current.credit_limit;

        // Handle Credit Limit Change
        if (creditLimit !== undefined && parseFloat(creditLimit) !== parseFloat(current.credit_limit)) {
            if (req.user.role === 'ceo' || req.user.role === 'admin') {
                // Direct update for CEO/Admin
                newLimit = parseFloat(creditLimit);
                await pool.query('UPDATE customers SET name = $1, phone = $2, email = $3, credit_limit = $4, pending_credit_limit = NULL WHERE id = $5', [newName, newPhone, newEmail, newLimit, id]);
            } else {
                // Request approval for others
                await pool.query('UPDATE customers SET name = $1, phone = $2, email = $3, pending_credit_limit = $4 WHERE id = $5', [newName, newPhone, newEmail, parseFloat(creditLimit), id]);
                message = 'Credit limit increase requested. Sent to CEO for approval.';
            }
        } else {
            await pool.query('UPDATE customers SET name = $1, phone = $2, email = $3 WHERE id = $4', [newName, newPhone, newEmail, id]);
        }

        await logActivity(req, 'UPDATE_CUSTOMER', { id, creditLimit: newLimit });
        res.json({ success: true, message });
    } catch (err) { res.status(500).json({ message: 'Error updating customer' }); }
});

app.delete('/api/customers/:id', authenticateToken, async (req, res) => {
    const { id } = req.params;
    const client = await pool.connect();
    try {
        // Soft delete: customer hidden from frontend; all payments, ledger & transaction history retained
        const result = await client.query(
            'UPDATE customers SET deleted_at = NOW() WHERE id = $1 AND deleted_at IS NULL RETURNING id',
            [id]
        );

        if (result.rows.length === 0) {
            await client.query('ROLLBACK');
            return res.status(404).json({ message: 'Customer not found' });
        }

        await client.query('COMMIT');
        await logActivity(req, 'SOFT_DELETE_CUSTOMER', { id });
        res.json({ success: true, message: 'Customer hidden (payment history & records retained for compliance)' });
    } catch (err) {
        await client.query('ROLLBACK');
        console.error('Error deleting customer:', err);
        res.status(500).json({ message: 'Error deleting customer: ' + err.message });
    } finally {
        client.release();
    }
});

async function getCustomerStatementData(customerId, month, year) {
    const now = new Date();
    const targetYear = year || now.getFullYear();
    const targetMonth = month || (now.getMonth() + 1); // 1-12

    const startDate = `${targetYear}-${targetMonth}-01`;
    // Calculate end date (last day of the month)
    const endDate = new Date(targetYear, targetMonth, 0).toISOString().split('T')[0];

    // Get Customer
    const custRes = await pool.query('SELECT * FROM customers WHERE id = $1 AND deleted_at IS NULL', [customerId]);
    if (custRes.rows.length === 0) throw new Error('Customer not found');
    const customer = custRes.rows[0];

    // Get Purchases (Credit Transactions)
    const purchasesRes = await pool.query(`
        SELECT id, receipt_number, total_amount, created_at, items 
        FROM transactions 
        WHERE customer_id = $1 AND payment_method = 'credit' 
        AND created_at >= $2::date AND created_at <= ($3::date + INTERVAL '1 day')
        ORDER BY created_at ASC
    `, [customerId, startDate, endDate]);

    // Get Payments
    const paymentsRes = await pool.query(`
        SELECT id, amount, payment_date 
        FROM customer_payments 
        WHERE customer_id = $1 
        AND payment_date >= $2::date AND payment_date <= ($3::date + INTERVAL '1 day')
        ORDER BY payment_date ASC
    `, [customerId, startDate, endDate]);

    return { customer, purchases: purchasesRes.rows, payments: paymentsRes.rows, period: { month: targetMonth, year: targetYear } };
}

app.get('/api/customers/:id/statement', authenticateToken, async (req, res) => {
    try {
        const data = await getCustomerStatementData(req.params.id, req.query.month, req.query.year);
        res.json(data);
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: err.message || 'Error generating statement' });
    }
});

// New endpoint for detailed statement data (with transaction-level debit/credit/balance)
app.get('/api/customers/:id/statement-data', authenticateToken, async (req, res) => {
    try {
        const customerId = req.params.id;
        const month = req.query.month || new Date().getMonth() + 1;
        const year = req.query.year || new Date().getFullYear();

        const startDate = `${year}-${String(month).padStart(2, '0')}-01`;
        const endDate = new Date(year, month, 0).toISOString().split('T')[0];

        // Get Customer
        const custRes = await pool.query('SELECT * FROM customers WHERE id = $1 AND deleted_at IS NULL', [customerId]);
        if (custRes.rows.length === 0) {
            return res.status(404).json({ message: 'Customer not found' });
        }
        const customer = custRes.rows[0];

        // Get opening balance - all credit purchases minus all payments before this month
        const prevMonthEnd = new Date(year, month - 1, 0).toISOString().split('T')[0];
        const prevBalanceRes = await pool.query(`
            SELECT COALESCE(SUM(debit - credit), 0) as balance 
            FROM customer_ledger 
            WHERE customer_id = $1 AND date <= $2::date
        `, [customerId, prevMonthEnd]);

        const openingBalance = parseFloat(prevBalanceRes.rows[0].balance || 0);

        // Get all transactions for the month from Ledger
        const transactionsRes = await pool.query(`
            SELECT * FROM customer_ledger 
            WHERE customer_id = $1 
            AND date >= $2::date AND date < ($3::date + INTERVAL '1 day')
            ORDER BY date ASC
        `, [customerId, startDate, endDate]);

        // Calculate running balance
        let runningBalance = openingBalance;
        const transactions = transactionsRes.rows.map(t => {
            const debit = parseFloat(t.debit) || 0;
            const credit = parseFloat(t.credit) || 0;
            runningBalance += debit - credit;
            return {
                date: t.date,
                description: t.description,
                debit: debit,
                credit: credit,
                balance: runningBalance
            };
        });

        const closingBalance = runningBalance;

        res.json({
            customer: {
                id: customer.id,
                name: customer.name,
                phone: customer.phone,
                email: customer.email
            },
            openingBalance,
            transactions,
            closingBalance,
            period: { month: parseInt(month), year: parseInt(year) }
        });
    } catch (err) {
        console.error('Error fetching statement data:', err);
        res.status(500).json({ message: err.message || 'Error fetching statement data' });
    }
});

app.post('/api/customers/:id/email-statement', authenticateToken, async (req, res) => {
    try {
        const customerId = req.params.id;
        let { month, year, pdfData: clientPdf } = req.body;

        // Validate and default month/year
        if (!month || !year) {
            const now = new Date();
            month = month || now.getMonth() + 1;
            year = year || now.getFullYear();
        }

        // Validate month and year ranges
        month = parseInt(month);
        year = parseInt(year);

        if (isNaN(month) || month < 1 || month > 12) {
            return res.status(400).json({ message: 'Invalid month. Please provide month between 1 and 12' });
        }

        if (isNaN(year) || year < 2020 || year > new Date().getFullYear() + 1) {
            return res.status(400).json({ message: 'Invalid year' });
        }


        // Calculate month name (needed for PDF and email)
        const monthName = new Date(year, month - 1).toLocaleString('default', { month: 'long' });

        // Get detailed statement data for PDF
        const startDate = `${year}-${String(month).padStart(2, '0')}-01`;
        const endDate = new Date(year, month, 0).toISOString().split('T')[0];

        // Get Customer
        const custRes = await pool.query('SELECT * FROM customers WHERE id = $1 AND deleted_at IS NULL', [customerId]);
        if (custRes.rows.length === 0) {
            return res.status(404).json({ message: 'Customer not found' });
        }
        const customer = custRes.rows[0];
        const customerName = customer.name;

        if (!customer.email) return res.status(400).json({ message: 'Customer has no email address' });

        // Use current balance for "Amount Used" display (all-time debt)
        const amountUsed = parseFloat(customer.current_balance || 0);

        let pdfData;

        // Always use server-side PDF generation for accuracy
        {

            // 1. REBUILD LEDGER FOR THIS CUSTOMER inside a transaction
            // Wrapped in BEGIN/COMMIT so a crash between DELETE and INSERT can't wipe the ledger
            const ledgerClient = await pool.connect();
            try {
                await ledgerClient.query('BEGIN');

                await ledgerClient.query('DELETE FROM customer_ledger WHERE customer_id = $1', [customerId]);

                // Insert Sales (Credit Transactions)
                await ledgerClient.query(`
                    INSERT INTO customer_ledger (customer_id, date, description, type, debit, credit, transaction_id)
                    SELECT customer_id, created_at, COALESCE(receipt_number, 'TRX') || ' (Sale)', 'SALE', total_amount, 0, id
                    FROM transactions 
                    WHERE customer_id = $1 AND status = 'completed'
                `, [customerId]);

                // Insert Payments
                await ledgerClient.query(`
                    INSERT INTO customer_ledger (customer_id, date, description, type, debit, credit)
                    SELECT customer_id, payment_date, 'Payment Received', 'PAYMENT', 0, amount 
                    FROM customer_payments 
                    WHERE customer_id = $1
                `, [customerId]);

                await ledgerClient.query('COMMIT');
            } catch (ledgerErr) {
                await ledgerClient.query('ROLLBACK');
                throw new Error('Failed to rebuild customer ledger: ' + ledgerErr.message);
            } finally {
                ledgerClient.release();
            }

            // 2. CALCULATE OPENING BALANCE
            // Sum of all activity BEFORE the start date
            const openBalRes = await pool.query(`
                SELECT COALESCE(SUM(debit - credit), 0) as balance 
                FROM customer_ledger 
                WHERE customer_id = $1 AND date < $2::date
            `, [customerId, startDate]);
            const openingBalance = parseFloat(openBalRes.rows[0].balance || 0);

            // 3. FETCH STATEMENT TRANSACTIONS
            // Get ledger entries for the month, joined with transactions to get item details
            const ledgerRes = await pool.query(`
                SELECT cl.*, t.items
                FROM customer_ledger cl
                LEFT JOIN transactions t ON cl.transaction_id = t.id
                WHERE cl.customer_id = $1 
                AND cl.date >= $2::date AND cl.date <= $3::date::date + INTERVAL '1 day' - INTERVAL '1 second'
                ORDER BY cl.date ASC, cl.id ASC
            `, [customerId, startDate, endDate]);


            // Fetch VAT rate from system settings
            let vatRate = 0.0; // Default VAT rate
            try {
                const vatRes = await pool.query('SELECT vat_rate FROM system_settings WHERE branch_id = 1 LIMIT 1');
                if (vatRes.rows.length > 0) {
                    vatRate = parseFloat(vatRes.rows[0].vat_rate);
                }
            } catch (e) {
                console.warn('Could not fetch VAT rate, using default 15%');
            }

            // Generate PDF with password protection
            const pdfPromise = new Promise((resolve, reject) => {
                try {
                    const pdfBuffer = [];

                    const doc = new PDFDocument({
                        size: 'A4',
                        margin: 50,
                        permissions: {
                            printing: 'highResolution',
                            modifying: false,
                            copying: false
                        }
                    });

                    // Collect PDF output
                    doc.on('data', (chunk) => pdfBuffer.push(chunk));
                    doc.on('end', () => {
                        resolve(Buffer.concat(pdfBuffer));
                    });

                    doc.on('error', (err) => {
                        reject(err);
                    });

                    // ===== BUILD PDF =====

                    // Header
                    doc.fontSize(18).font('Helvetica-Bold').fillColor('#1a2a6c').text('CUSTOMER STATEMENT', { align: 'center' });
                    doc.fontSize(11).font('Helvetica').fillColor('#666').text(`${monthName} ${year}`, { align: 'center' });
                    doc.moveDown(0.5);

                    // Account Details Section
                    doc.fontSize(11).font('Helvetica-Bold').fillColor('#1a2a6c').text('ACCOUNT DETAILS', { underline: true });
                    doc.fontSize(9).font('Helvetica').fillColor('#000');

                    const creditAvailable = parseFloat(customer.credit_limit) - amountUsed;

                    const detailsBox = [
                        ['Customer Name:', customer.name],
                        ['Account Number:', customer.account_number || `#${customer.id}`],
                        ['Phone Number:', customer.phone || 'N/A'],
                        ['Statement Date:', new Date().toLocaleDateString('en-GB', { day: '2-digit', month: '2-digit', year: 'numeric' })]
                    ];

                    detailsBox.forEach(([label, value]) => {
                        doc.text(`${label} ${value}`);
                    });
                    doc.moveDown(0.5);

                    // Summary Box with credit information
                    const summaryY = doc.y;
                    doc.rect(50, summaryY, 495, 85).stroke('#1a2a6c');

                    doc.fontSize(10).font('Helvetica-Bold').fillColor('#fff').rect(50, summaryY, 495, 20).fill('#1a2a6c');
                    doc.fillColor('#fff').text('ACCOUNT SUMMARY', 60, summaryY + 3);

                    doc.fontSize(9).font('Helvetica').fillColor('#000').text(`Credit Limit`, 60, summaryY + 25);
                    doc.fontSize(10).font('Helvetica-Bold').text(`GHS ${parseFloat(customer.credit_limit).toFixed(2)}`, 280, summaryY + 25);

                    doc.fontSize(9).font('Helvetica').text(`Amount Owed`, 60, summaryY + 40);
                    doc.fontSize(10).font('Helvetica-Bold').fillColor('#c62828').text(`GHS ${amountUsed.toFixed(2)}`, 280, summaryY + 40);

                    doc.fontSize(9).font('Helvetica').fillColor('#000').text(`Available Credit`, 60, summaryY + 55);
                    doc.fontSize(10).font('Helvetica-Bold').fillColor('#27ae60').text(`GHS ${creditAvailable.toFixed(2)}`, 280, summaryY + 55);

                    doc.fillColor('#000');
                    doc.y = summaryY + 90;
                    doc.moveDown(0.3);

                    // Item-based Table Header
                    const tableY = doc.y;
                    const tableX = 50;
                    const pageWidth = doc.page.width - 100;

                    // International Statement Title - aligned to the left
                    doc.fontSize(13).font('Helvetica-Bold').fillColor('#1a2a6c').text('STATEMENT OF PURCHASES', tableX, tableY, { width: pageWidth, align: 'left' });
                    doc.moveDown(0.4);

                    doc.rect(tableX, tableY, pageWidth, 18).fill('#1a2a6c');

                    // Table Headers - International style
                    doc.fontSize(9).font('Helvetica-Bold').fillColor('#fff');
                    doc.text('Date', tableX + 5, tableY + 2, { width: 60 });
                    doc.text('Item Description', tableX + 70, tableY + 2, { width: 210 });
                    doc.text('Qty', tableX + 290, tableY + 2, { width: 40, align: 'center' });
                    doc.text('Amount', tableX + 340, tableY + 2, { width: 80, align: 'right' });

                    doc.y = tableY + 20;

                    // Collect all items from all transactions for clean display
                    let allItems = [];
                    let totalAmount = 0;

                    // 1. Add Opening Balance Row if exists
                    if (Math.abs(openingBalance) > 0.01) {
                        allItems.push({
                            date: '',
                            name: 'Opening Balance (Previous Debt)',
                            qty: '-',
                            total: openingBalance,
                            isBold: true
                        });
                        totalAmount += openingBalance;
                    }

                    ledgerRes.rows.forEach((t) => {
                        const txnDate = new Date(t.date); // Ledger date
                        const formattedDate = txnDate.toLocaleDateString('en-GB', { day: '2-digit', month: '2-digit', year: '2-digit' });

                        if (t.type === 'PAYMENT') {
                            // Handle Payments
                            const amount = parseFloat(t.credit);
                            allItems.push({
                                date: formattedDate,
                                name: 'Payment Received',
                                qty: '-',
                                total: -amount, // Negative to reduce debt
                                isPayment: true
                            });
                            totalAmount -= amount;
                        } else if (t.type === 'SALE') {
                            let itemsArray = t.items;
                            if (typeof t.items === 'string') {
                                try {
                                    itemsArray = JSON.parse(t.items);
                                } catch (e) {
                                    itemsArray = [];
                                }
                            }

                            if (Array.isArray(itemsArray) && itemsArray.length > 0) {
                                itemsArray.forEach((item) => {
                                    const qty = parseFloat(item.quantity || item.qty || 0);
                                    const price = parseFloat(item.price || item.unit_price || 0);
                                    const subtotal = qty * price;
                                    // Calculate tax on the item (VAT is typically added on top)
                                    const taxAmount = subtotal * (vatRate / 100);
                                    const itemTotal = subtotal + taxAmount;
                                    totalAmount += itemTotal;

                                    allItems.push({
                                        date: formattedDate,
                                        name: item.name || item.product_name || 'Item',
                                        qty: qty,
                                        price: price,
                                        subtotal: subtotal,
                                        tax: taxAmount,
                                        total: itemTotal
                                    });
                                });
                            } else {
                                // Fallback for transactions with no items (Legacy/Manual)
                                const txnTotal = parseFloat(t.debit || 0);
                                totalAmount += txnTotal;
                                allItems.push({
                                    date: formattedDate,
                                    name: t.description || 'Transaction (No details)',
                                    qty: '-',
                                    total: txnTotal,
                                    isBold: false
                                });
                            }
                        }
                    });

                    // Display all items in clean international format
                    doc.fontSize(8).font('Helvetica').fillColor('#000');
                    let rowIdx = 0;

                    allItems.forEach((item) => {
                        if (doc.y > 700) {
                            doc.addPage();
                        }

                        const rowBg = rowIdx % 2 === 0 ? '#ffffff' : '#f8f8f8';
                        const itemY = doc.y;

                        doc.fillColor(rowBg).rect(tableX, itemY, pageWidth, 16).fill();
                        doc.rect(tableX, itemY, pageWidth, 16).stroke('#e8e8e8');

                        doc.fillColor(item.isPayment ? '#27ae60' : '#000').fontSize(8).font(item.isBold ? 'Helvetica-Bold' : 'Helvetica');
                        doc.text(item.date, tableX + 5, itemY + 3, { width: 60 });
                        doc.text(item.name.substring(0, 45), tableX + 70, itemY + 3, { width: 210 });
                        doc.text(item.qty.toString(), tableX + 290, itemY + 3, { width: 40, align: 'center' });

                        doc.fillColor('#1a2a6c').font('Helvetica-Bold');
                        if (item.isPayment) doc.fillColor('#27ae60'); // Green for payments
                        doc.text(`GHS ${Math.abs(item.total).toFixed(2)} ${item.isPayment ? '(CR)' : ''}`, tableX + 340, itemY + 3, { width: 80, align: 'right' });

                        doc.y = itemY + 17;
                        rowIdx++;
                    });

                    // Total Summary Row
                    if (doc.y > 680) {
                        doc.addPage();
                    }
                    const totalY = doc.y;
                    doc.fillColor('#1a2a6c').rect(tableX, totalY, pageWidth, 20).fill();
                    doc.fillColor('#fff').fontSize(9).font('Helvetica-Bold');
                    doc.text('CLOSING BALANCE', tableX + 5, totalY + 2, { width: 325 });
                    doc.fontSize(11).text(`GHS ${totalAmount.toFixed(2)}`, tableX + 340, totalY + 2, { width: 80, align: 'right' });

                    doc.y = totalY + 30;
                    doc.moveDown(0.5);

                    // Footer
                    doc.fontSize(9).font('Helvetica').fillColor('#1a2a6c').text('Thank you for your business.', { align: 'center' });
                    doc.fontSize(8).fillColor('#999').text('For account enquiries, please contact us at accounts@footprint.com', { align: 'center' });

                    doc.end();
                } catch (err) {
                    reject(err);
                }
            });

            // Wait for PDF to be generated
            pdfData = await pdfPromise;
        }

        // Prepare email with PDF attachment
        const settingsInfo = (await pool.query('SELECT store_name, phone FROM system_settings ORDER BY branch_id ASC LIMIT 1').catch(() => ({ rows: [] }))).rows[0] || {};
        const brandName = settingsInfo.store_name || 'Novelty The Sparrow';
        const brandPhone = settingsInfo.phone || '';
        const brandEmail = process.env.ADMIN_EMAIL || process.env.SMTP_USER || '';

        const transporter = nodemailer.createTransport({
            host: process.env.SMTP_HOST,
            port: Number(process.env.SMTP_PORT) || 587,
            secure: process.env.SMTP_SECURE === 'true',
            auth: { user: process.env.SMTP_USER, pass: process.env.SMTP_PASS }
        });


        const emailHtml = `
            <div style="font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Arial, sans-serif; line-height: 1.6; color: #14161b; max-width: 600px;">
                <div style="background: linear-gradient(135deg, #182888, #0f1a5c); padding: 28px; border-radius: 10px 10px 0 0; color: white; text-align: center;">
                    <h1 style="margin: 0; font-size: 24px; letter-spacing: 0.5px;">${brandName.toUpperCase()}</h1>
                    <p style="margin: 8px 0 0 0; font-size: 14px; opacity: 0.9;">Account Statement</p>
                </div>
                
                <div style="background: #f9fafb; padding: 30px; border-radius: 0 0 10px 10px; border: 1px solid #e5e7eb; border-top: none;">
                    <p style="font-size: 14px; margin-bottom: 20px;">Dear <strong>${customer.name}</strong>,</p>
                    
                    <p style="font-size: 14px; margin-bottom: 20px;">
                        Please find attached your account statement for <strong style="color: #182888;">${monthName} ${year}</strong>.
                    </p>
                    
                    <div style="background: white; padding: 20px; border: 1px solid #e5e7eb; margin: 20px 0; border-radius: 6px;">
                        <div style="display: flex; justify-content: space-between; margin-bottom: 15px;">
                            <span style="font-size: 13px; color: #666;">Credit Limit:</span>
                            <span style="font-size: 14px; font-weight: bold;">GHS ${parseFloat(customer.credit_limit).toFixed(2)}</span>
                        </div>
                        <div style="display: flex; justify-content: space-between; margin-bottom: 15px;">
                            <span style="font-size: 13px; color: #666;">Amount Used:</span>
                            <span style="font-size: 14px; font-weight: bold; color: #182888;">GHS ${amountUsed.toFixed(2)}</span>
                        </div>
                        <div style="display: flex; justify-content: space-between;">
                            <span style="font-size: 13px; color: #666;">Available Credit:</span>
                            <span style="font-size: 14px; font-weight: bold; color: #0d7441;">GHS ${(parseFloat(customer.credit_limit) - amountUsed).toFixed(2)}</span>
                        </div>
                    </div>
                    
                    <p style="font-size: 13px; color: #666; margin: 25px 0 15px 0;">
                        If you have any questions regarding your statement or account, please don't hesitate to contact us.
                    </p>
                    
                    <p style="font-size: 13px; color: #666; margin: 15px 0;">
                        <strong>Contact Us:</strong><br>
                        ${brandPhone ? `Phone: ${brandPhone}<br>` : ''}
                        ${brandEmail ? `Email: ${brandEmail}` : ''}
                    </p>
                    
                    <p style="font-size: 12px; color: #999; margin-top: 30px; border-top: 1px solid #eee; padding-top: 20px;">
                        This is an automated message. Please do not reply to this email.<br>
                        &copy; 2026 ${brandName}. All rights reserved.
                    </p>
                </div>
            </div>
        `;

        const mailOptions = {
            from: `"${brandName} Accounts" <${brandEmail}>`,
            to: customer.email,
            subject: `Account Statement - ${monthName} ${year}`,
            html: emailHtml,
            attachments: [{
                filename: `Statement_${monthName}_${year}_${customer.name.replace(/\s+/g, '_')}.pdf`,
                content: pdfData,
                contentType: 'application/pdf'
            }]
        };

        const info = await transporter.sendMail(mailOptions);

        await logActivity(req, 'EMAIL_STATEMENT', { customerId: req.params.id, month, year, messageId: info.messageId });
        res.json({
            success: true,
            message: 'Statement emailed successfully to ' + customer.email,
            details: {
                recipient: customer.email,
                month: monthName,
                year: year,
                messageId: info.messageId
            }
        });
    } catch (err) {
        console.error('❌ Email Statement Error:', err.message);
        console.error('Stack:', err.stack);

        // Provide specific error messages
        let errorMessage = 'Error sending statement: ' + err.message;
        let errorCode = 'STATEMENT_ERROR';

        if (err.message.includes('SMTP') || err.message.includes('connect')) {
            errorMessage = 'Email configuration error. Please check SMTP settings.';
            errorCode = 'SMTP_CONFIG_ERROR';
        } else if (err.message.includes('Authentication')) {
            errorMessage = 'Email authentication failed. Please check SMTP credentials.';
            errorCode = 'SMTP_AUTH_ERROR';
        } else if (err.message.includes('Customer not found')) {
            errorMessage = 'Customer not found';
            errorCode = 'CUSTOMER_NOT_FOUND';
        } else if (err.message.includes('no email')) {
            errorMessage = 'Customer does not have an email address on file';
            errorCode = 'NO_CUSTOMER_EMAIL';
        }

        res.status(500).json({
            success: false,
            message: errorMessage,
            code: errorCode,
            details: process.env.NODE_ENV === 'development' ? err.message : undefined
        });
    }
});
};
