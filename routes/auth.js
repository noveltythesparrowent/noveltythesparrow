/** Routes: auth. */
const passwords = require('../passwords');
module.exports = (app, { JWT_SECRET, MIN_PASSWORD, authenticateToken, bcrypt, body, crypto, jwt, logActivity, loginLimiter, passwordResetLimiter, path, pool, security, tokenBlacklist, validPassword }) => {
// Sign-in replies carry who you are, without the signature that would make it a usable key
const forBrowser = token => token.replace(/[^.]+$/, 'cookie');

// Session Revocation Endpoint
app.post('/api/auth/revoke', authenticateToken, (req, res) => {
    const authHeader = req.headers['authorization'];
    const token = authHeader && authHeader.split(' ')[1];
    if (token) tokenBlacklist.add(token);
    if (req.session) {
        req.session.destroy(() => {});
    }
    res.json({ success: true, message: 'Session revoked successfully' });
});

// Explicitly serve HTML pages with role authorization guards
app.get('/login', (req, res) => {
    res.sendFile(path.join(require('path').join(__dirname, '..'), 'login.html'));
});

// Login Route
app.post('/login', loginLimiter, [
    // Staff sign in with their email or their username
    body('email').isString().trim().isLength({ min: 1, max: 255 }),
    body('password').isLength({ min: 6 })
], security.validateInput, async (req, res) => {
    const { email, password } = req.body;

    try {
        // Find user by email, or by username when there is no @ (case-insensitive), with branch/store and tenant
        const byUsername = !String(email).includes('@');
        const userResult = await pool.query(
            `SELECT id, name, email, password, role, store_id, store_location, status, tenant_id FROM users
             WHERE ${byUsername ? 'LOWER(username)' : 'LOWER(email)'} = LOWER($1) AND deleted_at IS NULL`,
            [String(email).trim()]
        );

        if (userResult.rows.length === 0) {
            // Check company_users fallback
            const companyRes = await pool.query(
                'SELECT id, company_id, company_name, email, password, contact_person, phone, address, status, tenant_id FROM company_users WHERE LOWER(email) = LOWER($1)',
                [email]
            );
            if (companyRes.rows.length > 0) {
                const compUser = companyRes.rows[0];
                if (compUser.status !== 'Active') {
                    return res.status(403).json({ success: false, message: 'Company account is inactive.' });
                }
                const validPass = await bcrypt.compare(password, compUser.password);
                if (validPass) {
                    req.session.companyUser = {
                        id: compUser.id,
                        company_id: compUser.company_id,
                        company_name: compUser.company_name,
                        email: compUser.email,
                        role: 'company',
                        type: 'company',
                        store_id: compUser.id + 1000,
                        tenant_id: compUser.tenant_id || 1
                    };
                    const token = forBrowser(jwt.sign(req.session.companyUser, JWT_SECRET, { expiresIn: '8h' }));
                    return res.json({
                        success: true,
                        message: 'Login successful',
                        user: req.session.companyUser,
                        token,
                        redirectTo: '/company-portal'
                    });
                }
            }
            await logActivity(req, 'LOGIN_FAILED', { email: String(req.body.email || '').slice(0, 100) });
            return res.status(401).json({
                success: false,
                message: 'Invalid credentials'
            });
        }

        const user = userResult.rows[0];

        // Check if user is active
        if (user.status !== 'Active') {
            return res.status(403).json({
                success: false,
                message: 'Account is inactive. Please contact administrator.'
            });
        }

        // Verify password (bcrypt, or the old POS's hash for accounts brought over from it)
        const validPassword = await passwords.verify(password, user.password);
        if (!validPassword) {
            await logActivity(req, 'LOGIN_FAILED', { email: String(req.body.email || '').slice(0, 100) });
            return res.status(401).json({
                success: false,
                message: 'Invalid credentials'
            });
        }
        await passwords.upgrade(pool, user.id, password, user.password).catch(e => console.error('Password upgrade failed:', e.message));

        // Normalize role to lowercase for internal processing
        const normalizedRole = user.role.toLowerCase();

        // Set session
        req.session.user = {
            id: user.id,
            email: user.email,
            name: user.name,
            role: normalizedRole,
            tenant_id: user.tenant_id || 1,
            store_id: user.store_id || (['admin', 'ceo', 'manager'].includes(normalizedRole) ? 1 : null), // Ensure High-level users have a default store context
            store_location: user.store_location || (['admin', 'ceo', 'manager'].includes(normalizedRole) ? (process.env.MAIN_BRANCH_LOCATION || 'Amasaman') : null) // Ensure High-level users have a default view context
        };

        // Log Login Activity
        await logActivity(req, 'LOGIN', { email: user.email, role: user.role });

        // Generate JWT Token
        const token = forBrowser(jwt.sign(req.session.user, JWT_SECRET, { expiresIn: '8h' }));

        // Set redirect path based on role
        const userRole = user.role.toLowerCase();
        let redirectTo = '/open-shift';
        if (userRole === 'admin' || userRole === 'manager') redirectTo = '/dashboard';
        if (userRole === 'ceo') redirectTo = '/ceo-portal';
        if (userRole === 'warehouse') redirectTo = '/warehouse';

        // Check for active shift for cashiers to prevent flash
        if (userRole === 'cashier' || userRole === 'teller') {
            const activeShift = await pool.query('SELECT id FROM shifts WHERE user_id = $1 AND end_time IS NULL', [user.id]);
            if (activeShift.rows.length > 0) {
                redirectTo = '/pos';
            }
        }

        res.json({
            success: true,
            token: token,
            redirectTo: redirectTo.replace(/^\//, ''),
            user: {
                id: user.id,
                email: user.email,
                name: user.name,
                role: user.role,
                store_id: user.store_id,
                store_location: user.store_location
            }
        });

    } catch (error) {
        console.error('Login error:', error);
        res.status(500).json({ success: false, message: 'An error occurred during login' });
    }
});

// Session Check Endpoint
app.get('/api/session', authenticateToken, async (req, res) => {
    if (req.user) {
        // The till needs to know whether this shop may sell below zero (branches.allow_negative_stock).
        // Admins and CEOs sell from the main shop, so they follow its setting.
        let canSellNegative = true;
        try {
            const admin = req.user.role === 'admin' || req.user.role === 'ceo';
            const shop = (await pool.query(
                admin
                    ? `SELECT is_main, to_jsonb(branches) -> 'allow_negative_stock' AS allow_negative FROM branches WHERE deleted_at IS NULL ORDER BY is_main DESC NULLS LAST, id LIMIT 1`
                    : `SELECT is_main, to_jsonb(branches) -> 'allow_negative_stock' AS allow_negative FROM branches WHERE (id = $1 OR name = $2) AND deleted_at IS NULL ORDER BY (name = $2) DESC LIMIT 1`,
                admin ? [] : [req.user.store_id || null, req.user.store_location || null])).rows[0];
            if (shop) canSellNegative = typeof shop.allow_negative === 'boolean' ? shop.allow_negative : shop.is_main === true;
        } catch { }
        res.json({ user: { ...req.user, can_sell_negative: canSellNegative } });
    } else {
        res.status(401).json({ message: 'Not authenticated' });
    }
});

// Logout Endpoint
app.post('/api/logout', async (req, res) => {
    await logActivity(req, 'LOGOUT');
    req.session.destroy((err) => {
        if (err) {
            return res.status(500).json({ message: 'Could not log out' });
        }
        res.clearCookie('pos.sid');
        res.json({ message: 'Logged out successfully' });
    });
});

// Company Login Endpoint
app.post('/api/company/login', [
    body('email').isEmail(),
    body('password').isLength({ min: 6 })
], security.validateInput, async (req, res) => {
    const { email, password } = req.body;

    try {
        // Find company user by email
        const userResult = await pool.query(
            'SELECT id, company_name, email, password, contact_person, phone, address, status FROM company_users WHERE LOWER(email) = LOWER($1)',
            [email]
        );

        if (userResult.rows.length === 0) {
            await logActivity(req, 'LOGIN_FAILED', { email: String(req.body.email || '').slice(0, 100) });
            return res.status(401).json({
                success: false,
                message: 'Invalid credentials'
            });
        }

        const user = userResult.rows[0];

        // Check if user is active
        if (user.status !== 'Active') {
            return res.status(403).json({
                success: false,
                message: 'Account is inactive. Please contact administrator.'
            });
        }

        // Verify password (bcrypt, or the old POS's hash for accounts brought over from it)
        const validPassword = await passwords.verify(password, user.password);
        if (!validPassword) {
            await logActivity(req, 'LOGIN_FAILED', { email: String(req.body.email || '').slice(0, 100) });
            return res.status(401).json({
                success: false,
                message: 'Invalid credentials'
            });
        }
        await passwords.upgrade(pool, user.id, password, user.password).catch(e => console.error('Password upgrade failed:', e.message));

        // Set company session
        req.session.companyUser = {
            id: user.id,
            email: user.email,
            company_name: user.company_name,
            contact_person: user.contact_person,
            phone: user.phone,
            address: user.address,
            store_id: user.id + 1000, // Use a unique offset to avoid collision with physical branches
            role: 'company',
            type: 'company'
        };

        // Generate JWT Token
        const token = forBrowser(jwt.sign(req.session.companyUser, JWT_SECRET, { expiresIn: '8h' }));

        res.json({
            success: true,
            token: token,
            user: {
                id: user.id,
                email: user.email,
                company_name: user.company_name,
                contact_person: user.contact_person,
                phone: user.phone,
                address: user.address,
                store_id: user.id + 1000,
                role: 'company',
                type: 'company'
            }
        });

    } catch (error) {
        console.error('Company login error:', error);
        res.status(500).json({ success: false, message: 'An error occurred during login' });
    }
});

// Company Session Check Endpoint
app.get('/api/company/session', (req, res) => {
    if (req.session.companyUser) {
        res.json({ user: req.session.companyUser });
    } else {
        res.status(401).json({ message: 'Not authenticated' });
    }
});

// Company Logout Endpoint
app.post('/api/company/logout', async (req, res) => {
    req.session.destroy((err) => {
        if (err) {
            return res.status(500).json({ message: 'Could not log out' });
        }
        res.clearCookie('pos.sid');
        res.json({ message: 'Logged out successfully' });
    });
});

// Reset Password Route (after email confirmation - supports staff users and B2B company_users)
app.post('/api/reset-password', passwordResetLimiter, async (req, res) => {
    const token = typeof req.body?.token === 'string' ? req.body.token.trim()
        : (typeof req.query?.token === 'string' ? req.query.token.trim() : '');
    const rawPassword = req.body?.newPassword ?? req.body?.password;

    if (!token) {
        return res.status(400).json({ message: 'Invalid or missing reset link. Please request a new one.' });
    }
    if (!validPassword(rawPassword)) {
        return res.status(400).json({ message: `Password must be at least ${MIN_PASSWORD} characters long.` });
    }

    try {
        // Hash the token from the user to compare with the stored hashed token
        const hashedToken = crypto.createHash('sha256').update(token).digest('hex');

        // 1. Validate token and expiry in users, falling back to company_users
        let targetTable = 'users';
        let accountRes = await pool.query(
            'SELECT id FROM users WHERE reset_token = $1 AND reset_token_expiry > NOW() AND deleted_at IS NULL',
            [hashedToken]
        );

        if (accountRes.rows.length === 0) {
            accountRes = await pool.query(
                'SELECT id FROM company_users WHERE reset_token = $1 AND reset_token_expiry > NOW()',
                [hashedToken]
            );
            targetTable = 'company_users';
        }

        if (accountRes.rows.length === 0) {
            return res.status(400).json({ message: 'Invalid or expired reset link. Please try again.' });
        }

        const userId = accountRes.rows[0].id;

        // 2. Hash new password
        const salt = await bcrypt.genSalt(10);
        const hashedPassword = await bcrypt.hash(rawPassword, salt);

        // 3. Update password and clear reset token fields
        await pool.query(
            `UPDATE ${targetTable} SET password = $1, reset_token = NULL, reset_token_expiry = NULL WHERE id = $2`,
            [hashedPassword, userId]
        );

        // Log activity
        await logActivity({ user: { id: targetTable === 'users' ? userId : null } }, 'PASSWORD_RESET_CONFIRMED', { userId, accountType: targetTable });

        res.json({ success: true, message: 'Password has been reset successfully.' });

    } catch (error) {
        console.error('Password reset confirmation error:', error);
        res.status(500).json({ message: 'Error resetting password. Please try again.' });
    }
});
};
