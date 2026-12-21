require('dotenv').config({ path: require('path').join(__dirname, '.env') });

// Handle unhandled promise rejections & uncaught exceptions at the VERY TOP
process.on('unhandledRejection', (err) => {
    console.error('CRITICAL: Unhandled Rejection:', err);
    console.error('Stack:', err?.stack || 'No stack trace');
    // Keep server running - just log the error
});

process.on('uncaughtException', (err) => {
    console.error('CRITICAL: Uncaught Exception:', err);
    console.error('Stack:', err?.stack || 'No stack trace');
    // Keep server running - just log the error
});

const express = require('express');
const cors = require('cors');
const { Pool } = require('pg');
const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');
const nodemailer = require('nodemailer');
const PDFDocument = require('pdfkit');
const JWT_SECRET = process.env.JWT_SECRET;
if (!JWT_SECRET) throw new Error('FATAL: JWT_SECRET environment variable is not set. Server cannot start.');
const SESSION_SECRET = process.env.SESSION_SECRET;
if (!SESSION_SECRET) throw new Error('FATAL: SESSION_SECRET environment variable is not set. Server cannot start.');
const path = require('path');
const axios = require('axios');
const { randomUUID: uuidv4 } = require('crypto');
const https = require('https');
const session = require('express-session');
const pgSession = require('connect-pg-simple')(session);
const helmet = require('helmet');
const rateLimit = require('express-rate-limit');
const { body, validationResult } = require('express-validator');
const crypto = require('crypto');
const security = require('./security');
const serveBrowserFiles = require('./static-files');
const verifyAuditTrail = require('./audit-verify');
const sales = require('./sales');
const warehouse = require('./warehouse');
const company = require('./company');
const insights = require('./insights');
const reports = require('./reports');
const { isAllowed, stampActor, ADMINS } = require('./permissions');
const { createTenantIsolation } = require('./tenant-isolation');
const { createUserAccess, canAssign, canManage, isSelf, validPassword, MIN_PASSWORD } = require('./user-access');
const multer = require('multer');
const xlsx = require('xlsx');
const { AsyncLocalStorage } = require('async_hooks');

// SaaS RLS Wrapper Context Tracking
const tenantContext = new AsyncLocalStorage();
const faviconPath = path.join(__dirname, 'logo.png');

const app = express();
// Behind Vercel's proxy: needed to know a request arrived over HTTPS
app.set('trust proxy', 1);
const compression = require('compression');
app.use(compression());
// Override port 5000 to 5001 to avoid macOS AirPlay conflict
const port = (process.env.PORT && process.env.PORT !== '5000') ? process.env.PORT : 5008;

// Configure Multer for memory storage (handling file uploads)
const upload = multer({ storage: multer.memoryStorage() });

// Serve favicon
app.get('/favicon.ico', (req, res) => {
    res.sendFile(faviconPath);
});

// Database connection
let pool;
try {
    const connStr = process.env.DATABASE_URL;

    // Enable SSL for production environments or if connecting to a Supabase URL
    const isProduction = process.env.NODE_ENV === 'production';
    const isSupabase = connStr && (
        connStr.includes('supabase.co') ||
        connStr.includes('supabase.com') ||
        connStr.includes('sslmode=require')
    );
    // DB_SSL=false for a database without SSL (SmarterASP/site4now); DB_SSL=true forces it on
    const sslSetting = String(process.env.DB_SSL || '').trim().toLowerCase();
    const ssl = sslSetting === 'false' ? false
        : (sslSetting === 'true' || isProduction || isSupabase) ? { rejectUnauthorized: false } : false;

    if (process.env.PGHOST || process.env.PGUSER || process.env.PGPASSWORD || process.env.PGDATABASE) {
        const poolConfig = {
            host: process.env.PGHOST || 'localhost',
            user: process.env.PGUSER || undefined,
            password: process.env.PGPASSWORD || undefined,
            database: process.env.PGDATABASE || undefined,
            port: process.env.PGPORT ? parseInt(process.env.PGPORT) : undefined,
            ssl,
            max: Number(process.env.DB_POOL_MAX) || (process.env.VERCEL ? 5 : 25),
            // Enforced by the app, not sent on connect: PgBouncer (SmarterASP/site4now, port 6432) refuses
            // a connection that asks for statement_timeout ("unsupported startup parameter")
            query_timeout: 15000,
            idleTimeoutMillis: 30000,
            connectionTimeoutMillis: 10000
        };
        console.log('Using individual PG env vars for connection (masked).');
        pool = new Pool(poolConfig);
    } else if (connStr) {
        // Supabase Pooler (Port 6543) requires prepare_threshold=0 to avoid "prepared statement" errors
        // We also strip sslmode from the string to ensure our explicit ssl config object works
        let cleanConnStr = connStr.replace(/sslmode=[^&]*/g, '')
            .replace(/\?&/, '?')
            .replace(/&&/g, '&')
            .replace(/[?&]$/, '');

        if (cleanConnStr.includes(':6543')) {
            const separator = cleanConnStr.includes('?') ? '&' : '?';
            if (!cleanConnStr.includes('prepare_threshold')) {
                cleanConnStr += `${separator}prepare_threshold=0`;
            }
        }

        try {
            console.log('Using DATABASE_URL (masked):', cleanConnStr.replace(/:(.*)@/, ':*****@'));
        } catch (e) { console.log('Using DATABASE_URL (masked)'); }
        pool = new Pool({ 
            connectionString: cleanConnStr, 
            ssl,
            max: Number(process.env.DB_POOL_MAX) || (process.env.VERCEL ? 5 : (cleanConnStr.includes(':6543') ? 20 : 12)),
            // Enforced by the app, not sent on connect: PgBouncer (SmarterASP/site4now, port 6432) refuses
            // a connection that asks for statement_timeout ("unsupported startup parameter")
            query_timeout: 15000,
            // Serverless instances freeze between requests: drop idle connections early and keep live ones alive,
            // so the first request after a pause is not handed a connection the database already closed
            idleTimeoutMillis: 10000,
            keepAlive: true,
            keepAliveInitialDelayMillis: 5000,
            connectionTimeoutMillis: 8000
        });
    } else {
        throw new Error('No database configuration found in environment. Set DATABASE_URL or PGHOST/PGUSER/PGPASSWORD/PGDATABASE.');
    }

    // CRITICAL: Listen for pool errors to prevent Node.js from crashing silently
    pool.on('error', (err) => {
        console.error('DATABASE POOL ERROR:', err);
    });
} catch (err) {
    console.error('Postgres pool init error:', err && err.message ? err.message : err);
    throw err;
}

// Every checkout is scoped to the signed-in user's business (see tenant-isolation.js)
const tenantIsolation = createTenantIsolation();
const originalPoolConnect = pool.connect.bind(pool);
pool.connect = async function() {
    const ctx = tenantContext.getStore();
    const client = await originalPoolConnect();
    try {
        await tenantIsolation.apply(client, ctx ? ctx.tenantId : null);
    } catch (err) {
        client.release(err);
        throw err;
    }
    return client;
};

// Direct pool.query wrapper
const originalPoolQuery = pool.query.bind(pool);
const deadConnection = e => !!e && (/Connection terminated|ECONNRESET|EPIPE|ETIMEDOUT|timeout exceeded when trying to connect|connection error|Client has encountered/i.test(String(e.message)) || ['57P01', '08006', '08003', '08001'].includes(e.code));
pool.query = async function(...args) {
    for (let attempt = 0; ; attempt++) {
        let client, sent = false;
        try {
            client = await pool.connect();
            sent = true;
            const result = await client.query(...args);
            client.release();
            return result;
        } catch (err) {
            if (client) client.release(deadConnection(err) ? err : undefined); // a dead connection is thrown away, not reused
            // Try once more with a fresh connection when nothing was sent yet, or when the statement only reads
            const sql = typeof args[0] === 'string' ? args[0] : (args[0] && args[0].text) || '';
            const reads = /^\s*(select|with)\b/i.test(sql);
            if (attempt === 0 && deadConnection(err) && (!sent || reads)) continue;
            throw err;
        }
    }
};

// Audit Logging Helper
async function logActivity(req, action, details = {}) {
    try {
        const userId = req.user?.id || req.session?.user?.id || null;
        const ip = req.headers?.['x-forwarded-for'] || req.socket?.remoteAddress || '0.0.0.0';
        if (req.user?.type === 'company' || (!req.user && !req.session?.user && req.session?.companyUser)) details = { ...details, account: 'company' };
        await pool.query(
            'INSERT INTO activity_logs (user_id, action, details, ip_address) VALUES ($1, $2, $3, $4)',
            [userId, action, details, ip]  // Don't stringify for JSONB column
        );
    } catch (err) {
        console.error('Audit Log Error:', err.message);
    }
}

// Helper to resolve stock for a branch with exact, case-insensitive, and fuzzy alias matching (consistent with CEO portal)
// Dashboard low / out of stock counts, kept 30 seconds per tenant and shop (they read every product)
const lowStockCache = new Map();

function resolveBranchStockFromLevels(levels, candidates) {
    if (!levels) return 0;
    let levelsObj = levels;
    if (typeof levels === 'string') {
        try { levelsObj = JSON.parse(levels || '{}'); } catch(e) { return 0; }
    }
    if (typeof levelsObj !== 'object' || levelsObj === null) return 0;

    const candList = (Array.isArray(candidates) ? candidates : [candidates]).filter(Boolean);
    if (candList.length === 0) return 0;

    const keys = Object.keys(levelsObj);
    if (keys.length === 0) return 0;

    let stockVal = null;

    for (const cand of candList) {
        if (!cand) continue;
        const candTrim = String(cand).trim();
        const candLower = candTrim.toLowerCase();

        // 1. Exact match
        let key = keys.find(k => k === candTrim);
        // 2. Case-insensitive exact match
        if (!key) key = keys.find(k => k.trim().toLowerCase() === candLower);
        // 3. Substring/fuzzy fallback (e.g. 'Novelty The Sparrow Ent Dzorwulu' <-> 'Dzorwulu')
        if (!key) key = keys.find(k => {
            const kl = k.trim().toLowerCase();
            return kl.includes(candLower) || candLower.includes(kl);
        });

        if (key !== undefined && levelsObj[key] !== undefined && levelsObj[key] !== null) {
            const val = Number(levelsObj[key]);
            if (!isNaN(val)) {
                if (stockVal === null) {
                    stockVal = val;
                } else if (stockVal === 0 && val !== 0) {
                    stockVal = val;
                } else if (val < 0) {
                    stockVal = val; // Prioritize negative stock
                } else if (val > stockVal && stockVal >= 0) {
                    stockVal = val;
                }
            }
        }
    }

    return stockVal !== null ? stockVal : 0;
}

const { initDb, lockAuditTrail } = require('./routes/schema')({ pool });
initDb().then(() => company.setup(pool)).then(() => tenantIsolation.setup(pool)).then(lockAuditTrail);
console.log('initDb() called');

// Security middleware
app.use(security.securityHeaders);
app.use(security.limiter);
// Shop and customer data is never kept by the browser or anything between
app.use(['/api', '/transactions/'], (req, res, next) => { res.set('Cache-Control', 'no-store'); next(); });

// Tighter dedicated limiter for the login endpoint (10 attempts / 15 min per IP)
const loginLimiter = require('express-rate-limit')({
    windowMs: 15 * 60 * 1000,
    max: 10,
    message: { success: false, message: 'Too many login attempts. Please wait 15 minutes and try again.' },
    standardHeaders: true,
    legacyHeaders: false
});

// Session configuration
const sessionConfig = {
    store: new pgSession({
        pool: pool,
        tableName: 'user_sessions',
        createTableIfMissing: true,
        disableTouch: true, // a sign-in lasts one working day; no need to write to the database on every request
        ttl: 24 * 60 * 60 // 24 hours in seconds
    }),
    secret: SESSION_SECRET,
    resave: false,
    saveUninitialized: false,
    cookie: {
        secure: 'auto', // HTTPS-only whenever the request came over HTTPS
        httpOnly: true,
        sameSite: 'lax', // never sent with another site's form posts
        maxAge: 8 * 60 * 60 * 1000, // one working day
        // Only set domain explicitly if COOKIE_DOMAIN env var is provided
        ...(process.env.COOKIE_DOMAIN ? { domain: process.env.COOKIE_DOMAIN } : {})
    },
    name: 'pos.sid' // Custom session cookie name
};

// Initialize session middleware
app.use(session(sessionConfig));

// CORS configuration
const corsOptions = {
    // In production without CORS_ORIGIN set, allow all origins (Vercel handles routing)
    origin: process.env.CORS_ORIGIN
        ? process.env.CORS_ORIGIN.split(',')
        : (process.env.NODE_ENV === 'production' ? true : 'http://localhost:3000'),
    credentials: true,
    optionsSuccessStatus: 200,
    methods: ['GET', 'POST', 'PUT', 'DELETE', 'OPTIONS'],
    allowedHeaders: ['Content-Type', 'Authorization', 'X-CSRF-Token']
};

app.use(cors(corsOptions));
app.options(/.*/, cors(corsOptions)); // Enable pre-flight for all routes

// Body parser middleware
app.use(express.json({ limit: '50mb' })); // Limit JSON body size to allow PDF attachments
app.use(express.urlencoded({ extended: true, limit: '50mb' }));

// Enterprise Token Blacklist & Session Revocation
const tokenBlacklist = new Set();
setInterval(() => {
    if (tokenBlacklist.size > 20000) tokenBlacklist.clear();
}, 6 * 60 * 60 * 1000);

// Middleware to verify JWT token or Session (Hybrid approach)
// Cashiers sell; what the shop paid for an item is not theirs to see
const hideCosts = (req, res, next) => {
    if (!['cashier', 'teller'].includes(req.user.role)) return next();
    const send = res.json.bind(res);
    res.json = body => send(JSON.parse(JSON.stringify(body ?? null, (key, value) => key === 'cost_price' || key === 'cost' || key === 'base_cost_price' ? undefined : value)));
    next();
};

const authenticateToken = (req, res, next) => {
    const authHeader = req.headers['authorization'];
    let token = authHeader && authHeader.split(' ')[1]; // Bearer <token>

    if (token === 'null' || token === 'undefined') token = null;
    
    // Helper to evaluate SaaS tenant boundaries securely before passing to API logic
    const enforceSaaSBoundary = (userPayload) => {
        if (!userPayload) return res.status(401).json({ message: 'Not authenticated' });
        
        if (userPayload.role) userPayload.role = userPayload.role.toLowerCase();
        req.user = userPayload;

        // req.route.path is the matched pattern, so letter case or slashes cannot dodge it
        if (!isAllowed(userPayload.role, req.method, req.route.path)) {
            return res.status(403).json({ message: 'Unauthorized' });
        }
        stampActor(req.body, userPayload.id);

        const tenantId = userPayload.tenant_id ? userPayload.tenant_id.toString() : '1';
            
        // Engulf the remaining endpoint execution inside the Postgres RLS interceptor
        tenantContext.run({ tenantId }, () => next());
    };

    if (token && token.endsWith('.cookie') && !tokenBlacklist.has(token)) {
        // The browser holds only a description of who is signed in; the proof is the HttpOnly session cookie
        let claim = {};
        try { claim = JSON.parse(Buffer.from(token.split('.')[1], 'base64url')); } catch { }
        const who = claim.type === 'company' ? req.session?.companyUser : req.session?.user;
        if (!who || who.id !== claim.id) return res.status(401).json({ message: 'Please log in again.' });
        enforceSaaSBoundary({ ...who });
    } else if (token) {
        return res.status(401).json({ message: 'Please log in again.' });
    } else if (req.session && req.session.user) {
        enforceSaaSBoundary(req.session.user);
    } else if (req.session && req.session.companyUser) {
        enforceSaaSBoundary(req.session.companyUser);
    } else {
        res.status(401).json({ message: 'Not authenticated' });
    }
};

// Guessing the manager override code must be slow
const overrideLimiter = rateLimit({
    windowMs: 15 * 60 * 1000,
    max: 30,
    skip: req => !req.path.includes('verify-auth-code') && !req.body?.overrideCode,
    message: { message: 'Too many attempts. Try again later.' }
});

// Root Route - Redirect to login
app.get('/', (req, res) => {
    res.redirect('/login');
});

// Normalize multiple slashes and redirect .html requests to clean canonical routes
app.use((req, res, next) => {
    let cleanPath = req.path.replace(/\/+/g, '/');
    if (cleanPath.endsWith('.html')) {
        cleanPath = cleanPath.slice(0, -5);
    }
    if (cleanPath.length > 1 && cleanPath.endsWith('/')) {
        cleanPath = cleanPath.slice(0, -1);
    }
    if (cleanPath !== req.path) {
        const query = req.url.slice(req.path.length);
        return res.redirect(301, cleanPath + query);
    }
    next();
});

// Server-side Route Guard Middleware for HTML page endpoints (Defense-in-depth)
const PAGE_ROLES = {
    CEO_ONLY: ['ceo', 'admin'],
    LEADERSHIP: ['ceo', 'admin', 'manager', 'store_manager', 'company', 'business_client'],
    MANAGERS: ['admin', 'manager', 'store_manager'],
    STAFF_ALL: ['admin', 'manager', 'store_manager', 'cashier', 'teller'],
    COMPANY: ['company', 'business_client'],
    MANAGERS_AND_CEO: ['ceo', 'admin', 'manager', 'store_manager'],
    WAREHOUSE: ['admin', 'ceo', 'manager', 'store_manager', 'warehouse'],
    ALL_USERS: ['warehouse', 'ceo', 'admin', 'manager', 'store_manager', 'cashier', 'teller', 'company', 'business_client']
};

const guardPageRoute = (allowedRoles, htmlFile) => (req, res) => {
    const sessionUser = req.session && (req.session.user || req.session.companyUser);
    if (sessionUser && sessionUser.role) {
        const role = (sessionUser.role || '').toLowerCase();
        if (Array.isArray(allowedRoles) && !allowedRoles.includes(role)) {
            // Unauthorized access attempt: Destroy session and redirect to /login
            if (req.session) {
                req.session.destroy(() => {});
            }
            return res.redirect('/login?unauthorized=true');
        }
    }
    res.sendFile(path.join(__dirname, htmlFile));
};

app.get('/forgot-password', (req, res) => {
    res.sendFile(path.join(__dirname, 'forgot-password.html'));
});
app.get('/reset-password', (req, res) => {
    res.sendFile(path.join(__dirname, 'reset-password.html'));
});
app.get('/help', (req, res) => {
    res.sendFile(path.join(__dirname, 'help.html'));
});
app.get('/privacy', (req, res) => {
    res.sendFile(path.join(__dirname, 'privacy.html'));
});
app.get('/terms', (req, res) => {
    res.sendFile(path.join(__dirname, 'terms.html'));
});

// CEO & Admin Portal + Shared Leadership Config
app.get('/ceo-portal', guardPageRoute(PAGE_ROLES.CEO_ONLY, 'ceo-portal.html'));
app.get('/tax-management', guardPageRoute(PAGE_ROLES.LEADERSHIP, 'tax-management.html'));
app.get('/settings', guardPageRoute(PAGE_ROLES.LEADERSHIP, 'settings.html'));
app.get('/locations', guardPageRoute(PAGE_ROLES.LEADERSHIP, 'locations.html'));

// Management & Executive Portals
app.get('/dashboard', guardPageRoute(PAGE_ROLES.MANAGERS, 'dashboard.html'));
// The business portal has no price page; this one is the managers' company accounts screen
app.get('/company-pricing', guardPageRoute([...PAGE_ROLES.MANAGERS_AND_CEO], 'company-pricing.html'));
app.get('/day-report', guardPageRoute(PAGE_ROLES.MANAGERS_AND_CEO, 'day-report.html'));
app.get('/analytics', guardPageRoute(PAGE_ROLES.MANAGERS_AND_CEO, 'analytics.html'));

app.get('/reports', guardPageRoute(PAGE_ROLES.MANAGERS, 'reports.html'));

app.get('/profitability', guardPageRoute(PAGE_ROLES.MANAGERS, 'profitability.html'));
app.get('/bulk-upload', guardPageRoute(PAGE_ROLES.MANAGERS, 'bulk-upload.html'));

app.get('/credit-customers', guardPageRoute(PAGE_ROLES.MANAGERS, 'credit-customers.html'));
app.get('/purchase-orders', guardPageRoute(PAGE_ROLES.MANAGERS, 'purchase-orders.html'));
app.get('/suppliers', guardPageRoute(PAGE_ROLES.MANAGERS, 'suppliers.html'));

// POS & Staff Operations
app.get('/pos', guardPageRoute(PAGE_ROLES.STAFF_ALL, 'pos.html'));
app.get('/pos-register', guardPageRoute(PAGE_ROLES.MANAGERS, 'pos-register.html'));
app.get('/open-shift', guardPageRoute(PAGE_ROLES.STAFF_ALL, 'open-shift.html'));
app.get('/close-shift', guardPageRoute(PAGE_ROLES.STAFF_ALL, 'close-shift.html'));
app.get('/payment', guardPageRoute(PAGE_ROLES.STAFF_ALL, 'payment.html'));
app.get('/receipt', guardPageRoute(PAGE_ROLES.STAFF_ALL, 'receipt.html'));
app.get('/customers', guardPageRoute(PAGE_ROLES.STAFF_ALL, 'customers.html'));
app.get('/customer-display', guardPageRoute(PAGE_ROLES.STAFF_ALL, 'customer-display.html'));

// Corporate B2B Client Portal
app.get('/company-portal', guardPageRoute(PAGE_ROLES.COMPANY, 'company-portal.html'));

// Profile & Account
app.get('/profile', guardPageRoute(PAGE_ROLES.ALL_USERS, 'profile.html'));

// Rate limit password reset requests & confirmations
const passwordResetLimiter = rateLimit({
    windowMs: 15 * 60 * 1000,
    max: 10,
    message: { message: 'Too many password reset attempts. Please try again in 15 minutes.' }
});

// Forgot Password Endpoint (supports both staff users and B2B company_users)
app.post('/forgot-password', passwordResetLimiter, async (req, res) => {
    const email = typeof req.body?.email === 'string' ? req.body.email.trim() : '';
    if (!email || !email.includes('@')) {
        return res.status(400).json({ message: 'Please enter a valid email address.' });
    }
    try {
        let account = null;
        let targetTable = 'users';

        const userResult = await pool.query(
            'SELECT id, email, name FROM users WHERE LOWER(email) = LOWER($1) AND deleted_at IS NULL',
            [email]
        );
        if (userResult.rows.length > 0) {
            account = userResult.rows[0];
        } else {
            const compResult = await pool.query(
                'SELECT id, email, COALESCE(contact_person, company_name, email) AS name FROM company_users WHERE LOWER(email) = LOWER($1)',
                [email]
            );
            if (compResult.rows.length > 0) {
                account = compResult.rows[0];
                targetTable = 'company_users';
            }
        }

        if (!account) {
            // Prevent email enumeration
            console.log(`Password reset attempt for non-existent user: ${email}`);
            return res.json({
                success: true,
                message: 'If an account with this email exists, a password reset link has been sent.'
            });
        }

        // Generate unique reset token
        const resetToken = crypto.randomBytes(32).toString('hex');
        const hashedToken = crypto.createHash('sha256').update(resetToken).digest('hex');

        const baseUrl = (process.env.BASE_URL || `http://localhost:${port}`).replace(/\/+$/, '');
        const resetLink = `${baseUrl}/reset-password?token=${resetToken}`;

        // Store the hashed token and expiry in the matching account table
        const expiry = new Date(Date.now() + 3600000); // Token expires in 1 hour
        await pool.query(
            `UPDATE ${targetTable} SET reset_token = $1, reset_token_expiry = $2 WHERE id = $3`,
            [hashedToken, expiry, account.id]
        );

        // Nodemailer setup
        const transporter = nodemailer.createTransport({
            host: process.env.SMTP_HOST,
            port: Number(process.env.SMTP_PORT) || 587,
            secure: process.env.SMTP_SECURE === 'true',
            auth: {
                user: process.env.SMTP_USER,
                pass: process.env.SMTP_PASS
            }
        });

        const safeName = String(account.name || 'there').replace(/[<>]/g, '');
        const mailOptions = {
            from: `"Novelty The Sparrow" <${process.env.ADMIN_EMAIL || process.env.SMTP_USER}>`,
            to: account.email,
            subject: 'Reset Your Novelty The Sparrow Password',
            html: `
                <div style="font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Arial, sans-serif; color: #14161b; max-width: 540px; margin: 0 auto; line-height: 1.6;">
                    <div style="background: #7a0a14; color: #ffffff; padding: 22px 26px; border-radius: 10px 10px 0 0;">
                        <h2 style="margin: 0; font-size: 20px; font-weight: 700;">Novelty The Sparrow</h2>
                    </div>
                    <div style="background: #ffffff; border: 1px solid #e5e7eb; border-top: none; padding: 26px; border-radius: 0 0 10px 10px;">
                        <p style="margin-top: 0;">Hello ${safeName},</p>
                        <p>You requested a password reset for your <strong>Novelty The Sparrow</strong> account.</p>
                        <p>Click the button below to set a new password. This link expires in 1 hour:</p>
                        <p style="margin: 24px 0;">
                            <a href="${resetLink}" style="background-color: #7a0a14; color: #ffffff; padding: 12px 22px; text-decoration: none; border-radius: 8px; font-weight: 600; display: inline-block;">Reset Password</a>
                        </p>
                        <p style="font-size: 13px; color: #6b7280;">If you did not request a password reset, you can safely ignore this email.</p>
                        <p style="margin-bottom: 0; font-size: 13px; color: #6b7280;">&mdash; Novelty The Sparrow</p>
                    </div>
                </div>
            `
        };

        await transporter.sendMail(mailOptions);

        res.json({
            success: true,
            message: 'If an account with this email exists, a password reset link has been sent.'
        });

    } catch (error) {
        console.error('Forgot password error:', error);
        res.status(500).json({ message: 'An error occurred while processing your request' });
    }
});

// Routes

// ============ COMPANY PROFILE ENDPOINTS ============

// ============ USER MANAGEMENT ENDPOINTS ============

// Get all users
// `pool` is looked up per call so the tenant-aware pool.query wrapper applies
const { requireUserManager, loadTarget } = createUserAccess({ query: (...args) => pool.query(...args) });

// Update Password (Self)
app.post('/api/update-password', authenticateToken, async (req, res) => {
    if (!req.user) return res.status(401).json({ message: 'Not authenticated' });

    const { currentPassword, newPassword } = req.body;

    try {
        const result = await pool.query('SELECT password FROM users WHERE id = $1', [req.user.id]);
        if (result.rows.length === 0) return res.status(404).json({ message: 'User not found' });

        const valid = await require('./passwords').verify(currentPassword, result.rows[0].password);
        if (!valid) return res.status(400).json({ message: 'Incorrect current password' });

        const salt = await bcrypt.genSalt(10);
        const hash = await bcrypt.hash(newPassword, salt);

        await pool.query('UPDATE users SET password = $1 WHERE id = $2', [hash, req.user.id]);
        await logActivity(req, 'UPDATE_PASSWORD_SELF');
        res.json({ success: true, message: 'Password updated successfully' });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// Dashboard Data Endpoint
app.get('/api/dashboard', authenticateToken, async (req, res) => {
    if (!req.user || (req.user.role !== 'admin' && req.user.role !== 'manager' && req.user.role !== 'ceo')) {
        return res.status(403).json({ message: 'Unauthorized' });
    }

    try {
        // Fetch fresh user info from DB to ensure we have the latest store assignment
        const userRes = await pool.query('SELECT store_id, store_location FROM users WHERE id = $1', [req.user.id]);
        const dbUser = userRes.rows[0];

        const user = req.user;
        const storeLocation = dbUser?.store_location || user.store_location;

        // Filter parameters
        let locationFilter = "AND t.tenant_id = $" + (storeLocation ? "2" : "1");
        let queryParams = storeLocation ? [storeLocation, req.user.tenant_id] : [req.user.tenant_id];

        if (storeLocation) {
            locationFilter = "AND t.store_location = $1 AND t.tenant_id = $2";
        }

        let recentWhere = "WHERE LOWER(t.status) = 'completed' AND t.is_return = FALSE AND t.tenant_id = $" + (storeLocation ? "2" : "1");
        let recentParams = storeLocation ? [storeLocation, req.user.tenant_id] : [req.user.tenant_id];
        if (storeLocation) {
            recentWhere += " AND t.store_location = $1";
        }

        let cashierWhere = "AND t.tenant_id = $" + (storeLocation ? "2" : "1");
        if (storeLocation) {
            cashierWhere += " AND t.store_location = $1";
        }

        const [salesRes, txnsRes, stockData, recentRes, cashierRes] = await Promise.all([
            pool.query(
                `SELECT COALESCE(SUM(
                    CASE WHEN t.is_return THEN -1 ELSE 1 END * 
                    (SELECT COALESCE(SUM((item->>'qty')::numeric * (item->>'price')::numeric), 0) FROM jsonb_array_elements(t.items) as item)
                 ), 0) as total 
                 FROM transactions t WHERE LOWER(t.status) = 'completed' AND t.created_at >= CURRENT_DATE ${locationFilter}`,
                queryParams
            ),
            pool.query(
                `SELECT COUNT(*) as count FROM transactions t WHERE LOWER(t.status) = 'completed' AND t.is_return = FALSE AND t.created_at >= CURRENT_DATE ${locationFilter}`,
                queryParams
            ),
            (async () => {
                const cacheKey = `${req.user.tenant_id}|${storeLocation || ''}`;
                const hit = lowStockCache.get(cacheKey);
                if (hit && Date.now() - hit.at < 30000) return hit.value;
                let lowStockCount = 0;
                let outOfStockCount = 0;
                if (storeLocation) {
                    const [branchLookup, productsRes] = await Promise.all([
                        pool.query('SELECT name, location FROM branches WHERE name = $1 OR location = $1 LIMIT 1', [storeLocation]),
                        pool.query('SELECT stock_levels, reorder_level FROM products WHERE tenant_id = $1 AND deleted_at IS NULL', [req.user.tenant_id])
                    ]);
                    const branchRow = branchLookup.rows[0];
                    const candidates = [storeLocation, branchRow?.name, branchRow?.location].filter(Boolean);
                    for (const product of productsRes.rows) {
                        const branchStock = resolveBranchStockFromLevels(product.stock_levels, candidates);
                        const reorder = product.reorder_level ?? 10;
                        if (branchStock <= 0) outOfStockCount++;
                        else if (branchStock <= reorder) lowStockCount++;
                    }
                } else {
                    const stockRes = await pool.query(
                        `WITH BranchTotals AS (
                            SELECT 
                                COALESCE((
                                    SELECT SUM(CAST(value AS INTEGER)) 
                                    FROM jsonb_each_text(COALESCE(stock_levels, '{}'))
                                ), COALESCE(stock, 0)) as total_stock,
                                COALESCE(reorder_level, 10) as target_reorder
                            FROM products 
                            WHERE tenant_id = $1 AND deleted_at IS NULL
                         )
                         SELECT 
                            SUM(CASE WHEN total_stock <= 0 THEN 1 ELSE 0 END) as out_of_stock,
                            SUM(CASE WHEN total_stock > 0 AND total_stock <= target_reorder THEN 1 ELSE 0 END) as low_stock
                         FROM BranchTotals`,
                        [req.user.tenant_id]
                    );
                    outOfStockCount = parseInt(stockRes.rows[0].out_of_stock || 0);
                    lowStockCount = parseInt(stockRes.rows[0].low_stock || 0);
                }
                const value = { lowStockCount, outOfStockCount };
                lowStockCache.set(cacheKey, { at: Date.now(), value });
                return value;
            })(),
            pool.query(
                `SELECT t.*, 
                 (CASE WHEN t.is_return THEN -1 ELSE 1 END * 
                  (SELECT COALESCE(SUM((item->>'qty')::numeric * (item->>'price')::numeric), 0) FROM jsonb_array_elements(t.items) as item)
                 ) as total_amount,
                 CASE WHEN t.is_return THEN 'RETURN' ELSE 'SALE' END as type, u.name as cashier_name 
                 FROM transactions t 
                 LEFT JOIN users u ON t.user_id = u.id 
                 ${recentWhere}
                 ORDER BY t.created_at DESC LIMIT 5`,
                recentParams
            ),
            pool.query(
                `SELECT CONCAT(u.name, ' (@', u.username, ' - ', u.role, ')') as cashier, 
                        COUNT(t.id) as transaction_count, 
                        SUM(t.total_amount) as total_sales
                 FROM transactions t
                 LEFT JOIN users u ON t.user_id = u.id
                 WHERE LOWER(t.status) = 'completed' AND t.created_at >= CURRENT_DATE ${cashierWhere}
                 GROUP BY u.name, u.username, u.role
                 ORDER BY total_sales DESC LIMIT 5`,
                storeLocation ? [storeLocation, req.user.tenant_id] : [req.user.tenant_id]
            )
        ]);
        const { lowStockCount, outOfStockCount } = stockData;

        res.json({
            stats: {
                totalSales: parseFloat(salesRes.rows[0].total),
                totalTransactions: parseInt(txnsRes.rows[0].count),
                lowStockCount: lowStockCount,
                outOfStockCount: outOfStockCount
            },
            recentTransactions: recentRes.rows,
            cashierStats: cashierRes.rows,
            branch: storeLocation || 'All Branches'
        });
        await logActivity(req, 'VIEW_DASHBOARD');
    } catch (err) {
        console.error('Dashboard error:', err);
        res.status(500).json({ message: 'Server error' });
    }
});

// --- PRODUCT UPDATES (Consolidated & Fixed) ---

// --- ANALYTICS & YTD ---
app.get('/api/analytics/ytd/all', authenticateToken, async (req, res) => {
    try {
        const params = [];
        let store = '';
        if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.store_location) {
            params.push(req.user.store_location);
            store = ' AND t.store_location = $1';
        }
        // A number from a stored text value; anything that is not a number counts as 0
        const num = x => `(CASE WHEN (${x}) ~ '^\\s*-?[0-9]+(\\.[0-9]+)?\\s*$' THEN (${x})::numeric ELSE 0 END)`;
        // One row per sold line this year, worked out in the database (returns count as negative)
        const LINES = `
            WITH lines AS (
                SELECT t.created_at,
                    (CASE WHEN COALESCE(t.is_return, FALSE) THEN -1 ELSE 1 END) * trunc(${num("i->>'qty'")}) AS qty,
                    ${num("i->>'price'")} AS price,
                    i->>'barcode' AS barcode,
                    i->>'name' AS name
                FROM transactions t
                CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(t.items) = 'array' THEN t.items ELSE '[]'::jsonb END) AS i
                WHERE t.status = 'completed' AND t.created_at >= date_trunc('year', CURRENT_DATE)${store}
            )`;
        const [totals, months, products] = await Promise.all([
            pool.query(`${LINES} SELECT COALESCE(SUM(qty), 0) AS units, COALESCE(SUM(qty * price), 0) AS revenue FROM lines`, params),
            pool.query(`${LINES} SELECT EXTRACT(MONTH FROM created_at)::int AS m, SUM(qty) AS qty FROM lines GROUP BY m`, params),
            pool.query(`${LINES} SELECT barcode, MAX(name) AS name, SUM(qty) AS qty, SUM(qty * price) AS revenue FROM lines GROUP BY barcode ORDER BY revenue DESC`, params)
        ]);

        const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
        const monthlySales = {};
        MONTHS.forEach(m => monthlySales[m] = 0);
        months.rows.forEach(r => { monthlySales[MONTHS[r.m - 1]] = Number(r.qty); });

        const breakdown = products.rows.map(r => ({ name: r.name, barcode: r.barcode, qty: Number(r.qty), revenue: Number(r.revenue) }));
        res.json({
            totalUnits: Number(totals.rows[0].units),
            totalRevenue: Number(totals.rows[0].revenue),
            monthlySales,
            breakdown
        });
    } catch (err) { console.error(err); res.status(500).json({ message: 'Server error' }); }
});

app.get('/api/analytics/ytd/:barcode', authenticateToken, async (req, res) => {
    const { barcode } = req.params;
    try {
        let query = `
            SELECT items, created_at 
            FROM transactions 
            WHERE status = 'completed' AND created_at >= date_trunc('year', CURRENT_DATE)
        `;
        let params = [];

        if (req.user.role !== 'admin' && req.user.role !== 'ceo' && req.user.store_location) {
            query += ` AND store_location = $1`;
            params.push(req.user.store_location);
        }

        // Fetch all transactions for this year containing the product
        const result = await pool.query(query, params);

        let totalUnits = 0;
        let totalRevenue = 0;
        const monthlySales = {};

        // Initialize months for chart consistency
        const months = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
        months.forEach(m => monthlySales[m] = 0);

        let productName = '';

        result.rows.forEach(row => {
            const items = typeof row.items === 'string' ? JSON.parse(row.items) : row.items;
            const date = new Date(row.created_at);
            const month = date.toLocaleString('default', { month: 'short' });
            const isReturn = row.is_return || false;

            items.forEach(item => {
                if (item.barcode === barcode) {
                    const qty = isReturn ? -parseInt(item.qty) : parseInt(item.qty);
                    const price = parseFloat(item.price);
                    totalUnits += qty;
                    totalRevenue += qty * price;
                    if (monthlySales[month] !== undefined) monthlySales[month] += qty;
                    if (!productName) productName = item.name;
                }
            });
        });

        const breakdown = [{
            name: productName || 'Unknown',
            barcode: barcode,
            qty: totalUnits,
            revenue: totalRevenue
        }];

        res.json({ barcode, totalUnits, totalRevenue, monthlySales, breakdown });
    } catch (err) { console.error(err); res.status(500).json({ message: 'Server error' }); }
});

// --- BRANCH MAPPING ENDPOINT ---
app.get('/api/branch-mapping', authenticateToken, async (req, res) => {
    try {
        const userLocation = req.user.store_location;

        // Get all branches to find the matching one
        const branchesRes = await pool.query('SELECT id, name, location FROM branches WHERE deleted_at IS NULL');
        const branches = branchesRes.rows;

        // Try to find a match
        let mappedLocation = userLocation;

        // Check if user location matches any branch name or location
        const match = branches.find(b =>
            b.name === userLocation ||
            b.location === userLocation
        );

        if (match) {
            // Use the branch name for stock lookup (as stored in stock_levels JSON)
            mappedLocation = match.name;
        }

        res.json({
            originalLocation: userLocation,
            mappedLocation: mappedLocation,
            branches: branches.map(b => ({ id: b.id, name: b.name, location: b.location }))
        });
    } catch (err) {
        console.error(err);
        res.status(500).json({ message: 'Server error' });
    }
});

// ============ CEO PORTAL INTELLIGENCE ============

// ============ CEO: Aggregation endpoints (paged, branch-aware) ============

// Run sales work in one database transaction
async function inTransaction(work) {
    const client = await pool.connect();
    try {
        await client.query('BEGIN');
        const result = await work(client);
        await client.query('COMMIT');
        return result;
    } catch (err) {
        await client.query('ROLLBACK');
        throw err;
    } finally {
        client.release();
    }
}

// Create a sale or a return (prices and refunds are worked out in sales.js)
warehouse.register(app, { pool, authenticateToken, inTransaction, logActivity });
company.register(app, { pool, authenticateToken, inTransaction, logActivity });
insights.register(app, { pool, authenticateToken });
reports.register(app, { pool, authenticateToken, logActivity });

// ============ SYSTEM SETTINGS ENDPOINTS ============

// --- CREDIT AUTHORIZATION CODE ---

// ============ CUSTOMER MANAGEMENT ENDPOINTS ============

// --- CUSTOMER STATEMENTS & REPORTING ---

// ============ TAX MANAGEMENT (CEO Portal) ============

// ============ COMPANY PORTAL ENDPOINTS ============

// Only listed browser files are public (see static-files.js)
// One file per subject, in routes/
require('./routes/auth')(app, { JWT_SECRET, MIN_PASSWORD, authenticateToken, bcrypt, body, crypto, jwt, logActivity, loginLimiter, passwordResetLimiter, path, pool, security, tokenBlacklist, validPassword });
require('./routes/inventory')(app, { PAGE_ROLES, authenticateToken, company, guardPageRoute, hideCosts, inTransaction, logActivity, pool, resolveBranchStockFromLevels, upload, xlsx });
require('./routes/sales')(app, { PAGE_ROLES, authenticateToken, guardPageRoute, hideCosts, inTransaction, logActivity, overrideLimiter, pool, sales });
require('./routes/company')(app, { authenticateToken, bcrypt, logActivity, pool });
require('./routes/admin')(app, { MIN_PASSWORD, authenticateToken, bcrypt, canAssign, canManage, crypto, isSelf, loadTarget, logActivity, overrideLimiter, pool, requireUserManager, sales, validPassword, verifyAuditTrail });
require('./routes/purchasing')(app, { authenticateToken, logActivity, pool, warehouse });
require('./routes/executive')(app, { authenticateToken, logActivity, pool });
require('./routes/customers')(app, { ADMINS, PDFDocument, authenticateToken, logActivity, nodemailer, pool, tenantContext });

app.use(serveBrowserFiles(__dirname, { production: process.env.NODE_ENV === 'production' }));

// Handle 404 for API routes (prevents HTML response for API errors)
app.use('/api', (req, res) => {
    res.status(404).json({ message: 'API endpoint not found' });
});

// Error handling middleware - Must be last
app.use((err, req, res, next) => {
    console.error(err.stack);

    // Handle other errors
    res.status(500).json({
        success: false,
        message: process.env.NODE_ENV === 'development' ? err.message : 'Something went wrong!'
    });
});

// Trust proxy for local development (handles HTTPS from reverse proxies)
app.set('trust proxy', 1);

// Add middleware to handle protocol inconsistencies
app.use((req, res, next) => {
    // Allow both HTTP and HTTPS for local development
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', '*');
    res.setHeader('Access-Control-Allow-Headers', '*');
    next();
});

// In Vercel serverless environment, we don't call app.listen().
// We export the app and Vercel handles the HTTP layer.
// Locally, we start the server normally.
if (process.env.VERCEL) {
    // Vercel serverless — just export
    module.exports = app;
} else {
    const server = app.listen(port, '0.0.0.0', () => {
        console.log(`Server running on port ${port} (HTTP)`);
        console.log(`Environment: ${process.env.NODE_ENV || 'development'}`);
        console.log(`Server should stay running - press Ctrl+C to stop`);
    });

    // Keep the event loop alive with a heartbeat
    const heartbeat = setInterval(() => {}, 5000);

    server.on('close', () => {
        console.log('Server closed');
        clearInterval(heartbeat);
    });

    server.on('error', (err) => {
        console.error('Server error:', err);
    });

    module.exports = { app, pool };
}