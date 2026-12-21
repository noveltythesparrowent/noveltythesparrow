/**
 * Serves ONLY the browser files listed here. Everything else in the project
 * folder (server code, seed scripts, SQL, docs, node_modules, .env) is private.
 * The raw request path is matched exactly and never decoded, so encoded tricks
 * such as /server%2Ejs cannot reach a file. Add new pages/assets to these lists.
 */
const path = require('path');

const PAGES = [
    'bulk-upload', 'categories', 'ceo-portal', 'close-shift', 'company-portal',
    'credit-customers', 'customer-display', 'customers', 'dashboard', 'forgot-password',
    'help', 'inventory', 'locations', 'login', 'negative-stock', 'open-shift', 'payment',
    'pos-register', 'pos', 'privacy', 'profile', 'profitability', 'promotions',
    'purchase-orders', 'receipt', 'reports', 'reset-password', 'sales-dashboard',
    'settings', 'suppliers', 'tax-management', 'terms', 'transactions', 'warehouse', 'company-pricing', 'day-report', 'analytics', 'expenses'
];

const ASSETS = [
    // each page's own script and styling
    'company-portal.page.js', 'company-portal.page.css', 'inventory.page.js', 'inventory.page.css', 'pos.page.js', 'pos-2.page.js', 'settings.page.js', 'settings.page.css', 'dashboard.page.js', 'dashboard.page.css', 'ceo-portal.page.js', 'transactions.page.js', 'transactions.page.css', 'pos-register.page.js', 'pos-register.page.css', 'credit-customers.page.js', 'credit-customers.page.css', 'promotions.page.js', 'promotions.page.css', 'warehouse.page.js', 'sales-dashboard.page.js', 'sales-dashboard.page.css',
    'auth-guard.js', 'currency.js', 'instant-nav.js', 'offline-queue.js',
    'sw.js', 'telemetry-guard.js', 'sidebar.css', 'logo.png', 'logo-mark.png',
    'theme.css', 'fonts.css', 'brand.css', 'auth.css', 'login.css', 'auth-motion.js', 'pages.css', 'portals.css', 'sidebar-theme.css', 'pos.css', 'shell.js', 'table-export.js', 'company-ui.js', 'company-ui.css', 'finish.css', 'skeleton.js', 'ui.js', 'suite.css', 'fonts/jakarta-latin.woff2', 'fonts/jakarta-latin-ext.woff2',
    'qz-keys.js', 'receipt-print.js'
];

const PUBLIC_FILES = new Map([
    ...PAGES.map(page => [`/${page}`, `${page}.html`]),
    ...ASSETS.map(file => [`/${file}`, file])
]);

module.exports = (root, { production = false } = {}) => (req, res, next) => {
    if (req.method !== 'GET' && req.method !== 'HEAD') return next();

    const file = PUBLIC_FILES.get(req.path);
    if (!file) return next();

    const options = { maxAge: production ? '1d' : 0 };
    if (file.endsWith('.png')) options.headers = { 'Cache-Control': 'public, max-age=86400, immutable' };
    // Pages and code must never drift apart: a fresh script with a day-old page crashes on missing fields
    if (/\.(js|css|woff2|html)$/.test(file) && file !== 'sw.js') options.headers = { 'Cache-Control': 'public, max-age=0, s-maxage=60, must-revalidate' };
    if (options.headers) options.cacheControl = false;

    res.sendFile(path.join(root, file), options, err => { if (err) next(err); });
};
