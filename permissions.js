/**
 * One place that says who may call what. Applied to every signed-in request.
 * Keys are "METHOD /route/pattern" exactly as registered in server.js.
 *
 * - Writes are DENIED unless listed here. Add new write routes to this table.
 * - Company (B2B) logins may call only /api/company/* and the few routes below.
 * - Reads by staff are left to each route's own checks.
 */
const ADMINS = ['admin', 'ceo'];
const MANAGERS = [...ADMINS, 'manager', 'store_manager'];
const STAFF = [...MANAGERS, 'cashier', 'teller'];
const COMPANY = ['company', 'business_client'];
const WAREHOUSE = [...MANAGERS, 'warehouse'];
const ANYONE = [...STAFF, ...COMPANY, 'warehouse'];

const WRITES = {};
const allow = (roles, ...routes) => routes.forEach(r => { WRITES[r] = roles; });

allow(ANYONE, 'POST /api/auth/revoke');

allow(STAFF, 'POST /api/customers/quick');

// Warehouse staff: their own portal and nothing else
allow(WAREHOUSE,
    'POST /api/warehouse/receive', 'POST /api/warehouse/send', 'POST /api/warehouse/count',
    'PUT /api/warehouse/items/:id', 'POST /api/warehouse/deliveries/:id/cancel',
    'POST /api/warehouse/suppliers', 'PUT /api/warehouse/suppliers/:id', 'POST /api/warehouse/supplier-return');
// Money paid to a supplier is recorded by a manager
allow(MANAGERS, 'POST /api/warehouse/suppliers/:id/payment');
// Accepting a delivery into the shop is the manager's check
allow(MANAGERS, 'POST /api/warehouse/deliveries/:id/receive');
// Till work
allow(STAFF,
    'POST /api/transactions', 'PUT /transactions/:id/finalize', 'POST /pay/momo',
    'POST /api/shifts/open', 'POST /api/shifts/close', 'POST /api/verify-auth-code',
    'POST /api/audit/log', 'POST /api/update-password');

WRITES['POST /api/update-password'] = WRITES['POST /api/audit/log'] = [...STAFF, 'warehouse'];

// Catalogue, stock, purchasing, promotions, customer credit
allow(MANAGERS,
    'POST /api/users', 'PUT /api/users/:id', 'DELETE /api/users/:id', 'POST /api/users/:id/reset-password',
    'POST /api/products', 'POST /api/products/bulk', 'PUT /api/products/:id', 'PUT /api/products/:identifier',
    'DELETE /products/:barcode', 'DELETE /api/products/:barcode',
    'POST /api/categories', 'DELETE /api/categories/:id',
    'POST /api/suppliers', 'PUT /api/suppliers/:id', 'DELETE /api/suppliers/:id',
    'POST /api/promotions', 'DELETE /api/promotions/:code',
    'POST /api/purchase-orders', 'POST /api/purchase-orders/:id/receive',
    'POST /api/transfers', 'POST /api/transfers/:id/receive', 'POST /api/transfers/:id/confirm',
    'POST /api/stock-take', 'POST /api/stock-takes', 'POST /api/stock-takes/:id/items',
    'POST /api/stock-takes/:id/approve', 'POST /api/stock-adjustments', 'POST /api/batches',
    'POST /api/reorder/check', 'POST /api/pos/sale/:barcode',
    'POST /api/customers', 'PUT /api/customers/:id', 'DELETE /api/customers/:id',
    'POST /api/customers/:id/payment', 'POST /api/customers/:id/email-statement',
    'POST /api/settings', 'POST /api/settings/auth-code');

// Running costs, for the profit and loss report
allow(MANAGERS, 'POST /api/expenses', 'PUT /api/expenses/:id', 'DELETE /api/expenses/:id');

allow(MANAGERS,
    'PUT /api/company-admin/:id/customers/:customerId', 'POST /api/company-admin/:id/invoices/:invoiceId/payment');

// Business configuration and approvals
allow(ADMINS,
    'DELETE /api/settings/vat',
    'POST /api/branches', 'PUT /api/branches/:id', 'DELETE /api/branches/:id', 'PATCH /api/branches/:id/set-main',
    'POST /api/taxes', 'PUT /api/taxes/:id', 'DELETE /api/taxes/:id',
    'POST /api/ceo/target',
    'POST /api/ceo/approvals/credit-customers/:id/approve',
    'POST /api/ceo/approvals/credit-customers/:id/reject');

// What the company portal reads outside /api/company/
const COMPANY_READS = ['/api/session', '/api/products/full'];

// Buying, costing and analysis screens: the till never reads these
const MANAGER_READS = [
    '/api/purchase-orders', '/api/purchase-orders/:id', '/api/goods-received', '/api/suppliers', '/api/transfers',
    '/api/inventory/reorder', '/api/inventory/negative-analysis', '/api/analytics/ytd/all', '/api/analytics/ytd/:barcode',
    '/api/sales-summary', '/api/stock-adjustments', '/api/stock-takes', '/api/reorder/alerts/:branch_id',
    '/api/reports/low-stock/:branch_id', '/api/reports/expiry/:branch_id', '/api/reports/stock-summary/:branch_id',
    '/api/transactions/returns'
];

// Fields that record who did something: always the signed-in user, never the browser's claim
const ACTOR_FIELDS = ['user_id', 'approver_id', 'approved_by', 'created_by'];

const isAllowed = (role, method, route) => {
    const verb = method === 'HEAD' ? 'GET' : method;
    if (route.startsWith('/api/company/')) return COMPANY.includes(role);
    if (verb === 'GET') {
        if (route.startsWith('/api/warehouse/')) return WAREHOUSE.includes(role);
        if (route.startsWith('/api/company-admin/') || route.startsWith('/api/insights/') || route.startsWith('/api/reports-centre')) return MANAGERS.includes(role);
        if (role === 'warehouse') return route === '/api/session';
        if (COMPANY.includes(role)) return COMPANY_READS.includes(route);
        return (MANAGER_READS.includes(route) ? MANAGERS : STAFF).includes(role);
    }
    return (WRITES[`${verb} ${route}`] || []).includes(role);
};

const stampActor = (body, userId) => {
    if (!body || typeof body !== 'object') return;
    for (const field of ACTOR_FIELDS) body[field] = userId;
};

module.exports = { isAllowed, stampActor, WRITES, STAFF, MANAGERS, ADMINS };
