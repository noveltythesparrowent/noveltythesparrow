const B = 'http://127.0.0.1:5099'; let fails = 0;
const ok = (name, pass, detail = '') => { if (!pass) fails++; console.log((pass ? 'PASS ' : 'FAIL ') + name + (pass ? '' : ' ' + String(detail).slice(0, 200))); };
const { Client } = require('pg');
const real = globalThis.plainFetch;
const call = async (path, { method = 'GET', token, cookie, body } = {}) => {
    const headers = { 'Content-Type': 'application/json', 'x-forwarded-proto': 'https' };
    if (token) headers.Authorization = 'Bearer ' + token;
    if (cookie) headers.Cookie = cookie;
    const r = await real(B + path, { method, headers, body: body && JSON.stringify(body) });
    return { s: r.status, set: r.headers.get('set-cookie') || '', csp: r.headers.get('content-security-policy') || '', j: await r.json().catch(() => ({})) };
};
const signIn = async (path, email) => {
    const r = await call(path, { method: 'POST', body: { email, password: 'secret123' } });
    return { ...r, token: r.j.token, cookie: r.set.split(';')[0] };
};
(async () => {
    const ceo = await signIn('/login', 'ceo@a.com');
    ok('sign-in works', ceo.s === 200 && !!ceo.token, ceo.s);
    ok('session cookie is hidden from scripts, HTTPS only, same-site', /HttpOnly/i.test(ceo.set) && /Secure/i.test(ceo.set) && /SameSite=Lax/i.test(ceo.set), ceo.set);
    ok('the reply holds no usable key', ceo.token.endsWith('.cookie'));
    ok('a stolen browser token alone is refused', (await call('/api/users', { token: ceo.token })).s === 401);
    ok('token with its cookie works', (await call('/api/users', { token: ceo.token, cookie: ceo.cookie })).s === 200);
    const [h, p] = ceo.token.split('.');
    const forged = `${h}.${Buffer.from(JSON.stringify({ id: 999, role: 'admin' })).toString('base64url')}.cookie`;
    ok('an edited token is refused', (await call('/api/users', { token: forged, cookie: ceo.cookie })).s === 401);
    ok('an unsigned token is refused', [401, 403].includes((await call('/api/users', { token: `${h}.${p}.nonsense` })).s));
    const old = require('jsonwebtoken').sign({ id: 1, role: 'admin' }, 'x'.repeat(64));
    ok('a signed token from before is refused', (await call('/api/users', { token: old, cookie: ceo.cookie })).s === 401);
    const stockLine = await call('/api/stock-adjustments', { method: 'POST', token: ceo.token, cookie: ceo.cookie, body: { product_barcode: '5000111', adjustment_type: 'Damage', quantity_adjusted: -2, reason: 'test', branch_id: 1 } });
    ok('stock adjustment saves with its history', stockLine.s === 200, stockLine.s + JSON.stringify(stockLine.j));
    const cashier = await signIn('/login', 'cash@a.com');
    ok('a cashier cannot list staff', (await call('/api/users', { token: cashier.token, cookie: cashier.cookie })).s === 403);
    const company = await signIn('/api/company/login', 'co@a.com');
    ok('business account works with its cookie', (await call('/api/company/dashboard', { token: company.token, cookie: company.cookie })).s === 200);
    ok('a business account cannot reach staff data', (await call('/api/users', { token: company.token, cookie: company.cookie })).s === 403);
    for (const path of ['/api/users', '/api/customers', '/api/audit-logs', '/api/company/dashboard']) ok('signed out is refused ' + path, (await call(path)).s === 401);
    for (const path of ['/server.js', '/.env', '/package.json', '/seed.js']) ok('server file not served ' + path, (await call(path)).s === 404);
    ok('pages may not run eval', !(await call('/login')).csp.includes('unsafe-eval'));
    await call('/api/logout', { method: 'POST', token: ceo.token, cookie: ceo.cookie });
    ok('after logout the session is dead', (await call('/api/users', { token: ceo.token, cookie: ceo.cookie })).s === 401);

    const db = new Client({ connectionString: process.env.TEST_DB_URL || 'postgres://app_owner@127.0.0.1:55432/pos' });
    await db.connect();
    const before = (await db.query('SELECT COUNT(*)::int AS n FROM activity_logs')).rows[0].n;
    ok('sign-ins were logged', before > 0);
    for (const sql of ["UPDATE activity_logs SET action = 'nothing'", 'DELETE FROM activity_logs']) {
        ok('audit trail refuses ' + sql.split(' ')[0], await db.query(sql).then(() => false, () => true));
    }
    await call('/login', { method: 'POST', body: { email: 'ceo@a.com', password: 'wrong-password' } });
    ok('a failed sign-in is recorded', (await db.query("SELECT 1 FROM activity_logs WHERE action = 'LOGIN_FAILED'")).rowCount > 0);
    ok('audit trail cannot be wiped', await db.query('TRUNCATE activity_logs').then(() => false, () => true));
    const check = async () => (await db.query('SELECT * FROM verify_audit_trail()')).rows[0];
    let v = await check(); ok('audit chain is whole', v.broken === 0 && v.complete && v.checked > 0, JSON.stringify(v));
    const again = await signIn('/login', 'ceo@a.com');
    const viaApi = await call('/api/audit-logs/verify', { token: again.token, cookie: again.cookie });
    ok('the owner can check it in the app', viaApi.j.intact === true, viaApi.s + JSON.stringify(viaApi.j));
    // someone with full database access switches the lock off, edits one line, switches it back
    await db.query('ALTER TABLE activity_logs DISABLE TRIGGER activity_logs_append_only');
    await db.query("UPDATE activity_logs SET action = 'nothing to see' WHERE chain_seq = 1");
    await db.query('ALTER TABLE activity_logs ENABLE TRIGGER activity_logs_append_only');
    v = await check(); ok('a quiet edit is detected', v.broken > 0, JSON.stringify(v));
    await db.end();
    console.log('failures', fails);
    process.exit(fails ? 1 : 0);
})();
