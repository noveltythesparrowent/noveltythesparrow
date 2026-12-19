// Read-only check of the database in .env (DATABASE_URL): can the app start on it, and what is in it.
//   node scripts/db-report.js
// Changes nothing. Lists missing tables, the database user's rights, the app's pos_tenant role,
// the shops, the sign-in accounts by role, and the new shop-price / below-zero columns.
require('dotenv').config({ path: require('path').join(__dirname, '..', '.env') });
const fs = require('fs'), path = require('path');
const { Client } = require('pg');

const root = path.join(__dirname, '..');
// Every table the app's own set-up files create
const sources = ['fullschema.sql', 'routes/schema.js', 'company.js', ...fs.readdirSync(path.join(root, 'migrations')).map(f => 'migrations/' + f)];
const expected = new Set();
for (const f of sources) {
    const text = fs.existsSync(path.join(root, f)) ? fs.readFileSync(path.join(root, f), 'utf8') : '';
    for (const m of text.matchAll(/CREATE TABLE (?:IF NOT EXISTS )?(?:public\.)?"?([a-z_0-9]+)"?/gi)) expected.add(m[1].toLowerCase());
}
expected.add('user_sessions');

(async () => {
    const connStr = String(process.env.DATABASE_URL || '').trim().replace(/^["']|["']$/g, '');
    if (!connStr) throw new Error('No DATABASE_URL in .env');
    const sslSetting = String(process.env.DB_SSL || '').trim().toLowerCase(); // same rule as server.js
    const ssl = sslSetting === 'false' ? false
        : (sslSetting === 'true' || process.env.NODE_ENV === 'production' || connStr.includes('supabase')) ? { rejectUnauthorized: false } : false;
    const db = new Client({ connectionString: connStr.replace(/[?&]sslmode=[^&]*/g, ''), ssl, connectionTimeoutMillis: 15000 });
    await db.connect();
    const one = async (sql, p = []) => (await db.query(sql, p)).rows;
    const line = (ok, text) => console.log(`${ok === null ? '  ' : ok ? 'OK' : '!!'}  ${text}`);

    const [info] = await one(`SELECT current_user AS who, current_database() AS db, version() AS v,
        has_schema_privilege('public', 'CREATE') AS can_create,
        (SELECT rolcreaterole FROM pg_roles WHERE rolname = current_user) AS can_make_roles,
        (SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = current_database()) AS owner`);
    console.log(`\nConnected to ${info.db} as ${info.who}\n${info.v.split(',')[0]}\n`);
    line(info.can_create, `can create tables (the app adds and updates its tables when it starts)`);
    line(null, `database owner: ${info.owner}${info.owner === info.who ? ' (this user)' : ''}`);

    const have = new Set((await one(`SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'`)).map(r => r.table_name));
    const missing = [...expected].filter(t => !have.has(t)).sort();
    console.log(`\nTables: ${have.size} in the database, ${expected.size} the app sets up`);
    if (!have.size) line(false, 'the database is EMPTY: fullschema.sql and migrations/ must be loaded before the app first starts');
    else if (missing.length) line(false, `missing (${missing.length}): ${missing.join(', ')}`);
    else line(true, 'every table the app sets up is there');

    const col = async (t, c) => (await one(`SELECT 1 FROM information_schema.columns WHERE table_name = $1 AND column_name = $2`, [t, c])).length > 0;
    if (have.has('products')) line(await col('products', 'branch_prices'), 'products.branch_prices (shop prices; added when the new version starts, or by the import)');
    if (have.has('branches')) line(await col('branches', 'allow_negative_stock'), 'branches.allow_negative_stock (selling below zero; same)');

    console.log('\nDatabase roles');
    const role = (await one(`SELECT 1 FROM pg_roles WHERE rolname = 'pos_tenant'`)).length > 0;
    const member = role && (await one(`SELECT pg_has_role(current_user, 'pos_tenant', 'MEMBER') AS m`))[0].m;
    line(role && member, `pos_tenant role ${role ? (member ? 'exists and this user can use it' : 'exists but this user is not a member') : 'does not exist'}`);
    if (!role) line(info.can_make_roles, info.can_make_roles ? 'this user can create it: the app does so on its first start'
        : "this user cannot create roles: the app will still run for one business, but logs 'TENANT ISOLATION IS OFF'. Ask SmarterASP support to create role pos_tenant (NOLOGIN NOBYPASSRLS) and grant it to " + info.who);
    if (have.size) {
        const [rls] = await one(`SELECT COUNT(*) FILTER (WHERE relrowsecurity) AS on, COUNT(*) AS n FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind = 'r'`);
        line(Number(rls.on) === Number(rls.n), `row-level security on ${rls.on} of ${rls.n} tables`);
    }

    if (have.has('branches')) {
        const opt = async c => (await col('branches', c)) ? c : `NULL AS ${c}`;
        const shops = await one(`SELECT id, name, ${await opt('is_main')}, ${await opt('allow_negative_stock')} FROM branches ${await col('branches', 'deleted_at') ? 'WHERE deleted_at IS NULL' : ''} ORDER BY id`);
        console.log(`\nShops (${shops.length})`);
        for (const s of shops) line(null, `${s.id}. ${s.name}${s.is_main ? '  [main]' : ''}${s.allow_negative_stock ? '  [may sell below zero]' : ''}`);
    }
    if (have.has('users')) {
        const users = await one(`SELECT LOWER(role) AS role, COUNT(*) AS n FROM users ${await col('users', 'deleted_at') ? 'WHERE deleted_at IS NULL' : ''} GROUP BY 1 ORDER BY 1`);
        console.log('\nSign-in accounts by role');
        if (!users.length) line(false, 'no accounts yet');
        for (const u of users) line(null, `${u.role}: ${u.n}`);
        if (!users.some(u => ['admin', 'ceo'].includes(u.role))) line(false, 'no admin or CEO account: nobody can manage the system');
    }
    if (have.has('products')) {
        const [p] = await one(`SELECT COUNT(*) AS n FROM products ${await col('products', 'deleted_at') ? 'WHERE deleted_at IS NULL' : ''}`);
        console.log(`\nProducts: ${p.n}`);
    }
    await db.end();
})().catch(e => { console.error('\nCheck failed:', e.message); process.exit(1); });
