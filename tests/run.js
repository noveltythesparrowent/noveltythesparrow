// npm test: each suite gets an empty database built from the schema, and its own server.
// Needs a local PostgreSQL. Never point TEST_DB_URL at real data: the database is dropped.
const { spawn } = require('child_process');
const fs = require('fs'), path = require('path');
const { Client } = require('pg');

const root = path.join(__dirname, '..');
const url = new URL(process.env.TEST_DB_URL || 'postgres://app_owner@127.0.0.1:55432/pos');
if (!['127.0.0.1', 'localhost'].includes(url.hostname)) throw new Error('Tests only run against a database on this computer');
const admin = process.env.TEST_DB_ADMIN_URL || `postgres://postgres@${url.host}/postgres`;
const env = { ...process.env, TZ: 'UTC', TEST_DB_URL: url.href };

async function query(connectionString, ...statements) {
    const db = new Client({ connectionString });
    await db.connect();
    for (const sql of statements) await db.query(sql);
    await db.end();
}
async function freshDatabase() {
    const name = url.pathname.slice(1);
    await query(admin, `DROP DATABASE IF EXISTS ${name} WITH (FORCE)`, `CREATE DATABASE ${name} OWNER ${url.username}`, `ALTER DATABASE ${name} SET timezone = 'UTC'`);
    const db = new Client({ connectionString: url.href });
    await db.connect();
    const files = ['fullschema.sql', ...fs.readdirSync(path.join(root, 'migrations')).filter(f => f.endsWith('.sql')).sort().map(f => 'migrations/' + f)];
    for (const file of files) await db.query(fs.readFileSync(path.join(root, file), 'utf8')).catch(e => console.log(`schema ${file}: ${e.message}`));
    await db.end();
}
const run = (args, options) => spawn(process.execPath, args, { cwd: root, env, ...options });

(async () => {
    let failed = 0;
    for (const suite of ['security', 'ft', 'co', 'wh', 'rp', 'bp']) {
        await freshDatabase();
        const server = run(['tests/serve.js'], { stdio: ['ignore', 'pipe', 'inherit'] });
        await new Promise((ready, stop) => {
            server.stdout.on('data', d => { if (String(d).includes('READY')) ready(); });
            server.on('exit', code => stop(new Error('server stopped early ' + code)));
        });
        console.log('== ' + suite);
        const test = run(['-r', './tests/session.js', `tests/${suite}-test.js`], { stdio: ['ignore', 'pipe', 'inherit'] });
        let out = '';
        test.stdout.on('data', d => { out += d; });
        const code = await new Promise(done => test.on('exit', done));
        server.kill();
        console.log(out.split('\n').filter(line => /FAIL|^failures/.test(line)).join('\n'));
        if (code || /^FAIL/m.test(out) || !/failures 0/.test(out)) failed++;
    }
    console.log(failed ? `${failed} suite(s) failed` : 'All suites passed');
    process.exit(failed ? 1 : 0);
})().catch(e => { console.error(e.message); process.exit(1); });
