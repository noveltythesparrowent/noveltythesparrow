// Creates a sign-in account in the database in .env (DATABASE_URL).
//   node scripts/new-account.js --name "Ama Mensah" --email ama@example.com --role ceo
//   node scripts/new-account.js --name "Kofi" --email kofi@example.com --role cashier --shop LEGON
// --username: also lets them sign in with that name (any capitals), e.g. --username kofi
// --role: ceo, admin, manager, cashier, teller or warehouse.
// --shop: a word from the shop's name (LEGON, LAKESIDE...). Leave it out for the main shop.
// The password is typed in Terminal (not shown on screen) and stored only as a bcrypt hash.
require('dotenv').config({ path: require('path').join(__dirname, '..', '.env') });
const { Client } = require('pg');
const bcrypt = require('bcryptjs');
const { MIN_PASSWORD, validPassword } = require('../user-access');

const ROLES = ['ceo', 'admin', 'manager', 'cashier', 'teller', 'warehouse'];
const arg = name => { const i = process.argv.indexOf(`--${name}`); return i > -1 ? process.argv[i + 1] : undefined; };

function askHidden(question) {
    return new Promise(resolve => {
        if (!process.stdin.isTTY) { // piped in: read one line
            let data = '';
            process.stdin.on('data', d => { data += d; });
            process.stdin.on('end', () => resolve(data.split(/\r?\n/)[0]));
            return;
        }
        process.stdout.write(question);
        const stdin = process.stdin;
        stdin.setRawMode(true); stdin.resume(); stdin.setEncoding('utf8');
        let value = '';
        const onKey = ch => {
            if (ch === '\r' || ch === '\n' || ch === '\u0004') { stdin.setRawMode(false); stdin.pause(); stdin.off('data', onKey); process.stdout.write('\n'); resolve(value); }
            else if (ch === '\u0003') { process.stdout.write('\n'); process.exit(1); }
            else if (ch === '\u007f' || ch === '\b') value = value.slice(0, -1);
            else value += ch;
        };
        stdin.on('data', onKey);
    });
}

(async () => {
    const name = String(arg('name') || '').trim();
    const email = String(arg('email') || '').trim().toLowerCase();
    const role = String(arg('role') || '').trim().toLowerCase();
    const shopWord = String(arg('shop') || '').trim().toLowerCase();
    const username = String(arg('username') || '').trim().toLowerCase() || null;
    if (username && (username.includes('@') || /\s/.test(username))) throw new Error('A username cannot contain @ or spaces');
    if (!name || !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email) || !ROLES.includes(role)) {
        throw new Error(`Give --name, a valid --email and --role (${ROLES.join(', ')})`);
    }

    const connStr = String(process.env.DATABASE_URL || '').trim().replace(/^["']|["']$/g, '');
    if (!connStr) throw new Error('No DATABASE_URL in .env');
    const sslSetting = String(process.env.DB_SSL || '').trim().toLowerCase(); // same rule as server.js
    const ssl = sslSetting === 'false' ? false
        : (sslSetting === 'true' || process.env.NODE_ENV === 'production' || connStr.includes('supabase')) ? { rejectUnauthorized: false } : false;
    const db = new Client({ connectionString: connStr.replace(/[?&]sslmode=[^&]*/g, ''), ssl, connectionTimeoutMillis: 15000 });
    await db.connect();
    try {
        const shops = (await db.query('SELECT id, name, is_main FROM branches WHERE deleted_at IS NULL ORDER BY is_main DESC NULLS LAST, id')).rows;
        const shop = shopWord ? shops.find(s => s.name.toLowerCase().includes(shopWord)) : shops[0];
        if (!shop) throw new Error(`No shop matches "${shopWord}". Shops: ${shops.map(s => s.name).join(' | ')}`);
        if ((await db.query('SELECT 1 FROM users WHERE LOWER(email) = $1 AND deleted_at IS NULL', [email])).rows.length) throw new Error(`An account for ${email} already exists`);
        if (username && (await db.query('SELECT 1 FROM users WHERE LOWER(username) = $1 AND deleted_at IS NULL', [username])).rows.length) throw new Error(`The username ${username} is already taken`);

        const password = await askHidden(`Password for ${email} (at least ${MIN_PASSWORD} characters, not shown): `);
        if (!validPassword(password)) throw new Error(`The password must be at least ${MIN_PASSWORD} characters`);
        if (process.stdin.isTTY && (await askHidden('Type it again: ')) !== password) throw new Error('The two passwords do not match');

        const hash = await bcrypt.hash(password, 10);
        await db.query(
            "INSERT INTO users (name, email, username, password, role, store_id, store_location, status) VALUES ($1, $2, $3, $4, $5, $6, $7, 'Active')",
            [name, email, username, hash, role, shop.id, shop.name]);
        console.log(`Created ${role} account ${email}${username ? ` (username ${username})` : ''} at ${shop.name}. Sign in with that ${username ? 'username or email' : 'email'} and password.`);
    } finally {
        await db.end();
    }
})().catch(e => { console.error('Could not create the account:', e.message); process.exit(1); });
