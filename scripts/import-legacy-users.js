// Brings the old POS's sign-in accounts into Novelty (Users.csv, Roles.csv, UserRoles.csv, Shops.csv).
//
// Each person keeps the password they use today: the old system's password hash is copied as it is,
// Novelty accepts it at sign-in and replaces it with its own (passwords.js). The plain "Password"
// column in the export is never read.
// Staff sign in with their old username or their email; both are kept as in the old system.
// Two accounts in the file share one email: the later one gets a "+username" alias of it
// (peter@gmail.com -> peter+paulayivi@gmail.com), which Gmail and most mail services deliver to the same inbox.
// Roles: SalesPerson -> cashier. Administrator -> admin, or with --admin only the emails listed stay
// admin (full access, sells from the main shop) and the other Administrators become their shop's manager.
// --ceo gives ceo instead. --skip leaves out the usernames listed.
// Inactive accounts stay inactive. Accounts whose email is already in Novelty are left alone.
//
// Dry run (default): prints what it would do, saves nothing.
//   node scripts/import-legacy-users.js --dir legacy-import --admin oshienneadams@gmail.com --skip admins
//   node scripts/import-legacy-users.js --dir legacy-import --admin oshienneadams@gmail.com --skip admins --commit
// --admin, --ceo and --skip each take one or more values, comma-separated.
require('dotenv').config({ path: require('path').join(__dirname, '..', '.env') });
const fs = require('fs');
const path = require('path');
const { readCsv } = require('./import-legacy-products');
const { isLegacy } = require('../passwords');

const BRAND = 'NOVELTY THE SPARROW ENTERPRISE';
const arg = (name, def) => { const i = process.argv.indexOf(`--${name}`); return i > -1 && process.argv[i + 1] && !process.argv[i + 1].startsWith('--') ? process.argv[i + 1] : def; };
const flag = name => process.argv.includes(`--${name}`);
const clean = s => String(s || '').replace(/\s+/g, ' ').trim();
const ROLE_MAP = { administrator: 'admin', salesperson: 'cashier' };

function plan(dir, ceoEmails, adminEmails = [], skipUsers = []) {
    const pick = re => { const f = fs.readdirSync(dir).find(n => re.test(n)); if (!f) throw new Error(`No file matching ${re} in ${dir}`); return path.join(dir, f); };
    const shops = new Map(readCsv(pick(/^shops?.*\.csv$/i)).map(r => [clean(r.ShopId), clean(r.Description) || `${BRAND} SHOP ${clean(r.ShopId)}`]));
    const roles = new Map(readCsv(pick(/^roles.*\.csv$/i)).map(r => [clean(r.Id), clean(r.Name).toLowerCase()]));
    const userRoles = new Map(readCsv(pick(/^userroles.*\.csv$/i)).map(r => [clean(r.UserId), roles.get(clean(r.RoleId))]));
    const accounts = [], skipped = [], seen = new Set(), usernames = new Set();
    for (const u of readCsv(pick(/^users.*\.csv$/i)).sort((a, b) => Number(a.Id) - Number(b.Id))) {
        const who = `${clean(u.Name)} (${clean(u.UserName)})`;
        if (clean(u.IsDeleted) === '1') { skipped.push(`${who}: deleted in the old system`); continue; }
        // The username the old system signed people in with (its normalised form)
        const username = clean(u.NormalizedUserName || u.UserName).toLowerCase();
        if (!username) { skipped.push(`${who}: no username`); continue; }
        if (skipUsers.includes(username)) { skipped.push(`${who}: left out (--skip)`); continue; }
        if (usernames.has(username)) { skipped.push(`${who}: username ${username} is already used by an earlier account in the file`); continue; }
        let email = clean(u.Email).toLowerCase();
        if (!email.includes('@')) { skipped.push(`${who}: no email "${u.Email}"`); continue; }
        let note = '';
        if (seen.has(email)) {
            const [local, domain] = email.split('@');
            note = `shares ${email} with an earlier account, so gets ${local}+${username}@${domain}`;
            email = `${local}+${username}@${domain}`;
        }
        if (!isLegacy(u.PasswordHash)) { skipped.push(`${who}: password hash not in the expected format`); continue; }
        seen.add(email); usernames.add(username);
        const oldRole = userRoles.get(clean(u.Id));
        let role = ROLE_MAP[oldRole] || 'cashier';
        if (role === 'admin' && adminEmails.length && !adminEmails.includes(email)) role = 'manager';
        if (ceoEmails.includes(email)) role = 'ceo';
        accounts.push({
            name: clean(u.Name), email, role, oldRole: oldRole || '(none)', username, note,
            phone: clean(u.PhoneNumber) || null,
            shop: shops.get(clean(u.ShopId)) || null,
            status: clean(u.IsActive) === '1' ? 'Active' : 'Inactive',
            hash: u.PasswordHash
        });
    }
    return { accounts, skipped };
}

async function main() {
    const dir = path.resolve(arg('dir', 'legacy-import'));
    const list = name => String(arg(name, '')).split(',').map(e => e.trim().toLowerCase()).filter(Boolean);
    const ceoEmails = list('ceo'), adminEmails = list('admin'), skipUsers = list('skip');
    const { accounts, skipped } = plan(dir, ceoEmails, adminEmails, skipUsers);
    for (const e of [...ceoEmails, ...adminEmails]) if (!accounts.some(a => a.email === e)) throw new Error(`${e} is not an account in the file`);
    for (const u of skipUsers) if (!skipped.some(s => s.includes(`(${u})`) || s.toLowerCase().includes(`(${u})`))) console.log(`Note: --skip ${u} matched no username`);

    const connStr = String(process.env.DATABASE_URL || '').trim().replace(/^["']|["']$/g, '');
    if (!connStr) throw new Error('No DATABASE_URL in .env');
    const sslSetting = String(process.env.DB_SSL || '').trim().toLowerCase(); // same rule as server.js
    const ssl = sslSetting === 'false' ? false
        : (sslSetting === 'true' || process.env.NODE_ENV === 'production' || connStr.includes('supabase')) ? { rejectUnauthorized: false } : false;
    const { Client } = require('pg');
    const db = new Client({ connectionString: connStr.replace(/[?&]sslmode=[^&]*/g, ''), ssl, connectionTimeoutMillis: 15000 });
    await db.connect();
    const commit = flag('commit');
    try {
        await db.query('BEGIN');
        await db.query(`SELECT setval(pg_get_serial_sequence('users', 'id'), COALESCE((SELECT MAX(id) FROM users), 0) + 1, false)`);
        const branches = (await db.query('SELECT id, name FROM branches WHERE deleted_at IS NULL')).rows;
        const takenUser = new Set((await db.query('SELECT LOWER(username) u FROM users WHERE username IS NOT NULL AND deleted_at IS NULL')).rows.map(r => r.u));
        const lines = [];
        for (const a of accounts) {
            const branch = branches.find(b => b.name === a.shop) || branches.find(b => a.shop && b.name.toLowerCase() === a.shop.toLowerCase());
            if (!branch) { skipped.push(`${a.name}: shop "${a.shop}" is not in Novelty (run the product import first)`); continue; }
            if ((await db.query('SELECT 1 FROM users WHERE LOWER(email) = $1 AND deleted_at IS NULL', [a.email])).rows.length) { skipped.push(`${a.name}: ${a.email} already has a Novelty account`); continue; }
            if (takenUser.has(a.username)) { skipped.push(`${a.name}: username ${a.username} already has a Novelty account`); continue; }
            const username = a.username;
            takenUser.add(username);
            await db.query(
                'INSERT INTO users (name, email, username, phone, password, role, store_id, store_location, status) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)',
                [a.name, a.email, username, a.phone, a.hash, a.role, branch.id, branch.name, a.status]);
            lines.push(`${a.role.padEnd(8)} ${a.status.padEnd(9)} ${username.padEnd(14)} ${a.email.padEnd(34)} ${a.name}  @ ${branch.name}${a.note ? '\n             (' + a.note + ')' : ''}`);
        }
        await db.query(commit ? 'COMMIT' : 'ROLLBACK');
        console.log(`\n${commit ? 'Created' : 'Would create'} ${lines.length} accounts (role, status, username, email, name, shop):`);
        lines.forEach(l => console.log('  ' + l));
        if (skipped.length) { console.log(`\nLeft out (${skipped.length}):`); skipped.forEach(s => console.log('  ' + s)); }
        console.log('\nEach person signs in with their old username (or email) and the password they use in the old system.');
        if (!commit) console.log('\nDRY RUN: nothing was saved. Run again with --commit to create the accounts.');
    } catch (e) {
        await db.query('ROLLBACK').catch(() => {});
        throw e;
    } finally {
        await db.end();
    }
}

if (require.main === module) main().catch(e => { console.error('User import failed:', e.message); process.exit(1); });
module.exports = { plan };
