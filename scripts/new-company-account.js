// Creates a business-portal sign-in (company account) in the database in .env (DATABASE_URL).
//   node scripts/new-company-account.js --company "NOVELTY THE SPARROW ENTERPRISE" --email sales@example.com --contact "Ama Mensah" --phone 0248166711 --address "P.O.BOX 5530 ACCRA-NORTH"
// The password is typed in Terminal (not shown on screen) and stored only as a bcrypt hash.
// Customers the account sells to are linked to it with: import-legacy-customers.js --company <this email>,
// or one by one by a manager in the app (company accounts page).
require('dotenv').config({ path: require('path').join(__dirname, '..', '.env') });
const { Client } = require('pg');
const bcrypt = require('bcryptjs');
const { MIN_PASSWORD, validPassword } = require('../user-access');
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
    const company = String(arg('company') || '').trim();
    const email = String(arg('email') || '').trim().toLowerCase();
    const contact = String(arg('contact') || '').trim() || null;
    const phone = String(arg('phone') || '').trim() || null;
    const address = String(arg('address') || '').trim() || null;
    if (!company || !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email)) throw new Error('Give --company and a valid --email');

    const connStr = String(process.env.DATABASE_URL || '').trim().replace(/^["']|["']$/g, '');
    if (!connStr) throw new Error('No DATABASE_URL in .env');
    const sslSetting = String(process.env.DB_SSL || '').trim().toLowerCase(); // same rule as server.js
    const ssl = sslSetting === 'false' ? false
        : (sslSetting === 'true' || process.env.NODE_ENV === 'production' || connStr.includes('supabase')) ? { rejectUnauthorized: false } : false;
    const db = new Client({ connectionString: connStr.replace(/[?&]sslmode=[^&]*/g, ''), ssl, connectionTimeoutMillis: 15000 });
    await db.connect();
    try {
        if ((await db.query('SELECT 1 FROM company_users WHERE LOWER(email) = $1', [email])).rows.length) throw new Error(`A company account for ${email} already exists`);
        if ((await db.query('SELECT 1 FROM users WHERE LOWER(email) = $1 AND deleted_at IS NULL', [email])).rows.length) throw new Error(`${email} is a staff sign-in; use a different email for the business portal`);
        const password = await askHidden(`Password for ${email} (at least ${MIN_PASSWORD} characters, not shown): `);
        if (!validPassword(password)) throw new Error(`The password must be at least ${MIN_PASSWORD} characters`);
        if (process.stdin.isTTY && (await askHidden('Type it again: ')) !== password) throw new Error('The two passwords do not match');
        await db.query(
            "INSERT INTO company_users (company_name, email, password, contact_person, phone, address, status) VALUES ($1, $2, $3, $4, $5, $6, 'Active')",
            [company, email, await bcrypt.hash(password, 10), contact, phone, address]);
        console.log(`Created business-portal account ${email} for ${company}. Sign in on the normal sign-in page with that email and password.`);
    } finally {
        await db.end();
    }
})().catch(e => { console.error('Could not create the company account:', e.message); process.exit(1); });
