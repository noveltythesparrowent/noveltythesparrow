// Brings the old POS's business details (Company.csv) and credit customers (Customers.csv) into Novelty.
//
// Company.csv  -> the main shop's settings (the other shops use them until they set their own):
//                 name, phone, TIN, address, receipt message (return policy), VAT rate, currency GHS.
// Customers.csv -> credit customers, each with a new 10-digit account number like the app makes.
//                 The credit limit is kept where the old system allowed credit (0 otherwise).
//                 Left out: deleted customers, the old WALK-IN CUSTOMER (a sale with no customer is a
//                 walk-in in Novelty), and anyone already in Novelty with the same name or phone.
//                 Placeholder emails and phone numbers ("tyy", "0") are left empty. The old export
//                 has no balances, so everyone starts at 0 owed.
//
// --company <email>: link every imported customer to that business-portal account, so the portal sells
//                   to them (create the account first with scripts/new-company-account.js).
//   node scripts/import-legacy-customers.js --dir legacy-import --company sales@example.com            (dry run)
//   node scripts/import-legacy-customers.js --dir legacy-import --company sales@example.com --commit
require('dotenv').config({ path: require('path').join(__dirname, '..', '.env') });
const fs = require('fs');
const path = require('path');
const { readCsv } = require('./import-legacy-products');

const arg = (name, def) => { const i = process.argv.indexOf(`--${name}`); return i > -1 && process.argv[i + 1] && !process.argv[i + 1].startsWith('--') ? process.argv[i + 1] : def; };
const clean = s => { const v = String(s ?? '').replace(/\s+/g, ' ').trim(); return v.toUpperCase() === 'NULL' ? '' : v; };
const money = s => { const n = Number(clean(s)); return Number.isFinite(n) ? Math.round(n * 100) / 100 : 0; };

async function main() {
    const dir = path.resolve(arg('dir', 'legacy-import'));
    const file = re => { const f = fs.readdirSync(dir).find(n => re.test(n)); if (!f) throw new Error(`No file matching ${re} in ${dir}`); return path.join(dir, f); };
    const company = readCsv(file(/^company.*\.csv$/i))[0];
    const customers = readCsv(file(/^customers.*\.csv$/i));

    const connStr = String(process.env.DATABASE_URL || '').trim().replace(/^["']|["']$/g, '');
    if (!connStr) throw new Error('No DATABASE_URL in .env');
    const sslSetting = String(process.env.DB_SSL || '').trim().toLowerCase(); // same rule as server.js
    const ssl = sslSetting === 'false' ? false
        : (sslSetting === 'true' || process.env.NODE_ENV === 'production' || connStr.includes('supabase')) ? { rejectUnauthorized: false } : false;
    const { Client } = require('pg');
    const db = new Client({ connectionString: connStr.replace(/[?&]sslmode=[^&]*/g, ''), ssl, connectionTimeoutMillis: 15000 });
    await db.connect();
    const commit = process.argv.includes('--commit');
    try {
        await db.query('BEGIN');
        // Business details on the main shop's settings row
        const main = (await db.query('SELECT id, name FROM branches WHERE deleted_at IS NULL ORDER BY is_main DESC NULLS LAST, id LIMIT 1')).rows[0];
        if (!main) throw new Error('No shops in Novelty yet: run the product import first');
        const settings = {
            store_name: clean(company.CompanyName), phone: clean(company.PhoneNumber), tax_id: clean(company.TinNumber),
            address: clean(company.Address), receipt_footer: clean(company.ReturnPolicy), vat_rate: money(company.VatRate), currency_symbol: 'GHS'
        };
        await db.query(
            `INSERT INTO system_settings (id, branch_id, store_name, phone, tax_id, address, receipt_footer, vat_rate, currency_symbol, updated_at)
             VALUES ($1, $1, $2, $3, $4, $5, $6, $7, $8, CURRENT_TIMESTAMP)
             ON CONFLICT (id) DO UPDATE SET store_name = $2, phone = $3, tax_id = $4, address = $5, receipt_footer = $6, vat_rate = $7,
                 currency_symbol = COALESCE(NULLIF(system_settings.currency_symbol, ''), $8), updated_at = CURRENT_TIMESTAMP`,
            [main.id, settings.store_name, settings.phone || null, settings.tax_id || null, settings.address || null, settings.receipt_footer || null, settings.vat_rate, settings.currency_symbol]);
        console.log(`\nBusiness details on ${main.name} (used by every shop that has not set its own):`);
        for (const [k, v] of Object.entries(settings)) console.log(`  ${k.padEnd(15)} ${v === '' ? '(empty)' : v}`);

        // The business-portal account the customers belong to
        let portal = null;
        const portalEmail = String(arg('company', '')).trim().toLowerCase();
        if (portalEmail) {
            portal = (await db.query('SELECT id, company_name, email FROM company_users WHERE LOWER(email) = $1', [portalEmail])).rows[0];
            if (!portal) throw new Error(`No business-portal account for ${portalEmail}: create it first with scripts/new-company-account.js`);
            await db.query('ALTER TABLE customers ADD COLUMN IF NOT EXISTS company_user_id INTEGER');
        }

        // Credit customers
        const existing = (await db.query('SELECT LOWER(name) AS n, phone FROM customers WHERE deleted_at IS NULL')).rows;
        const names = new Set(existing.map(r => r.n)), phones = new Set(existing.map(r => r.phone).filter(Boolean));
        let next = Number((await db.query("SELECT MAX(CAST(account_number AS BIGINT)) AS m FROM customers WHERE account_number ~ '^[0-9]+$'")).rows[0].m || 1000000000);
        const made = [], skipped = [];
        for (const c of customers.sort((a, b) => Number(a.CustomerId) - Number(b.CustomerId))) {
            const name = clean(c.Name);
            if (clean(c.IsDeleted) === '1') { skipped.push(`${name}: deleted in the old system`); continue; }
            if (/^walk-?in/i.test(name)) { skipped.push(`${name}: a sale with no customer is a walk-in in Novelty`); continue; }
            const email = /^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(clean(c.Email)) ? clean(c.Email).toLowerCase() : null;
            const digits = clean(c.Phone).replace(/[^\d+]/g, '');
            const phone = digits.replace(/\D/g, '').length >= 9 && !/^0+$/.test(digits) ? digits : null;
            if (names.has(name.toLowerCase())) { skipped.push(`${name}: already in Novelty`); continue; }
            if (phone && phones.has(phone)) { skipped.push(`${name}: phone ${phone} already in Novelty`); continue; }
            const limit = clean(c.AllowCredit) === '1' ? money(c.CreditLimit) : 0;
            const account = String(++next);
            await db.query(
                `INSERT INTO customers (name, phone, email, credit_limit, current_balance, account_number, status, created_at${portal ? ', company_user_id' : ''})
                 VALUES ($1, $2, $3, $4, 0, $5, 'Active', $6${portal ? ', $7' : ''})`,
                [name, phone, email, limit, account, clean(c.DateEnrolled).slice(0, 23) || null, ...(portal ? [portal.id] : [])]);
            names.add(name.toLowerCase()); if (phone) phones.add(phone);
            made.push(`${account}  ${name.padEnd(22)} limit ${String(limit.toFixed(2)).padStart(9)}  ${phone || '(no phone)'}  ${email || '(no email)'}`);
        }
        await db.query(commit ? 'COMMIT' : 'ROLLBACK');
        console.log(`\n${commit ? 'Created' : 'Would create'} ${made.length} credit customers (account number, name, credit limit, phone, email)${portal ? `, sold to from the business portal of ${portal.company_name} (${portal.email})` : ', not linked to a business-portal account'}:`);
        made.forEach(m => console.log('  ' + m));
        if (skipped.length) { console.log(`\nLeft out (${skipped.length}):`); skipped.forEach(s => console.log('  ' + s)); }
        console.log('\nEveryone starts owing 0: the old export has no balances.');
        if (!commit) console.log('\nDRY RUN: nothing was saved. Run again with --commit to save.');
    } catch (e) {
        await db.query('ROLLBACK').catch(() => {});
        throw e;
    } finally {
        await db.end();
    }
}
main().catch(e => { console.error('Customer import failed:', e.message); process.exit(1); });
