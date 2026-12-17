// npm run backup [folder]: saves the database to a dated file that pg_restore can load.
// The file holds customer details and password hashes: keep it somewhere private.
require('dotenv').config();
const { execFileSync } = require('child_process');
const fs = require('fs'), path = require('path'), os = require('os');

if (!process.env.DATABASE_URL) throw new Error('Set DATABASE_URL in .env first');
const url = new URL(process.env.DATABASE_URL);
const folder = process.argv[2] || path.join(os.homedir(), 'novelty-backups');
fs.mkdirSync(folder, { recursive: true, mode: 0o700 });
const file = path.join(folder, `novelty-${new Date().toISOString().replace(/[:T]/g, '-').slice(0, 16)}.dump`);

// The password travels in the environment, so it does not show in the list of running programs
const env = { ...process.env, PGPASSWORD: decodeURIComponent(url.password) };
url.password = '';
url.search = '';
execFileSync(process.env.PG_DUMP || 'pg_dump', ['--format=custom', '--schema=public', '--no-owner', '--no-privileges', '--file', file, url.href], { env, stdio: 'inherit' });
fs.chmodSync(file, 0o600);
console.log(`Saved ${file} (${Math.round(fs.statSync(file).size / 1024)} KB)`);
