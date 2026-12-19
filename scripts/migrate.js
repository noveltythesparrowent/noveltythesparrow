/**
 * Runs SQL files from ./migrations (all in order, or a single file passed as an argument).
 */
require('dotenv').config();
const fs = require('fs');
const path = require('path');
const { Pool } = require('pg');

const connStr = process.env.DATABASE_URL;
if (!connStr) {
    console.error('Error: DATABASE_URL is not set in .env');
    process.exit(1);
}

const isProduction = process.env.NODE_ENV === 'production';
const isSupabase = connStr.includes('supabase.co') || connStr.includes('supabase.com') || connStr.includes('sslmode=require');
const ssl = (isProduction || isSupabase) ? { rejectUnauthorized: false } : false;

let cleanConnStr = connStr.replace(/sslmode=[^&]*/g, '').replace(/\?&/, '?').replace(/&&/g, '&').replace(/[?&]$/, '');
if (cleanConnStr.includes(':6543') && !cleanConnStr.includes('prepare_threshold')) {
    cleanConnStr += (cleanConnStr.includes('?') ? '&' : '?') + 'prepare_threshold=0';
}

const pool = new Pool({ connectionString: cleanConnStr, ssl });

async function run() {
    const dir = path.join(__dirname, '..', 'migrations');
    const filter = process.argv[2];
    const files = fs.readdirSync(dir)
        .filter(f => f.endsWith('.sql') && (!filter || f.includes(filter)))
        .sort();

    if (!files.length) {
        console.log('No matching SQL migration files found.');
        return;
    }

    for (const file of files) {
        console.log(`Applying ${file}...`);
        const sql = fs.readFileSync(path.join(dir, file), 'utf8');
        await pool.query(sql);
        console.log(`Applied ${file}`);
    }
}

run()
    .catch(err => {
        console.error('Migration failed:', err.message);
        process.exitCode = 1;
    })
    .finally(() => pool.end());
