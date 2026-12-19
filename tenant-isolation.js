/**
 * Keeps each business's rows separate, enforced by PostgreSQL itself.
 *
 * The app connects as the database owner, which bypasses row-level security
 * (Supabase's `postgres` role does). So signed-in requests switch to
 * `pos_tenant`, a role that cannot bypass it and sees only rows whose
 * tenant_id matches app.current_tenant. Login, startup and password reset keep
 * the owner role. New rows get the current tenant_id automatically.
 */
const ROLE = 'pos_tenant';
const POLICY = 'pos_tenant_isolation';
const DEFAULT_TENANT = 1;
const TENANT_SQL = "NULLIF(current_setting('app.current_tenant', true), '')::int";
const ident = name => `"${String(name).replace(/"/g, '""')}"`;

const TABLES = `
    SELECT c.relname AS name, c.relrowsecurity AS rls,
           EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid AND p.polname = '${POLICY}') AS done
    FROM pg_class c WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p')`;
const UNSAFE_VIEWS = `
    SELECT relname AS name FROM pg_class
    WHERE relnamespace = 'public'::regnamespace AND relkind = 'v'
      AND NOT COALESCE(reloptions::text LIKE '%security_invoker=true%', false)`;

/** True when every table and view is already protected: a plain read, no lock. */
async function alreadyProtected(db) {
    const tables = (await db.query(TABLES)).rows;
    const views = (await db.query(UNSAFE_VIEWS)).rows;
    return tables.every(t => t.rls && t.done) && !views.length;
}

async function protect(client) {
    const tables = (await client.query(TABLES)).rows;
    const views = (await client.query(UNSAFE_VIEWS)).rows;
    if (tables.every(t => t.rls && t.done) && !views.length) return; // already protected

    if (!(await client.query('SELECT 1 FROM pg_roles WHERE rolname = $1', [ROLE])).rows.length) {
        await client.query(`CREATE ROLE ${ROLE} NOLOGIN NOBYPASSRLS`);
    }
    const version = Number((await client.query('SHOW server_version_num')).rows[0].server_version_num);
    await client.query(`GRANT ${ROLE} TO CURRENT_USER${version >= 160000 ? ' WITH SET TRUE' : ''}`);
    await client.query(`GRANT USAGE ON SCHEMA public TO ${ROLE}`);
    await client.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO ${ROLE}`);
    await client.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO ${ROLE}`);
    await client.query(`ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO ${ROLE}`);
    await client.query(`ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO ${ROLE}`);

    for (const { name } of tables) {
        const table = `public.${ident(name)}`;
        let rule;
        if (name === 'user_sessions') {
            rule = 'true'; // the session store has no business column
        } else if (name === 'tenants') {
            rule = `id = ${TENANT_SQL}`;
        } else {
            await client.query(`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS tenant_id INT DEFAULT ${DEFAULT_TENANT}`);
            await client.query(`UPDATE ${table} SET tenant_id = ${DEFAULT_TENANT} WHERE tenant_id IS NULL`);
            await client.query(`ALTER TABLE ${table} ALTER COLUMN tenant_id SET DEFAULT COALESCE(${TENANT_SQL}, ${DEFAULT_TENANT})`);
            rule = `tenant_id = ${TENANT_SQL}`;
        }
        // Replace the old policy, which trusted a "super admin" flag
        await client.query(`DROP POLICY IF EXISTS tenant_isolation_policy ON ${table}`);
        await client.query(`DROP POLICY IF EXISTS ${POLICY} ON ${table}`);
        await client.query(`DROP POLICY IF EXISTS pos_owner_access ON ${table}`);
        await client.query(`ALTER TABLE ${table} ENABLE ROW LEVEL SECURITY`);
        await client.query(`CREATE POLICY ${POLICY} ON ${table} TO ${ROLE} USING (${rule}) WITH CHECK (${rule})`);
        await client.query(`CREATE POLICY pos_owner_access ON ${table} TO CURRENT_USER USING (true) WITH CHECK (true)`);
    }
    // Views otherwise run as their owner and would skip the rules above
    for (const { name } of views) await client.query(`ALTER VIEW public.${ident(name)} SET (security_invoker = true)`);
}

function createTenantIsolation() {
    let finish;
    const ready = new Promise(resolve => { finish = resolve; });

    // Run once after the schema exists, on an owner connection
    const setup = async (pool, attempt = 1) => {
        let client;
        try {
            // Nearly every start finds the work done: then take no lock at all
            if (await alreadyProtected(pool)) { console.log('Tenant isolation active'); return finish(true); }
            client = await pool.connect();
            await client.query('BEGIN');
            await client.query('SET LOCAL statement_timeout = 0');
            // A stuck or frozen instance must not hold everyone else up: Postgres ends its transaction, the others give up waiting
            await client.query("SET LOCAL idle_in_transaction_session_timeout = '90s'");
            await client.query("SET LOCAL lock_timeout = '20s'");
            await client.query('SELECT pg_advisory_xact_lock(724001)'); // one instance at a time
            await protect(client);
            await client.query('COMMIT');
            console.log('Tenant isolation active');
            finish(true);
        } catch (err) {
            if (client) await client.query('ROLLBACK').catch(() => {});
            // Another instance may have finished the work while this one waited
            if (await alreadyProtected(pool).catch(() => false)) { console.log('Tenant isolation active'); return finish(true); }
            if (err.code === '55P03' && attempt < 3) return setup(pool, attempt + 1); // another instance is still working: wait again
            console.error('TENANT ISOLATION IS OFF, only business 1 can be served:', err.message);
            finish(false);
        } finally {
            if (client) client.release();
        }
    };

    // On PgBouncer/Supavisor transaction-mode poolers (:6543 Supabase, :6432 SmarterASP/site4now), backend Postgres
    // sessions can rotate between checkouts, so session state must be re-applied.
    const canCacheOnClient = !/:(6543|6432)\b/.test(process.env.DATABASE_URL || '') && !['6543', '6432'].includes(String(process.env.PGPORT || '').trim());

    // Called on every connection checkout; tenantId is null outside signed-in requests
    const apply = async (client, tenantId) => {
        let want = null;
        if (tenantId !== null) {
            if (await ready) want = String(tenantId);
            else if (String(tenantId) !== String(DEFAULT_TENANT)) throw new Error('Tenant isolation unavailable');
        }
        if (canCacheOnClient && client.__tenant === want) return;
        client.__tenant = undefined; // unknown until both statements succeed
        // One round trip, not two: the business number is digits only, so it is safe to write into the statement
        if (want !== null && !/^\d+$/.test(want)) throw new Error('Bad business number');
        await client.query(want === null ? "RESET ROLE; SELECT set_config('app.current_tenant', '', false)"
            : `SET ROLE ${ROLE}; SELECT set_config('app.current_tenant', '${want}', false)`);
        client.__tenant = want;
    };

    return { setup, apply };
}

module.exports = { createTenantIsolation, ROLE };
