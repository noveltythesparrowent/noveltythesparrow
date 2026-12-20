/** Database set-up run when the server starts. */
module.exports = ({ pool }) => {
    // Every cold start used to repeat the whole set-up. Skip it when this file is the one already applied.
    const version = require('crypto').createHash('sha256').update(require('fs').readFileSync(__filename)).digest('hex');
    const applied = async step => (await pool.query('SELECT 1 FROM schema_state WHERE step = $1 AND version = $2', [step, version]).catch(() => ({ rowCount: 0 }))).rowCount > 0;
    const remember = async step => {
        await pool.query('CREATE TABLE IF NOT EXISTS schema_state (step TEXT PRIMARY KEY, version TEXT NOT NULL)');
        await pool.query('INSERT INTO schema_state VALUES ($1, $2) ON CONFLICT (step) DO UPDATE SET version = $2', [step, version]);
    };

// Initialize/Migrate Database Schema
async function initDb() {
    if (await applied('tables')) return;
    let complete = true;
    try {
        await pool.query(`
            -- SaaS Multitenancy Table
            CREATE TABLE IF NOT EXISTS tenants (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255) NOT NULL,
                subscription_status VARCHAR(50) DEFAULT 'Active',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            INSERT INTO tenants (id, name) VALUES (1, 'Default System Business') ON CONFLICT (id) DO NOTHING;
            
            -- Company Portal Core Tables
            CREATE TABLE IF NOT EXISTS companies (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255) NOT NULL,
                tax_id VARCHAR(50),
                phone VARCHAR(50),
                email VARCHAR(255),
                address TEXT,
                registration_number VARCHAR(100),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            ALTER TABLE companies ADD COLUMN IF NOT EXISTS registration_number VARCHAR(100);
        `);

        // Force explicit separate creation for company_users to prevent transaction pooling drops
        await pool.query(`
            CREATE TABLE IF NOT EXISTS company_users (
                id SERIAL PRIMARY KEY,
                company_id INTEGER REFERENCES companies(id),
                company_name VARCHAR(255),
                contact_person VARCHAR(100),
                email VARCHAR(255) UNIQUE NOT NULL,
                password VARCHAR(255) NOT NULL,
                phone VARCHAR(50),
                address TEXT,
                status VARCHAR(20) DEFAULT 'Active',
                role VARCHAR(50) DEFAULT 'business_client',
                tenant_id INT REFERENCES tenants(id) DEFAULT 1,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        `);

        // Databases built from migrations/003 lack these columns
        await pool.query('ALTER TABLE company_users ADD COLUMN IF NOT EXISTS company_id INTEGER REFERENCES companies(id)');
        await pool.query("ALTER TABLE company_users ADD COLUMN IF NOT EXISTS role VARCHAR(50) DEFAULT 'business_client'");
        await pool.query('ALTER TABLE company_users ADD COLUMN IF NOT EXISTS reset_token VARCHAR(255)');
        await pool.query('ALTER TABLE company_users ADD COLUMN IF NOT EXISTS reset_token_expiry TIMESTAMPTZ');

        await pool.query(`
            CREATE TABLE IF NOT EXISTS proforma_invoices (
                id SERIAL PRIMARY KEY,
                company_id INTEGER REFERENCES companies(id),
                invoice_number VARCHAR(100) UNIQUE NOT NULL,
                issue_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                expiry_date TIMESTAMP,
                subtotal DECIMAL(12,2),
                markup_type VARCHAR(20),
                markup_value DECIMAL(12,2),
                markup_amount DECIMAL(12,2),
                discount_type VARCHAR(20),
                discount_value DECIMAL(12,2),
                discount_amount DECIMAL(12,2),
                tax_amount DECIMAL(12,2) DEFAULT 0,
                total_amount DECIMAL(12,2),
                notes TEXT,
                status VARCHAR(20) DEFAULT 'Sent',
                payment_method VARCHAR(50),
                created_by INTEGER REFERENCES users(id),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS proforma_invoice_items (
                id SERIAL PRIMARY KEY,
                proforma_id INTEGER REFERENCES proforma_invoices(id) ON DELETE CASCADE,
                product_id INTEGER,
                barcode VARCHAR(50),
                product_name VARCHAR(255) NOT NULL,
                quantity DECIMAL(12,2) NOT NULL,
                unit_price DECIMAL(12,2) NOT NULL,
                line_total DECIMAL(12,2) NOT NULL
            );

            CREATE TABLE IF NOT EXISTS company_transactions (
                id SERIAL PRIMARY KEY,
                company_id INTEGER REFERENCES companies(id),
                invoice_id INTEGER,
                transaction_type VARCHAR(50),
                amount DECIMAL(12,2),
                created_by INTEGER REFERENCES users(id),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS sales_invoices (
                id SERIAL PRIMARY KEY,
                company_id INTEGER REFERENCES companies(id),
                proforma_id INTEGER REFERENCES proforma_invoices(id),
                invoice_number VARCHAR(100) UNIQUE NOT NULL,
                issue_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                due_date TIMESTAMP,
                subtotal DECIMAL(12,2),
                markup_type VARCHAR(20),
                markup_value DECIMAL(12,2),
                markup_amount DECIMAL(12,2),
                discount_type VARCHAR(20),
                discount_value DECIMAL(12,2),
                discount_amount DECIMAL(12,2),
                tax_amount DECIMAL(12,2) DEFAULT 0,
                paid_amount DECIMAL(12,2) DEFAULT 0,
                total_amount DECIMAL(12,2),
                notes TEXT,
                payment_method VARCHAR(50),
                status VARCHAR(20) DEFAULT 'Unpaid',
                created_by INTEGER REFERENCES users(id),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS sales_invoice_items (
                id SERIAL PRIMARY KEY,
                invoice_id INTEGER REFERENCES sales_invoices(id) ON DELETE CASCADE,
                product_id INTEGER,
                barcode VARCHAR(50),
                product_name VARCHAR(255) NOT NULL,
                quantity DECIMAL(12,2) NOT NULL,
                unit_price DECIMAL(12,2) NOT NULL,
                line_total DECIMAL(12,2) NOT NULL
            );

            -- Ensure barcode and product_id columns exist for migrations
            ALTER TABLE proforma_invoice_items ADD COLUMN IF NOT EXISTS product_id INTEGER;
            ALTER TABLE proforma_invoice_items ADD COLUMN IF NOT EXISTS barcode VARCHAR(50);
            ALTER TABLE sales_invoice_items ADD COLUMN IF NOT EXISTS product_id INTEGER;
            ALTER TABLE sales_invoice_items ADD COLUMN IF NOT EXISTS barcode VARCHAR(50);

            -- Ensure tax columns exist for migrations
            ALTER TABLE proforma_invoices ADD COLUMN IF NOT EXISTS tax_amount DECIMAL(12,2) DEFAULT 0;
            ALTER TABLE proforma_invoices ADD COLUMN IF NOT EXISTS tax_details JSONB;
            ALTER TABLE proforma_invoices ADD COLUMN IF NOT EXISTS payment_method VARCHAR(50);
            ALTER TABLE sales_invoices ADD COLUMN IF NOT EXISTS payment_method VARCHAR(50);
            ALTER TABLE proforma_invoices ADD COLUMN IF NOT EXISTS client_name VARCHAR(255);
            ALTER TABLE sales_invoices ADD COLUMN IF NOT EXISTS tax_amount DECIMAL(12,2) DEFAULT 0;
            ALTER TABLE sales_invoices ADD COLUMN IF NOT EXISTS tax_details JSONB;
            ALTER TABLE sales_invoices ADD COLUMN IF NOT EXISTS client_name VARCHAR(255);
            ALTER TABLE proforma_invoices ADD COLUMN IF NOT EXISTS customer_id INT;
            ALTER TABLE sales_invoices ADD COLUMN IF NOT EXISTS customer_id INT;

            CREATE TABLE IF NOT EXISTS product_batches (
                id SERIAL PRIMARY KEY,
                product_barcode VARCHAR(255),
                batch_number VARCHAR(255),
                expiry_date DATE,
                quantity INT DEFAULT 0,
                quantity_available INT DEFAULT 0,
                quantity_received INT DEFAULT 0,
                branch_id INT DEFAULT 1,
                status VARCHAR(50) DEFAULT 'Active',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            ALTER TABLE product_batches ADD COLUMN IF NOT EXISTS quantity INT DEFAULT 0;
            ALTER TABLE product_batches ADD COLUMN IF NOT EXISTS quantity_available INT DEFAULT 0;
            ALTER TABLE product_batches ADD COLUMN IF NOT EXISTS quantity_received INT DEFAULT 0;
            ALTER TABLE product_batches ADD COLUMN IF NOT EXISTS branch_id INT DEFAULT 1;
            ALTER TABLE product_batches ADD COLUMN IF NOT EXISTS status VARCHAR(50) DEFAULT 'Active';
            
            -- Fix existing data
            UPDATE product_batches SET quantity_available = quantity WHERE quantity_available = 0 AND quantity > 0;
            UPDATE product_batches SET branch_id = 1 WHERE branch_id IS NULL;

            -- Create Branches Table
            CREATE TABLE IF NOT EXISTS branches (
                id SERIAL PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                location VARCHAR(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            
            -- Seed default branches if empty
            INSERT INTO branches (id, name, location) VALUES (1, '${process.env.MAIN_BRANCH_LOCATION || 'Amasaman'}', '${process.env.MAIN_BRANCH_LOCATION || 'Amasaman'}') ON CONFLICT (id) DO NOTHING;
            
            -- Force update legacy initializations
            UPDATE branches SET name = '${process.env.MAIN_BRANCH_LOCATION || 'Amasaman'}', location = '${process.env.MAIN_BRANCH_LOCATION || 'Amasaman'}' WHERE id = 1 AND (name = 'Main Warehouse' OR name = 'Dzorwulu');
            -- No additional dummy branches will be forced into the database.
            -- FIX: Sync branches_id_seq with the actual max id to prevent duplicate key errors
            SELECT setval(pg_get_serial_sequence('branches', 'id'), COALESCE((SELECT MAX(id) FROM branches), 1));

            -- Create Products Table if not exists
            CREATE TABLE IF NOT EXISTS products (
                id SERIAL PRIMARY KEY,
                barcode VARCHAR(50) NOT NULL,
                name VARCHAR(255) NOT NULL,
                category VARCHAR(100),
                price DECIMAL(10,2) NOT NULL,
                cost_price DECIMAL(10,2) DEFAULT 0,
                selling_unit VARCHAR(50) DEFAULT 'Unit',
                packaging_unit VARCHAR(50) DEFAULT 'Box',
                conversion_rate DECIMAL(10,2) DEFAULT 1,
                reorder_level INTEGER DEFAULT 10,
                track_batch BOOLEAN DEFAULT TRUE,
                track_expiry BOOLEAN DEFAULT TRUE,
                stock_levels JSONB,
                stock INTEGER DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            
            -- Add unique constraint on barcode+name combination (not just barcode)
            -- First check for and handle any existing duplicates
            DO $$ 
            DECLARE
                dup_count INTEGER;
            BEGIN
                -- The shop a product belongs to (products brought over from the old POS), and its id there
                ALTER TABLE products ADD COLUMN IF NOT EXISTS shop VARCHAR(100);
                ALTER TABLE products ADD COLUMN IF NOT EXISTS legacy_id INT;
                ALTER TABLE products ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ DEFAULT NULL;
                ALTER TABLE products ADD COLUMN IF NOT EXISTS tenant_id INT DEFAULT 1;
                -- Count duplicates: the same barcode and name may exist once per shop, and any number of times
                -- among old-POS rows (each has its own legacy_id)
                SELECT COUNT(*) INTO dup_count
                FROM (
                    SELECT 1
                    FROM products
                    WHERE deleted_at IS NULL AND barcode IS NOT NULL AND barcode != ''
                    GROUP BY tenant_id, COALESCE(shop, ''), barcode, name, COALESCE(legacy_id, 0)
                    HAVING COUNT(*) > 1
                ) dups;
                
                -- If no duplicates, proceed with constraint change
                IF dup_count = 0 THEN
                    -- Drop the old barcode primary key constraint with CASCADE to remove dependencies
                    ALTER TABLE products DROP CONSTRAINT IF EXISTS products_pkey CASCADE;
                    ALTER TABLE products DROP CONSTRAINT IF EXISTS products_barcode_name_key CASCADE;
                    
                    -- Drop old hard constraint if it exists, replace with partial index
                    -- Partial index allows re-adding a product after it has been soft-deleted
                    ALTER TABLE products DROP CONSTRAINT IF EXISTS products_tenant_barcode_name_key CASCADE;
                    ALTER TABLE products DROP CONSTRAINT IF EXISTS products_barcode_name_key CASCADE;
                    -- Ensure deleted_at column exists BEFORE creating the partial index that references it
                    ALTER TABLE products ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ DEFAULT NULL;
                    ALTER TABLE products ADD COLUMN IF NOT EXISTS tenant_id INT DEFAULT 1;
                    -- Drop old index (may have wrong definition) and recreate with barcode+name
                    DROP INDEX IF EXISTS products_barcode_active_idx;
                    CREATE UNIQUE INDEX IF NOT EXISTS products_barcode_active_idx
                        ON products(tenant_id, (COALESCE(shop, '')), barcode, name, (COALESCE(legacy_id, 0)))
                        WHERE deleted_at IS NULL AND barcode IS NOT NULL AND barcode != '';
                ELSE
                    -- Skip if duplicates exist - keep existing structure
                    RAISE NOTICE 'Skipping unique index creation - % duplicate (barcode,name) pairs found', dup_count;
                END IF;
            END $$;

            -- 1. Initialize stock_levels from stock if missing (Legacy support)
            UPDATE products 
            SET stock_levels = jsonb_build_object('Main Warehouse', stock)
            WHERE (stock_levels IS NULL OR stock_levels = '{}'::jsonb) AND stock > 0;

            -- 2. Force sync total stock from stock_levels (Ensures Dashboard KPI is accurate)
            UPDATE products 
            SET stock = (
                SELECT COALESCE(SUM(value::int), 0) 
                FROM jsonb_each_text(COALESCE(stock_levels, '{}'::jsonb))
            );

            -- Create Users Table if not exists
            CREATE TABLE IF NOT EXISTS users (
                id SERIAL PRIMARY KEY,
                email VARCHAR(255) UNIQUE NOT NULL,
                password VARCHAR(255) NOT NULL,
                name VARCHAR(255),
                role VARCHAR(50),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            -- Ensure users table has all required columns for Staff Management
            ALTER TABLE users ADD COLUMN IF NOT EXISTS username VARCHAR(100) UNIQUE;
            ALTER TABLE users ADD COLUMN IF NOT EXISTS phone VARCHAR(50);
            ALTER TABLE users ADD COLUMN IF NOT EXISTS employee_id VARCHAR(50) UNIQUE;
            ALTER TABLE users ADD COLUMN IF NOT EXISTS status VARCHAR(20) DEFAULT 'Active';
            ALTER TABLE users ADD COLUMN IF NOT EXISTS store_location VARCHAR(100);
            ALTER TABLE users ADD COLUMN IF NOT EXISTS store_id INT;
            ALTER TABLE users ADD COLUMN IF NOT EXISTS reset_token VARCHAR(255);
            ALTER TABLE users ADD COLUMN IF NOT EXISTS reset_token_expiry TIMESTAMPTZ;

            DO $$
            BEGIN
                IF EXISTS (
                    SELECT 1
                    FROM information_schema.columns
                    WHERE table_name = 'users'
                      AND column_name = 'reset_token_expiry'
                      AND data_type = 'timestamp without time zone'
                ) THEN
                    ALTER TABLE users
                        ALTER COLUMN reset_token_expiry
                        TYPE TIMESTAMPTZ
                        USING reset_token_expiry AT TIME ZONE 'UTC';
                END IF;
            END $$;

            -- Update existing users to have Active status if null
            UPDATE users SET status = 'Active' WHERE status IS NULL;
            
            -- Normalize existing emails and roles to lowercase to prevent case-sensitivity issues
            UPDATE users SET email = LOWER(email), role = LOWER(role);

            -- Ensure reorder_level has default
            UPDATE products SET reorder_level = 10 WHERE reorder_level IS NULL;

            /* Create Promotions Table if not exists */
            CREATE TABLE IF NOT EXISTS promotions (
                id SERIAL PRIMARY KEY,
                code VARCHAR(50) UNIQUE NOT NULL,
                discount_percentage DECIMAL(5,2) NOT NULL,
                total_discounted DECIMAL(10,2) DEFAULT 0.00,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            
            -- Ensure total_discounted column exists
           ALTER TABLE promotions ADD COLUMN IF NOT EXISTS total_discounted DECIMAL(10,2) DEFAULT 0.00;
           ALTER TABLE promotions ADD COLUMN IF NOT EXISTS branch_id INT;

           /* Create Promotion Usage Table for Branch Specific Tracking */
           CREATE TABLE IF NOT EXISTS promotion_usage (
                id SERIAL PRIMARY KEY,
                promotion_code VARCHAR(50),
                branch_id INT,
                total_discounted DECIMAL(10,2) DEFAULT 0.00,
                UNIQUE(promotion_code, branch_id)
           );

           -- Create Categories Table
            CREATE TABLE IF NOT EXISTS categories (
                id SERIAL PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                description TEXT,
                branch_id INT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            
            -- Ensure unique constraint on name + branch for categories to support ON CONFLICT
            DO $$ BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'categories_name_branch_id_key') THEN
                    ALTER TABLE categories ADD CONSTRAINT categories_name_branch_id_key UNIQUE (name, branch_id);
                END IF;
            END $$;

            -- Create Suppliers Table
            CREATE TABLE IF NOT EXISTS suppliers (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255) NOT NULL,
                contact_person VARCHAR(100),
                phone VARCHAR(50),
                email VARCHAR(255),
                address TEXT,
                rating INTEGER DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            -- Create Purchase Orders Table
            CREATE TABLE IF NOT EXISTS purchase_orders (
                id SERIAL PRIMARY KEY,
                supplier_id INTEGER,
                status VARCHAR(50) DEFAULT 'Pending',
                total_amount DECIMAL(10, 2) DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            -- Create Transactions Table
            CREATE TABLE IF NOT EXISTS transactions (
                id SERIAL PRIMARY KEY,
                user_id INTEGER,
                store_location VARCHAR(100),
                total_amount DECIMAL(10, 2),
                original_total DECIMAL(10, 2),
                current_total DECIMAL(10, 2),
                payment_method VARCHAR(50),
                receipt_number VARCHAR(100),
                items JSONB,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            ALTER TABLE transactions ADD COLUMN IF NOT EXISTS tax_breakdown JSONB;
            ALTER TABLE transactions ADD COLUMN IF NOT EXISTS original_total DECIMAL(10, 2);
            ALTER TABLE transactions ADD COLUMN IF NOT EXISTS current_total DECIMAL(10, 2);

            CREATE TABLE IF NOT EXISTS refunds (
                id SERIAL PRIMARY KEY,
                transaction_id INTEGER REFERENCES transactions(id),
                original_receipt_number VARCHAR(100),
                refund_receipt_number VARCHAR(100),
                refund_amount DECIMAL(10, 2),
                payment_method VARCHAR(50),
                processed_by INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

           -- Add branch_id to other inventory tables for isolation
           ALTER TABLE categories ADD COLUMN IF NOT EXISTS branch_id INT;
           ALTER TABLE suppliers ADD COLUMN IF NOT EXISTS branch_id INT;
           ALTER TABLE purchase_orders ADD COLUMN IF NOT EXISTS branch_id INT;

            -- Ensure transactions table has status column
            ALTER TABLE transactions ADD COLUMN IF NOT EXISTS status VARCHAR(20) DEFAULT 'completed';
            UPDATE transactions SET status = 'completed' WHERE status IS NULL;
            
            -- Add return tracking columns
            ALTER TABLE transactions ADD COLUMN IF NOT EXISTS is_return BOOLEAN DEFAULT FALSE;
            ALTER TABLE transactions ADD COLUMN IF NOT EXISTS original_transaction_id INTEGER;
            ALTER TABLE transactions ADD COLUMN IF NOT EXISTS return_items JSONB;
            ALTER TABLE transactions ADD COLUMN IF NOT EXISTS has_returns BOOLEAN DEFAULT FALSE;
            
            -- Create Customers Table
            CREATE TABLE IF NOT EXISTS customers (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255) NOT NULL,
                phone VARCHAR(50),
                email VARCHAR(255),
                credit_limit DECIMAL(10,2) DEFAULT 0.00,
                current_balance DECIMAL(10,2) DEFAULT 0.00,
                account_number VARCHAR(10) UNIQUE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            ALTER TABLE customers ADD COLUMN IF NOT EXISTS account_number VARCHAR(10) UNIQUE;
            ALTER TABLE transactions ADD COLUMN IF NOT EXISTS customer_id INT;
            ALTER TABLE transactions ADD COLUMN IF NOT EXISTS customer_name VARCHAR(255);
            ALTER TABLE customers ADD COLUMN IF NOT EXISTS status VARCHAR(20) DEFAULT 'Active';
            ALTER TABLE customers ADD COLUMN IF NOT EXISTS created_by INT;

            ALTER TABLE customers ADD COLUMN IF NOT EXISTS pending_credit_limit DECIMAL(12, 2);

            -- Create Shifts Table
            CREATE TABLE IF NOT EXISTS shifts (
                id SERIAL PRIMARY KEY,
                user_id INTEGER NOT NULL,
                start_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                end_time TIMESTAMP,
                start_cash DECIMAL(10,2) DEFAULT 0,
                end_cash DECIMAL(10,2),
                notes TEXT,
                status VARCHAR(20) DEFAULT 'open'
            );

            -- Create Customer Payments Table (For Statement Generation)
            CREATE TABLE IF NOT EXISTS customer_payments (
                id SERIAL PRIMARY KEY,
                customer_id INTEGER REFERENCES customers(id),
                amount DECIMAL(10, 2) NOT NULL,
                payment_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                recorded_by INTEGER
            );
        `);

        // Fix legacy schema constraints (first_name/last_name) to allow NULLs
        try {
            await pool.query(`
                    DO $$ 
                    BEGIN 
                        IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'customers' AND column_name = 'first_name') THEN 
                            ALTER TABLE customers ALTER COLUMN first_name DROP NOT NULL; 
                        END IF;
                        IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'customers' AND column_name = 'last_name') THEN 
                            ALTER TABLE customers ALTER COLUMN last_name DROP NOT NULL; 
                        END IF;
                    END $$;
                `);
        } catch (e) { console.error('Schema constraint fix error:', e.message); }

        await pool.query(`
            -- Create Expenses Table for Net Profit Calculation
            CREATE TABLE IF NOT EXISTS expenses (
                id SERIAL PRIMARY KEY,
                category VARCHAR(100) NOT NULL, -- Rent, Utilities, Salary, etc.
                amount DECIMAL(10,2) NOT NULL,
                description TEXT,
                expense_date DATE DEFAULT CURRENT_DATE,
                branch_id INT DEFAULT 1,
                created_by INT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            -- Create Activity Logs Table (Audit Trail)
            CREATE TABLE IF NOT EXISTS activity_logs (
                id SERIAL PRIMARY KEY,
                user_id INT,
                action VARCHAR(100),
                details JSONB,
                ip_address VARCHAR(50),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            -- Create System Settings Table
            CREATE TABLE IF NOT EXISTS system_settings (
                id INT PRIMARY KEY,
                store_name VARCHAR(255),
                currency_symbol VARCHAR(50),
                vat_rate DECIMAL(5,2),
                receipt_footer TEXT,
                tax_id VARCHAR(50),
                phone VARCHAR(50),
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            
            -- Add branch_id to system_settings if not exists
            ALTER TABLE system_settings ADD COLUMN IF NOT EXISTS branch_id INT DEFAULT 1;
            ALTER TABLE system_settings ADD COLUMN IF NOT EXISTS tax_id VARCHAR(50);
            ALTER TABLE system_settings ADD COLUMN IF NOT EXISTS phone VARCHAR(50);
            ALTER TABLE system_settings ADD COLUMN IF NOT EXISTS bank_name VARCHAR(255);
            ALTER TABLE system_settings ADD COLUMN IF NOT EXISTS bank_account_name VARCHAR(255);
            ALTER TABLE system_settings ADD COLUMN IF NOT EXISTS bank_account_number VARCHAR(255);
            ALTER TABLE system_settings ADD COLUMN IF NOT EXISTS bank_branch VARCHAR(255);
            ALTER TABLE system_settings ADD COLUMN IF NOT EXISTS momo_number VARCHAR(255);
            ALTER TABLE system_settings ADD COLUMN IF NOT EXISTS momo_name VARCHAR(255);
            
            -- Add credit_auth_code to system_settings
            ALTER TABLE system_settings ADD COLUMN IF NOT EXISTS credit_auth_code VARCHAR(50);
            ALTER TABLE system_settings ALTER COLUMN credit_auth_code DROP DEFAULT;
            ALTER TABLE system_settings ADD COLUMN IF NOT EXISTS credit_auth_code_expiry TIMESTAMP;
            
            -- Add monthly_target to system_settings
            ALTER TABLE system_settings ADD COLUMN IF NOT EXISTS monthly_target DECIMAL(12,2) DEFAULT 50000.00;
            ALTER TABLE system_settings ADD COLUMN IF NOT EXISTS address TEXT;

            -- Ensure unique constraint on branch_id
            DO $$ BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'system_settings_branch_id_key') THEN
                    ALTER TABLE system_settings ADD CONSTRAINT system_settings_branch_id_key UNIQUE (branch_id);
                END IF;
            END $$;



            -- Create Customer Ledger Table (Part 2 Implementation)
            CREATE TABLE IF NOT EXISTS customer_ledger (
                id SERIAL PRIMARY KEY,
                customer_id INTEGER NOT NULL,
                date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                description VARCHAR(255),
                type VARCHAR(50),
                debit DECIMAL(12, 2) DEFAULT 0.00,
                credit DECIMAL(12, 2) DEFAULT 0.00,
                balance DECIMAL(12, 2) DEFAULT 0.00,
                transaction_id INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS idx_ledger_customer_date ON customer_ledger(customer_id, date);

            -- Backfill Ledger if empty (Ensures existing data appears in statements)
            DO $$
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM customer_ledger LIMIT 1) THEN
                    -- Insert Sales
                    INSERT INTO customer_ledger (customer_id, date, description, type, debit, credit, transaction_id)
                    SELECT customer_id, created_at, COALESCE(receipt_number, 'TRX') || ' (Sale)', 'SALE', total_amount, 0, id
                    FROM transactions WHERE payment_method = 'credit' AND customer_id IS NOT NULL AND status = 'completed';
                    
                    -- Insert Payments
                    INSERT INTO customer_ledger (customer_id, date, description, type, debit, credit)
                    SELECT customer_id, payment_date, 'Payment Received', 'PAYMENT', 0, amount FROM customer_payments;
                END IF;
            END $$;

            -- FIX: Backfill store_id for users who have a location but no ID (Ensures Managers see correct VAT)
            UPDATE users u
            SET store_id = b.id
            FROM branches b
            WHERE (LOWER(u.store_location) = LOWER(b.location) OR LOWER(u.store_location) = LOWER(b.name))
            AND u.store_id IS NULL;
        `);

        // --- SOFT DELETE MIGRATION (Data Retention Compliance) ---
        // Records are never physically removed. deleted_at timestamp marks when they were "deleted".
        await pool.query(`
            ALTER TABLE users         ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
            ALTER TABLE products      ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
            ALTER TABLE categories    ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
            ALTER TABLE suppliers     ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
            ALTER TABLE customers     ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
            ALTER TABLE branches      ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
            ALTER TABLE branches      ADD COLUMN IF NOT EXISTS is_main BOOLEAN DEFAULT FALSE;
            ALTER TABLE promotions    ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
            -- Ensure branch 1 is the main branch if no main branch is set yet
            UPDATE branches SET is_main = TRUE WHERE id = 1 AND NOT EXISTS (SELECT 1 FROM branches WHERE is_main = TRUE);
            -- Shops that sell an item at their own price (see branch-prices.js)
            ALTER TABLE products      ADD COLUMN IF NOT EXISTS branch_prices JSONB DEFAULT '{}'::jsonb;
            -- When a product last changed (price, stock, anything): tills fetch only what changed since their last look
            ALTER TABLE products      ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT NOW();
            CREATE INDEX IF NOT EXISTS idx_products_updated_at ON products (tenant_id, updated_at);
            CREATE OR REPLACE FUNCTION products_touch_updated_at() RETURNS trigger AS $t$
            BEGIN NEW.updated_at := NOW(); RETURN NEW; END $t$ LANGUAGE plpgsql;
            DROP TRIGGER IF EXISTS products_touch_updated_at ON products;
            CREATE TRIGGER products_touch_updated_at BEFORE INSERT OR UPDATE ON products
                FOR EACH ROW EXECUTE FUNCTION products_touch_updated_at();
            -- Shops allowed to sell below zero. Starts as the main shop, which was the rule before this setting.
            ALTER TABLE branches      ADD COLUMN IF NOT EXISTS allow_negative_stock BOOLEAN;
            UPDATE branches SET allow_negative_stock = (is_main = TRUE) WHERE allow_negative_stock IS NULL;
            ALTER TABLE branches      ALTER COLUMN allow_negative_stock SET DEFAULT FALSE;

            -- Partial unique indexes: uniqueness ONLY enforced on active (non-deleted) records.
            -- This allows re-creation of the same email/barcode/code after a soft delete.
            CREATE UNIQUE INDEX IF NOT EXISTS users_email_active_idx
                ON users(LOWER(email)) WHERE deleted_at IS NULL;
            CREATE UNIQUE INDEX IF NOT EXISTS users_username_active_idx
                ON users(username) WHERE deleted_at IS NULL AND username IS NOT NULL;
            CREATE UNIQUE INDEX IF NOT EXISTS users_employee_id_active_idx
                ON users(employee_id) WHERE deleted_at IS NULL AND employee_id IS NOT NULL;
            ALTER TABLE promotions ADD COLUMN IF NOT EXISTS tenant_id INT DEFAULT 1;
            CREATE UNIQUE INDEX IF NOT EXISTS promotions_code_tenant_active_idx
                ON promotions(code, tenant_id) WHERE deleted_at IS NULL;
            CREATE UNIQUE INDEX IF NOT EXISTS customers_account_number_active_idx
                ON customers(account_number) WHERE deleted_at IS NULL AND account_number IS NOT NULL;
        `);

        // --- ENHANCED INVENTORY TABLES (Fix for 500 Errors) ---
        await pool.query(`
            -- Shelf Management
            CREATE TABLE IF NOT EXISTS shelf_inventory (
                id SERIAL PRIMARY KEY,
                product_barcode VARCHAR(50),
                quantity_on_shelf INTEGER DEFAULT 0,
                store_quantity INTEGER DEFAULT 0,
                branch_id INTEGER,
                last_verified TIMESTAMP,
                staff_id INTEGER,
                notes TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(product_barcode, branch_id)
            );
            
            -- Fix: Ensure branch_id exists on shelf_inventory (Migration for existing tables)
            ALTER TABLE shelf_inventory ADD COLUMN IF NOT EXISTS branch_id INTEGER;
            
            -- Fix: Update unique constraint to include branch_id if it was previously just product_barcode
            DO $$ BEGIN
                IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'shelf_inventory_product_barcode_key') THEN
                    ALTER TABLE shelf_inventory DROP CONSTRAINT shelf_inventory_product_barcode_key;
                    ALTER TABLE shelf_inventory ADD CONSTRAINT shelf_inventory_product_barcode_branch_id_key UNIQUE (product_barcode, branch_id);
                END IF;
            END $$;

            CREATE TABLE IF NOT EXISTS shelf_movements (
                id SERIAL PRIMARY KEY,
                product_barcode VARCHAR(50),
                movement_type VARCHAR(50),
                quantity INTEGER,
                staff_id INTEGER,
                from_location VARCHAR(100),
                to_location VARCHAR(100),
                branch_id INTEGER,
                notes TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            -- Stock Adjustments
            CREATE TABLE IF NOT EXISTS stock_adjustments (
                id SERIAL PRIMARY KEY,
                product_barcode VARCHAR(50),
                adjustment_type VARCHAR(50),
                quantity_adjusted INTEGER,
                reason TEXT,
                approver_id INTEGER,
                branch_id INTEGER,
                approved_at TIMESTAMP,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            -- Stock Takes
            CREATE TABLE IF NOT EXISTS stock_takes (
                id SERIAL PRIMARY KEY,
                stock_take_date DATE,
                branch_id INTEGER,
                created_by INTEGER,
                approved_by INTEGER,
                status VARCHAR(50) DEFAULT 'In Progress',
                variance_total DECIMAL(10,2),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                completed_at TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS stock_take_items (
                id SERIAL PRIMARY KEY,
                stock_take_id INTEGER REFERENCES stock_takes(id) ON DELETE CASCADE,
                product_barcode VARCHAR(50),
                physical_count INTEGER,
                system_count INTEGER,
                variance INTEGER,
                variance_reason VARCHAR(255),
                counted_by VARCHAR(100),
                counted_at TIMESTAMP
            );

            -- Reorder Alerts
            CREATE TABLE IF NOT EXISTS reorder_alerts (
                id SERIAL PRIMARY KEY,
                product_barcode VARCHAR(50),
                current_stock INTEGER,
                reorder_level INTEGER,
                suggested_quantity INTEGER,
                priority VARCHAR(20),
                status VARCHAR(50) DEFAULT 'Active',
                branch_id INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                acknowledged_at TIMESTAMP,
                UNIQUE(product_barcode)
            );

            -- Inventory Audit Log
            CREATE TABLE IF NOT EXISTS inventory_audit_log (
                id SERIAL PRIMARY KEY,
                action_type VARCHAR(100),
                product_barcode VARCHAR(50),
                quantity_before INTEGER,
                quantity_after INTEGER,
                reference_id INTEGER,
                reference_type VARCHAR(50),
                user_id INTEGER,
                branch_id INTEGER,
                notes TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            
            -- Goods Received
            CREATE TABLE IF NOT EXISTS goods_received (
                id SERIAL PRIMARY KEY,
                po_id INTEGER,
                product_barcode VARCHAR(50),
                quantity_received INTEGER,
                quantity_packaging_units INTEGER,
                unit_cost DECIMAL(10,2),
                batch_number VARCHAR(100),
                expiry_date DATE,
                received_by INTEGER,
                invoice_number VARCHAR(100),
                branch_id INTEGER,
                received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            -- Create Stock Transfers Table
            CREATE TABLE IF NOT EXISTS stock_transfers (
                id SERIAL PRIMARY KEY,
                transfer_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                from_branch_id INTEGER,
                to_branch_id INTEGER,
                status VARCHAR(50) DEFAULT 'Pending',
                created_by INTEGER,
                tenant_id INT REFERENCES tenants(id) DEFAULT 1
            );
            
            -- Ensure stock_transfers has all columns
            ALTER TABLE stock_transfers ADD COLUMN IF NOT EXISTS branch_id INT;
            ALTER TABLE stock_transfers ADD COLUMN IF NOT EXISTS confirmed_by INT;
            ALTER TABLE stock_transfers ADD COLUMN IF NOT EXISTS confirmed_at TIMESTAMP;
            ALTER TABLE stock_transfers ADD COLUMN IF NOT EXISTS notes TEXT;
            ALTER TABLE stock_transfers ADD COLUMN IF NOT EXISTS from_location VARCHAR(255);
            ALTER TABLE stock_transfers ADD COLUMN IF NOT EXISTS to_location VARCHAR(255);
            ALTER TABLE stock_transfers ADD COLUMN IF NOT EXISTS items JSONB;
            ALTER TABLE stock_transfers ADD COLUMN IF NOT EXISTS transfer_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP;
            ALTER TABLE stock_transfers ADD COLUMN IF NOT EXISTS created_by INTEGER;
            ALTER TABLE stock_transfers ADD COLUMN IF NOT EXISTS status VARCHAR(50) DEFAULT 'Pending';
            ALTER TABLE stock_transfers ADD COLUMN IF NOT EXISTS tenant_id INT DEFAULT 1;

            CREATE TABLE IF NOT EXISTS stock_transfer_items (
                id SERIAL PRIMARY KEY,
                transfer_id INTEGER REFERENCES stock_transfers(id) ON DELETE CASCADE,
                product_barcode VARCHAR(50),
                quantity_sent INTEGER,
                quantity_received INTEGER,
                unit_cost DECIMAL(10,2),
                batch_number VARCHAR(100),
                expiry_date DATE
            );
            
            -- Price Lists
            CREATE TABLE IF NOT EXISTS price_lists (
                id SERIAL PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                list_type VARCHAR(50),
                branch_id INTEGER,
                effective_date DATE,
                status VARCHAR(20) DEFAULT 'Active',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS price_list_items (
                id SERIAL PRIMARY KEY,
                price_list_id INTEGER REFERENCES price_lists(id) ON DELETE CASCADE,
                product_barcode VARCHAR(50),
                markup_percentage DECIMAL(5,2),
                selling_price DECIMAL(10,2),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            -- Ensure unique constraint on product_batches for ON CONFLICT clauses
            DO $$ BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'product_batches_barcode_batch_branch_key') THEN
                    ALTER TABLE product_batches ADD CONSTRAINT product_batches_barcode_batch_branch_key UNIQUE (product_barcode, batch_number, branch_id);
                END IF;
            END $$;
        `);

        // --- TAX MANAGEMENT TABLES ---
        await pool.query(`
            CREATE TABLE IF NOT EXISTS tax_rules (
                id SERIAL PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                rate DECIMAL(5,2) NOT NULL,
                branch_id INTEGER,
                status VARCHAR(20) DEFAULT 'Active',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            -- Add branch_id column if it doesn't exist
            DO $$ BEGIN
                IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='tax_rules' AND column_name='branch_id') THEN
                    ALTER TABLE tax_rules ADD COLUMN branch_id INTEGER;
                END IF;
            END $$;

            -- Migration: Set branch_id = 1 for any legacy rules where it is currently NULL
            -- This prevents them from leaking into other portals/branches
            UPDATE tax_rules SET branch_id = 1 WHERE branch_id IS NULL;
            
            -- Add soft-delete column for tax_rules
            ALTER TABLE tax_rules ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;

            -- The column must exist before the clean-up below reads it (new databases lack it)
            ALTER TABLE tax_rules ADD COLUMN IF NOT EXISTS tenant_id INTEGER DEFAULT 1;

            -- Deduplicate any active tax_rules with the same (tenant_id, branch_id, lower(name))
            UPDATE tax_rules t
            SET deleted_at = NOW()
            WHERE t.deleted_at IS NULL
              AND EXISTS (
                  SELECT 1 FROM tax_rules newer
                  WHERE newer.deleted_at IS NULL
                    AND COALESCE(newer.tenant_id, 1) = COALESCE(t.tenant_id, 1)
                    AND COALESCE(newer.branch_id, 1) = COALESCE(t.branch_id, 1)
                    AND LOWER(TRIM(newer.name)) = LOWER(TRIM(t.name))
                    AND newer.id > t.id
              );

            CREATE UNIQUE INDEX IF NOT EXISTS tax_rules_branch_name_active_idx
                ON tax_rules (COALESCE(tenant_id, 1), COALESCE(branch_id, 1), LOWER(TRIM(name)))
                WHERE deleted_at IS NULL;
        `);
        // MULTI-TENANT ISOLATION MIGRATIONS
        await pool.query(`
            ALTER TABLE users ADD COLUMN IF NOT EXISTS tenant_id INT REFERENCES tenants(id) DEFAULT 1;
            ALTER TABLE branches ADD COLUMN IF NOT EXISTS tenant_id INT REFERENCES tenants(id) DEFAULT 1;
            ALTER TABLE products ADD COLUMN IF NOT EXISTS tenant_id INT REFERENCES tenants(id) DEFAULT 1;
            ALTER TABLE categories ADD COLUMN IF NOT EXISTS tenant_id INT REFERENCES tenants(id) DEFAULT 1;
            ALTER TABLE suppliers ADD COLUMN IF NOT EXISTS tenant_id INT REFERENCES tenants(id) DEFAULT 1;
            ALTER TABLE transactions ADD COLUMN IF NOT EXISTS tenant_id INT REFERENCES tenants(id) DEFAULT 1;
            ALTER TABLE purchase_orders ADD COLUMN IF NOT EXISTS tenant_id INT REFERENCES tenants(id) DEFAULT 1;
            ALTER TABLE expenses ADD COLUMN IF NOT EXISTS tenant_id INT REFERENCES tenants(id) DEFAULT 1;
            ALTER TABLE shifts ADD COLUMN IF NOT EXISTS tenant_id INT REFERENCES tenants(id) DEFAULT 1;
            ALTER TABLE refunds ADD COLUMN IF NOT EXISTS tenant_id INT REFERENCES tenants(id) DEFAULT 1;
            ALTER TABLE customers ADD COLUMN IF NOT EXISTS tenant_id INT REFERENCES tenants(id) DEFAULT 1;
            ALTER TABLE promotions ADD COLUMN IF NOT EXISTS tenant_id INT REFERENCES tenants(id) DEFAULT 1;

            UPDATE users SET tenant_id = 1 WHERE tenant_id IS NULL;
            UPDATE branches SET tenant_id = 1 WHERE tenant_id IS NULL;
            UPDATE products SET tenant_id = 1 WHERE tenant_id IS NULL;
            UPDATE categories SET tenant_id = 1 WHERE tenant_id IS NULL;
            UPDATE suppliers SET tenant_id = 1 WHERE tenant_id IS NULL;
            UPDATE transactions SET tenant_id = 1 WHERE tenant_id IS NULL;
            UPDATE purchase_orders SET tenant_id = 1 WHERE tenant_id IS NULL;
            UPDATE expenses SET tenant_id = 1 WHERE tenant_id IS NULL;
            UPDATE shifts SET tenant_id = 1 WHERE tenant_id IS NULL;
            UPDATE refunds SET tenant_id = 1 WHERE tenant_id IS NULL;
            UPDATE customers SET tenant_id = 1 WHERE tenant_id IS NULL;
            UPDATE promotions SET tenant_id = 1 WHERE tenant_id IS NULL;
        `);



        // Composite Indexes for Enterprise Multitenancy and Scalability
        const compositeIndexes = [
            `ALTER TABLE transactions ADD COLUMN IF NOT EXISTS idempotency_key VARCHAR(100),
                ADD COLUMN IF NOT EXISTS stock_applied BOOLEAN,
                ADD COLUMN IF NOT EXISTS payment_reference VARCHAR(255),
                ADD COLUMN IF NOT EXISTS promo_code VARCHAR(50),
                ADD COLUMN IF NOT EXISTS discount_amount DECIMAL(12, 2)`,
            `CREATE UNIQUE INDEX IF NOT EXISTS transactions_idempotency_idx ON transactions (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL`,
            `CREATE INDEX IF NOT EXISTS idx_transactions_tenant_created ON transactions (tenant_id, created_at DESC)`,
            `CREATE INDEX IF NOT EXISTS idx_customers_tenant_phone ON customers (tenant_id, phone)`,
            `CREATE INDEX IF NOT EXISTS idx_activity_logs_tenant_created ON activity_logs (tenant_id, created_at DESC)`
        ];
        for (const idxQuery of compositeIndexes) {
            try {
                await pool.query(idxQuery);
            } catch (idxErr) {
                complete = false; // try again next start
                // Graceful skip if table not created yet
            }
        }

        // Every table carries the business number the app filters on. Tenant isolation adds it too, but only
        // when the database lets the app create its pos_tenant role, which shared hosting (SmarterASP) does not.
        await pool.query(`
            DO $$
            DECLARE t RECORD;
            BEGIN
                FOR t IN SELECT c.relname FROM pg_class c
                         WHERE c.relnamespace = 'public'::regnamespace AND c.relkind = 'r'
                           AND c.relname NOT IN ('tenants', 'schema_state', 'user_sessions')
                           AND NOT EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attname = 'tenant_id' AND NOT a.attisdropped)
                LOOP
                    EXECUTE format('ALTER TABLE public.%I ADD COLUMN tenant_id INT DEFAULT 1', t.relname);
                END LOOP;
            END $$;
        `);

        console.log('Database schema checked/updated');
        if (complete) await remember('tables');
    } catch (err) {
        console.error('DB Init Error:', err);
    }
}

// The audit trail is add-only. The one exception fills in a missing shop owner and nothing else.
async function lockAuditTrail() {
    if (await applied('audit')) return;
    try {
        await pool.query(`CREATE OR REPLACE FUNCTION keep_audit_trail() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF TG_OP = 'UPDATE' AND to_jsonb(OLD)->>'tenant_id' IS NULL AND to_jsonb(NEW) - 'tenant_id' = to_jsonb(OLD) - 'tenant_id' THEN
                    RETURN NEW;
                END IF;
                RAISE EXCEPTION 'The audit trail cannot be changed';
            END $$`);
        await pool.query('CREATE OR REPLACE TRIGGER activity_logs_append_only BEFORE UPDATE OR DELETE ON activity_logs FOR EACH ROW EXECUTE FUNCTION keep_audit_trail()');
        await pool.query('CREATE OR REPLACE TRIGGER activity_logs_no_truncate BEFORE TRUNCATE ON activity_logs FOR EACH STATEMENT EXECUTE FUNCTION keep_audit_trail()');
        // Each line carries a fingerprint of itself and the one before, so a quiet edit or removal shows
        await pool.query(`
            ALTER TABLE activity_logs ADD COLUMN IF NOT EXISTS chain_seq BIGINT, ADD COLUMN IF NOT EXISTS prev_hash TEXT, ADD COLUMN IF NOT EXISTS hash TEXT;
            CREATE TABLE IF NOT EXISTS audit_head (id INT PRIMARY KEY, seq BIGINT NOT NULL, hash TEXT NOT NULL);
            INSERT INTO audit_head VALUES (1, 0, '') ON CONFLICT DO NOTHING;
            CREATE OR REPLACE FUNCTION audit_fingerprint(line activity_logs) RETURNS text LANGUAGE sql AS $f$
                SELECT encode(sha256(convert_to(COALESCE(line.prev_hash, '') || (to_jsonb(line) - 'hash' - 'prev_hash' - 'tenant_id')::text, 'UTF8')), 'hex')
            $f$;
            CREATE OR REPLACE FUNCTION chain_audit_line() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = public AS $f$
            BEGIN
                SELECT seq + 1, hash INTO NEW.chain_seq, NEW.prev_hash FROM audit_head WHERE id = 1 FOR UPDATE;
                NEW.hash := audit_fingerprint(NEW);
                UPDATE audit_head SET seq = NEW.chain_seq, hash = NEW.hash WHERE id = 1;
                RETURN NEW;
            END $f$;
            CREATE OR REPLACE TRIGGER activity_logs_chain BEFORE INSERT ON activity_logs FOR EACH ROW EXECUTE FUNCTION chain_audit_line();
            -- Runs as the owner, so it checks every line whoever asks
            CREATE OR REPLACE FUNCTION verify_audit_trail(OUT checked int, OUT broken int, OUT complete boolean) LANGUAGE sql SECURITY DEFINER SET search_path = public AS $f$
                WITH lines AS (
                    SELECT chain_seq, prev_hash, hash, audit_fingerprint(a) AS expected,
                           LAG(hash) OVER (ORDER BY chain_seq) AS before, LAG(chain_seq) OVER (ORDER BY chain_seq) AS before_seq
                    FROM activity_logs a WHERE chain_seq IS NOT NULL
                )
                SELECT COUNT(*)::int,
                       (COUNT(*) FILTER (WHERE hash <> expected OR (before IS NOT NULL AND (prev_hash <> before OR chain_seq <> before_seq + 1))))::int,
                       COALESCE(MAX(chain_seq), 0) = (SELECT seq FROM audit_head WHERE id = 1)
                FROM lines
            $f$;
        `);
        // The request role may add lines, never move the marker itself
        await pool.query(`DO $f$ BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pos_tenant') THEN REVOKE ALL ON audit_head FROM pos_tenant; END IF;
        END $f$`);
        await remember('audit');
    } catch (err) {
        console.error('Audit trail lock failed:', err.message);
    }
}

    return { initDb, lockAuditTrail };
};
