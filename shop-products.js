/**
 * Products brought over from the old POS belong to one shop (products.shop); products made in Novelty by an
 * admin are shared (shop NULL). These find the one product a shop means, and a shop's own copy of another
 * shop's product when stock moves between them.
 */
const ADMIN_ROLES = ['admin', 'ceo'];

// A shop's own copy of a product another shop owns (same barcode and name), made when stock first arrives
async function copyInShop(db, productId, shop, tenantId) {
    const src = (await db.query('SELECT * FROM products WHERE id = $1 AND COALESCE(tenant_id, 1) = $2 FOR UPDATE', [productId, tenantId])).rows[0];
    if (!src) throw new Error(`Product ${productId} not found`);
    if (!src.shop || String(src.shop).toLowerCase() === String(shop).toLowerCase()) return src.id; // shared, or already that shop's
    const own = (await db.query(
        `SELECT id FROM products WHERE COALESCE(tenant_id, 1) = $1 AND deleted_at IS NULL AND LOWER(shop) = LOWER($2)
           AND barcode = $3 AND name = $4 ORDER BY id LIMIT 1 FOR UPDATE`, [tenantId, shop, src.barcode, src.name])).rows[0];
    if (own) return own.id;
    const made = await db.query(
        `INSERT INTO products (barcode, name, category, price, cost_price, stock, stock_levels, selling_unit, packaging_unit,
            conversion_rate, reorder_level, track_batch, track_expiry, tenant_id, shop)
         VALUES ($1, $2, $3, $4, $5, 0, $6, $7, $8, $9, $10, $11, $12, $13, $14) RETURNING id`,
        [src.barcode, src.name, src.category, src.price, src.cost_price, JSON.stringify({ [shop]: 0 }), src.selling_unit, src.packaging_unit,
            src.conversion_rate, src.reorder_level, src.track_batch, src.track_expiry, src.tenant_id || tenantId, shop]);
    return made.rows[0].id;
}
const ownShopFor = (user, branch) => (ADMIN_ROLES.includes(String(user.role || '').toLowerCase()) ? null : branch || null);
async function productInShop(db, { id, barcode, shop, tenantId, lock = false }) {
    const forUpdate = lock ? ' FOR UPDATE' : '';
    if (id) {
        const r = await db.query(`SELECT * FROM products WHERE id = $1 AND COALESCE(tenant_id, 1) = $2 AND deleted_at IS NULL${forUpdate}`, [id, tenantId]);
        return { product: r.rows[0] || null };
    }
    const code = String(barcode || '').trim();
    if (!code) return { product: null, reason: 'Products without a barcode must be picked from the list' };
    const r = await db.query(
        `SELECT * FROM products WHERE barcode = $1 AND COALESCE(tenant_id, 1) = $2 AND deleted_at IS NULL
           AND (shop IS NULL OR LOWER(shop) = LOWER($3))
         ORDER BY (LOWER(COALESCE(shop, '')) = LOWER($3)) DESC, id${forUpdate}`, [code, tenantId, shop || '']);
    if (r.rows.length > 1 && r.rows.filter(x => String(x.name) !== String(r.rows[0].name)).length) {
        return { product: null, reason: `Several products at ${shop} share barcode ${code}: pick the one you mean from the list` };
    }
    return { product: r.rows[0] || null };
}
module.exports = { ADMIN_ROLES, ownShopFor, productInShop, copyInShop };
