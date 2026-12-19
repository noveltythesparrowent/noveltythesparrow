/**
 * Per-shop selling prices. products.branch_prices holds the shops that sell an item at their
 * own price, keyed by branch name like stock_levels:
 *     { "NOVELTY THE SPARROW ENTERPRISE -DZORWULU": { "price": 20, "cost_price": 7 } }
 * A shop with no entry sells at the product's own price and cost_price.
 * Shop staff see and sell at their shop's price; admins and CEOs see the product's own price.
 */
const ADMINS = ['admin', 'ceo'];

function parse(value) {
    let obj = value;
    if (typeof obj === 'string') { try { obj = JSON.parse(obj || '{}'); } catch { obj = {}; } }
    return obj && typeof obj === 'object' && !Array.isArray(obj) ? obj : {};
}

// Exact or case-insensitive only: shop names share a prefix, so a partial match could pick another shop.
function keyFor(prices, candidates) {
    const obj = parse(prices);
    const keys = Object.keys(obj);
    for (const cand of [].concat(candidates || []).filter(Boolean)) {
        const c = String(cand).trim();
        const key = keys.find(k => k === c) || keys.find(k => k.trim().toLowerCase() === c.toLowerCase());
        if (key !== undefined && obj[key] && typeof obj[key] === 'object') return key;
    }
    return null;
}

const isNumber = v => v !== undefined && v !== null && v !== '' && Number.isFinite(Number(v));

/** Puts the shop's own price and cost on a product row (keeps the product's own as base_price / base_cost_price). */
function apply(product, candidates) {
    if (!product) return product;
    const obj = parse(product.branch_prices);
    const key = keyFor(obj, candidates);
    if (key === null) return product;
    const own = obj[key];
    if (isNumber(own.price)) { product.base_price = product.price; product.price = Number(own.price); }
    if (isNumber(own.cost_price)) { product.base_cost_price = product.cost_price; product.cost_price = Number(own.cost_price); }
    product.price_shop = key;
    return product;
}

/** Shop staff only; admins and CEOs work with the product's own price. */
const appliesTo = user => !!user && !ADMINS.includes(String(user.role || '').toLowerCase());

module.exports = { parse, keyFor, apply, appliesTo, isNumber };
