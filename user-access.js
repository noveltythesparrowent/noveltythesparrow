/**
 * Who may manage which staff accounts.
 * - admin / ceo: any staff account in their own business.
 * - manager: cashiers and tellers in their own business (and their own profile,
 *   without changing its role).
 * - everyone else, including company (B2B) logins: nothing.
 */
const RANK = { cashier: 1, teller: 1, warehouse: 1, manager: 2, store_manager: 2, admin: 3, ceo: 3 };
const TOP = 3;
const MIN_PASSWORD = 6; // matches the login form's minimum

const rankOf = role => RANK[String(role || '').toLowerCase()] || 0;

/** May `actor` give an account this role? */
const canAssign = (actor, role) => {
    const rank = rankOf(role);
    if (!rank) return false;
    return rankOf(actor.role) === TOP || rank < rankOf(actor.role);
};

/** May `actor` change this existing account? (Same business is checked by the query.) */
const canManage = (actor, target) => {
    if (rankOf(actor.role) === TOP) return true;
    const rank = rankOf(target.role); // unknown roles are off limits to managers
    return rank > 0 && rank < rankOf(actor.role);
};

function createUserAccess(pool) {
    // Role and business come from the database, not the token, so a demoted or
    // deleted manager loses access at once. Company logins are refused first
    // because their IDs overlap staff IDs.
    const requireUserManager = async (req, res, next) => {
        const deny = () => res.status(403).json({ message: 'Unauthorized' });
        try {
            if (rankOf(req.user.role) < 2) return deny();
            const { rows } = await pool.query(
                'SELECT id, role, status, tenant_id, store_location FROM users WHERE id = $1 AND deleted_at IS NULL',
                [req.user.id]
            );
            const actor = rows[0];
            if (!actor || actor.status !== 'Active' || rankOf(actor.role) < 2) return deny();
            req.actor = { ...actor, role: actor.role.toLowerCase(), tenant_id: actor.tenant_id || 1 };
            next();
        } catch (err) {
            console.error(err);
            res.status(500).json({ message: 'Server error' });
        }
    };

    // Loads req.params.id from the caller's business only.
    const loadTarget = async (req, res, next) => {
        const notFound = () => res.status(404).json({ message: 'User not found' });
        if (!/^\d+$/.test(req.params.id)) return notFound();
        try {
            const { rows } = await pool.query(
                'SELECT id, role, status FROM users WHERE id = $1 AND COALESCE(tenant_id, 1) = $2 AND deleted_at IS NULL',
                [req.params.id, req.actor.tenant_id]
            );
            if (!rows[0]) return notFound();
            req.targetUser = rows[0];
            next();
        } catch (err) {
            console.error(err);
            res.status(500).json({ message: 'Server error' });
        }
    };

    return { requireUserManager, loadTarget };
}

const isSelf = req => String(req.targetUser.id) === String(req.actor.id);
const validPassword = p => typeof p === 'string' && p.length >= MIN_PASSWORD;

module.exports = { createUserAccess, canAssign, canManage, isSelf, validPassword, MIN_PASSWORD };
