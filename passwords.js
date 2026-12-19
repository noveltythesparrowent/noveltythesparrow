/**
 * Password checks. Novelty stores bcrypt hashes. Accounts brought over from the old POS keep that
 * system's ASP.NET Identity (v3, PBKDF2) hash until their first sign-in, when it is replaced with bcrypt,
 * so staff keep the password they already use and no plain password is ever handled.
 */
const crypto = require('crypto');
const bcrypt = require('bcryptjs');

const PRF = { 0: 'sha1', 1: 'sha256', 2: 'sha512' };

/** ASP.NET Identity v3: 0x01 | prf (4) | iterations (4) | salt length (4) | salt | subkey, base64 */
function parseLegacy(stored) {
    if (typeof stored !== 'string' || !/^AQAAAA[A-Za-z0-9+/=]{40,}$/.test(stored)) return null;
    const b = Buffer.from(stored, 'base64');
    if (b.length < 13 || b[0] !== 0x01) return null;
    const prf = PRF[b.readUInt32BE(1)], iterations = b.readUInt32BE(5), saltLength = b.readUInt32BE(9);
    if (!prf || iterations < 1000 || iterations > 1000000 || saltLength < 8 || b.length <= 13 + saltLength) return null;
    return { prf, iterations, salt: b.subarray(13, 13 + saltLength), subkey: b.subarray(13 + saltLength) };
}

const isLegacy = stored => parseLegacy(stored) !== null;

async function verify(password, stored) {
    if (typeof password !== 'string' || !stored) return false;
    const legacy = parseLegacy(stored);
    if (!legacy) return bcrypt.compare(password, stored);
    const derived = await new Promise((resolve, reject) =>
        crypto.pbkdf2(password, legacy.salt, legacy.iterations, legacy.subkey.length, legacy.prf, (e, k) => (e ? reject(e) : resolve(k))));
    return crypto.timingSafeEqual(derived, legacy.subkey);
}

/** After a successful sign-in: replace an old-POS hash with bcrypt. */
async function upgrade(db, userId, password, stored) {
    if (!isLegacy(stored)) return;
    await db.query('UPDATE users SET password = $1 WHERE id = $2 AND password = $3', [await bcrypt.hash(password, 10), userId, stored]);
}

module.exports = { verify, upgrade, isLegacy };
