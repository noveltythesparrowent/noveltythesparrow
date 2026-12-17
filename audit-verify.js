/** Is every audit line as it was written? Lines from before the chain began are not covered. */
module.exports = async db => {
    const { rows: [r] } = await db.query('SELECT * FROM verify_audit_trail()');
    return { intact: r.broken === 0 && r.complete, ...r };
};
