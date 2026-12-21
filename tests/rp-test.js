const B = 'http://127.0.0.1:5099';
let bad = 0; const ok = (c, m) => { if (!c) { bad++; console.log('FAIL', m); } };
const login = async email => (await (await fetch(B + '/login', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ email, password: 'secret123' }) })).json()).token;
const call = async (t, path, method = 'GET', body) => { const r = await fetch(B + path, { method, headers: { Authorization: 'Bearer ' + t, 'Content-Type': 'application/json' }, body: body && JSON.stringify(body) }); return { s: r.status, d: await r.json().catch(() => null) }; };
(async () => {
  for (let i = 0; i < 40; i++) { try { await fetch(B + '/login'); break; } catch { await new Promise(r => setTimeout(r, 1000)); } }
  const [ceo, mgr, cash, wh] = await Promise.all(['ceo@a.com', 'admin@a.com', 'cash@a.com', 'wh@a.com'].map(login));
  // make a manager
  await call(ceo, '/api/users', 'POST', { username: 'mg', fullName: 'Mg', email: 'mg@a.com', role: 'manager', store: 'Amasaman', password: 'secret123secret', employeeId: 'M1' });
  const m = (await (await fetch(B + '/login', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ email: 'mg@a.com', password: 'secret123secret' }) })).json()).token;
  ok(m, 'manager login');
  await call(cash, '/api/shifts/open', 'POST', { startCash: 50 });
  const p = (await call(ceo, '/api/warehouse/items/search?q=6001001')).d.items.find(z => z.barcode === '6001001');
  let r = await call(cash, '/api/transactions', 'POST', { items: [{ id: p.id, qty: 4 }], total: 38, status: 'completed', paymentMethod: 'cash' });
  ok(r.s < 300, 'sale ' + r.s + JSON.stringify(r.d));
  const id = r.d && (r.d.transactionId || r.d.id);
  r = await call(m, '/api/transactions', 'POST', { isReturn: true, originalTransactionId: id, items: [{ id: p.id, qty: 1 }] }); ok(r.s < 300, 'return ' + r.s + JSON.stringify(r.d));
  const sup = await call(ceo, '/api/suppliers', 'POST', { name: 'Kasapreko', contact: 'Ama', phone: '020' }); ok(sup.s < 300, 'supplier ' + sup.s + JSON.stringify(sup.d));
  const sid = (await call(ceo, '/api/suppliers')).d[0].id;
  r = await call(m, '/api/warehouse/receive', 'POST', { supplier_id: sid, invoice: 'F1', items: [{ id: p.id, qty: 10, cost: 2 }] }); ok(r.s === 200, 'receive ' + JSON.stringify(r.d));
  await call(m, `/api/warehouse/suppliers/${sid}/payment`, 'POST', { amount: 7 });
  r = await call(m, '/api/expenses', 'POST', { date: new Date().toISOString().slice(0, 10), category: 'Rent', amount: 5, note: '=1+1' }); ok(r.s === 200, 'expense ' + r.s + JSON.stringify(r.d));
  ok((await call(m, '/api/expenses', 'POST', { date: 'x', category: 'Rent', amount: -1 })).s === 400, 'bad expense');
  ok((await call(cash, '/api/expenses', 'POST', { date: '2026-01-01', category: 'x', amount: 1 })).s === 403, 'cashier expense');
  // server-side sales analytics used by the dashboard and profitability pages
  const an = await call(ceo, '/api/sales/analytics?exclude_returns=1');
  ok(an.s === 200, 'analytics ' + an.s + JSON.stringify(an.d));
  if (an.s === 200) {
    ok(an.d.count >= 1 && an.d.revenue >= 38, 'analytics totals ' + JSON.stringify({ c: an.d.count, r: an.d.revenue }));
    ok(Array.isArray(an.d.daily) && Array.isArray(an.d.products) && Array.isArray(an.d.payments) && Array.isArray(an.d.cashiers) && Array.isArray(an.d.stores) && Array.isArray(an.d.missingCost), 'analytics shape');
    ok(an.d.products.some(x => Number(x.qty) >= 4), 'analytics product qty');
    const withRet = await call(ceo, '/api/sales/analytics');
    ok(withRet.s === 200 && withRet.d.count >= an.d.count, 'analytics returns included');
  }
  ok((await call(cash, '/api/sales/analytics')).s === 403, 'analytics cashier forbidden');
  ok((await call(m, '/api/sales/analytics?from=2026-01-01&to=2026-12-31')).s === 200, 'analytics manager ok');
  ok((await call(ceo, '/api/sales/analytics?from=bad&to=2026-12-31')).s === 200, 'analytics ignores bad dates');
  const list = (await call(ceo, '/api/reports-centre')).d;
  console.log('ceo reports', list.length, 'manager reports', (await call(m, '/api/reports-centre')).d.length);
  for (const { key } of list) {
    const x = await call(ceo, '/api/reports-centre/' + key);
    ok(x.s === 200, key + ' ' + x.s + ' ' + JSON.stringify(x.d));
    if (x.s === 200) console.log(key.padEnd(22), 'rows', x.d.rows.length, x.d.kpis.map(k => k.value).join(' | '));
  }
  ok((await call(m, '/api/reports-centre/profit-loss')).s === 403, 'manager P/L blocked');
  ok((await call(m, '/api/reports-centre/trending')).s === 200, 'manager trending');
  ok((await call(cash, '/api/reports-centre/trending')).s === 403, 'cashier blocked');
  ok((await call(wh, '/api/reports-centre')).s === 403, 'warehouse blocked');
  ok((await call(ceo, '/api/reports-centre/__proto__')).s === 404, 'proto');
  ok((await call(ceo, "/api/reports-centre/tax?from=2026-02-31'")).s === 200, 'bad date');
  for (const p of ['/api/ceo/financials', '/api/ceo/branches', '/api/ceo/tax-report', '/api/ceo/approvals/credit-customers', '/api/ceo/approvals/history', '/api/ceo/transactions/high-value', '/api/suppliers', '/api/purchase-orders', '/api/users', '/api/audit-logs', '/api/branches', '/api/taxes', '/api/settings', '/api/insights/day']) { const x = await call(ceo, p); ok(x.s === 200, p + ' ' + x.s); if (p.includes('financials')) console.log('financials', x.d.revenue, x.d.cogs, x.d.opex, x.d.netProfit); }
  console.log('failures', bad);
})();
