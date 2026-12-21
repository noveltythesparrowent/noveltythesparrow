        frame();
        const c = (key, label, type, filter, html) => ({ key, label, type, filter, html });
        const card = (title, id, extra = '') => `<div class="card"><h2>${title}</h2>${extra}<div id="${id}">Loading…</div></div>`;
        const tag = (text, tone = '') => `<span class="tag ${tone}">${esc(text)}</span>`;
        const button = (act, id, label, main) => `<button type="button" class="btn small${main ? ' main' : ''}" data-act="${act}" data-id="${esc(id)}">${label}</button> `;
        const table = (id, columns, rows, options) => dataTable($(id), columns, rows, { name: id, ...options });
        const iso = d => new Date(d.getTime() - d.getTimezoneOffset() * 60000).toISOString().slice(0, 10);
        const now = new Date();
        const range = { from: iso(new Date(now.getFullYear(), now.getMonth(), 1)), to: iso(now), branch: 'All Branches' };
        let actions = {};
        let turn = 0;

        /** A dialog form. fields: [name, label, type, value, options]. */
        function ask(title, fields, save, label = 'Save') {
            const box = $('dialog');
            box.innerHTML = `<form><h2>${esc(title)}</h2>${fields.map(([name, text, type = 'text', value = '', options]) => `<div class="field"><label for="f_${name}">${esc(text)}</label>${options
                ? `<select id="f_${name}" name="${name}">${options.map(([v, t]) => `<option value="${esc(v)}"${String(v) === String(value) ? ' selected' : ''}>${esc(t)}</option>`).join('')}</select>`
                : `<input id="f_${name}" name="${name}" type="${type}" value="${esc(value)}"${type === 'number' ? ' step="0.01" min="0"' : ''}${/optional/.test(text) ? '' : ' required'}>`}</div>`).join('')}
                <div class="actions"><button type="button" class="btn" value="cancel">Cancel</button><button class="btn main">${esc(label)}</button></div></form>`;
            box.querySelector('[value=cancel]').onclick = () => box.close();
            box.querySelector('form').onsubmit = async e => {
                e.preventDefault();
                try { await save(Object.fromEntries(new FormData(e.target))); box.close(); say('Saved'); open(); }
                catch (err) { say(err.message, true); }
            };
            box.showModal();
        }
        async function act(question, path, method, body) {
            if (!confirm(question)) return;
            try { await api(path, method, body); say('Done'); open(); } catch (err) { say(err.message, true); }
        }
        let _branchesCache = null, _branchesAt = 0;
        const branchList = async (fresh = false) => {
            if (!fresh && _branchesCache && Date.now() - _branchesAt < 15000) return _branchesCache;
            _branchesCache = await api('/api/branches');
            _branchesAt = Date.now();
            return _branchesCache;
        };
        const branchOptions = async () => (await branchList()).map(b => [b.location || b.name, b.name]);
        const period = () => `?startDate=${range.from}&endDate=${range.to}`;
        const dateTools = () => `<div><label for="from">From</label><input type="date" id="from" value="${range.from}"></div><div><label for="to">To</label><input type="date" id="to" value="${range.to}"></div>`;
        const branchPicker = async () => {
            const branches = await branchList();
            return `<div><label for="branch">Branch</label><select id="branch"><option value="All Branches">All Branches</option>${branches.map(b => `<option value="${esc(b.name)}"${b.name === range.branch ? ' selected' : ''}>${esc(b.name)}</option>`).join('')}</select></div>`;
        };

        const VIEWS = {
            overview: {
                title: 'Executive overview', sub: 'Financial performance, daily velocity, staff output, and stock risk across the business.',
                async tools() {
                    return `${await branchPicker()}${dateTools()}`;
                },
                async draw() {
                    const branches = await branchList();
                    const picked = range.branch !== 'All Branches' ? branches.find(b => b.name === range.branch || b.location === range.branch) : null;
                    const bQuery = picked ? `&branch=${picked.id}` : '';
                    const query = `?from=${range.from}&to=${range.to}${bQuery}`;
                    const side = p => p.catch(() => ({ rows: [], columns: [], failed: true }));
                    const [fin, daily, methods, items, staff, slow, bigRaw, hours] = await Promise.all([
                        api(`/api/ceo/financials${period()}&branch=${encodeURIComponent(range.branch)}`),
                        api(`/api/reports-centre/daily-summary${query}`),
                        side(api(`/api/reports-centre/by-method${query}`)),
                        side(api(`/api/reports-centre/trending${query}`)),
                        side(api(`/api/reports-centre/sales-rep${query}`)),
                        side(api(`/api/reports-centre/slow-movers?branch=${picked ? picked.id : ''}`)),
                        api('/api/ceo/transactions/high-value').catch(() => []),
                        side(api(`/api/reports-centre/hourly${query}`))
                    ]);
                    const big = picked
                        ? bigRaw.filter(t => String(t.store_location || '').toLowerCase() === picked.name.toLowerCase())
                        : bigRaw;
                    const sales = daily.rows.reduce((s, r) => s + r.count, 0);
                    const rev = Number(fin.revenue) || 0;
                    const gp = Number(fin.grossProfit) || 0;
                    const np = Number(fin.netProfit) || 0;
                    const grossPct = rev > 0 ? `${((gp / rev) * 100).toFixed(1)}% gross margin` : 'No sales in period';
                    const netPct = rev > 0 ? `${((np / rev) * 100).toFixed(1)}% net margin` : 'After operating costs';
                    const target = Number(fin.target) || 0;
                    const done = target ? Math.min(100 * rev / target, 100) : 0;
                    return () => {
                        $('view').innerHTML = kpiCards([
                            { label: 'Net sales revenue', value: rev, type: 'money', sub: `${sales.toLocaleString()} completed sales` },
                            { label: 'Gross profit', value: gp, type: 'money', sub: grossPct, tone: gp >= 0 ? 'good' : 'bad' },
                            { label: 'Net profit', value: np, type: 'money', sub: netPct, tone: np >= 0 ? 'good' : 'bad' },
                            { label: 'Operating expenses', value: fin.opex, type: 'money', sub: picked ? picked.name : 'All branches' },
                            { label: 'Average basket', value: sales ? rev / sales : 0, type: 'money', sub: 'Per completed receipt' },
                            { label: 'Inventory at cost', value: fin.assetValue, type: 'money', sub: `${slow.rows.length} slow-moving items` }])
                            + `<div class="card"><div class="sv-head" style="margin:0;padding-bottom:10px;border-bottom:0"><div><h2>Monthly revenue target</h2><p class="sv-sub">${target ? `${cash(rev)} of ${cash(target)} (${done.toFixed(1)}% reached)` : 'Set a monthly target to track progress.'}</p></div>${button('target', '', 'Set target')}</div>
                               <div style="height:10px;background:#eceef1;border-radius:99px;overflow:hidden"><div style="height:10px;border-radius:99px;background:var(--wine);width:${done}%"></div></div></div>`
                            + `<div class="card"><h2>Sales by day</h2>${plot([...daily.rows].reverse(), 'day', 'amount', { line: true, W: 1280 })}</div>`
                            + `<div class="grid2"><div class="card"><h2>Payment mix</h2>${donut(methods.rows, 'method', 'amount')}</div><div class="card"><h2>Sales by hour of day</h2>${plot(hours.rows, 'hour', 'amount')}</div></div>`
                            + `<div class="grid2"><div class="card"><h2>Sales by staff</h2>${bars(staff.rows, 'staff', 'amount')}</div><div class="card"><h2>Units sold, top items</h2>${dots(items.rows, 'name', 'qty')}</div></div>`
                            + card('Top selling items', 'best') + card('Slow-moving stock (30+ days unsold)', 'slow') + card('Highest-value receipts this month', 'big');
                        table('best', items.columns, items.rows);
                        table('slow', slow.columns, slow.rows);
                        table('big', [c('receipt_number', 'Receipt'), c('total_amount', 'Amount', 'money'), c('store_location', 'Branch', 'text', true), c('cashier_name', 'Cashier', 'text', true), c('created_at', 'When', 'datetime')], big);
                        actions.target = () => ask('Monthly revenue target', [['target', 'Target for the month (GH₵)', 'number', target || '']], v => api('/api/ceo/target', 'POST', { target: Number(v.target) }));
                    };
                }
            },

            credit: {
                title: 'Store credit', sub: 'Approve or reject customer credit limit requests and monitor total receivables.',
                async draw() {
                    const [waiting, history, sums] = await Promise.all([api('/api/ceo/approvals/credit-customers'), api('/api/ceo/approvals/history'), api('/api/ceo/approvals/summary')]);
                    const rows = waiting.map(r => ({ ...r, kind: r.pending_credit_limit !== null ? 'Limit change' : 'New account', asked: r.pending_credit_limit ?? r.credit_limit }));
                    const totalLimit = Number(sums.approved_limit || 0);
                    const totalOwed = Number(sums.owed || 0);
                    return () => {
                        $('view').innerHTML = kpiCards([
                            { label: 'Total owed to us', value: totalOwed, type: 'money', sub: totalLimit > 0 ? `${((totalOwed / totalLimit) * 100).toFixed(1)}% of approved limit` : 'Across credit accounts' },
                            { label: 'Pending approvals', value: rows.length, type: 'number', tone: rows.length ? 'warn' : '' },
                            { label: 'Requested credit', value: rows.reduce((s, r) => s + Number(r.asked || 0), 0), type: 'money' },
                            { label: 'Active credit accounts', value: Number(sums.active || 0), type: 'number' }])
                            + card('Awaiting approval', 'waiting') + card(sums.total > history.length ? `Credit account directory (newest ${history.length} of ${sums.total})` : 'Credit account directory', 'history');
                        table('waiting', [c('name', 'Customer'), c('kind', 'Request', 'text', true), c('asked', 'Requested limit', 'money'), c('current_balance', 'Current balance', 'money'), c('created_by_name', 'Requested by', 'text', true), c('branch', 'Branch', 'text', true), c('created_at', 'Date', 'date')], rows,
                            { empty: 'No credit requests awaiting approval.', actions: r => button('approve', r.id, 'Approve', true) + button('reject', r.id, 'Reject') });
                        table('history', [c('name', 'Customer'), c('phone', 'Phone'), c('credit_limit', 'Approved limit', 'money'), c('current_balance', 'Balance owed', 'money'), c('status', 'Status', 'text', true, r => tag(r.status, r.status === 'Active' ? 'good' : 'bad')), c('created_at', 'Opened', 'date')], history);
                        actions.approve = id => act('Approve this credit request?', `/api/ceo/approvals/credit-customers/${id}/approve`, 'POST');
                        actions.reject = id => act('Reject this credit request?', `/api/ceo/approvals/credit-customers/${id}/reject`, 'POST');
                    };
                }
            },

            branches: {
                title: 'Branches', sub: 'Retail locations, branch VAT settings, and sales volume for the chosen period.', tools: () => dateTools() + button('add', '', 'Add branch', true),
                async draw() {
                    const [list, perf] = await Promise.all([branchList(), api(`/api/ceo/branches${period()}`)]);
                    const rows = list.map(b => { const p = perf.find(x => x.branch === b.location || x.branch === b.name) || {}; return { ...b, vat_rate: Number(b.vat_rate), sales: Number(p.txn_count || 0), revenue: Number(p.revenue || 0), role: b.is_main ? 'Main branch' : 'Branch' }; });
                    const totalRev = rows.reduce((s, r) => s + r.revenue, 0);
                    const totalSales = rows.reduce((s, r) => s + r.sales, 0);
                    const mainBranch = rows.find(r => r.is_main)?.name || rows[0]?.name || 'None';
                    const fields = b => [['name', 'Branch name', 'text', b.name || ''], ['location', 'Location', 'text', b.location || ''], ['vat_rate', 'VAT rate % (optional)', 'number', b.vat_rate || '']];
                    return () => {
                        $('view').innerHTML = kpiCards([
                            { label: 'Total branch revenue', value: totalRev, type: 'money', sub: `${range.from} to ${range.to}` },
                            { label: 'Active branches', value: rows.length, type: 'number', sub: `Main: ${mainBranch}` },
                            { label: 'Completed sales', value: totalSales, type: 'number' },
                            { label: 'Average basket', value: totalSales ? totalRev / totalSales : 0, type: 'money' }]) + card('All branches', 'list');
                        table('list', [c('name', 'Branch'), c('location', 'Location'), c('role', 'Tier', 'text', true, r => tag(r.role, r.is_main ? 'good' : '')), c('vat_rate', 'VAT %', 'number'), c('sales', 'Sales made', 'number'), c('revenue', 'Revenue', 'money')], rows,
                            { actions: r => button('edit', r.id, 'Edit') + (r.is_main ? '' : button('main', r.id, 'Make main') + button('remove', r.id, 'Delete')) });
                        actions.add = () => ask('Add branch', fields({}), async v => { _branchesAt = 0; return api('/api/branches', 'POST', v); });
                        actions.edit = id => ask('Edit branch', fields(rows.find(r => r.id == id)), async v => { _branchesAt = 0; return api(`/api/branches/${id}`, 'PUT', v); });
                        actions.main = id => { _branchesAt = 0; return act(`Make ${rows.find(r => r.id == id).name} the main branch?`, `/api/branches/${id}/set-main`, 'PATCH'); };
                        actions.remove = id => { _branchesAt = 0; return act(`Delete ${rows.find(r => r.id == id).name}? Its past sales are kept.`, `/api/branches/${id}`, 'DELETE'); };
                    };
                }
            },

            performance: {
                title: 'Branch performance', sub: 'Side-by-side revenue ranking, basket size, and revenue share by location.', tools: () => dateTools(),
                async draw() {
                    const [list, perf] = await Promise.all([branchList(), api(`/api/ceo/branches${period()}`)]);
                    const names = new Map(list.flatMap(b => [[b.location, b.name], [b.name, b.name]]));
                    const total = perf.reduce((s, p) => s + Number(p.revenue || 0), 0);
                    const totalSales = perf.reduce((s, p) => s + Number(p.txn_count || 0), 0);
                    const rows = perf.map(p => ({ branch: names.get(p.branch) || p.branch, revenue: Number(p.revenue || 0), sales: Number(p.txn_count || 0) }))
                        .sort((a, b) => b.revenue - a.revenue)
                        .map((r, i) => ({ ...r, rank: i + 1, average: r.sales ? r.revenue / r.sales : 0, share: total ? Math.round(1000 * r.revenue / total) / 10 : 0 }));
                    return () => {
                        $('view').innerHTML = kpiCards([
                            { label: 'Combined revenue', value: total, type: 'money' },
                            { label: 'Leading branch', value: rows[0]?.branch || 'No sales', type: 'text', sub: rows[0] ? `${rows[0].share}% of revenue` : '' },
                            { label: 'Completed sales', value: totalSales, type: 'number' },
                            { label: 'Average sale', value: totalSales ? total / totalSales : 0, type: 'money' }])
                            + `<div class="card"><h2>Revenue by branch</h2>${bars(rows, 'branch', 'revenue')}</div>` + card('Branch leaderboard', 'list');
                        table('list', [c('rank', 'Rank', 'number'), c('branch', 'Branch'), c('revenue', 'Revenue', 'money'), c('sales', 'Sales made', 'number'), c('average', 'Average sale', 'money'), c('share', 'Share %', 'number')], rows, { empty: 'No sales in this period.' });
                    };
                }
            },

            stock: {
                title: 'Stock alerts', sub: 'Products out of stock or at/below reorder threshold across shops and warehouse.',
                tools: () => branchPicker(),
                async draw() {
                    const branches = await branchList();
                    const picked = range.branch !== 'All Branches' ? branches.find(b => b.name === range.branch || b.location === range.branch) : null;
                    const r = await api(`/api/reports-centre/stock${picked ? `?branch=${picked.id}` : ''}`);
                    const rows = r.rows.filter(x => x.state !== 'Enough').map(x => ({ ...x, where: x.warehouse > 0 ? 'Transfer from warehouse' : 'Order from supplier' }));
                    return () => {
                        $('view').innerHTML = kpiCards([
                            { label: 'Items needing action', value: rows.length, type: 'number', sub: picked ? picked.name : 'All branches' },
                            { label: 'Out of stock', value: rows.filter(x => x.state === 'Out').length, type: 'number', tone: rows.some(x => x.state === 'Out') ? 'bad' : '' },
                            { label: 'Running low', value: rows.filter(x => x.state === 'Low').length, type: 'number', tone: rows.some(x => x.state === 'Low') ? 'warn' : '' },
                            { label: 'Warehouse can cover', value: rows.filter(x => x.warehouse > 0).length, type: 'number', tone: 'good' }]) + card('Replenishment queue', 'list');
                        table('list', [c('name', 'Item'), c('category', 'Category', 'text', true), c('shop', 'Shop', 'number'), c('warehouse', 'Warehouse', 'number'), c('total', 'Total', 'number'), c('state', 'State', 'text', true, x => tag(x.state, x.state === 'Out' ? 'bad' : 'warn')), c('where', 'Recommended action', 'text', true)], rows, { empty: 'All items are above their reorder threshold.' });
                    };
                }
            },

            orders: {
                title: 'Purchase orders', sub: 'Supplier purchase orders, expected deliveries, and received stock value.',
                async draw() {
                    const rows = (await api('/api/purchase-orders')).map(p => ({ ...p, total_amount: Number(p.total_amount || 0) }));
                    const received = p => /received/i.test(p.status);
                    return () => {
                        $('view').innerHTML = kpiCards([
                            { label: 'Total PO value', value: rows.reduce((s, p) => s + p.total_amount, 0), type: 'money' },
                            { label: 'Purchase orders', value: rows.length, type: 'number' },
                            { label: 'Awaiting delivery', value: rows.filter(p => !received(p)).length, type: 'number', tone: rows.some(p => !received(p)) ? 'warn' : '' },
                            { label: 'Open order value', value: rows.filter(p => !received(p)).reduce((s, p) => s + p.total_amount, 0), type: 'money' }]) + card('Purchase orders', 'list');
                        table('list', [c('id', 'Order #', 'number'), c('supplier_name', 'Supplier', 'text', true), c('branch_name', 'Branch', 'text', true), c('created_at', 'Date', 'date'), c('total_amount', 'Total', 'money'), c('status', 'Status', 'text', true, p => tag(p.status, received(p) ? 'good' : 'warn'))], rows,
                            { empty: 'No purchase orders recorded yet.', actions: p => button('view', p.id, 'View') });
                        actions.view = async id => {
                            try {
                                const po = await api(`/api/purchase-orders/${id}`);
                                const box = $('dialog');
                                box.innerHTML = `<h2>Order #${esc(po.id)} · ${esc(po.supplier_name || 'Supplier')}</h2><div class="scroll"><table><thead><tr><th>Item</th><th class="num">Quantity</th><th class="num">Unit cost</th></tr></thead><tbody>${(po.items || []).map(i => `<tr><td>${esc(i.name || i.product_barcode)}</td><td class="num">${esc(i.quantity)}</td><td class="num">${cash(i.unit_cost)}</td></tr>`).join('')}</tbody></table></div><p style="margin-top:14px"><strong>Total: ${cash(po.total_amount)}</strong></p><div class="actions"><button type="button" class="btn">Close</button></div>`;
                                box.querySelector('.actions button').onclick = () => box.close();
                                box.showModal();
                            } catch (err) { say(err.message, true); }
                        };
                    };
                }
            },

            suppliers: {
                title: 'Suppliers', sub: 'Approved vendor directory. Deliveries, returns, and supplier balances are tracked in Warehouse.', tools: () => button('add', '', 'Add supplier', true),
                async draw() {
                    const rows = await api('/api/suppliers');
                    const fields = s => [['name', 'Supplier name', 'text', s.name || ''], ['contact', 'Contact person (optional)', 'text', s.contact_person || ''], ['phone', 'Phone (optional)', 'tel', s.phone || ''], ['email', 'Email (optional)', 'email', s.email || ''], ['address', 'Address (optional)', 'text', s.address || '']];
                    return () => {
                        $('view').innerHTML = kpiCards([
                            { label: 'Active suppliers', value: rows.length, type: 'number' },
                            { label: 'With phone contact', value: rows.filter(s => s.phone).length, type: 'number' },
                            { label: 'With email listed', value: rows.filter(s => s.email).length, type: 'number' },
                            { label: 'With contact person', value: rows.filter(s => s.contact_person).length, type: 'number' }]) + card('Supplier directory', 'list');
                        table('list', [c('name', 'Supplier'), c('contact_person', 'Contact'), c('phone', 'Phone'), c('email', 'Email'), c('address', 'Address'), c('branch_name', 'Branch', 'text', true)], rows,
                            { empty: 'No suppliers added yet.', actions: s => button('edit', s.id, 'Edit') + button('remove', s.id, 'Delete') });
                        actions.add = () => ask('Add supplier', fields({}), v => api('/api/suppliers', 'POST', v));
                        actions.edit = id => ask('Edit supplier', fields(rows.find(s => s.id == id)), v => api(`/api/suppliers/${id}`, 'PUT', v));
                        actions.remove = id => act(`Delete ${rows.find(s => s.id == id).name}?`, `/api/suppliers/${id}`, 'DELETE');
                    };
                }
            },

            users: {
                title: 'Users', sub: 'Staff accounts, role assignments, and branch access across the organization.', tools: () => button('add', '', 'Add user', true),
                async draw() {
                    const [rows, stores] = await Promise.all([api('/api/users'), branchOptions()]);
                    const roles = [['cashier', 'Cashier'], ['manager', 'Manager'], ['warehouse', 'Warehouse'], ['ceo', 'CEO']];
                    const shared = u => [['fullName', 'Full name', 'text', u.fullName || ''], ['username', 'Username', 'text', u.username || ''], ['email', 'Email', 'email', u.email || ''], ['phone', 'Phone (optional)', 'tel', u.phone || ''],
                        ['role', 'Role', 'text', u.role || 'cashier', roles.some(r => r[0] === u.role) || !u.role ? roles : [...roles, [u.role, u.role]]], ['store', 'Branch', 'text', u.store || stores[0]?.[0] || '', stores]];
                    const person = id => rows.find(u => u.id == id);
                    return () => {
                        $('view').innerHTML = kpiCards([
                            { label: 'Staff accounts', value: rows.length, type: 'number' },
                            { label: 'Active accounts', value: rows.filter(u => u.status === 'Active').length, type: 'number', tone: 'good' },
                            { label: 'Cashiers & tellers', value: rows.filter(u => u.role === 'cashier' || u.role === 'teller').length, type: 'number' },
                            { label: 'Managers & warehouse', value: rows.filter(u => /manager|warehouse/.test(u.role)).length, type: 'number' }]) + card('Staff directory', 'list');
                        table('list', [c('fullName', 'Name'), c('username', 'Username'), c('email', 'Email'), c('role', 'Role', 'text', true), c('store', 'Branch', 'text', true), c('status', 'Status', 'text', true, u => tag(u.status, u.status === 'Active' ? 'good' : 'bad'))], rows,
                            { actions: u => button('edit', u.id, 'Edit') + button('password', u.id, 'Password') + button('toggle', u.id, u.status === 'Active' ? 'Deactivate' : 'Activate') + button('remove', u.id, 'Delete') });
                        actions.add = () => ask('Add user', [...shared({}), ['password', 'Temporary password', 'password']], v => api('/api/users', 'POST', { ...v, employeeId: `EMP-${Date.now()}` }));
                        actions.edit = id => ask('Edit user', shared(person(id)), v => api(`/api/users/${id}`, 'PUT', { ...v, status: person(id).status }));
                        actions.password = id => ask(`New password for ${person(id).fullName}`, [['password', 'New password', 'password']], v => api(`/api/users/${id}/reset-password`, 'POST', v), 'Reset password');
                        actions.toggle = id => {
                            const u = person(id), status = u.status === 'Active' ? 'Inactive' : 'Active';
                            act(`Set ${u.fullName} to ${status}?`, `/api/users/${id}`, 'PUT', { fullName: u.fullName, username: u.username, email: u.email, phone: u.phone, role: u.role, store: u.store, status });
                        };
                        actions.remove = id => act(`Delete the account of ${person(id).fullName}? Their past sales are kept.`, `/api/users/${id}`, 'DELETE');
                    };
                }
            },

            taxes: {
                title: 'Taxes & levies', sub: 'Retail VAT and statutory levies applied at POS tills, and tax liability collected per branch.', tools: () => dateTools() + button('add', '', 'Add tax or levy', true),
                async draw() {
                    const [rules, settings, report] = await Promise.all([api('/api/taxes'), api('/api/settings'), api(`/api/ceo/tax-report${period()}`)]);
                    const vat = Number(settings.vat_rate || 0);
                    // Deduplicate by normalized tax name so VAT and levies never appear twice
                    const seen = new Set();
                    const rates = [];
                    if (vat > 0) {
                        seen.add('vat');
                        rates.push({ id: 'vat', name: 'VAT', rate: vat, source: 'Standard retail VAT' });
                    }
                    for (const r of rules) {
                        const key = String(r.name || '').trim().toLowerCase();
                        if (!key || seen.has(key)) continue;
                        seen.add(key);
                        rates.push({ ...r, rate: Number(r.rate), source: 'Statutory levy' });
                    }
                    const rows = (report.report || []).map(r => ({ branch: r.branch, gross: r.grossRevenue, net: r.netRevenue, tax: r.totalTax, ...Object.fromEntries((report.rules || []).map(rule => [`t_${rule.name}`, r.breakdown.find(b => b.name === rule.name)?.amount || 0])) }));
                    return () => {
                        $('view').innerHTML = kpiCards([
                            { label: 'Total tax collected', value: rows.reduce((s, r) => s + r.tax, 0), type: 'money', sub: `${range.from} to ${range.to}` },
                            { label: 'Net sales before tax', value: rows.reduce((s, r) => s + r.net, 0), type: 'money' },
                            { label: 'Combined retail rate', value: `${rates.reduce((s, r) => s + r.rate, 0).toFixed(2)}%`, type: 'text' },
                            { label: 'Active retail rules', value: rates.length, type: 'number', sub: 'Isolated from B2B accounts' }])
                            + card('Active retail tax rules', 'rates') + card('Tax liability by branch', 'report');
                        table('rates', [c('name', 'Tax / Levy'), c('source', 'Category', 'text', true), c('rate', 'Rate %', 'number')], rates, { empty: 'No retail tax rules configured.', actions: r => button('remove', r.id, 'Remove') });
                        table('report', [c('branch', 'Branch'), c('gross', 'Gross sales', 'money'), c('net', 'Net sales', 'money'), c('tax', 'Total tax', 'money'), ...(report.rules || []).map(r => c(`t_${r.name}`, `${r.name} (${r.rate}%)`, 'money'))], rows, { empty: 'No taxable sales in this period.' });
                        actions.add = () => ask('Add or update retail tax / levy', [['name', 'Name (e.g. VAT, NHIL, GETFund)'], ['rate', 'Rate %', 'number']], v => api('/api/taxes', 'POST', v));
                        actions.remove = id => act('Remove this tax rule? Future sales will no longer charge it.', id === 'vat' ? '/api/settings/vat' : `/api/taxes/${id}`, 'DELETE');
                    };
                }
            },

            security: {
                title: 'Security & access', sub: 'Account credentials, multi-tenant Row-Level Security posture, and role governance.',
                async draw() {
                    const [users, logs] = await Promise.all([api('/api/users').catch(() => []), api('/api/audit-logs').catch(() => [])]);
                    const admins = users.filter(u => u.role === 'admin' || u.role === 'ceo').length;
                    const authEvents = logs.filter(l => /LOGIN|LOGOUT|PASSWORD|REVOKE|AUTH/i.test(l.action || '')).length;
                    return () => {
                        $('view').innerHTML = kpiCards([
                            { label: 'Tenant RLS isolation', value: 'Enforced', type: 'text', sub: 'PostgreSQL row-level policy' },
                            { label: 'Active staff accounts', value: users.filter(u => u.status === 'Active').length, type: 'number', tone: 'good' },
                            { label: 'Executive / Admin seats', value: admins, type: 'number' },
                            { label: 'Recent auth events', value: authEvents, type: 'number', sub: 'In last 200 audit entries' }])
                            + `<div class="grid2">
                                <form class="card" id="password">
                                    <h2>Change your password</h2>
                                    <p class="sv-sub" style="margin:-8px 0 16px">Use at least 6 characters. Active sessions remain protected by token revocation.</p>
                                    ${[['currentPassword', 'Current password'], ['newPassword', 'New password'], ['again', 'Confirm new password']].map(([n, t]) => `<div style="margin-bottom:12px"><label for="${n}">${t}</label><input id="${n}" name="${n}" type="password" minlength="6" required style="width:100%" autocomplete="${n === 'currentPassword' ? 'current-password' : 'new-password'}"></div>`).join('')}
                                    <button class="btn main" style="margin-top:4px">Update password</button>
                                </form>
                                <div class="card">
                                    <h2>Active security controls</h2>
                                    <div style="display:grid;gap:12px;font-size:13.5px">
                                        <div style="display:flex;justify-content:space-between;align-items:center;padding-bottom:10px;border-bottom:1px solid var(--line)"><span><strong>Database tenant boundary</strong><br><span style="color:var(--muted);font-size:12.5px">Signed-in queries execute under <code>pos_tenant</code> RLS policy</span></span>${tag('Active', 'good')}</div>
                                        <div style="display:flex;justify-content:space-between;align-items:center;padding-bottom:10px;border-bottom:1px solid var(--line)"><span><strong>Cost-price redaction</strong><br><span style="color:var(--muted);font-size:12.5px">Cashier and teller API responses strip wholesale cost fields</span></span>${tag('Active', 'good')}</div>
                                        <div style="display:flex;justify-content:space-between;align-items:center;padding-bottom:10px;border-bottom:1px solid var(--line)"><span><strong>Manager override rate limit</strong><br><span style="color:var(--muted);font-size:12.5px">Brute-force protection on credit &amp; price override codes</span></span>${tag('Protected', 'good')}</div>
                                        <div style="display:flex;justify-content:space-between;align-items:center"><span><strong>Full activity audit trail</strong><br><span style="color:var(--muted);font-size:12.5px">Logins, price edits, stock adjustments, and approvals</span></span><a href="#audit" class="btn small">Open audit trail</a></div>
                                    </div>
                                </div>
                            </div>`;
                        $('password').onsubmit = async e => {
                            e.preventDefault();
                            const v = Object.fromEntries(new FormData(e.target));
                            if (v.newPassword !== v.again) return say('The two new passwords do not match', true);
                            try { await api('/api/update-password', 'POST', v); e.target.reset(); say('Password updated'); } catch (err) { say(err.message, true); }
                        };
                    };
                }
            },

            audit: {
                title: 'Audit trail', sub: 'Immutable record of logins, approvals, stock changes, and administrative actions.',
                async draw() {
                    const todayKey = iso(new Date());
                    const rows = (await api('/api/audit-logs')).map(l => ({ ...l, user_name: l.user_name || 'System', info: typeof l.details === 'object' && l.details ? Object.entries(l.details).map(([k, v]) => `${k}: ${typeof v === 'object' ? JSON.stringify(v) : v}`).join(', ') : (l.details || '—') }));
                    const todayCount = rows.filter(r => r.created_at && String(r.created_at).slice(0, 10) === todayKey).length;
                    const secCount = rows.filter(r => /LOGIN|LOGOUT|PASSWORD|REVOKE|DELETE|REJECT|OVERRIDE/i.test(r.action || '')).length;
                    const toneFor = a => /DELETE|REJECT|FAIL|REVOKE/i.test(a) ? 'bad' : /APPROVE|CREATE|LOGIN|RESTORE/i.test(a) ? 'good' : /UPDATE|TOGGLE|PASSWORD/i.test(a) ? 'warn' : '';
                    return () => {
                        $('view').innerHTML = kpiCards([
                            { label: 'Audit events shown', value: rows.length, type: 'number' },
                            { label: 'Recorded today', value: todayCount, type: 'number' },
                            { label: 'Distinct actors', value: new Set(rows.map(r => r.user_name)).size, type: 'number' },
                            { label: 'Security & sensitive events', value: secCount, type: 'number' }]) + card('Activity log', 'list');
                        table('list', [c('created_at', 'Timestamp', 'datetime'), c('user_name', 'Actor', 'text', true), c('user_role', 'Role', 'text', true), c('action', 'Action', 'text', true, r => tag(r.action || 'EVENT', toneFor(r.action || ''))), c('info', 'Details'), c('ip_address', 'IP address')], rows);
                    };
                }
            }
        };

        async function open() {
            const name = VIEWS[location.hash.slice(1)] ? location.hash.slice(1) : 'overview';
            const view = VIEWS[name], mine = ++turn;
            $('title').textContent = view.title; $('sub').textContent = view.sub;
            document.title = `Novelty The Sparrow | ${view.title}`;
            actions = {};
            try {
                const tools = view.tools ? await view.tools() : '';
                if (mine !== turn) return;
                $('tools').innerHTML = tools;
                const paint = await view.draw();
                if (mine !== turn) return;
                paint();
            } catch (err) { if (mine === turn) $('view').textContent = err.message; }
        }
        document.addEventListener('click', e => { const b = e.target.closest('[data-act]'); if (b) actions[b.dataset.act]?.(b.dataset.id); });
        $('tools').addEventListener('change', e => { if (e.target.id in range) { range[e.target.id] = e.target.value; open(); } });
        window.addEventListener('hashchange', () => { $('view').textContent = 'Loading…'; $('tools').innerHTML = ''; open(); });
        open();
