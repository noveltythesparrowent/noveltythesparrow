/* KPI strips, filters, and column sorting for every tab of the Business Portal and Company Prices/Accounts. */
(() => {
    const money = v => window.formatCurrency ? window.formatCurrency(Number(v) || 0) : `GH₵ ${Number(v || 0).toFixed(2)}`;
    const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
    const total = (list, key) => (list || []).reduce((s, r) => s + Number(r[key] || 0), 0);
    const $ = id => document.getElementById(id);
    const getToken = () => localStorage.getItem('companyToken') || localStorage.getItem('authToken') || '';

    const cards = (before, list, id) => {
        if (!before) return;
        let box = id ? $(id) : (before.previousElementSibling?.classList.contains('pkpis') ? before.previousElementSibling : null);
        if (!box) {
            box = document.createElement('div');
            box.className = 'pkpis';
            if (id) box.id = id;
            before.before(box);
        }
        const html = list.map(([label, value, sub]) => `<div><span>${esc(label)}</span><strong>${esc(value)}</strong>${sub ? `<em>${esc(sub)}</em>` : ''}</div>`).join('');
        if (box.innerHTML !== html) box.innerHTML = html;
    };
    const expired = q => q.expiry_date && new Date(q.expiry_date) < new Date(new Date().toDateString()) && q.status !== 'Completed';

    const TABLES = {
        proforma: {
            keys: ['invoice_number', 'client_name', 'issue_date', 'expiry_date', 'total_amount', 'status'],
            date: 'issue_date', choice: 'status', choiceLabel: 'Status', all: () => (typeof allProforma !== 'undefined' ? allProforma : []),
            kpis: all => [
                ['Quoted value', money(total(all, 'total_amount'))],
                ['Proforma quotes', all.length],
                ['Converted to sales', money(total(all.filter(q => q.status === 'Completed'), 'total_amount'))],
                ['Expired quotes', all.filter(expired).length]
            ]
        },
        transactions: {
            keys: ['created_at', 'invoice_number', 'transaction_type', 'amount'],
            date: 'created_at', choice: 'transaction_type', choiceLabel: 'Type', all: () => (typeof allTransactions !== 'undefined' ? allTransactions : []),
            kpis: all => {
                const monthKey = new Date().toISOString().slice(0, 7);
                const month = all.filter(t => t.created_at && new Date(t.created_at).toISOString().slice(0, 7) === monthKey);
                return [
                    ['Total transaction value', money(total(all, 'amount'))],
                    ['Transactions', all.length],
                    ['This month', money(total(month, 'amount'))],
                    ['Average value', money(all.length ? total(all, 'amount') / all.length : 0)]
                ];
            }
        }
    };
    const state = { proforma: {}, transactions: {} };

    window.portalView = (name, rows) => {
        const table = TABLES[name], s = state[name], section = $(name)?.querySelector('.content-section');
        if (!table || !section) return rows;
        cards(section, table.kpis(table.all()), `pkpis-${name}`);
        const select = section.querySelector('.pfilters select');
        if (select) {
            const choices = [...new Set(table.all().map(r => r[table.choice]).filter(Boolean))].sort();
            const options = `<option value="">All</option>${choices.map(v => `<option${v === s.choice ? ' selected' : ''}>${esc(v)}</option>`).join('')}`;
            if (select.innerHTML !== options) select.innerHTML = options;
        }

        const day = v => { const d = new Date(v); return new Date(d.getTime() - d.getTimezoneOffset() * 60000).toISOString().slice(0, 10); };
        let list = rows.filter(r => (!s.choice || r[table.choice] === s.choice) && (!s.from || day(r[table.date]) >= s.from) && (!s.to || day(r[table.date]) <= s.to));
        if (s.key) {
            const value = r => /amount/.test(s.key) ? Number(r[s.key] || 0) : /date|_at/.test(s.key) ? Date.parse(r[s.key]) || 0 : String(r[s.key] ?? '').toLowerCase();
            list = [...list].sort((a, b) => ((value(a) > value(b)) - (value(a) < value(b))) * s.direction);
        }
        return list;
    };
    const redraw = name => { if (name === 'proforma') proformaPage = 1; else transactionsPage = 1; renderTable(name); };

    function addControls(name) {
        const table = TABLES[name], section = $(name)?.querySelector('.content-section');
        if (!section || section.querySelector('.pfilters')) return;
        const bar = document.createElement('div');
        bar.className = 'pfilters';
        bar.innerHTML = `<div><label for="${name}Choice">${table.choiceLabel}</label><select id="${name}Choice" data-f="choice"><option value="">All</option></select></div>
            <div><label for="${name}From">From</label><input id="${name}From" type="date" data-f="from"></div>
            <div><label for="${name}To">To</label><input id="${name}To" type="date" data-f="to"></div>
            <button type="button" class="btn-clear">Clear filters</button>`;
        section.querySelector('.table-container').before(bar);
        bar.addEventListener('change', e => { state[name][e.target.dataset.f] = e.target.value; redraw(name); });
        bar.querySelector('.btn-clear').addEventListener('click', () => {
            state[name] = {};
            bar.querySelectorAll('select, input').forEach(el => { el.value = ''; });
            section.querySelectorAll('th').forEach(th => th.removeAttribute('aria-sort'));
            redraw(name);
        });
        const element = section.querySelector('table');
        element.dataset.sorted = 'own';
        const heads = [...element.tHead.rows[0].cells];
        table.keys.forEach((key, i) => { if (heads[i]) { heads[i].dataset.key = key; heads[i].tabIndex = 0; } });
        const pick = th => {
            const s = state[name];
            s.direction = s.key === th.dataset.key ? -s.direction : 1;
            s.key = th.dataset.key;
            heads.forEach(h => h.removeAttribute('aria-sort'));
            th.setAttribute('aria-sort', s.direction > 0 ? 'ascending' : 'descending');
            redraw(name);
        };
        element.tHead.addEventListener('click', e => { const th = e.target.closest('th[data-key]'); if (th) pick(th); });
        element.tHead.addEventListener('keydown', e => { if (e.key === 'Enter' && e.target.dataset.key) pick(e.target); });
    }

    /* Tax Management Tab KPIs (single deduplicated strip) */
    let taxBusy = false;
    async function taxCards() {
        if (taxBusy) return;
        const first = [...($('tax-management')?.children || [])].find(e => e.tagName !== 'HEADER' && !e.classList.contains('pkpis'));
        if (!first) return;
        taxBusy = true;
        try {
            const response = await fetch('/api/company/taxes', { headers: { Authorization: `Bearer ${getToken()}` } });
            if (!response.ok) return;
            const raw = await response.json();
            const seen = new Set();
            const rules = raw.filter(r => { const k = String(r.name || '').trim().toLowerCase(); if (!k || seen.has(k)) return false; seen.add(k); return true; });
            const active = rules.filter(r => r.status === 'Active');
            const rep = window.__lastCompanyTaxReport || [];
            cards(first, [
                ['Combined active tax rate', `${total(active, 'rate').toFixed(2)}%`],
                ['Active tax rules', active.length],
                ['Total tax billed', money(total(rep, 'total_tax'))],
                ['Taxable net sales', money(total(rep, 'net_sales'))]
            ], 'pkpis-tax');
        } finally {
            taxBusy = false;
        }
    }

    /* Quick Sale Tab KPIs */
    function quickSaleCards() {
        const container = $('quick-sale')?.querySelector('.quick-sale-container');
        if (!container) return;
        const sync = () => {
            const catCount = typeof quickProducts !== 'undefined' && Array.isArray(quickProducts) ? quickProducts.length : 0;
            const customCount = typeof quickProducts !== 'undefined' && Array.isArray(quickProducts) ? quickProducts.filter(p => p.custom_price).length : 0;
            const cartUnits = typeof quickCart !== 'undefined' && Array.isArray(quickCart) ? quickCart.reduce((s, i) => s + Number(i.quantity || i.qty || 0), 0) : 0;
            const taxRateVal = Number($('taxRate')?.value || 0).toFixed(2) + '%';
            const totalText = $('quickTotal')?.textContent?.trim();
            const currentTotal = (!totalText || totalText === '--') ? money(0) : totalText;
            cards(container, [
                ['Current sale total', currentTotal],
                ['Units in cart', cartUnits],
                ['Catalogue items', catCount, customCount ? `${customCount} custom priced` : 'Standard pricing'],
                ['Active tax rate', taxRateVal]
            ], 'pkpis-quicksale');
        };
        sync();
        if ($('cartItems')) new MutationObserver(sync).observe($('cartItems'), { childList: true, subtree: true });
        if ($('quickTotal')) new MutationObserver(sync).observe($('quickTotal'), { childList: true, characterData: true, subtree: true });
    }

    /* Company Profile & Settings KPIs */
    function profileAndSettingsCards() {
        const profHero = $('company-profile')?.querySelector('.profile-hero-banner');
        const setCard = $('settings')?.querySelector('.content-section');
        const syncProfile = () => {
            if (profHero) {
                const status = $('profileStatusBadge')?.textContent?.trim() || 'Active';
                const tin = $('profileTaxId')?.value?.trim() || 'Not set';
                const phone = $('profilePhone')?.value?.trim() || 'Not set';
                const email = $('profileEmail')?.textContent?.trim() || '—';
                cards(profHero, [
                    ['Account status', status],
                    ['Tax ID / TIN', tin],
                    ['Primary phone', phone],
                    ['Login email', email]
                ], 'pkpis-profile');
            }
            if (setCard) {
                const bank = $('settingBankName')?.value?.trim() || 'Not set';
                const momo = $('settingMomoNumber')?.value?.trim() || 'Not set';
                const target = Number($('settingRevenueTarget')?.value || 0);
                const tin = $('settingTaxId')?.value?.trim() || 'Not set';
                cards(setCard, [
                    ['Invoice bank', bank],
                    ['Mobile Money', momo],
                    ['Tax ID / TIN', tin],
                    ['Revenue target', target > 0 ? money(target) : 'Not set']
                ], 'pkpis-settings');
            }
        };
        syncProfile();
        ['profileTaxId', 'profilePhone', 'settingBankName', 'settingMomoNumber', 'settingRevenueTarget', 'settingTaxId'].forEach(id => {
            $(id)?.addEventListener('input', syncProfile);
        });
        if ($('profileEmail')) new MutationObserver(syncProfile).observe($('profileEmail'), { childList: true, subtree: true });
        document.querySelectorAll('.nav-item[data-tab="company-profile"], .nav-item[data-tab="settings"]').forEach(el => {
            el.addEventListener('click', () => setTimeout(syncProfile, 350));
        });
    }

    /* Company Pricing & Manager Company Accounts KPIs */
    function priceCards() {
        const rows = $('rows'), panel = rows?.closest('.panel');
        const invoices = $('invoices'), staffTop = document.querySelector('[data-staff]');
        if (panel && rows) {
            const draw = () => {
                const items = typeof data === 'object' ? data.products || [] : [];
                if (!items.length) return;
                const own = items.filter(p => p.company_price);
                cards(panel, [
                    ['Catalogue items', items.length],
                    ['Custom company prices', own.length],
                    ['Below shop price', own.filter(p => Number(p.company_price) < Number(p.shop_price)).length],
                    ['Above shop price', own.filter(p => Number(p.company_price) > Number(p.shop_price)).length]
                ], 'pkpis-prices');
            };
            const box = document.createElement('label');
            box.style.cssText = 'display:flex;gap:8px;align-items:center;margin:0 0 12px;font-weight:600';
            box.innerHTML = '<input aria-label="Show only items with a custom company price" type="checkbox" style="width:auto;min-height:0"> Show only items with a custom company price';
            panel.querySelector('.scroll').before(box);
            const only = () => [...rows.rows].forEach(r => { r.hidden = box.firstChild.checked && !r.querySelector('.tag'); });
            box.addEventListener('change', only);
            new MutationObserver(() => { draw(); only(); }).observe(rows, { childList: true });
        }
        if (invoices && staffTop) {
            const syncStaff = () => {
                const accountCount = $('account')?.options?.length || 0;
                const trs = [...invoices.querySelectorAll('tr')].filter(r => r.cells.length >= 6);
                let billed = 0, paid = 0;
                trs.forEach(r => {
                    billed += Number(r.cells[3]?.innerText.replace(/[^0-9.-]/g, '') || 0);
                    paid += Number(r.cells[4]?.innerText.replace(/[^0-9.-]/g, '') || 0);
                });
                cards(staffTop, [
                    ['Outstanding balance', money(Math.max(0, billed - paid))],
                    ['Business accounts', accountCount],
                    ['Total invoiced', money(billed)],
                    ['Collected', money(paid)]
                ], 'pkpis-company-admin');
            };
            syncStaff();
            new MutationObserver(syncStaff).observe(invoices, { childList: true });
        }
    }

    const start = () => {
        if ($('dashboard')) {
            addControls('proforma');
            addControls('transactions');
            const now = new Date();
            if ($('reportStart') && !$('reportStart').value) $('reportStart').value = `${now.getFullYear()}-01-01`;
            if ($('reportEnd') && !$('reportEnd').value) $('reportEnd').value = now.toISOString().slice(0, 10);
            const rules = $('taxList');
            if (rules) new MutationObserver(taxCards).observe(rules, { childList: true });
            document.addEventListener('company-tax-report-updated', taxCards);
            quickSaleCards();
            profileAndSettingsCards();
            const open = () => {
                const tab = location.hash.slice(1);
                if (tab) {
                    document.querySelector(`.nav-item[data-tab="${CSS.escape(tab)}"]`)?.click();
                    window.scrollTo(0, 0);
                }
            };
            document.querySelectorAll('.nav-item[data-tab]').forEach(el => {
                el.addEventListener('click', () => requestAnimationFrame(() => window.scrollTo(0, 0)));
            });
            if (location.hash) open();
            window.addEventListener('hashchange', open);
        } else {
            priceCards();
        }
    };
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
