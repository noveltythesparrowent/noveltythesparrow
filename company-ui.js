/* Summary figures, filters and column sorting for the business portal and its price list. */
(() => {
    const money = v => window.formatCurrency ? window.formatCurrency(v) : Number(v || 0).toFixed(2);
    const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
    const total = (list, key) => list.reduce((s, r) => s + Number(r[key] || 0), 0);
    const $ = id => document.getElementById(id);
    const cards = (before, list) => {
        let box = before.previousElementSibling?.classList.contains('pkpis') ? before.previousElementSibling : null;
        if (!box) { box = document.createElement('div'); box.className = 'pkpis'; before.before(box); }
        const html = list.map(([label, value]) => `<div><span>${label}</span><strong>${esc(value)}</strong></div>`).join('');
        if (box.innerHTML !== html) box.innerHTML = html;
    };
    const expired = q => q.expiry_date && new Date(q.expiry_date) < new Date(new Date().toDateString()) && q.status !== 'Completed';

    const TABLES = {
        proforma: {
            keys: ['invoice_number', 'client_name', 'issue_date', 'expiry_date', 'total_amount', 'status'],
            date: 'issue_date', choice: 'status', choiceLabel: 'Status', all: () => allProforma,
            kpis: all => [['Proformas', all.length], ['Quoted value', money(total(all, 'total_amount'))], ['Turned into sales', money(total(all.filter(q => q.status === 'Completed'), 'total_amount'))], ['Expired', all.filter(expired).length]]
        },
        transactions: {
            keys: ['created_at', 'invoice_number', 'transaction_type', 'amount'],
            date: 'created_at', choice: 'transaction_type', choiceLabel: 'Type', all: () => allTransactions,
            kpis: all => {
                const month = all.filter(t => new Date(t.created_at).toISOString().slice(0, 7) === new Date().toISOString().slice(0, 7));
                return [['Total value', money(total(all, 'amount'))], ['Transactions', all.length], ['This month', money(total(month, 'amount'))], ['Average', money(all.length ? total(all, 'amount') / all.length : 0)]];
            }
        }
    };
    const state = { proforma: {}, transactions: {} };

    /* The portal asks which rows to show, in which order, each time it draws a list. */
    window.portalView = (name, rows) => {
        const table = TABLES[name], s = state[name], section = $(name)?.querySelector('.content-section');
        if (!table || !section) return rows;
        cards(section, table.kpis(table.all()));
        const select = section.querySelector('.pfilters select');
        const choices = [...new Set(table.all().map(r => r[table.choice]).filter(Boolean))].sort();
        const options = `<option value="">All</option>${choices.map(v => `<option${v === s.choice ? ' selected' : ''}>${esc(v)}</option>`).join('')}`;
        if (select.innerHTML !== options) select.innerHTML = options;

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
        if (!section) return;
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
        table.keys.forEach((key, i) => { heads[i].dataset.key = key; heads[i].tabIndex = 0; });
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

    async function taxCards() {
        const report = $('taxReportTable')?.closest('.content-section');
        const first = [...($('tax-management')?.children || [])].find(e => e.tagName !== 'HEADER' && !e.classList.contains('pkpis'));
        if (!report || !first) return;
        const response = await fetch('/api/company/taxes', { headers: { Authorization: `Bearer ${localStorage.getItem('companyToken')}` } });
        if (!response.ok) return;
        const rules = await response.json();
        const active = rules.filter(r => r.status === 'Active');
        cards(first, [['Combined active rate', `${total(active, 'rate').toFixed(2)}%`], ['Active rules', active.length], ['Switched off', rules.length - active.length]]);
    }

    function priceCards() {
        const rows = $('rows'), panel = rows?.closest('.panel');
        if (!panel) return;
        const draw = () => {
            // The price list is already loaded and held by the page
            const items = typeof data === 'object' ? data.products || [] : [];
            if (!items.length) return;
            const own = items.filter(p => p.company_price);
            cards(panel, [['Items', items.length], ['With your own price', own.length], ['Cheaper than shop', own.filter(p => Number(p.company_price) < Number(p.shop_price)).length], ['Dearer than shop', own.filter(p => Number(p.company_price) > Number(p.shop_price)).length]]);
        };
        const box = document.createElement('label');
        box.style.cssText = 'display:flex;gap:8px;align-items:center;margin:0 0 12px';
        box.innerHTML = '<input type="checkbox" style="width:auto;min-height:0"> Show only items with their own price';
        panel.querySelector('.scroll').before(box);
        const only = () => [...rows.rows].forEach(r => { r.hidden = box.firstChild.checked && !r.querySelector('.tag'); });
        box.addEventListener('change', only);
        new MutationObserver(() => { draw(); only(); }).observe(rows, { childList: true });
    }

    const start = () => {
        if ($('dashboard')) {
            addControls('proforma');
            addControls('transactions');
            const rules = $('taxList');
            if (rules) new MutationObserver(taxCards).observe(rules, { childList: true });
            // Links from the price list arrive as /company-portal#tab
            const open = () => document.querySelector(`.nav-item[data-tab="${CSS.escape(location.hash.slice(1))}"]`)?.click();
            if (location.hash) open();
            window.addEventListener('hashchange', open);
        } else priceCards();
    };
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
