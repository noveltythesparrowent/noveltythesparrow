/* One menu for every staff page, and click-to-sort on every table. */
(() => {
    const token = localStorage.getItem('authToken');
    let role = '';
    try { role = JSON.parse(atob(token.split('.')[1].replace(/-/g, '+').replace(/_/g, '/'))).role; } catch { }

    const EXEC = [
        ['', [['ceo-portal#overview', 'chart-pie', 'Overview'], ['analytics', 'file-alt', 'Reports'], ['day-report', 'calendar-check', 'End of day']]],
        ['Operations', [['ceo-portal#credit', 'credit-card', 'Store credit'], ['ceo-portal#branches', 'building', 'Branches'], ['ceo-portal#performance', 'chart-bar', 'Branch performance'],
            ['ceo-portal#stock', 'exclamation-circle', 'Stock alerts'], ['ceo-portal#orders', 'file-invoice', 'Purchase orders'], ['ceo-portal#suppliers', 'truck', 'Suppliers'],
            ['warehouse', 'boxes', 'Warehouse'], ['company-pricing', 'briefcase', 'Company accounts']]],
        ['Administration', [['ceo-portal#users', 'users-cog', 'Users'], ['ceo-portal#taxes', 'percentage', 'Taxes'], ['ceo-portal#security', 'shield-alt', 'Security'], ['ceo-portal#audit', 'history', 'Audit trail']]]
    ];
    const MANAGER = [
        ['', [['dashboard', 'home', 'Dashboard'], ['analytics', 'file-alt', 'Reports'], ['day-report', 'calendar-check', 'End of day']]],
        ['Sales and finance', [['sales-dashboard', 'receipt', 'Sales'], ['profitability', 'coins', 'Profitability'], ['promotions', 'tags', 'Promotions'], ['credit-customers', 'address-book', 'Credit'], ['customers', 'user-friends', 'Customers'], ['company-pricing', 'briefcase', 'Company accounts']]],
        ['Operations', [['inventory', 'warehouse', 'Inventory'], ['warehouse', 'boxes', 'Warehouse'], ['pos-register', 'user-plus', 'Staff'], ['settings', 'cog', 'Settings']]]
    ];
    const SHOP = ['Shop', [['dashboard', 'home', 'Dashboard'], ...MANAGER[1][1].slice(0, 5), ...MANAGER[2][1].filter(l => l[0] !== 'warehouse')]];
    const MENUS = { ceo: EXEC, admin: [...EXEC, SHOP], manager: MANAGER, store_manager: MANAGER, warehouse: [['', [['warehouse', 'boxes', 'Warehouse']]]] };
    // The price list is its own page; give it the portal's menu
    if (location.pathname.startsWith('/company-pricing')) MENUS.company = MENUS.business_client = [['', [['company-portal#dashboard', 'home', 'Dashboard'], ['company-portal#proforma', 'file-invoice', 'Proforma Invoices'],
        ['company-portal#transactions', 'exchange-alt', 'Transactions'], ['company-portal#quick-sale', 'shopping-cart', 'Quick Sale'], ['company-portal#tax-management', 'percentage', 'Tax Management'],
        ['company-pricing', 'tags', 'Prices'], ['company-portal#company-profile', 'building', 'Company Profile'], ['company-portal#settings', 'cog', 'Settings']]]];

    function drawMenu() {
        const box = document.querySelector('.sidebar .nav-links');
        const menu = MENUS[role];
        if (!box || !menu) return;
        const page = location.pathname.replace(/^\/|\.html$|\/$/g, '') || 'dashboard';
        const here = page === 'ceo-portal' ? `${page}#${location.hash.slice(1) || 'overview'}` : page;
        const link = ([href, icon, label]) => `<a href="/${href}" class="nav-item${href === here ? ' active' : ''}"${href === here ? ' aria-current="page"' : ''}><i class="fas fa-${icon}"></i> ${label}</a>`;
        // Groups stay shut until clicked; the one holding this page starts open
        box.innerHTML = menu.map(([title, links]) => {
            if (!title) return links.map(link).join('');
            const open = links.some(l => l[0] === here) || openGroups.has(title);
            return `<button type="button" class="nav-group" aria-expanded="${open}">${title}<i class="fas fa-chevron-down"></i></button><div class="nav-sub"${open ? '' : ' hidden'}>${links.map(link).join('')}</div>`;
        }).join('');
        box.querySelector('.active')?.scrollIntoView({ block: 'nearest' });
    }
    const openGroups = new Set(JSON.parse(localStorage.getItem('menuOpen') || '[]'));
    document.addEventListener('click', e => {
        const head = e.target.closest('.nav-group');
        if (!head) return;
        e.stopPropagation(); // on phones the menu must stay open
        const open = head.getAttribute('aria-expanded') !== 'true';
        head.setAttribute('aria-expanded', open);
        head.nextElementSibling.hidden = !open;
        openGroups[open ? 'add' : 'delete'](head.textContent.trim());
        localStorage.setItem('menuOpen', JSON.stringify([...openGroups]));
    }, true);

    /* Sorting for ordinary tables. Tables drawn by ui.js sort their own data. */
    const value = text => {
        const t = text.trim();
        const n = t.replace(/GH₵|₵|GHS|,|%|\s/g, '');
        if (n !== '' && !Number.isNaN(Number(n))) return Number(n);
        const d = /\d[/-]\d|[A-Z][a-z]{2} \d/.test(t) ? Date.parse(t) : NaN;
        return Number.isNaN(d) ? t.toLowerCase() : d;
    };
    function sort(table) {
        const { column, direction } = table.sorting;
        const body = table.tBodies[0];
        const rows = [...body.rows].filter(r => r.cells.length > column && !r.cells[0].hasAttribute('colspan'));
        const sorted = [...rows].sort((a, b) => {
            const x = value(a.cells[column].querySelector('input')?.value ?? a.cells[column].innerText), y = value(b.cells[column].querySelector('input')?.value ?? b.cells[column].innerText);
            return (typeof x === typeof y ? (x > y) - (x < y) : String(x).localeCompare(String(y))) * direction;
        });
        if (sorted.some((r, i) => r !== rows[i])) sorted.forEach(r => body.appendChild(r));
    }
    document.addEventListener('click', e => {
        const th = e.target.closest('th');
        const table = th?.closest('table');
        if (!table || table.dataset.sorted === 'own' || !table.tHead?.contains(th) || !table.tBodies[0] || !th.innerText.trim() || /^actions?$/i.test(th.innerText.trim())) return;
        const column = th.cellIndex;
        const direction = table.sorting?.column === column ? -table.sorting.direction : 1;
        table.sorting = { column, direction };
        [...th.parentElement.cells].forEach(c => c.removeAttribute('aria-sort'));
        th.setAttribute('aria-sort', direction > 0 ? 'ascending' : 'descending');
        sort(table);
        // Keep the order when the page redraws its rows
        if (!table.watching) {
            table.watching = new MutationObserver(() => { table.watching.disconnect(); sort(table); table.watching.observe(table.tBodies[0], { childList: true }); });
            table.watching.observe(table.tBodies[0], { childList: true });
        }
    });

    const style = document.createElement('style');
    style.textContent = `thead th:not(:empty) { cursor: pointer; user-select: none; }
        th[aria-sort="ascending"]::after { content: " \\2191"; color: #7a0a14; } th[aria-sort="descending"]::after { content: " \\2193"; color: #7a0a14; }
        .sidebar .nav-links { overflow-y: auto; min-height: 0; flex: 1; }
        .sidebar .nav-group { display: flex; width: 100%; align-items: center; justify-content: space-between; gap: 8px; margin: 6px 0 2px; padding: 11px 14px; border: 0; border-radius: 10px; background: none; color: #f3d7da; font: inherit; font-size: 13px; font-weight: 800; cursor: pointer; text-align: left; }
        .sidebar .nav-group:hover { background: rgb(255 255 255 / .08); color: #fff; }
        .sidebar .nav-group:focus-visible { outline: 2px solid #fff; outline-offset: -2px; }
        .sidebar .nav-group i { font-size: 11px; transition: transform .2s; }
        .sidebar .nav-group[aria-expanded="true"] i { transform: rotate(180deg); }
        .sidebar .nav-sub { margin-left: 12px; padding-left: 8px; border-left: 1px solid rgb(255 255 255 / .18); }
        .sidebar .nav-sub[hidden] { display: none; }`;
    const start = () => {
        document.head.appendChild(style);
        // Added last, so it settles each older page's own styles
        document.head.insertAdjacentHTML('beforeend', '<link rel="stylesheet" href="/finish.css">');
        drawMenu();
        summary();
    };

    /* The menu pages (Inventory, Credit, Staff) open with the numbers that matter. */
    async function summary() {
        const page = location.pathname.replace(/^\/|\.html$|\/$/g, '');
        const menu = document.querySelector('#tab-overview :is(.inventory-menu-grid, .menu-grid)');
        const get = async url => { const r = await fetch(url, { headers: { Authorization: `Bearer ${token}` } }); if (!r.ok) throw new Error(url); return r.json(); };
        const whole = n => Number(n).toLocaleString();
        const amount = n => window.formatCurrency ? window.formatCurrency(n) : Number(n).toFixed(2);
        const sources = {
            inventory: async () => (await get('/api/reports-centre/stock')).kpis.map(k => [k.label, k.type === 'money' ? amount(k.value) : whole(k.value)]),
            'credit-customers': async () => {
                const c = await get('/api/insights/customers');
                return [['Customers', whole(c.length)], ['Owed to us', amount(c.reduce((s, x) => s + Number(x.current_balance), 0))], ['With a balance', whole(c.filter(x => Number(x.current_balance) > 0).length)], ['Credit allowed', amount(c.reduce((s, x) => s + Number(x.credit_limit), 0))]];
            },
            'pos-register': async () => {
                const u = await get('/api/users');
                return [['Staff accounts', whole(u.length)], ['Active', whole(u.filter(x => x.status === 'Active').length)], ['Cashiers', whole(u.filter(x => x.role === 'cashier').length)], ['Managers', whole(u.filter(x => /manager/.test(x.role)).length)]];
            }
        };
        if (!menu || !sources[page]) return;
        const box = document.createElement('div');
        box.className = 'hub-kpis';
        box.innerHTML = '<p>Loading…</p>';
        menu.before(box);
        try {
            box.innerHTML = (await sources[page]()).map(([label, v]) => `<div><span>${label}</span><strong>${v}</strong></div>`).join('');
        } catch { box.remove(); }
    }
    window.addEventListener('hashchange', drawMenu);
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
