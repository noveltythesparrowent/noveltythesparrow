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
    const MENUS = { ceo: EXEC, admin: [...EXEC, ['Shop', MANAGER[0][1].slice(0, 1).concat(MANAGER[1][1].slice(0, 2), MANAGER[2][1])]], manager: MANAGER, store_manager: MANAGER, warehouse: [['', [['warehouse', 'boxes', 'Warehouse']]]] };

    function drawMenu() {
        const box = document.querySelector('.sidebar .nav-links');
        const menu = MENUS[role];
        if (!box || !menu) return;
        const page = location.pathname.replace(/^\/|\.html$|\/$/g, '') || 'dashboard';
        const here = page === 'ceo-portal' ? `${page}#${location.hash.slice(1) || 'overview'}` : page;
        box.innerHTML = menu.map(([title, links]) => (title ? `<div class="nav-section">${title}</div>` : '') + links.map(([href, icon, label]) =>
            `<a href="/${href}" class="nav-item${href === here ? ' active' : ''}"${href === here ? ' aria-current="page"' : ''}><i class="fas fa-${icon}"></i> ${label}</a>`).join('')).join('');
        box.querySelector('.active')?.scrollIntoView({ block: 'nearest' });
    }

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
            const x = value(a.cells[column].innerText), y = value(b.cells[column].innerText);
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
        .sidebar .nav-links { overflow-y: auto; min-height: 0; } .sidebar .nav-section { padding: 10px 14px 2px; font-size: 12px; font-weight: 700; }
        .sidebar .nav-links .nav-item { padding-top: 6px !important; padding-bottom: 6px !important; min-height: 0 !important; margin-bottom: 1px !important; }`;
    const start = () => { document.head.appendChild(style); drawMenu(); };
    window.addEventListener('hashchange', drawMenu);
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
