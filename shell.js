/* One menu, workspace status bar, live hub KPIs, and click-to-sort on every portal page. */
(() => {
    // On the business portal (or a page opened from it) the company sign-in wins over any staff token left in this browser
    const rawToken = ((/company-portal|company-pricing/.test(location.pathname) && /company-portal/.test(location.pathname + document.referrer) || /company-portal/.test(document.referrer)) && localStorage.getItem('companyToken')) || localStorage.getItem('authToken') || localStorage.getItem('companyToken');
    let payload = {};
    try { payload = JSON.parse(atob(rawToken.split('.')[1].replace(/-/g, '+').replace(/_/g, '/'))); } catch { }
    const role = (payload.role || payload.type || '').toLowerCase();

    const EXEC = [
        ['', [['ceo-portal#overview', 'chart-pie', 'Overview'], ['analytics', 'file-alt', 'Reports'], ['day-report', 'calendar-check', 'End of day']]],
        ['Operations', [['ceo-portal#credit', 'credit-card', 'Store credit'], ['ceo-portal#branches', 'building', 'Branches'], ['ceo-portal#performance', 'chart-bar', 'Branch performance'],
            ['ceo-portal#stock', 'exclamation-circle', 'Stock alerts'], ['ceo-portal#orders', 'file-invoice', 'Purchase orders'], ['ceo-portal#suppliers', 'truck', 'Suppliers'],
            ['warehouse', 'boxes', 'Warehouse'], ['company-pricing', 'briefcase', 'Company accounts']]],
        ['Expenses', [['expenses', 'wallet', 'Record expense'], ['analytics?r=expenses', 'file-alt', 'Expense report']]],
        ['Administration', [['ceo-portal#users', 'users-cog', 'Users'], ['ceo-portal#taxes', 'percentage', 'Taxes'], ['ceo-portal#security', 'shield-alt', 'Security'], ['ceo-portal#audit', 'history', 'Audit trail']]]
    ];
    // Shared blocks, so the manager menu and the admin's shop section stay identical
    const TOP_LINKS = [['dashboard', 'home', 'Dashboard'], ['pos', 'cash-register', 'Point of sale'], ['transactions', 'receipt', 'Transactions'], ['analytics', 'file-alt', 'Reports'], ['day-report', 'calendar-check', 'End of day']];
    const SALES_GROUP = ['Sales', [['sales-dashboard', 'chart-line', 'Sales report'], ['profitability', 'coins', 'Profitability'], ['promotions', 'tags', 'Promotions']]];
    const EXPENSES_GROUP = ['Expenses', [['expenses', 'wallet', 'Record expense'], ['analytics?r=expenses', 'file-alt', 'Expense report']]];
    const STOCK_GROUP = ['Stock', [['inventory', 'warehouse', 'Inventory'], ['warehouse', 'boxes', 'Warehouse'], ['categories', 'tags', 'Categories'], ['suppliers', 'truck', 'Suppliers'],
        ['purchase-orders', 'file-invoice', 'Purchase orders'], ['bulk-upload', 'upload', 'Bulk upload'], ['negative-stock', 'exclamation-triangle', 'Negative stock']]];
    const TEAM_GROUP = ['Team', [['pos-register', 'user-plus', 'Staff'], ['settings', 'cog', 'Settings']]];
    const MANAGER = [
        ['', TOP_LINKS],
        SALES_GROUP,
        ['Customers', [['credit-customers', 'address-book', 'Credit'], ['customers', 'user-friends', 'Customers'], ['company-pricing', 'briefcase', 'Company accounts']]],
        EXPENSES_GROUP,
        STOCK_GROUP,
        TEAM_GROUP
    ];
    // Admin runs the whole business: the executive groups above, then the shop floor groups
    const SHOP = [
        ['Shop', [['dashboard', 'home', 'Dashboard'], ['pos', 'cash-register', 'Point of sale'], ['transactions', 'receipt', 'Transactions']]],
        SALES_GROUP,
        ['Customers', [['credit-customers', 'address-book', 'Credit'], ['customers', 'user-friends', 'Customers']]],
        STOCK_GROUP,
        TEAM_GROUP
    ];
    const TILL = [['', [['pos', 'cash-register', 'Till'], ['transactions', 'receipt', 'Transactions']]]];
    const MENUS = { cashier: TILL, ceo: EXEC, admin: [...EXEC, ...SHOP], manager: MANAGER, store_manager: MANAGER, warehouse: [['', [['warehouse', 'boxes', 'Warehouse']]]] };

    let reports = [];
    // The report list is remembered between visits so the menu is right on the first paint; it is refreshed quietly in the background
    try { reports = JSON.parse(sessionStorage.getItem(`reportMenu:${role}`) || localStorage.getItem(`reportMenu:${role}`)) || []; } catch { }
    if (MENUS[role]?.some(g => g[1].some(l => l[0] === 'analytics'))) {
        fetch('/api/reports-centre', { headers: { Authorization: `Bearer ${rawToken}` } }).then(r => r.ok ? r.json() : []).then(list => {
            if (!list.length) return;
            const changed = JSON.stringify(list) !== JSON.stringify(reports);
            reports = list;
            sessionStorage.setItem(`reportMenu:${role}`, JSON.stringify(list));
            try { localStorage.setItem(`reportMenu:${role}`, JSON.stringify(list)); } catch { }
            if (changed) drawMenu();
        }).catch(() => { });
    }
    // Put the report groups after the first block of links, in place of the single Reports link
    function withReports(menu) {
        if (!reports.length || !menu.some(g => g[1].some(l => l[0] === 'analytics'))) return menu;
        const groups = ['Money', 'Sales', 'Stock'].map(name => [`${name} reports`, reports.filter(r => r.group === name).map(r => [`analytics?r=${r.key}`, 'file-alt', r.title])]).filter(g => g[1].length);
        const rest = menu.map(([title, links]) => [title, links.filter(l => l[0] !== 'analytics')]);
        return [rest[0], ...groups, ...rest.slice(1)];
    }

    function drawMenu() {
        const box = document.querySelector('.sidebar .nav-links');
        const menu = MENUS[role] && withReports(MENUS[role]);
        if (!box || !menu) return;
        const page = location.pathname.replace(/^\/|\.html$|\/$/g, '') || 'dashboard';
        const here = page === 'ceo-portal' ? `${page}#${location.hash.slice(1) || 'overview'}`
            : page === 'analytics' && reports.length ? `analytics?r=${new URLSearchParams(location.search).get('r') || 'profit-loss'}` : page;
        const link = ([href, icon, label]) => `<a href="/${href}" class="nav-item${href === here ? ' active' : ''}"${href === here ? ' aria-current="page"' : ''}><i class="fas fa-${icon}"></i> ${label}</a>`;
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
        e.stopPropagation();
        const open = head.getAttribute('aria-expanded') !== 'true';
        head.setAttribute('aria-expanded', open);
        head.nextElementSibling.hidden = !open;
        openGroups[open ? 'add' : 'delete'](head.textContent.trim());
        localStorage.setItem('menuOpen', JSON.stringify([...openGroups]));
    }, true);

    /* POS-standard Workspace Top Bar across every portal surface */
    function drawTopBar() {
        const host = document.querySelector('main.sv, main.main-content, div.main-content');
        if (!host || host.querySelector('.ws-topbar')) return;
        const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
        const isCompany = role === 'company' || role === 'business_client';
        // "NOVELTY THE SPARROW ENTERPRISE -DZORWULU" -> "Dzorwulu": the business name is already on every page
        const shortShop = name => {
            const s = String(name || '').replace(/^NOVELTY THE SPARROW ENTERPRISE\s*-?\s*/i, '').trim() || String(name || '');
            return s.replace(/\w\S*/g, w => w.charAt(0).toUpperCase() + w.slice(1).toLowerCase());
        };
        // Small built-in icons, so the buttons still show when the icon font does not load
        const icon = d => `<svg class="ws-ico" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${d}</svg>`;
        const ICON_TILL = icon('<rect x="3" y="11" width="18" height="10" rx="2"/><path d="M7 11V5h10v6M10 8h4M7 15h2M11 15h2M15 15h2"/>');
        const ICON_DAY = icon('<rect x="3" y="4" width="18" height="17" rx="2"/><path d="M16 2v4M8 2v4M3 10h18M9 15l2 2 4-4"/>');
        const ICON_REPORTS = icon('<path d="M4 20V10M10 20V4M16 20v-7M22 20H2"/>');
        const ICON_PRINT = icon('<path d="M6 9V3h12v6M6 18H4a2 2 0 0 1-2-2v-5a2 2 0 0 1 2-2h16a2 2 0 0 1 2 2v5a2 2 0 0 1-2 2h-2"/><rect x="6" y="14" width="12" height="8" rx="1"/>');
        const ICON_USER = icon('<circle cx="12" cy="8" r="4"/><path d="M4 21c1.5-4 4.5-6 8-6s6.5 2 8 6"/>');
        const link = (href, cls, ico, label, title) =>
            `<a href="${href}" class="ws-quick-link${cls ? ' ' + cls : ''}" title="${esc(title || label)}" aria-label="${esc(title || label)}">${ico}<span class="ws-label">${esc(label)}</span></a>`;
        const suiteName = role === 'ceo' ? 'Executive Suite'
            : role === 'admin' ? 'Enterprise Admin'
            : isCompany ? `Business Portal${payload.company_name ? ' · ' + payload.company_name : ''}`
            : role === 'warehouse' ? 'Warehouse Operations'
            : `Store Management${payload.store_location ? ' · ' + shortShop(payload.store_location) : ''}`;
        const dateLabel = new Date().toLocaleDateString([], { weekday: 'short', day: 'numeric', month: 'short', year: 'numeric' });

        let quickActions = '';
        if (['admin', 'manager', 'store_manager'].includes(role)) {
            quickActions = link('/pos', 'primary', ICON_TILL, 'Open POS till') + link('/day-report', '', ICON_DAY, 'End of day');
        } else if (role === 'ceo') {
            quickActions = link('/analytics', '', ICON_REPORTS, 'Reports') + link('/day-report', 'primary', ICON_DAY, 'End of day');
        }

        const profileHref = isCompany ? '/company-portal#company-profile' : '/profile';
        const bar = document.createElement('div');
        bar.className = 'ws-topbar';
        bar.innerHTML = `<div class="ws-topbar-left">
                <span class="ws-suite-pill" title="${esc(suiteName)}">${suiteName.includes(' · ')
                    ? `<span class="ws-suite-role">${esc(suiteName.split(' · ')[0])} · </span><span class="ws-suite-place">${esc(suiteName.split(' · ').slice(1).join(' · '))}</span>`
                    : esc(suiteName)}</span>
                <span class="ws-date">${esc(dateLabel)}</span>
            </div>
            <div class="ws-topbar-right">
                <span class="ws-online-badge" id="wsOnlineBadge" role="status" title="${navigator.onLine ? 'Online' : 'Offline'}"><span class="ws-label">${navigator.onLine ? 'Online' : 'Offline'}</span></span>
                ${quickActions}
                <button type="button" class="ws-quick-link ws-export" hidden title="Print or export tables" aria-label="Print or export tables" aria-haspopup="dialog">${ICON_PRINT}<span class="ws-label">Print / export</span></button>
                ${link(profileHref, 'ws-account', ICON_USER, payload.name || payload.company_name || payload.email || 'Account', 'Account profile')}
            </div>`;
        if (host.classList.contains('sv')) {
            bar.style.margin = '-24px -32px 20px';
        }
        const menuBtn = host.querySelector(':scope > .menu-btn');
        if (menuBtn) menuBtn.after(bar);
        else host.prepend(bar);
        // Phones: the menu button sits at the start of the bar, on the same row as everything else
        const ICON_MENU = icon('<path d="M4 6h16M4 12h16M4 18h16"/>');
        const takeBurger = () => {
            const burger = host.querySelector(':scope > .menu-btn') || document.querySelector('body > .mobile-menu-btn');
            if (!burger || burger.closest('.ws-topbar')) return;
            burger.classList.add('ws-burger');
            burger.innerHTML = ICON_MENU;
            if (!burger.getAttribute('aria-label')) burger.setAttribute('aria-label', 'Open menu');
            bar.querySelector('.ws-topbar-left').prepend(burger);
        };
        takeBurger();

        const syncOnline = () => {
            const b = document.getElementById('wsOnlineBadge');
            if (!b) return;
            const state = navigator.onLine ? 'Online' : 'Offline';
            b.innerHTML = `<span class="ws-label">${state}</span>`;
            b.title = state;
            b.classList.toggle('offline', !navigator.onLine);
        };
        window.addEventListener('online', syncOnline);
        window.addEventListener('offline', syncOnline);

        // Print / export: shown while the page has a table; its code loads on the first click
        const exportBtn = bar.querySelector('.ws-export');
        const hasTable = () => { exportBtn.hidden = !host.querySelector('table thead'); };
        hasTable();
        let pending;
        new MutationObserver(() => { takeBurger(); clearTimeout(pending); pending = setTimeout(hasTable, 300); }).observe(host, { childList: true, subtree: true });
        exportBtn.addEventListener('click', () => {
            if (window.tableExport) return window.tableExport.open();
            exportBtn.disabled = true;
            const s = document.createElement('script');
            s.src = '/table-export.js';
            s.onload = () => { exportBtn.disabled = false; window.tableExport.open(); };
            s.onerror = () => { exportBtn.disabled = false; alert('Could not open printing. Check the connection and try again.'); };
            document.head.appendChild(s);
        });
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
        table.tBodies[0].querySelectorAll('.row-detail').forEach(d => d.remove());
        const { column, direction } = table.sorting;
        const body = table.tBodies[0];
        const rows = [...body.rows].filter(r => r.cells.length > column && !r.cells[0].hasAttribute('colspan'));
        const sorted = [...rows].sort((a, b) => {
            const x = value(a.cells[column].querySelector('input')?.value ?? a.cells[column].innerText);
            const y = value(b.cells[column].querySelector('input')?.value ?? b.cells[column].innerText);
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
        if (!table.watching) {
            table.watching = new MutationObserver(changes => {
                // Expanding a row adds a .row-detail strip: that is not new data, do not re-sort (and delete) for it
                const dataChanged = changes.some(c => [...c.addedNodes, ...c.removedNodes].some(n => n.nodeType === 1 && !n.classList.contains('row-detail')));
                table.watching.disconnect();
                if (dataChanged) sort(table);
                table.watching.observe(table.tBodies[0], { childList: true });
            });
            table.watching.observe(table.tBodies[0], { childList: true });
        }
    });

    /* Click any row in an ordinary table to expand a detail strip with every column's value */
    const escHtml = v => String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
    document.addEventListener('click', e => {
        if (e.target.closest('button, a, input, select, textarea, label, .row-detail')) return;
        const tr = e.target.closest('td')?.closest('tr');
        const table = tr?.closest('table');
        if (!table || table.dataset.sorted === 'own' || !table.tHead || !table.tBodies?.[0]) return;
        const heads = [...table.tHead.rows[0].cells].map(c => c.innerText.trim());
        if (!heads.length || tr.cells.length !== heads.length) return;
        const next = tr.nextElementSibling;
        if (next?.classList.contains('row-detail')) { next.remove(); return; }
        const pairs = [...tr.cells].map((cell, i) => {
            const text = (cell.querySelector('input')?.value ?? cell.innerText).replace(/\s+/g, ' ').trim();
            return heads[i] && text ? [heads[i], text] : null;
        }).filter(Boolean);
        if (!pairs.length) return;
        const d = document.createElement('tr');
        d.className = 'row-detail';
        d.innerHTML = `<td colspan="${tr.cells.length}"><div class="row-detail-grid">${pairs.map(([h, v]) => `<div><span>${escHtml(h)}</span><b>${escHtml(v)}</b></div>`).join('')}</div></td>`;
        tr.after(d);
    });

    const style = document.createElement('style');
    style.textContent = `thead th:not(:empty) { cursor: pointer; user-select: none; }
        th[aria-sort="ascending"]::after { content: " \\2191"; color: #182888; } th[aria-sort="descending"]::after { content: " \\2193"; color: #182888; }
        .sidebar .nav-links { overflow-y: auto; min-height: 0; flex: 1; }
        .sidebar .nav-group { display: flex; width: 100%; align-items: center; justify-content: space-between; gap: 8px; margin: 6px 0 2px; padding: 11px 14px; border: 0; border-radius: 10px; background: none; color: #FFFFFF; font: inherit; font-size: 13px; font-weight: 800; cursor: pointer; text-align: left; }
        .sidebar .nav-group:hover { background: rgb(255 255 255 / .08); color: #fff; }
        .sidebar .nav-group:focus-visible { outline: 2px solid #fff; outline-offset: -2px; }
        .sidebar .nav-group i { font-size: 11px; transition: transform .2s; }
        .sidebar .nav-group[aria-expanded="true"] i { transform: rotate(180deg); }
        .sidebar .nav-sub { margin-left: 12px; padding-left: 8px; border-left: 1px solid rgb(255 255 255 / .18); }
        .sidebar .nav-sub[hidden] { display: none; }`;

    const start = () => {
        document.head.appendChild(style);
        if (!document.querySelector('link[href="/finish.css"]')) document.head.insertAdjacentHTML('beforeend', '<link rel="stylesheet" href="/finish.css">');
        const draw = () => {
        drawMenu();
        drawTopBar();
        const name = document.getElementById('userName'), kind = document.getElementById('userRole');
        if (name && !name.textContent.trim()) name.textContent = payload.name || payload.company_name || payload.email || '';
        if (kind && !kind.textContent.trim()) kind.textContent = role.replace(/_/g, ' ').replace(/^./, c => c.toUpperCase());
        };
        draw();
        // Some pages build their menu after this script, and the figures need every script: finish when the page is complete
        const finish = () => { draw(); summary(); };
        if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', finish); else finish();
    };

    /* Live KPI strips for operational hubs & configuration screens */
    async function summary() {
        const page = location.pathname.replace(/^\/|\.html$|\/$/g, '');
        const get = async url => { const r = await fetch(url, { headers: { Authorization: `Bearer ${rawToken}` } }); if (!r.ok) throw new Error(url); return r.json(); };
        const whole = n => Number(n || 0).toLocaleString();
        const amount = n => window.formatCurrency ? window.formatCurrency(Number(n) || 0) : Number(n || 0).toFixed(2);

        const targets = {
            inventory: () => document.querySelector('#tab-overview :is(.inventory-menu-grid, .menu-grid)'),
            'credit-customers': () => document.querySelector('#tab-overview :is(.inventory-menu-grid, .menu-grid)'),
            'pos-register': () => document.querySelector('#tab-overview :is(.inventory-menu-grid, .menu-grid)'),
            categories: () => document.querySelector('.main-content .card, .main-content form')
        };

        const sources = {
            inventory: async () => (await get('/api/reports-centre/stock')).kpis
                .filter(k => k.label !== 'Out' && k.label !== 'Low')
                .map(k => [k.label, k.type === 'money' ? amount(k.value) : whole(k.value)]),
            'credit-customers': async () => {
                const { summary: c } = await get('/api/insights/customers?limit=1');
                return [
                    ['Total owed to us', amount(c.owed)],
                    ['Credit customers', whole(c.count)],
                    ['With active balance', whole(c.withBalance)],
                    ['Approved credit limit', amount(c.limitTotal)]
                ];
            },
            'pos-register': async () => {
                const u = await get('/api/users');
                return [
                    ['Staff accounts', whole(u.length)],
                    ['Active staff', whole(u.filter(x => x.status === 'Active').length)],
                    ['Cashiers', whole(u.filter(x => x.role === 'cashier' || x.role === 'teller').length)],
                    ['Managers', whole(u.filter(x => /manager/.test(x.role)).length)]
                ];
            },
            categories: async () => {
                const [cats, stock] = await Promise.all([get('/api/categories'), get('/api/reports-centre/items').catch(() => ({ rows: [] }))]);
                const items = stock.rows || [];
                return [
                    ['Active categories', whole(cats.length)],
                    ['Catalog products', whole(items.length)],
                    ['Categorized items', whole(items.filter(i => i.category && i.category !== 'Uncategorized').length)],
                    ['Needs reorder', whole(items.filter(i => Number(i.stock) <= Number(i.reorder || 0)).length)]
                ];
            },
        };

        const anchor = targets[page]?.();
        if (!anchor || !sources[page] || document.querySelector('.hub-kpis')) return;
        const box = document.createElement('div');
        box.className = 'hub-kpis';
        box.innerHTML = '<p>Loading…</p>';
        anchor.before(box);
        try {
            box.innerHTML = (await sources[page]()).map(([label, v]) => `<div><span>${label}</span><strong>${v}</strong></div>`).join('');
        } catch { box.remove(); }
    }

    window.addEventListener('hashchange', drawMenu);
    window.addEventListener('reportchange', drawMenu);
    // This script sits at the end of the page: draw the menu and header now, not after every other download
    start();
})();
