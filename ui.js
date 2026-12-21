/* Shared by the report centre, executive portal and end of day. */
const $ = id => document.getElementById(id);
const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const me = (() => { try { return JSON.parse(atob(localStorage.getItem('authToken').split('.')[1].replace(/-/g, '+').replace(/_/g, '/'))); } catch { return {}; } })();
const cash = v => formatCurrency(Number(v) || 0);
// A plain YYYY-MM-DD is a calendar day, not midnight in London
const day = v => new Date(/^\d{4}-\d\d-\d\d$/.test(v) ? `${v}T00:00` : v);
const show = (v, type) => v === null || v === undefined || v === '' ? '' : type === 'money' ? cash(v)
    : type === 'number' ? Number(v).toLocaleString()
    : type === 'date' ? day(v).toLocaleDateString()
    : type === 'datetime' ? new Date(v).toLocaleString([], { day: 'numeric', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit' }) : String(v);

async function api(path, method = 'GET', body) {
    // A busy server can fail a read once; reading again is harmless, writing again is not
    let res;
    for (let attempt = 0; ; attempt++) {
        try {
            res = await fetch(path, { method, headers: { 'Authorization': `Bearer ${localStorage.getItem('authToken')}`, 'Content-Type': 'application/json' }, body: body && JSON.stringify(body) });
        } catch (err) { if (method !== 'GET' || attempt >= 2) throw err; await new Promise(r => setTimeout(r, 700 * (attempt + 1))); continue; }
        if (method === 'GET' && res.status >= 500 && attempt < 2) { await new Promise(r => setTimeout(r, 700 * (attempt + 1))); continue; }
        break;
    }
    if (res.status === 401) window.location.replace('/login');
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.message || 'The request failed');
    return data;
}

function say(text, bad) {
    let box = $('toast');
    if (!box) { box = document.body.appendChild(document.createElement('div')); box.id = 'toast'; box.setAttribute('role', 'status'); }
    box.textContent = text; box.className = bad ? 'bad' : ''; box.hidden = false;
    clearTimeout(say.timer); say.timer = setTimeout(() => { box.hidden = true; }, 5000);
}

const kpiCards = list => `<div class="kpis">${list.map((k, i) => `<div class="kpi${i === 0 ? ' lead' : ''}${k.tone ? ' ' + k.tone : ''}"><span>${esc(k.label)}</span><strong>${esc(show(k.value, k.type))}</strong>${k.sub ? `<em>${esc(k.sub)}</em>` : ''}</div>`).join('')}</div>`;

/** Horizontal bars for the largest values. */
function bars(rows, label, value, type = 'money', keepOrder = false) {
    const totals = new Map();
    for (const r of rows) totals.set(r[label], (totals.get(r[label]) || 0) + Number(r[value] || 0));
    let list = [...totals].filter(([, v]) => v > 0);
    if (!keepOrder) list.sort((a, b) => b[1] - a[1]);
    list = keepOrder ? list : list.slice(0, 8);
    const top = Math.max(...list.map(([, v]) => v), 1);
    return list.length ? `<div class="bars">${list.map(([name, v]) => `<div class="bar-row"><span title="${esc(name)}">${esc(/^\d{4}-\d\d-\d\d/.test(name) ? show(name, 'date') : name)}</span><span><i style="width:${(100 * v / top).toFixed(1)}%"></i></span><b>${esc(show(v, type))}</b></div>`).join('')}</div>`
        : '<p class="sv-sub">Nothing to chart for this period.</p>';
}

const shortDay = v => /^\d{4}-\d\d-\d\d/.test(v) ? day(String(v).slice(0, 10)).toLocaleDateString([], { day: 'numeric', month: 'short' }) : String(v);
const nothing = '<p class="sv-sub">Nothing to chart for this period.</p>';
// Fixed order, checked for colour-blind separation; a fifth slice folds into "Other"
const HUES = ['#182888', '#F8A808', '#384898', '#1a9e6c'];

/** A line or column chart over rows already in order. */
function plot(rows, label, value, { type = 'money', line = false, name = 'Sales', W = 640 } = {}) {
    const data = rows.map(r => [r[label], Number(r[value]) || 0]);
    if (!data.some(d => d[1])) return nothing;
    const H = 240, L = 58, B = 26, T = 10;
    const max = Math.max(...data.map(d => d[1]), 0), min = Math.min(...data.map(d => d[1]), 0);
    const step = (W - L - 8) / data.length, x = i => L + step * (i + .5), y = v => T + (H - T - B) * (max - v) / ((max - min) || 1);
    const tick = v => Math.abs(v) >= 1000 ? `${+(v / 1000).toFixed(1)}k` : `${Math.round(v)}`;
    const grid = [...new Set([min, min + (max - min) / 2, max])].map(v => `<line x1="${L}" x2="${W - 8}" y1="${y(v)}" y2="${y(v)}" class="grid"/><text x="${L - 8}" y="${y(v) + 4}" text-anchor="end">${tick(v)}</text>`).join('');
    const every = Math.ceil(data.length / (W / 80));
    const axis = data.map(([k], i) => i % every ? '' : `<text x="${x(i)}" y="${H - 6}" text-anchor="middle">${esc(shortDay(k))}</text>`).join('');
    const tip = ([k, v]) => `<title>${esc(shortDay(k))}: ${esc(show(v, type))}</title>`;
    const marks = line
        ? `<polyline class="line" points="${data.map(([, v], i) => `${x(i)},${y(v)}`).join(' ')}"/>` + data.map((d, i) => `<circle cx="${x(i)}" cy="${y(d[1])}" r="4">${tip(d)}</circle>`).join('')
        : data.map((d, i) => `<rect x="${x(i) - Math.min(step * .35, 18)}" y="${Math.min(y(d[1]), y(0))}" width="${Math.min(step * .7, 36)}" height="${Math.max(Math.abs(y(d[1]) - y(0)), 1)}" rx="3">${tip(d)}</rect>`).join('');
    return `<svg class="plot" viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(name)} chart">${grid}${axis}${marks}</svg>`;
}

/** Share of a whole, with every slice named and valued beside it. */
function donut(rows, label, value) {
    let list = rows.map(r => [r[label], Number(r[value]) || 0]).filter(d => d[1] > 0).sort((a, b) => b[1] - a[1]);
    if (!list.length) return nothing;
    if (list.length > 4) list = [...list.slice(0, 3), ['Other', list.slice(3).reduce((s, d) => s + d[1], 0)]];
    const total = list.reduce((s, d) => s + d[1], 0), around = 2 * Math.PI * 62;
    let from = 0;
    const slices = list.map(([name, v], i) => {
        const size = around * v / total, gap = list.length > 1 ? 2 : 0;
        const part = `<circle r="62" cx="80" cy="80" stroke="${HUES[i]}" stroke-dasharray="${Math.max(size - gap, 1)} ${around}" stroke-dashoffset="${-from}"><title>${esc(name)}: ${esc(cash(v))}</title></circle>`;
        from += size;
        return part;
    }).join('');
    return `<div class="donut"><svg viewBox="0 0 160 160" role="img" aria-label="Share chart"><g transform="rotate(-90 80 80)">${slices}</g></svg>
        <ul>${list.map(([name, v], i) => `<li><i style="background:${HUES[i]}"></i><span>${esc(name)}</span><b>${esc(cash(v))} (${Math.round(100 * v / total)}%)</b></li>`).join('')}</ul></div>`;
}

/** One dot per item along a shared scale. */
function dots(rows, label, value, type = 'number') {
    const list = rows.map(r => [r[label], Number(r[value]) || 0]).filter(d => d[1] > 0).sort((a, b) => b[1] - a[1]).slice(0, 8);
    if (!list.length) return nothing;
    const top = list[0][1];
    return `<div class="bars dots">${list.map(([name, v]) => `<div class="bar-row"><span title="${esc(name)}">${esc(name)}</span><span><em style="left:${(100 * v / top).toFixed(1)}%"></em></span><b>${esc(show(v, type))}</b></div>`).join('')}</div>`;
}

/**
 * A table with search, a filter for each marked column, sort on every column,
 * pages and CSV. columns: { key, label, type, filter, html(row) }.
 */
function dataTable(box, columns, rows, { name = 'report', empty = 'Nothing for this selection.', actions } = {}) {
    let sortKey = null, direction = 1, page = 1, per = 25, drawnRows = [];
    const filters = {};
    const numeric = c => c.type === 'money' || c.type === 'number';
    box.innerHTML = `<div class="table-tools">
            <input type="search" placeholder="Search" aria-label="Search the table">
            ${columns.filter(c => c.filter).map(c => `<select data-filter="${c.key}" aria-label="Filter by ${esc(c.label)}"><option value="">${esc(c.label)}: all</option>${[...new Set(rows.map(r => r[c.key]).filter(v => v !== null && v !== ''))].sort().map(v => `<option>${esc(v)}</option>`).join('')}</select>`).join('')}
            <button type="button" class="btn" data-csv>Download CSV</button>
        </div>
        <div class="scroll"><table data-sorted="own"><thead><tr>${columns.map(c => `<th class="${numeric(c) ? 'num' : ''}"><button type="button" data-sort="${c.key}">${esc(c.label)}</button></th>`).join('')}${actions ? '<th></th>' : ''}</tr></thead><tbody></tbody></table></div>
        <div class="pager"><span></span><select aria-label="Rows per page"><option>25</option><option>50</option><option>100</option></select><button type="button" class="btn small" data-page="-1">Previous</button><button type="button" class="btn small" data-page="1">Next</button></div>`;
    const search = box.querySelector('input[type=search]');
    // Print or export (table-export.js): every matching row, not just this page; numbers stay numbers in Excel
    box.querySelector('table')._export = {
        columns: columns.map(c => c.label),
        scopes: [{ id: 'all', label: 'Every row that matches the search' }, { id: 'page', label: 'This page only' }],
        rows: (scope, forSheet) => {
            const list = scope === 'page' ? visible().slice((page - 1) * per, page * per) : visible();
            return list.map(r => columns.map(c => forSheet && numeric(c) && r[c.key] !== null && r[c.key] !== '' && !Number.isNaN(Number(r[c.key])) ? Number(r[c.key]) : show(r[c.key], c.type)));
        }
    };

    const visible = () => {
        const q = search.value.trim().toLowerCase();
        const list = rows.filter(r => (!q || columns.some(c => String(r[c.key] ?? '').toLowerCase().includes(q)))
            && Object.entries(filters).every(([k, v]) => !v || String(r[k]) === v));
        if (!sortKey) return list;
        const col = columns.find(c => c.key === sortKey);
        const val = r => numeric(col) ? Number(r[sortKey] ?? -Infinity) : /date/.test(col.type) ? Date.parse(r[sortKey]) || 0 : String(r[sortKey] ?? '').toLowerCase();
        return [...list].sort((a, b) => ((val(a) > val(b)) - (val(a) < val(b))) * direction);
    };

    // Every field on the record, labelled; keys that are not columns still show (id, branch_id, ...)
    const detailHtml = r => {
        const known = new Map(columns.map(c => [c.key, c]));
        return `<div class="row-detail-grid">${Object.keys(r).filter(k => !k.startsWith('_')).map(k => {
            const c = known.get(k);
            const label = c ? c.label : k.replace(/_/g, ' ').replace(/\b\w/g, ch => ch.toUpperCase());
            let v = r[k];
            if (v && typeof v === 'object') v = JSON.stringify(v);
            const text = c ? show(v, c.type) : (typeof v === 'number' ? v.toLocaleString() : String(v ?? ''));
            return `<div><span>${esc(label)}</span><b>${esc(text)}</b></div>`;
        }).join('')}</div>`;
    };
    const toggleDetail = tr => {
        const next = tr.nextElementSibling;
        if (next && next.classList.contains('row-detail')) { next.remove(); return; }
        const cols = tr.cells.length;
        const d = document.createElement('tr');
        d.className = 'row-detail';
        d.innerHTML = `<td colspan="${cols}"></td>`;
        d.firstElementChild.innerHTML = detailHtml(drawnRows[Number(tr.dataset.ri)]);
        tr.after(d);
    };

    function draw() {
        const list = visible();
        const pages = Math.max(Math.ceil(list.length / per), 1);
        page = Math.min(Math.max(page, 1), pages);
        const part = list.slice((page - 1) * per, page * per);
        drawnRows = part;
        box.querySelector('tbody').innerHTML = part.map((r, i) => `<tr class="${r.strong ? 'strong' : ''}" data-ri="${i}">${columns.map(c => `<td class="${numeric(c) ? 'num' : ''}">${c.html ? c.html(r) : esc(show(r[c.key], c.type))}</td>`).join('')}${actions ? `<td style="text-align:right;white-space:nowrap">${actions(r)}</td>` : ''}</tr>`).join('')
            || `<tr><td colspan="${columns.length + (actions ? 1 : 0)}">${esc(empty)}</td></tr>`;
        box.querySelector('.pager span').textContent = `${list.length} rows, page ${page} of ${pages}`;
        box.querySelector('[data-page="-1"]').disabled = page <= 1;
        box.querySelector('[data-page="1"]').disabled = page >= pages;
        box.querySelectorAll('th button').forEach(b => b.parentElement.setAttribute('aria-sort', b.dataset.sort === sortKey ? (direction > 0 ? 'ascending' : 'descending') : 'none'));
    }

    box.oninput = e => {
        if (e.target.dataset.filter) filters[e.target.dataset.filter] = e.target.value;
        else if (e.target.closest('.pager')) per = Number(e.target.value);
        page = 1; draw();
    };
    box.onclick = e => {
        const tr = e.target.closest('tbody tr[data-ri]');
        if (tr && !e.target.closest('button, a, input, select, textarea, label')) { toggleDetail(tr); return; }
        const b = e.target.closest('button');
        if (!b) return;
        if (b.dataset.sort) { direction = sortKey === b.dataset.sort ? -direction : 1; sortKey = b.dataset.sort; draw(); }
        else if (b.dataset.page) { page += Number(b.dataset.page); draw(); }
        else if (b.hasAttribute('data-csv')) {
            // A leading =, +, - or @ would run as a formula in a spreadsheet
            const cell = v => `"${String(v ?? '').replace(/^([=+@]|-(?![\d.]))/, "'$1").replace(/"/g, '""')}"`;
            const lines = [columns.map(c => c.label), ...visible().map(r => columns.map(c => r[c.key]))];
            const a = document.createElement('a');
            a.href = URL.createObjectURL(new Blob(['﻿' + lines.map(l => l.map(cell).join(',')).join('\r\n')], { type: 'text/csv' }));
            a.download = `${name}.csv`;
            a.click();
        }
    };
    draw();
}

/** Page frame: sidebar, phone menu button and who is signed in. */
function frame() {
    document.body.insertAdjacentHTML('afterbegin', `<div class="sidebar">
        <div class="brand"><img src="logo-mark.png" alt="Novelty" style="width:140px;height:auto"></div>
        <div class="nav-links"></div>
        <div class="user-profile"><div class="user-profile-row"><div class="user-avatar"><i class="fas fa-user"></i></div>
            <div class="user-info"><div style="font-weight:bold">${esc(me.name || me.email || 'Staff')}</div><div style="font-size:12px;opacity:.8">${esc((me.role || '').replace('_', ' '))}</div></div></div>
            <button class="sidebar-logout-btn" onclick="window.authGuard.logout()" title="Log out" aria-label="Log out"><i class="fas fa-sign-out-alt"></i></button></div>
    </div>`);
    const main = document.querySelector('main');
    main.insertAdjacentHTML('afterbegin', '<button type="button" class="btn menu-btn" aria-label="Open menu"><i class="fas fa-bars"></i></button>');
    document.addEventListener('click', e => {
        const side = document.querySelector('.sidebar');
        if (e.target.closest('.menu-btn')) side.classList.toggle('active');
        else if (!e.target.closest('.sidebar')) side.classList.remove('active');
    });
}
