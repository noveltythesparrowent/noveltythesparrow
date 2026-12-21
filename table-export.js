/*
 * Print or export the tables on a page: pick the tables, pick their columns, then print, or download a
 * PDF, an Excel workbook or a CSV file. Opened from the "Print / export" button in the top bar.
 *
 * A page can describe a table better than its screen cells (every row instead of one page, a barcode in
 * its own column) by setting table._export = { title, columns: [labels], scopes: [{ id, label }],
 * rows: async (scopeId, forSheet) => [[cell, ...]] }.
 */
(() => {
    if (window.tableExport) return;
    const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
    const CDN = {
        pdf: ['https://cdnjs.cloudflare.com/ajax/libs/jspdf/2.5.1/jspdf.umd.min.js', 'https://cdnjs.cloudflare.com/ajax/libs/jspdf-autotable/3.5.29/jspdf.plugin.autotable.min.js'],
        xlsx: ['https://cdnjs.cloudflare.com/ajax/libs/xlsx/0.18.5/xlsx.full.min.js']
    };
    const BIG = 5000; // rows; printing more than this takes a while
    const remember = (key, value) => { try { if (value === undefined) return JSON.parse(localStorage.getItem(key)); localStorage.setItem(key, JSON.stringify(value)); } catch { return null; } };
    const pageName = () => (document.querySelector('main h1, .main-content h1, h1')?.innerText || document.title.replace(/^.*\|\s*/, '') || 'Report').trim();
    const slug = v => String(v).toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '').slice(0, 60) || 'export';
    const stamp = () => new Date().toISOString().slice(0, 10);

    function load(src) {
        return new Promise((done, fail) => {
            if (document.querySelector(`script[src="${src}"]`)?.dataset.ready) return done();
            const s = document.createElement('script');
            s.src = src; s.crossOrigin = 'anonymous';
            s.onload = () => { s.dataset.ready = '1'; done(); };
            s.onerror = () => fail(new Error('Could not load the export tools. Check the internet connection and try again.'));
            document.head.appendChild(s);
        });
    }
    async function need(kind) {
        if (kind === 'pdf' && window.jspdf?.jsPDF?.API?.autoTable) return;
        if (kind === 'xlsx' && window.XLSX) return;
        for (const src of CDN[kind]) if (!(kind === 'pdf' && src.includes('jspdf.umd') && window.jspdf)) await load(src);
    }

    const shown = el => !!(el.offsetWidth || el.offsetHeight || el.getClientRects().length) && !el.closest('dialog:not([open]), [hidden], .ws-topbar');

    // The heading a table sits under: the nearest h1-h3 before it, inside its card if it has one
    function titleOf(table, i) {
        if (table._export?.title) return table._export.title;
        const named = table.getAttribute('aria-label') || table.caption?.innerText;
        if (named) return named.trim();
        for (let el = table; el && !el.matches('main, body'); el = el.parentElement) {
            for (let prev = el.previousElementSibling; prev; prev = prev.previousElementSibling) {
                const h = prev.matches('h1, h2, h3') ? prev : [...prev.querySelectorAll('h1, h2, h3')].pop();
                if (h && h.innerText.trim()) return h.innerText.trim();
            }
        }
        return `Table ${i + 1}`;
    }

    // Cell text as a person reads it: typed values for inputs, line breaks as " · "
    function cellText(cell) {
        const field = cell.querySelector('input:not([type=checkbox]):not([type=radio]), select, textarea');
        if (field) return field.tagName === 'SELECT' ? field.selectedOptions[0]?.text || '' : field.value;
        return (cell.innerText || cell.textContent || '').split('\n').map(t => t.trim()).filter(Boolean).join(' · ');
    }

    // Columns worth exporting: named, and not a column of buttons or tick boxes
    function screenColumns(table) {
        const head = table.tHead?.rows[table.tHead.rows.length - 1];
        if (!head) return [];
        const body = [...table.tBodies].flatMap(b => [...b.rows]).filter(r => r.cells.length === head.cells.length);
        return [...head.cells].map((th, i) => ({ i, label: th.innerText.trim() })).filter(c => c.label && !/^actions?$/i.test(c.label)
            && !body.every(r => !cellText(r.cells[c.i]) && r.cells[c.i].querySelector('button, input[type=checkbox]')));
    }
    function screenRows(table, cols) {
        const width = table.tHead.rows[table.tHead.rows.length - 1].cells.length;
        return [...table.tBodies].flatMap(b => [...b.rows]).filter(r => r.cells.length === width && shown(r))
            .map(r => cols.map(c => cellText(r.cells[c.i])));
    }

    function tablesOnPage() {
        return [...document.querySelectorAll('main table, .main-content table, .sv table')]
            .filter((t, i, all) => all.indexOf(t) === i && !t.classList.contains('no-export') && t.tHead && shown(t))
            .map((table, i) => {
                const own = table._export;
                const cols = own ? own.columns.map((label, i) => ({ i, label })) : screenColumns(table);
                const count = own ? null : screenRows(table, cols).length;
                return { table, i, title: titleOf(table, i), cols, own, count };
            })
            .filter(t => t.cols.length && (t.own || t.count));
    }

    /* The dialog */
    let dialog;
    function build() {
        dialog = document.createElement('dialog');
        dialog.className = 'tx-dialog';
        dialog.setAttribute('aria-labelledby', 'txTitle');
        dialog.innerHTML = `<form method="dialog" class="tx-form">
            <div class="tx-head"><h2 id="txTitle">Print or export</h2><button type="button" class="tx-x" data-tx-close aria-label="Close">×</button></div>
            <fieldset class="tx-formats"><legend>Format</legend>
                ${[['print', 'Print'], ['pdf', 'PDF'], ['xlsx', 'Excel'], ['csv', 'CSV']].map(([v, l]) => `<label><input type="radio" name="txFormat" value="${v}"><span>${l}</span></label>`).join('')}
            </fieldset>
            <p class="tx-hint">Tick the tables and the columns you want.</p>
            <div class="tx-tables"></div>
            <p class="tx-status" role="status" aria-live="polite"></p>
            <div class="tx-actions"><button type="button" class="tx-btn" data-tx-close>Cancel</button><button type="submit" class="tx-btn tx-main">Print</button></div>
        </form>`;
        document.body.appendChild(dialog);
        dialog.addEventListener('click', e => {
            if (e.target === dialog || e.target.closest('[data-tx-close]')) dialog.close();
            const all = e.target.closest('[data-tx-all]');
            if (all) {
                const on = all.dataset.txAll === '1';
                all.closest('.tx-table').querySelectorAll('.tx-cols input').forEach(c => { c.checked = on; });
                sync();
            }
        });
        dialog.addEventListener('change', sync);
        dialog.querySelector('form').addEventListener('submit', e => { e.preventDefault(); run(); });
    }

    let found = [];
    const key = t => `tableExport:${location.pathname}:${t.title}`;
    function open() {
        if (!dialog) build();
        found = tablesOnPage();
        const box = dialog.querySelector('.tx-tables');
        if (!found.length) {
            box.innerHTML = '<p class="tx-empty">There is no table with rows on this part of the page. Open the tab or list you want, then try again.</p>';
        } else {
            box.innerHTML = found.map((t, n) => {
                const saved = remember(key(t));
                const on = c => !saved || !saved.off.includes(c.label);
                return `<section class="tx-table" data-n="${n}">
                    <label class="tx-pick"><input type="checkbox" class="tx-use" ${found.length === 1 || !n ? 'checked' : ''}><strong>${esc(t.title)}</strong>${t.count !== null ? `<span>${t.count.toLocaleString()} ${t.count === 1 ? 'row' : 'rows'}</span>` : ''}</label>
                    <div class="tx-body">
                        ${t.own?.scopes?.length ? `<div class="tx-scope">${t.own.scopes.map((s, i) => `<label><input type="radio" name="txScope${n}" value="${esc(s.id)}" ${(saved?.scope ? saved.scope === s.id : !i) ? 'checked' : ''}> ${esc(s.label)}</label>`).join('')}</div>` : ''}
                        <div class="tx-colhead"><span>Columns</span><button type="button" data-tx-all="1">All</button><button type="button" data-tx-all="0">None</button></div>
                        <div class="tx-cols">${t.cols.map(c => `<label><input type="checkbox" value="${c.i}" ${on(c) ? 'checked' : ''}> ${esc(c.label)}</label>`).join('')}</div>
                    </div>
                </section>`;
            }).join('');
        }
        const format = remember('tableExport:format') || 'print';
        dialog.querySelector(`input[name=txFormat][value="${format}"]`).checked = true;
        dialog.querySelector('.tx-status').textContent = '';
        sync();
        dialog.showModal();
    }

    function sync() {
        const format = dialog.querySelector('input[name=txFormat]:checked')?.value || 'print';
        dialog.querySelectorAll('.tx-table').forEach(s => s.classList.toggle('off', !s.querySelector('.tx-use').checked));
        const go = dialog.querySelector('.tx-main');
        go.textContent = { print: 'Print', pdf: 'Download PDF', xlsx: 'Download Excel', csv: 'Download CSV' }[format];
        go.disabled = !found.length;
    }

    async function chosen(forSheet) {
        const out = [];
        for (const s of dialog.querySelectorAll('.tx-table')) {
            if (!s.querySelector('.tx-use').checked) continue;
            const t = found[Number(s.dataset.n)];
            const picked = [...s.querySelectorAll('.tx-cols input:checked')].map(c => Number(c.value));
            const scope = s.querySelector('.tx-scope input:checked')?.value;
            remember(key(t), { off: t.cols.filter(c => !picked.includes(c.i)).map(c => c.label), scope });
            if (!picked.length) continue;
            const cols = t.cols.filter(c => picked.includes(c.i));
            let rows;
            if (t.own) {
                const all = await t.own.rows(scope, forSheet);
                rows = all.map(r => cols.map(c => r[c.i] ?? ''));
            } else rows = screenRows(t.table, cols);
            out.push({ title: t.title, head: cols.map(c => c.label), rows });
        }
        return out;
    }

    async function run() {
        const format = dialog.querySelector('input[name=txFormat]:checked').value;
        remember('tableExport:format', format);
        const status = dialog.querySelector('.tx-status');
        const go = dialog.querySelector('.tx-main');
        go.disabled = true;
        status.className = 'tx-status';
        status.textContent = 'Getting the rows…';
        try {
            const tables = await chosen(format === 'xlsx');
            if (!tables.length) throw new Error('Tick at least one table and one column');
            const rows = tables.reduce((n, t) => n + t.rows.length, 0);
            if ((format === 'print' || format === 'pdf') && rows > BIG && !confirm(`That is ${rows.toLocaleString()} rows, many pages. Continue?`)) return;
            status.textContent = format === 'print' ? 'Opening the print window…' : 'Making the file…';
            const name = `${slug(pageName())}${tables.length === 1 ? '-' + slug(tables[0].title) : ''}-${stamp()}`;
            if (format === 'print') await print(tables);
            else if (format === 'pdf') await pdf(tables, name);
            else if (format === 'xlsx') await sheet(tables, name);
            else csv(tables, name);
            dialog.close();
        } catch (err) {
            status.className = 'tx-status bad';
            status.textContent = err.message;
        } finally { go.disabled = false; }
    }

    const heading = () => {
        const shop = document.querySelector('.ws-suite-pill')?.title?.split(' · ').slice(1).join(' · ');
        return { report: pageName(), shop, when: new Date().toLocaleString([], { day: 'numeric', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit' }) };
    };
    const numberLike = v => typeof v === 'number' || /^[-+]?(GH₵|GHS|₵|\$)?\s?[-+]?[\d,]+(\.\d+)?%?$/.test(String(v).trim());

    function print(tables) {
        const h = heading();
        const html = `<!doctype html><html><head><meta charset="utf-8"><title>${esc(h.report)}</title><style>
            @page { margin: 14mm 12mm; }
            body { font: 11px/1.4 "Plus Jakarta Sans", Arial, sans-serif; color: #14161b; margin: 0; }
            header { border-bottom: 2px solid #182888; padding-bottom: 8px; margin-bottom: 14px; }
            header b { display: block; font-size: 17px; } header span { color: #5f6470; }
            h2 { font-size: 14px; margin: 18px 0 6px; break-after: avoid; }
            section + section { break-before: page; }
            table { width: 100%; border-collapse: collapse; }
            thead { display: table-header-group; }
            th { text-align: left; font-size: 10px; text-transform: uppercase; letter-spacing: .03em; color: #5f6470; border-bottom: 1px solid #14161b; padding: 5px 6px; }
            td { padding: 5px 6px; border-bottom: 1px solid #e2e4e9; vertical-align: top; }
            tr { break-inside: avoid; }
            .n { text-align: right; font-variant-numeric: tabular-nums; white-space: nowrap; }
            p { color: #5f6470; margin: 6px 0 0; }
        </style></head><body><header><b>Novelty The Sparrow Ent. · ${esc(h.report)}</b><span>${h.shop ? esc(h.shop) + ' · ' : ''}Printed ${esc(h.when)}</span></header>
        ${tables.map(t => {
            const num = t.head.map((_, i) => t.rows.length && t.rows.every(r => r[i] === '' || numberLike(r[i])));
            return `<section><h2>${esc(t.title)}</h2><table><thead><tr>${t.head.map((c, i) => `<th class="${num[i] ? 'n' : ''}">${esc(c)}</th>`).join('')}</tr></thead>
            <tbody>${t.rows.map(r => `<tr>${r.map((v, i) => `<td class="${num[i] ? 'n' : ''}">${esc(v)}</td>`).join('')}</tr>`).join('')}</tbody></table>
            <p>${t.rows.length.toLocaleString()} ${t.rows.length === 1 ? 'row' : 'rows'}</p></section>`;
        }).join('')}</body></html>`;
        return new Promise(done => {
            const frame = document.createElement('iframe');
            frame.setAttribute('aria-hidden', 'true');
            frame.style.cssText = 'position:fixed;right:0;bottom:0;width:0;height:0;border:0;visibility:hidden';
            document.body.appendChild(frame);
            frame.onload = () => {
                const w = frame.contentWindow;
                const finish = () => { setTimeout(() => frame.remove(), 1000); done(); };
                w.addEventListener('afterprint', finish, { once: true });
                setTimeout(() => { w.focus(); w.print(); }, 100);
                setTimeout(finish, 60000);
            };
            frame.srcdoc = html;
        });
    }

    async function pdf(tables, name) {
        await need('pdf');
        const h = heading();
        const wide = Math.max(...tables.map(t => t.head.length)) > 6;
        const doc = new window.jspdf.jsPDF({ orientation: wide ? 'landscape' : 'portrait', unit: 'pt', format: 'a4' });
        const W = doc.internal.pageSize.getWidth();
        tables.forEach((t, n) => {
            if (n) doc.addPage();
            doc.setFontSize(15); doc.setTextColor(20, 22, 27);
            doc.text(`${h.report}: ${t.title}`.replace(/[^\x20-\x7E\u00A0-\u00FF]/g, ''), 40, 44);
            doc.setFontSize(9); doc.setTextColor(95, 100, 112);
            doc.text(`Novelty The Sparrow Ent.${h.shop ? ' · ' + h.shop : ''} · ${h.when} · ${t.rows.length.toLocaleString()} rows`.replace(/·/g, '-'), 40, 60);
            const num = t.head.map((_, i) => t.rows.length && t.rows.every(r => r[i] === '' || numberLike(r[i])));
            doc.autoTable({
                head: [t.head], body: t.rows.map(r => r.map(v => String(v).replace(/GH₵|₵/g, 'GHS '))), startY: 72, margin: { left: 40, right: 40 },
                styles: { fontSize: t.head.length > 9 ? 7 : 8.5, cellPadding: 4, overflow: 'linebreak' },
                headStyles: { fillColor: [24, 40, 136], textColor: 255 },
                alternateRowStyles: { fillColor: [247, 247, 249] },
                columnStyles: Object.fromEntries(num.map((isNum, i) => [i, isNum ? { halign: 'right' } : {}]))
            });
        });
        const pages = doc.internal.getNumberOfPages();
        for (let p = 1; p <= pages; p++) {
            doc.setPage(p); doc.setFontSize(8); doc.setTextColor(140);
            doc.text(`Page ${p} of ${pages}`, W - 40, doc.internal.pageSize.getHeight() - 20, { align: 'right' });
        }
        doc.save(`${name}.pdf`);
    }

    async function sheet(tables, name) {
        await need('xlsx');
        const wb = window.XLSX.utils.book_new();
        const used = new Set();
        for (const t of tables) {
            const rows = t.rows.map(r => r.map(v => typeof v === 'number' ? v
                : /^[-+]?[\d,]*\.?\d+$/.test(String(v).trim()) && !/^0\d/.test(String(v).trim()) && String(v).replace(/\D/g, '').length < 12 ? Number(String(v).replace(/,/g, '')) : v));
            const ws = window.XLSX.utils.aoa_to_sheet([t.head, ...rows]);
            ws['!cols'] = t.head.map((c, i) => ({ wch: Math.min(Math.max(String(c).length, ...t.rows.slice(0, 200).map(r => String(r[i] ?? '').length)) + 2, 50) }));
            let sheetName = t.title.replace(/[\[\]:*?/\\]/g, ' ').slice(0, 31).trim() || 'Sheet';
            for (let k = 2; used.has(sheetName.toLowerCase()); k++) sheetName = `${sheetName.slice(0, 27)} (${k})`;
            used.add(sheetName.toLowerCase());
            window.XLSX.utils.book_append_sheet(wb, ws, sheetName);
        }
        window.XLSX.writeFile(wb, `${name}.xlsx`);
    }

    function csv(tables, name) {
        // A leading =, +, - or @ would run as a formula in a spreadsheet
        const cell = v => typeof v === 'number' ? String(v) : `"${String(v ?? '').replace(/^([=+@]|-(?![\d.]))/, "'$1").replace(/"/g, '""')}"`;
        const lines = tables.flatMap((t, n) => [...(tables.length > 1 ? [(n ? [''] : []), [t.title]].filter(l => l.length) : []), t.head, ...t.rows]);
        const a = document.createElement('a');
        a.href = URL.createObjectURL(new Blob(['\ufeff' + lines.map(l => l.map(cell).join(',')).join('\r\n')], { type: 'text/csv;charset=utf-8' }));
        a.download = `${name}.csv`;
        document.body.appendChild(a); a.click(); a.remove();
        setTimeout(() => URL.revokeObjectURL(a.href), 5000);
    }

    // Styles live here so every page gets the same dialog
    const css = document.createElement('style');
    css.textContent = `
        .tx-dialog { border: 0; border-radius: 16px; padding: 0; width: min(560px, calc(100vw - 32px)); max-height: calc(100vh - 48px); color: #14161b; box-shadow: 0 20px 60px rgba(20,22,27,.25); }
        .tx-dialog::backdrop { background: rgba(20,22,27,.5); }
        .tx-form { display: flex; flex-direction: column; max-height: calc(100vh - 48px); }
        .tx-head { display: flex; align-items: center; justify-content: space-between; padding: 18px 20px 6px; }
        .tx-head h2 { margin: 0; font-size: 19px; font-weight: 800; letter-spacing: -.02em; }
        .tx-x { border: 0; background: none; font-size: 26px; line-height: 1; width: 40px; height: 40px; border-radius: 10px; cursor: pointer; color: #5f6470; }
        .tx-x:hover { background: #f2f3f5; }
        .tx-formats { border: 0; margin: 0; padding: 8px 20px 0; display: grid; grid-template-columns: repeat(4, 1fr); gap: 6px; }
        .tx-formats legend { font-size: 13px; font-weight: 700; padding: 0; margin-bottom: 6px; }
        .tx-formats label { position: relative; }
        .tx-formats input { position: absolute; opacity: 0; inset: 0; margin: 0; cursor: pointer; }
        .tx-formats span { display: flex; align-items: center; justify-content: center; min-height: 42px; border: 1px solid #c9ccd4; border-radius: 10px; font-weight: 700; font-size: 14px; }
        .tx-formats input:checked + span { background: #182888; border-color: #182888; color: #fff; }
        .tx-formats input:focus-visible + span { outline: 3px solid #18288866; outline-offset: 2px; }
        .tx-hint { margin: 12px 20px 6px; color: #5f6470; font-size: 13px; }
        .tx-tables { overflow-y: auto; padding: 0 20px; flex: 1; min-height: 0; }
        .tx-table { border: 1px solid #e2e4e9; border-radius: 12px; padding: 10px 12px; margin-bottom: 10px; }
        .tx-table.off .tx-body { display: none; }
        .tx-pick { display: flex; align-items: center; gap: 10px; cursor: pointer; min-height: 32px; }
        .tx-pick span { margin-left: auto; color: #5f6470; font-size: 12px; white-space: nowrap; }
        .tx-dialog input[type=checkbox], .tx-dialog input[type=radio] { width: 18px; height: 18px; accent-color: #182888; flex: none; margin: 0; }
        .tx-scope { display: flex; flex-direction: column; gap: 6px; margin: 10px 0 4px; font-size: 13px; }
        .tx-scope label, .tx-cols label { display: flex; align-items: center; gap: 8px; cursor: pointer; }
        .tx-colhead { display: flex; align-items: center; gap: 6px; margin: 10px 0 6px; font-size: 12px; font-weight: 700; color: #5f6470; text-transform: uppercase; letter-spacing: .04em; }
        .tx-colhead span { flex: 1; }
        .tx-colhead button { border: 1px solid #c9ccd4; background: #fff; border-radius: 8px; font: inherit; font-size: 12px; text-transform: none; letter-spacing: 0; padding: 4px 10px; cursor: pointer; color: #14161b; }
        .tx-cols { display: grid; grid-template-columns: repeat(auto-fill, minmax(150px, 1fr)); gap: 6px 12px; font-size: 14px; }
        .tx-cols label { min-height: 30px; }
        .tx-empty { color: #5f6470; }
        .tx-status { margin: 8px 20px 0; font-size: 13px; color: #5f6470; min-height: 18px; }
        .tx-status.bad { color: #9b1c1c; font-weight: 700; }
        .tx-actions { display: flex; justify-content: flex-end; gap: 8px; padding: 12px 20px 18px; border-top: 1px solid #eceef1; margin-top: 8px; }
        .tx-btn { font: inherit; font-weight: 700; min-height: 42px; padding: 0 16px; border-radius: 10px; border: 1px solid #c9ccd4; background: #fff; color: #14161b; cursor: pointer; }
        .tx-btn.tx-main { background: #182888; border-color: #182888; color: #fff; }
        .tx-btn:disabled { opacity: .5; cursor: default; }
        @media (max-width: 480px) { .tx-formats { grid-template-columns: repeat(2, 1fr); } .tx-cols { grid-template-columns: 1fr 1fr; } }`;
    document.head.appendChild(css);

    window.tableExport = { open, tables: tablesOnPage };
})();
