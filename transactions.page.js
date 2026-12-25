        const $ = id => document.getElementById(id);
        const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
        const headers = () => ({ 'Authorization': `Bearer ${localStorage.getItem('authToken')}` });
        const PER_PAGE = 25;
        let sales = [], page = 1, pages = 1, loadSeq = 0, searchTimer = null;

        const itemsOf = s => (typeof s.items === 'string' ? JSON.parse(s.items) : s.items) || [];
        const partsOf = s => s.payments || [{ method: s.payment_method, amount: Number(s.total_amount) }];
        const NAMES = { cash: 'Cash', momo: 'MoMo', card: 'Card', credit: 'Credit' };

        // The totals above the list: the server adds them up over the whole shift
        function drawFacts(summary) {
            const m = summary.methods || {};
            // Card and Credit appear only when the shift has used them
            const facts = [['Net total', formatCurrency(summary.net)], ['Sales', summary.sales],
                ['Cash', formatCurrency(m.cash || 0)], ['MoMo', formatCurrency(m.momo || 0)],
                ...(m.card ? [['Card', formatCurrency(m.card)]] : []), ...(m.credit ? [['Credit', formatCurrency(m.credit)]] : [])];
            $('facts').innerHTML = facts.map(([k, v]) => `<div><strong>${esc(v)}</strong><span>${k}</span></div>`).join('');
        }

        function draw() {
            $('historyTable').innerHTML = sales.map((s, idx) => {
                const items = itemsOf(s);
                const tags = s.payments
                    ? partsOf(s).map(p => `<span class="tag ${esc(p.method)}">${NAMES[p.method] || esc(p.method)} ${formatCurrency(Math.abs(p.amount))}</span>`).join(' ')
                    : `<span class="tag ${esc(s.payment_method)}">${NAMES[s.payment_method] || esc(s.payment_method)}</span>`;
                return `<tr data-sale-idx="${idx}" title="Double-click to view items"><td>${new Date(s.created_at).toLocaleString([], { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' })}</td>
                    <td>${esc(s.receipt_number)}${s.customer_name ? `<br><span style="color:#5b606c">${esc(s.customer_name)}</span>` : ''}</td>
                    <td><details><summary>${items.length} ${items.length === 1 ? 'item' : 'items'}</summary>${items.map(i => `<div>${esc(i.qty)} × ${esc(i.name)}</div>`).join('')}</details></td>
                    <td>${s.is_return ? '<span class="tag return">Return</span> ' : ''}${tags}</td>
                    <td class="num">${formatCurrency(s.total_amount)}</td>
                    <td style="text-align:right"><span class="tx-actions"><button type="button" data-view="${idx}"><i class="fas fa-list"></i> Items</button><button type="button" data-receipt="${esc(s.receipt_number || s.id)}"><i class="fas fa-print"></i> Reprint</button></span></td></tr>`;
            }).join('') || `<tr><td colspan="6">${$('search').value || $('method').value ? 'No sales match.' : 'No sales yet on this shift.'}</td></tr>`;
            $('pageInfo').textContent = `Page ${page} of ${pages}`;
            $('btnPrev').disabled = page <= 1;
            $('btnNext').disabled = page >= pages;
        }

        function openSaleDetail(idx) {
            const s = sales[idx];
            if (!s) return;
            const items = itemsOf(s);
            const modal = $('saleDetailModal');
            if (!modal) return;
            $('saleDetailTitle').textContent = `Receipt ${s.receipt_number || '#' + s.id}`;
            $('saleDetailMeta').innerHTML = `
                <span><strong>Date:</strong> ${esc(new Date(s.created_at).toLocaleString())}</span>
                ${s.customer_name ? `<span><strong>Customer:</strong> ${esc(s.customer_name)}</span>` : ''}
                <span><strong>Payment:</strong> ${s.payments ? partsOf(s).map(p => `${NAMES[p.method] || esc(p.method)} ${formatCurrency(Math.abs(p.amount))}`).join(' + ') : (NAMES[s.payment_method] || esc(s.payment_method))}</span>
            `;
            $('saleDetailItems').innerHTML = items.map(i => {
                const qty = Number(i.qty || 0);
                const price = Number(i.price || 0);
                const lineTotal = (price * qty) - Number(i.discount || 0);
                return `<tr>
                    <td>${esc(i.name)}</td>
                    <td class="num">${esc(qty)}</td>
                    <td class="num">${formatCurrency(price)}</td>
                    <td class="num">${formatCurrency(lineTotal)}</td>
                </tr>`;
            }).join('') || '<tr><td colspan="4">No item details recorded.</td></tr>';
            $('saleDetailTotal').textContent = `Total: ${formatCurrency(s.total_amount)}`;
            $('saleDetailPrintBtn').onclick = () => {
                window.location.href = `receipt?id=${encodeURIComponent(s.receipt_number || s.id)}`;
            };
            modal.classList.add('show');
        }

        function closeSaleDetail() {
            $('saleDetailModal')?.classList.remove('show');
        }

        // Loads one page of the user's sales for the current search, payment filter and page
        async function load() {
            const seq = ++loadSeq;
            try {
                const qs = new URLSearchParams({ page, limit: PER_PAGE, q: $('search').value.trim(), method: $('method').value });
                const res = await fetch('/transactions/me?' + qs.toString(), { headers: headers() });
                if (seq !== loadSeq) return; // a newer request has started
                if (res.status === 401) return window.location.replace('/login');
                if (!res.ok) throw new Error();
                const data = await res.json();
                // The page is past the end (for example after a search): show the last page instead
                if (data.rows.length === 0 && data.total > 0 && page > data.pages) { page = data.pages; return load(); }
                sales = data.rows;
                pages = data.pages;
                page = data.page;
                drawFacts(data.summary);
                draw();
            } catch {
                if (seq === loadSeq) $('historyTable').innerHTML = '<tr><td colspan="6">Could not load your sales. Check the connection and refresh.</td></tr>';
            }
        }

        $('search').addEventListener('input', () => { page = 1; clearTimeout(searchTimer); searchTimer = setTimeout(load, 250); });
        $('method').addEventListener('change', () => { page = 1; load(); });
        $('btnPrev').addEventListener('click', () => { if (page > 1) { page--; load(); } });
        $('btnNext').addEventListener('click', () => { if (page < pages) { page++; load(); } });
        $('historyTable').addEventListener('click', e => {
            const v = e.target.closest('[data-view]');
            if (v) { openSaleDetail(Number(v.dataset.view)); return; }
            const b = e.target.closest('[data-receipt]');
            if (b) window.location.href = `receipt?id=${encodeURIComponent(b.dataset.receipt)}`;
        });
        $('historyTable').addEventListener('dblclick', e => {
            if (e.target.closest('button, summary, details')) return;
            const tr = e.target.closest('tr[data-sale-idx]');
            if (tr) openSaleDetail(Number(tr.dataset.saleIdx));
        });
        $('saleDetailClose')?.addEventListener('click', closeSaleDetail);
        $('saleDetailCloseBtn')?.addEventListener('click', closeSaleDetail);
        $('saleDetailModal')?.addEventListener('click', e => {
            if (e.target === $('saleDetailModal')) closeSaleDetail();
        });
        document.addEventListener('keydown', e => {
            if (e.key === 'Escape') closeSaleDetail();
        });

        (async () => {
            try {
                const shift = await fetch('/api/shifts/active', { headers: headers() }).then(r => r.ok ? r.json() : null);
                if (shift && shift.active && shift.shift) $('shiftStatus').textContent = `Shift opened ${new Date(shift.shift.start_time).toLocaleString()}`;
                else document.querySelector('h1').textContent = 'My sales';
            } catch { /* the sales list still loads */ }
            load();
        })();
