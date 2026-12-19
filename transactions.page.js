        const $ = id => document.getElementById(id);
        const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
        const headers = () => ({ 'Authorization': `Bearer ${localStorage.getItem('authToken')}` });
        const PER_PAGE = 25;
        let sales = [], page = 1;

        const itemsOf = s => (typeof s.items === 'string' ? JSON.parse(s.items) : s.items) || [];
        const partsOf = s => s.payments || [{ method: s.payment_method, amount: Number(s.total_amount) }];
        const NAMES = { cash: 'Cash', momo: 'MoMo', card: 'Card', credit: 'Credit' };

        function matching() {
            const q = $('search').value.trim().toLowerCase();
            const m = $('method').value;
            return sales.filter(s =>
                (!q || `${s.receipt_number} ${s.customer_name || ''} ${itemsOf(s).map(i => i.name).join(' ')}`.toLowerCase().includes(q)) &&
                (!m || (m === 'return' ? s.is_return : m === 'split' ? !!s.payments : partsOf(s).some(p => p.method === m))));
        }

        function drawFacts() {
            const sum = m => sales.flatMap(partsOf).filter(p => p.method === m).reduce((t, p) => t + Number(p.amount), 0);
            const total = sales.reduce((t, s) => t + Number(s.total_amount), 0);
            const facts = [['Net total', formatCurrency(total)], ['Sales', sales.filter(s => !s.is_return).length],
                ['Cash', formatCurrency(sum('cash'))], ['MoMo', formatCurrency(sum('momo'))], ['Card', formatCurrency(sum('card'))], ['Credit', formatCurrency(sum('credit'))]];
            $('facts').innerHTML = facts.map(([k, v]) => `<div><strong>${esc(v)}</strong><span>${k}</span></div>`).join('');
        }

        function draw() {
            const list = matching();
            const pages = Math.max(Math.ceil(list.length / PER_PAGE), 1);
            page = Math.min(page, pages);
            $('historyTable').innerHTML = list.slice((page - 1) * PER_PAGE, page * PER_PAGE).map(s => {
                const items = itemsOf(s);
                const tags = s.payments
                    ? partsOf(s).map(p => `<span class="tag ${esc(p.method)}">${NAMES[p.method] || esc(p.method)} ${formatCurrency(Math.abs(p.amount))}</span>`).join(' ')
                    : `<span class="tag ${esc(s.payment_method)}">${NAMES[s.payment_method] || esc(s.payment_method)}</span>`;
                return `<tr><td>${new Date(s.created_at).toLocaleString([], { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' })}</td>
                    <td>${esc(s.receipt_number)}${s.customer_name ? `<br><span style="color:#5b606c">${esc(s.customer_name)}</span>` : ''}</td>
                    <td><details><summary>${items.length} ${items.length === 1 ? 'item' : 'items'}</summary>${items.map(i => `<div>${esc(i.qty)} × ${esc(i.name)}</div>`).join('')}</details></td>
                    <td>${s.is_return ? '<span class="tag return">Return</span> ' : ''}${tags}</td>
                    <td class="num">${formatCurrency(s.total_amount)}</td>
                    <td style="text-align:right"><button type="button" data-receipt="${esc(s.receipt_number || s.id)}"><i class="fas fa-print"></i> Reprint</button></td></tr>`;
            }).join('') || `<tr><td colspan="6">${sales.length ? 'No sales match.' : 'No sales yet on this shift.'}</td></tr>`;
            $('pageInfo').textContent = `Page ${page} of ${pages}`;
            $('btnPrev').disabled = page <= 1;
            $('btnNext').disabled = page >= pages;
        }

        $('search').addEventListener('input', () => { page = 1; draw(); });
        $('method').addEventListener('change', () => { page = 1; draw(); });
        $('btnPrev').addEventListener('click', () => { page--; draw(); });
        $('btnNext').addEventListener('click', () => { page++; draw(); });
        $('historyTable').addEventListener('click', e => {
            const b = e.target.closest('[data-receipt]');
            if (b) window.location.href = `receipt?id=${encodeURIComponent(b.dataset.receipt)}`;
        });

        (async () => {
            try {
                const shift = await fetch('/api/shifts/active', { headers: headers() }).then(r => r.ok ? r.json() : null);
                if (shift && shift.active && shift.shift) $('shiftStatus').textContent = `Shift opened ${new Date(shift.shift.start_time).toLocaleString()}`;
                else document.querySelector('h1').textContent = 'My sales';
                const res = await fetch('/transactions/me', { headers: headers() });
                if (res.status === 401) return window.location.replace('/login');
                if (!res.ok) throw new Error();
                sales = await res.json();
                drawFacts();
                draw();
            } catch {
                $('historyTable').innerHTML = '<tr><td colspan="6">Could not load your sales. Check the connection and refresh.</td></tr>';
            }
        })();
