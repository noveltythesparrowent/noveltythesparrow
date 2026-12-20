        const $ = id => document.getElementById(id);
        const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
        const me = (() => { try { return JSON.parse(atob(localStorage.getItem('authToken').split('.')[1].replace(/-/g, '+').replace(/_/g, '/'))); } catch { return {}; } })();
        const isManager = ['admin', 'ceo', 'manager', 'store_manager'].includes(me.role);
        let data = { products: [], transfers: [], shop: '' };
        let current = null;
        const lines = { receive: [], send: [] };

        function say(text, bad) {
            const box = $('msg');
            box.textContent = text;
            box.className = bad ? 'bad' : '';
            box.hidden = false;
            clearTimeout(say.timer);
            say.timer = setTimeout(() => { box.hidden = true; }, 5000);
        }

        async function api(path, method = 'GET', body) {
            // Reading is retried: the server can be slow to wake. Saving is never repeated.
            let res;
            for (let attempt = 1; ; attempt++) {
                const last = method !== 'GET' || attempt === 3;
                try {
                    res = await fetch('/api/warehouse/' + path, {
                        method,
                        headers: { 'Authorization': `Bearer ${localStorage.getItem('authToken')}`, 'Content-Type': 'application/json' },
                        body: body && JSON.stringify(body)
                    });
                    if (res.status < 500 || last) break;
                } catch (err) { if (last) throw err; }
                await new Promise(done => setTimeout(done, attempt * 1000));
            }
            const out = await res.json().catch(() => ({}));
            if (!res.ok) throw new Error(out.message || 'The request failed');
            return out;
        }

        // Saving once at a time stops a double click from moving stock twice
        let saving = false;
        async function save(path, method, body, done) {
            if (saving) return false;
            saving = true;
            try {
                await api(path, method, body);
                say(done);
                await load();
                return true;
            } catch (err) {
                say(err.message, true);
                return false;
            } finally { saving = false; }
        }

        const needsRestock = p => p.shop <= (p.reorder_level ?? 0);
        const lowHere = p => p.warehouse <= (p.reorder_level ?? 0);
        const label = p => `${p.name} [${p.barcode}]`;

        async function load() {
            data = await api('overview');
            $('shopName').textContent = data.shops.length > 1 ? 'the shops' : data.shop;
            const chosen = $('sShop').value;
            $('sShop').innerHTML = data.shops.map(n => `<option>${esc(n)}</option>`).join('');
            if (data.shops.includes(chosen)) $('sShop').value = chosen;
            if ($('fUnits')) $('fUnits').textContent = data.products.reduce((s, p) => s + (Number(p.warehouse) || 0), 0).toLocaleString();
            $('fRestock').textContent = data.products.filter(needsRestock).length.toLocaleString();
            $('fLow').textContent = data.products.filter(lowHere).length.toLocaleString();
            $('fTransit').textContent = data.transfers.filter(t => t.status === 'In Transit').length.toLocaleString();
            $('itemList').innerHTML = data.products.map(p => `<option value="${esc(label(p))}">`).join('');
            $('categoryList').innerHTML = [...new Set(data.products.map(p => p.category).filter(Boolean))].sort().map(c => `<option value="${esc(c)}">`).join('');
            drawStock(); drawDeliveries(); drawLines('receive'); drawLines('send'); showStock();
        }

        // A table that could not be filled says so and offers another try, instead of staying empty
        function failed(err, ...ids) {
            say(err.message, true);
            for (const id of ids) if (!$(id).querySelector('td:nth-child(2)')) $(id).innerHTML = `<tr><td colspan="9">Could not load this list. <button type="button" class="btn small" data-retry>Try again</button></td></tr>`;
        }
        const reload = () => load().catch(err => failed(err, 'stockRows', 'deliveryRows'));

        function drawStock() {
            const q = $('search').value.trim().toLowerCase();
            const want = $('filter').value;
            const rows = data.products.filter(p =>
                (!q || `${p.name} ${p.barcode} ${p.category || ''}`.toLowerCase().includes(q)) &&
                (want === 'all' || (want === 'restock' ? needsRestock(p) : lowHere(p))));
            $('stockRows').innerHTML = rows.map(p => {
                const tag = p.shop < 0 ? '<span class="tag bad">Shop sold below zero</span>'
                    : p.shop === 0 ? '<span class="tag bad">Shop is out</span>'
                    : needsRestock(p) ? '<span class="tag warn">Shop needs restock</span>'
                    : lowHere(p) ? '<span class="tag warn">Low in warehouse</span>' : '<span class="tag good">Enough</span>';
                const unpriced = p.needs_price ? ' <span class="tag warn">Needs a price</span>' : '';
                return `<tr><td><strong>${esc(p.name)}</strong><br><span style="color:#5f6470;font-size:13px">${esc(p.barcode)}${p.category ? ', ' + esc(p.category) : ''}</span></td>
                    <td class="num">${p.warehouse}</td><td class="num">${p.shop}</td><td class="num">${p.reorder_level ?? 0}</td><td>${tag}${unpriced}</td>
                    <td style="white-space:nowrap;text-align:right"><button class="btn small" data-count="${p.id}">Count</button> <button class="btn small" data-edit="${p.id}">Edit</button></td></tr>`;
            }).join('') || '<tr><td colspan="6">No items match.</td></tr>';
        }

        // Print / export (table-export.js): barcode and category in their own columns, and every shop's stock
        const statusText = p => p.shop < 0 ? 'Shop sold below zero' : p.shop === 0 ? 'Shop is out' : needsRestock(p) ? 'Shop needs restock' : lowHere(p) ? 'Low in warehouse' : 'Enough';
        const short = n => (String(n).replace(/^NOVELTY THE SPARROW ENTERPRISE\s*-?\s*/i, '').trim() || String(n)).replace(/\w\S*/g, w => w[0].toUpperCase() + w.slice(1).toLowerCase());
        const stockExport = {
            title: 'Warehouse stock',
            get columns() { return ['Item', 'Barcode', 'Category', 'Warehouse', ...(data.shops || []).map(n => `At ${short(n)}`), 'Reorder at', 'Status', 'Needs a price']; },
            scopes: [{ id: 'shown', label: 'Items that match the search and filter' }, { id: 'all', label: 'Every item on the list' }],
            rows: scope => {
                const q = $('search').value.trim().toLowerCase(), want = $('filter').value;
                const list = scope === 'all' ? data.products : data.products.filter(p =>
                    (!q || `${p.name} ${p.barcode} ${p.category || ''}`.toLowerCase().includes(q)) && (want === 'all' || (want === 'restock' ? needsRestock(p) : lowHere(p))));
                return list.map(p => [p.name, p.barcode, p.category || '', p.warehouse, ...(data.shops || []).map(n => p.at?.[n] ?? 0), p.reorder_level ?? 0, statusText(p), p.needs_price ? 'Yes' : '']);
            }
        };
        $('stockRows').closest('table')._export = stockExport;

        function drawDeliveries() {
            const kind = { 'In Transit': 'warn', Received: 'good', Cancelled: '' };
            $('deliveryRows').innerHTML = data.transfers.map(t => {
                const items = (typeof t.items === 'string' ? JSON.parse(t.items) : t.items || []);
                const buttons = t.status !== 'In Transit' ? '' :
                    `${isManager ? `<button class="btn small main" data-settle="receive" data-id="${t.id}">Shop received it</button> ` : ''}<button class="btn small" data-settle="cancel" data-id="${t.id}">Cancel</button>`;
                return `<tr><td>${new Date(t.transfer_date).toLocaleString()}</td>
                    <td><strong>To ${esc(t.to_location)}</strong><br>${items.map(i => `${esc(i.qty)} × ${esc(i.name || i.barcode)}`).join('<br>')}${t.notes ? `<br><span style="color:#5f6470">${esc(t.notes)}</span>` : ''}</td>
                    <td><span class="tag ${kind[t.status] || ''}">${t.status === 'In Transit' ? 'On the way' : esc(t.status)}</span></td>
                    <td style="text-align:right;white-space:nowrap">${buttons}</td></tr>`;
            }).join('') || '<tr><td colspan="4">No deliveries yet. Use Send to shop to make one.</td></tr>';
        }

        function drawLines(kind) {
            const sign = kind === 'receive' ? 1 : -1, running = {};
            $(kind + 'Rows').innerHTML = lines[kind].map((l, i) => {
                const p = data.products.find(x => x.id === l.id) || {};
                const before = running[l.id] ?? Number(p.warehouse ?? 0);
                const after = running[l.id] = before + sign * l.qty;
                const counts = `<td class="num">${before}</td><td class="num"${after < 0 ? ' style="color:#b3261e;font-weight:700"' : ''}>${after}</td>`;
                return `<tr><td>${esc(p.name)}</td><td class="num">${l.qty}</td>${kind === 'receive'
                    ? `<td>${esc(l.batch || '')}</td><td>${esc(l.expiry || '')}</td>${counts}`
                    : `${counts}<td class="num">${p.at?.[$('sShop').value] ?? 0}</td>`}<td style="text-align:right"><button type="button" class="btn small" data-remove="${kind}" data-i="${i}">Remove</button></td></tr>`;
            }).join('') || `<tr><td colspan="7">No items yet. Pick an item, enter a quantity, then Add item.</td></tr>`;
            if (kind === 'receive') {
                const units = lines.receive.reduce((sum, l) => sum + l.qty, 0);
                $('rTotal').textContent = lines.receive.length ? `${lines.receive.length} ${lines.receive.length === 1 ? 'line' : 'lines'}, ${units} units in this delivery` : '';
            }
        }

        const findItem = typed => { const t = typed.trim().toLowerCase(); return t ? data.products.find(x => label(x).toLowerCase() === t || String(x.barcode).toLowerCase() === t || x.name.toLowerCase() === t) : undefined; };

        // What is in stock for the item being picked, before anything moves
        function showStock() {
            // Typed or scanned something that is not on the list: offer to add it
            $('rMissing').hidden = !$('rItem').value.trim() || !!findItem($('rItem').value);
            for (const [input, out] of [['rItem', 'rStock'], ['sItem', 'sStock'], ['retItem', 'retStock']]) {
                const p = findItem($(input).value);
                const to = input === 'sItem' ? $('sShop').value : data.shop;
                $(out).textContent = p ? `${p.name}: ${p.warehouse} in the warehouse, ${p.at[to] ?? 0} at ${to} now.` : '';
            }
        }

        function addLine(kind, prefix) {
            const p = findItem($(prefix + 'Item').value);
            const qty = Number($(prefix + 'Qty').value);
            if (!p) return say(kind === 'receive' ? 'Pick an item from the list, or add it as a new item' : 'Pick an item from the list', true);
            if (!Number.isInteger(qty) || qty < 1) return say('Enter a whole quantity of at least 1', true);
            const line = { id: p.id, qty };
            if (kind === 'receive' && $('rCost')) line.cost = $('rCost').value;
            if (kind === 'receive') { line.batch = $('rBatch').value.trim(); line.expiry = $('rExpiry').value; }
            if (kind === 'send') {
                const free = p.warehouse - lines.send.filter(l => l.id === p.id).reduce((sum, l) => sum + l.qty, 0);
                if (qty > free) return say(`Only ${Math.max(free, 0)} of ${p.name} left in the warehouse to send`, true);
            }
            lines[kind].push(line);
            for (const f of kind === 'receive' ? ['rItem', 'rQty', 'rBatch', 'rExpiry', 'rCost'] : ['sItem', 'sQty']) if ($(f)) $(f).value = '';
            $(prefix + 'Item').focus();
            drawLines(kind);
            showStock();
        }

        function showTab(name) {
            document.querySelectorAll('.tabs button').forEach(b => b.setAttribute('aria-selected', b.dataset.tab === name));
            document.querySelectorAll('main section').forEach(s => { s.hidden = s.id !== 'tab-' + name; });
            // Each tab shows current figures
            if (name === 'history') drawHistory();
            else if (name === 'suppliers') { loadSuppliers().catch(err => failed(err, 'supplierRows')); reload(); }
            else reload();
        }

        async function drawHistory() {
            try {
                const rows = await api('history');
                $('historyRows').innerHTML = rows.map(r => `<tr><td>${new Date(r.created_at).toLocaleString()}</td><td>${esc(r.action_type)}</td><td>${esc(r.product)}</td>
                    <td class="num">${esc(r.quantity_before)}</td><td class="num">${esc(r.quantity_after)}</td><td>${esc(r.staff)}</td><td>${esc(r.notes)}</td></tr>`).join('')
                    || '<tr><td colspan="7">Nothing has moved yet.</td></tr>';
            } catch (err) { failed(err, 'historyRows'); }
        }

        for (const id of ['rItem', 'sItem', 'retItem']) $(id).addEventListener('input', showStock);
        document.querySelector('.tabs').addEventListener('click', e => { if (e.target.dataset.tab) showTab(e.target.dataset.tab); });
        $('search').addEventListener('input', drawStock);
        $('filter').addEventListener('change', drawStock);
        $('rAdd').addEventListener('click', () => addLine('receive', 'r'));
        $('sAdd').addEventListener('click', () => addLine('send', 's'));
        // A scanner presses Enter: that adds the line, it does not submit the form
        for (const [id, kind, prefix] of [['rItem', 'receive', 'r'], ['rQty', 'receive', 'r'], ['sItem', 'send', 's'], ['sQty', 'send', 's']]) {
            $(id).addEventListener('keydown', e => {
                if (e.key !== 'Enter') return;
                e.preventDefault();
                if (id.endsWith('Item') && !$(prefix + 'Qty').value) $(prefix + 'Qty').focus();
                else addLine(kind, prefix);
            });
        }
        $('sShop').addEventListener('change', () => { drawLines('send'); showStock(); });
        $('fillRestock').addEventListener('click', () => {
            $('sShop').value = data.shop; // restock levels are worked out for the main shop
            lines.send = data.products.filter(p => needsRestock(p) && p.warehouse > 0)
                .map(p => ({ id: p.id, qty: Math.min(p.warehouse, Math.max((p.reorder_level ?? 0) * 2 - p.shop, 1)) }));
            if (!lines.send.length) return say('Nothing to send: the shop has enough, or the warehouse is empty');
            drawLines('send'); showTab('send');
            say('Check the quantities, then send');
        });
        $('receiveForm').addEventListener('submit', async e => {
            e.preventDefault();
            // An item typed in but not yet added is part of the delivery
            if ($('rItem').value.trim()) { const had = lines.receive.length; addLine('receive', 'r'); if (lines.receive.length === had) return; }
            if (!lines.receive.length) return say('Add at least one item', true);
            if (await save('receive', 'POST', { invoice: $('invoice').value, supplier_id: $('rSupplier').value, items: lines.receive }, 'Goods received into the warehouse')) {
                lines.receive = []; $('invoice').value = ''; drawLines('receive');
            }
        });
        $('sendForm').addEventListener('submit', async e => {
            e.preventDefault();
            if ($('sItem').value.trim()) { const had = lines.send.length; addLine('send', 's'); if (lines.send.length === had) return; }
            if (!lines.send.length) return say('Add at least one item', true);
          
            if (await save('send', 'POST', { to: $('sShop').value, notes: $('notes').value, items: lines.send }, `Delivery sent to ${$('sShop').value}. It is confirmed there when it arrives.`)) {
                lines.send = []; $('notes').value = ''; drawLines('send'); showTab('deliveries');
            }
        });
        document.addEventListener('click', async e => {
            const b = e.target.closest('button');
            if (!b) return;
            if (b.hasAttribute('data-close')) return b.closest('dialog').close();
            if (b.hasAttribute('data-retry')) { reload(); if (!$('tab-suppliers').hidden) loadSuppliers().catch(err => failed(err, 'supplierRows')); if (!$('tab-history').hidden) drawHistory(); return; }
            if (b.dataset.remove) { lines[b.dataset.remove].splice(Number(b.dataset.i), 1); return drawLines(b.dataset.remove); }
            if (b.dataset.settle) {
                const receiving = b.dataset.settle === 'receive';
                if (!confirm(receiving ? 'Has the shop received every item in this delivery?' : 'Cancel this delivery and return the items to the warehouse?')) return;
                return save(`deliveries/${b.dataset.id}/${b.dataset.settle}`, 'POST', {}, receiving ? 'Stock added to the shop' : 'Delivery cancelled');
            }
            const p = data.products.find(x => x.id === Number(b.dataset.count || b.dataset.edit));
            if (!p) return;
            current = p;
            if (b.dataset.count) {
                $('countName').textContent = p.name; $('countNow').textContent = p.warehouse; $('counted').value = ''; $('reason').value = '';
                $('countDialog').showModal();
            } else {
                $('eName').value = p.name; $('eCategory').value = p.category || ''; $('eUnit').value = p.selling_unit || '';
                $('ePack').value = p.packaging_unit || ''; $('ePer').value = p.conversion_rate || 1; $('eReorder').value = p.reorder_level ?? 0;
                $('editDialog').showModal();
            }
        });
        $('countForm').addEventListener('submit', async e => {
            e.preventDefault();
            if (await save('count', 'POST', { id: current.id, counted: $('counted').value, reason: $('reason').value }, 'Count saved')) $('countDialog').close();
        });
        $('editForm').addEventListener('submit', async e => {
            e.preventDefault();
            const body = { name: $('eName').value, category: $('eCategory').value, selling_unit: $('eUnit').value,
                packaging_unit: $('ePack').value, conversion_rate: $('ePer').value, reorder_level: $('eReorder').value };
            if (await save('items/' + current.id, 'PUT', body, 'Item details saved')) $('editDialog').close();
        });

        /* New items */
        let newFromReceive = false;
        function newItemForm(typed = '', fromReceive = false) {
            newFromReceive = fromReceive;
            $('newForm').reset();
            // A scanned code goes in the barcode box, anything else is the name
            if (/^\S+$/.test(typed) && /\d{4,}/.test(typed)) $('nBarcode').value = typed; else $('nName').value = typed;
            $('nPriceNote').hidden = isManager;
            // Warehouse staff record what arrived; the manager sets the details and price
            for (const id of ['nCategory', 'nUnit', 'nPack', 'nPer', 'nReorder', 'nPrice', 'nCost']) {
                $(id).closest('.field').hidden = !isManager;
                $(id).required = isManager && (id === 'nPer' || id === 'nReorder');
            }
            $('newDialog').querySelector('.sub').textContent = isManager
                ? 'For goods that are not on the warehouse list yet. Every shop can then stock it.'
                : 'Record the item and how many arrived. A manager sets its price and details.';
            // Stock arriving now is entered on the receive form instead
            $('newForm').querySelectorAll('h3, h3 + .grid2').forEach(el => { el.hidden = fromReceive; });
            $('newDialog').showModal();
            $('nName').focus();
        }
        $('newItem').addEventListener('click', () => newItemForm($('search').value.trim()));
        $('rNew').addEventListener('click', () => newItemForm($('rItem').value.trim(), true));
        // A scanner's Enter in the barcode box moves on instead of saving half an item
        $('nBarcode').addEventListener('keydown', e => { if (e.key === 'Enter') { e.preventDefault(); $('nCategory').focus(); } });
        $('newForm').addEventListener('submit', async e => {
            e.preventDefault();
            if (saving) return;
            const body = { name: $('nName').value, barcode: $('nBarcode').value, category: $('nCategory').value, selling_unit: $('nUnit').value,
                packaging_unit: $('nPack').value, conversion_rate: $('nPer').value, reorder_level: $('nReorder').value };
            if (isManager) { body.price = $('nPrice').value; body.cost = $('nCost').value; }
            if (!newFromReceive) Object.assign(body, { qty: $('nQty').value, supplier_id: $('nSupplier').value, batch: $('nBatch').value, expiry: $('nExpiry').value });
            saving = true;
            try {
                const out = await api('items', 'POST', body);
                $('newDialog').close();
                const got = Number(body.qty) > 0 ? `Received ${body.qty} into the warehouse. ` : '';
                say(`${got}${body.name.trim()} is on the list (barcode ${out.barcode}).${out.needs_price ? ' A manager needs to set its price before it is sold.' : ''}`);
                await load();
                const made = data.products.find(p => p.id === out.id);
                if (newFromReceive && made) { $('rItem').value = label(made); showStock(); $('rQty').focus(); }
            } catch (err) { say(err.message, true); } finally { saving = false; }
        });

        /* Suppliers */
        let supplierList = [], openSupplier = null;
        const cash = v => window.formatCurrency ? window.formatCurrency(Number(v) || 0) : Number(v || 0).toFixed(2);
        const day = v => v ? new Date(v).toLocaleDateString() : '';
        const owed = s => Number(s.bought) - Number(s.returned) - Number(s.paid);
        const byTyped = id => { const t = $(id).value.trim().toLowerCase(); return data.products.find(x => label(x).toLowerCase() === t || String(x.barcode).toLowerCase() === t || x.name.toLowerCase() === t); };
        const hideMoney = () => { if (!isManager) document.querySelectorAll('[data-money]').forEach(el => el.remove()); };
        const empty = (cols, text) => `<tr><td colspan="${cols}">${text}</td></tr>`;

        async function loadSuppliers() {
            supplierList = await api('suppliers');
            document.querySelectorAll('.supplierPick').forEach(sel => {
                const kept = sel.value;
                sel.innerHTML = '<option value="">Not recorded</option>' + supplierList.map(s => `<option value="${s.id}">${esc(s.name)}</option>`).join('');
                sel.value = kept;
            });
            $('supplierRows').innerHTML = supplierList.map(s => `<tr><td><strong>${esc(s.name)}</strong></td>
                <td>${esc(s.contact_person)}<br>${esc(s.phone)}</td><td>${day(s.last_delivery)}</td>
                ${isManager ? `<td class="num">${cash(s.bought)}</td><td class="num">${cash(s.returned)}</td><td class="num">${cash(s.paid)}</td><td class="num"><strong>${cash(owed(s))}</strong></td>` : ''}
                <td style="text-align:right;white-space:nowrap"><button class="btn small" data-record="${s.id}">Records</button> <button class="btn small" data-supplier="${s.id}">Edit</button></td></tr>`).join('')
                || empty(isManager ? 8 : 4, 'No suppliers yet. Add one, then choose it when receiving goods.');
        }

        async function drawRecord(id) {
            openSupplier = supplierList.find(s => s.id === id);
            if (!openSupplier) return;
            const r = await api('suppliers/' + id);
            const money = v => isManager ? `<td class="num">${v === null ? '' : cash(v)}</td>` : '';
            $('record').hidden = false;
            $('recordName').textContent = openSupplier.name;
            $('recordDeliveries').innerHTML = r.deliveries.map(d => `<tr><td>${day(d.at)}</td><td>${esc(d.product)}</td><td class="num">${d.qty}</td><td>${esc(d.invoice_number)}</td>${money(d.unit_cost)}</tr>`).join('') || empty(5, 'Nothing received from this supplier yet.');
            $('recordEntries').innerHTML = r.entries.map(e => `<tr><td>${day(e.at)}</td><td>${e.kind === 'return' ? 'Returned goods' : 'Payment'}</td>
                <td>${(e.items || []).map(i => `${esc(i.qty)} × ${esc(i.name)}`).join(', ')} ${esc(e.note)}</td>${money(e.amount)}</tr>`).join('') || empty(4, 'No returns or payments.');
            $('recordOrders').innerHTML = r.orders.map(o => `<tr><td>${day(o.at)}</td><td>#${o.id}</td><td>${esc(o.status)}</td>${money(o.total_amount)}</tr>`).join('') || empty(4, 'No purchase orders.');
        }

        async function afterSupplierChange(dialog) {
            $(dialog).close();
            await loadSuppliers();
            if (openSupplier) await drawRecord(openSupplier.id);
        }

        let editingSupplier = null;
        function supplierForm(s) {
            editingSupplier = s;
            for (const [id, key] of [['pName', 'name'], ['pContact', 'contact_person'], ['pPhone', 'phone'], ['pEmail', 'email'], ['pAddress', 'address']]) $(id).value = s ? s[key] || '' : '';
            $('supplierDialog').showModal();
        }
        $('newSupplier').addEventListener('click', () => supplierForm(null));
        $('startReturn').addEventListener('click', () => { $('returnForm').reset(); $('retStock').textContent = ''; $('returnDialog').showModal(); });
        $('startPayment')?.addEventListener('click', () => { $('payForm').reset(); $('payDialog').showModal(); });
        $('supplierRows').addEventListener('click', e => {
            const b = e.target.closest('button');
            if (!b) return;
            if (b.dataset.record) drawRecord(Number(b.dataset.record)).catch(err => say(err.message, true));
            else supplierForm(supplierList.find(s => s.id === Number(b.dataset.supplier)));
        });
        $('supplierForm').addEventListener('submit', async e => {
            e.preventDefault();
            const body = { name: $('pName').value, contact_person: $('pContact').value, phone: $('pPhone').value, email: $('pEmail').value, address: $('pAddress').value };
            if (await save(editingSupplier ? 'suppliers/' + editingSupplier.id : 'suppliers', editingSupplier ? 'PUT' : 'POST', body, 'Supplier saved')) await afterSupplierChange('supplierDialog');
        });
        $('returnForm').addEventListener('submit', async e => {
            e.preventDefault();
            const p = byTyped('retItem');
            if (!p) return say('Pick an item from the list', true);
            if (await save('supplier-return', 'POST', { supplier_id: openSupplier.id, reason: $('retReason').value, items: [{ id: p.id, qty: Number($('retQty').value) }] }, 'Goods returned to the supplier')) await afterSupplierChange('returnDialog');
        });
        $('payForm')?.addEventListener('submit', async e => {
            e.preventDefault();
            if (await save(`suppliers/${openSupplier.id}/payment`, 'POST', { amount: $('payAmount').value, note: $('payNote').value }, 'Payment recorded')) await afterSupplierChange('payDialog');
        });
        hideMoney();
        loadSuppliers().catch(err => failed(err, 'supplierRows'));

        $('userName').textContent = me.name || me.email || 'Staff';
        $('userRole').textContent = me.role === 'warehouse' ? 'Warehouse staff' : me.role || '';
        drawLines('receive');
        document.querySelector('main').addEventListener('click', e => { if (!e.target.closest('.menu-btn')) document.querySelector('.sidebar').classList.remove('active'); });
        reload();
