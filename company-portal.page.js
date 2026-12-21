        let currentUser = null;
        let activeTaxes = [];
        let allCustomers = [];
        let selectedQuickCreditCustomer = null;
        let systemSettings = null;

        // Pagination and Global Data State
        let allProforma = [];
        let allTransactions = [];
        let proformaPage = 1;
        let proformaLimit = 10;
        let transactionsPage = 1;
        let transactionsLimit = 10;
        let proformaTotal = 0;
        let transactionsTotal = 0;
        const portalSeq = { proforma: 0, transactions: 0 };
        const portalSearchTimer = {};
        let activeProformaId = null; // Track if current cart is from a proforma

        // Generic Table Rendering with Pagination
        function renderTable(tabType) {
            let data = [];
            let filter = "";
            let page = 1;
            let limit = 10;
            let tbodyId = "";
            let paginationInfoId = "";
            let prevBtnId = "";
            let nextBtnId = "";
            let renderRowFn = null;

            if (tabType === 'proforma') {
                data = allProforma;
                filter = document.getElementById('proformaSearchInput').value.toLowerCase();
                page = proformaPage;
                limit = proformaLimit;
                tbodyId = 'proformaTableBody';
                paginationInfoId = 'proformaPaginationInfo';
                prevBtnId = 'proformaPrevBtn';
                nextBtnId = 'proformaNextBtn';
                renderRowFn = (inv) => `
            <tr>
                <td data-label="Proforma #">${inv.invoice_number}</td>
                <td data-label="Client">${String(inv.client_name || (inv.notes && inv.notes.includes('Quick Document for') ? inv.notes.split('for ')[1] : 'N/A')).replace(/[<>]/g, '')}</td>
                <td data-label="Issue Date">${new Date(inv.issue_date).toLocaleDateString()}</td>
                <td data-label="Expiry Date">${new Date(inv.expiry_date).toLocaleDateString()}</td>
                <td data-label="Amount">${formatCurrency(inv.total_amount)}</td>
                <td data-label="Status"><span class="status-badge status-${(inv.status || 'sent').toLowerCase()}">${inv.status || 'Sent'}</span></td>
                <td data-label="Actions">
                    <div style="display: flex; gap: 6px; flex-wrap: wrap;">
                        <button class="btn-sm" onclick="viewProforma(${inv.id})" style="background: var(--primary-color); color: white; padding: 6px 10px;" title="View Proforma">
                            <i class="fas fa-eye"></i>
                        </button>
                        <button class="btn-sm" onclick="sendProforma(${inv.id})" style="background: #9a5b00; color: white; padding: 6px 10px;" title="Send to Customer">
                            <i class="fas fa-paper-plane"></i>
                        </button>
                        <button class="btn-sm" onclick="transferToQuickCart(${inv.id})" style="background: var(--success-color); color: white; padding: 6px 12px; font-weight: 600;" title="Transfer to Quick Sale Cart">
                            <i class="fas fa-cart-plus"></i> Transfer to Cart
                        </button>
                    </div>
                </td>
            </tr>
        `;
            } else if (tabType === 'transactions') {
                data = allTransactions;
                filter = document.getElementById('transactionsSearchInput').value.toLowerCase();
                page = transactionsPage;
                limit = transactionsLimit;
                tbodyId = 'transactionsTableBody';
                paginationInfoId = 'transactionsPaginationInfo';
                prevBtnId = 'transactionsPrevBtn';
                nextBtnId = 'transactionsNextBtn';
                renderRowFn = (trx) => `
            <tr>
                <td data-label="Date">${new Date(trx.created_at).toLocaleString()}</td>
                <td data-label="Description">Invoice #${trx.invoice_number || 'N/A'}</td>
                <td data-label="Type">${trx.transaction_type}</td>
                <td data-label="Amount">${formatCurrency(trx.amount)}</td>
                <td data-label="Status"><span class="status-badge status-paid">Completed</span></td>
                <td data-label="Actions">
                    <button onclick="viewTransaction(${JSON.stringify(trx).replace(/"/g, '&quot;')})" 
                        style="background: var(--primary-color, #1a73e8); color: white; border: none; padding: 6px 14px; border-radius: 6px; cursor: pointer; font-size: 12px; display: inline-flex; align-items: center; gap: 5px; transition: opacity 0.2s;"
                        onmouseover="this.style.opacity='0.85'" onmouseout="this.style.opacity='1'">
                        <i class="fas fa-eye"></i> View
                    </button>
                </td>
            </tr>
        `;
            }

            // Proforma and transactions arrive as one server page: draw it as it is
            if (tabType === 'proforma' || tabType === 'transactions') {
                const total = tabType === 'proforma' ? proformaTotal : transactionsTotal;
                const curPage = tabType === 'proforma' ? proformaPage : transactionsPage;
                const perPage = tabType === 'proforma' ? proformaLimit : transactionsLimit;
                const pages = Math.max(1, Math.ceil(total / perPage));
                const start = (curPage - 1) * perPage;
                const end = Math.min(start + data.length, total);
                const tbodyEl = document.getElementById(tbodyId);
                if (!tbodyEl) return;
                if (total === 0) {
                    const columns = tabType === 'transactions' ? 6 : 7;
                    tbodyEl.innerHTML = `<tr><td colspan="${columns}" style="text-align: center; padding: 2rem; color: #6c757d;">No results found</td></tr>`;
                } else {
                    tbodyEl.innerHTML = data.map(renderRowFn).join('');
                }
                document.getElementById(paginationInfoId).textContent = `Showing ${total === 0 ? 0 : start + 1}-${end} of ${total}`;
                document.getElementById(prevBtnId).disabled = curPage <= 1;
                document.getElementById(nextBtnId).disabled = curPage >= pages;
                return;
            }

            // Apply Filter
            const filteredData = data.filter(item => {
                if (tabType === 'sales') {
                    const num = (item.invoice_number || "").toLowerCase();
                    const client = (item.client_name || "").toLowerCase();
                    return num.includes(filter) || client.includes(filter);
                } else if (tabType === 'proforma') {
                    const num = (item.invoice_number || "").toLowerCase();
                    const client = (item.client_name || "").toLowerCase();
                    return num.includes(filter) || client.includes(filter);
                } else if (tabType === 'transactions') {
                    const desc = (item.invoice_number || "").toLowerCase();
                    const type = (item.transaction_type || "").toLowerCase();
                    return desc.includes(filter) || type.includes(filter);
                }
                return true;
            });

            const shown = window.portalView ? window.portalView(tabType, filteredData) : filteredData;
            const total = shown.length;
            const totalPages = Math.ceil(total / limit) || 1;
            const start = (page - 1) * limit;
            const end = Math.min(start + limit, total);
            const paginatedData = shown.slice(start, end);

            const tbody = document.getElementById(tbodyId);
            if (!tbody) return; // Guard

            if (total === 0) {
                const columns = tabType === 'transactions' ? 6 : (tabType === 'proforma' ? 7 : 6);
                tbody.innerHTML = `<tr><td colspan="${columns}" style="text-align: center; padding: 2rem; color: #6c757d;">No results found</td></tr>`;
            } else {
                tbody.innerHTML = paginatedData.map(renderRowFn).join('');
            }

            // Update Pagination Info
            document.getElementById(paginationInfoId).textContent = `Showing ${total === 0 ? 0 : start + 1}-${end} of ${total}`;

            // Update Buttons
            document.getElementById(prevBtnId).disabled = page <= 1;
            document.getElementById(nextBtnId).disabled = page >= totalPages;
        }

        function changePage(tabType, diff) {
            if (tabType === 'proforma' || tabType === 'transactions') {
                const current = tabType === 'proforma' ? proformaPage : transactionsPage;
                loadPortalTab(tabType, Math.max(1, current + diff));
                return;
            }
            if (tabType === 'sales') salesPage += diff;
            renderTable(tabType);
        }

        function changeLimit(tabType, newLimit) {
            if (tabType === 'proforma' || tabType === 'transactions') {
                if (tabType === 'proforma') proformaLimit = parseInt(newLimit, 10); else transactionsLimit = parseInt(newLimit, 10);
                loadPortalTab(tabType, 1);
                return;
            }
            if (tabType === 'sales') { salesLimit = parseInt(newLimit); salesPage = 1; }
            renderTable(tabType);
        }

        // Authentication & User Profile Populator
        function checkAuth() {
            const token = localStorage.getItem('companyToken') || localStorage.getItem('authToken');
            if (!token) return;
            try {
                const user = JSON.parse(localStorage.getItem('companyUser') || localStorage.getItem('currentUser') || '{}');
                if (user.company_name || user.name) {
                    const userNameEl = document.getElementById('userName');
                    if (userNameEl) userNameEl.textContent = user.company_name || user.name;
                }
            } catch (e) { }
        }

        // Mobile Sidebar Toggle
        function toggleSidebar() {
            document.querySelector('.sidebar').classList.toggle('active');
            document.querySelector('.sidebar-overlay').classList.toggle('active');
        }

        // Tab Navigation
        document.querySelectorAll('.nav-item').forEach(item => {
            item.addEventListener('click', (e) => {
                e.preventDefault();
                const tabId = item.dataset.tab;

                // Update active states
                document.querySelectorAll('.nav-item').forEach(i => i.classList.remove('active'));
                item.classList.add('active');

                // Show corresponding tab
                document.querySelectorAll('.tab-content').forEach(content => content.classList.remove('active'));
                document.getElementById(tabId).classList.add('active');

                // Close sidebar on mobile when a tab is selected
                if (window.innerWidth <= 992) {
                    document.querySelector('.sidebar').classList.remove('active');
                    document.querySelector('.sidebar-overlay').classList.remove('active');
                }

                // Trigger data loading for specific tabs
                if (tabId === 'tax-management') {
                    loadTaxes();
                    generateCompanyTaxReport();
                }
                if (tabId === 'dashboard') loadDashboard();
                if (tabId === 'quick-sale') loadTaxes();
                if (tabId === 'proforma') loadProformaInvoices();
                if (tabId === 'transactions') loadCompanyTransactions();
                if (tabId === 'settings') loadCompanySettings();
                if (tabId === 'company-profile') loadCompanyProfile();
            });
        });

        // Global UI Helpers
        function showToast(msg, type = 'success') {
            const toast = document.getElementById('toast');
            if (!toast) return;
            toast.textContent = msg;
            toast.className = `toast show toast-${type}`;
            setTimeout(() => toast.classList.remove('show'), 3000);
        }

        // Action Toast Helpers
        function showActionToast(message, onConfirm) {
            const toast = document.getElementById('actionToast');
            const msgEl = document.getElementById('actionToastMessage');
            const confirmBtn = document.getElementById('actionToastConfirmBtn');

            msgEl.innerHTML = message;
            confirmBtn.onclick = () => {
                onConfirm();
                hideActionToast();
            };

            toast.classList.add('show');
        }

        function hideActionToast() {
            const toast = document.getElementById('actionToast');
            toast.classList.remove('show');
        }

        function showConfirm(title, message, onConfirm, isDanger = true) {
            document.getElementById('confirmTitle').textContent = title;
            document.getElementById('confirmMessage').textContent = message;
            const btn = document.getElementById('confirmBtn');
            btn.className = isDanger ? 'btn btn-danger' : 'btn btn-primary';
            btn.onclick = () => {
                onConfirm();
                closeConfirmModal();
            };
            document.getElementById('confirmModal').classList.add('active');
        }

        function closeConfirmModal() {
            document.getElementById('confirmModal').classList.remove('active');
        }

        // Dashboard Functions
        async function loadDashboard() {
            const token = localStorage.getItem('companyToken');
            try {
                const response = await fetch('/api/company/dashboard', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });

                if (response.ok) {
                    const data = await response.json();
                    // Update Analytic KPIs (V3)
                    document.getElementById('totalRevenue').textContent = `${formatCurrency(data.totalRevenue || 0).toLocaleString(undefined, { minimumFractionDigits: 2 })}`;
                    document.getElementById('totalCreditOwed').textContent = `${formatCurrency(data.totalCreditOwed || 0).toLocaleString(undefined, { minimumFractionDigits: 2 })}`;
                    document.getElementById('activeDebtors').textContent = data.activeDebtors || 0;
                    document.getElementById('totalProforma').textContent = data.totalProforma || 0;
                    document.getElementById('pendingPayments').textContent = data.pendingPayments || 0;

                    // Usage Progress Serialization
                    const usageRate = data.creditUsageRate || 0;
                    const usageBar = document.getElementById('creditUsageBar');
                    const usageLabel = document.getElementById('creditUsageLabel');
                    if (usageBar) usageBar.style.width = `${usageRate}%`;
                    if (usageLabel) usageLabel.textContent = `${usageRate}%`;

                    // Populate Analytic Table (V3)
                    const analyticBody = document.getElementById('analyticActivityBody');
                    if (analyticBody) {
                        if (data.recentActivity && data.recentActivity.length > 0) {
                            const badgeTone = st => {
                                const s = String(st || 'Completed').toLowerCase();
                                if (s === 'paid' || s === 'completed') return 'status-paid';
                                if (s.includes('partial') || s === 'sent') return 'status-partial';
                                return 'status-pending';
                            };
                            analyticBody.innerHTML = data.recentActivity.map(act => `
                        <tr>
                            <td data-label="Timestamp" style="color: #566176;">
                                ${new Date(act.date).toLocaleDateString()}
                                <span style="font-size:12px; opacity:0.6; display:block;">${new Date(act.date).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}</span>
                            </td>
                            <td data-label="Reference" style="font-family: 'Jakarta', monospace; font-size:12px; font-weight:600;">#${act.invoice_number}</td>
                            <td data-label="Type"><span style="font-weight:700; color:var(--primary-color);">${act.type}</span></td>
                            <td data-label="Amount" style="font-weight:800; text-align:right; font-variant-numeric:tabular-nums;">${formatCurrency(act.amount || 0)}</td>
                            <td data-label="Status"><span class="status-badge ${badgeTone(act.status)}" style="font-size:12px; padding:2px 9px;">${act.status || 'Completed'}</span></td>
                        </tr>
                    `).join('');
                        } else {
                            analyticBody.innerHTML = `
                        <tr>
                            <td colspan="5" style="text-align: center; padding: 60px; color: #5f6470;">
                                <i class="fas fa-history" style="font-size: 32px; opacity: 0.2; margin-bottom: 15px; display: block;"></i>
                                <h4 style="font-size: 14px; color: #566176;">No recent operational data available</h4>
                            </td>
                        </tr>
                    `;
                        }
                    }
                }
            } catch (error) {
                console.error('Dashboard load error:', error);
            }
        }

        // Quick Credit Functions
        async function openQuickCreditModal() {
            if (quickCart.length === 0) {
                showToast("Cart is empty", "error");
                return;
            }

            document.getElementById('quickCreditModal').classList.add('active');
            document.getElementById('quickCreditSearch').focus();

            // Update the sale total in the modal
            const totalRaw = parseCurrency(document.getElementById('quickTotal').textContent);
            const total = parseFloat(totalRaw) || 0;
            document.getElementById('qcSaleTotal').textContent = `${formatCurrency(total)}`;

            // Reset modal state
            selectedQuickCreditCustomer = null;
            document.getElementById('quickCreditStatus').style.display = 'none';
            document.getElementById('qcLimitAlert').style.display = 'none';
            const confirmBtn = document.getElementById('btnConfirmQuickCredit');
            confirmBtn.disabled = true;
            confirmBtn.textContent = "Select Client to Confirm";
            confirmBtn.style.background = "#94a3b8";

            document.getElementById('quickCreditResults').style.display = 'none';
            document.getElementById('quickCreditSearch').value = '';

            // Customers are searched on the server as you type (no full list is loaded)
        }

        function closeQuickCreditModal() {
            document.getElementById('quickCreditModal').classList.remove('active');
        }

        let quickCreditTimer = null, quickCreditSeq = 0;
        const qcEsc = v => String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
        function searchQuickCreditCustomers() {
            clearTimeout(quickCreditTimer);
            quickCreditTimer = setTimeout(runQuickCreditSearch, 200);
        }

        async function runQuickCreditSearch() {
            const query = document.getElementById('quickCreditSearch').value.trim();
            const results = document.getElementById('quickCreditResults');
            if (query.length < 1) {
                results.style.display = 'none';
                return;
            }
            const seq = ++quickCreditSeq;
            let matches = [];
            try {
                const token = localStorage.getItem('companyToken');
                const res = await fetch(`/api/company/customers?limit=20&page=1&search=${encodeURIComponent(query)}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (!res.ok) throw new Error('Search failed');
                matches = (await res.json()).rows || [];
            } catch (e) {
                console.error('Error searching customers:', e);
            }
            if (seq !== quickCreditSeq) return; // a newer search has started
            allCustomers = matches;

            if (matches.length > 0) {
                results.innerHTML = matches.map(c => `
            <div class="customer-search-item" onclick="selectQuickCreditCustomer(${c.id})">
                <strong>${qcEsc(c.name)}</strong>
                <span>${qcEsc(c.phone || 'No phone')} | Limit: ${formatCurrency(c.credit_limit)}</span>
            </div>
        `).join('');
                results.style.display = 'block';
            } else {
                results.innerHTML = '<div style="padding: 10px; color: #566176; font-size: 13px;">No clients found</div>';
                results.style.display = 'block';
            }
        }

        function selectQuickCreditCustomer(id) {
            selectedQuickCreditCustomer = allCustomers.find(c => c.id === id);
            if (!selectedQuickCreditCustomer) return;

            document.getElementById('quickCreditResults').style.display = 'none';
            document.getElementById('quickCreditSearch').value = selectedQuickCreditCustomer.name;

            // Show stats
            document.getElementById('qcCustomerName').textContent = selectedQuickCreditCustomer.name;
            const limit = parseFloat(selectedQuickCreditCustomer.credit_limit || 0);
            const debt = parseFloat(selectedQuickCreditCustomer.current_balance || 0);
            const saleTotalRaw = parseCurrency(document.getElementById('quickTotal').textContent);
            const saleTotal = parseFloat(saleTotalRaw) || 0;
            const remaining = limit - debt - saleTotal;

            document.getElementById('qcLimit').textContent = `${formatCurrency(limit)}`;
            document.getElementById('qcDebt').textContent = `${formatCurrency(debt)}`;
            document.getElementById('qcRemaining').textContent = `${formatCurrency(remaining)}`;

            document.getElementById('quickCreditStatus').style.display = 'block';

            // Strict Enforcement
            const alert = document.getElementById('qcLimitAlert');
            const btn = document.getElementById('btnConfirmQuickCredit');

            if (remaining < 0) {
                alert.style.display = 'flex';
                btn.disabled = true;
                btn.style.background = '#94a3b8'; // gray
                btn.textContent = "Limit Exceeded";
            } else {
                alert.style.display = 'none';
                btn.disabled = false;
                btn.style.background = 'linear-gradient(135deg, #182888, #384898)'; // brand gradient
                btn.textContent = "Confirm & Bill to Credit";
            }
        }

        async function processQuickCreditSale() {
            if (!selectedQuickCreditCustomer) return;

            const totalText = document.getElementById('quickTotal').textContent;
            const message = `Bill <strong style="color:white; border-bottom: 2px solid rgba(255,255,255,0.4);">${totalText}</strong> to <strong>${selectedQuickCreditCustomer.name}</strong>'s credit account?`;

            showActionToast(message, async () => {
                await processQuickPayment('credit', false, selectedQuickCreditCustomer.id);
                closeQuickCreditModal();
            });
        }


        // Proforma and transaction tabs: one server page at a time, with the search, filters and sort the user picked
        async function loadPortalTab(name, page) {
            const isProforma = name === 'proforma';
            if (page) { if (isProforma) proformaPage = page; else transactionsPage = page; }
            const limit = isProforma ? proformaLimit : transactionsLimit;
            const current = isProforma ? proformaPage : transactionsPage;
            const s = (window.portalState && window.portalState[name]) || {};
            const search = document.getElementById(isProforma ? 'proformaSearchInput' : 'transactionsSearchInput')?.value.trim() || '';
            const params = new URLSearchParams({ limit: String(limit), page: String(current), search });
            if (s.choice) params.set(isProforma ? 'status' : 'type', s.choice);
            if (s.from) params.set('from', s.from);
            if (s.to) params.set('to', s.to);
            if (s.key) { params.set('key', s.key); params.set('dir', s.direction > 0 ? 'asc' : 'desc'); }
            const seq = ++portalSeq[name];
            try {
                const token = localStorage.getItem('companyToken');
                const response = await fetch(`/api/company/${isProforma ? 'proforma-invoices' : 'transactions'}?${params}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (!response.ok) throw new Error(`HTTP ${response.status}`);
                const data = await response.json();
                if (seq !== portalSeq[name]) return; // a newer request has started
                if (isProforma) { allProforma = data.rows; proformaTotal = data.total; proformaPage = data.page; }
                else { allTransactions = data.rows; transactionsTotal = data.total; transactionsPage = data.page; }
                if (window.portalPaint) window.portalPaint(name, data.summary, data.choices);
                renderTable(name);
            } catch (error) {
                console.error(`${name} load error:`, error);
            }
        }
        window.loadPortalTab = loadPortalTab;

        function loadProformaInvoices() { return loadPortalTab('proforma'); }
        function loadCompanyTransactions() { return loadPortalTab('transactions'); }

        // Proforma Modal Functions
        function openProformaModal() {
            document.getElementById('proformaModal').classList.add('active');
        }

        function closeProformaModal() {
            document.getElementById('proformaModal').classList.remove('active');

        }

        // Item management
        function addProformaItem() {
            const container = document.getElementById('proformaItems');
            const itemRow = document.createElement('div');
            itemRow.className = 'item-row';
            itemRow.innerHTML = `
        <div class="form-group">
            <label>Product Name</label>
            <input aria-label="Product name" type="text" name="productName" required>
        </div>
        <div class="form-group">
            <label>Quantity</label>
            <input aria-label="Quantity" type="number" name="quantity" min="0.01" step="0.01" required onchange="calculateProformaTotals()">
        </div>
        <div class="form-group">
            <label>Unit Price</label>
            <input aria-label="Unit price" type="number" name="unitPrice" min="0" step="0.01" required onchange="calculateProformaTotals()">
        </div>
        <div class="form-group">
            <label>Total</label>
            <input aria-label="Line total" type="number" name="lineTotal" readonly>
        </div>
        <button type="button" class="remove-item" onclick="removeItem(this)">&times;</button>
    `;
            container.appendChild(itemRow);
        }

        function removeItem(button) {
            button.parentElement.remove();
            calculateProformaTotals();
            calculateSalesTotals();
        }

        // Calculations
        function calculateProformaTotals() {
            const items = document.querySelectorAll('#proformaItems .item-row');
            let subtotal = 0;

            items.forEach(row => {
                const quantity = parseFloat(row.querySelector('input[name="quantity"]').value) || 0;
                const unitPrice = parseFloat(row.querySelector('input[name="unitPrice"]').value) || 0;
                const lineTotal = quantity * unitPrice;
                row.querySelector('input[name="lineTotal"]').value = lineTotal.toFixed(2);
                subtotal += lineTotal;
            });

            const markupType = document.getElementById('proformaMarkupType').value;
            const markupValue = parseFloat(document.getElementById('proformaMarkupValue').value) || 0;
            const discountType = document.getElementById('proformaDiscountType').value;
            const discountValue = parseFloat(document.getElementById('proformaDiscountValue').value) || 0;

            const markupAmount = markupType === 'percentage' ? (subtotal * markupValue / 100) : markupValue;
            const discountAmount = discountType === 'percentage' ? ((subtotal + markupAmount) * discountValue / 100) : discountValue;
            const total = subtotal + markupAmount - discountAmount;

            document.getElementById('proformaSubtotal').textContent = `${formatCurrency(subtotal)}`;
            document.getElementById('proformaMarkup').textContent = `+${formatCurrency(markupAmount)}`;
            document.getElementById('proformaDiscount').textContent = '-' + `${formatCurrency(discountAmount)}`;
            document.getElementById('proformaTotal').textContent = `${formatCurrency(total)}`;
        }

        function calculateSalesTotals() {
            const items = document.querySelectorAll('#salesItems .item-row');
            let subtotal = 0;

            items.forEach(row => {
                const quantity = parseFloat(row.querySelector('input[name="quantity"]').value) || 0;
                const unitPrice = parseFloat(row.querySelector('input[name="unitPrice"]').value) || 0;
                const lineTotal = quantity * unitPrice;
                row.querySelector('input[name="lineTotal"]').value = lineTotal.toFixed(2);
                subtotal += lineTotal;
            });

            const markupType = document.getElementById('salesMarkupType').value;
            const markupValue = parseFloat(document.getElementById('salesMarkupValue').value) || 0;
            const discountType = document.getElementById('salesDiscountType').value;
            const discountValue = parseFloat(document.getElementById('salesDiscountValue').value) || 0;

            const markupAmount = markupType === 'percentage' ? (subtotal * markupValue / 100) : markupValue;
            const discountAmount = discountType === 'percentage' ? ((subtotal + markupAmount) * discountValue / 100) : discountValue;
            const total = subtotal + markupAmount - discountAmount;

            document.getElementById('salesSubtotal').textContent = `${formatCurrency(subtotal)}`;
            document.getElementById('salesMarkup').textContent = `+${formatCurrency(markupAmount)}`;
            document.getElementById('salesDiscount').textContent = '-' + `${formatCurrency(discountAmount)}`;
            document.getElementById('salesTotal').textContent = `${formatCurrency(total)}`;
        }

        let currentPrintDocumentId = null;
        let currentPrintDocumentType = null;
        let isCreatingQuickSale = false;

        function showPaymentTermsModal(id, type) {
            currentPrintDocumentId = id;
            currentPrintDocumentType = type;
            isCreatingQuickSale = false; // Called from view/history contexts
            document.getElementById('paymentTermsModal').classList.add('active');
        }

        function initiateQuickPay() {
            if (quickCart.length === 0) {
                showToast('Please add items to the cart first.', 'warning');
                return;
            }
            const name = document.getElementById('customerName').value.trim();
            if (!name) {
                showToast('Please enter customer name.', 'warning');
                return;
            }

            currentPrintDocumentType = 'SALES';
            isCreatingQuickSale = true;
            document.getElementById('paymentTermsModal').classList.add('active');
        }

        function initiateQuickDocument(type) {
            if (quickCart.length === 0) {
                showToast('Please add items to the cart first.', 'warning');
                return;
            }
            const name = document.getElementById('customerName').value.trim();
            if (!name) {
                showToast('Please enter customer name.', 'warning');
                return;
            }

            currentPrintDocumentType = type.toUpperCase(); // 'PROFORMA' or 'INVOICE'
            isCreatingQuickSale = true;
            document.getElementById('paymentTermsModal').classList.add('active');
        }

        async function handleModalDone() {
            const terms = document.getElementById('paymentTermsSelect').value;
            if (isCreatingQuickSale) {
                if (currentPrintDocumentType === 'SALES') {
                    await processQuickPayment(terms, false);
                } else {
                    await processQuickDocument(currentPrintDocumentType.toLowerCase(), terms, false);
                }
            } else {
                closePaymentTermsModal();
            }
        }

        async function handleModalDownload() {
            const terms = document.getElementById('paymentTermsSelect').value;
            if (isCreatingQuickSale) {
                if (currentPrintDocumentType === 'SALES') {
                    await processQuickPayment(terms, true);
                } else {
                    await processQuickDocument(currentPrintDocumentType.toLowerCase(), terms, true);
                }
            } else {
                closePaymentTermsModal();
                if (!currentPrintDocumentId) return;
                const token = localStorage.getItem('companyToken');
                const endpoint = currentPrintDocumentType === 'PROFORMA' ? 'proforma-invoices' : 'sales-invoices';
                try {
                    const res = await fetch(`/api/company/${endpoint}/${currentPrintDocumentId}`, {
                        headers: { 'Authorization': `Bearer ${token}` }
                    });
                    if (res.ok) {
                        const data = await res.json();
                        printDocument(data, currentPrintDocumentType, terms);
                    }
                } catch (e) { console.error(e); }
            }
        }

        function closePaymentTermsModal() {
            document.getElementById('paymentTermsModal').classList.remove('active');
        }

        function viewProforma(id) {
            showPaymentTermsModal(id, 'PROFORMA');
        }

        function viewSales(id) {
            showPaymentTermsModal(id, 'SALES');
        }

        async function sendProforma(id) {
            const token = localStorage.getItem('companyToken');
            try {
                const res = await fetch(`/api/company/proforma-invoices/${id}/send`, {
                    method: 'POST',
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (res.ok) {
                    showToast('Proforma sent to client successfully');
                    loadProformaInvoices();
                }
            } catch (e) { console.error(e); }
        }

        async function transferToQuickCart(id) {
            const token = localStorage.getItem('companyToken');
            try {
                const res = await fetch(`/api/company/proforma-invoices/${id}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (res.ok) {
                    const data = await res.json();

                    // Look up only the items that lack a barcode or product id
                    await Promise.all(data.items
                        .filter(i => !i.barcode || i.barcode === 'N/A' || i.barcode === 'undefined' || !i.product_id)
                        .map(i => searchCompanyProducts(i.product_name, 5).catch(() => [])));

                    // Clear existing cart to prevent mixing orders
                    quickCart = [];
                    activeProformaId = id; // Track source proforma for completion status update

                    // Map proforma items back to quick sale cart structure
                    data.items.forEach(item => {
                        let bc = item.barcode;
                        let pid = item.product_id;

                        // Robust recovery: If the stored item lacks metadata, look it up in active inventory
                        if (!bc || bc === 'N/A' || bc === 'undefined' || !pid) {
                            const p = [...productCache.values()].find(prod =>
                                (item.product_id && prod.id == item.product_id) ||
                                (prod.name.trim().toLowerCase() === item.product_name.trim().toLowerCase())
                            );
                            if (p) {
                                if (!bc || bc === 'N/A' || bc === 'undefined') bc = p.barcode;
                                if (!pid) pid = p.id;
                            }
                        }

                        quickCart.push({
                            id: pid,
                            name: item.product_name,
                            price: parseFloat(item.unit_price),
                            quantity: parseFloat(item.quantity),
                            barcode: bc || 'N/A'
                        });
                    });

                    // Pre-fill customer details
                    document.getElementById('customerName').value = data.client_name || (data.notes && data.notes.includes('Quick Document for') ? data.notes.split('for ')[1] : '');

                    // Switch to Quick Sale tab
                    document.querySelector('[data-tab="quick-sale"]').click();

                    // Update Cart UI and Totals
                    updateQuickCart();
                    showToast('Items transferred to Quick Sale cart');
                }
            } catch (e) {
                console.error(e);
                showToast('Error transferring proforma', 'error');
            }
        }

        async function recordPayment(id) {
            const amount = prompt("Enter payment amount:");
            if (!amount || isNaN(amount)) return;

            const token = localStorage.getItem('companyToken');
            try {
                const res = await fetch(`/api/company/sales-invoices/${id}/payment`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${token}` },
                    body: JSON.stringify({ amount: parseFloat(amount) })
                });
                if (res.ok) {
                    showToast('Payment recorded');
                    loadCompanyTransactions();
                }
            } catch (e) { console.error(e); }
        }

        async function printDocument(data, type, terms = '...........................................') {
            const { jsPDF } = window.jspdf;
            const doc = new jsPDF();

            // Always fetch latest settings to ensure PDF reflects recent changes
            const token = localStorage.getItem('companyToken');
            try {
                const settingsRes = await fetch('/api/company/settings', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (settingsRes.ok) systemSettings = await settingsRes.json();
            } catch (e) {
                console.error("Error fetching settings for PDF:", e);
            }

            const items = data.items || [];
            const issueDateObj = new Date(data.issue_date);
            const dateStr = issueDateObj.toLocaleDateString('en-GB');

            // Default to +7 days if no expiry date was provided
            let expiryDateObj = data.expiry_date ? new Date(data.expiry_date) : new Date(issueDateObj);
            if (!data.expiry_date) {
                expiryDateObj.setDate(expiryDateObj.getDate() + 7);
            }
            const expiryStr = expiryDateObj.toLocaleDateString('en-GB');

            const customerInfo = data.client_name || (data.notes && data.notes.includes('for ') ? data.notes.split('for ')[1] : 'N/A');

            // Dynamically build the tax label from Tax Management rules
            const taxLabel = activeTaxes.map(t => `${t.name} (${t.rate}%)`).join(' & ') || 'Tax / VAT';

            // Add logo and company info
            const img = new Image();
            img.src = 'logo.png';
            await new Promise(resolve => img.onload = resolve); // Ensure image is loaded before adding to PDF

            doc.addImage(img, 'PNG', 14, 10, 42, 8.4); // Adjust size as needed
            doc.setFont('times', 'bold'); // Use standard font name
            doc.setFontSize(17);
            doc.text('NOVELTY THE SPARROW', 60, 17); // Same line as logo

            doc.setFont('times', 'normal');
            doc.setFontSize(9.5);
            doc.text([systemSettings.address, systemSettings.phone && 'Phone: ' + systemSettings.phone].filter(Boolean).join(' | '), 14, 24);

            // Invoice details (right side)
            doc.setFontSize(10);
            doc.text(`Invoice #: ${data.invoice_number}`, 196, 18, { align: 'right' });
            doc.text(`Date: ${dateStr}`, 196, 24, { align: 'right' });

            // Show expiration date if provided or if it's a proforma invoice
            if (data.expiry_date || type === 'PROFORMA') {
                doc.text(`Expires: ${expiryStr}`, 196, 30, { align: 'right' });
            }

            // Document type
            doc.setFontSize(14);
            doc.setFont('times', 'bold');
            doc.setTextColor(178, 31, 31); // Red color
            doc.text(type === 'PROFORMA' ? 'PRO FORMA INVOICE' : 'SALES RECEIPT', 105, 47.5, { align: 'center' });
            doc.setDrawColor(178, 31, 31); // Red color
            doc.setLineWidth(0.5);
            doc.line(14, 42, 196, 42); // Top line
            doc.line(14, 51, 196, 51); // Bottom line

            // Bill To
            doc.setTextColor(0, 0, 0); // Black text
            doc.setFontSize(9.5);
            doc.setFont('times', 'bold');
            doc.text('BILL TO:', 14, 58);
            doc.setFont('times', 'normal');
            doc.setFontSize(11);
            doc.text(customerInfo, 14, 63);

            // Items table using autoTable
            const tableHeaders = [['No.', 'Description', 'Qty', 'Qty in Box/Pack', 'Unit Price', 'Total (GHS)']];
            const tableRows = items.map((item, index) => [
                index + 1,
                item.product_name,
                parseFloat(item.quantity),
                item.conversion_rate || item.items_per_package || '-',
                parseFloat(item.unit_price).toFixed(2),
                parseFloat(item.line_total).toFixed(2)
            ]);

            doc.autoTable({
                startY: 70,
                head: tableHeaders,
                body: tableRows,
                theme: 'grid',
                headStyles: {
                    fillColor: [178, 31, 31], // Red
                    textColor: [255, 255, 255], // White
                    fontStyle: 'bold',
                    fontSize: 8
                },
                styles: {
                    fontSize: 9.5,
                    cellPadding: 3,
                    lineColor: [68, 68, 68], // Dark gray for borders
                    lineWidth: 0.1,
                    font: 'times'
                },
                columnStyles: {
                    0: { halign: 'center', cellWidth: 8 },
                    1: { cellWidth: 72 },
                    2: { halign: 'center', cellWidth: 12 },
                    3: { halign: 'center', cellWidth: 25 },
                    4: { halign: 'right', cellWidth: 23 },
                    5: { halign: 'right', cellWidth: 30 }
                },
                margin: { left: 14, right: 14 }
            });

            let finalY = doc.autoTable.previous.finalY;

            // Totals
            doc.setFontSize(9.5);
            doc.setFont('times', 'normal');
            doc.setTextColor(0, 0, 0); // Black text
            doc.text('Sub-Total:', 110, finalY + 10);
            doc.text(`GHS ${parseFloat(data.subtotal).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`, 196, finalY + 10, { align: 'right' });

            doc.text(`${taxLabel}:`, 110, finalY + 16);
            doc.text(`GHS ${parseFloat(data.tax_amount || 0).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`, 196, finalY + 16, { align: 'right' });

            doc.setDrawColor(68, 68, 68);
            doc.line(110, finalY + 19, 196, finalY + 19); // Line above total

            doc.setFontSize(12);
            doc.setFont('times', 'bold');
            doc.setFillColor(178, 31, 31); // Red background for total
            doc.setTextColor(255, 255, 255); // White text
            doc.rect(108, finalY + 22, 90, 12, 'F'); // Expanded rectangle for total
            doc.text('TOTAL PAYABLE:', 110, finalY + 29.5);
            doc.text(`GHS ${parseFloat(data.total_amount).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`, 196, finalY + 29.5, { align: 'right' });

            // Red outline box for Payment Details
            doc.setDrawColor(178, 31, 31); // Red color
            doc.setLineWidth(0.5);
            doc.rect(12, finalY + 34, 186, 24); // Outline box

            // Payment details
            doc.setFontSize(9);
            doc.setFont('times', 'bold');
            doc.setTextColor(0, 0, 0); // Black text
            doc.text('PAYMENT DETAILS', 15, finalY + 40);
            doc.setDrawColor(0, 0, 0); // Black for underline
            doc.setLineWidth(0.1);
            doc.line(15, finalY + 41, 45, finalY + 41); // Underline

            doc.setFont('times', 'normal');
            doc.setFontSize(8.5);

            // Use system settings or fallback to defaults
            const bankName = systemSettings.bank_name || 'ECOBANK';
            const accName = systemSettings.bank_account_name || 'NOVELTY THE SPARROW';
            const accNo = systemSettings.bank_account_number || '1441002424950';
            const bankBranch = systemSettings.bank_branch || 'ROMAN RIDGE';

            const momoNo = systemSettings.momo_number || '0248166711';
            const momoName = systemSettings.momo_name || 'NOVELTY THE SPARROW';

            doc.setFont('times', 'bold');
            doc.text('BANK ACCOUNT DETAILS', 14, finalY + 46);
            doc.setFont('times', 'normal');
            doc.text(`Bank: ${bankName}  |  Account: ${accName}`, 14, finalY + 50);
            doc.text(`Acc No: ${accNo}  |  Branch: ${bankBranch}`, 14, finalY + 54);

            doc.setFont('times', 'bold');
            doc.text('MOBILE MONEY DETAILS', 110, finalY + 46);
            doc.setFont('times', 'normal');
            doc.text(`MoMo Number: ${momoNo}`, 110, finalY + 50);
            doc.text(`MoMo Name: ${momoName}`, 110, finalY + 54);

            // Solid Red Banner for Terms and Signature (dropped down)
            doc.setFillColor(178, 31, 31); // Red background
            doc.rect(12, finalY + 70, 186, 12, 'F');

            doc.setFont('times', 'bold');
            doc.setFontSize(10); // INCREASED TEXT SIZE
            doc.setTextColor(255, 255, 255); // White text

            doc.text('Terms of Payment: ', 15, finalY + 78);
            doc.text('...........................................', 45, finalY + 78);

            if (!terms.includes('...')) {
                doc.text(terms.toUpperCase(), 48, finalY + 77.2); // Term sits cleanly on top of the white dots
            }
            doc.text('Authorized Signature: ........................................', 110, finalY + 78);


            const fileNameDate = new Date(data.issue_date).toISOString().split('T')[0];
            const safeName = customerInfo.replace(/[^a-z0-9]/gi, '_');
            doc.save(`${safeName}_${type}_${fileNameDate}.pdf`);
        }


        // Quick Sale POS Functions
        let quickCart = [];
        let products = [];
        let scannerActive = false;
        // Products seen so far (grid, suggestions, scans). Only what the page needs is downloaded.
        const productCache = new Map();
        let suggestSeq = 0;
        let suggestTimer = null;

        function rememberProducts(list) {
            list.forEach(p => productCache.set(String(p.id), p));
            return list;
        }

        // Asks the server for the products matching a name, barcode or category: a few rows, not the whole list
        async function searchCompanyProducts(q, limit = 8) {
            const token = localStorage.getItem('companyToken');
            const res = await fetch(`/api/products/full?limit=${limit}&page=1&search=${encodeURIComponent(q)}`, {
                headers: { 'Authorization': `Bearer ${token}` }
            });
            if (res.status === 401) throw new Error('session');
            if (!res.ok) throw new Error('Search failed (' + res.status + ')');
            const list = await res.json();
            return rememberProducts(Array.isArray(list) ? list : (list.products || list.data || []));
        }

        // Load the first page of products for the quick sale grid
        async function loadQuickSaleProducts() {
            const token = localStorage.getItem('companyToken');
            try {
                const response = await fetch('/api/products/full?limit=12&page=1', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });

                if (response.status === 401) {
                    showToast('Your session has ended. Please sign in again.', 'error');
                    setTimeout(() => { window.location.href = '/login'; }, 1500);
                    return;
                }
                if (!response.ok) throw new Error('Products could not be loaded (' + response.status + ')');
                const list = await response.json();
                products = rememberProducts(Array.isArray(list) ? list : (list.products || list.data || []));
                displayProductsGrid();
            } catch (error) {
                console.error('Error loading products:', error);
                showToast('Could not load products. Check your connection and refresh.', 'error');
            }
        }

        // Display products in grid
        function displayProductsGrid() {
            const grid = document.getElementById('productGrid');
            if (!grid) return;

            const popularProducts = products.slice(0, 12); // Show first 12 products

            grid.innerHTML = popularProducts.map(product => `
        <div class="product-card" onclick="addToQuickCart(${JSON.stringify(product).replace(/"/g, '&quot;')})">
            <h4>${product.name}</h4>
            <div class="price">${formatCurrency(product.price)}</div>
            <div class="stock">Stock: ${product.stock || 0}</div>
        </div>
    `).join('');
        }

        // Search products with suggestions
        function searchProducts() {
            const query = document.getElementById('barcodeInput').value.trim();
            if (!query) return;

            manualScan();
        }

        // Manual scan (like pos.html)
        async function manualScan() {
            const query = document.getElementById('barcodeInput').value.trim();
            if (!query) return;

            const scanResult = document.getElementById('scanResult');
            scanResult.innerHTML = `🔍 Searching for: <strong>${query}</strong>`;

            // Find product by barcode or name: the server searches, an exact barcode wins
            let product = null;
            try {
                const found = await searchCompanyProducts(query, 8);
                product = found.find(p => p.barcode === query)
                    || found.find(p => (p.name || '').toLowerCase().includes(query.toLowerCase()))
                    || null;
            } catch (e) {
                scanResult.innerHTML = `❌ Could not search: <strong>${query}</strong>`;
                return;
            }

            if (product) {
                addToQuickCart(product);
                scanResult.innerHTML = `✅ Added: <strong>${product.name}</strong>`;
                document.getElementById('barcodeInput').value = '';
                closeSuggestions();
                setTimeout(() => {
                    scanResult.innerHTML = '';
                }, 2000);
            } else {
                scanResult.innerHTML = `❌ Product not found: <strong>${query}</strong>`;
                setTimeout(() => {
                    scanResult.innerHTML = '';
                }, 3000);
            }
        }

        // Show search suggestions
        async function showSuggestions(query) {
            const seq = ++suggestSeq;
            const suggestionsDropdown = document.getElementById('searchSuggestions');

            if (!query || query.length < 2) {
                closeSuggestions();
                return;
            }

            // Wait briefly so typing does not send a request for every key
            clearTimeout(suggestTimer);
            await new Promise(resolve => { suggestTimer = setTimeout(resolve, 200); });
            if (seq !== suggestSeq) return;

            const matches = await searchCompanyProducts(query, 8).catch(() => []);
            if (seq !== suggestSeq) return;

            if (matches.length === 0) {
                closeSuggestions();
                return;
            }

            suggestionActiveIndex = -1;
            suggestionsDropdown.innerHTML = matches.map((product, i) => `
        <div class="suggestion-item" data-index="${i}" data-id="${product.id}" onclick="selectSuggestionById(this.dataset.id)">
            <div>
                <div><strong>${product.name.replace(/</g, '&lt;')}</strong></div>
                <div class="product-details">Barcode: ${product.barcode || 'N/A'} | Stock: ${product.stock || 0}</div>
            </div>
            <div class="product-price">${formatCurrency(product.price)}</div>
        </div>
    `).join('');

            suggestionsDropdown.style.display = 'block';
        }

        // Close suggestions dropdown
        function closeSuggestions() {
            const suggestionsDropdown = document.getElementById('searchSuggestions');
            suggestionsDropdown.style.display = 'none';
        }

        function selectSuggestionById(id) {
            const product = productCache.get(String(id));
            if (product) selectSuggestion(product);
        }

        // Select suggestion
        function selectSuggestion(product) {
            addToQuickCart(product);
            document.getElementById('barcodeInput').value = '';
            closeSuggestions();

            const scanResult = document.getElementById('scanResult');
            scanResult.innerHTML = `✅ Added: <strong>${product.name}</strong>`;
            setTimeout(() => {
                scanResult.innerHTML = '';
            }, 2000);
        }

        let suggestionActiveIndex = -1;

        function updateActiveSuggestion(items) {
            items.forEach(item => item.classList.remove('active'));
            if (suggestionActiveIndex >= 0 && items.length > 0) {
                items[suggestionActiveIndex].classList.add('active');
                items[suggestionActiveIndex].scrollIntoView({ block: 'nearest' });
            }
        }

        // Handle input events for suggestions
        document.addEventListener('DOMContentLoaded', function () {
            const barcodeInput = document.getElementById('barcodeInput');

            if (barcodeInput) {
                // Input event for suggestions
                barcodeInput.addEventListener('input', function (e) {
                    showSuggestions(e.target.value);
                });

                // Key events
                barcodeInput.addEventListener('keydown', function (e) {
                    const box = document.getElementById('searchSuggestions');
                    const items = box.querySelectorAll('.suggestion-item');
                    const listOpen = box.style.display !== 'none' && items.length > 0;

                    if (e.key === 'ArrowDown') {
                        if (!listOpen) return;
                        e.preventDefault();
                        suggestionActiveIndex = Math.min(suggestionActiveIndex + 1, items.length - 1);
                        updateActiveSuggestion(items);
                    } else if (e.key === 'ArrowUp') {
                        if (!listOpen) return;
                        e.preventDefault();
                        suggestionActiveIndex = Math.max(suggestionActiveIndex - 1, -1);
                        updateActiveSuggestion(items);
                    } else if (e.key === 'Enter') {
                        e.preventDefault();
                        if (listOpen && suggestionActiveIndex >= 0) {
                            items[suggestionActiveIndex].click();
                        } else {
                            manualScan();
                        }
                    } else if (e.key === 'Escape') {
                        closeSuggestions();
                    }
                });

                // Click outside to close suggestions
                document.addEventListener('click', function (e) {
                    if (!e.target.closest('.search-bar')) {
                        closeSuggestions();
                    }
                });
            }
        });

        // Add product to cart
        function addToQuickCart(product) {
            const existingItem = quickCart.find(item => item.id === product.id);

            if (existingItem) {
                existingItem.quantity++;
            } else {
                quickCart.push({
                    id: product.id,
                    name: product.name,
                    price: parseFloat(product.price),
                    quantity: 1,
                    barcode: product.barcode,
                    conversion_rate: product.conversion_rate
                });
            }

            updateQuickCart();
        }

        // Update cart display
        function updateQuickCart() {
            const cartItems = document.getElementById('cartItems');
            const cartCount = document.getElementById('cartCount');

            if (quickCart.length === 0) {
                cartItems.innerHTML = `
            <div style="text-align: center; padding: 40px; color: #6c757d;">
                <i class="fas fa-shopping-cart" style="font-size: 48px; margin-bottom: 15px; opacity: 0.5;"></i>
                <div>No items in cart</div>
                <div style="font-size: 12px; margin-top: 5px;">Scan or search products to add</div>
            </div>
        `;
                cartCount.textContent = '0 items';
            } else {
                cartItems.innerHTML = `
            <div class="cart-labels">
                <span>Product</span>
                <span>Barcode</span>
                <span style="text-align: right;">Price</span>
                <span style="text-align: center;">Qty</span>
                <span style="text-align: center;">Promo</span>
                <span></span>
            </div>
        ` + quickCart.map((item, index) => `
            <div class="cart-item">
                <div class="cart-item-name" title="${item.name}">
                    ${item.name}
                </div>
                <div class="cart-item-details">${item.barcode || 'N/A'}</div>
                <div class="cart-item-price">
                    <input type="number" value="${Number(item.price).toFixed(2)}" min="0.01" step="0.01" aria-label="Price of ${item.name}" style="width:76px; text-align:right; padding:2px 4px; border:1px solid #ddd; border-radius:4px; font-size:12px;" onchange="setQuickPrice(${index}, this.value)" onclick="this.select()">
                    ${item.discount ? `<div class="item-discount-badge">-${formatCurrency(item.discount)}</div>` : ''}
                </div>
                <div style="display:flex; align-items:center; justify-content: center; gap:3px;">
                    <button class="qty-btn" onclick="updateQuickQuantity(${index}, -1)">-</button>
                    <input aria-label="Quantity" type="number" value="${item.quantity}" min="1" style="width:35px; text-align:center; padding:2px; border:1px solid #ddd; border-radius:4px; font-size: 12px;" onchange="setQuickQuantity(${index}, this.value)" onclick="this.select()">
                    <button class="qty-btn" onclick="updateQuickQuantity(${index}, 1)">+</button>
                </div>
                <div>
                    <input type="text" class="promo-input ${item.promo ? 'has-promo' : ''}" value="${item.promo || ''}" placeholder="Promo code" onblur="applyItemPromo(${index}, this.value)" onkeypress="if(event.key==='Enter')applyItemPromo(${index}, this.value)" title="${item.promo || 'Enter promo code'}">
                </div>
                <div>
                    <button class="delete-btn" onclick="removeFromQuickCart(${index})" title="Remove from cart"><i class="fas fa-trash"></i></button>
                </div>
            </div>
        `).join('');

                const totalItems = quickCart.reduce((sum, item) => sum + item.quantity, 0);
                cartCount.textContent = `${totalItems} item${totalItems !== 1 ? 's' : ''}`;
            }

            updateQuickTotals();
        }

        // A price changed here applies to this quote or sale only
        function setQuickPrice(index, value) {
            const price = Math.round(parseFloat(value) * 100) / 100;
            if (price > 0) {
                quickCart[index].price = price;
                quickCart[index].finalPrice = price;
            } else {
                showToast('Enter a price above 0', 'error');
            }
            updateQuickCart();
        }

        // Set quantity directly
        function setQuickQuantity(index, value) {
            const qty = parseInt(value) || 1;
            if (qty > 0) {
                quickCart[index].quantity = qty;
                updateQuickCart();
            }
        }

        // Apply item-level promo
        function applyItemPromo(index, promoValue) {
            const item = quickCart[index];
            const originalPrice = parseFloat(item.price);

            if (!promoValue) {
                item.promo = null;
                item.discount = 0;
                item.finalPrice = originalPrice;
            } else {
                item.promo = promoValue;

                // Calculate discount based on promo type
                if (promoValue.includes('%')) {
                    const percentage = parseFloat(promoValue.replace('%', '')) || 0;
                    item.discount = (originalPrice * percentage / 100) * item.quantity;
                } else {
                    item.discount = parseFloat(promoValue) || 0;
                }
                item.finalPrice = originalPrice - (item.discount / item.quantity);
            }

            updateQuickCart();
        }

        // Apply global promo code
        function applyPromo() {
            const promoCode = document.getElementById('promoCode').value.trim();
            if (!promoCode) return;

            // This would typically validate against a database of promo codes
            // For now, we'll apply a simple 10% discount
            const discountRate = 0.1;
            const subtotal = quickCart.reduce((sum, item) => sum + (item.finalPrice || item.price) * item.quantity, 0);
            const discount = subtotal * discountRate;

            document.getElementById('discountRow').style.display = 'flex';
            document.getElementById('discountAmt').textContent = '-' + `${formatCurrency(discount)}`;

            updateQuickTotals();
        }

        // Process payment with specific method (Tax-Inclusive Pricing - Net subtotal + tax)
        async function processQuickPayment(paymentMethod, shouldDownload = false, customerId = null) {
            // Note: Validation is now done in initiateQuickPay()
            let customerName = document.getElementById('customerName').value.trim();

            // If credit sale and no customer name provided manually, use the selected credit customer name
            if (paymentMethod === 'credit' && !customerName && selectedQuickCreditCustomer) {
                customerName = selectedQuickCreditCustomer.name;
            }

            const subtotal = quickCart.reduce((sum, item) => sum + (item.finalPrice || item.price) * item.quantity, 0);
            const discountElement = document.getElementById('discountAmt');
            const discount = discountElement ? parseCurrency(discountElement.textContent) : 0;

            // Tax-inclusive pricing: subtotal shows net amount, tax is added back
            const discountedSubtotal = subtotal - discount;
            const totalTaxRate = activeTaxes.reduce((sum, t) => sum + parseFloat(t.rate || 0), 0);
            const tax = discountedSubtotal * (totalTaxRate / (100 + totalTaxRate));
            const netSubtotal = discountedSubtotal - tax; // Amount without tax
            const totalAmount = discountedSubtotal; // Customer pays full amount (net + tax)

            const saleData = {
                customer_name: customerName,
                customer_email: document.getElementById('customerEmail').value.trim(),
                customer_phone: document.getElementById('customerPhone').value.trim(),
                customer_company: document.getElementById('customerCompany').value.trim(),
                customer_id: customerId, // Added customer_id
                items: quickCart.map(item => ({
                    product_id: item.id,
                    product_name: item.name,
                    quantity: item.quantity,
                    unit_price: item.price,
                    final_price: item.finalPrice || item.price,
                    discount: item.discount || 0,
                    promo: item.promo || null,
                    total: (item.finalPrice || item.price) * item.quantity,
                    barcode: item.barcode
                })),
                subtotal: netSubtotal, // Send net amount (Sales - Tax)
                discount: discount,
                tax: tax,
                tax_details: activeTaxes.map(t => ({
                    name: t.name,
                    rate: t.rate,
                    amount: (discountedSubtotal * (parseFloat(t.rate) / (100 + totalTaxRate)))
                })),
                net_subtotal: netSubtotal,
                total: totalAmount, // Send gross amount (Total)
                payment_method: paymentMethod,
                type: 'quick_sale',
                proforma_id: activeProformaId
            };

            const token = localStorage.getItem('companyToken');
            try {
                const response = await fetch('/api/company/quick-sale', {
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify(saleData)
                });

                if (response.ok) {
                    const result = await response.json();
                    closePaymentTermsModal();

                    if (shouldDownload) {
                        // Fetch the record we just created to ensure we have all correct metadata (invoice number, etc)
                        const res = await fetch(`/api/company/sales-invoices/${result.id}`, {
                            headers: { 'Authorization': `Bearer ${token}` }
                        });
                        if (res.ok) {
                            const fullData = await res.json();
                            printDocument(fullData, 'SALES', paymentMethod);
                        }
                    } else {
                        showToast('Sale finalized successfully');
                    }

                    // Shared Reset Logic
                    quickCart = [];
                    updateQuickCart();
                    activeProformaId = null;
                    selectedQuickCreditCustomer = null;
                    document.getElementById('customerName').value = '';
                    document.getElementById('customerEmail').value = '';
                    document.getElementById('customerPhone').value = '';
                    document.getElementById('customerCompany').value = '';
                    document.getElementById('promoCode').value = '';
                    if (document.getElementById('discountRow')) document.getElementById('discountRow').style.display = 'none';

                    loadDashboard();
                } else {
                    const error = await response.json();
                    alert('Error: ' + error.message);
                }
            } catch (error) {
                console.error('Error processing sale:', error);
                alert('Error processing sale. Please try again.');
            }
        }

        // Update item quantity
        function updateQuickQuantity(index, change) {
            quickCart[index].quantity += change;

            if (quickCart[index].quantity <= 0) {
                quickCart.splice(index, 1);
            }

            updateQuickCart();
        }

        // Remove item from cart
        function removeFromQuickCart(index) {
            quickCart.splice(index, 1);
            updateQuickCart();
        }

        // Update totals (Tax-Inclusive Pricing - Subtotal shows net amount)
        function updateQuickTotals() {
            const subtotal = quickCart.reduce((sum, item) => sum + (item.finalPrice || item.price) * item.quantity, 0);
            const discountElement = document.getElementById('discountAmt');
            const discount = discountElement ? parseCurrency(discountElement.textContent) : 0;

            // Sum up the tax rates from the dynamic tax settings
            const totalTaxRate = activeTaxes.reduce((sum, t) => sum + parseFloat(t.rate || 0), 0);

            // For tax-inclusive pricing: subtotal shows net amount, tax is added back
            const discountedSubtotal = subtotal - discount;
            const totalTaxAmount = discountedSubtotal * (totalTaxRate / (100 + totalTaxRate));
            const netSubtotal = discountedSubtotal - totalTaxAmount; // Amount without tax
            const totalAmount = discountedSubtotal; // Customer pays full amount (net + tax)

            document.getElementById('quickSubtotal').textContent = `${formatCurrency(netSubtotal)}`;

            // Render detailed tax breakdown (e.g. NHIS, VAT)
            const breakdownContainer = document.getElementById('quickTaxBreakdown');
            if (breakdownContainer) {
                breakdownContainer.innerHTML = activeTaxes.map(tax => {
                    const amount = discountedSubtotal * (parseFloat(tax.rate) / (100 + totalTaxRate));
                    return `
                <div class="summary-row" style="font-size: 13px; color: #666; margin-bottom: 4px;">
                    <span>${tax.name} (${tax.rate}%)</span>
                    <span>${formatCurrency(amount)}</span>
                </div>
            `;
                }).join('');
            }

            document.getElementById('quickTotal').textContent = `${formatCurrency(totalAmount)}`;
        }

        // Clear cart
        function clearQuickCart() {
            if (quickCart.length === 0) return;

            if (confirm('Are you sure you want to clear the cart?')) {
                quickCart = [];
                updateQuickCart();

                // Clear customer info
                document.getElementById('customerName').value = '';
                document.getElementById('customerEmail').value = '';
                document.getElementById('customerPhone').value = '';
                document.getElementById('customerCompany').value = '';
            }
        }

        // Process quick document (Proforma/Invoice) after modal confirmation
        async function processQuickDocument(docType, paymentMethod, shouldDownload = false) {
            // Note: Validation is now done in initiateQuickDocument()
            const customerName = document.getElementById('customerName').value.trim();
            const subtotal = quickCart.reduce((sum, item) => sum + (item.finalPrice || item.price) * item.quantity, 0);
            const discountElement = document.getElementById('discountAmt');
            const discount = discountElement ? parseCurrency(discountElement.textContent) : 0;

            const totalTaxRate = activeTaxes.reduce((sum, t) => sum + parseFloat(t.rate || 0), 0);
            const discountedSubtotal = subtotal - discount;
            const totalTaxAmount = discountedSubtotal * (totalTaxRate / (100 + totalTaxRate));
            const totalAmount = discountedSubtotal;

            const docData = {
                customer_name: customerName,
                customer_email: document.getElementById('customerEmail').value.trim(),
                customer_phone: document.getElementById('customerPhone').value.trim(),
                customer_company: document.getElementById('customerCompany').value.trim(),
                items: quickCart.map(item => ({
                    product_id: item.id,
                    product_name: item.name,
                    quantity: item.quantity,
                    unit_price: item.price,
                    final_price: item.finalPrice || item.price,
                    discount: item.discount || 0,
                    promo: item.promo || null,
                    total: (item.finalPrice || item.price) * item.quantity,
                    barcode: item.barcode
                })),
                subtotal: totalAmount - totalTaxAmount, // Send net amount (Sales - Tax)
                discount: discount,
                tax: totalTaxAmount,
                total: totalAmount, // Send gross amount (Total)
                payment_method: paymentMethod, // Selected from modal
                type: docType,
                skip_stock: true
            };

            const token = localStorage.getItem('companyToken');
            try {
                const response = await fetch('/api/company/quick-sale', {
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify(docData)
                });

                if (response.ok) {
                    const result = await response.json();
                    closePaymentTermsModal();

                    if (shouldDownload) {
                        // Fetch full record for printing
                        const endpoint = docType === 'proforma' ? 'proforma-invoices' : 'sales-invoices';
                        const res = await fetch(`/api/company/${endpoint}/${result.id}`, {
                            headers: { 'Authorization': `Bearer ${token}` }
                        });
                        if (res.ok) {
                            const fullData = await res.json();
                            printDocument(fullData, docType.toUpperCase(), paymentMethod);
                        }
                    } else {
                        showToast(`${docType.toUpperCase()} generated successfully!`);
                    }

                    // Reset UI
                    quickCart = [];
                    updateQuickCart();
                    document.getElementById('customerName').value = '';
                    document.getElementById('customerEmail').value = '';
                    document.getElementById('customerPhone').value = '';
                    document.getElementById('customerCompany').value = '';
                    document.getElementById('promoCode').value = '';
                    document.getElementById('discountRow').style.display = 'none';

                    loadDashboard();
                } else {
                    const error = await response.json();
                    alert('Error: ' + error.message);
                }
            } catch (error) {
                console.error('Error generating document:', error);
                alert('Error generating document. Please try again.');
            }
        }

        // Toggle scanner (placeholder for camera functionality)
        function toggleScanner() {
            scannerActive = !scannerActive;
            const btn = event.target.closest('.scanner-btn');

            if (scannerActive) {
                btn.classList.add('active');
                alert('Camera scanner would open here. This requires camera permissions and scanner library integration.');
            } else {
                btn.classList.remove('active');
            }
        }

        // Toggle keyboard mode
        function toggleKeyboardMode() {
            const btn = event.target.closest('.scanner-btn');
            btn.classList.toggle('active');

            const input = document.getElementById('barcodeInput');
            if (btn.classList.contains('active')) {
                input.focus();
                input.placeholder = 'Enter barcode or product name (keyboard mode active)...';
            } else {
                input.placeholder = 'Scan barcode, type product name, or search...';
            }
        }

        // Form Submissions
        document.getElementById('proformaForm').addEventListener('submit', async (e) => {
            e.preventDefault();
            // Handle proforma form submission
            console.log('Proforma form submitted');
            closeProformaModal();

        });

        // Initialize
        document.addEventListener('DOMContentLoaded', () => {
            checkAuth();
            loadDashboard();
            loadQuickSaleProducts();
            loadTaxes();

            // Initialize report dates (year-to-date so existing invoices are immediately visible)
            const now = new Date();
            document.getElementById('reportEnd').valueAsDate = now;
            document.getElementById('reportStart').valueAsDate = new Date(now.getFullYear(), 0, 1);

            // Automatically generate tax report
            generateCompanyTaxReport();
        });

        // Hotkey Bindings (F1-F6)
        window.addEventListener('keydown', function (e) {
            // Ignore hotkeys if any modal is active to prevent accidental triggers
            if (document.querySelector('.modal.active')) return;

            switch (e.key) {
                case 'F1':
                    e.preventDefault();
                    processQuickPayment('cash');
                    break;
                case 'F2':
                    e.preventDefault();
                    processQuickPayment('momo');
                    break;
                case 'F3':
                    e.preventDefault();
                    processQuickPayment('card');
                    break;
                case 'F4':
                    e.preventDefault();
                    processQuickPayment('credit');
                    break;
                case 'F5':
                    e.preventDefault();
                    processQuickDocument('proforma');
                    break;
                case 'F6':
                    e.preventDefault();
                    processQuickDocument('invoice');
                    break;
            }
        });

        // Logout function
        async function logout() {
            if (window.authGuard && typeof window.authGuard.logout === 'function') {
                return window.authGuard.logout();
            }
            try {
                await fetch('/api/company/logout', { method: 'POST' }).catch(() => { });
                const token = localStorage.getItem('authToken');
                if (token) {
                    await fetch('/api/logout', {
                        method: 'POST',
                        headers: { 'Authorization': `Bearer ${token}` }
                    }).catch(() => { });
                }
            } catch (error) {
                console.error('Logout error:', error);
            } finally {
                localStorage.clear();
                sessionStorage.clear();
                window.location.replace('/login?logout=true');
            }
        }

        const getCompanyToken = () => localStorage.getItem('companyToken') || localStorage.getItem('authToken') || '';
        const escTaxHtml = v => String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

        // Tax Management Functions
        async function loadTaxes() {
            const modalList = document.getElementById('taxList');
            const token = getCompanyToken();
            try {
                const response = await fetch('/api/company/taxes', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (response.ok) {
                    const rawTaxes = await response.json();
                    // Deduplicate defensively by normalized tax name so duplicate rules never stack visually
                    const seen = new Set();
                    const taxes = [];
                    for (const t of rawTaxes) {
                        const key = String(t.name || '').trim().toLowerCase();
                        if (!key || seen.has(key)) continue;
                        seen.add(key);
                        taxes.push(t);
                    }

                    // Update global activeTaxes and calculate total rate
                    activeTaxes = taxes.filter(t => t.status === 'Active');
                    const totalRate = activeTaxes.reduce((sum, t) => sum + parseFloat(t.rate || 0), 0);
                    const quickTaxInput = document.getElementById('taxRate');
                    if (quickTaxInput) {
                        quickTaxInput.value = totalRate.toFixed(2);
                    }
                    updateQuickTotals();

                    if (modalList) {
                        if (taxes.length === 0) {
                            modalList.innerHTML = '<div style="text-align:center; color:#5d6270; padding:28px 16px; font-size:13.5px;">No tax rules configured yet. Add VAT or levies on the left to apply them automatically to quotes and invoices.</div>';
                        } else {
                            modalList.innerHTML = taxes.map(tax => {
                                const isActive = tax.status === 'Active';
                                return `
                        <div class="tax-rule-row">
                            <div class="tax-rule-info">
                                <strong>${escTaxHtml(tax.name)}</strong>
                                <span class="tax-rate-pill">${Number(tax.rate || 0).toFixed(2)}%</span>
                                <span class="tax-state-pill ${isActive ? 'is-on' : 'is-off'}">${isActive ? 'Active' : 'Paused'}</span>
                            </div>
                            <div class="tax-rule-actions">
                                <button type="button" class="btn-tax-act" onclick="toggleTaxStatus(${Number(tax.id)}, ${isActive})">
                                    ${isActive ? 'Pause' : 'Enable'}
                                </button>
                                <button type="button" class="btn-tax-act danger" onclick="deleteTax(${Number(tax.id)})">
                                    Remove
                                </button>
                            </div>
                        </div>`;
                            }).join('');
                        }
                    }
                }
            } catch (error) {
                console.error('Error loading taxes:', error);
            }
        }

        async function handleAddTax(event) {
            event.preventDefault();
            const nameInput = document.getElementById('newTaxName');
            const rateInput = document.getElementById('newTaxRate');
            const submitBtn = event.target?.querySelector('button[type="submit"]');
            const name = nameInput.value.trim();
            const rate = parseFloat(rateInput.value);
            const token = getCompanyToken();

            if (!name || isNaN(rate) || rate < 0 || rate > 100) {
                showToast('Please enter a valid tax name and rate (0–100%).', 'warning');
                return;
            }

            if (submitBtn) submitBtn.disabled = true;
            try {
                const response = await fetch('/api/company/taxes', {
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify({ name, rate })
                });

                if (response.ok) {
                    showToast('Tax rule added');
                    nameInput.value = '';
                    rateInput.value = '';
                    await loadTaxes();
                } else {
                    const error = await response.json().catch(() => ({}));
                    showToast(error.message || 'Failed to add tax rule', 'error');
                }
            } catch (error) {
                console.error('Error adding tax:', error);
                showToast('Connection error. Please try again.', 'error');
            } finally {
                if (submitBtn) submitBtn.disabled = false;
            }
        }

        async function toggleTaxStatus(taxId) {
            const token = getCompanyToken();
            try {
                const response = await fetch(`/api/company/taxes/${taxId}/toggle`, {
                    method: 'PUT',
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (response.ok) {
                    showToast('Tax status updated');
                    loadTaxes();
                } else {
                    const error = await response.json().catch(() => ({}));
                    showToast(error.message || 'Failed to update status', 'error');
                }
            } catch (error) {
                console.error('Error toggling tax:', error);
                showToast('Connection error. Please try again.', 'error');
            }
        }

        function deleteTax(taxId) {
            showConfirm('Remove Tax Rule', 'Remove this tax rule from future quotes and invoices?', async () => {
                const token = getCompanyToken();
                try {
                    const response = await fetch(`/api/company/taxes/${taxId}`, {
                        method: 'DELETE',
                        headers: { 'Authorization': `Bearer ${token}` }
                    });
                    if (response.ok) {
                        showToast('Tax rule removed');
                        loadTaxes();
                    } else {
                        const error = await response.json().catch(() => ({}));
                        showToast(error.message || 'Error deleting tax', 'error');
                    }
                } catch (error) {
                    console.error('Error deleting tax:', error);
                    showToast('Connection error. Please try again.', 'error');
                }
            });
        }

        async function generateCompanyTaxReport() {
            const start = document.getElementById('reportStart').value;
            const end = document.getElementById('reportEnd').value;
            const tbody = document.getElementById('taxReportTableBody');
            const token = getCompanyToken();

            tbody.innerHTML = '<tr><td colspan="5" style="text-align:center; padding:24px; color:#5d6270;">Loading…</td></tr>';

            try {
                const response = await fetch(`/api/company/tax-report?startDate=${encodeURIComponent(start)}&endDate=${encodeURIComponent(end)}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (response.ok) {
                    const data = await response.json();
                    window.__lastCompanyTaxReport = data;
                    tbody.innerHTML = data.map(row => `
                <tr>
                    <td data-label="Period" style="font-weight:700">${escTaxHtml(row.period)}</td>
                    <td data-label="Invoices" style="text-align:right;">${Number(row.invoice_count || 0).toLocaleString()}</td>
                    <td data-label="Gross Sales" style="text-align:right;">${formatCurrency(row.gross_sales)}</td>
                    <td data-label="Net Sales" style="text-align:right;">${formatCurrency(row.net_sales)}</td>
                    <td data-label="Total Tax" style="text-align:right; font-weight:800; color:var(--primary-color);">${formatCurrency(row.total_tax)}</td>
                </tr>
            `).join('');
                    document.dispatchEvent(new CustomEvent('company-tax-report-updated'));
                }
            } catch (e) { console.error(e); }
        }

        async function loadCompanySettings() {
            const token = localStorage.getItem('companyToken');
            try {
                const response = await fetch('/api/company/settings', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (response.ok) {
                    systemSettings = await response.json();
                    document.getElementById('settingCompanyName').value = systemSettings.store_name || '';
                    document.getElementById('settingTaxId').value = systemSettings.tax_id || '';
                    document.getElementById('settingPhone').value = systemSettings.phone || '';
                    document.getElementById('settingRevenueTarget').value = systemSettings.monthly_target || '';

                    // Populate dynamic payment fields
                    document.getElementById('settingBankName').value = systemSettings.bank_name || '';
                    document.getElementById('settingBankAccountName').value = systemSettings.bank_account_name || '';
                    document.getElementById('settingBankAccountNumber').value = systemSettings.bank_account_number || '';
                    document.getElementById('settingBankBranch').value = systemSettings.bank_branch || '';
                    document.getElementById('settingMomoNumber').value = systemSettings.momo_number || '';
                    document.getElementById('settingMomoName').value = systemSettings.momo_name || '';
                }
            } catch (error) {
                console.error('Error loading settings:', error);
            }
        }

        async function handleSaveCompanySettings(e) {
            e.preventDefault();
            const token = localStorage.getItem('companyToken');
            const settings = {
                storeName: document.getElementById('settingCompanyName').value,
                taxId: document.getElementById('settingTaxId').value,
                phone: document.getElementById('settingPhone').value,
                monthlyTarget: parseFloat(document.getElementById('settingRevenueTarget').value),

                // Payment fields
                bankName: document.getElementById('settingBankName').value,
                bankAccountName: document.getElementById('settingBankAccountName').value,
                bankAccountNumber: document.getElementById('settingBankAccountNumber').value,
                bankBranch: document.getElementById('settingBankBranch').value,
                momoNumber: document.getElementById('settingMomoNumber').value,
                momoName: document.getElementById('settingMomoName').value
            };

            try {
                const response = await fetch('/api/company/settings', {
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify(settings)
                });
                if (response.ok) {
                    showToast('Settings updated successfully!');
                    // Update local cache with DB-style keys so PDF logic sees the new values immediately
                    systemSettings = {
                        ...systemSettings,
                        store_name: settings.storeName,
                        tax_id: settings.taxId,
                        phone: settings.phone,
                        monthly_target: settings.monthlyTarget,
                        bank_name: settings.bankName,
                        bank_account_name: settings.bankAccountName,
                        bank_account_number: settings.bankAccountNumber,
                        bank_branch: settings.bankBranch,
                        momo_number: settings.momoNumber,
                        momo_name: settings.momoName
                    };
                }
            } catch (e) { console.error(e); }
        }

        // ===== COMPANY PROFILE FUNCTIONS =====
        async function loadCompanyProfile() {
            const token = localStorage.getItem('companyToken');
            try {
                const response = await fetch('/api/company/profile', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (response.ok) {
                    const data = await response.json();
                    const profile = data.profile;

                    // Update header card
                    document.getElementById('profileCompanyName').textContent = profile.company_name || 'Company Name';
                    document.getElementById('profileEmail').textContent = profile.email || '—';

                    // Status badge
                    const badge = document.getElementById('profileStatusBadge');
                    if (profile.status === 'Active') {
                        badge.textContent = 'Active';
                        badge.style.background = 'rgba(39,174,96,0.2)';
                        badge.style.borderColor = 'rgba(39,174,96,0.4)';
                        badge.style.color = '#2ecc71';
                    } else {
                        badge.textContent = profile.status || 'Inactive';
                        badge.style.background = 'rgba(56, 72, 152,0.2)';
                        badge.style.borderColor = 'rgba(56, 72, 152,0.4)';
                        badge.style.color = '#384898';
                    }

                    // Contact form
                    document.getElementById('profileContactPerson').value = profile.contact_person || '';
                    document.getElementById('profilePhone').value = profile.phone || '';
                    document.getElementById('profileEmailInput').value = profile.email || '';
                    document.getElementById('profileAddress').value = profile.address || '';

                    // Business form
                    document.getElementById('profileCompanyNameInput').value = profile.company_name || '';
                    document.getElementById('profileTaxId').value = profile.tax_id || '';
                    document.getElementById('profileRegNumber').value = profile.registration_number || '';

                    // Status display
                    const statusDisplay = document.getElementById('profileStatusDisplay');
                    if (!statusDisplay) { /* the banner above carries the status */ }
                    else if (profile.status === 'Active') {
                        statusDisplay.innerHTML = '<i class="fas fa-check-circle" style="margin-right: 6px;"></i> Active';
                        statusDisplay.style.background = '#f0fdf4';
                        statusDisplay.style.borderColor = '#bbf7d0';
                        statusDisplay.style.color = '#166534';
                    } else {
                        statusDisplay.innerHTML = '<i class="fas fa-times-circle" style="margin-right: 6px;"></i> ' + (profile.status || 'Inactive');
                        statusDisplay.style.background = '#EEF0FA';
                        statusDisplay.style.borderColor = '#C7CEEE';
                        statusDisplay.style.color = '#182888';
                    }
                }
            } catch (error) {
                console.error('Error loading company profile:', error);
            }
        }

        async function handleSaveProfile() {
            const token = localStorage.getItem('companyToken');
            const profileData = {
                company_name: document.getElementById('profileCompanyNameInput').value,
                contact_person: document.getElementById('profileContactPerson').value,
                phone: document.getElementById('profilePhone').value,
                address: document.getElementById('profileAddress').value,
                tax_id: document.getElementById('profileTaxId').value,
                registration_number: document.getElementById('profileRegNumber').value
            };

            try {
                const response = await fetch('/api/company/profile', {
                    method: 'PUT',
                    headers: {
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify(profileData)
                });

                if (response.ok) {
                    showToast('Profile updated successfully!');
                    // Refresh the profile display
                    loadCompanyProfile();
                    // Also update the sidebar user name
                    document.getElementById('userName').textContent = profileData.company_name || 'Company User';
                } else {
                    const err = await response.json();
                    showToast(err.message || 'Failed to update profile', 'error');
                }
            } catch (error) {
                console.error('Error saving profile:', error);
                showToast('Error saving profile', 'error');
            }
        }

        async function handleChangePassword(e) {
            e.preventDefault();
            const token = localStorage.getItem('companyToken');
            const currentPassword = document.getElementById('profileCurrentPassword').value;
            const newPassword = document.getElementById('profileNewPassword').value;
            const confirmPassword = document.getElementById('profileConfirmPassword').value;

            if (newPassword !== confirmPassword) {
                showToast('New passwords do not match', 'error');
                return;
            }

            if (newPassword.length < 6) {
                showToast('Password must be at least 6 characters', 'error');
                return;
            }

            try {
                const response = await fetch('/api/company/change-password', {
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify({ currentPassword, newPassword })
                });

                if (response.ok) {
                    showToast('Password changed successfully!');
                    document.getElementById('profilePasswordForm').reset();
                } else {
                    const err = await response.json();
                    showToast(err.message || 'Failed to change password', 'error');
                }
            } catch (error) {
                console.error('Error changing password:', error);
                showToast('Error changing password', 'error');
            }
        }


        function viewTransaction(trx) {
            const modal = document.getElementById('transactionModal');
            const body = document.getElementById('transactionModalBody');
            const downloadBtn = document.getElementById('downloadTransactionBtn');

            if (!modal || !body) return;

            const dateStr = new Date(trx.created_at).toLocaleString();
            const amount = parseFloat(trx.amount).toFixed(2);

            body.innerHTML = `
        <div style="padding: 10px 0;">
            <div style="display: flex; justify-content: space-between; margin-bottom: 15px; border-bottom: 1px solid #eee; padding-bottom: 10px;">
                <span style="color: #666;">Date:</span>
                <span style="font-weight: 600;">${dateStr}</span>
            </div>
            <div style="display: flex; justify-content: space-between; margin-bottom: 15px; border-bottom: 1px solid #eee; padding-bottom: 10px;">
                <span style="color: #666;">Document:</span>
                <span style="font-weight: 600;">Invoice #${trx.invoice_number || 'N/A'}</span>
            </div>
            <div style="display: flex; justify-content: space-between; margin-bottom: 15px; border-bottom: 1px solid #eee; padding-bottom: 10px;">
                <span style="color: #666;">Type:</span>
                <span style="font-weight: 600; text-transform: uppercase;">${trx.transaction_type}</span>
            </div>
            <div style="display: flex; justify-content: space-between; margin-bottom: 15px; border-bottom: 1px solid #eee; padding-bottom: 10px;">
                <span style="color: #666;">Amount:</span>
                <span style="font-weight: 700; font-size: 18px; color: var(--primary-color);">${formatCurrency(amount)}</span>
            </div>
            <div style="display: flex; justify-content: space-between; margin-bottom: 15px; border-bottom: 1px solid #eee; padding-bottom: 10px;">
                <span style="color: #666;">Status:</span>
                <span class="status-badge status-paid">Completed</span>
            </div>
            ${trx.notes ? `<div style="margin-top: 10px;"><p style="color: #666; font-size: 13px;">Notes: ${trx.notes}</p></div>` : ''}
        </div>
    `;

            downloadBtn.onclick = () => downloadTransaction(trx);
            modal.classList.add('active');
        }

        async function downloadTransaction(trx) {
            if (!trx.invoice_id) {
                showToast('This transaction has no associated invoice to download.', 'warning');
                return;
            }

            const token = localStorage.getItem('companyToken');
            try {
                const res = await fetch(`/api/company/sales-invoices/${trx.invoice_id}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (res.ok) {
                    const data = await res.json();
                    printDocument(data, 'SALES', data.payment_method || '....................');
                } else {
                    showToast('Could not find invoice details for this transaction.', 'error');
                }
            } catch (e) {
                console.error('Download error:', e);
                showToast('Error generating PDF.', 'error');
            }
        }

        function debouncedPortalSearch(name) {
            clearTimeout(portalSearchTimer[name]);
            portalSearchTimer[name] = setTimeout(() => loadPortalTab(name, 1), 250);
        }
        function filterProformaTable() { debouncedPortalSearch('proforma'); }
        function filterTransactionsTable() { debouncedPortalSearch('transactions'); }

        // Links such as company-portal#quick-sale open that tab; the old settings tab now lives with the profile
        const openLinkedTab = () => {
            const wanted = location.hash.slice(1);
            if (wanted) document.querySelector(`.nav-item[data-tab="${wanted}"]`)?.click();
        };
        window.addEventListener('hashchange', openLinkedTab);
        if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', openLinkedTab); else openLinkedTab();
