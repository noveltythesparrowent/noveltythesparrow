        function toggleSidebar() {
            document.querySelector('.sidebar').classList.toggle('active');
            document.querySelector('.overlay').classList.toggle('active');
        }

        document.addEventListener('DOMContentLoaded', () => {
            
            // Load settings to get VAT rate for calculations
            const token = localStorage.getItem('authToken');
            fetch('/api/settings', { headers: { 'Authorization': `Bearer ${token}` } })
                .then(res => res.ok ? res.json() : null)
                .then(settings => {
                    if (settings && settings.vat_rate) {
                        currentVatRate = parseFloat(settings.vat_rate) / 100;
                    }
                })
                .catch(e => console.error("Could not load settings for VAT rate:", e));

            
            try {
                const userStr = localStorage.getItem('currentUser');
                if (userStr) {
                    const user = JSON.parse(userStr);
                    if(document.getElementById('userName')) document.getElementById('userName').textContent = user.name || user.fullName || 'User';
                    if(document.getElementById('userRole')) {
                        const _roleLabel = user.role === 'manager' ? 'Store Manager' : (user.role === 'admin' ? 'Administrator' : (user.role || 'Staff'));
                        const _branchLabel = user.store_location ? ` · ${user.store_location}` : '';
                        document.getElementById('userRole').textContent = _roleLabel + _branchLabel;
                    }
                }
            } catch (e) { console.error(e); }

            // Load clients if on clients tab (though default is overview)
            if(document.getElementById('tab-clients').classList.contains('active')) loadCustomers();
        });

        function switchTab(tabId) {
            document.querySelectorAll('.tab-content').forEach(el => el.classList.remove('active'));
            document.getElementById('tab-' + tabId).classList.add('active');
            
            if (tabId === 'clients') loadCustomers();
            if (tabId === 'auth') loadAuthCode();
        }

        function showNotification(message, type = 'success') {
            const notif = document.getElementById('notification');
            notif.textContent = message;
            notif.className = `notification show ${type}`;
            setTimeout(() => {
                notif.className = 'notification';
            }, 3000);
        }

        let allCustomers = [];
        let filteredCustomers = [];
        let currentPage = 1;
        let rowsPerPage = 10;
        let currentVatRate = 0.125; // Default VAT rate, will be updated from settings

        let totalCustomers = 0;
        let loadSeq = 0;
        let searchTimer = null;

        // Loads one page of credit clients from the server, for the current search, filter and page
        async function loadCustomers() {
            const seq = ++loadSeq;
            const token = localStorage.getItem('authToken');
            const q = document.getElementById('clientSearch')?.value.trim() || '';
            const filter = document.getElementById('clientFilter')?.value || 'all';
            const qs = new URLSearchParams({ q, filter, page: currentPage, limit: rowsPerPage });
            try {
                const res = await fetch('/api/customers/page?' + qs.toString(), { headers: { 'Authorization': `Bearer ${token}` } });
                if (!res.ok) throw new Error('Could not load clients');
                const data = await res.json();
                if (seq !== loadSeq) return; // a newer search has started
                allCustomers = data.rows;
                totalCustomers = data.total;
                currentPage = data.page;
                renderTable();
            } catch(e) { console.error(e); }
        }

        // A new search or filter starts again from page 1; typing waits briefly so each key does not fire a request
        function filterCustomers() {
            clearTimeout(searchTimer);
            searchTimer = setTimeout(() => { currentPage = 1; loadCustomers(); }, 250);
        }

        function renderTable() {
            const tbody = document.getElementById('customerTable');
            
            const start = (currentPage - 1) * rowsPerPage;
            const end = start + rowsPerPage;
            const paginatedCustomers = allCustomers;

            if(paginatedCustomers.length === 0) {
                tbody.innerHTML = '<tr><td colspan="7" style="text-align:center; padding:20px;">No credit clients found.</td></tr>';
                return;
            }

            tbody.innerHTML = paginatedCustomers.map(c => {
                const balance = parseFloat(c.current_balance);
                const limit = parseFloat(c.credit_limit);
                const available = limit - balance;
                const balanceClass = balance > 0 ? 'balance-positive' : 'balance-zero';
                const status = c.status || 'Active';
                const statusClass = (status === 'Pending' || status === 'Inactive') ? 'status-pending' : 'status-active';
                const isDisabled = (status === 'Pending' || status === 'Inactive') ? 'disabled style="opacity:0.5; cursor:not-allowed;"' : '';

                return `
                    <tr>
                        <td data-label="Client">
                            <div style="text-align:right;">
                                <div style="font-weight: 600; color: #1e293b; font-size: 15px;">${c.name}</div>
                                <div style="font-size: 12px; color: #5f6470; margin-top: 2px;">${c.email || 'No email linked'}</div>
                            </div>
                        </td>
                        <td data-label="Contact" style="font-family: 'Courier New', monospace; letter-spacing: -0.5px;">${c.phone || '-'}</td>
                        <td data-label="Credit Limit"><span style="background: #f1f5f9; padding: 4px 8px; border-radius: 6px; font-weight: 600; color: #475569;">${formatCurrency(limit)}</span></td>
                        <td data-label="Current Debt"><span class="${balanceClass}">${formatCurrency(balance)}</span></td>
                        <td data-label="Available"><span style="color: #059669; font-weight: 700;">${formatCurrency(available)}</span></td>
                        <td data-label="Status"><span class="status-badge ${statusClass}">${status}</span></td>
                        <td data-label="Actions">
                            <button onclick="openViewModal(${c.id})" class="btn-icon" style="background: #f1f5f9; color: #475569; width: auto; padding: 0 15px; font-weight: 600; font-size: 13px; height: 36px;">
                                <i class="fas fa-eye" style="margin-right: 8px;"></i> View
                            </button>
                        </td>
                    </tr>
                `;
            }).join('');
            updatePaginationControls();
        }

        function changeRowsPerPage() {
            rowsPerPage = parseInt(document.getElementById('rowsPerPage').value);
            currentPage = 1;
            loadCustomers();
        }

        function changePage(delta) {
            currentPage = Math.max(1, currentPage + delta);
            loadCustomers();
        }

        function updatePaginationControls() {
            const totalItems = totalCustomers;
            const totalPages = Math.ceil(totalItems / rowsPerPage) || 1;
            
            document.getElementById('pageInfo').textContent = `Page ${currentPage} of ${totalPages}`;
            document.getElementById('btnPrev').disabled = currentPage === 1;
            document.getElementById('btnNext').disabled = currentPage >= totalPages;
        }

        function openAddModal() { document.getElementById('addModal').classList.add('active'); }
        function closeModal(id) { document.getElementById(id).classList.remove('active'); }

        function openViewModal(id) {
            const customer = allCustomers.find(c => c.id === id);
            if (!customer) return;

            const limit = parseFloat(customer.credit_limit);
            const balance = parseFloat(customer.current_balance);
            const available = limit - balance;
            const status = customer.status || 'Active';
            const isDisabled = (status === 'Pending' || status === 'Inactive');

            // Populate Modal
            document.getElementById('viewClientName').textContent = customer.name;
            document.getElementById('viewClientPhone').textContent = customer.phone || 'N/A';
            document.getElementById('viewClientEmail').textContent = customer.email || 'N/A';
            document.getElementById('viewClientLimit').textContent = formatCurrency(limit);
            document.getElementById('viewClientDebt').textContent = formatCurrency(balance);
            document.getElementById('viewClientAvailable').textContent = formatCurrency(available);

            // Wire up buttons
            const payBtn = document.getElementById('viewBtnPay');
            payBtn.onclick = () => { closeModal('viewClientModal'); openPayModal(customer.id, customer.name); };
            payBtn.disabled = isDisabled;
            payBtn.style.opacity = isDisabled ? 0.5 : 1;
            payBtn.style.cursor = isDisabled ? 'not-allowed' : 'pointer';

            const limitBtn = document.getElementById('viewBtnLimit');
            limitBtn.onclick = () => { closeModal('viewClientModal'); openLimitModal(customer.id, customer.name, limit); };
            limitBtn.disabled = isDisabled;
            limitBtn.style.opacity = isDisabled ? 0.5 : 1;
            limitBtn.style.cursor = isDisabled ? 'not-allowed' : 'pointer';

            const stmtBtn = document.getElementById('viewBtnStmt');
            stmtBtn.onclick = () => { closeModal('viewClientModal'); openStatementModal(customer.id, customer.name); };

            const delBtn = document.getElementById('viewBtnDel');
            delBtn.onclick = () => { closeModal('viewClientModal'); deleteCustomer(customer.id); };

            // Show modal
            document.getElementById('viewClientModal').classList.add('active');
        }


        async function saveCustomer(e) {
            e.preventDefault();
            const data = {
                name: document.getElementById('cName').value,
                phone: document.getElementById('cPhone').value,
                email: document.getElementById('cEmail').value,
                creditLimit: document.getElementById('cLimit').value,
                status: 'Pending'
            };
            const token = localStorage.getItem('authToken');
            try {
                const res = await fetch('/api/customers', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${token}` },
                    body: JSON.stringify(data)
                });
                if (res.ok) {
                    closeModal('addModal');
                    loadCustomers();
                    showNotification('Client added. Status: Inactive (Pending Approval).', 'success');
                    e.target.reset();
                } else {
                    const errData = await res.json();
                    console.error('Error adding client:', errData);
                    showNotification(errData.message || 'Error adding client', 'error');
                }
            } catch (e) { showNotification('Server error', 'error'); }
        }

        function openPayModal(id, name) {
            document.getElementById('payCustomerId').value = id;
            document.getElementById('payCustomerName').textContent = `Receiving payment from: ${name}`;
            document.getElementById('payModal').classList.add('active');
        }

        async function processPayment(e) {
            e.preventDefault();
            const id = document.getElementById('payCustomerId').value;
            const amount = document.getElementById('payAmount').value;
            const token = localStorage.getItem('authToken');
            
            try {
                const res = await fetch(`/api/customers/${id}/payment`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${token}` },
                    body: JSON.stringify({ amount })
                });
                if (res.ok) {
                    closeModal('payModal');
                    loadCustomers();
                    showNotification('Payment recorded successfully', 'success');
                    document.getElementById('payAmount').value = '';
                } else showNotification('Error recording payment', 'error');
            } catch (e) { showNotification('Server error', 'error'); }
        }

        function openLimitModal(id, name, currentLimit) {
            document.getElementById('limitCustomerId').value = id;
            document.getElementById('limitCustomerName').textContent = `Client: ${name}`;
            document.getElementById('currentLimitDisplay').textContent = formatCurrency(currentLimit);
            document.getElementById('newLimit').value = currentLimit;
            document.getElementById('increaseLimitModal').classList.add('active');
        }

        async function updateLimit(e) {
            e.preventDefault();
            const id = document.getElementById('limitCustomerId').value;
            const newLimit = document.getElementById('newLimit').value;
            const token = localStorage.getItem('authToken');
            
            try {
                const res = await fetch(`/api/customers/${id}`, {
                    method: 'PUT',
                    headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${token}` },
                    body: JSON.stringify({ creditLimit: newLimit })
                });

                if (res.ok) {
                    const data = await res.json();
                    closeModal('increaseLimitModal');
                    loadCustomers();
                    showNotification(data.message || 'Credit limit updated successfully', 'success');
                } else {
                    const err = await res.json();
                    showNotification(err.message || 'Error updating limit', 'error');
                }
            } catch (e) { showNotification('Server error', 'error'); }
        }

        function openStatementModal(id, name) {
            document.getElementById('stmtCustomerId').value = id;
            document.getElementById('stmtCustomerName').textContent = `Client: ${name}`;
            // Default to current month
            const now = new Date();
            const monthStr = now.toISOString().slice(0, 7); // YYYY-MM
            document.getElementById('stmtMonth').value = monthStr;
            document.getElementById('statementModal').classList.add('active');
        }

        async function generateStatementData() {
            const id = document.getElementById('stmtCustomerId').value;
            const monthVal = document.getElementById('stmtMonth').value; // YYYY-MM
            const [year, month] = monthVal.split('-').map(Number);
            
            const token = localStorage.getItem('authToken');

            // 1. Fetch All Transactions
            const pad = n => String(n).padStart(2, '0');
            const lastDay = new Date(year, month, 0).getDate();
            const res = await fetch(`/transactions/all?customer_id=${encodeURIComponent(id)}&from=${year}-${pad(month)}-01&to=${year}-${pad(month)}-${pad(lastDay)}`, {
                headers: { 'Authorization': `Bearer ${token}` }
            });
            
            if (!res.ok) throw new Error("Failed to fetch transactions");
            
            const allTxns = await res.json();
            
            // 2. Filter for Customer and Month
            const customerTxns = allTxns.filter(t => {
                if (t.customer_id != id) return false;
                const d = new Date(t.created_at || t.date);
                return d.getMonth() + 1 === month && d.getFullYear() === year;
            });

            // 3. Fetch Customer Details
            const custRes = await fetch(`/api/customers/${id}`, { headers: { 'Authorization': `Bearer ${token}` } });
            const customer = await custRes.json();

            return { customer, customerTxns, monthVal };
        }

        function createStatementPDF(customer, customerTxns) {
            const { jsPDF } = window.jspdf;
            const doc = new jsPDF();

            // Header
            doc.setFontSize(16);
            doc.text("CUSTOMER STATEMENT", 14, 20);
            doc.setFontSize(10);
            doc.text(`Statement Date: ${new Date().toLocaleDateString()}`, 14, 28);

            // Account Details
            doc.setFontSize(12);
            doc.text("ACCOUNT DETAILS", 14, 40);
            doc.setFontSize(10);
            doc.text(`Customer Name: ${customer.name}`, 14, 46);
            doc.text(`Phone Number: ${customer.phone || '-'}`, 14, 52);
            
            // Account Summary
            doc.text("ACCOUNT SUMMARY", 120, 40);
            doc.text(`Credit Limit: GHS ${parseFloat(customer.credit_limit).toFixed(2)}`, 120, 46);
            doc.text(`Amount Owed: GHS ${parseFloat(customer.current_balance).toFixed(2)}`, 120, 52);
            doc.text(`Available Credit: GHS ${(customer.credit_limit - customer.current_balance).toFixed(2)}`, 120, 58);

            // Purchases Table
            const tableData = [];
            let periodTotal = 0;
            
            // Get VAT rate from settings (default 0)
            const vatRate = 0; // Frontend uses 0 as server handles VAT calculation

            customerTxns.forEach(t => {
                const date = new Date(t.created_at || t.date).toLocaleDateString();
                const txnTotal = parseFloat(t.total_amount || t.total || 0);
                
                let items = t.items;
                if (typeof items === 'string') {
                    try { items = JSON.parse(items); } catch(e) { items = []; }
                }
                
                // Calculate item sum to determine tax ratio
                let itemSum = 0;
                if (items && Array.isArray(items)) {
                    itemSum = items.reduce((sum, i) => sum + (parseFloat(i.price) * parseFloat(i.qty)), 0);
                }
                const ratio = (itemSum > 0 && txnTotal > 0) ? (txnTotal / itemSum) : 1;

                if (items && Array.isArray(items)) {
                    items.forEach(item => {
                        const qty = parseFloat(item.qty);
                        const price = parseFloat(item.price);
                        const subtotal = qty * price * ratio;
                        const taxAmount = subtotal * (vatRate / 100);
                        const itemTotal = subtotal + taxAmount;
                        tableData.push([
                            date, 
                            item.name, 
                            qty, 
                            vatRate > 0 ? `GHS ${taxAmount.toFixed(2)}` : '-',
                            `GHS ${itemTotal.toFixed(2)}`
                        ]);
                        periodTotal += itemTotal;
                    });
                }
            });

            doc.autoTable({
                startY: 70,
                head: [['Date', 'Item Description', 'Qty', 'VAT', 'Amount']],
                body: tableData,
                foot: [['', '', '', 'TOTAL (This Period)', `GHS ${periodTotal.toFixed(2)}`]],
                theme: 'striped'
            });

            return doc;
        }

        async function downloadStatement() {
            showNotification('Generating statement...', 'success');
            try {
                const { customer, customerTxns, monthVal } = await generateStatementData();
                const doc = createStatementPDF(customer, customerTxns);
                doc.save(`Statement_${customer.name.replace(/\s+/g, '_')}_${monthVal}.pdf`);
                closeModal('statementModal');
                showNotification('Statement downloaded successfully', 'success');
            } catch (e) {
                console.error(e);
                showNotification(e.message || 'An error occurred.', 'error');
            }
        }

        async function emailStatement() {
            showNotification('Generating and sending statement...', 'success');
            try {
                const { customer, customerTxns, monthVal } = await generateStatementData();
                const doc = createStatementPDF(customer, customerTxns);
                
                // Convert PDF to Base64
                const pdfBlob = doc.output('blob');
                const reader = new FileReader();
                reader.readAsDataURL(pdfBlob);
                reader.onloadend = async () => {
                    const base64data = reader.result.split(',')[1];
                    const [year, month] = monthVal.split('-').map(Number);
                    const id = customer.id;
                    const token = localStorage.getItem('authToken');

                    const emailRes = await fetch(`/api/customers/${id}/email-statement`, {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${token}` },
                        body: JSON.stringify({ 
                            month, 
                            year,
                            pdfData: base64data, // Send client-generated PDF
                            pdf: base64data // Try alternative key for backend compatibility
                        })
                    });

                    const emailData = await emailRes.json();
                    if (emailRes.ok) {
                        closeModal('statementModal');
                        showNotification(emailData.message || 'Statement emailed successfully', 'success');
                    } else {
                        showNotification(emailData.message || 'Failed to send email', 'error');
                    }
                };
            } catch (e) {
                console.error(e);
                showNotification(e.message || 'An error occurred.', 'error');
            }
        }

        let customerToDeleteId = null;

        function deleteCustomer(id) {
            customerToDeleteId = id;
            document.getElementById('deleteConfirmModal').classList.add('active');
        }

        function closeDeleteConfirmModal() {
            document.getElementById('deleteConfirmModal').classList.remove('active');
            customerToDeleteId = null;
        }

        async function confirmDeleteCustomer() {
            if (!customerToDeleteId) return;
            const token = localStorage.getItem('authToken');
            try {
                const res = await fetch(`/api/customers/${customerToDeleteId}`, {
                    method: 'DELETE',
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if(res.ok) {
                    loadCustomers();
                    closeDeleteConfirmModal();
                    showNotification('Client deleted successfully', 'success');
                }
                else showNotification("Error deleting client", 'error');
            } catch(e) { console.error(e); }
        }

        async function loadAuthCode() {
            const token = localStorage.getItem('authToken');
            try {
                const res = await fetch('/api/settings/auth-code', { headers: { 'Authorization': `Bearer ${token}` } });
                if (res.ok) {
                    const data = await res.json();
                    if (data.credit_auth_code) {
                        updateCodeDisplay(data.credit_auth_code, data.credit_auth_code_expiry);
                    }
                }
            } catch (e) { console.error(e); }
        }

        function generateAuthCode() {
            document.getElementById('generateConfirmModal').classList.add('active');
        }

        function closeGenerateConfirmModal() {
            document.getElementById('generateConfirmModal').classList.remove('active');
        }

        async function confirmGenerateCode() {
            const token = localStorage.getItem('authToken');
            closeGenerateConfirmModal();
            try {
                const res = await fetch('/api/settings/auth-code', { method: 'POST', headers: { 'Authorization': `Bearer ${token}` } });
                if (res.ok) { 
                    const data = await res.json();
                    updateCodeDisplay(data.code, data.expiry);
                    showNotification("New code generated", "success"); 
                } else showNotification("Error generating code", "error");
            } catch (e) { showNotification("Server error", "error"); }
        }

        function updateCodeDisplay(code, expiry) {
            try {
            const container = document.getElementById('activeCodeContainer');
            const codeEl = document.getElementById('displayAuthCode');
            const expiryEl = document.getElementById('displayAuthExpiry');
            
            container.style.display = 'block';
            codeEl.textContent = code;
            
            if (expiry) {
                const expDate = new Date(expiry);
                const now = new Date();
                if (expDate < now) {
                    expiryEl.textContent = "Expired";
                    expiryEl.style.color = "#666";
                    codeEl.style.textDecoration = "line-through";
                    codeEl.style.opacity = "0.5";
                } else {
                    expiryEl.textContent = `Expires: ${expDate.toLocaleString()}`;
                    expiryEl.style.color = "#182888";
                    codeEl.style.textDecoration = "none";
                    codeEl.style.opacity = "1";
                }
            } else {
                expiryEl.textContent = "No expiry set";
            }
            } catch (e) { showNotification("Server error", "error"); }
        }

        async function logout() {
            if (window.authGuard && typeof window.authGuard.logout === 'function') {
                return window.authGuard.logout();
            }
            try {
                const token = localStorage.getItem('authToken');
                if (token) {
                    await fetch('/api/logout', { method: 'POST', headers: { 'Authorization': `Bearer ${token}` } }).catch(() => {});
                }
            } catch(e) {
                console.error(e);
            } finally {
                localStorage.clear();
                sessionStorage.clear();
                window.location.replace('/login?logout=true');
            }
        }
