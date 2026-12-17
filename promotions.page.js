        function toggleSidebar() {
            document.querySelector('.sidebar').classList.toggle('active');
            document.querySelector('.overlay').classList.toggle('active');
        }

        document.addEventListener('DOMContentLoaded', checkAuth);

        let allPromotions = [];
        let filteredPromotions = [];
        let promoPage = 1;
        let promoRows = 10;

        function showNotification(message, type = 'success') {
            const notif = document.getElementById('notification');
            notif.textContent = message;
            notif.className = `notification show ${type}`;
            setTimeout(() => { notif.className = 'notification'; }, 3000);
        }

        let onConfirmCallback = null;
        function showConfirmation(title, text, onConfirm) {
            document.getElementById('confirmTitle').textContent = title;
            document.getElementById('confirmText').textContent = text;
            onConfirmCallback = onConfirm;
            document.getElementById('confirmModal').classList.add('active');
        }

        function closeConfirmModal() {
            document.getElementById('confirmModal').classList.remove('active');
            onConfirmCallback = null;
        }

        document.getElementById('confirmActionBtn').onclick = () => {
            if (onConfirmCallback) onConfirmCallback();
            closeConfirmModal();
        };

        async function checkAuth() {
            // Immediate UI update from session storage
            const userStr = localStorage.getItem('currentUser');
            if (userStr) {
                const user = JSON.parse(userStr);
                document.getElementById('userName').textContent = user.name || 'User';
                const _roleLabel = user.role === 'manager' ? 'Store Manager' : (user.role === 'admin' ? 'Administrator' : (user.role || 'Staff'));
                const _branchLabel = user.store_location ? ` · ${user.store_location}` : '';
                document.getElementById('userRole').textContent = _roleLabel + _branchLabel;
            }

            try {
                const token = localStorage.getItem('authToken');
                const response = await fetch('/api/session', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (!response.ok) throw new Error('Not authenticated');
                const data = await response.json();
                const user = data.user;

                document.getElementById('userName').textContent = user.name || 'User';
                const _roleLabel = user.role === 'manager' ? 'Store Manager' : (user.role === 'admin' ? 'Administrator' : (user.role || 'Staff'));
                const _branchLabel = user.store_location ? ` · ${user.store_location}` : '';
                document.getElementById('userRole').textContent = _roleLabel + _branchLabel;
                
                loadPromotions();
            } catch (error) {
                window.location.href = '/login';
            }
        }

        async function loadPromotions() {
            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch('/api/promotions', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                allPromotions = await res.json();
                filteredPromotions = [...allPromotions];
                renderPromoTable();
            } catch (err) {
                console.error(err);
                document.getElementById('promoTable').innerHTML = '<tr><td colspan="5" style="text-align:center; color:red;">Error loading data</td></tr>';
            }
        }

        function renderPromoTable() {
            const totalDisc = allPromotions.reduce((s, p) => s + (parseFloat(p.total_discounted) || 0), 0);
            const rates = allPromotions.map(p => parseFloat(p.discount_percentage) || 0);
            const maxRate = rates.length ? Math.max(...rates) : 0;
            const avgRate = rates.length ? rates.reduce((a, b) => a + b, 0) / rates.length : 0;
            if (document.getElementById('pTotalDisc')) document.getElementById('pTotalDisc').textContent = formatCurrency(totalDisc);
            if (document.getElementById('pCount')) document.getElementById('pCount').textContent = allPromotions.length.toLocaleString();
            if (document.getElementById('pMax')) document.getElementById('pMax').textContent = `${maxRate.toFixed(0)}%`;
            if (document.getElementById('pAvg')) document.getElementById('pAvg').textContent = `${avgRate.toFixed(1)}%`;

            const tbody = document.getElementById('promoTable');
            const start = (promoPage - 1) * promoRows;
            const end = start + promoRows;
            const pageData = filteredPromotions.slice(start, end);

            if (pageData.length === 0) {
                tbody.innerHTML = '<tr><td colspan="5" style="text-align:center; padding:20px; color:#5f6470;">No active promotions</td></tr>';
            } else {
                tbody.innerHTML = pageData.map(p => `
                        <tr>
                            <td data-label="Code" style="font-weight:800; color:var(--primary-color);">${p.code}</td>
                            <td data-label="Discount" style="text-align:right;font-weight:700">${p.discount_percentage}%</td>
                            <td data-label="Total Discounted" style="text-align:right">${formatCurrency(p.total_discounted || 0)}</td>
                            <td data-label="Created">${new Date(p.created_at).toLocaleDateString()}</td>
                            <td data-label="Action" style="text-align:right">
                                <button class="btn-delete" onclick="deletePromotion('${p.code}')" title="Delete" style="padding:4px 10px;border:1px solid #e2e4e9;border-radius:8px;font-size:12.5px;font-weight:700">
                                    Remove
                                </button>
                            </td>
                        </tr>`).join('');
            }
            updatePromoPagination();
        }

        function filterPromotions() {
            const query = document.getElementById('promoSearch').value.toLowerCase();
            filteredPromotions = allPromotions.filter(p => p.code.toLowerCase().includes(query));
            promoPage = 1;
            renderPromoTable();
        }

        function changePromoPage(delta) {
            promoPage += delta;
            renderPromoTable();
        }

        function changePromoRows() {
            promoRows = parseInt(document.getElementById('promoRowsPerPage').value);
            promoPage = 1;
            renderPromoTable();
        }

        function updatePromoPagination() {
            const totalItems = filteredPromotions.length;
            const totalPages = Math.ceil(totalItems / promoRows) || 1;
            
            document.getElementById('promoPageInfo').textContent = `Page ${promoPage} of ${totalPages}`;
            document.getElementById('btnPromoPrev').disabled = promoPage === 1;
            document.getElementById('btnPromoNext').disabled = promoPage === totalPages;
        }

        async function addPromotion() {
            const code = document.getElementById('newCode').value.trim().toUpperCase();
            const discount = document.getElementById('newDiscount').value;

            if (!code || !discount) return alert("Please fill all fields");

            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch('/api/promotions', {
                    method: 'POST',
                    headers: { 
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify({ code, discount })
                });

                if (res.ok) {
                    document.getElementById('newCode').value = '';
                    document.getElementById('newDiscount').value = '';
                    loadPromotions();
                } else {
                    const errorData = await res.json();
                    alert(errorData.message || "Error adding promotion (Code might already exist)");
                }
            } catch (err) { console.error(err); }
        }

        async function deletePromotion(code) {
            showConfirmation(
                'Delete Promotion?',
                `Are you sure you want to delete promo code: ${code}?`,
                async () => {
                    try {
                        const token = localStorage.getItem('authToken');
                        const res = await fetch(`/api/promotions/${code}`, { 
                            method: 'DELETE',
                            headers: { 'Authorization': `Bearer ${token}` }
                        });
                        if (res.ok) {
                            loadPromotions();
                            showNotification('Promotion deleted successfully', 'success');
                        } else {
                            showNotification('Error deleting promotion', 'error');
                        }
                    } catch (err) { console.error(err); showNotification('Server error', 'error'); }
                }
            );
        }

        async function logout() {
            if (window.authGuard && typeof window.authGuard.logout === 'function') {
                return window.authGuard.logout();
            }
            try {
                const token = localStorage.getItem('authToken');
                if (token) {
                    await fetch('/api/logout', { 
                        method: 'POST',
                        headers: { 'Authorization': `Bearer ${token}` }
                    }).catch(() => {});
                }
            } catch (e) {
                console.error(e);
            } finally {
                localStorage.clear();
                sessionStorage.clear();
                window.location.replace('/login?logout=true');
            }
        }
