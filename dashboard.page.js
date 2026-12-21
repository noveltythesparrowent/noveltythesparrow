        function toggleSidebar() {
            document.querySelector('.sidebar').classList.toggle('active');
            document.querySelector('.overlay').classList.toggle('active');
        }

        // Check authentication and load data
        async function checkAuth() {
            // Immediate UI update from session storage to prevent "..." flash
            const userStr = localStorage.getItem('currentUser');
            if (userStr) {
                const user = JSON.parse(userStr);
                document.getElementById('userName').textContent = user.name || 'User';
                const roleLabel = user.role === 'manager' ? 'Store Manager' : (user.role === 'admin' ? 'Administrator' : (user.role || 'Staff'));
                const branchLabel = user.store_location ? ` · ${user.store_location}` : '';
                document.getElementById('userRole').textContent = roleLabel + branchLabel;
            }

            const loadingIndicator = document.getElementById('loadingIndicator');
            const errorMessage = document.getElementById('errorMessage');

            try {
                loadingIndicator.style.display = 'block';
                errorMessage.style.display = 'none';

                const token = localStorage.getItem('authToken');
                if (!token) throw new Error('No auth token found');

                const response = await fetch('/api/session', {
                    headers: {
                        'Authorization': `Bearer ${token}`,
                        'Content-Type': 'application/json'
                    }
                });

                if (!response.ok) {
                    throw new Error('Not authenticated');
                }

                const data = await response.json();
                // Always refresh localStorage with the latest server data (clears stale values like old store names)
                if (data.user) localStorage.setItem('currentUser', JSON.stringify(data.user));
                initDashboard(data.user);
            } catch (error) {
                console.error('Auth check failed:', error);
                window.location.href = '/login';
            } finally {
                loadingIndicator.style.display = 'none';
            }
        }

        function initDashboard(user) {
            const userRole = user.role ? user.role.toLowerCase() : '';
            // Verify admin or manager role
            if (userRole !== 'admin' && userRole !== 'manager') {
                if (userRole === 'cashier' || userRole === 'teller') { checkShiftAndRedirect(); } else {
                    window.location.href = '/login';
                }
                return;
            }

            // Update UI with user info
            document.getElementById('userName').textContent = user.name || (user.role === 'manager' ? 'Manager' : 'Admin');
            const roleLabel = user.role === 'manager' ? 'Store Manager' : 'Administrator';
            const branchLabel = user.store_location ? ` · ${user.store_location}` : '';
            document.getElementById('userRole').textContent = roleLabel + branchLabel;

            // Load dashboard data
            loadDashboardData();
        }

        async function checkShiftAndRedirect() {
            const token = localStorage.getItem('authToken');
            try {
                const res = await fetch('/api/shifts/active', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (res.ok) {
                    const shiftData = await res.json();
                    if (shiftData.active) {
                        window.location.href = 'pos';
                    } else {
                        window.location.href = 'open-shift';
                    }
                } else {
                    window.location.href = 'open-shift';
                }
            } catch (e) {
                window.location.href = 'open-shift';
            }
        }

        async function loadDashboardData() {
            const loadingIndicator = document.getElementById('loadingIndicator');
            const errorMessage = document.getElementById('errorMessage');

            try {
                loadingIndicator.style.display = 'block';
                errorMessage.style.display = 'none';

                const token = localStorage.getItem('authToken');
                if (!token) return;

                const response = await fetch('/api/dashboard', {
                    headers: {
                        'Authorization': `Bearer ${token}`,
                        'Content-Type': 'application/json'
                    }
                });

                if (!response.ok) {
                    throw new Error('Failed to load dashboard data');
                }

                const data = await response.json();
                updateDashboardUI(data);

            } catch (error) {
                console.error('Error loading dashboard:', error);
                errorMessage.textContent = 'Failed to load dashboard data. Please try again.';
                errorMessage.style.display = 'block';
            } finally {
                loadingIndicator.style.display = 'none';
            }
        }

        function updateDashboardUI(data) {
            const { stats, recentTransactions, cashierStats, branch } = data;

            // Update header with branch info
            if (branch) {
                document.querySelector('.header-title p').textContent = `Overview for: ${branch}`;
            }
            // Update stats cards
            const totalSalesVal = Number(stats.totalSales || 0);
            const totalTxnsVal = Number(stats.totalTransactions || 0);
            document.getElementById('totalSales').textContent = formatCurrency(totalSalesVal);
            document.getElementById('totalTxns').textContent = totalTxnsVal.toLocaleString();
            const avgEl = document.getElementById('avgBasket');
            if (avgEl) avgEl.textContent = formatCurrency(totalTxnsVal > 0 ? totalSalesVal / totalTxnsVal : 0);
            document.getElementById('lowStock').textContent = Number(stats.lowStockCount || 0).toLocaleString();
            document.getElementById('outOfStock').textContent = Number(stats.outOfStockCount || 0).toLocaleString();
            const cashierCountEl = document.getElementById('activeCashiersCount');
            if (cashierCountEl) cashierCountEl.textContent = (cashierStats ? cashierStats.length : 0).toLocaleString();

            // Show Low Stock / Out of Stock Alert if needed and not dismissed
            const totalAlert = stats.lowStockCount + (stats.outOfStockCount || 0);
            if (totalAlert > 0 && !localStorage.getItem('lowStockAlertDismissed')) {
                const msg = `Warning: There are <strong style="color: #182888;">${stats.outOfStockCount || 0}</strong> empty items and <strong style="color: #f57f17;">${stats.lowStockCount}</strong> low items.`;
                document.getElementById('lowStockMsg').innerHTML = msg;
                document.getElementById('lowStockModal').style.display = 'flex';
            }

            // Update cashier stats
            const cashierBody = document.getElementById('cashierStatsBody');
            if (cashierStats && cashierStats.length > 0) {
                cashierBody.innerHTML = cashierStats.map(cashier => `
                    <tr>
                        <td data-label="Cashier">${cashier.cashier || 'Unknown'}</td>
                        <td data-label="Transactions">${cashier.transaction_count || 0}</td>
                        <td data-label="Total Sales">${formatCurrency(cashier.total_sales || 0)}</td>
                    </tr>
                `).join('');
            } else {
                cashierBody.innerHTML = '<tr><td colspan="3">No transaction data available</td></tr>';
            }

            // Update recent transactions
            const tbody = document.getElementById('recentTxnBody');
            if (recentTransactions && recentTransactions.length > 0) {
                tbody.innerHTML = recentTransactions.map(txn => {
                    const date = new Date(txn.created_at);
                    const timeStr = date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });

                    return `
                        <tr>
                            <td data-label="ID">#${(txn.receipt_number || txn.id || '---').toString().slice(-6)}</td>
                            <td data-label="Location">${txn.store_location || 'N/A'}</td>
                            <td data-label="Customer">${txn.customer_name || 'Walk-in Customer'}</td>
                            <td data-label="Amount">${formatCurrency(txn.total_amount || 0)}</td>
                            <td data-label="Status"><span class="status ${txn.status || 'completed'}">${txn.status || 'Completed'}</span></td>
                            <td data-label="Time">${timeStr}</td>
                        </tr>
                    `;
                }).join('');
            } else {
                tbody.innerHTML = '<tr><td colspan="6">No recent transactions</td></tr>';
            }
        }

        function closeLowStockAlert() {
            document.getElementById('lowStockModal').style.display = 'none';
            localStorage.setItem('lowStockAlertDismissed', 'true');
        }

        // Logout function
        async function logout() {
            if (window.authGuard && typeof window.authGuard.logout === 'function') {
                return window.authGuard.logout();
            }
            try {
                const token = localStorage.getItem('authToken');
                if (token) {
                    await fetch('/api/logout', {
                        method: 'POST',
                        headers: {
                            'Authorization': `Bearer ${token}`,
                            'Content-Type': 'application/json'
                        }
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

        // Initialize the dashboard when the page loads
        document.addEventListener('DOMContentLoaded', checkAuth);
