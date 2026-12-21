        function toggleSidebar() {
            document.querySelector('.sidebar').classList.toggle('active');
            document.querySelector('.overlay').classList.toggle('active');
        }

        document.addEventListener('DOMContentLoaded', checkAuth);

        async function checkAuth() {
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
                
                loadSalesData();
            } catch (error) {
                window.location.href = '/login';
            }
        }

        let allSalesTxns = [];
        const chartInstances = {};

        // The period the selector shows, as a from / to query for the server ('all' asks for everything)
        function salesRangeQuery(mode) {
            if (mode === 'all') return '';
            const now = new Date();
            const from = new Date(now);
            if (mode === '7') from.setDate(now.getDate() - 6);
            else if (mode === '30') from.setDate(now.getDate() - 29);
            else if (mode === 'month') from.setDate(1);
            const iso = d => `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
            return `?from=${iso(from)}&to=${iso(now)}`;
        }
        let salesRangeBound = false;

        // The page's totals, series and breakdowns are worked out on the server for the chosen period
        let salesAgg = null;
        async function loadSalesData() {
            try {
                const token = localStorage.getItem('authToken');
                const query = salesRangeQuery(document.getElementById('salesRange')?.value || '30');
                const res = await fetch('/api/sales/analytics' + (query ? query + '&' : '?') + 'exclude_returns=1', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (!res.ok) throw new Error(`HTTP ${res.status}`);
                salesAgg = await res.json();
            } catch (e) {
                console.error("Error loading sales analytics:", e);
                salesAgg = null;
            }
            renderSalesAnalytics();
            if (!salesRangeBound) { salesRangeBound = true; document.getElementById('salesRange')?.addEventListener('change', loadSalesData); }
        }

        function renderSalesAnalytics() {
            const mode = document.getElementById('salesRange')?.value || '30';
            const agg = salesAgg || { count: 0, revenue: 0, daily: [], products: [], payments: [] };
            const totalRev = Number(agg.revenue || 0);
            const count = Number(agg.count || 0);
            document.getElementById('kRev').textContent = formatCurrency(totalRev);
            document.getElementById('kCount').textContent = count.toLocaleString();
            document.getElementById('kAvg').textContent = formatCurrency(count ? totalRev / count : 0);

            const daysCount = mode === '7' ? 7 : 14;
            const daysList = [...Array(daysCount)].map((_, i) => {
                const d = new Date();
                d.setDate(d.getDate() - i);
                return d;
            }).reverse();
            const isoDay = d => `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
            const revenueByDay = Object.fromEntries((agg.daily || []).map(d => [String(d.day).slice(0, 10), Number(d.revenue || 0)]));
            const salesData = daysList.map(d => revenueByDay[isoDay(d)] || 0);

            const productStats = {};
            const productUnits = {};
            (agg.products || []).forEach(p => {
                productStats[p.name] = Number(p.revenue || 0);
                productUnits[p.name] = Number(p.qty || 0);
            });
            const sortedProducts = Object.entries(productStats).sort((a, b) => b[1] - a[1]);
            const topProducts = sortedProducts.slice(0, 5);

            const payments = { 'Cash': 0, 'MoMo': 0, 'Card': 0, 'Credit': 0 };
            (agg.payments || []).forEach(part => {
                const method = String(part.method || 'Cash').toLowerCase();
                const n = Number(part.count || 0);
                if (method === 'momo' || method.includes('mobile')) payments['MoMo'] += n;
                else if (method === 'card') payments['Card'] += n;
                else if (method === 'credit') payments['Credit'] += n;
                else payments['Cash'] += n;
            });

            const topMethod = Object.entries(payments).sort((a, b) => b[1] - a[1])[0];
            document.getElementById('kTopMethod').textContent = topMethod && topMethod[1] > 0 ? `${topMethod[0]} (${topMethod[1]})` : 'No sales';

            const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
            const tbody = document.getElementById('topProductsBody');
            if (tbody) {
                tbody.innerHTML = sortedProducts.slice(0, 10).map(([name, rev]) => {
                    const share = totalRev > 0 ? ((rev / totalRev) * 100).toFixed(1) + '%' : '0.0%';
                    return `<tr><td style="font-weight:700">${esc(name)}</td><td style="text-align:right">${(productUnits[name] || 0).toLocaleString()}</td><td style="text-align:right">${formatCurrency(rev)}</td><td style="text-align:right">${share}</td></tr>`;
                }).join('') || '<tr><td colspan="4" style="text-align:center;color:#5d6270;padding:18px">No sales in selected period.</td></tr>';
            }

            Object.values(chartInstances).forEach(c => c?.destroy());

            chartInstances.trend = new Chart(document.getElementById('salesTrendChart'), {
                type: 'line',
                data: {
                    labels: daysList.map(d => d.toLocaleDateString([], { month: 'short', day: 'numeric' })),
                    datasets: [{
                        label: 'Revenue',
                        data: salesData,
                        borderColor: '#182888',
                        backgroundColor: 'rgba(24, 40, 136, 0.08)',
                        fill: true,
                        tension: 0.35,
                        pointRadius: 3
                    }]
                },
                options: { responsive: true }
            });

            chartInstances.cat = new Chart(document.getElementById('categoryChart'), {
                type: 'doughnut',
                data: {
                    labels: topProducts.length ? topProducts.map(p => p[0]) : ['No sales'],
                    datasets: [{
                        label: 'Revenue',
                        data: topProducts.length ? topProducts.map(p => p[1]) : [1],
                        backgroundColor: topProducts.length ? ['#182888', '#0d7441', '#1d4ed8', '#8a5200', '#6d28d9'] : ['#e2e4e9']
                    }]
                },
                options: { responsive: true, maintainAspectRatio: false, plugins: { legend: { position: 'bottom' } } }
            });

            chartInstances.pay = new Chart(document.getElementById('paymentChart'), {
                type: 'doughnut',
                data: {
                    labels: Object.keys(payments),
                    datasets: [{
                        label: 'Transactions',
                        data: Object.values(payments),
                        backgroundColor: ['#0d7441', '#e0b400', '#1d4ed8', '#6d28d9']
                    }]
                },
                options: { responsive: true, maintainAspectRatio: false, plugins: { legend: { position: 'bottom' } } }
            });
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
