        function toggleSidebar() {
            document.querySelector('.sidebar')?.classList.toggle('active');
            document.querySelector('.overlay')?.classList.toggle('active');
        }

        function populateForm(settings) {
            if (!settings) return;
            if (settings.store_name !== undefined) document.getElementById('storeName').value = settings.store_name || '';
            if (settings.currency_symbol) document.getElementById('currencySymbol').value = settings.currency_symbol;
            if (settings.vat_rate !== undefined) document.getElementById('vatRate').value = settings.vat_rate || 0;
            if (settings.receipt_footer !== undefined) document.getElementById('receiptFooter').value = settings.receipt_footer || '';
            if (settings.address !== undefined) document.getElementById('address').value = settings.address || '';
            if (settings.tax_id !== undefined && document.getElementById('taxId')) document.getElementById('taxId').value = settings.tax_id || '';
            if (settings.phone !== undefined && document.getElementById('phone')) document.getElementById('phone').value = settings.phone || '';
            if (settings.monthly_target !== undefined && document.getElementById('monthlyTarget')) document.getElementById('monthlyTarget').value = settings.monthly_target || '';
        }

        let currentUserRole = '';

        document.addEventListener('DOMContentLoaded', () => {
            // Populate user info from localStorage safely
            try {
                const userStr = localStorage.getItem('currentUser') || localStorage.getItem('companyUser');
                if (userStr) {
                    const user = JSON.parse(userStr);
                    currentUserRole = (user.role || '').toLowerCase();
                    if (document.getElementById('userName')) document.getElementById('userName').textContent = user.name || user.fullName || 'User';
                    if (document.getElementById('userRole')) {
                        const _roleLabel = user.role === 'manager' ? 'Store Manager' : (user.role === 'admin' ? 'Administrator' : (user.role || 'Staff'));
                        const _branchLabel = user.store_location ? ` · ${user.store_location}` : '';
                        document.getElementById('userRole').textContent = _roleLabel + _branchLabel;
                    }
                }
            } catch (e) { console.error('User parse error:', e); }

            // Monthly Sales Target is strictly for CEO / Admin; hidden in manager profile
            const isCeoOrAdmin = currentUserRole === 'ceo' || currentUserRole === 'admin' || currentUserRole === 'company';
            const targetGroup = document.getElementById('monthlyTargetGroup');
            if (targetGroup) {
                if (!isCeoOrAdmin) {
                    targetGroup.style.display = 'none';
                } else {
                    targetGroup.style.display = 'block';
                }
            }

            // Pre-load from cached posSettings first to eliminate blank flash
            try {
                const cached = localStorage.getItem('posSettings');
                if (cached) populateForm(JSON.parse(cached));
            } catch (e) {}

            // Load fresh settings from API
            const token = localStorage.getItem('authToken') || localStorage.getItem('companyToken');
            fetch('/api/settings', { 
                headers: token ? { 'Authorization': `Bearer ${token}` } : {},
                credentials: 'include'
            })
            .then(res => {
                if (res.ok) return res.json();
                console.warn('Unable to fetch live settings, using local cache');
                return null;
            })
            .then(settings => {
                if (settings) {
                    populateForm(settings);
                    localStorage.setItem('posSettings', JSON.stringify(settings));
                }
            })
            .catch(err => console.error('Error loading settings:', err));
        });

        function showNotification(message, type) {
            const notif = document.getElementById('notification');
            if (!notif) return;
            notif.innerHTML = `<span>${message}</span>`;
            notif.className = `notification show ${type || 'success'}`;
            setTimeout(() => { notif.className = 'notification'; }, 3500);
        }

        async function saveSettings() {
            const btn = document.getElementById('btnSaveSettings');
            const btnText = document.getElementById('btnText');
            const btnSpinner = document.getElementById('btnSpinner');

            const isCeoOrAdmin = currentUserRole === 'ceo' || currentUserRole === 'admin' || currentUserRole === 'company';
            const targetGroup = document.getElementById('monthlyTargetGroup');
            const isTargetVisible = isCeoOrAdmin && targetGroup && targetGroup.style.display !== 'none';

            // Get existing cached target if user is manager so it isn't overwritten
            let existingTarget = 0;
            try {
                const cached = JSON.parse(localStorage.getItem('posSettings') || '{}');
                existingTarget = cached.monthly_target || 0;
            } catch (e) {}

            const settings = {
                storeName: document.getElementById('storeName').value.trim(),
                phone: document.getElementById('phone')?.value.trim() || '',
                taxId: document.getElementById('taxId')?.value.trim() || '',
                currencySymbol: document.getElementById('currencySymbol').value,
                vatRate: parseFloat(document.getElementById('vatRate').value) || 0,
                monthlyTarget: isTargetVisible ? (parseFloat(document.getElementById('monthlyTarget')?.value) || 0) : existingTarget,
                receiptFooter: document.getElementById('receiptFooter').value.trim(),
                address: document.getElementById('address').value.trim()
            };

            if (btn) btn.disabled = true;
            if (btnSpinner) btnSpinner.style.display = 'inline-block';
            if (btnText) btnText.innerHTML = 'Saving...';

            try {
                const token = localStorage.getItem('authToken') || localStorage.getItem('companyToken');
                const res = await fetch('/api/settings', {
                    method: 'POST',
                    headers: { 
                        'Content-Type': 'application/json', 
                        ...(token ? { 'Authorization': `Bearer ${token}` } : {}) 
                    },
                    credentials: 'include',
                    body: JSON.stringify(settings)
                });

                const data = await res.json();

                if (res.ok) {
                    localStorage.setItem('posSettings', JSON.stringify({
                        store_name: settings.storeName,
                        phone: settings.phone,
                        tax_id: settings.taxId,
                        currency_symbol: settings.currencySymbol,
                        vat_rate: settings.vatRate,
                        monthly_target: settings.monthlyTarget,
                        receipt_footer: settings.receiptFooter,
                        address: settings.address
                    }));
                    showNotification('Settings updated successfully!', 'success');
                } else {
                    showNotification(data.message || 'Failed to update settings.', 'error');
                }
            } catch (e) {
                console.error('Save settings error:', e);
                showNotification('Connection error while saving settings.', 'error');
            } finally {
                if (btn) btn.disabled = false;
                if (btnSpinner) btnSpinner.style.display = 'none';
                if (btnText) btnText.innerHTML = '<i class="fas fa-check"></i> Save Settings';
            }
        }

        async function logout() {
            if (window.authGuard && typeof window.authGuard.logout === 'function') {
                return window.authGuard.logout();
            }
            try {
                const token = localStorage.getItem('authToken') || localStorage.getItem('companyToken');
                if (token) {
                    await fetch('/api/logout', {
                        method: 'POST',
                        headers: { 'Authorization': `Bearer ${token}` },
                        credentials: 'include'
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
