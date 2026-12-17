        function toggleSidebar() {
            document.querySelector('.sidebar').classList.toggle('active');
            document.querySelector('.overlay').classList.toggle('active');
        }

        // Sample data for demonstration
        let users = [];
        let filteredUsers = [];
        let currentPage = 1;
        let rowsPerPage = 10;
        let userToDeleteId = null;

        function showNotification(message, type = 'success') {
            const notif = document.getElementById('notification');
            notif.textContent = message;
            notif.className = `notification show ${type}`;
            setTimeout(() => { notif.className = 'notification'; }, 3000);
        }

        // Load users from database
        async function loadUsers() {
            try {
                const token = localStorage.getItem('authToken');
                const response = await fetch('/api/users', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (response.ok) {
                    users = await response.json();
                    filterUsers(); // Initialize filteredUsers and render
                    generateNextEmployeeId();
                }
            } catch (error) {
                console.error('Error loading users:', error);
            }
        }

        // Tab switching
        function switchTab(tabId) {
            document.querySelectorAll('.tab-content').forEach(el => el.classList.remove('active'));
            document.getElementById('tab-' + tabId).classList.add('active');
            
            // Update navigation active state
            document.querySelectorAll('.nav-item').forEach(el => el.classList.remove('active'));
            document.querySelector('[onclick*="' + tabId + '"]').classList.add('active');
            
            // Load users when switching to users tab
            if (tabId === 'users') {
                loadUsers();
            }
        }

        // Register new staff
        async function registerStaff(e) {
            e.preventDefault();
            
            // Get form values
            const fullName = document.getElementById('fullName').value;
            const username = document.getElementById('username').value;
            const email = document.getElementById('email').value;
            const phone = document.getElementById('phone').value;
            const employeeId = document.getElementById('employeeId').value;
            const role = document.getElementById('role').value;
            const store = document.getElementById('store').value;
            const password = document.getElementById('password').value;
            
            // Create new user object
            const newUser = {
                username: username,
                fullName: fullName,
                employeeId: employeeId,
                phone: phone,
                email: email,
                role: role,
                store: store,
                password: password
            };
            
            try {
                const token = localStorage.getItem('authToken');
                const response = await fetch('/api/users', {
                    method: 'POST',
                    headers: { 
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify(newUser)
                });

                if (response.ok) {
                    showNotification("Staff member registered successfully!", "success");
                    document.getElementById('registrationForm').reset();
                    switchTab('users');
                    loadUsers();
                } else {
                    const data = await response.json();
                    showNotification(data.message || "Registration failed", "error");
                }
            } catch (error) {
                console.error('Error registering user:', error);
                showNotification("An error occurred during registration", "error");
            }
        }

        // Render users table
        function renderUsersTable() {
            const tbody = document.getElementById('usersTableBody');
            tbody.innerHTML = '';

            const start = (currentPage - 1) * rowsPerPage;
            const end = start + rowsPerPage;
            const paginatedUsers = filteredUsers.slice(start, end);
            
            paginatedUsers.forEach(user => {
                const row = document.createElement('tr');
                row.innerHTML = `
                    <td data-label="Username">${user.username || '-'}</td>
                    <td data-label="Full Name">${user.fullName || '-'}</td>
                    <td data-label="Employee ID">${user.employeeId || '-'}</td>
                    <td data-label="Phone">${user.phone || '-'}</td>
                    <td data-label="Role">${user.role || 'Staff'}</td>
                    <td data-label="Store" style="display: none;">${user.store || '-'}</td>
                    <td data-label="Status">
                        <span class="status-badge ${user.status === 'Active' ? 'status-active' : 'status-inactive'}">
                            ${user.status || 'Active'}
                        </span>
                    </td>
                    <td data-label="Actions">
                        <button class="action-btn btn-edit" onclick="editUser(${user.id})" title="Edit">
                            <i class="fas fa-edit"></i>
                        </button>
                        <button class="action-btn btn-reset" onclick="openResetModal(${user.id})" title="Reset Password">
                            <i class="fas fa-key"></i>
                        </button>
                        <button class="action-btn btn-delete" onclick="deleteUser(${user.id})" title="Delete">
                            <i class="fas fa-trash"></i>
                        </button>
                    </td>
                `;
                tbody.appendChild(row);
            });
            
            // If no users, show message
            if (paginatedUsers.length === 0) {
                tbody.innerHTML = `
                    <tr>
                        <td colspan="8" style="text-align: center; padding: 30px; color: #5f6470;">
                            No users found. Register new staff members to get started.
                        </td>
                    </tr>
                `;
            }
            updatePaginationControls();
        }

        // Filter users
        function filterUsers() {
            const searchTerm = document.getElementById('userSearch').value.toLowerCase();
            const roleFilter = document.getElementById('roleFilter').value;

            filteredUsers = users.filter(user => {
                if (user.status === 'Deleted') return false;

                const username = (user.username || '').toLowerCase();
                const fullName = (user.fullName || '').toLowerCase();
                const employeeId = (user.employeeId || '').toLowerCase();
                const role = (user.role || '').toLowerCase();
                
                const matchesSearch = username.includes(searchTerm) || 
                                     fullName.includes(searchTerm) || 
                                     employeeId.includes(searchTerm);
                const matchesRole = !roleFilter || role === roleFilter;
                
                return matchesSearch && matchesRole;
            });
            
            currentPage = 1;
            renderUsersTable();
        }

        function changeRowsPerPage() {
            rowsPerPage = parseInt(document.getElementById('rowsPerPage').value);
            currentPage = 1;
            renderUsersTable();
        }

        function changePage(delta) {
            currentPage += delta;
            renderUsersTable();
        }

        function updatePaginationControls() {
            const totalItems = filteredUsers.length;
            const totalPages = Math.ceil(totalItems / rowsPerPage) || 1;
            
            document.getElementById('pageInfo').textContent = `Page ${currentPage} of ${totalPages}`;
            document.getElementById('btnPrev').disabled = currentPage === 1;
            document.getElementById('btnNext').disabled = currentPage === totalPages;
        }

        // Edit user
        function editUser(userId) {
            const user = users.find(u => u.id === userId);
            if (!user) return;
            
            document.getElementById('editUserId').value = user.id;
            document.getElementById('editFullName').value = user.fullName;
            document.getElementById('editUsername').value = user.username;
            document.getElementById('editEmail').value = user.email;
            document.getElementById('editPhone').value = user.phone;
            document.getElementById('editRole').value = user.role.toLowerCase();
            document.getElementById('editStore').value = user.store;
            document.getElementById('editStatus').value = user.status;
            
            document.getElementById('editUserModal').classList.add('active');
        }

        // Save user changes
        async function saveUserChanges(e) {
            e.preventDefault();
            
            const userId = parseInt(document.getElementById('editUserId').value);
            const updatedData = {
                fullName: document.getElementById('editFullName').value,
                username: document.getElementById('editUsername').value,
                email: document.getElementById('editEmail').value,
                phone: document.getElementById('editPhone').value,
                role: document.getElementById('editRole').value,
                store: document.getElementById('editStore').value,
                status: document.getElementById('editStatus').value
            };

            try {
                const token = localStorage.getItem('authToken');
                const response = await fetch(`/api/users/${userId}`, {
                    method: 'PUT',
                    headers: { 
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify(updatedData)
                });

                if (response.ok) {
                    showNotification("User updated successfully!", "success");
                    closeEditModal();
                    loadUsers();
                } else {
                    showNotification("Failed to update user", "error");
                }
            } catch (error) {
                console.error('Error updating user:', error);
                showNotification("An error occurred", "error");
            }
        }

        // Close edit modal
        function closeEditModal() {
            document.getElementById('editUserModal').classList.remove('active');
            document.getElementById('editUserForm').reset();
        }

        // Open reset password modal
        function openResetModal(userId) {
            document.getElementById('resetUserId').value = userId;
            document.getElementById('resetPasswordModal').classList.add('active');
        }

        // Reset user password
        async function resetUserPassword(e) {
            e.preventDefault();
            
            const newPassword = document.getElementById('newPassword').value;
            const confirmNewPassword = document.getElementById('confirmNewPassword').value;
            
            if (newPassword !== confirmNewPassword) {
                showNotification("Passwords do not match!", "error");
                return;
            }
            
            const userId = parseInt(document.getElementById('resetUserId').value);
            
            try {
                const token = localStorage.getItem('authToken');
                const response = await fetch(`/api/users/${userId}/reset-password`, {
                    method: 'POST',
                    headers: { 
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify({ password: newPassword })
                });

                if (response.ok) {
                    const data = await response.json();
                    showNotification(data.message || "Password reset successfully", "success");
                    closeResetModal();
                } else {
                    showNotification("Failed to reset password", "error");
                }
            } catch (error) {
                console.error('Error resetting password:', error);
                showNotification("An error occurred", "error");
            }
        }

        // Close reset modal
        function closeResetModal() {
            document.getElementById('resetPasswordModal').classList.remove('active');
            document.getElementById('resetPasswordForm').reset();
        }

        // Delete user
        function deleteUser(userId) {
            userToDeleteId = userId;
            document.getElementById('confirmationModal').classList.add('active');
        }

        async function confirmDeleteAction() {
            if (!userToDeleteId) return;
            const id = userToDeleteId; // Capture ID before it's cleared
            closeConfirmation();
            
            try {
                const token = localStorage.getItem('authToken');
                const response = await fetch(`/api/users/${id}`, {
                    method: 'DELETE',
                    headers: { 'Authorization': `Bearer ${token}` }
                });

                if (response.ok) {
                    const data = await response.json();
                    showNotification(data.message || "User permanently deleted", "success");
                    loadUsers();
                } else {
                    const data = await response.json();
                    showNotification(data.message || "Failed to delete user", "error");
                }
            } catch (error) {
                console.error('Error deleting user:', error);
                showNotification("An error occurred", "error");
            }
        }

        function closeConfirmation() {
            document.getElementById('confirmationModal').classList.remove('active');
            userToDeleteId = null;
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

        // Initialize on page load
        document.addEventListener('DOMContentLoaded', () => {
            loadUsers();
            
            // Handle URL parameters for tabs
            const urlParams = new URLSearchParams(window.location.search);
            const tab = urlParams.get('tab') || 'overview';
            switchTab(tab);

            // Auto-populate store from current user session
            try {
                const userStr = localStorage.getItem('currentUser');
                if (userStr) {
                    const user = JSON.parse(userStr);
                    
                    // Update Sidebar User Info
                    if(document.getElementById('userName')) document.getElementById('userName').textContent = user.name || user.fullName || 'User';
                    if(document.getElementById('userRole')) {
                        const _roleLabel = user.role === 'manager' ? 'Store Manager' : (user.role === 'admin' ? 'Administrator' : (user.role || 'Staff'));
                        const _branchLabel = user.store_location ? ` · ${user.store_location}` : '';
                        document.getElementById('userRole').textContent = _roleLabel + _branchLabel;
                    }

                    const storeInput = document.getElementById('store');
                    if (storeInput) {
                        storeInput.value = user.store_location || 'Main Warehouse';
                    }

                    // Remove Administrator option if current user is not an admin
                    if (user.role !== 'admin') {
                        const selects = ['role', 'editRole', 'roleFilter'];
                        selects.forEach(id => {
                            const select = document.getElementById(id);
                            const adminOption = select ? select.querySelector('option[value="admin"]') : null;
                            if (adminOption) adminOption.remove();
                        });
                    }
                }
            } catch(e) { console.error(e); }

            // Auto-generate Username and Email from Full Name
            const fullNameInput = document.getElementById('fullName');
            if (fullNameInput) {
                fullNameInput.addEventListener('input', function() {
                    const nameParts = this.value.trim().split(/\s+/);
                    let generated = "";
                    
                    if (nameParts.length > 0 && nameParts[0].length > 0) {
                        const firstNameChar = nameParts[0].charAt(0);
                        const surname = nameParts.length > 1 ? nameParts[nameParts.length - 1] : "";
                        generated = (firstNameChar + surname).toLowerCase().replace(/[^a-z0-9]/g, '');
                    }
                    
                    document.getElementById('username').value = generated;
                });
            }
        });

        function generateNextEmployeeId() {
            const storeInput = document.getElementById('store');
            let prefix = 'EMP';
            
            if (storeInput && storeInput.value) {
                const storeName = storeInput.value.trim();
                // Generate prefix: First letter of each word (up to 3) or first 3 letters
                const words = storeName.split(/\s+/);
                if (words.length > 1) {
                    prefix = words.map(w => w[0]).join('').toUpperCase().substring(0, 3);
                } else {
                    prefix = storeName.substring(0, 3).toUpperCase();
                }
            }

            let maxId = 0;
            if (users && users.length > 0) {
                users.forEach(user => {
                    const eid = user.employeeId;
                    if (eid && typeof eid === 'string' && eid.startsWith(prefix + '-')) {
                        const parts = eid.split('-');
                        if (parts.length > 1) {
                            const num = parseInt(parts[1]);
                            if (!isNaN(num) && num > maxId) maxId = num;
                        }
                    }
                });
            }
            const nextId = maxId + 1;
            const empInput = document.getElementById('employeeId');
            if (empInput) {
                empInput.value = `${prefix}-${String(nextId).padStart(3, '0')}`;
            }
        }
