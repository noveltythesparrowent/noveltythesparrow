        // redirect https->http for local dev to avoid SSL errors
        if (window.location.hostname === 'localhost' && window.location.protocol === 'https:') {
            window.location.href = 'http://' + window.location.host + window.location.pathname + window.location.search;
        }

        function toggleSidebar() {
            document.querySelector('.sidebar').classList.toggle('active');
            document.querySelector('.overlay').classList.toggle('active');
        }

        let products = [];

        // Batches for just these products (the page shows one page of them), sent in groups of 200
        async function fetchBatchesFor(list, token, signal) {
            const codes = [...new Set((Array.isArray(list) ? list : []).map(p => p.barcode).filter(Boolean))];
            if (codes.length === 0) return [];
            const groups = [];
            for (let i = 0; i < codes.length; i += 200) groups.push(codes.slice(i, i + 200));
            const parts = await Promise.all(groups.map(g => fetch('/api/batches?barcodes=' + encodeURIComponent(g.join(',')), {
                headers: { 'Authorization': `Bearer ${token}` }, signal
            }).then(r => r.ok ? r.json() : null)));
            if (parts.some(p => p === null)) return null;
            return parts.flat();
        }
        let productToDelete = null;
        let allPurchaseOrders = []; let poTotal = 0; let poSearchTimer = null;
        let currentUser = null; // Add current user tracking

        // Pagination Globals
        let categories = []; let filteredCategories = []; let catPage = 1; let catRows = 10;
        let filteredSuppliers = []; let supPage = 1; let supRows = 10;
        let filteredStock = []; let stockPage = 1; let stockRows = 10;
        let filteredPOs = []; let poPage = 1; let poRows = 10;
        let filteredReceiving = []; let recvPage = 1; let recvRows = 10; let recvTotal = 0;
        let transfers = []; let filteredTransfers = []; let transPage = 1; let transRows = 10; let transTotal = 0;
        let filteredAnalytics = []; let analPage = 1; let analRows = 10;
        let filteredBarcodes = []; let barPage = 1; let barRows = 10;
        let filteredStockTake = []; let takePage = 1; let takeRows = 10;
        let filteredShelf = []; let shelfPage = 1; let shelfRows = 10;
        let negativeStockItems = []; let filteredNegative = []; let negPage = 1; let negRows = 10;

        // PO State
        let poItems = [];
        let suppliers = [];
        let transferItems = [];
        let shelfItems = [];
        let onConfirmCallback = null;

        function updatePagination(prefix, total, page, rows) {
            const totalPages = Math.ceil(total / rows) || 1;
            const info = document.getElementById(`${prefix}PageInfo`);
            const prev = document.getElementById(`btn${prefix.charAt(0).toUpperCase() + prefix.slice(1)}Prev`);
            const next = document.getElementById(`btn${prefix.charAt(0).toUpperCase() + prefix.slice(1)}Next`);
            
            if(info) info.textContent = `Page ${page} of ${totalPages}`;
            if(prev) prev.disabled = page === 1;
            if(next) next.disabled = page === totalPages;
        }

        // Generic Pagination Handlers
        function changeCatPage(d) { catPage += d; renderCategoryTable(); }
        function changeCatRows() { catRows = parseInt(document.getElementById('catRowsPerPage').value); catPage = 1; renderCategoryTable(); }
        
        function changeSupPage(d) { supPage += d; renderSupplierTable(); }
        function changeSupRows() { supRows = parseInt(document.getElementById('supRowsPerPage').value); supPage = 1; renderSupplierTable(); }
        
        function changeStockPage(d) { stockPage += d; loadInventory(); }
        function changeStockRows() { stockRows = parseInt(document.getElementById('stockRowsPerPage').value); stockPage = 1; loadInventory(); }
        
        function changePoPage(d) { poPage += d; loadPOs(); }
        function changePoRows() { poRows = parseInt(document.getElementById('poRowsPerPage').value); poPage = 1; loadPOs(); }
        
        function changeRecvPage(d) { recvPage += d; renderReceivingTable(); }
        function changeRecvRows() { recvRows = parseInt(document.getElementById('recvRowsPerPage').value); recvPage = 1; renderReceivingTable(); }
        
        function changeTransPage(d) { transPage += d; loadTransfers(); }
        function changeTransRows() { transRows = parseInt(document.getElementById('transRowsPerPage').value); transPage = 1; loadTransfers(); }
        
        function changeTakePage(d) { takePage += d; renderStockTakeTable(); }
        function changeTakeRows() { takeRows = parseInt(document.getElementById('takeRowsPerPage').value); takePage = 1; renderStockTakeTable(); }
        
        function changeShelfPage(d) { shelfPage += d; renderBatchTable(); }
        function changeShelfRows() { shelfRows = parseInt(document.getElementById('shelfRowsPerPage').value); shelfPage = 1; renderBatchTable(); }
        
        function changeNegPage(d) { negPage += d; renderNegativeTable(); }
        function changeNegRows() { negRows = parseInt(document.getElementById('negRowsPerPage').value); negPage = 1; renderNegativeTable(); }
        
        function changeAnalPage(d) { analPage += d; renderAnalyticsTable(filteredAnalytics); }
        function changeAnalRows() { analRows = parseInt(document.getElementById('analRowsPerPage').value); analPage = 1; renderAnalyticsTable(filteredAnalytics); }
        
        function changeBarPage(d) { barPage += d; renderBarcodeTable(); }
        function changeBarRows() { barRows = parseInt(document.getElementById('barRowsPerPage').value); barPage = 1; renderBarcodeTable(); }

        // Initialize current user from localStorage or session
        function initializeCurrentUser() {
            const userStr = localStorage.getItem('currentUser');
            if (userStr) {
                try {
                    currentUser = JSON.parse(userStr);
                    // Update Sidebar User Info
                    if(document.getElementById('userName')) document.getElementById('userName').textContent = currentUser.name || currentUser.fullName || 'User';
                    if(document.getElementById('userRole')) {
                        const _roleLabel = currentUser.role === 'manager' ? 'Store Manager' : (currentUser.role === 'admin' ? 'Administrator' : (currentUser.role || 'Staff'));
                        const _branchLabel = currentUser.store_location ? ` · ${currentUser.store_location}` : '';
                        document.getElementById('userRole').textContent = _roleLabel + _branchLabel;
                    }
                } catch (e) {
                    console.log('Could not parse currentUser from localStorage');
                }
            }
        }
        
        // Call on page load
        initializeCurrentUser();

        function showNotification(message, type = 'success') {
            const notif = document.getElementById('notification');
            notif.textContent = message;
            notif.className = `notification show ${type}`;
            setTimeout(() => {
                notif.className = 'notification';
            }, 3000);
        }

        function showConfirmation(options) {
            const { 
                title = 'Confirm Action', 
                text = 'Are you sure?', 
                icon = 'fa-question-circle',
                iconColor = 'var(--primary-color)',
                confirmButtonText = 'Confirm',
                confirmButtonColor = 'var(--primary-color)',
                onConfirm 
            } = options;

            const modal = document.getElementById('confirmModal');
            document.getElementById('confirmModalTitle').textContent = title;
            document.getElementById('confirmModalText').textContent = text;
            document.getElementById('confirmModalIcon').innerHTML = `<i class="fas ${icon}"></i>`;
            document.getElementById('confirmModalIcon').style.color = iconColor;
            
            const confirmBtn = document.getElementById('confirmModalConfirm');
            confirmBtn.textContent = confirmButtonText;
            confirmBtn.style.background = confirmButtonColor;

            onConfirmCallback = onConfirm;
            modal.classList.add('active');
        }

        // Guard and request ID tracker to cancel stale fetches and prevent race conditions
        let inventoryLoading = false;
        let currentInventoryRequestId = 0;
        let inventoryAbortController = null;

        function onStockFilterChange(clickedType) {
            const lowCb = document.getElementById('lowStockFilter');
            const outCb = document.getElementById('outOfStockFilter');
            if (clickedType === 'low' && lowCb && lowCb.checked && outCb) {
                outCb.checked = false;
            } else if (clickedType === 'out' && outCb && outCb.checked && lowCb) {
                lowCb.checked = false;
            }
            filterInventory();
        }

        async function switchTab(tabId) {
            document.querySelectorAll('.tab-content').forEach(el => el.classList.remove('active'));
            const target = document.getElementById('tab-' + tabId);
            if (target) target.classList.add('active');
            
            // Save state to session storage instead of URL
            localStorage.setItem('activeInventoryTab', tabId);

            // Update Page Title
            const titles = {
                'overview': 'Inventory Management',
                'stock': 'Stock Items',
                'suppliers': 'Supplier Management',
                'orders': 'Purchase Orders',
                'receiving': 'Goods Receiving',
                'distribution': 'Stock Distribution',
                'analytics': 'Analytics & YTD',
                'stocktaking': 'Stock Taking',
                'shelf': 'Shelf & Batches',
                'categories': 'Product Categories',
                'negative': 'Negative Stock Analysis',
                'returns': 'Returned Sales'
            };
            
            // Only update title if element exists
            const titleEl = document.getElementById('pageTitle');
            if(titleEl) titleEl.textContent = titles[tabId] || 'Inventory & Supply Chain';

            // Load data specific to activated tab
            if (tabId === 'stock') {
                loadInventory();
            } else if (tabId === 'stocktaking') {
                await loadInventory();
                loadStockTaking();
            } else if (tabId === 'shelf') {
                loadShelfData(); 
            } else if (tabId === 'analytics') {
                loadYTDStats();
                loadAnalyticsKPIs();
            } else if (tabId === 'barcodes') {
                loadBarcodeGenerator();
            } else if (tabId === 'negative') {
                loadNegativeStock();
            } else if (tabId === 'returns') {
                loadReturns();
            }
        }

        document.addEventListener('DOMContentLoaded', () => {
            // Handle tabs and preserve query parameters
            const urlParams = new URLSearchParams(window.location.search);
            let tab = urlParams.get('tab') || localStorage.getItem('activeInventoryTab') || 'overview';
            const isLowStockParam = urlParams.get('lowStock') === 'true';
            const isOutOfStockParam = urlParams.get('outOfStock') === 'true';

            // Set filter checkboxes BEFORE tab activation triggers the first fetch
            if (isLowStockParam) {
                const cb = document.getElementById('lowStockFilter');
                if (cb) cb.checked = true;
            } else if (isOutOfStockParam) {
                const cb = document.getElementById('outOfStockFilter');
                if (cb) cb.checked = true;
            }

            // Load background lookups
            loadCategories();
            loadSuppliers();
            loadPOs();
            loadTransfers();

            // Single unified activation point for the initial tab
            switchTab(tab);

            document.getElementById('confirmModalCancel').addEventListener('click', () => {
                document.getElementById('confirmModal').classList.remove('active');
                onConfirmCallback = null;
            });
            document.getElementById('confirmModalConfirm').addEventListener('click', () => {
                if (onConfirmCallback) {
                    onConfirmCallback();
                }
                document.getElementById('confirmModal').classList.remove('active');
                onConfirmCallback = null;
            });

            // Close search suggestions on click outside
            document.addEventListener('click', (e) => {
                const searchInput = document.getElementById('transferProductSearch');
                const suggestions = document.getElementById('transferSearchSuggestions');
                if (searchInput && suggestions && !searchInput.contains(e.target) && !suggestions.contains(e.target)) {
                    suggestions.style.display = 'none';
                }
            });

            // Auto-refresh inventory table every 60s if user is idle (not editing or searching)
            setInterval(() => {
                const isModalOpen = document.querySelector('.modal.active, .modal[style*="display: block"]');
                const isInputActive = document.activeElement && (document.activeElement.tagName === 'INPUT' || document.activeElement.tagName === 'TEXTAREA');
                if (!isModalOpen && !isInputActive) {
                    loadInventory();
                }
            }, 60000);
        });

        async function loadCategories() {
            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch('/api/categories', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (res.ok) {
                    const categories = await res.json();
                    
                    // 1. Update Dropdowns & Data
                    window.allCategories = categories;
                    filteredCategories = [...categories];
                    const options = categories.map(c => `<option value="${c.name}">${c.name}</option>`).join('');
                    
                    // Update Filter
                    const filter = document.getElementById('categoryFilter');
                    if(filter) filter.innerHTML = '<option value="">All Categories</option>' + options;
                    
                    // Update Modal
                    const modalSelect = document.getElementById('pCategory');
                    if(modalSelect) modalSelect.innerHTML = options;

                    // 2. Render Table
                    renderCategoryTable();
                }
            } catch (e) { console.error(e); }
        }

        function renderCategoryTable() {
            const tbody = document.getElementById('categoryTable');
            if (!tbody) return;
            
            const start = (catPage - 1) * catRows;
            const end = start + catRows;
            const pageData = filteredCategories.slice(start, end);

            if (pageData.length === 0) {
                tbody.innerHTML = '<tr><td colspan="4" style="text-align:center; padding:20px;">No categories found.</td></tr>';
            } else {
                tbody.innerHTML = pageData.map(c => `
                    <tr>
                        <td data-label="Category" style="font-weight:600; color:var(--primary-color);">${c.name}</td>
                        <td data-label="Description">${c.description || '-'}</td>
                        <td data-label="Created At">${new Date(c.created_at).toLocaleDateString()}</td>
                        <td data-label="Actions">
                            <button class="action-btn btn-delete" onclick="deleteCategory(${c.id})" title="Delete"><i class="fas fa-trash"></i></button>
                        </td>
                    </tr>
                `).join('');
            }
            updatePagination('cat', filteredCategories.length, catPage, catRows);
        }

        function inventoryDisplayStock(p) {
            const u = currentUser || window.currentUser;
            let n = (p.stock_for_branch !== undefined && p.stock_for_branch !== null)
                ? Number(p.stock_for_branch)
                : Number(p.stock);
            return Number.isNaN(n) ? 0 : n;
        }

        async function loadInventory() {
            const requestId = ++currentInventoryRequestId;

            // Abort previous in-flight inventory request if still running
            if (inventoryAbortController) {
                try { inventoryAbortController.abort(); } catch(e) {}
            }
            inventoryAbortController = new AbortController();

            inventoryLoading = true;
            let resolvedBranchKey = null;
            window.serverTotalStockItems = 0;
            try {
                const token = localStorage.getItem('authToken');
                const searchVal = document.getElementById('searchInput')?.value?.trim() || '';
                const isLowStock = document.getElementById('lowStockFilter')?.checked ? '&lowStock=true' : '';
                const isOutOfStock = document.getElementById('outOfStockFilter')?.checked ? '&outOfStock=true' : '';
                const shopVal = document.getElementById('shopFilter')?.value || '';
                const qs = `?page=${stockPage}&limit=${stockRows}&search=${encodeURIComponent(searchVal)}${isLowStock}${isOutOfStock}${shopVal ? '&shop=' + encodeURIComponent(shopVal) : ''}`;
                const res = await fetch('/api/products/full' + qs, {
                    headers: { 'Authorization': `Bearer ${token}` },
                    signal: inventoryAbortController.signal
                });

                // Immediately discard stale response if a newer fetch was initiated
                if (requestId !== currentInventoryRequestId) return;

                if (res.ok) {
                    resolvedBranchKey = res.headers.get('X-Branch-Stock-Key');
                    window.serverTotalStockItems = parseInt(res.headers.get('X-Total-Count') || 0);
                    if (document.getElementById('lowStockFilter')?.checked || document.getElementById('outOfStockFilter')?.checked) {
                        window.serverLowStockCount = window.serverTotalStockItems;
                    }
                    products = await res.json();
                } else {
                    throw new Error('Failed to load products');
                }

                if (requestId !== currentInventoryRequestId) return;
                
                // Fetch batch information for products
                try {
                    const batches = await fetchBatchesFor(products, token, inventoryAbortController.signal);
                    if (requestId !== currentInventoryRequestId) return;
                    if (batches) {
                        const batchMap = {};
                        batches.forEach(b => {
                            if (!batchMap[b.product_barcode] || new Date(b.created_at) > new Date(batchMap[b.product_barcode].created_at)) {
                                batchMap[b.product_barcode] = b;
                            }
                        });
                        products.forEach(p => {
                            if (batchMap[p.barcode]) {
                                p.batch_number = batchMap[p.barcode].batch_number;
                                p.expiry_date = batchMap[p.barcode].expiry_date;
                            }
                        });
                    }
                } catch (batchErr) {
                    if (batchErr.name !== 'AbortError') {
                        console.log('Could not fetch batch data:', batchErr);
                    }
                }

                if (requestId !== currentInventoryRequestId) return;
                
                populateAnalyticsDropdown();
                
                // Populate Price Dropdown with existing prices
                const priceList = document.getElementById('priceOptions');
                if (priceList && products.length > 0) {
                    const prices = [...new Set(products.map(p => parseFloat(p.price || 0).toFixed(2)))].sort((a,b) => parseFloat(a)-parseFloat(b));
                    priceList.innerHTML = prices.map(p => `<option value="${p}">`).join('');
                }
                
                // Populate Cost Price Dropdown
                const costList = document.getElementById('costPriceOptions');
                if (costList && products.length > 0) {
                    const costs = [...new Set(products.map(p => parseFloat(p.cost_price || 0).toFixed(2)))].sort((a,b) => parseFloat(a)-parseFloat(b));
                    costList.innerHTML = costs.map(p => `<option value="${p}">`).join('');
                }
            } catch (err) {
                if (err.name === 'AbortError') return; // Cancelled by newer request
                console.error(err);
                if (requestId === currentInventoryRequestId) {
                    showNotification("Failed to load inventory from server", "error");
                }
            } finally {
                if (requestId === currentInventoryRequestId) {
                    inventoryLoading = false;
                }
            }

            if (requestId !== currentInventoryRequestId) return;

            // Ensure currentUser is initialized
            if (!currentUser) {
                initializeCurrentUser();
            }

            // Align with POS/sales: stock_levels keys use branches.name from DB (store_id), not always store_location text
            let userBranch =
                resolvedBranchKey ||
                (currentUser && currentUser.store_location) ||
                (currentUser && currentUser.role === 'admin' ? 'Accra Central' : 'Accra Branch');
            window.branchStockKey = resolvedBranchKey || window.branchStockKey || userBranch;
            window.currentUserBranch = userBranch;
            
            // Update branch banner
            const branchBanner = document.getElementById('branchBanner');
            if (branchBanner) branchBanner.textContent = `${userBranch} Branch`;
            
            // Update branch info display
            const branchInfo = document.getElementById('branchInfo');
            if (branchInfo) branchInfo.textContent = `Only showing stock available at: ${userBranch}`;
            
            // Update header
            const stockHeader = document.getElementById('stockColumnHeader');
            if(stockHeader) stockHeader.textContent = `Quantity`;

            // Server-side paginated render
            filteredStock = products; // Directly use server slice
            renderStockTable();
        }

        // Which shop a product belongs to: "Dzorwulu" for "NOVELTY THE SPARROW ENTERPRISE -DZORWULU"; shared products say so
        function shopLabel(shop) {
            if (!shop) return '<span style="color:#5f6470;">All shops</span>';
            const short = String(shop).replace(/^NOVELTY THE SPARROW ENTERPRISE\s*-?\s*/i, '').trim() || shop;
            return short.charAt(0).toUpperCase() + short.slice(1).toLowerCase();
        }

        function renderStockTable() {
            const tbody = document.getElementById('inventoryTable');
            tbody.innerHTML = '';

            const pageData = filteredStock;

            if (!pageData || pageData.length === 0) {
                tbody.innerHTML = '<tr><td colspan="10" style="text-align:center; padding:30px; color:#5f6470;">No products found matching criteria.</td></tr>';
                updatePagination('stock', 0, 1, stockRows);
                updateLowStockKPI();
                return;
            }

            let rowsHtml = '';
            pageData.forEach(p => {
                if (!p.stock_levels) p.stock_levels = { 'Main Warehouse': parseInt(p.stock) || 0 };

                const branchStock = inventoryDisplayStock(p);

                const reorderLevel = p.reorder_level !== undefined && p.reorder_level !== null ? p.reorder_level : 10;
                let stockClass = 'stock-ok';
                if (branchStock <= 0) stockClass = 'stock-negative';        // Out of stock (0 or negative)
                else if (branchStock <= reorderLevel) stockClass = 'stock-low'; // Low but not zero

                // Format batch number and expiry date
                const batchNumber = p.batch_number || '-';
                const expiryDate = p.expiry_date ? new Date(p.expiry_date).toLocaleDateString() : '-';
                
                rowsHtml += `
                    <tr>
                        <td data-label="Select" style="text-align: center;"><input aria-label="Select item" type="checkbox" class="stock-check" value="${p.barcode}"></td>
                        <td data-label="Barcode">${p.barcode}</td>
                        <td data-label="Product Name" style="font-weight:600;">${p.name}</td>
                        <td data-label="Category">${p.category || 'General'}</td>
                        <td data-label="Shop">${shopLabel(p.shop)}</td>
                        <td data-label="Price">${formatCurrency(p.price)}</td>
                        <td data-label="Quantity" data-stock="${branchStock}">
                            <span class="stock-badge ${stockClass}">${branchStock}</span>
                        </td>
                        <td data-label="Batch Number">${batchNumber}</td>
                        <td data-label="Expiry Date">${expiryDate}</td>
                        <td data-label="Actions">
                            <button class="action-btn btn-edit" onclick="editProduct(${p.id})" title="Edit Product"><i class="fas fa-edit"></i></button>
                            <button class="action-btn btn-print" onclick="printLabel('${p.barcode}')" title="Print Label"><i class="fas fa-print"></i></button>
                            <button class="action-btn btn-delete" onclick="deleteProduct(${p.id})" title="Delete"><i class="fas fa-trash"></i></button>
                        </td>
                    </tr>
                `;
            });
            tbody.innerHTML = rowsHtml;

            // Feed the server-computed total directly into pagination widget
            updatePagination('stock', window.serverTotalStockItems || filteredStock.length, stockPage, stockRows);
            updateLowStockKPI();
        }

        function updateLowStockKPI() {
            // Count items on current page that are low or out of stock (stock <= reorder_level)
            const lowItems = filteredStock.filter(p => {
                const stock = inventoryDisplayStock(p);
                const reorder = (p.reorder_level !== undefined && p.reorder_level !== null) ? p.reorder_level : 10;
                return stock <= reorder;
            });
            const badge = document.getElementById('kpi-lowstock');
            if (badge) {
                // If we have a server-verified count (from lowStock API call), use it for accuracy
                const total = (window.serverLowStockCount !== undefined)
                    ? window.serverLowStockCount
                    : lowItems.length;
                badge.textContent = `${total} Low`;
            }
        }

        function toggleAllStock(source) {
            document.querySelectorAll('.stock-check').forEach(chk => {
                chk.checked = source.checked;
            });
        }

        function deleteSelectedStock() {
            const checkboxes = document.querySelectorAll('.stock-check:checked');
            if (checkboxes.length === 0) return showNotification("No items selected", "error");

            showConfirmation({
                title: 'Delete Selected Items?',
                text: `Are you sure you want to delete ${checkboxes.length} selected products? This action cannot be undone.`,
                icon: 'fa-trash',
                iconColor: '#7a0a14',
                confirmButtonText: 'Delete All',
                confirmButtonColor: '#7a0a14',
                onConfirm: async () => {
                    const token = localStorage.getItem('authToken');
                    let successCount = 0;
                    let failCount = 0;
                    
                    for (const chk of checkboxes) {
                        const barcode = chk.value;
                        try {
                            const res = await fetch(`/api/products/${encodeURIComponent(barcode)}`, { 
                                method: 'DELETE',
                                headers: { 'Authorization': `Bearer ${token}` }
                            });
                            if (res.ok) successCount++;
                            else failCount++;
                        } catch (e) {
                            failCount++;
                        }
                    }

                    loadInventory();
                    if (failCount > 0) {
                        showNotification(`Deleted ${successCount} items. Failed ${failCount} (in use).`, "warning");
                    } else {
                        showNotification(`Successfully deleted ${successCount} items.`, "success");
                    }
                    
                    const selectAll = document.getElementById('selectAllStock');
                    if(selectAll) selectAll.checked = false;
                }
            });
        }

        function populateAnalyticsDropdown() {
            const select = document.getElementById('analyticsProductSelect');
            if (!select) return;
            
            let html = '<option value="">All Products (Store-wide)</option>';
            products.forEach(p => {
                html += `<option value="${p.barcode}">${p.name} (${p.barcode})</option>`;
            });
            select.innerHTML = html;
        }

        function prepareAddProduct() {
            document.getElementById('productForm').reset();
            document.getElementById('pId').value = '';
            document.getElementById('pBarcode').value = '';
            document.getElementById('pBarcode').readOnly = false;
            document.getElementById('pBatchNumber').value = '';
            document.getElementById('pExpiryDate').value = '';
            if(document.getElementById('pMarkup')) document.getElementById('pMarkup').value = '';
            document.getElementById('pBatchNumber').required = true;
            document.querySelector('#productModal h3').textContent = 'Add New Product';
            resetBulkMode(); // Ensure we start in single entry mode
            document.getElementById('productModal').classList.add('active'); 
        }

        function closeModal() { 
            document.getElementById('productModal').classList.remove('active'); 
            document.getElementById('productForm').reset(); 
        }

        function editProduct(id) {
            const product = products.find(p => p.id === parseInt(id));
            if (!product) return;

            document.getElementById('pId').value = product.id;
            document.getElementById('pBarcode').value = product.barcode;
            document.getElementById('pBarcode').readOnly = true;
            document.getElementById('pName').value = product.name;
            document.getElementById('pCategory').value = product.category || 'General';
            document.getElementById('pPrice').value = product.price;
            
            let currentStock = 0;
            // Use branchStockKey (from server X-Branch-Stock-Key header) for correct lookup
            const branchKey = window.branchStockKey || window.currentUserBranch;
            if (product.stock_for_branch !== undefined && product.stock_for_branch !== null) {
                currentStock = Number(product.stock_for_branch);
            } else if (branchKey && product.stock_levels) {
                const levels = typeof product.stock_levels === 'string' 
                    ? JSON.parse(product.stock_levels) 
                    : product.stock_levels;
                const v = levels[branchKey];
                currentStock = parseInt(v, 10);
            } else {
                currentStock = parseInt(product.stock, 10);
            }
            if (Number.isNaN(currentStock)) currentStock = 0;
            document.getElementById('pStock').value = currentStock;
            document.getElementById('pCostPrice').value = product.cost_price || '';
            document.getElementById('pSellingUnit').value = product.selling_unit || 'Unit';
            
            // Calculate markup for display
            const cost = parseFloat(product.cost_price);
            const price = parseFloat(product.price);
            if (cost && price && cost > 0) {
                const markup = ((price - cost) / cost) * 100;
                const options = [5, 10, 15, 20, 25, 30, 50];
                const closest = options.find(o => Math.abs(o - markup) < 0.1);
                if(document.getElementById('pMarkup')) document.getElementById('pMarkup').value = closest || '';
            } else {
                if(document.getElementById('pMarkup')) document.getElementById('pMarkup').value = '';
            }

            document.getElementById('pPackagingUnit').value = product.packaging_unit || 'Box';
            document.getElementById('pConversion').value = product.conversion_rate || 1;
            document.getElementById('pReorder').value = product.reorder_level || 10;
            
            // Populate batch fields from local product data (already mapped in loadInventory)
            document.getElementById('pBatchNumber').value = product.batch_number || ''; 
            if (product.expiry_date) {
                document.getElementById('pExpiryDate').value = product.expiry_date.split('T')[0];
            }
            document.getElementById('pBatchNumber').required = false;
            
            document.querySelector('#productModal h3').textContent = 'Edit Product';
            resetBulkMode(); // Ensure we start in single entry mode
            
            document.getElementById('productModal').classList.add('active');
        }

        // Debounce timer for Search
        let searchTimeout;

        // Admins and CEOs see every shop's products: let them pick one shop
        async function loadShopFilter() {
            const select = document.getElementById('shopFilter');
            const role = String((currentUser && currentUser.role) || '').toLowerCase();
            if (!select || !['admin', 'ceo'].includes(role)) return;
            try {
                const res = await fetch('/api/branches', { headers: { 'Authorization': `Bearer ${localStorage.getItem('authToken')}` } });
                const branches = res.ok ? await res.json() : [];
                for (const b of branches) {
                    const option = document.createElement('option');
                    option.value = b.name;
                    option.textContent = String(b.name).replace(/^NOVELTY THE SPARROW ENTERPRISE\s*-?\s*/i, '').trim() || b.name;
                    select.appendChild(option);
                }
                select.style.display = '';
            } catch (e) { /* the filter stays hidden */ }
        }
        document.addEventListener('DOMContentLoaded', () => setTimeout(loadShopFilter, 0));

        function filterInventory() {
            // Frontend filter overridden by Server-Side Query Request
            clearTimeout(searchTimeout);
            searchTimeout = setTimeout(() => {
                stockPage = 1;
                loadInventory();
            }, 300);
        }

        function calculateSellingPrice() {
            const cost = parseFloat(document.getElementById('pCostPrice').value) || 0;
            const markup = parseFloat(document.getElementById('pMarkup').value);
            
            if (cost > 0 && !isNaN(markup)) {
                const selling = cost * (1 + (markup / 100));
                document.getElementById('pPrice').value = selling.toFixed(2);
            }
        }

        async function saveProduct(e) {
            e.preventDefault();
            const id = document.getElementById('pId').value;
            let barcode = document.getElementById('pBarcode').value.trim();
            
            const existingProduct = id ? products.find(p => p.id === parseInt(id)) : null;
            
            // Determine branch and stock
            const userBranch = window.currentUserBranch || 'Main Warehouse';
            const branchKey = window.branchStockKey || userBranch;
            const inputStock = parseInt(document.getElementById('pStock').value) || 0;
            
            // Prepare stock levels
            let stockLevels = {};
            if (existingProduct && existingProduct.stock_levels) {
                stockLevels = typeof existingProduct.stock_levels === 'string' 
                    ? JSON.parse(existingProduct.stock_levels) 
                    : { ...existingProduct.stock_levels };
            }

            // Only consolidate aliases for the CURRENT branch to avoid deleting stock from OTHER branches
            const aliasMap = {
                'Main Warehouse': ['Headquarters'],
                'Accra Branch': ['Accra Central'],
                'Kumasi Branch': ['Kumasi']
            };
            
            if (aliasMap[branchKey]) {
                aliasMap[branchKey].forEach(alias => {
                    if (stockLevels[alias] !== undefined) delete stockLevels[alias];
                });
            }

            // Update specific branch stock
            stockLevels[branchKey] = inputStock;

            const newProduct = {
                barcode: barcode,
                name: document.getElementById('pName').value.trim(),
                category: document.getElementById('pCategory').value,
                price: parseFloat(document.getElementById('pPrice').value),
                stock: inputStock, // Note: Backend should handle total stock calculation if needed
                cost_price: parseFloat(document.getElementById('pCostPrice').value) || 0,
                selling_unit: document.getElementById('pSellingUnit').value || 'Unit',
                packaging_unit: document.getElementById('pPackagingUnit').value || 'Box',
                conversion_rate: parseInt(document.getElementById('pConversion').value) || 1,
                reorder_level: parseInt(document.getElementById('pReorder').value) || 10,
                track_batch: true,
                track_expiry: true, 
                stock_levels: stockLevels,
                batch_number: document.getElementById('pBatchNumber').value.trim(),
                expiry_date: document.getElementById('pExpiryDate').value
            };

            try {
                const exists = !!id;
                const url = exists ? `/api/products/${id}` : `/api/products`;
                const method = exists ? 'PUT' : 'POST';
                const token = localStorage.getItem('authToken');

                const res = await fetch(url, {
                    method: method,
                    headers: { 
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify(newProduct)
                });

                if (!res.ok) {
                    const errData = await res.json().catch(() => ({}));
                    throw new Error(errData.message || 'Failed to save');
                }
                
                // If batch number is provided, create/update batch record
                if (newProduct.batch_number) {
                    await fetch('/api/batches', {
                        method: 'POST',
                        headers: {
                            'Content-Type': 'application/json',
                            'Authorization': `Bearer ${token}`
                        },
                        body: JSON.stringify({
                            product_barcode: newProduct.barcode,
                            batch_number: newProduct.batch_number,
                            expiry_date: newProduct.expiry_date || null,
                            quantity: inputStock,
                            quantity_available: inputStock
                        })
                    });
                }
                
                showNotification("Product saved successfully.", "success");
                closeModal();
                loadInventory();
            } catch (err) {
                console.error(err);
                showNotification(err.message || "Error saving product", "error");
            }
        }

        function deleteProduct(id) {
            productToDelete = id;
            const product = products.find(p => p.id === id);
            const productName = product ? product.name : 'this product';
            document.querySelector('#deleteModal p').textContent = `Are you sure you want to delete ${productName}?`;
            document.getElementById('deleteModal').classList.add('active');
        }

        function changePage(tab, newPage) {
            if (tab === 'stock') {
                stockPage = newPage;
                loadInventory(); // Server-Side Pagination triggers fetch
            } else if (tab === 'cat') {
                catPage = newPage;
                renderCategoryTable();
            } else if (tab === 'transfers') {
                transferPage = newPage;
                renderTransfers();
            } else if (tab === 'reports') {
                reportPage = newPage;
                renderReports();
            } else if (tab === 'audit') {
                auditPage = newPage;
                renderAuditLog();
            } else if (tab === 'receivables') {
                receivablesPage = newPage;
                renderReceivables();
            }
        }

        function closeDeleteModal() {
            document.getElementById('deleteModal').classList.remove('active');
            productToDelete = null;
        }

        async function confirmDelete() {
            if (!productToDelete) return;
            
            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch(`/api/products/${productToDelete}`, { 
                    method: 'DELETE',
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (res.ok) {
                    loadInventory();
                    closeDeleteModal();
                    showNotification("Product deleted", "success");
                } else {
                    let errorMsg = "Cannot delete product: It is used in other records.";
                    try {
                        const data = await res.json();
                        if (data.message) errorMsg = data.message;
                        else if (data.error) errorMsg = data.error;
                    } catch (e) {}
                    showNotification(errorMsg, "error");
                }
            } catch (err) {
                showNotification("Error deleting product", "error");
            }
        }

        function printLabel(barcode) {
            const product = products.find(p => p.barcode === barcode);
            if (!product) return;
            logClientActivity('PRINT_PRODUCT_LABEL', { barcode: product.barcode, name: product.name });
            printBarcodeWindow(product.name, product.barcode, product.price);
        }

        function printBarcodeWindow(name, barcode, price) {
            const printWindow = window.open('', '', 'width=400,height=400');
            printWindow.document.write(`
                <html>
                <head>
                    <title>Print Label</title>
                    <style>
                        body { font-family: sans-serif; text-align: center; padding: 20px; }
                        .label { border: 2px solid #000; padding: 10px; display: inline-block; border-radius: 8px; }
                        h2 { margin: 0 0 5px 0; font-size: 16px; }
                        p { margin: 5px 0; font-size: 14px; font-weight: bold; }
                    </style>
                </head>
                <body>
                    <div class="label">
                        <h2>${name}</h2>
                        <svg id="barcode"></svg>
                    </div>
                
</body>
                </html>
            `);
            printWindow.document.close();
            const drawAndPrint = () => {
                JsBarcode(printWindow.document.getElementById('barcode'), String(barcode), { format: 'CODE128', width: 2, height: 40, displayValue: true });
                printWindow.print();
                printWindow.close();
            };
            if (window.JsBarcode) setTimeout(drawAndPrint, 200);
            else document.head.appendChild(Object.assign(document.createElement('script'), { src: 'https://cdn.jsdelivr.net/npm/jsbarcode@3.11.5/dist/JsBarcode.all.min.js', onload: drawAndPrint }));
        }

        function exportLowStockPDF() {
            const selectedBarcodes = Array.from(document.querySelectorAll('.stock-check:checked')).map(cb => cb.value);
            
            let dataToExport = [];
            if (selectedBarcodes.length > 0) {
                dataToExport = filteredStock.filter(item => selectedBarcodes.includes(item.barcode));
            } else {
                // If no items are selected, export all currently filtered low stock items
                dataToExport = filteredStock.filter(p => {
                    const stock = inventoryDisplayStock(p);
                    const reorderLevel = p.reorder_level !== undefined && p.reorder_level !== null ? p.reorder_level : 10;
                    return stock <= reorderLevel;
                });
                if (dataToExport.length === 0) {
                    showNotification("No low stock items to export. Apply low stock filter or select items.", "warning");
                    return;
                }
            }

            if (dataToExport.length === 0) {
                showNotification("No items selected or filtered for export.", "warning");
                return;
            }

            const { jsPDF } = window.jspdf;
            const doc = new jsPDF();

            doc.setFontSize(18);
            doc.text("Low Stock Report", 14, 20);
            doc.setFontSize(11);
            const branchName = window.branchStockKey || window.currentUserBranch || 'All Branches';
            doc.text(`Branch: ${branchName}`, 14, 28);
            doc.text(`Generated: ${new Date().toLocaleString()}`, 14, 35);

            const tableData = dataToExport.map(item => [
                item.name,
                item.barcode,
                item.category || 'General',
                inventoryDisplayStock(item),
                item.reorder_level || 10
            ]);

            doc.autoTable({
                head: [['Product Name', 'Barcode', 'Category', 'Current Stock', 'Reorder Level']],
                body: tableData,
                startY: 45,
                theme: 'striped',
                headStyles: { fillColor: [200, 50, 50] } // Reddish color for low stock theme
            });

            doc.save("low_stock_report.pdf");
            logClientActivity('EXPORT_LOW_STOCK_REPORT_PDF', { items: dataToExport.length });
        }

        // --- BULK UPLOAD FUNCTIONS ---
        let isBulkMode = false;

        function resetBulkMode() {
            isBulkMode = true; 
            toggleBulkMode(); // Will flip to false (Single Entry)
        }

        function toggleBulkMode() {
            isBulkMode = !isBulkMode;
            const form = document.querySelector('#productForm > div'); // The grid div
            const bulk = document.getElementById('bulkUploadSection');
            const btn = document.getElementById('btnToggleBulk');
            const title = document.getElementById('modalTitle');
            const saveBtn = document.querySelector('#productForm .btn-save:not(#btnUploadBulk)');
            const uploadBtn = document.getElementById('btnUploadBulk');

            if (isBulkMode) {
                form.style.display = 'none';
                bulk.style.display = 'block';
                btn.innerHTML = '<i class="fas fa-pen"></i> Single Entry';
                title.textContent = 'Bulk Inventory Upload';
                saveBtn.style.display = 'none';
                uploadBtn.style.display = 'block';
                uploadBtn.disabled = true;
            } else {
                form.style.display = 'grid';
                bulk.style.display = 'none';
                btn.innerHTML = '<i class="fas fa-file-upload"></i> Bulk Upload';
                title.textContent = 'Add New Product';
                saveBtn.style.display = 'block';
                uploadBtn.style.display = 'none';
            }
        }

        function handleBulkFileSelect(input) {
            const file = input.files[0];
            if (file) {
                document.getElementById('bulkFileName').textContent = file.name;
                document.getElementById('btnUploadBulk').disabled = false;
            }
        }

        function downloadTemplate() {
            const data = [
                { "Product Name": "Pineapple (each)", "Category": "Fruits", "Cost": 8, "Markup": "25%", "Price": 10, "Current Stock": 40, "Physical Count": 40, "Batch Number": "B001", "Expiry Date": "30/03/2026", "Selling Unit": "Piece", "Packaging Unit": "Crate", "Items per Package": 12, "Reorder Level": 15 },
                { "Product Name": "Banana (bunch)", "Category": "Fruits", "Cost": 12, "Markup": "25%", "Price": 15, "Current Stock": 35, "Physical Count": 35, "Batch Number": "B002", "Expiry Date": "28/03/2026", "Selling Unit": "Bunch", "Packaging Unit": "Crate", "Items per Package": 10, "Reorder Level": 10 },
                { "Product Name": "Watermelon (each)", "Category": "Fruits", "Cost": 18, "Markup": "30%", "Price": 23.4, "Current Stock": 20, "Physical Count": 20, "Batch Number": "B003", "Expiry Date": "05/03/2026", "Selling Unit": "Piece", "Packaging Unit": "Crate", "Items per Package": 8, "Reorder Level": 8 },
                { "Product Name": "Tomatoes (kg)", "Category": "Vegetables", "Cost": 5, "Markup": "35%", "Price": 6.75, "Current Stock": 60, "Physical Count": 60, "Batch Number": "B008", "Expiry Date": "27/02/2026", "Selling Unit": "Kg", "Packaging Unit": "Crate", "Items per Package": 25, "Reorder Level": 20 },
                { "Product Name": "Rice (5kg bag)", "Category": "Grains", "Cost": 35, "Markup": "20%", "Price": 42, "Current Stock": 50, "Physical Count": 50, "Batch Number": "B013", "Expiry Date": "30/08/2026", "Selling Unit": "Bag", "Packaging Unit": "Sack", "Items per Package": 10, "Reorder Level": 15 },
                { "Product Name": "Sugar (1kg)", "Category": "Groceries", "Cost": 8, "Markup": "25%", "Price": 10, "Current Stock": 70, "Physical Count": 70, "Batch Number": "B014", "Expiry Date": "30/09/2026", "Selling Unit": "Pack", "Packaging Unit": "Carton", "Items per Package": 24, "Reorder Level": 20 },
                { "Product Name": "Cooking Oil (1L)", "Category": "Groceries", "Cost": 15, "Markup": "20%", "Price": 18, "Current Stock": 55, "Physical Count": 55, "Batch Number": "B016", "Expiry Date": "30/10/2026", "Selling Unit": "Bottle", "Packaging Unit": "Carton", "Items per Package": 12, "Reorder Level": 20 }
            ];

            // Create worksheet
            const ws = XLSX.utils.json_to_sheet(data);
            
            // Adjust column widths
            const wscols = Object.keys(data[0]).map(k => ({ wch: k.length + 5 }));
            ws['!cols'] = wscols;

            // Create workbook
            const wb = XLSX.utils.book_new();
            XLSX.utils.book_append_sheet(wb, ws, "Inventory");
            
            // Save
            XLSX.writeFile(wb, "inventory_template.xlsx");
        }

        async function submitBulkUpload() {
            function validateBulkFile(file) {
                const allowedExtensions = /(\.xlsx|\.xls|\.csv)$/i;
                if (!allowedExtensions.exec(file.name)) {
                    alert('Invalid file type. Only .xlsx, .xls, and .csv files are allowed.');
                    return false;
                }
                return true;
            }

            // Add this function to your script
            function isValidExcelDate(date) {
                return date instanceof Date && !isNaN(date);
            }
            const input = document.getElementById('bulkFileInput');
            const file = input.files[0];
            if (!file) return;

            const btn = document.getElementById('btnUploadBulk');
            const status = document.getElementById('bulkUploadStatus');
            
            btn.disabled = true;
            btn.textContent = 'Uploading...';
            status.style.display = 'none';

            if (!validateBulkFile(file)) return;

            const formData = new FormData();
            formData.append('file', file);

            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch('/api/products/bulk', {
                    method: 'POST',
                    headers: { 'Authorization': `Bearer ${token}` },
                    body: formData
                });

                const data = await res.json();
                status.style.display = 'block';
                
                if (data.success) {
                    status.innerHTML = `<div style="color:green; background:#e8f5e9; padding:10px; border-radius:6px;">
                        ✅ Success! Added: ${data.results.success}, Failed: ${data.results.failed}
                    </div>`;
                    // refresh data views
                    loadInventory();
                    loadCategories(); // ensure new categories appear in dropdowns/tables
                    setTimeout(() => {
                        if(data.results.failed === 0) closeModal();
                    }, 2000);
                } else {
                    status.innerHTML = `<div style="color:red; background:#ffebee; padding:10px; border-radius:6px;">
                        ❌ Error: ${data.message}
                    </div>`;
                }
            } catch (e) {
                console.error(e);
                status.style.display = 'block';
                status.innerHTML = `<div style="color:red;">❌ Connection Error</div>`;
            } finally {
                btn.disabled = false;
                btn.textContent = 'Upload Now';
            }
        }

        // --- SUPPLIER FUNCTIONS ---
        async function loadSuppliers() {
            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch('/api/suppliers', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (res.ok) suppliers = await res.json();
                filteredSuppliers = [...suppliers];
            } catch (e) {
                console.error("Error loading suppliers", e);
            }

            renderSupplierTable();
            
            // Populate PO dropdown
            const poSelect = document.getElementById('poSupplier');
            if(poSelect) poSelect.innerHTML = suppliers.map(s => `<option value="${s.id}">${s.name}</option>`).join('');
        }

        function renderSupplierTable() {
            const tbody = document.getElementById('supplierTable');
            const start = (supPage - 1) * supRows;
            const end = start + supRows;
            const pageData = filteredSuppliers.slice(start, end);

            tbody.innerHTML = pageData.length ? pageData.map(s => `
                <tr>
                    <td data-label="Supplier">${s.name}</td>
                    <td data-label="Contact">${s.contact_person || s.contact || '-'}</td>
                    <td data-label="Phone/Email">${s.phone || '-'}</td>
                    <td data-label="Address">${s.address || '-'}</td>
                    <td data-label="Status"><span class="stock-badge stock-ok">${s.status || 'Active'}</span></td>
                    <td data-label="Actions">
                        <button class="action-btn btn-edit" onclick="editSupplier(${s.id})" title="Edit"><i class="fas fa-edit"></i></button>
                        <button class="action-btn btn-delete" onclick="deleteSupplier(${s.id})" title="Delete"><i class="fas fa-trash"></i></button>
                    </td>
                </tr>
            `).join('') : '<tr><td colspan="6" style="text-align:center; padding:20px;">No suppliers found</td></tr>';
            updatePagination('sup', filteredSuppliers.length, supPage, supRows);
        }

        function openSupplierModal() { 
            document.getElementById('supplierForm').reset();
            document.getElementById('supId').value = '';
            document.getElementById('supplierModalTitle').textContent = 'Add Supplier';
            document.getElementById('supplierModal').classList.add('active'); 
        }

        function editSupplier(id) {
            const supplier = suppliers.find(s => s.id === id);
            if (!supplier) return;
            
            document.getElementById('supId').value = supplier.id;
            document.getElementById('supName').value = supplier.name;
            document.getElementById('supContact').value = supplier.contact_person || supplier.contact || '';
            document.getElementById('supPhone').value = supplier.phone || '';
            document.getElementById('supEmail').value = supplier.email || '';
            document.getElementById('supAddress').value = supplier.address || '';
            
            document.getElementById('supplierModalTitle').textContent = 'Edit Supplier';
            document.getElementById('supplierModal').classList.add('active');
        }

        async function saveSupplier(e) {
            e.preventDefault();
            const idInput = document.getElementById('supId').value;
            const isEdit = idInput !== '';
            
            const supplierData = {
                name: document.getElementById('supName').value,
                contact: document.getElementById('supContact').value,
                phone: document.getElementById('supPhone').value,
                email: document.getElementById('supEmail').value,
                address: document.getElementById('supAddress').value
            };

            try {
                const token = localStorage.getItem('authToken');
                let endpoint = '/api/suppliers';
                let method = 'POST';

                if (isEdit) {
                    endpoint = `/api/suppliers/${idInput}`;
                    method = 'PUT';
                }

                const res = await fetch(endpoint, {
                    method: method,
                    headers: { 
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify(supplierData)
                });

                if (res.ok) {
                    showNotification(isEdit ? "Supplier updated successfully" : "Supplier added successfully", "success");
                    document.getElementById('supplierModal').classList.remove('active');
                    loadSuppliers();
                } else {
                    const data = await res.json();
                    showNotification(data.message || "Failed to save supplier", "error");
                }
            } catch (err) {
                showNotification("Network error saving supplier", "error");
            }
        }

        let supplierToDelete = null;

        function deleteSupplier(id) {
            supplierToDelete = id;
            document.getElementById('deleteSupplierModal').classList.add('active');
        }

        async function confirmDeleteSupplier() {
            if (supplierToDelete !== null) {
                try {
                    const token = localStorage.getItem('authToken');
                    const res = await fetch(`/api/suppliers/${supplierToDelete}`, {
                        method: 'DELETE',
                        headers: { 'Authorization': `Bearer ${token}` }
                    });
                    
                    if (res.ok) {
                        showNotification("Supplier deleted successfully", "success");
                        closeDeleteSupplierModal();
                        loadSuppliers();
                    } else {
                        const data = await res.json();
                        showNotification(data.message || "Failed to delete supplier", "error");
                        closeDeleteSupplierModal();
                    }
                } catch (e) {
                    showNotification("Network error deleting supplier", "error");
                    closeDeleteSupplierModal();
                }
            }
        }

        function closeDeleteSupplierModal() {
            supplierToDelete = null;
            document.getElementById('deleteSupplierModal').classList.remove('active');
        }

        function filterSuppliers() {
            const input = document.getElementById('supplierSearch');
            const filter = input.value.toLowerCase();
            
            filteredSuppliers = suppliers.filter(s => {
                const name = (s.name || '').toLowerCase();
                const contact = (s.contact_person || s.contact || '').toLowerCase();
                return name.includes(filter) || contact.includes(filter);
            });
            
            supPage = 1;
            renderSupplierTable();
        }

        function filterPOs() {
            clearTimeout(poSearchTimer);
            poSearchTimer = setTimeout(() => { poPage = 1; loadPOs(); }, 250);
        }

        // --- PROCUREMENT FUNCTIONS ---
        async function loadPOs() {
            try {
                const token = localStorage.getItem('authToken');
                const search = document.getElementById('poSearch')?.value.trim() || '';
                const res = await fetch(`/api/purchase-orders?page=${poPage}&limit=${poRows}&search=${encodeURIComponent(search)}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (res.ok) {
                    const data = await res.json();
                    allPurchaseOrders = data.rows;
                    poTotal = data.total;
                    poPage = data.page;
                }
                filteredPOs = allPurchaseOrders;
            } catch (e) { console.error(e); }

            renderPOTable();
            renderReceivingTable();
        }

        function renderPOTable() {
            const tbody = document.getElementById('poTable');
            const pageData = filteredPOs;
            
            tbody.innerHTML = pageData.length ? pageData.map(p => {
                // Map new schema fields
                const id = p.PO_ID || p.id;
                // const supplierId = p.SupplierID || p.supplier_id;
                const total = p.TotalValue || p.total_amount || 0;
                const status = p.Status || p.status;
                
                // Resolve Supplier Name from ID
                // const supplier = suppliers.find(s => s.id == supplierId);
                const supplierName = p.supplier_name || 'Unknown';

                return `
                    <tr>
                        <td data-label="PO #">#${id}</td>
                        <td data-label="Supplier">${supplierName}</td>
                        <td data-label="Total">${formatCurrency(total)}</td>
                        <td data-label="Status"><span class="stock-badge ${status === 'Received' ? 'stock-ok' : 'stock-low'}">${status}</span></td>
                        <td data-label="Action"><button onclick="viewPO(${id})" title="View Details" style="padding: 5px 15px; background: #f0f7ff; color: var(--primary-color); border: 1px solid #b3e5fc; border-radius: 6px; cursor: pointer; font-weight: 500; font-size: 13px;">View</button></td>
                    </tr>
                `;
            }).join('') : '<tr><td colspan="5" style="text-align:center;">No POs found</td></tr>';
            updatePagination('po', poTotal, poPage, poRows);
        }

        // Receiving: asks the server for one page of the chosen status and search (debounced)
        let recvTimer = null;
        function renderReceivingTable() {
            clearTimeout(recvTimer);
            recvTimer = setTimeout(loadReceiving, 200);
        }

        async function loadReceiving() {
            const token = localStorage.getItem('authToken');
            const status = document.getElementById('receivingStatusFilter').value;
            const search = (document.getElementById('receivingSearch').value || '').trim();
            try {
                const res = await fetch(`/api/purchase-orders?status=${encodeURIComponent(status)}&search=${encodeURIComponent(search)}&page=${recvPage}&limit=${recvRows}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (!res.ok) throw new Error('Could not load orders');
                const data = await res.json();
                filteredReceiving = data.rows;
                recvTotal = data.total;
                recvPage = data.page;
            } catch (e) { console.error(e); }
            drawReceivingTable();
        }

        function drawReceivingTable() {
            const recvList = document.getElementById('receivingList');
            const pageData = filteredReceiving;

            recvList.innerHTML = pageData.length ? pageData.map(p => {
                const id = p.PO_ID || p.id;
                // const supplierId = p.SupplierID || p.supplier_id;
                // const supplier = suppliers.find(s => s.id == supplierId);
                const supplierName = p.supplier_name || 'Unknown';
                const total = p.TotalValue || p.total_amount || 0;
                const status = p.Status || p.status;
                const isPending = status === 'Pending';
                const statusClass = isPending ? 'stock-low' : 'stock-ok';

                return `
                    <tr>
                        <td data-label=""><input aria-label="Select delivery" type="checkbox" class="receiving-check" value="${id}" ${!isPending ? 'disabled' : ''}></td>
                        <td data-label="PO #">#${id}</td>
                        <td data-label="Supplier">${supplierName}</td>
                        <td data-label="Total">${formatCurrency(total)}</td>
                        <td data-label="Status"><span class="stock-badge ${statusClass}">${status}</span></td>
                        <td data-label="Actions">
                            <button onclick="viewPO(${id})" title="View Details" style="padding: 5px 15px; background: #f0f7ff; color: var(--primary-color); border: 1px solid #b3e5fc; border-radius: 6px; cursor: pointer; font-weight: 500; font-size: 13px; margin-right: 5px;">View</button>
                            ${isPending ? `<button onclick="receiveGoods(${id})" style="padding: 5px 15px; background: var(--secondary-color); color: white; border: none; border-radius: 6px; cursor: pointer; font-weight: 500; font-size: 13px;">Receive</button>` : ''}
                        </td>
                    </tr>
                `;
            }).join('') : '<tr><td colspan="6" style="text-align:center; padding:20px; color:#5f6470;">No orders found matching criteria.</td></tr>';
            updatePagination('recv', recvTotal, recvPage, recvRows);
        }

        function openPOModal() {
            poItems = [];
            updatePOList();
            
            // Set Date
            const dateEl = document.getElementById('poDateDisplay');
            if(dateEl) dateEl.textContent = new Date().toLocaleDateString();

            // Populate products dropdown
            const prodSelect = document.getElementById('poProduct');
            prodSelect.innerHTML = '<option value="">-- Select Product --</option>' + products.map(p => `<option value="${p.barcode}" data-price="${p.price}">${p.name}</option>`).join('');
            
            
            document.getElementById('poModal').classList.add('active');
        }

        async function viewPO(id) {
            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch(`/api/purchase-orders/${id}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (!res.ok) throw new Error("PO not found");
                
                const po = await res.json();
                const supplierName = po.supplier_name || 'Unknown';

                document.getElementById('viewPOId').textContent = po.id;
                document.getElementById('viewPOSupplier').textContent = supplierName;
                document.getElementById('viewPODate').textContent = new Date(po.created_at).toLocaleString();
                document.getElementById('viewPOStatus').textContent = po.status;
                
                const tbody = document.getElementById('viewPOItems');
                tbody.innerHTML = (po.items || []).map(item => `
                    <tr>
                        <td style="padding:8px; border-bottom:1px solid #eee;">${item.name || item.product_barcode}</td>
                        <td style="padding:8px; text-align:center; border-bottom:1px solid #eee;">${item.quantity}</td>
                        <td style="padding:8px; text-align:right; border-bottom:1px solid #eee;">${formatCurrency(item.unit_cost)}</td>
                        <td style="padding:8px; text-align:right; border-bottom:1px solid #eee;">${formatCurrency(item.quantity * item.unit_cost)}</td>
                    </tr>
                `).join('');

                document.getElementById('viewPOTotal').textContent = formatCurrency(po.total_amount);
                document.getElementById('viewPOModal').classList.add('active');
            } catch (e) {
                console.error(e);
                showNotification("Error loading PO details", "error");
            }
        }

        // Stock already held, so the order is sized with that in view
        function showPoStock() {
            const p = products.find(x => String(x.barcode) === document.getElementById('poProduct').value);
            document.getElementById('poStock').textContent = p ? `In stock now: ${p.stock ?? 0}` : '';
        }

        function addPOItem() {
            const select = document.getElementById('poProduct');
            if (!select.value) return showNotification("Please select a product", "error");
            const barcode = select.value;
            const name = select.options[select.selectedIndex].text;
            const qty = parseInt(document.getElementById('poQty').value);
            const cost = parseFloat(document.getElementById('poCost').value);

            if (isNaN(qty) || qty <= 0) return showNotification("Please enter a valid quantity", "error");
            if (isNaN(cost) || cost < 0) return showNotification("Please enter a valid cost", "error");

            if (qty > 0 && !isNaN(cost)) {
                poItems.push({ barcode, name, qty, cost });
                updatePOList();
                document.getElementById('poQty').value = '';
                // document.getElementById('poCost').value = ''; // Optional: keep cost for faster entry
            }
        }

        function updatePOList() {
            const tbody = document.getElementById('poItemsTableBody');
            const emptyState = document.getElementById('poEmptyState');
            const totalEl = document.getElementById('poTotal');
            
            if (!tbody) return;

            let total = 0;
            
            if (poItems.length === 0) {
                tbody.innerHTML = '';
                if(emptyState) emptyState.style.display = 'block';
            } else {
                if(emptyState) emptyState.style.display = 'none';
                tbody.innerHTML = poItems.map((item, i) => {
                    const lineTotal = item.qty * item.cost;
                    total += lineTotal;
                    return `
                        <tr>
                            <td style="padding:8px; border-bottom:1px solid #eee;">${item.name}</td>
                            <td style="padding:8px; text-align:center; border-bottom:1px solid #eee;">${item.qty}</td>
                            <td style="padding:8px; text-align:right; border-bottom:1px solid #eee;">${formatCurrency(item.cost)}</td>
                            <td style="padding:8px; text-align:right; border-bottom:1px solid #eee;">${formatCurrency(lineTotal)}</td>
                            <td style="padding:8px; text-align:center; border-bottom:1px solid #eee;">
                                <button aria-label="Remove item" type="button" onclick="removePOItem(${i})" style="color:#7a0a14; background:none; border:none; cursor:pointer;"><i class="fas fa-times"></i></button>
                            </td>
                        </tr>
                    `;
                }).join('');
            }
            if(totalEl) totalEl.textContent = total.toFixed(2);
        }

        function removePOItem(index) {
            poItems.splice(index, 1);
            updatePOList();
        }

        async function createPO(e) {
            e.preventDefault();
            
            // Auto-add item if user filled inputs but forgot to click '+'
            const pendingProd = document.getElementById('poProduct').value;
            const pendingQty = document.getElementById('poQty').value;
            if (poItems.length === 0 && pendingProd && pendingQty) {
                addPOItem();
            }

            const supplierId = document.getElementById('poSupplier').value;
            const total = parseFloat(document.getElementById('poTotal').textContent);
            
            if (poItems.length === 0) return showNotification("Please add items to the order first.", "error");

            const poData = {
                supplierId: supplierId,
                total: total,
                items: poItems
            };

            const token = localStorage.getItem('authToken');
            try {
                const res = await fetch('/api/purchase-orders', {
                    method: 'POST',
                    headers: { 
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify(poData)
                });

                if (res.ok) {
                    document.getElementById('poModal').classList.remove('active');
                    loadPOs();
                    showNotification("Purchase Order created successfully.", "success");
                } else {
                    showNotification("Error creating Purchase Order", "error");
                }
            } catch (e) {
                console.error(e);
                showNotification("Server error", "error");
            }
        }

        let currentReceivingPO = null;

        async function receiveGoods(id) {
            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch(`/api/purchase-orders/${id}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (!res.ok) throw new Error("PO not found");
                const po = await res.json();
                currentReceivingPO = po;

                document.getElementById('recvInvoiceNo').value = '';
                document.getElementById('recvInvoiceFile').value = '';
                document.getElementById('recvPOId').textContent = po.id;
                document.getElementById('recvPOSupplier').textContent = po.supplier_name || 'Unknown';
                
                const tbody = document.getElementById('recvItemsBody');
                tbody.innerHTML = po.items.map(item => `
                    <tr data-barcode="${item.product_barcode}">
                        <td style="padding:10px; border-bottom:1px solid #eee;">
                            ${item.name}<br><small style="color:#666;">${item.product_barcode}</small>
                        </td>
                        <td style="padding:10px; text-align:center; border-bottom:1px solid #eee;">
                            ${item.quantity}
                        </td>
                        <td style="padding:10px; border-bottom:1px solid #eee;">
                            <input aria-label="Quantity received" type="number" class="recv-qty" value="${item.quantity}" min="0" style="width:100%; padding:8px; border:1px solid #ddd; border-radius:4px; text-align:center;">
                        </td>
                        <td style="padding:10px; border-bottom:1px solid #eee;">
                            <input type="text" class="recv-batch" placeholder="Auto-generate if empty" style="width:100%; padding:8px; border:1px solid #ddd; border-radius:4px;">
                        </td>
                        <td style="padding:10px; border-bottom:1px solid #eee;">
                            <input aria-label="Expiry date" type="date" class="recv-expiry" style="width:100%; padding:8px; border:1px solid #ddd; border-radius:4px;">
                        </td>
                    </tr>
                `).join('');

                document.getElementById('receiveGoodsModal').classList.add('active');
            } catch (e) {
                console.error(e);
                showNotification("Error loading PO details", "error");
            }
        }

        async function submitGoodsReceipt() {
            if (!currentReceivingPO) return;
            
            const items = [];
            document.querySelectorAll('#recvItemsBody tr').forEach(row => {
                items.push({
                    product_barcode: row.dataset.barcode,
                    quantity_received: row.querySelector('.recv-qty').value,
                    batch_number: row.querySelector('.recv-batch').value.trim(),
                    expiry_date: row.querySelector('.recv-expiry').value
                });
            });

            const invoiceNo = document.getElementById('recvInvoiceNo').value;
            const invoiceFile = document.getElementById('recvInvoiceFile').files[0];

            const payload = {
                invoiceNumber: invoiceNo,
                receivedItems: items,
                invoiceFile: null
            };

            if (invoiceFile) {
                try {
                    const toBase64 = file => new Promise((resolve, reject) => {
                        const reader = new FileReader();
                        reader.readAsDataURL(file);
                        reader.onload = () => resolve(reader.result);
                        reader.onerror = error => reject(error);
                    });
                    payload.invoiceFile = await toBase64(invoiceFile);
                } catch (e) { console.error("File processing error", e); }
            }

            const token = localStorage.getItem('authToken');
            try {
                const res = await fetch(`/api/purchase-orders/${currentReceivingPO.id}/receive`, {
                    method: 'POST',
                    headers: { 
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify(payload)
                });

                if (res.ok) {
                    document.getElementById('receiveGoodsModal').classList.remove('active');
                    await loadPOs();
                    await loadInventory();
                    showNotification("Goods received and batches created.", "success");
                } else {
                    const data = await res.json();
                    showNotification(data.message || "Error receiving goods", "error");
                }
            } catch (e) {
                console.error(e);
                showNotification("Server error", "error");
            }
        }

        function toggleSelectAllReceiving(source) {
            const checkboxes = document.querySelectorAll('.receiving-check');
            checkboxes.forEach(chk => {
                if(chk.closest('tr').style.display !== 'none') {
                    chk.checked = source.checked;
                }
            });
        }

        async function receiveSelected() {
            const checkboxes = document.querySelectorAll('.receiving-check:checked');
            if (checkboxes.length === 0) return showNotification("No orders selected", "error");
            
            if (!confirm(`Receive ${checkboxes.length} selected orders?`)) return;
            
            const token = localStorage.getItem('authToken');
            for (const chk of checkboxes) {
                const id = chk.value;
                await fetch(`/api/purchase-orders/${id}/receive`, { 
                    method: 'POST',
                    headers: { 'Authorization': `Bearer ${token}` }
                });
            }

            loadPOs();
            loadInventory();
            showNotification("Selected orders received.", "success");
            const selectAll = document.getElementById('selectAllReceiving');
            if(selectAll) selectAll.checked = false;
        }

        // --- DISTRIBUTION FUNCTIONS ---
        async function loadTransfers() {
            try {
                const token = localStorage.getItem('authToken');
                // One page of transfers, with the search applied on the server
                const search = document.getElementById('transferSearch')?.value.trim() || '';
                const res = await fetch(`/api/transfers?page=${transPage}&limit=${transRows}&search=${encodeURIComponent(search)}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (!res.ok) throw new Error('Could not load transfers');
                const data = await res.json();
                transfers = data.rows;
                filteredTransfers = data.rows;
                transTotal = data.total;
                transPage = data.page;
                renderTransferTable();
            } catch(e) { console.error(e); }
        }

        function renderTransferTable() {
            const tbody = document.getElementById('transferTable');
            const pageData = filteredTransfers;

            tbody.innerHTML = pageData.length ? pageData.map(t => {
                    const status = t.status || 'In Transit';
                    const statusClass = status === 'Received' ? 'stock-ok' : 'stock-low'; 
                    
                    return `
                        <tr>
                            <td data-label="Transfer ID">#${t.id}</td>
                            <td data-label="From">${t.from_location}</td>
                            <td data-label="To">${t.to_location}</td>
                            <td data-label="Status"><span class="stock-badge ${statusClass}">${status}</span></td>
                            <td data-label="Actions">
                                <button class="action-btn btn-print" onclick="viewTransfer(${t.id})" title="View Details"><i class="fas fa-eye"></i></button>
                                <button class="action-btn ${status === 'In Transit' ? 'btn-receive' : 'btn-disabled'}"
                                    onclick="${status === 'In Transit' ? `receiveTransfer(${t.id})` : ''}"
                                    ${status !== 'In Transit' ? 'disabled' : ''}>
                                    ${status === 'In Transit' ? '<i class="fas fa-check"></i> Receive' : 'Received'}
                                </button>
                            </td>
                        </tr>
                    `;
                }).join('') : '<tr><td colspan="5" style="text-align:center;">No transfers found</td></tr>';
            updatePagination('trans', transTotal, transPage, transRows);
        }
        
        async function openTransferModal() { 
            transferItems = [];
            updateTransferList();

            // Show current user info
            const userBranch = currentUser && currentUser.store_location ? currentUser.store_location : 'Main Warehouse';

            // Set From Location (Fixed to User Branch)
            document.getElementById('trFrom').value = userBranch;
            document.getElementById('trFromDisplay').value = userBranch;

            // Fetch branches from API and populate To Location
            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch('/api/branches', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                let branches = [];
                if (res.ok) {
                    branches = await res.json();
                }
                
                // Use branch names from API, fallback to hardcoded if empty
                const locations = branches.length > 0 
                    ? branches.map(b => b.name || b.location) 
                    : ['Main Warehouse', 'Accra Branch', 'Kumasi Branch', 'Accra Central'];
                
                const toSelect = document.getElementById('trTo');
                toSelect.innerHTML = '<option value="">-- Select Destination --</option>' + 
                    locations.filter(l => l !== userBranch).map(l => `<option value="${l}">${l}</option>`).join('');
            } catch (e) {
                console.error('Failed to load branches:', e);
                // Fallback to hardcoded list
                const locations = ['Main Warehouse', 'Accra Branch', 'Kumasi Branch', 'Accra Central'];
                const toSelect = document.getElementById('trTo');
                toSelect.innerHTML = '<option value="">-- Select Destination --</option>' + 
                    locations.filter(l => l !== userBranch).map(l => `<option value="${l}">${l}</option>`).join('');
            }

            document.getElementById('transferProductSearch').value = '';
            document.getElementById('transferProduct').value = '';
            document.getElementById('transferSearchSuggestions').style.display = 'none';
            
            // Reset other fields
            document.getElementById('transferBatch').innerHTML = '<option value="">Batch (Auto)</option>';
            document.getElementById('transferQty').value = '';
            document.getElementById('stockSummaryDisplay').innerHTML = '<i class="fas fa-info-circle"></i> <span>Select a product to view stock availability.</span>';
            document.getElementById('stockSummaryDisplay').style.background = '#e3f2fd';
            document.getElementById('stockSummaryDisplay').style.color = '#0d47a1';

            document.getElementById('transferModal').classList.add('active'); 
        }

        function handleTransferProductSearch() {
            const query = document.getElementById('transferProductSearch').value.toLowerCase().trim();
            const box = document.getElementById('transferSearchSuggestions');
            if (query.length < 2) { box.style.display = 'none'; return; }

            const matches = products.filter(p => {
                const name = (p.name || '').toLowerCase();
                const barcode = (p.barcode || '').toLowerCase();
                return name.includes(query) || barcode.includes(query);
            }).slice(0, 10);

            if (matches.length > 0) {
                box.innerHTML = matches.map(p => `
                    <div class="suggestion-item" onclick="selectTransferProduct('${p.barcode}', '${p.name.replace(/'/g, "\\'")}', ${p.id})">
                        <div><strong>${p.name}</strong><div style="font-size:12px; color:#5f6470;">${p.barcode}</div></div>
                        <div style="font-weight:bold; color:var(--primary-color); font-size:12px;">${formatCurrency(p.price)}</div>
                    </div>`).join('');
                box.style.display = 'block';
            } else { box.style.display = 'none'; }
        }

        function selectTransferProduct(barcode, name, productId) {
            document.getElementById('transferProductSearch').value = name;
            const hiddenInput = document.getElementById('transferProduct');
            hiddenInput.value = barcode;
            hiddenInput.dataset.name = name;
            hiddenInput.dataset.productId = productId;
            document.getElementById('transferSearchSuggestions').style.display = 'none';
            checkTransferBatch();
        }

        async function checkTransferBatch() {
            const barcode = document.getElementById('transferProduct').value;
            const fromLoc = document.getElementById('trFrom').value; // Use hidden input
            const batchSelect = document.getElementById('transferBatch');
            batchSelect.innerHTML = '<option value="">Batch (Auto)</option>';
            
            const product = products.find(p => p.barcode === barcode);
            const stockSummaryDisplay = document.getElementById('stockSummaryDisplay');
            
            if (!barcode) {
                stockSummaryDisplay.innerHTML = '<i class="fas fa-info-circle"></i> <span>Select a product to view stock availability.</span>';
                stockSummaryDisplay.style.background = '#e3f2fd';
                stockSummaryDisplay.style.color = '#0d47a1';
                return;
            }

            // Get correct branch mapping for stock lookup
            let mappedFromLoc = fromLoc;
            try {
                const token = localStorage.getItem('authToken');
                const mappingRes = await fetch('/api/branch-mapping', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (mappingRes.ok) {
                    const mappingData = await mappingRes.json();
                    if (mappingData.mappedLocation && fromLoc === mappingData.originalLocation) {
                        mappedFromLoc = mappingData.mappedLocation;
                    }
                }
            } catch (e) {
                console.error('Failed to get branch mapping:', e);
            }

            // Show selected product availability at source
            if (product && fromLoc) {
                // Parse stock_levels if it's a string
                let stockLevels = product.stock_levels || {};
                if (typeof stockLevels === 'string') {
                    try { stockLevels = JSON.parse(stockLevels); } catch (e) { stockLevels = {}; }
                }
                
                // Try multiple possible branch name keys
                let available = 0;
                const possibleKeys = [mappedFromLoc, fromLoc, product.branch].filter(Boolean);
                
                for (const key of possibleKeys) {
                    if (stockLevels[key] !== undefined) {
                        available = parseInt(stockLevels[key]) || 0;
                        if (available > 0) break;
                    }
                }
                
                // Fallback to total stock if no branch-specific stock found
                if (available === 0 && product.stock > 0) {
                    available = product.stock;
                }
                
                if (available > 0) {
                    document.getElementById('transferProduct').dataset.available = available;
                    stockSummaryDisplay.innerHTML = `<i class="fas fa-check-circle"></i> <span><strong>${product.name}</strong>: ${available} units available at ${fromLoc}</span>`;
                    stockSummaryDisplay.style.background = '#e8f5e9';
                    stockSummaryDisplay.style.color = '#27ae60';
                } else {
                    document.getElementById('transferProduct').dataset.available = 0;
                    stockSummaryDisplay.innerHTML = `<i class="fas fa-exclamation-triangle"></i> <span><strong>${product.name}</strong>: 0 units available at ${fromLoc}. Cannot transfer.</span>`;
                    stockSummaryDisplay.style.background = '#ffebee';
                    stockSummaryDisplay.style.color = '#7a0a14';
                }
            }

            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch(`/api/batches/product/${barcode}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (res.ok) {
                    const batches = await res.json();

                    if (batches.length > 0) {
                        batches.forEach(b => {
                            const opt = document.createElement('option');
                            opt.value = b.batch_number;
                            opt.textContent = `${b.batch_number} (Qty: ${b.quantity_available})`;
                            batchSelect.appendChild(opt);
                        });
                    } else {
                        batchSelect.innerHTML = '<option value="">No active batches found</option>';
                    }
                }
            } catch (e) { console.error(e); }
        }

        function addTransferItem() {
            const hiddenInput = document.getElementById('transferProduct');
            if (!hiddenInput.value) return showNotification("Please search and select a product", "error");
            const barcode = hiddenInput.value;
            const name = hiddenInput.dataset.name;
            const productId = hiddenInput.dataset.productId;
            
            const batchSelect = document.getElementById('transferBatch');
            const batch = batchSelect.value;
            
            const qty = parseInt(document.getElementById('transferQty').value);

            if (isNaN(qty) || qty <= 0) return showNotification("Please enter a valid quantity", "error");

            // Add item with product_id for accurate stock tracking
            const item = { barcode, name, qty, product_id: productId, available: Number(document.getElementById('transferProduct').dataset.available) };
            if (batch) item.batch = batch;
            
            transferItems.push(item);
            updateTransferList();
            document.getElementById('transferQty').value = '';
            document.getElementById('transferProductSearch').value = '';
            hiddenInput.value = '';
            hiddenInput.dataset.productId = '';
            hiddenInput.dataset.name = '';
            batchSelect.value = '';
        }

        function downloadTransferTemplate() {
            const data = [
                { "Product": "Fresh Tomatoes", "Transfer Quantity": 10 },
                { "Product": "5127999988480", "Transfer Quantity": 5 }
            ];
            const ws = XLSX.utils.json_to_sheet(data);
            const wb = XLSX.utils.book_new();
            XLSX.utils.book_append_sheet(wb, ws, "Transfers");
            XLSX.writeFile(wb, "stock_transfer_template.csv");
        }

        function handleTransferBulkFile(input) {
            const file = input.files[0];
            if (!file) return;

            const reader = new FileReader();
            reader.onload = (e) => {
                try {
                    const data = new Uint8Array(e.target.result);
                    const workbook = XLSX.read(data, { type: 'array' });
                    const sheet = workbook.Sheets[workbook.SheetNames[0]];
                    const json = XLSX.utils.sheet_to_json(sheet);
                    
                    let successCount = 0;
                    let errors = [];

                    json.forEach((row, index) => {
                        const barcode = String(row['Product'] || row['product'] || row['Barcode'] || row['barcode'] || '').trim();
                        const qty = parseInt(row['Transfer Quantity'] || row['transfer quantity'] || row['Quantity'] || row['quantity'] || row['Qty'] || 0);

                        if (!barcode || isNaN(qty) || qty <= 0) return;

                        // Search by barcode first, then try matching by exact name (case-insensitive)
                        let product = products.find(p => p.barcode === barcode);
                        if (!product) {
                            product = products.find(p => (p.name || '').toLowerCase().trim() === barcode.toLowerCase());
                        }

                        if (!product) {
                            errors.push(`Row ${index + 2}: Product not found (${barcode})`);
                            return;
                        }

                        transferItems.push({ barcode: product.barcode, name: product.name, qty });
                        successCount++;
                    });

                    updateTransferList();
                    input.value = '';
                    if (errors.length > 0) showNotification(`Imported ${successCount} items. Errors: ${errors.length}`, "warning");
                    else showNotification(`Successfully imported ${successCount} items.`, "success");
                } catch (err) { console.error(err); showNotification("Error parsing file", "error"); }
            };
            reader.readAsArrayBuffer(file);
        }

        function updateTransferList() {
            const tbody = document.getElementById('transferItemsTableBody');
            const emptyState = document.getElementById('transferEmptyState');
            if (!tbody) return;
            
            if (transferItems.length === 0) {
                tbody.innerHTML = '';
                if(emptyState) emptyState.style.display = 'block';
            } else {
                if(emptyState) emptyState.style.display = 'none';
                tbody.innerHTML = transferItems.map((item, i) => `
                    <tr>
                        <td style="padding:8px;">${item.name}${Number.isFinite(item.available) ? `<br><span style="font-size:12px; color:#474c58;">Here now: ${item.available}, after this: ${item.available - transferItems.slice(0, i + 1).filter(x => x.barcode === item.barcode).reduce((sum, x) => sum + x.qty, 0)}</span>` : ''}</td>
                        <td style="padding:8px; color:#666; font-size:12px;">${item.batch || 'Auto'}</td>
                        <td style="padding:8px; text-align:center;">${item.qty}</td>
                        <td style="padding:8px; text-align:center;">
                            <button aria-label="Remove item" type="button" onclick="transferItems.splice(${i}, 1); updateTransferList();" style="color:#7a0a14; background:none; border:none; cursor:pointer;"><i class="fas fa-times"></i></button>
                        </td>
                    </tr>
                `).join('');
            }
        }
        
        async function createTransfer(e) {
            e.preventDefault();
            if (transferItems.length === 0) return showNotification("Please add items to transfer", "error");

            // Disable button and fade out to prevent duplicate transactions
            const submitBtn = e.target.querySelector('button[type="submit"]');
            const originalHTML = submitBtn.innerHTML;
            submitBtn.disabled = true;
            submitBtn.style.opacity = '0.5';
            submitBtn.style.cursor = 'not-allowed';
            submitBtn.innerHTML = '<i class="fas fa-spinner fa-spin"></i> Processing...';

            const from = document.getElementById('trFrom').value;
            const to = document.getElementById('trTo').value;

            if (from === to) {
                resetSubmitBtn();
                return showNotification("From and To locations cannot be the same.", "error");
            }

            function resetSubmitBtn() {
                submitBtn.disabled = false;
                submitBtn.style.opacity = '1';
                submitBtn.style.cursor = 'pointer';
                submitBtn.innerHTML = originalHTML;
            }

            // Get branch mapping for stock validation
            let mappedFrom = from;
            try {
                const token = localStorage.getItem('authToken');
                const mappingRes = await fetch('/api/branch-mapping', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (mappingRes.ok) {
                    const mappingData = await mappingRes.json();
                    if (mappingData.mappedLocation && from === mappingData.originalLocation) {
                        mappedFrom = mappingData.mappedLocation;
                    }
                }
            } catch (e) {
                console.error('Failed to get branch mapping:', e);
            }

            // Check stock and deduct
            for (const item of transferItems) {
                const product = products.find(p => p.barcode === item.barcode);
                
                // Parse stock_levels and check multiple possible branch keys
                let stockLevels = product?.stock_levels || {};
                if (typeof stockLevels === 'string') {
                    try { stockLevels = JSON.parse(stockLevels); } catch (e) { stockLevels = {}; }
                }
                
                // Try multiple possible branch name keys (same as display logic)
                let available = 0;
                const possibleKeys = [mappedFrom, from, product?.branch].filter(Boolean);
                
                for (const key of possibleKeys) {
                    if (stockLevels[key] !== undefined) {
                        available = parseInt(stockLevels[key]) || 0;
                        if (available > 0) break;
                    }
                }
                
                // Fallback to total stock if no branch-specific stock found
                if (available === 0 && product?.stock > 0) {
                    available = product.stock;
                }
                
                if (!product || available < item.qty) {
                    resetSubmitBtn();
                    return showNotification(`Not enough stock for ${item.name} at ${from}. Available: ${available}`, "error");
                }
                // Update the local stock_levels to prevent double counting in this session
                if (product.stock_levels) {
                    const usedKey = possibleKeys.find(k => product.stock_levels[k] !== undefined) || mappedFrom;
                    product.stock_levels[usedKey] = (parseInt(product.stock_levels[usedKey]) || available) - item.qty;
                }
            }

            const payload = {
                from: from,
                to: to,
                items: transferItems
            };
            
            const token = localStorage.getItem('authToken');
            try {
                const res = await fetch('/api/transfers', {
                    method: 'POST',
                    headers: { 
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify(payload)
                });
                if (res.ok) {
                    document.getElementById('transferModal').classList.remove('active');
                    loadTransfers();
                    loadInventory();
                    showNotification("Transfer initiated successfully.", "success");
                } else {
                    const data = await res.json();
                    showNotification(data.message || "Error creating transfer", "error");
                    resetSubmitBtn();
                }
            } catch (e) { 
                console.error(e);
                resetSubmitBtn();
            }
        }

        function receiveTransfer(id) {
            showConfirmation({
                title: 'Receive Transfer?',
                text: 'Are you sure you want to receive these items? This will update stock levels.',
                icon: 'fa-truck-loading',
                iconColor: 'var(--secondary-color)',
                confirmButtonText: 'Receive',
                confirmButtonColor: 'var(--secondary-color)',
                onConfirm: async () => {
                    const token = localStorage.getItem('authToken');
                    try {
                        const res = await fetch(`/api/transfers/${id}/receive`, { 
                            method: 'POST',
                            headers: { 'Authorization': `Bearer ${token}` }
                        });
                        if (res.ok) {
                            loadTransfers();
                            loadInventory();
                            showNotification("Transfer received and stock updated.", "success");
                        } else {
                            showNotification("Error receiving transfer", "error");
                        }
                    } catch (e) { console.error(e); }
                }
            });
        }

        async function viewTransfer(id) {
            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch(`/api/transfers/${encodeURIComponent(id)}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                const t = res.ok ? await res.json() : null;
                if (!t) return;

                document.getElementById('viewTrId').textContent = t.id;
                document.getElementById('viewTrFrom').textContent = t.from_location;
                document.getElementById('viewTrTo').textContent = t.to_location;
                
                const badge = document.getElementById('viewTrStatusBadge');
                badge.textContent = t.status;
                badge.className = `stock-badge ${t.status === 'Received' ? 'stock-ok' : 'stock-low'}`;

                const items = typeof t.items === 'string' ? JSON.parse(t.items) : t.items;
                document.getElementById('viewTrItems').innerHTML = items.map(i => `
                    <tr>
                        <td style="padding:12px 15px; border-bottom:1px solid #eee;">${i.name}</td>
                        <td style="padding:12px 15px; text-align:center; border-bottom:1px solid #eee; font-weight: 500;">${i.qty}</td>
                    </tr>
                `).join('');

                document.getElementById('viewTransferModal').classList.add('active');
            } catch(e) { console.error(e); }
        }

        let transSearchTimer = null;
        function filterTransfers() {
            clearTimeout(transSearchTimer);
            transSearchTimer = setTimeout(() => { transPage = 1; loadTransfers(); }, 250);
        }

        // --- STOCK TAKE FUNCTIONS ---
        function openStockTake() {
            const tbody = document.getElementById('stockTakeTable');
            tbody.innerHTML = products.map((p, i) => `
                <tr>
                    <td>${p.name} <br><small>${p.barcode}</small></td>
                    <td>${p.stock}</td>
                    <td><input aria-label="Counted quantity" type="number" class="phys-qty" data-id="${p.id}" data-barcode="${p.barcode}" data-system="${p.stock}" value="${p.stock}" style="width:80px; padding:5px;" onchange="calcVariance(this)"></td>
                    <td class="variance">0</td>
                </tr>
            `).join('');
            document.getElementById('stockTakeModal').classList.add('active');
        }

        function calcVariance(input) {
            const system = parseInt(input.dataset.system);
            const physical = parseInt(input.value);
            const variance = physical - system;
            const cell = input.parentElement.nextElementSibling;
            cell.textContent = variance > 0 ? `+${variance}` : variance;
            cell.style.color = variance === 0 ? '#333' : (variance > 0 ? 'green' : 'red');
        }

        async function submitStockTake() {
            if (!confirm("This will update the live stock levels. Continue?")) return;
            
            const adjustments = [];
            document.querySelectorAll('.phys-qty').forEach(input => {
                const barcode = input.dataset.barcode;
                const id = input.dataset.id;
                const physicalQty = parseInt(input.value);
                const systemQty = parseInt(input.dataset.system);
                
                if (physicalQty !== systemQty) {
                    adjustments.push({ id, barcode, physicalQty }); // id: the one product counted
                }
            });

            if (adjustments.length === 0) return showNotification("No changes detected.", "error");

            await fetch('/api/stock-take', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({ adjustments })
            });
            
            document.getElementById('stockTakeModal').classList.remove('active');
            loadInventory();
            showNotification("Stock updated successfully.", "success");
        }

        // --- YTD ANALYTICS ---
        let ytdDataCache = [];

        async function loadYTDStats() {
            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch('/api/analytics/ytd/all', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (res.status === 401 || res.status === 403) {
                    window.location.href = '/login';
                    return;
                }
                if (!res.ok) throw new Error("Failed to fetch data");
                
                const data = await res.json();
                
                // Merge sales data with full product list to show everything
                const breakdown = data.breakdown || [];
                ytdDataCache = products.map(p => {
                    const sales = breakdown.find(b => b.barcode === p.barcode);
                    return {
                        id: p.id,
                        name: p.name,
                        barcode: p.barcode,
                        category: p.category || 'General',
                        qty: sales ? sales.qty : 0,
                        revenue: sales ? sales.revenue : 0
                    };
                });

                filteredAnalytics = [...ytdDataCache];
                renderAnalyticsTable(filteredAnalytics);

            } catch (e) {
                console.error(e);
                showNotification("Error loading analytics", "error");
            }
        }

        async function loadAnalyticsKPIs() {
            // 1. Products & Low Stock
            const totalProducts = products.length;
            const lowStock = products.filter(p => p.stock < (p.reorder_level || 10)).length;
            
            // 2. Suppliers & Categories
            const totalSuppliers = suppliers.length;
            let totalCategories = 0;
            const token = localStorage.getItem('authToken');
            try {
                const res = await fetch('/api/categories', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if(res.ok) { const cats = await res.json(); totalCategories = cats.length; }
            } catch(e){}

            // 3. POs
            let pendingPOs = 0;
            try {
                const res = await fetch('/api/purchase-orders?status=Pending&limit=1', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if(res.ok) {
                    const pos = await res.json();
                    pendingPOs = pos.total;
                }
            } catch(e){}

            // Update DOM
            document.getElementById('kpi-products').textContent = totalProducts;
            document.getElementById('kpi-lowstock').textContent = `${lowStock} Low`;
            document.getElementById('kpi-suppliers').textContent = totalSuppliers;
            document.getElementById('kpi-categories').textContent = totalCategories;
            document.getElementById('kpi-pos').textContent = pendingPOs;
        }

        function renderAnalyticsTable(data) {
            const tbody = document.getElementById('ytdBreakdownBody');
            const start = (analPage - 1) * analRows;
            const end = start + analRows;
            
            // Sort by revenue descending
            const sortedData = [...data].sort((a, b) => b.revenue - a.revenue);
            const pageData = sortedData.slice(start, end);

            tbody.innerHTML = pageData.map(item => {
                return `<tr style="border-bottom: 1px solid #eee; transition: background 0.2s;">
                    <td data-label="" style="text-align: center; padding: 12px;"><input aria-label="Select item" type="checkbox" class="analytics-check" value="${item.id}"></td>
                    <td data-label="Product Name" style="padding: 12px; font-weight: 500;">${item.name}</td>
                    <td data-label="Barcode" style="padding: 12px; color: #666; font-family: monospace;">${item.barcode}</td>
                    <td data-label="Category" style="padding: 12px; color: #666;">${item.category}</td>
                    <td data-label="Units Sold" style="padding: 12px; text-align: center;">${item.qty}</td>
                    <td data-label="Revenue" style="padding: 12px; text-align: right; font-weight: 600; color: var(--primary-color);">${formatCurrency(item.revenue)}</td>
                </tr>
            `}).join('');
            updatePagination('anal', data.length, analPage, analRows);
        }

        function toggleAllAnalytics(source) {
            document.querySelectorAll('.analytics-check').forEach(chk => {
                if(chk.closest('tr').style.display !== 'none') chk.checked = source.checked;
            });
        }

        function filterAnalyticsTable() {
            const filter = document.getElementById('analyticsFilter').value.toLowerCase();
            filteredAnalytics = ytdDataCache.filter(item => {
                const text = `${item.name} ${item.barcode} ${item.category}`.toLowerCase();
                return text.includes(filter);
            });
            
            analPage = 1;
            renderAnalyticsTable(filteredAnalytics);
        }

        function exportAnalyticsPDF() {
            const selectedIds = Array.from(document.querySelectorAll('.analytics-check:checked')).map(cb => parseInt(cb.value));
            const dataToExport = selectedIds.length > 0 
                ? ytdDataCache.filter(item => selectedIds.includes(item.id))
                : ytdDataCache;

            const { jsPDF } = window.jspdf;
            const doc = new jsPDF();

            doc.setFontSize(18);
            doc.text("Product Performance Report (YTD)", 14, 20);
            doc.setFontSize(11);
            doc.text(`Generated: ${new Date().toLocaleString()}`, 14, 30);

            const tableData = dataToExport.map(item => [
                item.name,
                item.barcode,
                item.qty,
                `GHS ${item.revenue.toFixed(2)}`
            ]);

            doc.autoTable({
                head: [['Product', 'Barcode', 'Units Sold', 'Revenue']],
                body: tableData,
                startY: 40,
                theme: 'striped',
                headStyles: { fillColor: [26, 42, 108] }
            });

            // Summary Footer
            const totalRev = dataToExport.reduce((sum, i) => sum + i.revenue, 0);
            const totalQty = dataToExport.reduce((sum, i) => sum + i.qty, 0);
            
            doc.text(`Total Items: ${dataToExport.length}`, 14, doc.lastAutoTable.finalY + 10);
            doc.text(`Total Units Sold: ${totalQty}`, 14, doc.lastAutoTable.finalY + 16);
            doc.text(`Total Revenue: GHS ${totalRev.toFixed(2)}`, 14, doc.lastAutoTable.finalY + 22);

            doc.save("product_performance_report.pdf");
            logClientActivity('EXPORT_INVENTORY_REPORT_PDF', { type: 'YTD Performance', items: dataToExport.length });
        }

        // --- CATEGORY FUNCTIONS ---
        function openCategoryModal() {
            document.getElementById('catName').value = '';
            document.getElementById('catDesc').value = '';
            document.getElementById('categoryModal').classList.add('active');
        }

        async function saveCategory(e) {
            e.preventDefault();
            const name = document.getElementById('catName').value;
            const description = document.getElementById('catDesc').value;

            const token = localStorage.getItem('authToken');
            try {
                const res = await fetch('/api/categories', {
                    method: 'POST',
                    headers: { 
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify({ name, description })
                });
                if (res.ok) {
                    document.getElementById('categoryModal').classList.remove('active');
                    loadCategories();
                    showNotification("Category saved", "success");
                } else showNotification("Error saving category", "error");
            } catch (e) { console.error(e); }
        }

        let categoryToDelete = null;

        function deleteCategory(id) {
            categoryToDelete = id;
            document.getElementById('deleteCategoryModal').classList.add('active');
        }

        async function confirmDeleteCategory() {
            if (categoryToDelete !== null) {
                try {
                    const token = localStorage.getItem('authToken');
                    const res = await fetch(`/api/categories/${categoryToDelete}`, { 
                        method: 'DELETE',
                        headers: { 'Authorization': `Bearer ${token}` }
                    });
                    if (res.ok) { 
                        loadCategories(); 
                        showNotification("Category deleted successfully", "success"); 
                        closeDeleteCategoryModal();
                    } else {
                        const data = await res.json();
                        showNotification(data.message || "Failed to delete category", "error");
                        closeDeleteCategoryModal();
                    }
                } catch (e) { 
                    console.error(e); 
                    showNotification("Network error deleting category", "error");
                    closeDeleteCategoryModal();
                }
            }
        }

        function closeDeleteCategoryModal() {
            categoryToDelete = null;
            document.getElementById('deleteCategoryModal').classList.remove('active');
        }

        // --- STOCK TAKING FUNCTIONS ---
        function loadStockTaking() {
            // Initialize filtered list
            filteredStockTake = [...products];
            renderStockTakeTable();
        }

        function renderStockTakeTable() {
            const tbody = document.getElementById('stockTakingList');
            if (!tbody) return;
            
            const start = (takePage - 1) * takeRows;
            const end = start + takeRows;
            const pageData = filteredStockTake.slice(start, end);
            
            tbody.innerHTML = pageData.map((p, i) => {
                const sysCount = inventoryDisplayStock(p);
                return `
                <tr>
                    <td data-label="Product">${p.name}<br><small style="color:#5f6470;">${p.barcode}</small></td>
                    <td data-label="Category">${p.category || '-'}</td>
                    <td data-label="System Stock">${sysCount}</td>
                    <td data-label="Physical Count">
                        <input aria-label="Counted quantity" type="number" class="stock-count-input" 
                            data-id="${p.id}"
                            data-barcode="${p.barcode}" 
                            data-system="${sysCount}" 
                            value="${sysCount}" 
                            style="width:100px; padding:8px; border:1px solid #ddd; border-radius:4px; text-align:center;"
                            oninput="calculateStockVariance(this)"
                            onfocus="this.select()">
                    </td>
                    <td data-label="Variance" class="variance-cell" style="font-weight:bold; color:#ccc;">0</td>
                </tr>
            `;
            }).join('');
            updatePagination('take', filteredStockTake.length, takePage, takeRows);
        }

        function calculateStockVariance(input) {
            const system = parseInt(input.dataset.system);
            const physical = parseInt(input.value);
            
            const cell = input.closest('tr').querySelector('.variance-cell');
            
            if (isNaN(physical)) {
                cell.textContent = '-';
                cell.style.color = '#ccc';
                return;
            }

            const variance = physical - system;
            cell.textContent = variance > 0 ? `+${variance}` : variance;
            cell.style.color = variance === 0 ? '#ccc' : (variance > 0 ? '#27ae60' : '#7a0a14');
        }

        function filterStockTake() {
            const filter = document.getElementById('stockTakeSearch').value.toLowerCase();
            const rows = document.querySelectorAll('#stockTakingList tr');
            rows.forEach(row => {
                const text = row.textContent.toLowerCase();
                row.style.display = text.includes(filter) ? '' : 'none';
            });
        }

        function printStockSheet() {
            const printWindow = window.open('', '', 'width=900,height=600');
            let html = `
                <html><head><title>Stock Take Sheet</title>
                <style>
                    body { font-family: sans-serif; padding: 20px; }
                    h2 { margin-bottom: 5px; }
                    p { margin-top: 0; color: #666; font-size: 14px; }
                    table { width: 100%; border-collapse: collapse; margin-top: 20px; font-size: 12px; }
                    th, td { border: 1px solid #ddd; padding: 8px; text-align: left; }
                    th { background: #f5f5f5; }
                    .text-right { text-align: right; }
                </style></head><body>
                <h2>Physical Stock Count Sheet</h2>
                <p>Date: ${new Date().toLocaleString()}</p>
                <table><thead><tr><th>Product</th><th>Barcode</th><th>Category</th><th class="text-right">System Stock</th><th style="width:150px;">Physical Count</th></tr></thead><tbody>`;
            
            products.forEach(p => {
                html += `<tr><td>${p.name}</td><td>${p.barcode}</td><td>${p.category || ''}</td><td class="text-right">${p.stock}</td><td></td></tr>`;
            });
            
            html += `</tbody></table></body></html>`;
            printWindow.document.write(html);
            printWindow.setTimeout(() => printWindow.print(), 100);
            logClientActivity('PRINT_STOCK_SHEET', {});
            printWindow.document.close();
        }

        function saveStockTake() {
            showConfirmation({
                title: 'Update Inventory?',
                text: 'Are you sure you want to update inventory levels based on these counts?',
                icon: 'fa-clipboard-check',
                confirmButtonText: 'Update Stock',
                onConfirm: async () => {
                    const adjustments = [];
                    document.querySelectorAll('.stock-count-input').forEach(input => {
                        const system = parseInt(input.dataset.system);
                        const physical = parseInt(input.value);
                        if (!isNaN(physical) && system !== physical) {
                            adjustments.push({ id: input.dataset.id, barcode: input.dataset.barcode, physicalQty: physical });
                        }
                    });
                    
                    if (adjustments.length === 0) return showNotification("No discrepancies found to update.", "success");
                    
                    const token = localStorage.getItem('authToken');
                    try {
                        const res = await fetch('/api/stock-take', {
                            method: 'POST',
                            headers: { 
                                'Content-Type': 'application/json',
                                'Authorization': `Bearer ${token}`
                            },
                            body: JSON.stringify({ adjustments })
                        });
                        
                        if (res.ok) {
                            showNotification("Inventory updated successfully", "success");
                            await loadInventory(); // Reload main data
                            loadStockTaking(); // Refresh table
                        } else {
                            showNotification("Error updating inventory", "error");
                        }
                    } catch(e) { console.error(e); showNotification("Server error", "error"); }
                }
            });
        }

        // --- SHELF & BATCH FUNCTIONS ---
        async function loadShelfData() {
            // Populate Product Dropdown
            const select = document.getElementById('shelfProduct');
            if (select && select.options.length <= 1) {
                select.innerHTML = '<option value="">Select Product</option>' + 
                    products.map(p => `<option value="${p.barcode}" data-track="${p.track_batch}">${p.name}</option>`).join('');
            }

            // Load Shelf Inventory
            try {
                const token = localStorage.getItem('authToken');
                const branchId = (currentUser && currentUser.store_id) ? currentUser.store_id : 1;
                const res = await fetch(`/api/shelf/inventory/${branchId}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (res.ok) {
                    shelfItems = await res.json();
                    renderBatchTable();
                }
            } catch (e) { console.error(e); }
        }

        function getExpiryColor(dateString) {
            if (!dateString) return '';
            const date = new Date(dateString);
            const now = new Date();
            const diffTime = date - now;
            const diffDays = Math.ceil(diffTime / (1000 * 60 * 60 * 24)); 
            
            if (diffDays < 0) return 'color: red; font-weight: bold;'; // Expired
            if (diffDays < 30) return 'color: orange; font-weight: bold;'; // Expiring soon
            return 'color: green;';
        }

        function renderBatchTable() {
            const tbody = document.getElementById('shelfTable');
            const searchText = (document.getElementById('batchSearch').value || '').toLowerCase();
            const filterType = document.getElementById('batchFilter').value;

            const filtered = shelfItems.filter(i => {
                // Text Search
                const matchText = (i.name || '').toLowerCase().includes(searchText) || 
                                  (i.batch_number || '').toLowerCase().includes(searchText);
                
                if (!matchText) return false;

                // Status Filter
                if (filterType === 'all') return true;
                if (!i.expiry_date) return filterType === 'good';

                const date = new Date(i.expiry_date);
                const now = new Date();
                const diffTime = date - now;
                const diffDays = Math.ceil(diffTime / (1000 * 60 * 60 * 24));

                if (filterType === 'expired') return diffDays < 0;
                if (filterType === 'soon') return diffDays >= 0 && diffDays < 30;
                if (filterType === 'good') return diffDays >= 30;
                return true;
            });

            tbody.innerHTML = filtered.length ? filtered.map(i => {
                let status = 'Good';
                let statusClass = 'stock-ok';
                
                if (i.expiry_date) {
                    const date = new Date(i.expiry_date);
                    const now = new Date();
                    const diffTime = date - now;
                    const diffDays = Math.ceil(diffTime / (1000 * 60 * 60 * 24));
                    
                    if (diffDays < 0) {
                        status = 'Expired';
                        statusClass = 'stock-low';
                    } else if (diffDays < 30) {
                        status = 'Expiring Soon';
                        statusClass = 'badge-warn';
                    }
                }

                // Use branch_stock from API - check for undefined/null, not falsy (0 is valid)
                const currentStock = i.branch_stock !== undefined && i.branch_stock !== null 
                    ? parseInt(i.branch_stock) 
                    : '-';

                return `
                <tr>
                    <td data-label="Product">${i.name}</td>
                    <td data-label="Batch" style="font-family:monospace; color:#555;">${i.batch_number || '-'}</td>
                    <td data-label="Expiry" style="${getExpiryColor(i.expiry_date)}">${new Date(i.expiry_date).toLocaleDateString()}</td>
                    <td data-label="Stock" style="font-weight:600;">${currentStock}</td>
                    <td data-label="Quantity" style="font-weight:bold; color:var(--primary-color);">${i.quantity} ${i.selling_unit || 'Units'}</td>
                    <td data-label="Status"><span class="stock-badge ${statusClass}">${status}</span></td>
                </tr>
            `}).join('') : '<tr><td colspan="6" style="text-align:center; padding:20px;">No matching items found.</td></tr>';
        }

        async function checkBatchRequirement() {
            const barcode = document.getElementById('shelfProduct').value;
            const batchSelect = document.getElementById('shelfBatch');
            
            // Reset fields
            batchSelect.innerHTML = '<option value="">-- Select Batch --</option>';
            document.getElementById('shelfExpiry').value = '';
            
            if (!barcode) return;

            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch(`/api/batches/product/${barcode}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (res.ok) {
                    const batches = await res.json();
                    if (batches.length > 0) {
                        batches.forEach(b => {
                            const opt = document.createElement('option');
                            opt.value = b.batch_number;
                            opt.dataset.expiry = b.expiry_date ? b.expiry_date.split('T')[0] : '';
                            opt.textContent = `${b.batch_number} (Qty: ${b.quantity_available})`;
                            batchSelect.appendChild(opt);
                        });
                    } else {
                        batchSelect.innerHTML = '<option value="">No active batches found</option>';
                    }
                }
            } catch (e) { console.error("Error loading batches", e); }
        }

        function onBatchSelect() {
            const select = document.getElementById('shelfBatch');
            const selectedOption = select.options[select.selectedIndex];
            if (selectedOption && selectedOption.dataset.expiry) {
                document.getElementById('shelfExpiry').value = selectedOption.dataset.expiry;
            }
        }

        async function moveShelfStock(e) {
            e.preventDefault();
            const data = {
                product_barcode: document.getElementById('shelfProduct').value,
                quantity: parseInt(document.getElementById('shelfQty').value),
                batch_number: document.getElementById('shelfBatch').value,
                expiry_date: document.getElementById('shelfExpiry').value,
                notes: document.getElementById('shelfNotes').value,
                staff_id: (currentUser && currentUser.id) ? currentUser.id : 1,
                branch_id: (currentUser && currentUser.store_id) ? currentUser.store_id : 1,
                from_location: 'Store',
                to_location: 'Shelf'
            };

            const token = localStorage.getItem('authToken');
            try {
                const res = await fetch('/api/shelf/move', {
                    method: 'POST',
                    headers: { 
                        'Content-Type': 'application/json',
                        'Authorization': `Bearer ${token}`
                    },
                    body: JSON.stringify(data)
                });
                if (res.ok) { showNotification("Stock moved to shelf", "success"); loadShelfData(); e.target.reset(); }
                else { const err = await res.json(); showNotification(err.message || "Error moving stock", "error"); }
            } catch (e) { console.error(e); showNotification("Server error", "error"); }
        }

        function filterCategories() {
            const input = document.getElementById('categorySearch');
            const filter = input.value.toLowerCase();
            
            filteredCategories = window.allCategories.filter(c => {
                const text = `${c.name} ${c.description || ''}`.toLowerCase();
                return text.includes(filter);
            });
            
            catPage = 1;
            renderCategoryTable();
        }

        // --- NEGATIVE STOCK FUNCTIONS ---
        async function loadNegativeStock() {
            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch('/api/inventory/negative-analysis', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                if (res.ok) {
                    const data = await res.json();
                    negativeStockItems = data.items;
                    filteredNegative = [...negativeStockItems];
                    
                    // Update KPIs
                    document.getElementById('kpi-neg-count').textContent = data.summary.negative_items || 0;
                    document.getElementById('kpi-neg-units').textContent = data.summary.total_units_owed || 0;
                    document.getElementById('kpi-neg-value').textContent = formatCurrency(data.summary.total_debt_value || 0);
                    
                    renderNegativeTable();
                }
            } catch (e) { console.error(e); }
        }

        function renderNegativeTable() {
            const tbody = document.getElementById('negativeTable');
            if (!tbody) return;
            
            const start = (negPage - 1) * negRows;
            const end = start + negRows;
            const pageData = filteredNegative.slice(start, end);

            tbody.innerHTML = pageData.length ? pageData.map(item => `
                <tr>
                    <td data-label="Product Name" style="font-weight:600; color:var(--secondary-color);">${item.name}</td>
                    <td data-label="Barcode" style="font-family:monospace;">${item.barcode}</td>
                    <td data-label="Category">${item.category || 'General'}</td>
                    <td data-label="Current Stock" style="text-align:center;"><span class="stock-badge stock-negative">${item.stock}</span></td>
                    <td data-label="Units Owed" style="text-align:center; font-weight:bold;">${item.units_owed}</td>
                    <td data-label="Debt Value" style="text-align:right; font-weight:600; color:var(--primary-color);">${formatCurrency(item.debt_value)}</td>
                </tr>
            `).join('') : '<tr><td colspan="6" style="text-align:center; padding:20px; color:#5f6470;">No products with negative stock found.</td></tr>';
            
            updatePagination('neg', filteredNegative.length, negPage, negRows);
        }

        function filterNegative() {
            const query = document.getElementById('negSearch').value.toLowerCase();
            filteredNegative = negativeStockItems.filter(item => 
                (item.name || '').toLowerCase().includes(query) || 
                (item.barcode || '').toLowerCase().includes(query) ||
                (item.category || '').toLowerCase().includes(query)
            );
            negPage = 1;
            renderNegativeTable();
        }

        // --- BARCODE GENERATOR FUNCTIONS ---
        function loadBarcodeGenerator() {
            const tbody = document.getElementById('barcodeTableBody');
            if (!products || products.length === 0) {
                tbody.innerHTML = '<tr><td colspan="3" style="text-align:center; padding:20px;">Loading products...</td></tr>';
                loadInventory().then(() => { filteredBarcodes = [...products]; renderBarcodeTable(); }); // Try loading if empty
                return;
            }
            filteredBarcodes = [...products];
            renderBarcodeTable();
        }

        function renderBarcodeTable() {
            const tbody = document.getElementById('barcodeTableBody');
            const start = (barPage - 1) * barRows;
            const end = start + barRows;
            const pageData = filteredBarcodes.slice(start, end);

            tbody.innerHTML = pageData.map(p => {
                const hasBarcode = p.barcode && p.barcode.trim() !== '';
                return `
                    <tr id="barcode-row-${p.id}">
                        <td>${p.name}</td>
                        <td class="barcode-value">${hasBarcode ? p.barcode : '<span style="color:#5f6470;">N/A</span>'}</td>
                        <td>
                            <button class="action-btn btn-edit" onclick="viewBarcodeDetails(${p.id})" title="View Details" style="width: auto; padding: 0 10px;"><i class="fas fa-eye"></i> View</button>
                        </td>
                    </tr>
                `;
            }).join('');
            updatePagination('bar', filteredBarcodes.length, barPage, barRows);
        }

        let currentBarcodeProduct = null;

        function viewBarcodeDetails(id) {
            const product = products.find(p => p.id === id);
            if (!product) return;
            currentBarcodeProduct = product;

            document.getElementById('bvName').textContent = product.name;
            document.getElementById('bvCategory').textContent = product.category || 'Uncategorized';
            
            const svg = document.getElementById('bvBarcodeSvg');
            const text = document.getElementById('bvBarcodeText');
            
            if (product.barcode && product.barcode.trim() !== '') {
                text.textContent = product.barcode;
                try {
                    JsBarcode(svg, product.barcode, {
                        format: "CODE128", width: 2, height: 60, displayValue: false, margin: 0
                    });
                    svg.style.display = 'block';
                } catch (e) {
                    svg.style.display = 'none';
                    text.textContent = product.barcode + " (Invalid Format)";
                }
            } else {
                text.textContent = "No Barcode";
                svg.style.display = 'none';
            }

            // Reset edit state
            cancelBarcodeEdit();
            document.getElementById('barcodeViewModal').classList.add('active');
        }

        function toggleBarcodeEdit() {
            const editSection = document.getElementById('barcodeEditSection');
            const editBtn = document.getElementById('bvEditBtn');
            const input = document.getElementById('bvBarcodeInput');
            
            if (editSection.style.display === 'none') {
                // Show edit section
                editSection.style.display = 'block';
                editBtn.style.display = 'none';
                input.value = currentBarcodeProduct.barcode || '';
                input.focus();
                input.select();
            } else {
                // Hide edit section
                cancelBarcodeEdit();
            }
        }

        function cancelBarcodeEdit() {
            document.getElementById('barcodeEditSection').style.display = 'none';
            document.getElementById('bvEditBtn').style.display = 'inline-block';
            document.getElementById('bvBarcodeInput').value = '';
        }

        async function saveEditedBarcode() {
            if (!currentBarcodeProduct) return;
            
            const newBarcode = document.getElementById('bvBarcodeInput').value.trim();
            
            if (!newBarcode) {
                showNotification("Please enter a barcode", "error");
                return;
            }
            
            if (newBarcode.length > 20) {
                showNotification("Barcode must be 20 characters or less", "error");
                return;
            }
            
            // Check if barcode is already used by another product
            const existingProduct = products.find(p => p.barcode === newBarcode && p.id !== currentBarcodeProduct.id);
            if (existingProduct) {
                showNotification(`Barcode already used by: ${existingProduct.name}`, "error");
                return;
            }
            
            try {
                const token = localStorage.getItem('authToken') || localStorage.getItem('authToken');
                const updatePayload = { ...currentBarcodeProduct, barcode: newBarcode };
                
                const url = `/api/products/${currentBarcodeProduct.id}`;
                console.log('Attempting to fetch:', url);
                console.log('Full URL:', window.location.origin + url);
                console.log('Current hostname:', window.location.hostname);
                console.log('Current port:', window.location.port);
                console.log('Token exists:', !!token);
                
                const res = await fetch(url, {
                    method: 'PUT',
                    headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${token}` },
                    body: JSON.stringify(updatePayload)
                });
                
                console.log('Response status:', res.status);
                console.log('Response ok:', res.ok);

                if (!res.ok) {
                    const errorText = await res.text();
                    console.log('Error response:', errorText);
                    throw new Error(`Failed to update barcode (${res.status}): ${errorText}`);
                }

                // Update local data
                const productIndex = products.findIndex(p => p.id === currentBarcodeProduct.id);
                if (productIndex !== -1) {
                    products[productIndex].barcode = newBarcode;
                    currentBarcodeProduct.barcode = newBarcode;
                }

                // Update filtered barcodes
                const filteredIndex = filteredBarcodes.findIndex(p => p.id === currentBarcodeProduct.id);
                if (filteredIndex !== -1) {
                    filteredBarcodes[filteredIndex].barcode = newBarcode;
                }

                // Refresh display and sync with server
                await loadInventory();
                
                // Re-find the updated product to refresh the modal view
                const updatedProduct = products.find(p => p.id === currentBarcodeProduct.id);
                if (updatedProduct) {
                    currentBarcodeProduct = updatedProduct;
                    viewBarcodeDetails(updatedProduct.id);
                }
                
                renderBarcodeTable();
                if (typeof filterInventory === 'function') filterInventory();
                
                showNotification("Barcode updated successfully!", "success");

            } catch (err) {
                console.error(err);
                showNotification(err.message || "Error updating barcode.", "error");
            }
        }

        function generateBarcodeFromModal() {
            if (!currentBarcodeProduct) return;
            
            const proceed = async () => {
                await generateAndSaveBarcode(currentBarcodeProduct.id);
                // Refresh modal data
                const updatedProduct = products.find(p => p.id === currentBarcodeProduct.id);
                if (updatedProduct) {
                    viewBarcodeDetails(updatedProduct.id);
                }
            };

            if (currentBarcodeProduct.barcode && currentBarcodeProduct.barcode.trim() !== '') {
                showConfirmation({
                    title: 'Regenerate Barcode?',
                    text: 'This product already has a barcode. Generate a new one?',
                    icon: 'fa-exclamation-triangle',
                    iconColor: '#f39c12',
                    confirmButtonText: 'Generate',
                    confirmButtonColor: '#f39c12',
                    onConfirm: proceed
                });
            } else {
                proceed();
            }
        }

        function downloadBarcodeImage() {
            if (!currentBarcodeProduct || !currentBarcodeProduct.barcode) {
                showNotification("No barcode to download", "error");
                return;
            }
            
            const svg = document.getElementById('bvBarcodeSvg');
            
            // Clone SVG to avoid modifying the visible one
            const clonedSvg = svg.cloneNode(true);
            clonedSvg.setAttribute("xmlns", "http://www.w3.org/2000/svg");
            
            const canvas = document.createElement('canvas');
            const ctx = canvas.getContext('2d');
            const data = (new XMLSerializer()).serializeToString(clonedSvg);
            const DOMURL = window.URL || window.webkitURL || window;
            
            const img = new Image();
            const svgBlob = new Blob([data], {type: 'image/svg+xml;charset=utf-8'});
            const url = DOMURL.createObjectURL(svgBlob);
            
            img.onload = function () {
                // Add padding
                canvas.width = img.width + 40;
                canvas.height = img.height + 40;
                ctx.fillStyle = "white";
                ctx.fillRect(0, 0, canvas.width, canvas.height);
                ctx.drawImage(img, 20, 20);
                DOMURL.revokeObjectURL(url);
                
                const imgURI = canvas.toDataURL('image/png');
                
                const a = document.createElement('a');
                a.download = `barcode-${currentBarcodeProduct.barcode}.png`;
                a.href = imgURI;
                document.body.appendChild(a);
                a.click();
                document.body.removeChild(a);
            };
            
            img.onerror = function(e) {
                console.error("Barcode image load error:", e);
                showNotification("Failed to generate PNG image.", "error");
                DOMURL.revokeObjectURL(url);
            };
            
            img.src = url;
        }

        async function generateAndSaveBarcode(productId) {
            const product = products.find(p => p.id === productId);
            if (!product) return showNotification("Product not found!", "error");

            const newBarcode = Math.floor(100000000000 + Math.random() * 900000000000).toString();
            const updatePayload = { ...product, barcode: newBarcode };

            const token = localStorage.getItem('authToken');
            try {
                const res = await fetch(`/api/products/${product.id}`, { 
                    method: 'PUT',
                    headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${token}` },
                    body: JSON.stringify(updatePayload)
                });

                if (!res.ok) throw new Error('Failed to save barcode');

                showNotification("Barcode generated and saved successfully!", "success");
                
                // Full sync with server
                await loadInventory();
                
                // Refresh modal data from the synced product list
                const updatedProduct = products.find(p => p.id === productId);
                if (updatedProduct) {
                    currentBarcodeProduct = updatedProduct;
                    viewBarcodeDetails(updatedProduct.id);
                }
                
                loadBarcodeGenerator(); // Re-filters and re-renders the barcode tab
                if (typeof filterInventory === 'function') filterInventory();

            } catch (err) {
                console.error(err);
                showNotification(err.message || "Error saving new barcode.", "error");
            }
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

        async function logClientActivity(action, details = {}) {
            try {
                const token = localStorage.getItem('authToken');
                await fetch('/api/audit/log', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${token}` },
                    body: JSON.stringify({ action, details })
                });
            } catch (e) { console.error("Logging error", e); }
        }

        // --- RETURNS FUNCTIONS ---
        let returnsData = [];
        let filteredReturns = [];
        let returnsPage = 1;
        let returnsRows = 10;

        async function loadReturns() {
            try {
                console.log('Loading returns...');
                const token = localStorage.getItem('authToken');
                const res = await fetch('/api/transactions/returns', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });

                if (!res.ok) throw new Error('Failed to load returns');
                
                const data = await res.json();
                console.log('Returns data:', data);
                returnsData = data.returns || [];
                filteredReturns = [...returnsData];
                
                renderReturnsTable();
                updateReturnsKPIs();
                
            } catch (err) {
                console.error('Error loading returns:', err);
                document.getElementById('returnsTable').innerHTML = '<tr><td colspan="8" style="text-align:center; color:#7a0a14;">Error loading return data</td></tr>';
            }
        }

        function updateReturnsKPIs() {
            console.log('Updating returns KPIs...');
            console.log('First return data structure:', returnsData[0]);
            
            const totalReturns = returnsData.length;
            const returnAmount = returnsData.reduce((sum, r) => sum + parseFloat(r.total_amount || 0), 0);
            const itemsReturned = returnsData.reduce((sum, r) => {
                console.log('Processing return:', r);
                console.log('Return items:', r.return_items);
                console.log('Items field:', r.items);
                
                // Try different field names
                if (r.return_items && r.return_items.length > 0) {
                    console.log('Return items array:', r.return_items);
                    r.return_items.forEach((item, index) => {
                        console.log(`Return item ${index}:`, item);
                        console.log(`Item fields:`, Object.keys(item));
                    });
                    return sum + r.return_items.reduce((s, item) => {
                        const qty = item.returned_qty || item.qty || item.quantity || 0;
                        console.log(`Item qty: ${qty}`);
                        return s + qty;
                    }, 0);
                } else if (r.items && r.items.length > 0) {
                    console.log('Using items field:', r.items);
                    return sum + r.items.reduce((s, item) => s + (item.qty || 0), 0);
                }
                return sum;
            }, 0);
            
            console.log('Returns KPI data:', { totalReturns, returnAmount, itemsReturned });
            
            const currentMonth = new Date().getMonth();
            const currentYear = new Date().getFullYear();
            const monthlyReturns = returnsData.filter(r => {
                const date = new Date(r.created_at);
                return date.getMonth() === currentMonth && date.getFullYear() === currentYear;
            }).length;

            const itemsElement = document.getElementById('kpi-items-returned');
            console.log('Items returned element:', itemsElement);
            
            document.getElementById('kpi-total-returns').textContent = totalReturns.toLocaleString();
            document.getElementById('kpi-return-amount').textContent = formatCurrency(returnAmount);
            if (itemsElement) {
                itemsElement.textContent = itemsReturned.toLocaleString();
            } else {
                console.error('Element kpi-items-returned not found');
            }
            document.getElementById('kpi-monthly-returns').textContent = monthlyReturns.toLocaleString();
        }

        function renderReturnsTable() {
            const tbody = document.getElementById('returnsTable');
            const start = (returnsPage - 1) * returnsRows;
            const end = start + returnsRows;
            const pageData = filteredReturns.slice(start, end);

            if (pageData.length === 0) {
                tbody.innerHTML = '<tr><td colspan="8" style="text-align:center; padding:30px; color:#5f6470;">No returns found</td></tr>';
                updatePagination('returns', 0, 1, returnsRows);
                return;
            }

            tbody.innerHTML = pageData.map(r => {
                const date = new Date(r.created_at).toLocaleDateString();
                const itemsList = r.return_items ? r.return_items.map(item => {
                    const qty = item.returned_qty || item.qty || item.quantity || 1;
                    return `${item.name} (${qty})`;
                }).join(', ') : 'N/A';
                
                return `
                    <tr>
                        <td data-label="Receipt #" style="padding: 15px;">
                            <strong style="color: #f44336;">${r.receipt_number}</strong>
                        </td>
                        <td data-label="Date" style="padding: 15px;">${date}</td>
                        <td data-label="Customer" style="padding: 15px;">${r.customer_name || 'Walk-in'}</td>
                        <td data-label="Cashier" style="padding: 15px;">${r.cashier_name || 'Staff'}</td>
                        <td data-label="Items Returned" style="padding: 15px; max-width: 300px;">
                            <div style="font-size: 12px; line-height: 1.4;" title="${itemsList}">
                                ${itemsList.length > 100 ? itemsList.substring(0, 100) + '...' : itemsList}
                            </div>
                        </td>
                        <td data-label="Return Amount" style="padding: 15px; text-align: right; font-weight: 600; color: #f44336;">
                            ${formatCurrency(r.total_amount || 0)}
                        </td>
                        <td data-label="Original Sale" style="padding: 15px;">
                            <span style="color: #666; font-size: 12px;">RCP${r.original_transaction_id || 'N/A'}</span>
                        </td>
                        <td data-label="Actions" style="padding: 15px; text-align: center;">
                            <button class="action-btn btn-print" onclick="viewReturnReceipt('${r.receipt_number}')" title="View Receipt">
                                <i class="fas fa-receipt"></i>
                            </button>
                        </td>
                    </tr>
                `;
            }).join('');

            updatePagination('returns', filteredReturns.length, returnsPage, returnsRows);
        }

        function filterReturns() {
            const searchTerm = document.getElementById('returnsSearch').value.toLowerCase();
            const startDate = document.getElementById('returnsStartDate').value;
            const endDate = document.getElementById('returnsEndDate').value;

            filteredReturns = returnsData.filter(r => {
                // Search filter
                if (searchTerm) {
                    const matchesSearch = 
                        r.receipt_number.toLowerCase().includes(searchTerm) ||
                        (r.customer_name && r.customer_name.toLowerCase().includes(searchTerm)) ||
                        (r.cashier_name && r.cashier_name.toLowerCase().includes(searchTerm)) ||
                        (r.return_items && r.return_items.some(item => 
                            item.name.toLowerCase().includes(searchTerm)
                        ));
                    if (!matchesSearch) return false;
                }

                // Date filters
                const returnDate = new Date(r.created_at);
                if (startDate && returnDate < new Date(startDate)) return false;
                if (endDate && returnDate > new Date(endDate + 'T23:59:59')) return false;

                return true;
            });

            returnsPage = 1;
            renderReturnsTable();
        }

        function clearReturnFilters() {
            document.getElementById('returnsSearch').value = '';
            document.getElementById('returnsStartDate').value = '';
            document.getElementById('returnsEndDate').value = '';
            filteredReturns = [...returnsData];
            returnsPage = 1;
            renderReturnsTable();
        }

        function changeReturnsPage(delta) {
            const totalPages = Math.ceil(filteredReturns.length / returnsRows);
            returnsPage += delta;
            if (returnsPage < 1) returnsPage = 1;
            if (returnsPage > totalPages) returnsPage = totalPages;
            renderReturnsTable();
        }

        function changeReturnsRows() {
            returnsRows = parseInt(document.getElementById('returnsRowsPerPage').value);
            returnsPage = 1;
            renderReturnsTable();
        }

        function viewReturnReceipt(receiptNumber) {
            window.open(`receipt?id=${receiptNumber}`, '_blank');
        }

        async function exportReturns() {
            try {
                const { jsPDF } = window.jspdf;
                const doc = new jsPDF();
                
                // Add title
                doc.setFontSize(18);
                doc.text('Returned Sales Report', 14, 20);
                
                // Add date range
                const startDate = document.getElementById('returnsStartDate').value;
                const endDate = document.getElementById('returnsEndDate').value;
                doc.setFontSize(12);
                doc.text(`Period: ${startDate || 'All time'} to ${endDate || 'Present'}`, 14, 30);
                
                // Add summary
                const totalReturns = filteredReturns.length;
                const totalAmount = filteredReturns.reduce((sum, r) => sum + parseFloat(r.total_amount || 0), 0);
                doc.text(`Total Returns: ${totalReturns}`, 14, 40);
                doc.text(`Total Amount: ${formatCurrency(totalAmount)}`, 14, 47);
                
                // Add table headers
                doc.setFontSize(10);
                let y = 60;
                doc.text('Receipt #', 14, y);
                doc.text('Date', 50, y);
                doc.text('Customer', 80, y);
                doc.text('Amount', 130, y);
                
                // Add table rows
                y += 7;
                filteredReturns.forEach(r => {
                    if (y > 270) {
                        doc.addPage();
                        y = 20;
                    }
                    doc.text(r.receipt_number, 14, y);
                    doc.text(new Date(r.created_at).toLocaleDateString(), 50, y);
                    doc.text(r.customer_name || 'Walk-in', 80, y);
                    doc.text(formatCurrency(r.total_amount || 0), 130, y);
                    y += 6;
                });
                
                // Save PDF
                doc.save(`returns-report-${new Date().toISOString().split('T')[0]}.pdf`);
                showNotification('Returns report exported successfully', 'success');
                
            } catch (err) {
                console.error('Error exporting returns:', err);
                showNotification('Failed to export returns report', 'error');
            }
        }

        // Print / export (table-export.js): the stock list can go out as this page or every matching product
        (() => {
            const table = document.querySelector('#inventoryTable')?.closest('table');
            if (!table) return;
            const plain = v => String(v ?? '').replace(/<[^>]*>/g, '');
            const line = (p, forSheet) => {
                const qty = inventoryDisplayStock(p);
                return [p.barcode, p.name, p.category || 'General', plain(shopLabel(p.shop)),
                    forSheet ? Number(p.price) || 0 : formatCurrency(p.price), qty,
                    p.batch_number || '', p.expiry_date ? new Date(p.expiry_date).toLocaleDateString() : ''];
            };
            table._export = {
                title: 'Stock',
                columns: ['Barcode', 'Product Name', 'Category', 'Shop', 'Price', 'Quantity', 'Batch Number', 'Expiry Date'],
                scopes: [{ id: 'all', label: 'Every product that matches the search and filters' }, { id: 'page', label: 'This page only' }],
                rows: async (scope, forSheet) => {
                    if (scope === 'page') return filteredStock.map(p => line(p, forSheet));
                    const token = localStorage.getItem('authToken');
                    const search = document.getElementById('searchInput')?.value?.trim() || '';
                    const shop = document.getElementById('shopFilter')?.value || '';
                    const qs = `?limit=all&search=${encodeURIComponent(search)}`
                        + (document.getElementById('lowStockFilter')?.checked ? '&lowStock=true' : '')
                        + (document.getElementById('outOfStockFilter')?.checked ? '&outOfStock=true' : '')
                        + (shop ? '&shop=' + encodeURIComponent(shop) : '');
                    const [res, batchRes] = await Promise.all([
                        fetch('/api/products/full' + qs, { headers: { Authorization: `Bearer ${token}` } }),
                        fetch('/api/batches', { headers: { Authorization: `Bearer ${token}` } }).catch(() => null)
                    ]);
                    if (!res.ok) throw new Error('Could not get the product list. Try again.');
                    const list = await res.json();
                    const latest = {};
                    if (batchRes?.ok) for (const b of await batchRes.json()) {
                        if (!latest[b.product_barcode] || new Date(b.created_at) > new Date(latest[b.product_barcode].created_at)) latest[b.product_barcode] = b;
                    }
                    return list.map(p => line(latest[p.barcode] ? { ...p, batch_number: latest[p.barcode].batch_number, expiry_date: latest[p.barcode].expiry_date } : p, forSheet));
                }
            };
        })();
