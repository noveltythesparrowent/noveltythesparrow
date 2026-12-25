        let currentUser = null;

        const customerChannel = new BroadcastChannel('footprint_customer_display');
        // Will be loaded from DB
        let products = [];

        let cart = [];
        let scannerMode = 'hardware'; // 'hardware' or 'camera'
        let cameraScanner = null;
        let currentCameraId = null;
        let discountRate = 0;
        let currentPromoCode = null;
        let lastScanTime = 0;
        let lastScannedCode = null;
        let activeTaxes = []; // Array to store tax rules
        let customers = [];
        let parkedOrders = JSON.parse(localStorage.getItem('parkedOrders')) || [];

        const SNAPSHOT_KEY = 'pos_product_snapshot';
        let lastProductSnapshot = new Map(JSON.parse(localStorage.getItem(SNAPSHOT_KEY) || '[]'));
        let notifications = JSON.parse(localStorage.getItem('pos_notifications')) || [];
        let notifCheckInterval = null;

        /* ======================
           HARDWARE SCANNER SETUP
           ====================== */

        // Products whose barcode is this code: exact (spaces and letter case ignored), or the same digits
        // with leading zeros added or dropped (scanners read UPC-A and EAN-13 of one item differently)
        function matchBarcode(code) {
            const c = String(code || '').trim().toLowerCase();
            if (c.length < 3 || !products || !products.length) return [];
            const exact = products.filter(p => p.barcode && String(p.barcode).trim().toLowerCase() === c);
            if (exact.length || !/^\d+$/.test(c)) return exact;
            const digits = c.replace(/^0+/, '');
            return digits.length < 6 ? [] : products.filter(p => p.barcode && /^\d+$/.test(String(p.barcode).trim()) && String(p.barcode).trim().replace(/^0+/, '') === digits);
        }

        // Hardware scanners type the code and press Enter. The Enter handler reads the whole field, so a
        // slow moment on the till can no longer cut a code short. Scans made while the cursor is somewhere
        // else (a button, the cart) are caught too, so the till does not have to be clicked first.
        function setupHardwareScanner() {
            const barcodeInput = document.getElementById('barcodeInput');
            barcodeInput.addEventListener('keydown', function (e) {
                if (e.key !== 'Enter') return;
                e.preventDefault();
                const value = barcodeInput.value.trim();
                barcodeInput.value = '';
                if (value) processScan(value);
            });

            let burst = '', lastKey = 0;
            const typing = el => el && (el.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(el.tagName));
            const modalOpen = () => !!document.querySelector('.token-modal.active, .modal.active, .modal-overlay.active, #paymentModal.active, #scannerModal.active, #productSelectionModal[style*="flex"], #productSelectionModal[style*="block"]');
            document.addEventListener('keydown', function (e) {
                if (typing(document.activeElement) || modalOpen() || e.ctrlKey || e.metaKey || e.altKey) { burst = ''; return; }
                const now = Date.now();
                if (now - lastKey > 80) burst = '';
                lastKey = now;
                if (e.key === 'Enter') {
                    if (burst.length >= 3) { e.preventDefault(); const code = burst; burst = ''; processScan(code); }
                    burst = '';
                } else if (e.key.length === 1) {
                    burst += e.key;
                }
            }, true);
        }

        /* ======================
           CAMERA SCANNER SETUP
           ====================== */

        async function openCameraScanner() {
            try {
                document.getElementById('scannerModal').classList.add('active');
                notify('Initializing camera scanner...', 'success');

                // Initialize camera scanner
                if (!cameraScanner) {
                    // Configure to support Code 128 (used for generated labels) and other common formats
                    const formats = [
                        Html5QrcodeSupportedFormats.CODE_128,
                        Html5QrcodeSupportedFormats.CODE_39,
                        Html5QrcodeSupportedFormats.EAN_13,
                        Html5QrcodeSupportedFormats.EAN_8,
                        Html5QrcodeSupportedFormats.UPC_A,
                        Html5QrcodeSupportedFormats.UPC_E,
                        Html5QrcodeSupportedFormats.QR_CODE
                    ];
                    cameraScanner = new Html5Qrcode("reader", {
                        formatsToSupport: formats,
                        verbose: false
                    });
                }

                const cameras = await Html5Qrcode.getCameras();
                if (cameras.length === 0) {
                    throw new Error("No cameras found");
                }

                // Default to first camera (machine camera/webcam)
                currentCameraId = cameras[0].id;

                // If back camera exists (mobile), prefer it
                const backCamera = cameras.find(c => c.label.toLowerCase().includes('back'));
                if (backCamera) {
                    currentCameraId = backCamera.id;
                }

                // Start scanning
                await cameraScanner.start(
                    currentCameraId,
                    {
                        fps: 25, // Higher FPS for smoother scanning
                        // qrbox and aspectRatio removed to allow full-frame scanning (critical for wide 1D barcodes)
                        videoConstraints: {
                            facingMode: "environment",
                            focusMode: "continuous", // Attempt continuous focus
                            width: { min: 1024, ideal: 1280, max: 1920 },
                            height: { min: 576, ideal: 720, max: 1080 }
                        }
                    },
                    onCameraScanSuccess,
                    onCameraScanError
                );

                notify('Camera scanner active', 'success');

            } catch (error) {
                console.error("Camera scanner error:", error);
                let msg = "Camera scanner failed: " + error.message;
                if (error.name === 'NotReadableError' || error.toString().includes('NotReadableError')) {
                    msg = "Camera is in use by another app or permission denied.";
                }
                notify(msg, "error");
                // Clean up UI without trying to stop a non-running scanner
                document.getElementById('scannerModal').classList.remove('active');
                cameraScanner = null;
            }
        }

        function onCameraScanSuccess(decodedText) {
            // Throttle duplicate scans from camera to prevent accidental double-adds
            const currentTime = Date.now();
            if (decodedText === lastScannedCode && currentTime - lastScanTime < 1500) {
                return;
            }

            lastScanTime = currentTime;
            lastScannedCode = decodedText;

            // Process the scanned barcode
            processScan(decodedText);

            // Provide visual feedback
            const reader = document.getElementById('reader');
            if (reader) {
                reader.style.border = '3px solid #fdbb2d';
                setTimeout(() => reader.style.border = '', 300);
            }
        }

        function onCameraScanError(error) {
            // Errors are normal during scanning, just log them
            console.debug("Scanner error:", error);
        }

        async function switchCamera() {
            if (!cameraScanner) return;

            try {
                await cameraScanner.stop();
                const cameras = await Html5Qrcode.getCameras();

                // Find next camera
                const currentIndex = cameras.findIndex(c => c.id === currentCameraId);
                const nextIndex = (currentIndex + 1) % cameras.length;
                currentCameraId = cameras[nextIndex].id;

                // Restart with new camera
                await cameraScanner.start(
                    currentCameraId,
                    {
                        fps: 25,
                        videoConstraints: {
                            focusMode: "continuous",
                            width: { min: 1024, ideal: 1280, max: 1920 },
                            height: { min: 576, ideal: 720, max: 1080 }
                        }
                    },
                    onCameraScanSuccess,
                    onCameraScanError
                );

                notify(`Switched to ${cameras[nextIndex].label || 'camera'}`, "success");
            } catch (error) {
                notify("Failed to switch camera", "error");
            }
        }

        function closeCameraScanner() {
            if (cameraScanner) {
                try {
                    cameraScanner.stop().catch(err => {
                        // Ignore "not running" errors
                        if (!err.toString().includes("not running")) {
                            console.error("Error stopping camera scanner:", err);
                        }
                    });
                    cameraScanner = null;
                } catch (err) {
                    console.error("Error stopping camera scanner:", err);
                }
            }
            document.getElementById('scannerModal').classList.remove('active');
            document.getElementById('barcodeInput').focus();
        }

        // Receipt Search Functions
        function openReceiptSearch() {
            document.getElementById('receiptSearchModal').classList.add('active');
            document.getElementById('receiptNumberInput').value = '';
            document.getElementById('receiptNumberInput').focus();
        }

        function closeReceiptSearch() {
            document.getElementById('receiptSearchModal').classList.remove('active');
            document.getElementById('barcodeInput').focus();
        }

        async function searchReceipt() {
            const receiptNumber = document.getElementById('receiptNumberInput').value.trim();

            if (!receiptNumber) {
                notify('Please enter a receipt number', 'error');
                return;
            }

            // Normalize receipt number - handle different formats
            let normalizedReceipt = receiptNumber;

            // If it starts with TRX-, use as-is (these are from payment.html)
            if (receiptNumber.startsWith('TRX-')) {
                normalizedReceipt = receiptNumber;
            }
            // If it starts with RCP, use as-is
            else if (receiptNumber.startsWith('RCP')) {
                normalizedReceipt = receiptNumber;
            }
            // If it's numeric, add RCP prefix
            else if (/^\d+$/.test(receiptNumber)) {
                normalizedReceipt = 'RCP' + receiptNumber;
            }
            // Otherwise, try both TRX and RCP prefixes
            else {
                normalizedReceipt = receiptNumber; // use as-is first
            }

            console.log('Original receipt number:', receiptNumber);
            console.log('Normalized receipt number:', normalizedReceipt);

            closeReceiptSearch();

            try {
                const token = localStorage.getItem('authToken');
                console.log('Token exists:', !!token);

                // Try the normalized receipt first
                let response = await fetch(`/transactions/receipt/${normalizedReceipt}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });

                console.log('First attempt response status:', response.status);

                // If not found and receipt doesn't have a prefix, try with TRX prefix
                if (!response.ok && !receiptNumber.startsWith('TRX-') && !receiptNumber.startsWith('RCP') && !/^\d+$/.test(receiptNumber)) {
                    const trxReceipt = 'TRX-' + receiptNumber;
                    response = await fetch(`/transactions/receipt/${trxReceipt}`, {
                        headers: { 'Authorization': `Bearer ${token}` }
                    });

                    if (response.ok) {
                        normalizedReceipt = trxReceipt;
                    }
                }

                // If still not found and it was numeric, try without RCP prefix
                if (!response.ok && /^\d+$/.test(receiptNumber)) {
                    response = await fetch(`/transactions/receipt/${receiptNumber}`, {
                        headers: { 'Authorization': `Bearer ${token}` }
                    });

                    if (response.ok) {
                        normalizedReceipt = receiptNumber;
                    }
                }

                if (response.ok) {
                    const transaction = await response.json();
                    console.log('Found transaction:', transaction);

                    // Check if this is a return transaction or normal sale
                    if (transaction.is_return) {
                        notify('This is a return receipt. Cannot load for return.', 'warning');
                        return;
                    }

                    // Load the transaction for return
                    await loadReturnTransaction(transaction);
                    document.getElementById('scanResult').innerHTML = `📋 Loaded receipt: <strong>${normalizedReceipt}</strong>`;
                } else {
                    const error = await response.json().catch(() => ({}));
                    notify(error.message || 'Receipt not found', 'error');
                }
            } catch (err) {
                console.error('Error searching receipt:', err);
                notify('Error searching for receipt', 'error');
            }
        }

        // Handle Enter key in receipt search input
        document.addEventListener('DOMContentLoaded', function () {
            const receiptInput = document.getElementById('receiptNumberInput');
            if (receiptInput) {
                receiptInput.addEventListener('keypress', function (e) {
                    if (e.key === 'Enter') {
                        searchReceipt();
                    }
                });
            }

            // Add real-time feedback for barcode input when typing receipt numbers
            const barcodeInput = document.getElementById('barcodeInput');
            if (barcodeInput) {
                barcodeInput.addEventListener('input', function (e) {
                    const value = e.target.value.trim();

                    // Check if it looks like a receipt number
                    if (value.startsWith('RCP') || /^\d+$/.test(value)) {
                        // Show visual feedback that this is being treated as a receipt
                        const scanResult = document.getElementById('scanResult');
                        if (value.length > 3) { // Only show after typing a few characters
                            scanResult.innerHTML = `📋 Receipt detected: <strong>${value}</strong> (Press Enter to search)`;
                            scanResult.style.background = '#fff3e0';
                            scanResult.style.border = '1px solid #ff9800';
                        }
                    } else {
                        // Reset to normal if not a receipt
                        const scanResult = document.getElementById('scanResult');
                        if (scanResult.innerHTML.includes('Receipt detected')) {
                            scanResult.innerHTML = '';
                            scanResult.style.background = '';
                            scanResult.style.border = '';
                        }
                    }
                });

                // Clear receipt feedback when input is cleared
                barcodeInput.addEventListener('blur', function () {
                    setTimeout(() => {
                        const scanResult = document.getElementById('scanResult');
                        if (scanResult.innerHTML.includes('Receipt detected')) {
                            scanResult.innerHTML = '';
                            scanResult.style.background = '';
                            scanResult.style.border = '';
                        }
                    }, 200);
                });
            }
        });

        /* ======================
           PRODUCT SELECTION MODAL
           ====================== */

        function showProductSelection(barcode, productList) {
            const modal = document.getElementById('productSelectionModal');
            const barcodeDisplay = document.getElementById('scannedBarcodeDisplay');
            const optionsContainer = document.getElementById('productOptions');

            // Display the scanned barcode
            barcodeDisplay.textContent = barcode;

            // Clear previous options
            optionsContainer.innerHTML = '';

            // Populate product options
            productList.forEach((product, index) => {
                const optionDiv = document.createElement('div');
                optionDiv.className = 'product-option' + (unsellable(product) ? ' faded' : '');
                optionDiv.onclick = () => selectProduct(product);

                const stockInfo = product.stock > 0 ? `Stock: ${product.stock}` : 'Out of stock';
                const categoryInfo = product.category || 'No category';

                optionDiv.innerHTML = `
            <div class="product-info">
                <div class="product-name">${product.name}</div>
                <div class="product-details">${categoryInfo} | ${stockInfo}</div>
            </div>
            <div class="product-price">${formatCurrency(product.price)}</div>
        `;

                optionsContainer.appendChild(optionDiv);
            });

            // Show the modal
            modal.classList.add('active');
        }

        function closeProductSelection() {
            const modal = document.getElementById('productSelectionModal');
            modal.classList.remove('active');
            document.getElementById('barcodeInput').focus();

            // Clear scan result
            const scanResult = document.getElementById('scanResult');
            scanResult.innerHTML = '';
        }

        function selectProduct(product) {
            closeProductSelection();
            addToCart(product);

            // Show success message
            const scanResult = document.getElementById('scanResult');
            scanResult.innerHTML = `✅ Added: <strong>${product.name}</strong>`;
            setTimeout(() => {
                scanResult.innerHTML = '';
            }, 2000);
        }

        async function handleFileUpload(input) {
            if (!input.files || !input.files[0]) return;
            if (!cameraScanner) {
                notify("Scanner not initialized.", "error");
                return;
            }

            const file = input.files[0];
            try {
                // Stop camera stream if running to prevent conflicts with file rendering
                try {
                    await cameraScanner.stop();
                    await cameraScanner.clear(); // Clear the video element to make room for the image
                } catch (e) {
                    // Camera might not be running, ignore
                }

                notify("Processing image...", "success");
                // Scan the file using the existing scanner instance
                const decodedText = await cameraScanner.scanFile(file, true);
                // Process directly (bypass camera throttle)
                processScan(decodedText);
                setTimeout(() => closeCameraScanner(), 500);
            } catch (err) {
                console.error("File scan error:", err);
                notify("No barcode found in image.", "error");
            }
            input.value = ''; // Reset
        }

        function updateScannerStatus(message) {
            const statusEl = document.getElementById('scannerStatus');
            if (message) {
                statusEl.textContent = message;
                statusEl.classList.add('active');
            } else {
                statusEl.classList.remove('active');
            }
        }

        /* ======================
           SCAN PROCESSING
           ====================== */

        /** First product for typed search: exact barcode, then partial name/barcode (min 2 chars for partial). */
        function findFirstProductMatch(query) {
            if (!query || !products || !products.length) return null;
            const clean = query.trim().toLowerCase();
            if (!clean) return null;
            const exactBc = products.find(
                (p) => p.barcode != null && String(p.barcode).toLowerCase() === clean
            );
            if (exactBc) return exactBc;
            if (clean.length < 2) return null;
            // A code that matches no barcode exactly is not "the first barcode containing it": only a typed
            // name picks the first product it is part of. An unknown code then says "not found".
            if (/^[\d-]+$/.test(clean)) return null;
            const matches = products.filter((p) => (p.name || '').toLowerCase().includes(clean));
            return matches[0] || null;
        }

        async function processScan(val) {
            if (!val) {
                console.error('No barcode value provided');
                return;
            }

            const cleanVal = val.toString().trim();
            console.log('Processing barcode:', cleanVal);

            const scanResult = document.getElementById('scanResult');
            scanResult.innerHTML = `🔍 Scanning: <strong>${cleanVal}</strong>`;

            // Ensure products are loaded
            if (!products || !products.length) {
                try {
                    await refreshProducts();
                    if (!products.length) throw new Error('No products available after refresh');
                } catch (err) {
                    const errorMsg = 'Failed to load products. Please try again.';
                    console.error(errorMsg, err);
                    scanResult.innerHTML = `❌ ${errorMsg}`;
                    notify(errorMsg, 'error');
                    return;
                }
            }

            // A product with this barcode (several share some: the cashier picks one)
            let matchedProducts = matchBarcode(cleanVal);

            // No product has it: it may be a receipt being scanned for a return
            if (matchedProducts.length === 0 && (cleanVal.toUpperCase().startsWith('RCP') || /^\d+$/.test(cleanVal))) {
                const normalizedReceipt = cleanVal.toUpperCase().startsWith('RCP') ? cleanVal.toUpperCase() : 'RCP' + cleanVal;
                try {
                    const token = localStorage.getItem('authToken');
                    const response = await fetch(`/transactions/receipt/${encodeURIComponent(normalizedReceipt)}`, {
                        headers: { 'Authorization': `Bearer ${token}` }
                    });
                    if (response.ok) {
                        const transaction = await response.json();
                        await loadReturnTransaction(transaction);
                        scanResult.innerHTML = `📋 Loaded receipt: <strong>${normalizedReceipt}</strong>`;
                        return;
                    }
                } catch (err) {
                    // offline or not a receipt: carry on
                }
            }

            // Last resort: the exact product name
            if (matchedProducts.length === 0) {
                matchedProducts = products.filter(p => p.name && p.name.toLowerCase() === cleanVal.toLowerCase());
            }

            if (matchedProducts.length === 0) {
                const errorMsg = `❌ Product not found for barcode: ${cleanVal}`;
                scanResult.innerHTML = errorMsg;
                notify(errorMsg, 'error');
                return;
            }

            if (matchedProducts.length === 1) {
                // Single product found - add to cart directly
                addToCart(matchedProducts[0]);
                scanResult.innerHTML = '';
            } else {
                // Multiple products found - show selection modal
                showProductSelection(cleanVal, matchedProducts);
            }
        }

        function manualScan() {
            const input = document.getElementById('barcodeInput');
            processScan(input.value.trim());
            input.value = '';
            input.focus();
        }

        function setupSearchSuggestions() {
            const input = document.getElementById('barcodeInput');
            const box = document.getElementById('searchSuggestions');
            let activeIndex = -1;

            let filterTimer = null;
            input.addEventListener('input', function () {
                clearTimeout(filterTimer);
                activeIndex = -1;
                const field = this;
                // Wait for a pause: a scanner types a whole code in a few milliseconds
                filterTimer = setTimeout(() => showMatches(field), 150);
            });
            function showMatches(field, showAll = false) {
                const query = field.value.trim().toLowerCase();

                if (query.length < 1) {
                    box.style.display = 'none';
                    return;
                }

                // Filter products: for 1 character show everything starting with that letter;
                // for 2+ characters prioritize starts-with matches, then substring/barcode matches.
                const startsWithMatches = [];
                const otherMatches = [];
                for (let i = 0; i < products.length; i++) {
                    const p = products[i];
                    const name = (p.name || '').trimStart().toLowerCase();
                    const barcode = (p.barcode || '').toLowerCase();
                    if (name.startsWith(query)) {
                        startsWithMatches.push(p);
                    } else if (query.length >= 2 && (name.includes(query) || barcode.includes(query))) {
                        otherMatches.push(p);
                    } else if (query.length === 1 && /^\d$/.test(query) && barcode.startsWith(query)) {
                        startsWithMatches.push(p);
                    }
                }
                startsWithMatches.sort((a, b) => (a.name || '').trimStart().localeCompare((b.name || '').trimStart()));
                const allMatches = startsWithMatches.concat(otherMatches);
                const INITIAL_LIMIT = 150;
                const matches = showAll ? allMatches : allMatches.slice(0, INITIAL_LIMIT);

                if (matches.length > 0) {
                    const escAttr = (s) =>
                        String(s ?? '')
                            .replace(/&/g, '&amp;')
                            .replace(/"/g, '&quot;')
                            .replace(/</g, '&lt;');
                    const rowsHtml = matches.map(
                        (p, i) => `
                <div class="suggestion-item ${unsellable(p) ? 'faded' : ''}" data-index="${i}" data-id="${p.id}" onclick="selectSuggestionById(this.dataset.id)">
                    <div>
                        <strong>${escAttr(p.name)}</strong>
                        <div class="suggestion-meta">${escAttr(p.barcode)} ${stockLabel(p)}</div>
                    </div>
                    <div class="suggestion-price">${formatCurrency(p.price)}</div>
                </div>
            `
                    ).join('');
                    const moreCount = allMatches.length - matches.length;
                    const moreHtml = moreCount > 0
                        ? `<div class="suggestion-more" style="padding:10px 16px;text-align:center;font-size:12.5px;font-weight:700;color:#182888;background:#EEF0FA;cursor:pointer;border-top:1px solid var(--line);" onclick="event.stopPropagation(); window.__showAllSuggestions && window.__showAllSuggestions()">Show all ${allMatches.length.toLocaleString()} matches (+${moreCount.toLocaleString()} more)</div>`
                        : '';
                    window.__showAllSuggestions = () => showMatches(field, true);
                    box.innerHTML = rowsHtml + moreHtml;
                    box.style.display = 'block';
                } else {
                    box.style.display = 'none';
                }
            }

            input.addEventListener('keydown', function (e) {
                const items = box.querySelectorAll('.suggestion-item');
                const listOpen = box.style.display !== 'none' && items.length > 0;

                if (e.key === 'ArrowDown') {
                    if (!listOpen) return;
                    e.preventDefault();
                    activeIndex = Math.min(activeIndex + 1, items.length - 1);
                    updateActiveItem(items);
                } else if (e.key === 'ArrowUp') {
                    if (!listOpen) return;
                    e.preventDefault();
                    activeIndex = Math.max(activeIndex - 1, -1);
                    updateActiveItem(items);
                } else if (e.key === 'Enter') {
                    clearTimeout(filterTimer);
                    // A scanned or fully typed barcode: the scanner path adds it (or asks which, if shared)
                    if (activeIndex < 0 && matchBarcode(input.value).length) {
                        box.style.display = 'none';
                        return;
                    }
                    if (listOpen) {
                        e.preventDefault();
                        e.stopImmediatePropagation();
                        const idx = activeIndex >= 0 ? activeIndex : 0;
                        const row = items[idx];
                        const id = row && (row.dataset.id || row.getAttribute('data-id'));
                        if (id) selectSuggestionById(id);
                        return;
                    }
                    const hit = findFirstProductMatch(input.value);
                    if (hit) {
                        e.preventDefault();
                        e.stopImmediatePropagation();
                        selectSuggestionById(hit.id);
                    }
                } else if (e.key === 'Escape') {
                    box.style.display = 'none';
                }
            });

            function updateActiveItem(items) {
                items.forEach(item => item.classList.remove('active'));
                if (activeIndex >= 0) {
                    items[activeIndex].classList.add('active');
                    items[activeIndex].scrollIntoView({ block: 'nearest' });
                }
            }

            // Close on click outside
            document.addEventListener('click', function (e) {
                if (!input.contains(e.target) && !box.contains(e.target)) {
                    box.style.display = 'none';
                }
                if (!document.getElementById('notifWrapper').contains(e.target)) {
                    document.getElementById('notifDropdown').classList.remove('show');
                }
            });
        }

        function selectSuggestionById(id) {
            const product = products.find(p => p.id == id);
            if (product) {
                addToCart(product);
                document.getElementById('barcodeInput').value = '';
                document.getElementById('searchSuggestions').style.display = 'none';
                document.getElementById('barcodeInput').focus();
            }
        }

        /* ======================
           CART FUNCTIONS
           ====================== */

        function playBeep() {
            try {
                const audioCtx = new (window.AudioContext || window.webkitAudioContext)();
                const oscillator = audioCtx.createOscillator();
                const gainNode = audioCtx.createGain();

                oscillator.connect(gainNode);
                gainNode.connect(audioCtx.destination);

                oscillator.type = 'sine';
                oscillator.frequency.setValueAtTime(1000, audioCtx.currentTime);
                gainNode.gain.setValueAtTime(0.1, audioCtx.currentTime);

                oscillator.start();
                oscillator.stop(audioCtx.currentTime + 0.1);
            } catch (e) { console.error("Audio error", e); }
        }

        function addToCart(product) {
            // Ensure price is a number before adding to cart
            const price = parseFloat(product.price) || 0;
            const safeProduct = { ...product, price: price };

            const held = heldHere(safeProduct);
            const inCart = (cart.find(item => item.id === safeProduct.id)?.qty || 0);
            if (window.currentUser && window.currentUser.can_sell_negative === false && inCart + 1 > held) {
                notify(held <= 0 ? `${safeProduct.name} is out of stock at this shop.` : `Only ${held} of ${safeProduct.name} left at this shop.`, "error");
                return;
            }
            if (held <= 0) {
                notify(`Notice: ${safeProduct.name} is out of stock. Selling into negative.`, "warning");
            }

            const existingItem = cart.find(item => item.id === safeProduct.id);
            if (existingItem) {
                existingItem.qty++;
                notify(`Increased quantity: ${safeProduct.name}`, "success");
            } else {
                cart.push({ ...safeProduct, qty: 1 });
                notify(`Added to cart: ${safeProduct.name}`, "success");
            }
            renderCart();
            playBeep();
        }

        // Load transaction items for return
        async function loadReturnTransaction(transaction) {
            // Clear current cart first
            cart = [];

            try {
                // Parse items from transaction
                let items = transaction.items;
                if (typeof items === 'string') {
                    items = JSON.parse(items);
                }

                console.log('Original transaction items:', items);

                // For returns, use the original transaction data directly
                // This ensures we get the exact product that was sold, not just any product with the same barcode
                const returnItems = items.map((item) => {
                    return {
                        id: item.id, // Use the original product ID
                        barcode: item.barcode,
                        name: item.name, // Use the original product name
                        price: item.price, // Use the original price
                        cost_price: item.cost_price || 0,
                        category: item.category || 'Uncategorized',
                        selling_unit: item.selling_unit || 'Each',
                        packaging_unit: item.packaging_unit || 'Each',
                        items_per_package: item.items_per_package || 1,
                        qty: item.qty,
                        originalQty: item.qty, // Store original quantity
                        originalPrice: item.price,
                        returnMode: true,
                        selectedForReturn: true, // Pre-select all items for return
                        originalTransactionId: transaction.id,
                        originalReceiptNumber: transaction.receipt_number
                    };
                });

                // Add all items to cart
                cart = returnItems;

                renderCart();
                notify(`Loaded ${returnItems.length} items from receipt ${transaction.receipt_number}. Uncheck items you don't want to return.`, 'success');
                showReturnMode(transaction);

            } catch (err) {
                console.error('Error loading return transaction:', err);
                notify('Failed to load receipt items', 'error');
            }
        }

        // Show return mode indicator
        function showReturnMode(transaction) {
            // Create or update return indicator
            let returnIndicator = document.getElementById('returnIndicator');
            if (!returnIndicator) {
                returnIndicator = document.createElement('div');
                returnIndicator.id = 'returnIndicator';
                returnIndicator.className = 'return-indicator';
                document.querySelector('.pos-layout').insertBefore(returnIndicator, document.querySelector('.cart-section'));
            }

            returnIndicator.innerHTML = `
        <div style="display: flex; align-items: center; justify-content: space-between;">
            <div>
                <i class="fas fa-undo-alt"></i>
                <strong>RETURN MODE</strong>
                <span style="font-size: 12px; opacity: 0.8;">Receipt: ${transaction.receipt_number}</span>
            </div>
            <button onclick="exitReturnMode()" style="background: rgba(255,255,255,0.2); border: 1px solid rgba(255,255,255,0.3); color: white; padding: 5px 10px; border-radius: 4px; cursor: pointer; font-size: 12px;">
                <i class="fas fa-times"></i> Exit
            </button>
        </div>
    `;

            // Show Return button and hide payment buttons
            const returnBtn = document.getElementById('returnBtn');
            if (returnBtn) returnBtn.style.display = 'block';
            const paymentButtons = document.querySelectorAll('.actions .btn:not(#returnBtn):not(.btn-park):not([title="Search Receipt"])');
            paymentButtons.forEach(btn => btn.style.display = 'none');

            // Update cart header
            document.querySelector('.cart-header span').textContent = 'Return Items';
        }

        // Exit return mode
        function exitReturnMode() {
            const indicator = document.getElementById('returnIndicator');
            if (indicator) {
                indicator.remove();
            }

            // Hide Return button and show payment buttons
            const returnBtn = document.getElementById('returnBtn');
            if (returnBtn) returnBtn.style.display = 'none';
            const paymentButtons = document.querySelectorAll('.actions .btn:not(#returnBtn):not(.btn-park):not([title="Search Receipt"])');
            paymentButtons.forEach(btn => btn.style.display = 'block');

            // Reset cart header
            document.querySelector('.cart-header span').textContent = 'Current Sale';

            // Clear cart and refresh
            cart = [];
            renderCart();
            notify('Return mode exited', 'success');
        }

        // Toggle select all returns
        function toggleSelectAllReturns(checkbox) {
            const isChecked = checkbox.checked;
            cart.forEach((item, index) => {
                if (item.returnMode) {
                    item.selectedForReturn = isChecked;
                }
            });
            renderCart();
            notify(isChecked ? "All items selected for return" : "All items deselected", 'info');
        }

        // Toggle individual item return selection
        function toggleItemReturn(index, isChecked) {
            cart[index].selectedForReturn = isChecked;
            renderCart();
        }

        // Process a return: the server works out the refund and where the money goes
        async function processReturn() {
            if (saleBusy) return;
            const chosen = cart.filter(item => item.returnMode && item.selectedForReturn);
            if (!chosen.length) {
                notify("No items selected for return. Tick the items being returned.", "warning");
                return;
            }
            const amount = chosen.reduce((sum, item) => sum + item.qty * item.price, 0);
            const list = chosen.map(item => `${item.name}: ${item.qty} of ${item.originalQty}`).join('\n');
            if (!confirm(`Process return of about ${formatCurrency(amount)}?\n\n${list}`)) return;
            if (!navigator.onLine) {
                notify("Returns need a connection", "error");
                return;
            }

            let overrideCode;
            const role = (() => { try { return JSON.parse(atob(localStorage.getItem('authToken').split('.')[1].replace(/-/g, '+').replace(/_/g, '/'))).role; } catch { return ''; } })();
            if (role === 'cashier' || role === 'teller') {
                overrideCode = prompt('Ask a manager for the approval code to complete this return:');
                if (!overrideCode) return;
            }
            const payload = {
                overrideCode,
                isReturn: true,
                originalTransactionId: chosen[0].originalTransactionId,
                originalReceiptNumber: chosen[0].originalReceiptNumber,
                items: chosen.map(item => ({ id: item.id, barcode: item.barcode, name: item.name, qty: item.qty }))
            };
            saleBusy = true;
            try {
                const { res, data } = await sendSale(payload);
                if (!res.ok) {
                    notify(data.message || 'Error processing return', 'error');
                    return;
                }
                exitReturnMode();
                notify(`Refund ${formatCurrency(data.refundAmount || 0)} by ${data.refundMethod || 'cash'}. Receipt: ${data.receiptNumber}`, 'success', 6000);
                handlePostPayment(data.transactionId, true);
            } catch (e) {
                console.error('Return error:', e);
                notify('Connection error. Press Return again; it will not be refunded twice.', 'error');
            } finally {
                saleBusy = false;
            }
        }

        let saleBusy = false;       // one sale request at a time (buttons and F-keys)
        let lastAttempt = null;     // lets a retry reuse its key, so it is recorded once

        async function sendSale(payload) {
            const signature = JSON.stringify(payload);
            if (!lastAttempt || lastAttempt.signature !== signature) {
                const key = window.OfflineQueue ? window.OfflineQueue.generateUUID() : ('tx_' + Date.now() + Math.random());
                lastAttempt = { signature, key };
            }
            const key = lastAttempt.key;
            const res = await fetch('/api/transactions', {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                    'Authorization': `Bearer ${localStorage.getItem('authToken')}`,
                    'X-Idempotency-Key': key
                },
                body: JSON.stringify({ ...payload, idempotencyKey: key })
            });
            const data = await res.json().catch(() => ({}));
            if (res.ok) lastAttempt = null;
            return { res, data };
        }

        // Prices include tax. Keep in step with quote() in sales.js
        function computeCartTotals() {
            const lineNet = item => {
                const base = (parseFloat(item.price) || 0) * (parseInt(item.qty) || 1);
                if (!item.promoCode || !item.promoType) return base;
                const value = parseFloat(item.promoValue) || 0;
                return base - Math.min(item.promoType === 'percentage' ? base * value / 100 : value, base);
            };
            const subtotal = cart.reduce((sum, item) => sum + lineNet(item), 0);
            const total = Math.round((subtotal * (1 - discountRate) + Number.EPSILON) * 100) / 100;
            const combined = activeTaxes.reduce((sum, t) => sum + (parseFloat(t.rate) || 0) / 100, 0);
            const taxBreakdown = activeTaxes.map(t => ({ name: t.name, rate: t.rate, amount: total * ((parseFloat(t.rate) || 0) / 100) / (1 + combined) }));
            const tax = taxBreakdown.reduce((sum, t) => sum + t.amount, 0);
            const items = cart.map(item => ({
                id: item.id, barcode: item.barcode, name: item.name,
                qty: parseInt(item.qty) || 1, promoCode: item.promoCode || undefined
            }));
            return { subtotal, discount: subtotal - total, total, tax, taxBreakdown, items };
        }

        function setPayButtons(enabled) {
            document.querySelectorAll('.actions .btn').forEach(btn => {
                btn.disabled = !enabled;
                btn.style.opacity = enabled ? '1' : '0.5';
            });
        }

        function updateQty(index, delta) {
            const item = cart[index];

            if (item.returnMode) {
                // The box is the quantity coming back
                item.qty = Math.min(Math.max(item.qty + delta, 1), item.originalQty);
                notify(`Returning ${item.qty} of ${item.name}`, 'info');
            } else {
                // Normal mode
                if (delta > 0 && window.currentUser && window.currentUser.can_sell_negative === false && item.qty + delta > heldHere(item)) {
                    notify(`Only ${Math.max(heldHere(item), 0)} of ${item.name} left at this shop.`, "error");
                    return;
                }
                item.qty += delta;
                if (item.qty <= 0) {
                    cart.splice(index, 1);
                }
            }
            renderCart();
        }

        function setQty(index, val) {
            const qty = parseInt(val);
            const item = cart[index];

            if (!isNaN(qty)) {
                if (item.returnMode) {
                    item.qty = Math.min(Math.max(qty, 1), item.originalQty);
                    notify(`Returning ${item.qty} of ${item.name}`, 'info');
                } else {
                    // Normal mode
                    item.qty = qty;
                    if (qty <= 0) {
                        cart.splice(index, 1);
                    }
                }
                renderCart();
            }
        }

        function clearCart() {
            setCustomer(null);
            cart = [];
            discountRate = 0;
            currentPromoCode = null;
            document.getElementById('promoCode').value = '';
            if (document.getElementById('customerSelect')) document.getElementById('customerSelect').value = "";

            // Re-enable payment buttons that were disabled during checkout
            document.querySelectorAll('.actions .btn').forEach(btn => {
                btn.disabled = false;
                btn.style.opacity = '1';
            });

            renderCart();
            notify("Cart cleared", "success");
            customerChannel.postMessage({ type: 'RESET' });
        }

        // Create a pending sale, then take payment on the payment page
        async function checkout() {
            if (!cart.length) return notify("Cart is empty", "error");
            if (cart.some(item => item.returnMode)) return processReturn();
            if (saleBusy) return;

            const totals = computeCartTotals();
            const customerSelect = document.getElementById('customerSelect');
            const payload = {
                total: totals.total,
                items: totals.items,
                paymentMethod: 'pending',
                status: 'pending',
                promoCode: currentPromoCode,
                customerId: (saleCustomer && saleCustomer.id) || (customerSelect && customerSelect.value) || null
            };

            saleBusy = true;
            notify("Creating transaction...", "success");
            try {
                if (!navigator.onLine) return notify('Offline: use Cash, MoMo, Card or Split to take payment', 'warning', 5000);
                const { res, data } = await sendSale(payload);
                if (!res.ok || !data.transactionId) return notify(data.message || 'Error creating transaction', 'error');
                customerChannel.postMessage({ type: 'TRANSACTION_COMPLETE' });
                window.location.href = `payment?id=${data.transactionId}`;
            } catch (err) {
                console.error('Checkout error:', err);
                notify('No connection: use Cash, MoMo, Card or Split to take payment', 'warning', 5000);
            } finally {
                saleBusy = false;
            }
        }

        async function saveOffline(payload) {
            if (!window.OfflineQueue) return notify('Connection error', 'error');
            try {
                const key = lastAttempt ? lastAttempt.key : undefined;
                const offlineRes = await window.OfflineQueue.enqueueTransaction({ ...payload, idempotencyKey: key, soldAt: new Date().toISOString() });
                lastAttempt = null;
                cart = [];
                setCustomer(null);
                renderCart();
                customerChannel.postMessage({ type: 'TRANSACTION_COMPLETE' });
                notify(`Sale saved on this till: ${offlineRes.receiptNumber}. It will upload when online.`, 'warning', 5000);
            } catch (e) {
                console.error(e);
                notify('Could not save the sale. Do not clear the cart.', 'error');
            }
        }

        async function processQuickPayment(method) {
            if (!cart.length) return notify("Cart is empty", "error");
            if (cart.some(item => item.returnMode)) return processReturn();
            if (method === 'credit') return openCreditPortal();
            if (saleBusy) return;
            openPayment(method);
        }

        async function submitPayment(method, payments) {
            if (saleBusy || !cart.length) return;

            const totals = computeCartTotals();
            const payload = {
                total: totals.total,
                items: totals.items,
                paymentMethod: method,
                payments,
                status: 'completed',
                promoCode: currentPromoCode,
                customerId: saleCustomer && saleCustomer.id
            };

            saleBusy = true;
            setPayButtons(false);
            notify(`Processing ${method.toUpperCase()} payment...`, "success");
            try {
                if (!navigator.onLine) return await saveOffline(payload);
                const { res, data } = await sendSale(payload);
                if (!res.ok || !data.success) return notify(data.message || 'Error processing sale', 'error');
                handlePostPayment(data.transactionId);
                return;
            } catch (e) {
                console.error(e);
                await saveOffline(payload);
            } finally {
                saleBusy = false;
                if (!document.getElementById('receiptPromptModal').classList.contains('active')) setPayButtons(true);
            }
        }

        const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

        /* Customer and split payment */
        let saleCustomer = null;
        let customerList = [];
        const openModal = id => document.getElementById(id).classList.add('active');
        const closeModal = id => document.getElementById(id).classList.remove('active');
        const authHeaders = () => ({ 'Content-Type': 'application/json', 'Authorization': `Bearer ${localStorage.getItem('authToken')}` });

        function setCustomer(c) {
            saleCustomer = c;
            document.querySelector('#customerBtn span').textContent = c ? `${c.name} (${c.phone || 'no phone'})` : 'Add customer';
        }

        // Customers: the cached list is used at once; the server copy is fetched in the background and cached again
        let customersRefresh = null;
        async function refreshTillCustomers() {
            if (customersRefresh) return customersRefresh;
            customersRefresh = (async () => {
                try {
                    const res = await fetch('/api/customers', { headers: authHeaders() });
                    if (!res.ok) return null;
                    const list = await res.json();
                    window.OfflineQueue?.cacheCustomers(list);
                    return list;
                } catch { return null; } finally { customersRefresh = null; }
            })();
            return customersRefresh;
        }
        async function cachedTillCustomers() {
            return (await window.OfflineQueue?.getCachedCustomers().catch(() => [])) || [];
        }

        async function openCustomer() {
            for (const id of ['custSearch', 'custName', 'custPhone']) document.getElementById(id).value = '';
            document.getElementById('custMatches').innerHTML = '';
            document.getElementById('custNew').open = false;
            openModal('customerModal');
            document.getElementById('custSearch').focus();
            customerList = await cachedTillCustomers();
            refreshTillCustomers().then(fresh => {
                if (fresh) { customerList = fresh; findCustomer(); }
                else if (!customerList.length) notify('Offline: customers cannot be looked up', 'warning');
            });
        }

        function findCustomer() {
            const q = document.getElementById('custSearch').value.trim().toLowerCase();
            const found = q.length < 2 ? [] : customerList.filter(c => `${c.name} ${c.phone || ''}`.toLowerCase().includes(q)).slice(0, 8);
            document.getElementById('custMatches').innerHTML = found.map(c =>
                `<button type="button" class="cust-row" data-customer="${Number(c.id)}"><span>${esc(c.name)}</span><small>${esc(c.phone || '')}</small></button>`).join('')
                || (q.length < 2 ? '' : '<p>No match. Add them below.</p>');
        }
        document.getElementById('custMatches').addEventListener('click', e => {
            const b = e.target.closest('[data-customer]');
            if (!b) return;
            setCustomer(customerList.find(c => c.id === Number(b.dataset.customer)));
            closeModal('customerModal');
        });

        async function saveCustomer() {
            try {
                const res = await fetch('/api/customers/quick', { method: 'POST', headers: authHeaders(),
                    body: JSON.stringify({ name: document.getElementById('custName').value, phone: document.getElementById('custPhone').value }) });
                const data = await res.json();
                if (!res.ok) return notify(data.message || 'Could not save the customer', 'error');
                setCustomer(data);
                closeModal('customerModal');
                notify(data.existing ? `That number belongs to ${data.name}` : 'Customer added', 'success');
            } catch { notify('Offline: add the customer when the connection is back', 'error'); }
        }

        const splitParts = () => [...document.querySelectorAll('.split-part')]
            .map(i => ({ method: i.dataset.method, amount: Math.round((parseFloat(i.value) || 0) * 100) / 100 }))
            .filter(p => p.amount > 0);

        function updateSplit() {
            const parts = splitParts();
            const left = Math.round((computeCartTotals().total - parts.reduce((s, p) => s + p.amount, 0)) * 100) / 100;
            document.getElementById('splitLeftLabel').textContent = left < 0 ? 'Too much by' : 'Left to pay';
            document.getElementById('splitLeft').textContent = formatCurrency(Math.abs(left));
            document.getElementById('splitConfirm').disabled = !(left === 0 && parts.length > 1);
        }
        document.querySelectorAll('.split-part').forEach(i => i.addEventListener('input', updateSplit));

        function openSplit() {
            if (!cart.length) return notify('Cart is empty', 'error');
            if (cart.some(item => item.returnMode)) return processReturn();
            document.querySelectorAll('.split-part').forEach(i => { i.value = ''; });
            document.getElementById('splitAmount').textContent = formatCurrency(computeCartTotals().total);
            updateSplit();
            openModal('splitModal');
            document.getElementById('splitCash').focus();
        }

        async function confirmSplit() {
            const parts = splitParts();
            closeModal('splitModal');
            await submitPayment('split', parts);
        }

        /* Take payment */
        let payMethod = 'cash';
        const PAY_TEXT = {
            cash: ['Cash payment', ''],
            momo: ['Mobile Money', 'Confirm the money has arrived on the phone before completing.'],
            card: ['Card payment', 'Confirm the card terminal shows approved before completing.']
        };

        function openPayment(method) {
            payMethod = method;
            const total = computeCartTotals().total;
            document.getElementById('payTitle').textContent = PAY_TEXT[method][0];
            document.getElementById('payHint').textContent = PAY_TEXT[method][1];
            document.getElementById('payAmount').textContent = formatCurrency(total);
            document.getElementById('cashFields').style.display = method === 'cash' ? 'block' : 'none';
            // exact amount, then the next notes a customer is likely to hand over
            const notes = [...new Set([total, ...[5, 10, 20, 50, 100, 200].map(n => Math.ceil(total / n) * n)])].filter(n => n >= total).slice(0, 4);
            document.getElementById('quickCash').innerHTML = notes.map((n, i) =>
                `<button type="button" class="ui-btn" onclick="setTender(${n})">${i === 0 ? 'Exact' : n}</button>`).join('');
            const tender = document.getElementById('tender');
            tender.value = '';
            updateChange();
            document.getElementById('paymentModal').classList.add('active');
            setTimeout(() => (method === 'cash' ? tender : document.getElementById('payConfirm')).focus(), 50);
        }

        function setTender(amount) {
            document.getElementById('tender').value = amount.toFixed(2);
            updateChange();
            document.getElementById('payConfirm').focus();
        }

        // An empty box means the exact amount was handed over
        function updateChange() {
            const total = computeCartTotals().total;
            const value = document.getElementById('tender').value;
            const change = (value === '' ? total : parseFloat(value) || 0) - total;
            const short = change < -0.001;
            document.getElementById('changeRow').classList.toggle('short', short);
            document.querySelector('#changeRow span').textContent = short ? 'Still owed' : 'Change';
            document.getElementById('changeDue').textContent = formatCurrency(Math.abs(change));
            document.getElementById('payConfirm').disabled = payMethod === 'cash' && short;
        }

        function closePayment() {
            document.getElementById('paymentModal').classList.remove('active');
            document.getElementById('barcodeInput').focus();
        }

        function confirmPayment() {
            if (document.getElementById('payConfirm').disabled) return;
            document.getElementById('paymentModal').classList.remove('active');
            submitPayment(payMethod);
        }

        document.addEventListener('keydown', e => {
            if (e.key === 'Escape') document.querySelectorAll('#paymentModal.active').forEach(closePayment);
        });

        // Shown in search results and on each cart line
        // Only the main shop may sell what it does not have; in other shops an empty item is faded out
        function unsellable(product) {
            return !!(window.currentUser && window.currentUser.can_sell_negative === false && heldHere(product) <= 0);
        }

        // What this shop itself holds (an admin's list shows the total across shops and the warehouse)
        function heldHere(product) {
            if (!product) return 0;
            const n = product.stock_for_branch !== undefined && product.stock_for_branch !== null ? product.stock_for_branch : product.stock;
            return Number(n) || 0;
        }

        function stockLabel(product) {
            const n = product ? heldHere(product) : null;
            if (n === null || n === undefined) return '';
            const level = n <= 0 ? 'out' : n <= 5 ? 'low' : '';
            return `<span class="stock ${level}">${n <= 0 ? 'Out of stock' : n + ' left in stock'}</span>`;
        }

        function renderCart() {
            const cartItems = document.getElementById('cartItems');
            const subTotalEl = document.getElementById('subTotal');
            const discountRow = document.getElementById('discountRow');
            const discountAmtEl = document.getElementById('discountAmt');
            const taxRowsEl = document.getElementById('taxRows');
            const grandTotalEl = document.getElementById('grandTotal');
            const cartCount = document.getElementById('cartCount');

            if (!cart.length) {
                cartItems.innerHTML = '<div class="cart-empty"><i class="fas fa-shopping-basket"></i><strong>No items yet</strong><span>Scan a barcode or tap a product.</span></div>';
                cartCount.textContent = '0 items';
                subTotalEl.textContent = formatCurrency(0);
                discountRow.style.display = 'none';
                taxRowsEl.innerHTML = '';
                grandTotalEl.textContent = formatCurrency(0);
                delete document.querySelector('.btn-cash').dataset.total;
                return;
            }

            let displaySubtotal = 0;
            let refundTotal = 0;
            let isReturnMode = cart.some(item => item.returnMode);

            const allSelected = cart.filter(item => item.returnMode && item.selectedForReturn).length === cart.filter(item => item.returnMode).length;
            let itemsHtml = isReturnMode ? `<label class="cart-labels"><input type="checkbox" id="selectAllReturns" ${allSelected ? 'checked' : ''} onclick="toggleSelectAllReturns(this)"> Select all items</label>` : '';

            cart.forEach((item, index) => {
                const price = parseFloat(item.price) || 0;
                const qty = parseInt(item.qty) || 1;

                // Calculate item discount
                let itemDiscount = 0;
                if (item.promoCode && item.promoType) {
                    if (item.promoType === 'percentage') {
                        itemDiscount = (price * qty) * (parseFloat(item.promoValue) || 0) / 100;
                    } else if (item.promoType === 'fixed') {
                        itemDiscount = parseFloat(item.promoValue) || 0;
                    }
                }

                const itemTotal = (price * qty) - itemDiscount;
                displaySubtotal += itemTotal;

                if (isReturnMode && item.selectedForReturn) {
                    refundTotal += item.qty * item.price;
                }

                const hasPromo = item.promoCode ? 'has-promo' : '';
                const promoDisplay = item.promoCode ? `${item.promoCode}` : '';

                const returnClass = item.returnMode ? 'return-item' : '';
                const check = item.returnMode ? `<div class="check"><input type="checkbox" class="return-checkbox" aria-label="Return ${esc(item.name)}" data-index="${index}" ${item.selectedForReturn ? 'checked' : ''} onchange="toggleItemReturn(${index}, this.checked)"></div>` : '';
                const promoTitle = item.promoType === 'percentage' ? item.promoValue + '% off' : item.promoType === 'fixed' ? formatCurrency(item.promoValue) + ' off' : 'Enter promo code';

                itemsHtml += `
            <div class="cart-item ${returnClass}">
                ${check}
                <div class="cart-item-name">${esc(item.name)}${item.returnMode ? '<span class="return-tag">RETURN</span>' : ''}
                    <span class="cart-item-details">${formatCurrency(price)} each · ${esc(item.barcode)} ${item.returnMode ? '' : stockLabel(products.find(p => String(p.id) === String(item.id)) || products.find(p => p.barcode === item.barcode))}</span>
                </div>
                <div class="cart-item-price">${formatCurrency(itemTotal)}
                    ${itemDiscount > 0 ? `<div class="item-discount-badge">-${formatCurrency(itemDiscount)}</div>` : ''}
                </div>
                <div class="cart-controls">
                    <div class="stepper">
                        <button class="qty-btn" onclick="updateQty(${index}, -1)" title="${item.returnMode ? 'Return fewer' : 'Fewer'}" aria-label="One fewer">−</button>
                        <input type="number" value="${qty}" min="1" ${item.returnMode ? `max="${item.originalQty}"` : ''} aria-label="Quantity" onchange="setQty(${index}, this.value)" onclick="this.select()">
                        <button class="qty-btn" onclick="updateQty(${index}, 1)" title="${item.returnMode ? 'Return more' : 'More'}" aria-label="One more">+</button>
                    </div>
                    ${item.returnMode ? '<span style="flex:1"></span>' : `<input type="text" class="promo-input ${item.promoCode ? 'has-promo' : ''}" value="${esc(item.promoCode || '')}" placeholder="Item promo" aria-label="Item promo code" title="${esc(promoTitle)}" onblur="applyItemPromo(${index}, this.value)" onkeypress="if(event.key==='Enter')applyItemPromo(${index}, this.value)">`}
                    <button class="delete-btn" onclick="removeItemFromCart(${index})" aria-label="Remove item"><i class="fas fa-trash"></i></button>
                </div>
            </div>
        `;
            });
            cartItems.innerHTML = itemsHtml;

            const discount = displaySubtotal * discountRate;
            const taxable = displaySubtotal - discount;

            // Calculate Taxes dynamically
            let totalTax = 0;
            let taxHtml = '';

            const combinedRate = activeTaxes.reduce((sum, t) => sum + (parseFloat(t.rate) || 0) / 100, 0);
            activeTaxes.forEach(tax => {
                const rate = parseFloat(tax.rate) || 0;
                if (rate > 0) { // Only show taxes with rate > 0
                    // Tax is already inside the price
                    const amount = taxable * (rate / 100) / (1 + combinedRate);
                    totalTax += amount;
                    taxHtml += `<div class="summary-row"><span>${tax.name} (${tax.rate}%)</span><span>${formatCurrency(amount)}</span></div>`;
                }
            });

            const finalTotal = isReturnMode ? refundTotal : taxable; // Total stays the same (tax-inclusive)
            const label = isReturnMode ? "Total Refund" : "Total";
            const sublabel = isReturnMode ? "Subtotal (Remaining)" : "Subtotal";

            cartCount.textContent = `${cart.length} item${cart.length !== 1 ? 's' : ''}`;
            subTotalEl.textContent = formatCurrency(taxable - totalTax); // Show net amount before tax
            document.querySelector('.summary-row span:first-child').textContent = sublabel;

            if (discount > 0) {
                discountRow.style.display = 'flex';
                discountAmtEl.textContent = `-${formatCurrency(discount)}`;
            } else {
                discountRow.style.display = 'none';
            }

            taxRowsEl.innerHTML = taxHtml;
            grandTotalEl.textContent = formatCurrency(finalTotal);
            document.querySelector('.btn-cash').dataset.total = formatCurrency(finalTotal);
            document.querySelector('.total span:first-child').textContent = label;

            // Broadcast to Customer Display
            customerChannel.postMessage({
                type: 'CART_UPDATE',
                cart: cart,
                subtotal: displaySubtotal,
                discount: discount,
                vat: totalTax, // Legacy field for display
                total: finalTotal
            });
        }

        function removeItemFromCart(index) {
            cart.splice(index, 1);
            renderCart();
            notify("Item removed from cart", "success");
        }

        async function applyPromo() {
            const code = document.getElementById('promoCode').value.trim().toUpperCase();
            const token = localStorage.getItem('authToken');
            console.log('applyPromo called with code:', code, 'token exists:', !!token);

            try {
                const res = await fetch(`/api/promotions/validate/${code}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });
                console.log('Promo validation response status:', res.status);

                if (res.ok) {
                    const data = await res.json();
                    console.log('Promo validation success:', data);
                    discountRate = parseFloat(data.discount_percentage) / 100;
                    currentPromoCode = code;
                    notify(`Promo applied: ${data.discount_percentage}% Off`, "success");
                } else {
                    console.log('Promo validation failed');
                    discountRate = 0;
                    currentPromoCode = null;
                    notify("Invalid promo code", "error");
                }
            } catch (e) {
                console.error('Promo validation error:', e);
                notify("Connection error", "error");
            }
            console.log('Calling renderCart after promo attempt');
            renderCart();
        }

        async function applyItemPromo(index, code) {
            const item = cart[index];
            code = code.trim().toUpperCase();

            // Clear promo if input is empty
            if (!code) {
                delete item.promoCode;
                delete item.promoType;
                delete item.promoValue;
                renderCart();
                return;
            }

            // Check for system-defined promo codes
            const token = localStorage.getItem('authToken');
            try {
                const res = await fetch(`/api/promotions/validate/${code}`, {
                    headers: { 'Authorization': `Bearer ${token}` }
                });

                if (res.ok) {
                    const data = await res.json();
                    item.promoCode = code;
                    item.promoType = data.discount_type || 'percentage';
                    item.promoValue = parseFloat(data.discount_percentage) || parseFloat(data.discount_value) || 0;
                    notify(`${item.name}: ${data.discount_percentage || data.discount_value}${item.promoType === 'percentage' ? '%' : getCurrencySymbol()} off applied`, 'success');
                } else {
                    // Check for manual promo codes (SAVE5, 10%, 5, 10.50, etc.)
                    const percentageMatch = code.match(/(\d+)%/);
                    if (percentageMatch) {
                        item.promoCode = code;
                        item.promoType = 'percentage';
                        item.promoValue = parseFloat(percentageMatch[1]);
                        notify(`${item.name}: ${item.promoValue}% discount applied`, 'success');
                    } else if (code.startsWith('SAVE') || code.startsWith('DISCOUNT')) {
                        const amountMatch = code.match(/\d+\.?\d*/);
                        if (amountMatch) {
                            item.promoCode = code;
                            item.promoType = 'fixed';
                            item.promoValue = parseFloat(amountMatch[0]);
                            notify(`${item.name}: ${formatCurrency(item.promoValue)} discount applied`, 'success');
                        }
                    } else if (/^\d+\.?\d*$/.test(code)) {
                        // Plain number (e.g., "5" or "10.50") - treat as fixed amount
                        item.promoCode = code;
                        item.promoType = 'fixed';
                        item.promoValue = parseFloat(code);
                        notify(`${item.name}: ${formatCurrency(item.promoValue)} discount applied`, 'success');
                    } else {
                        delete item.promoCode;
                        delete item.promoType;
                        delete item.promoValue;
                        notify(`Invalid promo code for ${item.name}`, 'error');
                    }
                }
            } catch (e) {
                console.error('Item promo error:', e);
                notify('Connection error applying promo', 'error');
            }

            renderCart();
        }

        /* ======================
           UI FUNCTIONS
           ====================== */

        function toggleUserMenu() {
            document.getElementById('userDropdown').classList.toggle('show');
        }

        function toggleNotifMenu(e) {
            e.stopPropagation();
            const open = document.getElementById('notifDropdown').classList.toggle('show');
            document.getElementById('userDropdown').classList.remove('show');
            if (open) renderNotifications();
        }

        function renderNotifications() {
            const list = document.getElementById('notifList');
            const badge = document.getElementById('notifCount');
            console.log('renderNotifications called, list exists:', !!list, 'badge exists:', !!badge, 'notifications count:', notifications?.length || 0);
            if (!list || !badge) return;

            if (!notifications || notifications.length === 0) {
                list.innerHTML = '<div class="notif-empty">No new alerts</div>';
                list.classList.remove('scrollable');
                badge.style.display = 'none';
                console.log('No notifications to display');
            } else {
                const unread = notifications.filter(n => !n.read).length;
                badge.textContent = unread;
                badge.style.display = unread ? 'block' : 'none';

                // Add scrollable class if more than 5 items
                if (notifications.length > 5) {
                    list.classList.add('scrollable');
                } else {
                    list.classList.remove('scrollable');
                }

                list.innerHTML = notifications.map((n, i) => `
            <div class="notif-item ${n.read ? '' : 'unread'}" style="cursor:pointer;${n.read ? '' : 'border-left:3px solid var(--primary);font-weight:600;'}" onclick="readNotification(${i}, event)">
                <div class="notif-content">
                    <div class="notif-item-title">${n.title}</div>
                    <div class="notif-item-desc">${n.message}</div>
                    <div class="notif-item-time">${new Date(n.timestamp).toLocaleTimeString()}</div>
                </div>
            </div>
        `).join('');
                console.log('Rendered', notifications.length, 'notifications', notifications.length > 5 ? '(scrollable)' : '(no scroll)');
            }
        }

        // Clicking one alert marks only that one as read; the others keep counting
        function readNotification(index, e) {
            if (e) e.stopPropagation();
            if (!notifications[index] || notifications[index].read) return;
            notifications[index].read = true;
            localStorage.setItem('pos_notifications', JSON.stringify(notifications));
            renderNotifications();
        }

        function clearNotifications(e) {
            if (e) e.stopPropagation();
            notifications = [];
            localStorage.setItem('pos_notifications', JSON.stringify(notifications));
            renderNotifications();
        }

        function addNotification(title, message) {
            console.log('addNotification called:', title, message);
            const notif = {
                title,
                message,
                timestamp: new Date().toISOString()
            };
            notifications.unshift(notif);
            if (notifications.length > 20) notifications.pop();
            localStorage.setItem('pos_notifications', JSON.stringify(notifications));
            console.log('Notifications updated:', notifications.length, 'items');
            renderNotifications();
            if (typeof notify === 'function') notify(`${title}: ${message}`, "success");
        }

        function lowStockCheck(list) {
            let shown = 0;
            (list || []).forEach(p => {
                if (shown >= 3) return;
                const threshold = p.reorder_level || 10;
                if (p.stock > 0 && p.stock <= threshold) {
                    const alreadyNotified = notifications.some(n => n.title === 'Stock Alert' && n.message.includes(p.name));
                    if (!alreadyNotified) {
                        addNotification('Stock Alert', `Low stock for ${p.name}: ${p.stock} units remaining.`);
                        shown++;
                    }
                }
            });
        }

        window.onclick = function (e) {
            if (!e.target.closest('.notif-wrapper')) document.getElementById('notifDropdown').classList.remove('show');
            if (!e.target.closest('.user-menu')) {
                document.getElementById('userDropdown').classList.remove('show');
            }
        };

        function updateTime() {
            document.getElementById('dateTime').textContent = new Date().toLocaleString();
        }

        setInterval(updateTime, 1000);
        updateTime();

        async function logout() {
            notify("Logged out. Redirecting...", "success");
            if (window.authGuard && typeof window.authGuard.logout === 'function') {
                return window.authGuard.logout();
            }
            const token = localStorage.getItem('authToken');
            try {
                if (token) {
                    await fetch('/api/logout', {
                        method: 'POST',
                        headers: { 'Authorization': `Bearer ${token}` }
                    }).catch(() => {});
                }
            } catch (e) { console.error(e); }
            localStorage.clear();
            sessionStorage.clear();
            window.location.replace('/login?logout=true');
        }

        function notify(message, type) {
            console.log('NOTIFY called:', message, type);
            const notification = document.getElementById('notification');
            if (!notification) {
                console.error('Notification element not found!');
                return;
            }
            notification.className = `notification show ${type}`;
            notification.textContent = message;
            console.log('Notification element updated:', notification.className, notification.textContent);
            setTimeout(() => {
                notification.className = 'notification';
                console.log('Notification hidden');
            }, 2500);
        }

        function openCustomerDisplay() {
            window.open('customer-display', 'CustomerDisplay', 'width=800,height=600,menubar=no,toolbar=no');
        }

        function openCreditPortal() {
            document.getElementById('managerTokenModal').classList.add('active');
            const input = document.getElementById('managerTokenInput');
            input.value = '';
            setTimeout(() => input.focus(), 100);
            document.getElementById('tokenError').style.display = 'none';
        }

        function closeManagerTokenModal() {
            document.getElementById('managerTokenModal').classList.remove('active');
        }

        async function verifyManagerToken() {
            const token = document.getElementById('managerTokenInput').value.trim();
            const errorEl = document.getElementById('tokenError');

            if (!token) {
                errorEl.textContent = "Please enter a code";
                errorEl.style.display = 'block';
                return;
            }

            try {
                const authToken = localStorage.getItem('authToken');
                const res = await fetch('/api/verify-auth-code', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${authToken}` },
                    body: JSON.stringify({ code: token })
                });

                if (res.ok) {
                    creditOverrideCode = token;
                    closeManagerTokenModal();
                    openCreditSaleModal(); // Open the sale modal instead of redirecting
                } else {
                    const data = await res.json();
                    errorEl.textContent = data.message || "Invalid Authorization Code";
                    errorEl.style.display = 'block';
                    document.getElementById('managerTokenInput').value = '';
                    document.getElementById('managerTokenInput').focus();
                }
            } catch (e) {
                console.error(e);
                errorEl.textContent = "Connection Error";
                errorEl.style.display = 'block';
            }
        }

        let lastTransactionId = null;
        let creditOverrideCode = null;
        // After a sale: ask the user if they want a receipt; if yes, print straight away via QZ Tray.
        function handlePostPayment(id, isReturn = false) {
            lastTransactionId = id;
            notify(isReturn ? "Return Processed Successfully!" : "Transaction Completed Successfully!", "success");
            applySoldLocally(cart.map(i => ({ id: i.id, qty: i.qty })), isReturn ? 1 : -1);
            clearCart();
            setPayButtons(true);
            promptPrintReceipt(id, isReturn);
        }

        function promptPrintReceipt(id, isReturn = false) {
            const modal = document.getElementById('receiptPromptModal');
            const yesBtn = document.getElementById('btnPrintReceipt');
            const noBtn = document.getElementById('btnNoReceipt');
            const titleEl = modal?.querySelector('h3');
            const msg = modal?.querySelector('p');
            if (!modal || !yesBtn || !noBtn) {
                printReceipt(id);
                document.getElementById('barcodeInput')?.focus();
                return;
            }
            if (titleEl) {
                titleEl.textContent = isReturn ? 'Return Processed!' : 'Sale Successful!';
            }
            if (msg) {
                msg.textContent = isReturn
                    ? 'Would you like to print a receipt for this return?'
                    : 'Would you like to print a receipt for this transaction?';
            }
            modal.classList.add('active');

            const cleanup = () => {
                modal.classList.remove('active');
                yesBtn.removeEventListener('click', onYes);
                noBtn.removeEventListener('click', onNo);
                document.removeEventListener('keydown', onKey, true);
                document.getElementById('barcodeInput')?.focus();
            };
            const onYes = () => {
                cleanup();
                printReceipt(id);
            };
            const onNo = () => {
                cleanup();
            };
            const onKey = (e) => {
                if (!modal.classList.contains('active')) return;
                if (e.key === 'Enter' || e.key === 'y' || e.key === 'Y') {
                    e.preventDefault();
                    e.stopImmediatePropagation();
                    onYes();
                } else if (e.key === 'Escape' || e.key === 'n' || e.key === 'N') {
                    e.preventDefault();
                    e.stopImmediatePropagation();
                    onNo();
                }
            };
            yesBtn.addEventListener('click', onYes);
            noBtn.addEventListener('click', onNo);
            document.addEventListener('keydown', onKey, true);
            setTimeout(() => yesBtn.focus(), 30);
        }

        function printReceipt(id) {
            document.getElementById('receiptPrintFrame')?.remove();
            const frame = document.createElement('iframe');
            frame.id = 'receiptPrintFrame';
            frame.title = 'Receipt';
            frame.setAttribute('aria-hidden', 'true');
            // Off screen but full size: some browsers print a zero-size frame blank
            frame.style.cssText = 'position:fixed;left:-10000px;top:0;width:420px;height:900px;border:0;';
            frame.src = `receipt?id=${encodeURIComponent(id)}&print=1&embed=1`;
            document.body.appendChild(frame);
            // The receipt says when it has printed; the frame goes in any case after a minute
            setTimeout(() => frame.remove(), 60000);
        }
        window.addEventListener('message', e => {
            if (e.origin === location.origin && e.data === 'receipt-printed') {
                document.getElementById('receiptPrintFrame')?.remove();
                document.getElementById('barcodeInput')?.focus();
            }
        });

        /* CREDIT SALE LOGIC */
        let allCreditCustomers = [];
        let selectedCreditCustomer = null;

        async function openCreditSaleModal() {
            if (cart.length === 0) {
                notify("Cart is empty", "error");
                return;
            }

            const grandTotal = computeCartTotals().total;

            document.getElementById('creditSaleTotal').textContent = formatCurrency(grandTotal);
            document.getElementById('creditSaleModal').classList.add('active');
            document.getElementById('creditCustomerSearch').focus();

            // Customers: cached list at once, server copy in the background
            allCreditCustomers = await cachedTillCustomers();
            refreshTillCustomers().then(fresh => { if (fresh) allCreditCustomers = fresh; });
        }

        function closeCreditSaleModal() {
            document.getElementById('creditSaleModal').classList.remove('active');
            resetCreditModal();
        }

        function resetCreditModal() {
            selectedCreditCustomer = null;
            document.getElementById('creditCustomerSearch').value = '';
            document.getElementById('creditCustomerList').style.display = 'none';
            document.getElementById('selectedCustomerCard').style.display = 'none';
            document.getElementById('btnConfirmCredit').disabled = true;
            document.getElementById('btnConfirmCredit').textContent = "Select Client to Proceed";
            document.getElementById('btnConfirmCredit').style.background = "var(--primary)";
        }

        function searchCreditCustomers() {
            const query = document.getElementById('creditCustomerSearch').value.toLowerCase();
            const list = document.getElementById('creditCustomerList');

            if (query.length < 1) {
                list.style.display = 'none';
                return;
            }

            const matches = allCreditCustomers.filter(c =>
                c.name.toLowerCase().includes(query) ||
                (c.phone && c.phone.includes(query))
            );

            list.innerHTML = matches.map(c => `
        <div class="customer-item" onclick="selectCreditCustomer(${c.id})">
            <strong>${c.name}</strong>
            <span>${c.phone || ''}</span>
        </div>
    `).join('');

            list.style.display = matches.length ? 'block' : 'none';
        }

        function selectCreditCustomer(id) {
            selectedCreditCustomer = allCreditCustomers.find(c => c.id === id);
            if (!selectedCreditCustomer) return;

            // Update UI
            document.getElementById('creditCustomerList').style.display = 'none';
            document.getElementById('creditCustomerSearch').value = selectedCreditCustomer.name;

            document.getElementById('ccName').textContent = selectedCreditCustomer.name;
            document.getElementById('ccPhone').textContent = selectedCreditCustomer.phone || 'N/A';

            const limit = parseFloat(selectedCreditCustomer.credit_limit);
            const debt = parseFloat(selectedCreditCustomer.current_balance);
            const available = limit - debt;

            document.getElementById('ccLimit').textContent = formatCurrency(limit);
            document.getElementById('ccDebt').textContent = formatCurrency(debt);
            document.getElementById('ccAvailable').textContent = formatCurrency(available);

            document.getElementById('selectedCustomerCard').style.display = 'block';

            // Check if sale is possible using safe currency parser
            const saleTotal = parseCurrency(document.getElementById('creditSaleTotal').textContent);
            const btn = document.getElementById('btnConfirmCredit');

            if (available >= saleTotal) {
                btn.disabled = false;
                btn.textContent = "Confirm Credit Sale";
                btn.style.background = "#27ae60"; // Green
            } else {
                // Since manager authorized, maybe allow override? 
                // For now, let's allow it but warn, or strictly block. 
                // Based on "apply the credit", let's assume manager auth allows override.
                btn.disabled = false;
                btn.textContent = "⚠️ Limit Exceeded - Confirm Anyway";
                btn.style.background = "#f39c12"; // Orange
            }
        }

        async function processCreditSale() {
            if (!selectedCreditCustomer) return;

            const btn = document.getElementById('btnConfirmCredit');
            btn.disabled = true;
            btn.textContent = "Processing...";

            const totals = computeCartTotals();

            const user = currentUser || window.currentUser;
            if (!user) {
                notify("User session invalid. Please login again.", "error");
                btn.disabled = false;
                btn.textContent = "Select Client to Proceed";
                return;
            }
            const token = localStorage.getItem('authToken');

            try {
                // 1. Create Transaction (Pending)
                const { res: txnRes, data: txnData } = await sendSale({
                    total: totals.total,
                    items: totals.items,
                    paymentMethod: 'credit',
                    status: 'pending',
                    promoCode: currentPromoCode,
                    customerId: selectedCreditCustomer.id
                });
                if (!txnRes.ok) {
                    notify(txnData.message || 'Error creating transaction', 'error');
                    btn.disabled = false;
                    btn.textContent = 'Try Again';
                    return;
                }

                if (txnData.transactionId) {
                    // 2. Finalize Transaction (Updates Customer Balance)
                    const finalizeRes = await fetch(`/transactions/${txnData.transactionId}/finalize`, {
                        method: 'PUT',
                        headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${token}` },
                        body: JSON.stringify({
                            paymentMethod: 'credit',
                            customerId: selectedCreditCustomer.id,
                            overrideCode: creditOverrideCode
                        })
                    })
                    if (!finalizeRes.ok) {
                        const finalizeErrorData = await finalizeRes.json().catch(() => ({}));
                        throw new Error(finalizeErrorData.message || 'Error finalizing transaction');
                    }

                    // 3. Redirect to Receipt
                    btn.textContent = "Complete";
                    btn.style.background = "#27ae60";
                    setTimeout(() => {
                        closeCreditSaleModal();
                        customerChannel.postMessage({ type: 'TRANSACTION_COMPLETE' });
                        handlePostPayment(txnData.transactionId);
                    }, 600);
                } else {
                    throw new Error("Failed to create transaction");
                }
            } catch (e) {
                console.error(e);
                notify(e.message || "Error processing credit sale", "error");
                btn.disabled = false;
                btn.textContent = "Try Again";
            }
        }

        window.onload = function () {
            renderCart();
            checkSessionAndShift();
        }

        /* ======================
           PRODUCT MANAGEMENT
           ====================== */

        // Refresh products from the server
        // The till downloads the whole product list once. After that it asks only for what changed
        // (a few products, not 13 MB), once a minute and when the window comes back, and never while
        // someone is scanning or typing.
        let productsSyncedAt = null;
        let lastKeyAt = 0;
        document.addEventListener('keydown', () => { lastKeyAt = Date.now(); }, true);
        let syncBusy = false, lastSyncTry = 0;
        async function syncProductChanges() {
            if (!productsSyncedAt || syncBusy || !navigator.onLine) return;
            if (Date.now() - lastKeyAt < 4000 || saleBusy) { setTimeout(syncProductChanges, 5000); return; } // someone is working
            if (Date.now() - lastSyncTry < 20000) return;
            syncBusy = true; lastSyncTry = Date.now();
            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch(`/api/products/full?limit=all&forTill=1&changedSince=${encodeURIComponent(productsSyncedAt)}`, { headers: { 'Authorization': `Bearer ${token}` } });
                if (!res.ok) return;
                const changed = await res.json();
                productsSyncedAt = res.headers.get('X-Server-Time') || productsSyncedAt;
                if (!Array.isArray(changed) || !changed.length) return;
                const byId = new Map(products.map((p, i) => [p.id, i]));
                const touched = [];
                for (const row of changed) {
                    const i = byId.get(row.id);
                    if (row.deleted_at) { if (i !== undefined) products[i] = null; continue; }
                    const item = { ...row, price: parseFloat(row.price), stock: parseInt(row.stock) || 0 };
                    if (i === undefined) products.push(item); else products[i] = item;
                    touched.push(item);
                    lastProductSnapshot.set(item.id, { price: item.price, stock: item.stock });
                }
                products = products.filter(Boolean);
                window.products = products;
                renderCart();
                lowStockCheck(touched);
                // Saved copy for selling offline, written once things are quiet
                setTimeout(() => window.OfflineQueue?.cacheProducts(products), 3000);
            } catch (e) {
                console.warn('Product changes not fetched:', e.message);
            } finally {
                syncBusy = false;
            }
        }

        // After a sale: take the sold quantities off at once, here, without downloading anything
        function applySoldLocally(lines, direction = -1) {
            for (const line of lines) {
                const p = products.find(x => x.id === line.id);
                if (p) p.stock = (parseInt(p.stock) || 0) + direction * (Number(line.qty) || 0);
            }
        }

        async function refreshProducts() {
            console.log("Refreshing products...");
            const scanResult = document.getElementById('scanResult');
            scanResult.innerHTML = '🔄 Loading products...';

            // Also refresh taxes
            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch('/api/taxes/active', { headers: { 'Authorization': `Bearer ${token}` } });
                if (res.ok) {
                    activeTaxes = await res.json();
                    console.log("Refreshed active taxes:", activeTaxes);
                    renderCart(); // Re-calculate totals with new taxes
                }
            } catch (e) { console.error("Error refreshing taxes", e); }

            try {
                const token = localStorage.getItem('authToken');
                const response = await fetch(window.location.origin + '/api/products/full?limit=all&forTill=1', {
                    headers: {
                        'Authorization': `Bearer ${token}`
                    }
                });

                if (!response.ok) throw new Error(`HTTP error! status: ${response.status}`);
                const data = await response.json();
                productsSyncedAt = response.headers.get('X-Server-Time') || productsSyncedAt;
                const isFirstLoad = lastProductSnapshot.size === 0;

                // Ensure numeric values are actually numbers (Postgres returns decimals as strings)
                products = data.map(p => {
                    const item = {
                        ...p,
                        price: parseFloat(p.price),
                        stock: parseInt(p.stock) || 0
                    };

                    if (!isFirstLoad) {
                        const snapshot = lastProductSnapshot.get(p.id);  // Use ID instead of barcode
                        if (!snapshot) {
                            addNotification('New Product Added', `${item.name} is now available in inventory.`);
                        } else if (snapshot.price !== item.price) {
                            addNotification('Price Update', `${item.name} price changed from ${formatCurrency(snapshot.price)} to ${formatCurrency(item.price)}`);
                        } else if (snapshot.stock < item.stock) {
                            // Stock was added (restocked)
                            const added = item.stock - snapshot.stock;
                            addNotification('Stock Added', `${item.name} restocked: +${added} units (now ${item.stock} total)`);
                        }
                    }

                    lastProductSnapshot.set(p.id, { price: item.price, stock: item.stock });  // Use ID instead of barcode
                    return item;
                });
                window.OfflineQueue?.cacheProducts(products); // kept for selling without a network
                renderCart(); // show fresh stock figures
                console.log(`Loaded ${products.length} products`);

                // Show success message
                scanResult.innerHTML = `✅ Loaded ${products.length} products`;
                setTimeout(() => scanResult.innerHTML = '', 2000);

                return products;
            } catch (error) {
                console.error("Failed to load products:", error);
                const kept = await window.OfflineQueue?.getCachedProducts().catch(() => []);
                if (kept?.length) {
                    products = kept;
                    scanResult.innerHTML = `Offline: using ${kept.length} saved products`;
                    return products;
                }
                const errorMsg = "Failed to load products.";
                scanResult.innerHTML = `❌ ${errorMsg}`;
                notify(errorMsg, "error");
                return [];
            }
        }

        /* ======================
           INITIALIZATION
           ====================== */

        // Check session and shift status
        async function checkSessionAndShift() {
            try {
                const token = localStorage.getItem('authToken');
                if (!token) {
                    window.location.href = '/login';
                    return false;
                }

                const sessionRes = await fetch('/api/session', {
                    headers: { 'Authorization': `Bearer ${token}` }
                });

                if (!sessionRes.ok) {
                    window.location.href = '/';
                    return false;
                }

                const { user } = await sessionRes.json();

                // Store user in global scope for other functions
                window.currentUser = user;
                currentUser = user;

                // Only cashiers run shifts; managers sell without one
                if (['cashier', 'teller'].includes(String(user.role).toLowerCase())) {
                    // Check for active shift. A failed check is retried: it does not mean there is no shift.
                    let shiftRes;
                    for (let attempt = 1; attempt <= 3; attempt++) {
                        shiftRes = await fetch('/api/shifts/active', {
                            headers: { 'Authorization': `Bearer ${token}` }
                        });
                        if (shiftRes.ok || shiftRes.status === 401) break;
                        await new Promise(done => setTimeout(done, attempt * 1000));
                    }

                    if (shiftRes.status === 401) {
                        window.location.href = '/login';
                        return false;
                    }
                    if (!shiftRes.ok) throw new TypeError('shift check unavailable'); // fall back to the till already open on this device

                    const shiftData = await shiftRes.json();
                    if (!shiftData.active) {
                        localStorage.removeItem('tillOpen');
                        window.location.href = '/open-shift';
                        return false;
                    }
                } else {
                    document.querySelector('a[href="close-shift"]')?.remove();
                }

                // Lets the till reopen without a network. The server still checks every sale when it uploads.
                localStorage.setItem('tillOpen', JSON.stringify({ token, user, at: Date.now() }));
                return true;
            } catch (error) {
                console.error('Session check error:', error);
                // fetch rejects only when the server cannot be reached
                const kept = JSON.parse(localStorage.getItem('tillOpen') || 'null');
                if (kept && kept.token === localStorage.getItem('authToken') && Date.now() - kept.at < 16 * 3600000) {
                    window.currentUser = currentUser = kept.user;
                    notify('No connection. Sales are saved on this till and upload later.', 'warning', 5000);
                    return true;
                }
                if (!navigator.onLine) { window.location.href = '/'; return false; }
                document.documentElement.classList.remove('till-checking'); // show the warning
                notify('Could not check your shift. Trying again…', 'warning', 5000);
                setTimeout(() => location.reload(), 5000);
                return false;
            }
        }

        function updateConnectionBadge() {
            const badge = document.getElementById('connectionStatusBadge');
            const dot = document.getElementById('statusDot');
            const text = document.getElementById('statusText');
            if (!badge || !dot || !text) return;
            if (navigator.onLine) {
                badge.style.background = '#dcfce7';
                badge.style.color = '#15803d';
                dot.style.background = '#22c55e';
                text.textContent = 'Online';
            } else {
                badge.style.background = '#EEF0FA';
                badge.style.color = '#182888';
                dot.style.background = '#384898';
                text.textContent = 'Offline Mode';
            }
        }
        window.addEventListener('online', updateConnectionBadge);
        window.addEventListener('offline', updateConnectionBadge);

        // Initialize on page load
        document.addEventListener('DOMContentLoaded', async function () {
            updateConnectionBadge();
            // Check session and shift status first
            const isAuthenticated = await checkSessionAndShift();
            if (isAuthenticated) document.documentElement.classList.remove('till-checking'); // see pos.html
            if (!isAuthenticated) return;

            // Load Active Taxes
            try {
                const token = localStorage.getItem('authToken');
                const res = await fetch('/api/taxes/active', { headers: { 'Authorization': `Bearer ${token}` } });
                if (res.ok) {
                    activeTaxes = await res.json();
                    localStorage.setItem('tillTaxes', JSON.stringify(activeTaxes));
                    console.log("Loaded active taxes:", activeTaxes);
                } else {
                    // Fallback if no taxes defined or error
                    console.warn("Could not load taxes, defaulting to 0");
                    activeTaxes = [];
                }
            } catch (e) { activeTaxes = JSON.parse(localStorage.getItem('tillTaxes') || '[]'); }

            // Update User Info
            const user = window.currentUser;
            if (user) {
                document.getElementById('userName').textContent = user.name || 'User';
                const dropdownHeader = document.querySelector('.user-dropdown .header');
                if (dropdownHeader) {
                    dropdownHeader.querySelector('strong').textContent = user.name;
                    dropdownHeader.querySelector('span').textContent = user.role;
                }
            }

            // Initial load of products
            refreshProducts().then(() => {
                console.log('Initial product load complete');
                renderNotifications();
                // Start background checking every 60 seconds
                notifCheckInterval = setInterval(syncProductChanges, 60000);
            }).catch(err => {
                console.error('Error during initial product load:', err);
            });

            // Setup Keyboard Hotkeys (F1 - F7)
            window.addEventListener('keydown', function (e) {
                // Ignore hotkeys if any modal is active to prevent accidental triggers
                if (document.querySelector('.token-modal.active')) return;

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
                        parkOrder();
                        break;
                    case 'F6':
                        e.preventDefault();
                        openSplit();
                        break;
                    case 'F7':
                        e.preventDefault();
                        openReceiptSearch();
                        break;
                }
            });

            // Search / Enter-to-add must run before hardware scanner so suggestion Enter is handled first
            setupSearchSuggestions();
            setupHardwareScanner();

            // Add refresh button handler
            document.getElementById('refreshProducts').addEventListener('click', refreshProducts);

            const barcodeInput = document.getElementById('barcodeInput');
            barcodeInput.focus();

            // Manager Token Input Enter Key
            const tokenInput = document.getElementById('managerTokenInput');
            if (tokenInput) {
                tokenInput.addEventListener('keydown', function (e) {
                    if (e.key === 'Enter') {
                        e.preventDefault();
                        verifyManagerToken();
                    }
                });
            }

            // Auto-refresh data when window regains focus (e.g. switching back from CEO Portal)
            window.addEventListener('focus', () => {
                syncProductChanges(); // only what changed, and not while someone is scanning
            });
            updateParkedCount();

            // Park Name Input Enter Key
            const parkInput = document.getElementById('parkRefInput');
            if (parkInput) {
                parkInput.addEventListener('keydown', function (e) {
                    if (e.key === 'Enter') {
                        e.preventDefault();
                        confirmParkOrder();
                    }
                });
            }

            // Receipt Prompt Modal Handlers
            document.getElementById('btnNoReceipt').onclick = () => {
                document.getElementById('receiptPromptModal').classList.remove('active');
                clearCart();
                refreshProducts(); // Refresh stock levels after sale
            };

            document.getElementById('btnPrintReceipt').onclick = () => {
                if (lastTransactionId) {
                    window.location.href = `receipt?id=${lastTransactionId}&print=1`;
                }
            };
        });

        // Clean up on page unload
        window.addEventListener('beforeunload', closeCameraScanner);
        window.addEventListener('unload', () => customerChannel.close());
