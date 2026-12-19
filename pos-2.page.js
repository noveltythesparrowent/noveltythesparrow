        // Park/Unpark Logic
        function updateParkedCount() {
            const count = parkedOrders.length;
            const badge = document.getElementById('parkedCount');
            if (badge) {
                badge.textContent = count;
                badge.style.display = count > 0 ? 'block' : 'none';
            }
        }

        function parkOrder() {
            if (cart.length === 0) return notify("Cart is empty", "error");
            document.getElementById('parkRefInput').value = "Customer " + (parkedOrders.length + 1);
            document.getElementById('parkNameModal').classList.add('active');
            setTimeout(() => {
                const input = document.getElementById('parkRefInput');
                input.focus();
                input.select();
            }, 100);
        }

        function confirmParkOrder() {
            const refInput = document.getElementById('parkRefInput').value.trim();
            const ref = refInput || "Customer " + (parkedOrders.length + 1);

            const order = {
                id: Date.now(),
                ref: ref,
                cart: [...cart],
                discountRate: discountRate,
                promoCode: currentPromoCode,
                timestamp: new Date().toISOString()
            };

            parkedOrders.push(order);
            localStorage.setItem('parkedOrders', JSON.stringify(parkedOrders));

            clearCart(); // This clears current cart
            updateParkedCount();
            logClientActivity('PARK_ORDER', { reference: ref, itemCount: order.cart.length });
            document.getElementById('parkNameModal').classList.remove('active');
            notify("Order parked successfully", "success");
        }

        function openParkedModal() {
            renderParkedOrders();
            document.getElementById('parkedModal').classList.add('active');
        }

        function renderParkedOrders() {
            const list = document.getElementById('parkedOrdersList');
            if (parkedOrders.length === 0) {
                list.innerHTML = '<p style="text-align:center; color:#666; padding: 20px;">No parked orders.</p>';
                return;
            }

            list.innerHTML = parkedOrders.map((order, index) => {
                const total = order.cart.reduce((sum, item) => sum + (item.price * item.qty), 0);
                const date = new Date(order.timestamp).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });

                // Generate a hover preview of the first 10 items in the cart
                const itemPreview = order.cart.slice(0, 10).map(i => `${i.qty}x ${i.name}`).join(', ');
                const moreItems = order.cart.length > 10 ? `, ...and ${order.cart.length - 10} more items` : '';
                const tooltipText = `${itemPreview}${moreItems}`;

                return `
            <div class="parked-item" data-tooltip="${tooltipText}">
                <div>
                    <div style="font-weight:bold; color:#333;">${order.ref}</div>
                    <div style="font-size:12px; color:#666;">${date} • ${order.cart.length} items • <strong>${formatCurrency(total)}</strong></div>
                </div>
                <div>
                    <button onclick="retrieveOrder(${index})" class="parked-btn" style="background:#27ae60;">Retrieve</button>
                    <button aria-label="Discard order" onclick="discardOrder(${index})" class="parked-btn" style="background:#7a0a14;"><i class="fas fa-trash"></i></button>
                </div>
            </div>
        `;
            }).join('');
        }

        function retrieveOrder(index) {
            if (cart.length > 0) {
                if (!confirm("Current cart is not empty. Overwrite with parked order?")) return;
            }

            const order = parkedOrders[index];
            cart = order.cart;
            discountRate = order.discountRate || 0;
            currentPromoCode = order.promoCode || null;

            // Remove from parked
            parkedOrders.splice(index, 1);
            localStorage.setItem('parkedOrders', JSON.stringify(parkedOrders));

            renderCart();
            updateParkedCount();
            logClientActivity('RETRIEVE_PARKED_ORDER', { reference: order.ref });
            document.getElementById('parkedModal').classList.remove('active');
            notify("Order retrieved", "success");
        }

        function discardOrder(index) {
            if (!confirm("Discard this parked order permanently?")) return;
            const orderRef = parkedOrders[index].ref;
            parkedOrders.splice(index, 1);
            localStorage.setItem('parkedOrders', JSON.stringify(parkedOrders));
            renderParkedOrders();
            updateParkedCount();
            logClientActivity('DISCARD_PARKED_ORDER', { reference: orderRef });
            notify("Parked order discarded", "success");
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
