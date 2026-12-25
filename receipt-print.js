// Silent receipt printing via QZ Tray, with fallback to the browser print dialog.
// QZ Tray must be installed on the till PC (https://qz.io). When it is not
// reachable, printReceipt() simply calls window.print() as before.

let qzReady = null;

function qzConnect() {
    if (qzReady) return qzReady;
    qzReady = (async () => {
        if (!window.qz || !window.qz.websocket) throw new Error('QZ Tray not loaded');
        qz.security.setCertificatePromise(() => Promise.resolve(QZ_CERT_PEM));
        qz.security.setSignatureAlgorithm('SHA512');
        qz.security.setSignaturePromise(toSign => (resolve, reject) => {
            try {
                const pk = KEYUTIL.getKey(QZ_PRIVATE_KEY_PEM);
                const sig = new KJUR.crypto.Signature({ alg: 'SHA512withRSA' });
                sig.init(pk);
                sig.updateString(toSign);
                resolve(hextob64(sig.sign()));
            } catch (e) {
                reject(e);
            }
        });
        await qz.websocket.connect();
        return qz;
    })();
    // Do not cache a failed connection forever; the next print can retry.
    qzReady.catch(() => { qzReady = null; });
    return qzReady;
}

function receiptPrintHtml() {
    const container = document.querySelector('.receipt-container');
    const styles = [...document.querySelectorAll('style')].map(s => s.textContent).join('\n');
    return '<!DOCTYPE html><html><head><meta charset="utf-8"><style>' + styles + '</style>' +
        '<style>' +
        '@page { margin: 0; }' +
        'html, body { width: 100%; margin: 0; padding: 0; background: #fff; }' +
        'body { font-size: 11px; line-height: 1.3; }' +
        '.receipt-container { width: 100% !important; max-width: 100% !important; margin: 0 !important; padding: 2mm 4mm 3mm 2mm !important; box-shadow: none !important; border: none !important; border-top: none !important; overflow: hidden !important; color: #000 !important; }' +
        '.receipt-container * { color: #000 !important; border-color: #000 !important; }' +
        '.receipt-container img { max-width: 30mm !important; }' +
        '.receipt-container table { width: 100% !important; table-layout: fixed !important; }' +
        '.receipt-container table th, .receipt-container table td { padding: 2px 0 !important; font-size: 9.5px !important; line-height: 1.2 !important; }' +
        '.receipt-container .item-name { width: 58% !important; overflow-wrap: anywhere !important; word-break: break-word !important; }' +
        '.receipt-container .qty-col { width: 14% !important; }' +
        '.receipt-container .price-col { width: 28% !important; overflow-wrap: anywhere !important; }' +
        '#barcode { width: 100% !important; max-width: 100% !important; height: 12mm !important; }' +
        '.actions { display: none !important; }' +
        '</style></head><body>' + container.outerHTML + '</body></html>';
}

async function printViaQz() {
    const qz = await Promise.race([
        qzConnect(),
        new Promise((_, reject) => setTimeout(() => reject(new Error('QZ Tray timeout')), 2500))
    ]);
    const printer = await qz.printers.getDefault();
    if (!printer) throw new Error('No default printer');
    const config = qz.configs.create(printer, {
        units: 'mm',
        margins: { top: 0, right: 0, bottom: 0, left: 0 },
        copies: 1,
        orientation: 'portrait',
        scaleContent: true,
        rasterize: true,
        encoding: 'UTF-8'
    });
    const data = [{ type: 'pixel', format: 'html', flavor: 'plain', data: receiptPrintHtml() }];
    await qz.print(config, data);
}

// Single entry point for every print action on the receipt page.
function printReceipt() {
    return printViaQz().catch((err) => {
        console.warn('[QZ Tray] Silent print unavailable, falling back to browser print:', err && err.message ? err.message : err);
        window.print();
    });
}
