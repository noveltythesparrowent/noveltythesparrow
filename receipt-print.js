// Pure browser printing with automatic Electron silent-print support:
// 1. Inside Electron Desktop POS: prints silently via webContents.print({ silent: true }) with no dialog.
// 2. Inside a regular browser: uses window.print() / hidden 0x0 iframe print.

function getElectronBridge() {
    try {
        if (window.electronPOS && typeof window.electronPOS.printHtml === 'function') return window.electronPOS;
        if (window.top && window.top.electronPOS && typeof window.top.electronPOS.printHtml === 'function') return window.top.electronPOS;
    } catch (_) {
        // Cross-origin access ignored
    }
    return null;
}

function buildCurrentReceiptHtml() {
    const container = document.querySelector('.receipt-container');
    if (!container) return null;
    const styles = [...document.querySelectorAll('style')].map(s => s.textContent).join('\n');
    return '<!doctype html><html><head><meta charset="utf-8"><base href="' + window.location.origin + '/"><style>' + styles + '</style>' +
        '<style>' +
        '@page { size: 80mm auto; margin: 0 1mm 1mm; }' +
        '* { box-sizing: border-box; -webkit-print-color-adjust: exact; print-color-adjust: exact; }' +
        'html, body { width: 100%; margin: 0; padding: 0; background: #fff; color: #000; display: block; }' +
        '.receipt-container { box-shadow: none !important; width: 100% !important; max-width: 68mm !important; margin: 0 auto !important; padding: 2mm 1mm 1mm !important; border: none !important; border-top: none !important; border-radius: 0 !important; color: #000 !important; }' +
        '.receipt-container * { color: #000 !important; border-color: #000 !important; }' +
        '.receipt-no-box, .txn-details, .totals-section, .items-table th { background: #fff !important; }' +
        '.items-table { width: 100% !important; table-layout: fixed !important; }' +
        '.items-table th, .items-table td { font-size: 9.5px !important; padding: 2.5px 2px !important; }' +
        '.actions { display: none !important; }' +
        '</style></head><body>' + container.outerHTML + '</body></html>';
}

function printReceipt() {
    const bridge = getElectronBridge();
    const html = bridge ? buildCurrentReceiptHtml() : null;
    if (bridge && html) {
        return bridge.printHtml(html).then((res) => {
            if (!res || !res.ok) {
                console.warn('[Electron Print] Print did not complete:', res && res.error);
                if (res && res.error === 'Print job canceled') return;
                window.focus();
                window.print();
            } else if (window.parent !== window) {
                window.parent.postMessage('receipt-printed', window.location.origin);
            }
        }).catch(() => {
            window.focus();
            window.print();
        });
    }
    window.focus();
    window.print();
}

function printHtml(htmlString) {
    const bridge = getElectronBridge();
    if (bridge) {
        return bridge.printHtml(htmlString).then((res) => {
            if (!res || !res.ok) {
                console.warn('[Electron Print] Print did not complete:', res && res.error);
                if (res && res.error === 'Print job canceled') return;
                fallbackIframePrint(htmlString);
            }
        }).catch(() => fallbackIframePrint(htmlString));
    }
    fallbackIframePrint(htmlString);
}

function fallbackIframePrint(htmlString) {
    let iframe = document.getElementById('app-print-frame');
    if (iframe) iframe.remove();
    iframe = document.createElement('iframe');
    iframe.id = 'app-print-frame';
    iframe.setAttribute('aria-hidden', 'true');
    iframe.style.cssText = 'position:fixed;right:0;bottom:0;width:0;height:0;border:0;visibility:hidden;';
    document.body.appendChild(iframe);

    const doc = iframe.contentWindow.document;
    doc.open();
    doc.write(htmlString);
    doc.close();

    iframe.contentWindow.focus();
    setTimeout(() => iframe.contentWindow.print(), 120);
}
