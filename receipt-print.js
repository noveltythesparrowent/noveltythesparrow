// Pure browser printing:
// 1. printReceipt() — triggers window.print() on dedicated receipt.html
// 2. printHtml(htmlString) — hidden 0x0 iframe print without leaving the current page

function printReceipt() {
    window.focus();
    window.print();
}

function printHtml(htmlString) {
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
