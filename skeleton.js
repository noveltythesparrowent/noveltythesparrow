/* Anything that says it is loading is shown as a grey outline of what is coming. */
(() => {
    const WAITING = /^[^A-Za-z]*(loading|initializing|analyzing|generating)\b.{0,50}(…|\.\.\.)$/i;
    const WHERE = 'td[colspan], p, div, h2, h4, span, li';
    const bar = width => `<span class="skel" style="width:${width}%"></span>`;
    const lines = `<span class="skel-group">${[92, 100, 78].map(bar).join('')}</span>`;
    const tiles = `<span class="skel-tiles">${'<span class="skel skel-tile"></span>'.repeat(4)}</span>`;

    function fill(el) {
        if (el.closest('button, .skel-wrap') || el.querySelector('input, select, table, div, p, button') || !WAITING.test(el.textContent.trim())) return;
        const shape = el.id === 'view' ? tiles + lines : el.id === 'kpis' ? tiles : el.matches('h2, h4, span') || el.classList.contains('user-name') ? bar(60) : lines;
        el.innerHTML = `<span class="skel-wrap" role="status" aria-label="Loading">${shape}</span>`;
        // A spinner beside the words is no longer needed
        el.parentElement?.querySelector(':scope > .spinner')?.remove();
    }
    function scan(node) {
        const el = node.nodeType === 1 ? node : node.parentElement;
        if (!el) return;
        if (el.matches(WHERE)) fill(el);
        el.querySelectorAll(WHERE).forEach(fill);
    }

    const style = document.createElement('style');
    style.textContent = `.skel-wrap, .skel-group { display: block; min-width: 90px; }
        .skel { display: block; height: 12px; margin: 9px 0; border-radius: 6px; background: linear-gradient(90deg, #e7e8ec 25%, #f4f5f7 50%, #e7e8ec 75%); background-size: 200% 100%; animation: skel 1.3s linear infinite; }
        .skel-tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 14px; margin-bottom: 14px; }
        .skel-tile { height: 92px; margin: 0; border-radius: 16px; }
        @keyframes skel { from { background-position: 200% 0; } to { background-position: -200% 0; } }
        @media (prefers-reduced-motion: reduce) { .skel { animation: none; } }`;
    document.head.appendChild(style);
    const start = () => {
        scan(document.body);
        new MutationObserver(changes => changes.forEach(c => c.addedNodes.forEach(scan))).observe(document.body, { childList: true, subtree: true });
    };
    if (document.body) start(); else document.addEventListener('DOMContentLoaded', start);
})();
