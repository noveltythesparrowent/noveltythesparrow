// The lettering leans a little towards the pointer. Skipped for touch screens and reduced motion.
(() => {
    const panel = document.querySelector('.auth-showcase-panel');
    if (!panel || !matchMedia('(hover: hover) and (prefers-reduced-motion: no-preference)').matches) return;
    addEventListener('pointermove', e => {
        panel.style.setProperty('--px', (e.clientX / innerWidth - .5).toFixed(3));
        panel.style.setProperty('--py', (e.clientY / innerHeight - .5).toFixed(3));
    }, { passive: true });
})();
