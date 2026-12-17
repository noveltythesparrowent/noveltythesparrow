# Design System: Novelty The Sparrow

Plain HTML, CSS and JS. No framework or build step.

## Status
- Redesigned & unified across the entire suite:
  - Retail Till & Counter (`pos.html`, `pos.css`, `payment.html`, `receipt.html`, `open-shift.html`, `close-shift.html`)
  - Executive CEO Portal (`ceo-portal.html` + `suite.css` + `ui.js`)
  - Business / Company Portal (`company-portal.html`, `company-pricing.html`, `company-ui.css`, `company-ui.js`)
  - Store Manager & Warehouse Portals (`dashboard.html`, `analytics.html`, `day-report.html`, `sales-dashboard.html`, `profitability.html`, `promotions.html`, `customers.html`, `credit-customers.html`, `inventory.html`, `warehouse.html`, `pos-register.html`, `settings.html`, `bulk-upload.html`, `finish.css`, `shell.js`)

## Foundations (`theme.css`)
- Font: Plus Jakarta Sans, self-hosted in `fonts/` (it has the ₵ symbol; most fonts do not). Tabular numbers.
- Wine `#7a0a14` / `#5e0003`, sampled from the logo, for brand, focus and primary actions. Green `#0d7441` only for taking money. Amber `#8a5200` for returns and low stock.
- Surfaces: page `#f2f3f5`, panels white, ink `#14161b`.
- Radius 8 / 12 / 18px. Controls at least 40px high, main actions 44-60px.

## Shared pieces
- `.ui-btn` (`.primary`, `.ok`), `.ui-input`, visible focus ring, reduced-motion support.

## Sign-in pages (`auth.css`)
- Wine panel with the lettering on the left, plain form on the right, torn-receipt edge between.

## Side menu (`sidebar-theme.css`)
- One drawn icon set (24px grid, 1.8 stroke) swapped in over the Font Awesome classes. A new menu item needs its class mapped.
- Current page is a white pill with wine text.

## Every other page (`pages.css`, via `brand.css`)
- 64px top bar, 140px lettering. No accent bars down card sides. Menu tiles put the icon beside the words.
- Counter pages use body classes `pg-shift`, `pg-pay`, `pg-receipt`; payment methods take the till colours.
- Motion only on the sign-in pages, off for reduced motion.

## Portals (`portals.css`)
- Body classes `pg-ceo`, `pg-co`. Never show made-up figures: a number on screen comes from data.

## Till rules
- Button colours: cash green, MoMo yellow, card blue, credit purple, park slate, returns amber.
- Receipt name, address, phone and message come from Settings, never typed into pages.
- The cart is the screen. No product grid or category chips (the cashier asked for cart room).
- Search results and cart lines show stock left.
- Header is wine with `logo-mark.png` (the lettering from `logo.png` on transparency).
- Every payment opens a confirm sheet. Cash shows change. Enter completes, Escape cancels.
- MoMo is collected in person: the cashier confirms it arrived.
- Escape all product and customer text before putting it in HTML.

## Decisions
- 2026-12-16: new look built on the till first, to be approved before the other pages move to it.
- New asset files must be listed in `static-files.js` (and `sw.js` for offline).
