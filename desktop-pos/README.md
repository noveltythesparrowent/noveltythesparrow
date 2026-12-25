# Novelty Desktop POS (Electron)

Lightweight Electron wrapper for `https://novelty.ftprint.app` with **silent receipt printing** (`webContents.print({ silent: true })`) — no browser print dialog.

## Test Locally
```bash
cd desktop-pos
npm install
npm start
```

- Uses your OS **Default Printer** automatically (make sure your 80mm thermal printer is set as the Windows/Mac default printer).
- To target a specific printer by name without changing the OS default:
  ```bash
  POS_PRINTER="Your_Printer_Name" npm start
  ```

## Build Installer (`.exe` for Windows / `.dmg` for Mac)
```bash
npm run dist:win   # outputs installer in desktop-pos/dist/
npm run dist:mac
```
