const { app, BrowserWindow, ipcMain } = require('electron');
const path = require('path');
const fs = require('fs');
const os = require('os');

const POS_URL = process.env.POS_URL || 'https://novelty.ftprint.app/login';
const PRINTER_NAME = process.env.POS_PRINTER || ''; // Leave empty to use OS default printer

let mainWindow = null;

function createMainWindow() {
    mainWindow = new BrowserWindow({
        width: 1366,
        height: 820,
        minWidth: 1024,
        minHeight: 680,
        title: 'Novelty POS',
        icon: path.join(__dirname, 'icon.png'),
        autoHideMenuBar: true,
        webPreferences: {
            preload: path.join(__dirname, 'preload.js'),
            contextIsolation: true,
            nodeIntegration: false,
            sandbox: true
        }
    });

    mainWindow.loadURL(POS_URL);
    mainWindow.on('closed', () => {
        mainWindow = null;
    });
}

// Print an HTML receipt string silently in a hidden BrowserWindow using the OS default (or configured) printer
ipcMain.handle('pos:print-html', async (_event, htmlString) => {
    if (typeof htmlString !== 'string' || !htmlString.trim()) {
        return { ok: false, error: 'Empty receipt HTML' };
    }

    const printWin = new BrowserWindow({
        show: false,
        width: 340,
        height: 900,
        webPreferences: {
            contextIsolation: true,
            nodeIntegration: false,
            sandbox: true
        }
    });

    const tmpFile = path.join(os.tmpdir(), `novelty-receipt-${Date.now()}-${Math.random().toString(36).slice(2)}.html`);
    try {
        fs.writeFileSync(tmpFile, htmlString, 'utf8');
        await printWin.loadFile(tmpFile);
        // Small settle delay for barcodes/images inside the HTML
        await new Promise((r) => setTimeout(r, 200));

        const printOpts = {
            silent: true,
            printBackground: true,
            margins: { marginType: 'none' }
        };
        if (PRINTER_NAME) {
            printOpts.deviceName = PRINTER_NAME;
        }

        const result = await new Promise((resolve) => {
            printWin.webContents.print(printOpts, (success, failureReason) => {
                resolve({ ok: success, error: failureReason || null });
            });
        });
        return result;
    } catch (err) {
        return { ok: false, error: err && err.message ? err.message : String(err) };
    } finally {
        if (!printWin.isDestroyed()) printWin.close();
        try { fs.unlinkSync(tmpFile); } catch (_) {}
    }
});

app.whenReady().then(() => {
    createMainWindow();
    app.on('activate', () => {
        if (BrowserWindow.getAllWindows().length === 0) createMainWindow();
    });
});

app.on('window-all-closed', () => {
    if (process.platform !== 'darwin') app.quit();
});
