const { contextBridge, ipcRenderer } = require('electron');

contextBridge.exposeInMainWorld('electronPOS', {
    isElectron: true,
    printHtml: (htmlString) => ipcRenderer.invoke('pos:print-html', htmlString)
});
