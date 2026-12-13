const { contextBridge, ipcRenderer } = require('electron');

contextBridge.exposeInMainWorld('electronAPI', {
  selectDir: () => ipcRenderer.invoke('select-dir'),
  openDir: (dirPath) => ipcRenderer.invoke('open-dir', dirPath),
  startDownload: (payload) => ipcRenderer.invoke('start-download', payload),
  setPaused: (paused) => ipcRenderer.invoke('set-paused', paused),
  abortIncomplete: () => ipcRenderer.invoke('abort-incomplete'),
  onProgress: (cb) => ipcRenderer.on('progress', (_e, msg) => cb(msg)),
});
