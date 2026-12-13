// main.js — 像素级复刻 Win-Box 的 UpdateService.ts
const { app, BrowserWindow, ipcMain, dialog, shell, Menu } = require('electron');
const { Agent, request } = require('undici');
const {
  createWriteStream, existsSync, mkdirSync, renameSync, rmSync, statSync,
  readFileSync, writeFileSync,
} = require('node:fs');
const { pipeline } = require('node:stream/promises');
const { join, dirname } = require('node:path');
const { URL } = require('node:url');

// =========================================================================
// [1] 常量与纯函数
// =========================================================================
const GH_ACCEL_PREFIXES = [
  'https://gh-proxy.org/', 'https://gh.acmsz.top/', 'https://xsadwsd.kdns.fr/',
  'https://ghpxy.hwinzniej.top/', 'https://js.jiangss.shop/', 'https://cfgh.ikgy.top/',
  'https://gh.meali.top/', 'https://gg.z321.cc.cd/', 'https://fastgit.cc/',
  'https://777.z321.cc.cd/', 'https://github.mxw.qzz.io/', 'https://gh.ddlc.top/',
  'https://gh.chjina.com/', 'https://ghf.无名氏.top/', 'https://ghproxy.cxkpro.top/',
  'https://gh.idayer.com/', 'https://githubdog.com/', 'https://git.yylx.win/',
  'https://ghproxy.imciel.com/', 'https://ghm.078465.xyz/', 'https://gitproxy.mrhjx.cn/',
  'https://gh.monlor.com/', 'https://github.geekery.cn/', 'https://github.ednovas.xyz/',
  'https://ghproxy.felicity.land/', 'https://down.mxw.xx.kg/', 'https://gh.qfmc0721.cc.cd/',
  'https://github.xxlab.tech/', 'https://gh.jjj.gv.uy/', 'https://gh.felicity.ac.cn/',
  'https://jiashu.1win.eu.org/', 'https://github.tbap.top/', 'https://gh.my-website.ccwu.cc/',
  'https://cdn.akaere.online/', 'https://gh-proxy.com/', 'https://tvv.tw/',
  'https://gh.07150721.xyz/', 'https://github.dpik.top/', 'https://g.blfrp.cn/',
  'https://gh.dpik.top/', 'https://gh.sixyin.com/', 'https://ghproxy.net/',
  'https://gh.noki.icu/', 'https://ghfast.top/', 'https://gh.catmak.name/',
  'https://github.ikgy.top/', 'https://gh.inkchills.cn/', 'https://git.669966.xyz/',
  'https://ghproxy.monkeyray.net/', 'https://ghfile.geekertao.top/', 'https://cdn.gh-proxy.com/',
  'https://j.1lin.dpdns.org/', 'https://github.starrlzy.cn/', 'https://github-proxy.memory-echoes.cn/',
  'https://gh.927223.xyz/', 'https://gh.bugdey.us.kg/', 'https://j.1win.ggff.net/',
  'https://gitproxy.127731.xyz/', 'https://gh.b52m.cn/', 'https://down.mxw.qzz.io/',
  'https://slink.ltd/', 'https://github.tmby.shop/', 'https://ghpr.cc/',
  'https://gh.tryxd.cn/', 'https://gitproxy.click/', 'https://github.chenc.dev/',
  'https://gh.jasonzeng.dev/', 'https://gp.zkitefly.eu.org/', 'https://ghproxy.1888866.xyz/',
  'https://ghp.arslantu.xyz/', 'https://free.cn.eu.org/', 'https://ghp.keleyaa.com/',
  'https://proxy.yaoyaoling.net/', 'https://g.z321.cc.cd/', 'https://gap.andyjin.website/',
  'https://gh.ruan.dpdns.org/', 'https://github.nswrz.cn/', 'https://gh.zhai.edu.pl/',
  'https://github-cf.947563.xyz/', 'https://github.gohj99.site/', 'https://githubproxy.gohj99.site/',
];

const ACCEL_PROBE_LIMIT = 56;
const ACCEL_PROBE_CONCURRENCY = 10;
const ACCEL_PROBE_BYTES = 96 * 1024;
const ACCEL_PROBE_MS = 2200;

// 探针参数
const PROBE_SMALL = { bytes: ACCEL_PROBE_BYTES, ms: ACCEL_PROBE_MS, headersTimeout: 2500 };

const UA = 'Win-Box-Updater';

// ★ 下载阶段速度门限：10 秒窗口平均 < 1 MiB/s 触发换线
const MIN_DOWNLOAD_BPS = 1024 * 1024;   // 1 MiB/s
const SPEED_WINDOW_MS = 10000;          // 10 秒滚动窗口

// ★ 进度超过 90% 后不再因速度慢切线路（保证临近完成时坚持原线路跑完）
const NEAR_DONE_RATIO = 0.9;

// ★ 连续 N 次速度不达标后，使用上次记录的快速线路兜底
const SLOW_SWITCH_FALLBACK_THRESHOLD = 3;

// 记住的最快线路（持久化到用户数据目录）
const PREF_FILE_NAME = 'preferred-line.json';

// =========================================================================
// [2] 网络代理调度器
// =========================================================================
const agent = new Agent({ connect: { timeout: 20000 } });
function dispatchChain(url, agentInstance) {
  return [agentInstance];
}

// =========================================================================
// [3] 辅助函数
// =========================================================================
function buildAccelUrls(url, prefixes = GH_ACCEL_PREFIXES) {
  const raw = (url || '').trim();
  if (!raw) return [];
  const out = [];
  const seen = new Set();
  for (const p of prefixes) {
    const pre = p.endsWith('/') ? p : p + '/';
    const u = pre + raw;
    if (!seen.has(u)) { seen.add(u); out.push(u); }
  }
  if (!seen.has(raw)) { out.push(raw); }
  return out;
}

function hostOf(url) {
  return url.replace(/^https?:\/\//, '').split('/')[0];
}

// ---- 记住线路的持久化 ----
function prefFilePath() {
  return join(app.getPath('userData'), PREF_FILE_NAME);
}

function loadPreferredPrefix() {
  try {
    const p = prefFilePath();
    if (!existsSync(p)) return null;
    const j = JSON.parse(readFileSync(p, 'utf8'));
    return typeof j.prefix === 'string' && j.prefix ? j.prefix : null;
  } catch {
    return null;
  }
}

function savePreferredPrefix(prefix, host) {
  try {
    mkdirSync(app.getPath('userData'), { recursive: true });
    writeFileSync(prefFilePath(), JSON.stringify({
      prefix,
      host: host || hostOf(prefix),
      savedAt: new Date().toISOString(),
    }, null, 2), 'utf8');
    return true;
  } catch {
    return false;
  }
}

function prefixOfUrl(url) {
  for (const p of GH_ACCEL_PREFIXES) {
    const pre = p.endsWith('/') ? p : p + '/';
    if (url.startsWith(pre)) return pre;
  }
  return null;
}

// =========================================================================
// [4] 测速：只挑「响应时间最短」的线路（不看速度门槛）
// =========================================================================
async function probeSpeed(url, opts) {
  const ac = new AbortController();
  const t0 = Date.now();
  let first = 0;
  let bytes = 0;
  let ok = false;
  try {
    const res = await request(url, {
      method: 'GET',
      headers: { 'User-Agent': UA, Range: `bytes=0-${opts.bytes - 1}` },
      headersTimeout: opts.headersTimeout,
      bodyTimeout: opts.ms + 500,
      signal: ac.signal,
      dispatcher: dispatchChain(url, agent)[0],
    });
    if (res.statusCode !== 200 && res.statusCode !== 206) {
      await res.body.dump();
      return { url, bytes: 0, ms: Date.now() - t0, ok: false, ttfb: 0 };
    }
    ok = true;
    await new Promise((resolve) => {
      const timer = setTimeout(() => { ac.abort(); resolve(); }, opts.ms);
      res.body.on('data', (c) => {
        if (!first) first = Date.now();
        bytes += c.length;
        if (bytes >= opts.bytes) {
          clearTimeout(timer);
          ac.abort();
          resolve();
        }
      });
      res.body.on('end', () => { clearTimeout(timer); resolve(); });
      res.body.on('error', () => { clearTimeout(timer); resolve(); });
    });
  } catch {
    return { url, bytes, ms: Date.now() - t0, ok: ok && bytes > 0, ttfb: first ? first - t0 : 0 };
  }
  return { url, bytes, ms: Date.now() - t0, ok, ttfb: first ? first - t0 : 0 };
}

async function collectSamples(urls, opts, concurrency) {
  const got = urls.map(() => null);
  let cursor = 0;
  const worker = async () => {
    while (cursor < urls.length) {
      const i = cursor++;
      try {
        got[i] = await probeSpeed(urls[i], opts);
      } catch {
        got[i] = { url: urls[i], bytes: 0, ms: 0, ok: false, ttfb: 0 };
      }
    }
  };
  await Promise.race([
    Promise.all(Array.from({ length: Math.max(1, Math.min(concurrency, urls.length)) }, worker)),
    new Promise((r) => setTimeout(r, opts.ms + 800)),
  ]);
  return urls.map((u, i) => got[i] ?? { url: u, bytes: 0, ms: 0, ok: false, ttfb: 0 });
}

/**
 * 测速并排序：**只按响应时间（TTFB）从低到高**排列，无速度门槛、无重测次数限制。
 * - 只要有一条线路能收到字节，就用它（响应最快的排最前）
 * - 若全部不可用，按原顺序返回（让下载主流程去尝试）
 */
async function speedTest(urls, emit) {
  if (!urls || urls.length === 0) return [];
  if (urls.length === 1) return urls;

  const pool = urls.slice(0, ACCEL_PROBE_LIMIT);
  const rest = urls.slice(ACCEL_PROBE_LIMIT);
  emit({ type: 'phase', text: `正在为 ${pool.length} 条下载线路测速（按响应时间排序）…` });

  const samples = await collectSamples(pool, PROBE_SMALL, ACCEL_PROBE_CONCURRENCY);

  // 按 TTFB 升序：响应最快的排最前
  const alive = samples
    .filter((s) => s.ok && s.bytes > 0)
    .sort((a, b) => (a.ttfb || 999999) - (b.ttfb || 999999));

  for (const s of alive.slice(0, 8)) {
    emit({ type: 'log', text: `响应排序：${hostOf(s.url)} ${s.ttfb}ms` });
  }

  if (alive.length === 0) {
    emit({ type: 'log', text: `测速：${pool.length} 条候选全部不可用（改按原顺序尝试下载）` });
    return [...pool, ...rest];
  }

  // 排序：存活（按 TTFB 升序） → 探测无响应 → 未进 pool
  const ranked = [
    ...alive.map((s) => s.url),
    ...samples.filter((s) => s.ok && s.bytes > 0 && !alive.includes(s)).map((s) => s.url),
    ...samples.filter((s) => !s.ok || s.bytes <= 0).map((s) => s.url),
    ...rest,
  ];

  emit({
    type: 'log',
    text: `→ 响应最快：${hostOf(alive[0].url)}（${alive[0].ttfb}ms）`,
  });
  return [...new Set(ranked)];
}

// =========================================================================
// [5] 下载
// =========================================================================
async function downloadOne(url, partPath, expectSize, emit, depth, opts = {}) {
  const { minSpeedBps = 0, speedWindowMs = SPEED_WINDOW_MS } = opts;

  const ac = new AbortController();
  let abortedBySpeed = false;
  let speedCheck = null;

  const res = await request(url, {
    method: 'GET',
    headers: { 'User-Agent': UA },
    headersTimeout: 20000,
    bodyTimeout: 0,
    signal: ac.signal,
    dispatcher: dispatchChain(url, agent)[0],
  });

  const loc = res.headers['location'];
  if (res.statusCode >= 300 && res.statusCode < 400 && loc) {
    await res.body.dump();
    if (depth >= 8) throw new Error('重定向次数过多');
    const next = new URL(String(loc), url).toString();
    return downloadOne(next, partPath, expectSize, emit, depth + 1, opts);
  }
  if (res.statusCode !== 200) {
    await res.body.dump();
    throw new Error(`HTTP ${res.statusCode}`);
  }

  const total = Number(res.headers['content-length']) || expectSize || 0;
  let received = 0;
  let lastT = Date.now();
  let lastB = 0;
  let speed = 0;

  res.body.on('data', (chunk) => {
    received += chunk.length;
    const now = Date.now();
    if (now - lastT >= 300) {
      speed = Math.round(((received - lastB) * 1000) / (now - lastT));
      lastT = now;
      lastB = received;
      const percent = total ? Math.min(99, Math.floor((received * 100) / total)) : 0;
      emit({ type: 'progress', received, total, percent, speed });
    }
  });

  // 滚动窗口速度监控：10s 内均速 < 1 MB/s 触发换线
  // ★ 但进度 > 90% 后不再判定，让原线路跑完
  if (minSpeedBps > 0) {
    const t0 = Date.now();
    const samples = [{ t: t0, bytes: 0 }];
    speedCheck = setInterval(() => {
      if (abortedBySpeed) return;

      // 接近完成（>90%）：忽略速度门限
      if (total > 0 && received / total > NEAR_DONE_RATIO) return;

      const now = Date.now();
      samples.push({ t: now, bytes: received });
      while (samples.length > 2 && now - samples[0].t > speedWindowMs) {
        samples.shift();
      }
      const oldest = samples[0];
      const elapsed = now - oldest.t;
      if (samples.length >= 2 && elapsed >= speedWindowMs * 0.9) {
        const bps = ((received - oldest.bytes) * 1000) / elapsed;
        if (bps < minSpeedBps) {
          abortedBySpeed = true;
          if (speedCheck) { clearInterval(speedCheck); speedCheck = null; }
          ac.abort();
        }
      }
    }, 500);
  }

  const ws = createWriteStream(partPath);
  try {
    await pipeline(res.body, ws);
  } catch (e) {
    if (abortedBySpeed) {
      const err = new Error(
        `平均速度持续低于 ${(minSpeedBps / 1024 / 1024).toFixed(1)} MB/s（${speedWindowMs / 1000}s 窗口），触发换线路`
      );
      err.code = 'SPEED_TOO_LOW';
      err.abortedBySpeed = true;
      throw err;
    }
    throw e;
  } finally {
    if (speedCheck) { clearInterval(speedCheck); speedCheck = null; }
  }

  if (total && received !== total) {
    emit({ type: 'log', text: `更新下载：字节数不符（收到 ${received} / 预期 ${total}）` });
  }
  emit({ type: 'progress', received, total: total || received, percent: 100, speed });
}

async function downloadPackage(accelUrls, dest, expectSize, emit) {
  mkdirSync(dirname(dest), { recursive: true });

  if (existsSync(dest) && expectSize > 0 && statSync(dest).size === expectSize) {
    emit({ type: 'log', text: `已存在同大小文件，跳过下载` });
    return { ok: true, path: dest };
  }

  const part = dest + '.part';
  rmSync(part, { force: true });

  let lastErr = '下载失败';

  // ★ 读取上次记住的最快线路
  const savedPrefix = loadPreferredPrefix();
  const savedUrl = savedPrefix
    ? accelUrls.find((u) => u.startsWith(savedPrefix))
    : null;

  if (savedUrl) {
    emit({ type: 'log', text: `已记住线路：${hostOf(savedUrl)}（${savedPrefix}），直接使用` });
  }

  // ★ 有记住的线路：直接用它开始下载（跳过初始测速）
  //   没有：测速按响应时间从低到高排序
  let urls;
  if (savedUrl) {
    urls = [savedUrl, ...accelUrls.filter((u) => u !== savedUrl)];
  } else {
    try {
      urls = await speedTest(accelUrls, emit);
    } catch (e) {
      emit({ type: 'log', text: `测速失败（按原顺序）：${e.message}` });
      urls = accelUrls.slice();
    }
  }

  let remaining = urls.slice();
  let round = 0;
  let slowSwitchCount = 0;       // 累计速度不达标导致的换线次数
  let savedUrlRetryCount = 0;    // 记住的线路被兜底重试的次数
  const MAX_SAVED_RETRY = 2;

  while (true) {
    if (remaining.length === 0) {
      round++;
      emit({ type: 'log', text: `全部线路已尝试，重新测速开始第 ${round} 轮（无限制重试）…` });
      try {
        remaining = await speedTest(urls, emit);
      } catch (e) {
        emit({ type: 'log', text: `重新测速失败（按原顺序）：${e.message}` });
        remaining = urls.slice();
      }
      if (remaining.length === 0) {
        lastErr = lastErr === '下载失败' ? '没有可用的下载线路' : lastErr;
        break;
      }
      await new Promise((r) => setTimeout(r, Math.min(round, 5) * 1000));
    }

    const url = remaining.shift();
    const host = hostOf(url);
    emit({ type: 'log', text: `更新下载：尝试 ${host}` });
    emit({ type: 'phase', text: `下载中 · ${host}` });

    try {
      await downloadOne(url, part, expectSize, emit, 0, {
        minSpeedBps: MIN_DOWNLOAD_BPS,
        speedWindowMs: SPEED_WINDOW_MS,
      });
      rmSync(dest, { force: true });
      renameSync(part, dest);

      const usedPrefix = prefixOfUrl(url);
      if (usedPrefix && usedPrefix !== savedPrefix) {
        if (savePreferredPrefix(usedPrefix, host)) {
          emit({ type: 'log', text: `已记住线路：${host}（${usedPrefix}）` });
        }
      }

      emit({ type: 'log', text: `更新下载：完成 ${dest}（源 ${host}）` });
      emit({ type: 'done', ok: true, message: `下载完成：${dest}` });
      return { ok: true, path: dest };
    } catch (e) {
      lastErr = e.message || String(e);
      rmSync(part, { force: true });

      if (e.abortedBySpeed) {
        slowSwitchCount++;
        emit({
          type: 'log',
          text: `⚡ ${host} 10s 内平均速度 < ${(MIN_DOWNLOAD_BPS / 1024 / 1024).toFixed(1)} MB/s，准备换线路（累计 ${slowSwitchCount} 次）`,
        });

        // ★ 累计 3 次速度不达标 → 使用记住的线路兜底
        if (
          slowSwitchCount >= SLOW_SWITCH_FALLBACK_THRESHOLD &&
          savedUrl &&
          url !== savedUrl &&
          !remaining.includes(savedUrl) &&
          savedUrlRetryCount < MAX_SAVED_RETRY
        ) {
          emit({
            type: 'log',
            text: `⚠ 已累计 ${slowSwitchCount} 次速度不达标，回到记住的快速线路兜底：${hostOf(savedUrl)}`,
          });
          remaining.unshift(savedUrl);
          savedUrlRetryCount++;
        } else {
          // 正常换线：按响应时间重新测速
          emit({ type: 'log', text: `重新测速中…` });
          try {
            const ranked = await speedTest([...remaining, url], emit);
            remaining = ranked.filter((u) => u !== url).concat([url]);
          } catch (e2) {
            emit({ type: 'log', text: `重新测速失败（保留原顺序）：${e2.message}` });
            remaining.push(url);
          }
        }
      } else {
        emit({ type: 'log', text: `更新下载失败（${host}）：${lastErr}` });
      }
    }
  }

  emit({ type: 'done', ok: false, message: lastErr });
  return { ok: false, error: lastErr };
}

// =========================================================================
// [6] Electron 接口
// =========================================================================
let mainWindow = null;

function createWindow() {
  Menu.setApplicationMenu(null);

  mainWindow = new BrowserWindow({
    width: 820,
    height: 720,
    minWidth: 700,
    minHeight: 620,
    backgroundColor: '#0f1115',
    title: '下载加速器',
    autoHideMenuBar: true,
    webPreferences: {
      preload: join(__dirname, 'preload.js'),
      contextIsolation: true,
      nodeIntegration: false,
    },
  });
  mainWindow.loadFile(join(__dirname, 'index.html'));
}

ipcMain.handle('select-dir', async () => {
  const r = await dialog.showOpenDialog(mainWindow, {
    properties: ['openDirectory', 'createDirectory'],
  });
  return r.canceled ? null : r.filePaths[0];
});

ipcMain.handle('open-dir', async (_e, dirPath) => {
  if (!dirPath) return '路径为空';
  try {
    const err = await shell.openPath(dirPath);
    return err || null;
  } catch (e) {
    return e.message || String(e);
  }
});

ipcMain.handle('start-download', async (_e, { url, dest, filename }) => {
  const emit = (msg) => {
    if (mainWindow && !mainWindow.isDestroyed()) {
      mainWindow.webContents.send('progress', msg);
    }
  };

  let rawUrl = url.trim();
  for (const scheme of ['https://github.com/', 'http://github.com/']) {
    const i = rawUrl.indexOf(scheme);
    if (i > 0) {
      emit({ type: 'log', text: `检测到加速前缀，抽回原始地址` });
      rawUrl = rawUrl.slice(i);
      break;
    }
  }

  const isGithub = /^https?:\/\/(www\.)?github\.com\//i.test(rawUrl)
    || /githubusercontent\.com/i.test(rawUrl);

  const candidates = isGithub ? buildAccelUrls(rawUrl) : [rawUrl];
  emit({ type: 'log', text: `原始地址：${rawUrl}` });
  emit({ type: 'log', text: `候选线路：${candidates.length} 条（含直连兜底）` });
  emit({ type: 'log', text: '' });

  const fullPath = join(dest, filename);
  emit({ type: 'log', text: `保存到：${fullPath}` });
  emit({ type: 'log', text: '' });

  try {
    if (isGithub) {
      return await downloadPackage(candidates, fullPath, 0, emit);
    }
    // 非 GitHub 普通链接：单线路，无速度门限、无续传
    const part = fullPath + '.part';
    rmSync(part, { force: true });
    await downloadOne(rawUrl, part, 0, emit, 0);
    rmSync(fullPath, { force: true });
    renameSync(part, fullPath);
    emit({ type: 'done', ok: true, message: `下载完成：${fullPath}` });
    return { ok: true, path: fullPath };
  } catch (e) {
    emit({ type: 'done', ok: false, message: e.message || String(e) });
    return { ok: false, error: e.message };
  }
});

app.whenReady().then(createWindow);

app.on('window-all-closed', () => {
  if (process.platform !== 'darwin') app.quit();
});

app.on('activate', () => {
  if (BrowserWindow.getAllWindows().length === 0) createWindow();
});
