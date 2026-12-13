// main.js — 确保能够下载（真实大小探测 + 严格校验 + 双线程）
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
// [1] 常量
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
const PROBE_SMALL = { bytes: ACCEL_PROBE_BYTES, ms: ACCEL_PROBE_MS, headersTimeout: 2500 };

const UA = 'Win-Box-Updater';
const MIN_DOWNLOAD_BPS = 1024 * 1024;      // 下载 10s 窗口均速 < 1 MiB/s → 换线
const SPEED_WINDOW_MS = 10000;

// 进度超过 50% 后不再因速度慢切线路
const NEAR_DONE_RATIO = 0.5;

const SLOW_SWITCH_FALLBACK_THRESHOLD = 3;  // 累计 3 次速度不达标 → 用记住的线路兜底

// 快速线路记录的文本文件（放在程序根目录，用户可读、可编辑）
const FAST_LINES_FILE = 'fast-lines.txt';
const FAST_LINES_MAX = 30;

// 早期拦截：content-length 低于真实大小的这个比例 → 判定为错误页
const SIZE_MISMATCH_EARLY_RATIO = 0.9;

// 双线程模式下，单个线程的总尝试次数上限（防止两边都失败时无限循环）
const MAX_ATTEMPTS_PER_THREAD = 60;

// =========================================================================
// [2] 调度器 & 工具
// =========================================================================
const agent = new Agent({ connect: { timeout: 20000 } });
function dispatchChain(url, a) { return [a]; }

function formatBytes(n) {
  if (!n) return '0 B';
  const u = ['B', 'KB', 'MB', 'GB'];
  let i = 0, v = n;
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
  return `${v.toFixed(i === 0 ? 0 : 1)} ${u[i]}`;
}

function buildAccelUrls(url, prefixes = GH_ACCEL_PREFIXES) {
  const raw = (url || '').trim();
  if (!raw) return [];
  const out = [], seen = new Set();
  for (const p of prefixes) {
    const pre = p.endsWith('/') ? p : p + '/';
    const u = pre + raw;
    if (!seen.has(u)) { seen.add(u); out.push(u); }
  }
  if (!seen.has(raw)) out.push(raw);
  return out;
}
function hostOf(url) { return url.replace(/^https?:\/\//, '').split('/')[0]; }
function prefixOfUrl(url) {
  for (const p of GH_ACCEL_PREFIXES) {
    const pre = p.endsWith('/') ? p : p + '/';
    if (url.startsWith(pre)) return pre;
  }
  return null;
}

// 文件名最后一个点前加 s：app.exe → apps.exe；app → apps；app.tar.gz → app.tars.gz
function withSSuffix(filename) {
  const i = filename.lastIndexOf('.');
  if (i <= 0) return filename + 's';
  return filename.slice(0, i) + 's' + filename.slice(i);
}

// =========================================================================
// [3] 快速线路记录（程序根目录下的 fast-lines.txt）
//
// 文件格式（示例）：
//   # Win-Box 快速线路记录
//   # 每行一个加速前缀 URL，越靠前越优先。第一行会被直接用于下载。
//   # 可直接手动编辑：删除某行即可停用该线路。
//   # 最后更新: 2024-01-01T00:00:00.000Z
//
//   https://gh-proxy.org/
//   https://gh.acmsz.top/
// =========================================================================

// 程序根目录：打包后 = exe 所在目录；开发时 = 项目根目录（含 package.json）
function appRootDir() {
  try {
    return app.isPackaged ? dirname(app.getPath('exe')) : app.getAppPath();
  } catch {
    return __dirname;
  }
}

function fastLinesPath() {
  return join(appRootDir(), FAST_LINES_FILE);
}

function loadPreferredLines() {
  try {
    const p = fastLinesPath();
    if (!existsSync(p)) return [];
    const text = readFileSync(p, 'utf8');
    return text
      .split(/\r?\n/)
      .map((l) => l.trim())
      .filter((l) => l && !l.startsWith('#'));
  } catch {
    return [];
  }
}

function savePreferredLine(prefix, host) {
  try {
    const p = fastLinesPath();
    let lines = loadPreferredLines();
    lines = lines.filter((l) => l !== prefix);
    lines.unshift(prefix);
    if (lines.length > FAST_LINES_MAX) lines = lines.slice(0, FAST_LINES_MAX);

    mkdirSync(appRootDir(), { recursive: true });
    const content = [
      '# Win-Box 快速线路记录',
      '# 每行一个加速前缀 URL，越靠前越优先。第一行会被直接用于下载。',
      '# 可直接手动编辑：删除某行即可停用该线路。',
      `# 最后更新: ${new Date().toISOString()}`,
      `# host: ${host || hostOf(prefix)}`,
      '',
      ...lines,
      '',
    ].join('\n');
    writeFileSync(p, content, 'utf8');
    return true;
  } catch {
    return false;
  }
}

// =========================================================================
// [4] 探测真实文件大小（跟随重定向，优先 Range 0-0）
// =========================================================================
async function probeRemoteSize(startUrl) {
  let url = startUrl;
  for (let depth = 0; depth < 8; depth++) {
    const ac = new AbortController();
    const timer = setTimeout(() => ac.abort(), 15000);
    let res;
    try {
      res = await request(url, {
        method: 'GET',
        headers: { 'User-Agent': UA, Range: 'bytes=0-0' },
        headersTimeout: 10000,
        bodyTimeout: 12000,
        signal: ac.signal,
        dispatcher: dispatchChain(url, agent)[0],
      });
    } catch (e) {
      clearTimeout(timer);
      return { size: 0, status: 0, finalUrl: url, error: String(e.message || e) };
    }
    clearTimeout(timer);

    try {
      if (res.body) {
        res.body.on('error', () => {});
        if (typeof res.body.destroy === 'function') res.body.destroy();
      }
    } catch {}

    if (res.statusCode >= 300 && res.statusCode < 400) {
      const loc = res.headers['location'];
      if (loc) {
        try { url = new URL(String(loc), url).toString(); }
        catch { return { size: 0, status: res.statusCode, finalUrl: url }; }
        continue;
      }
    }

    const cr = res.headers['content-range'];
    if (cr) {
      const m = /bytes\s+(?:\d+-\d+|\*)\/(\d+)/i.exec(String(cr));
      if (m) return { size: Number(m[1]), status: res.statusCode, finalUrl: url };
    }
    if (res.statusCode === 200) {
      const cl = Number(res.headers['content-length']);
      return { size: cl > 0 ? cl : 0, status: 200, finalUrl: url };
    }
    return { size: 0, status: res.statusCode, finalUrl: url };
  }
  return { size: 0, status: 0, finalUrl: url };
}

// =========================================================================
// [5] 测速（按响应时间 TTFB 升序，无门槛）
// =========================================================================
async function probeSpeed(url, opts) {
  const ac = new AbortController();
  const t0 = Date.now();
  let first = 0, bytes = 0, ok = false;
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
        if (bytes >= opts.bytes) { clearTimeout(timer); ac.abort(); resolve(); }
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
      try { got[i] = await probeSpeed(urls[i], opts); }
      catch { got[i] = { url: urls[i], bytes: 0, ms: 0, ok: false, ttfb: 0 }; }
    }
  };
  await Promise.race([
    Promise.all(Array.from({ length: Math.max(1, Math.min(concurrency, urls.length)) }, worker)),
    new Promise((r) => setTimeout(r, opts.ms + 800)),
  ]);
  return urls.map((u, i) => got[i] ?? { url: u, bytes: 0, ms: 0, ok: false, ttfb: 0 });
}

async function speedTest(urls, emit) {
  if (!urls || urls.length === 0) return [];
  if (urls.length === 1) return urls;

  const pool = urls.slice(0, ACCEL_PROBE_LIMIT);
  const rest = urls.slice(ACCEL_PROBE_LIMIT);
  emit({ type: 'phase', text: `正在为 ${pool.length} 条下载线路测速（按响应时间排序）…` });

  const samples = await collectSamples(pool, PROBE_SMALL, ACCEL_PROBE_CONCURRENCY);
  const alive = samples
    .filter((s) => s.ok && s.bytes > 0)
    .sort((a, b) => (a.ttfb || 999999) - (b.ttfb || 999999));

  for (const s of alive.slice(0, 8)) {
    emit({ type: 'log', text: `响应排序：${hostOf(s.url)} ${s.ttfb}ms` });
  }

  if (alive.length === 0) {
    emit({ type: 'log', text: `测速：全部无响应（按原顺序尝试）` });
    return [...pool, ...rest];
  }

  const ranked = [
    ...alive.map((s) => s.url),
    ...samples.filter((s) => !alive.includes(s)).map((s) => s.url),
    ...rest,
  ];
  emit({ type: 'log', text: `→ 响应最快：${hostOf(alive[0].url)}（${alive[0].ttfb}ms）` });
  return [...new Set(ranked)];
}

// =========================================================================
// [6] 下载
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

  const total = Number(res.headers['content-length']) || 0;
  const contentType = String(res.headers['content-type'] || '');

  // 早期拦截 1：content-length 明显小于真实大小 → 错误页
  if (expectSize > 0 && total > 0 && total < expectSize * SIZE_MISMATCH_EARLY_RATIO) {
    try { res.body.destroy(); } catch {}
    throw Object.assign(
      new Error(`响应 ${formatBytes(total)} 远小于真实大小 ${formatBytes(expectSize)}（疑似错误页）`),
      { sizeMismatch: true },
    );
  }

  // 早期拦截 2：expectSize 未知 + HTML/JSON 小响应 → 错误页
  if (
    expectSize === 0 && total > 0 && total < 65536 &&
    /text\/html|application\/json/i.test(contentType)
  ) {
    try { res.body.destroy(); } catch {}
    throw Object.assign(
      new Error(`响应为 ${contentType}（${formatBytes(total)}），疑似错误页`),
      { sizeMismatch: true },
    );
  }

  let received = 0, lastT = Date.now(), lastB = 0, speed = 0;
  const displayTotal = total || expectSize || 0;

  res.body.on('data', (chunk) => {
    received += chunk.length;
    const now = Date.now();
    if (now - lastT >= 300) {
      speed = Math.round(((received - lastB) * 1000) / (now - lastT));
      lastT = now; lastB = received;
      const percent = displayTotal ? Math.min(99, Math.floor((received * 100) / displayTotal)) : 0;
      emit({ type: 'progress', received, total: displayTotal, percent, speed });
    }
  });

  // 滚动窗口速度监控（>50% 忽略）
  if (minSpeedBps > 0) {
    const samples = [{ t: Date.now(), bytes: 0 }];
    speedCheck = setInterval(() => {
      if (abortedBySpeed) return;

      // 进度 > 50%：不再因速度慢切线路
      if (total > 0 && received / total > NEAR_DONE_RATIO) return;

      const now = Date.now();
      samples.push({ t: now, bytes: received });
      while (samples.length > 2 && now - samples[0].t > speedWindowMs) samples.shift();
      const oldest = samples[0], elapsed = now - oldest.t;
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
      const err = new Error(`平均速度持续低于 ${(minSpeedBps / 1024 / 1024).toFixed(1)} MB/s（${speedWindowMs / 1000}s 窗口），触发换线路`);
      err.abortedBySpeed = true;
      throw err;
    }
    throw e;
  } finally {
    if (speedCheck) { clearInterval(speedCheck); speedCheck = null; }
  }

  // 最终校验
  if (expectSize > 0 && received !== expectSize) {
    throw Object.assign(
      new Error(`下载大小不符：收到 ${formatBytes(received)}，期望 ${formatBytes(expectSize)}`),
      { sizeMismatch: true },
    );
  }
  if (expectSize === 0 && total > 0 && received !== total) {
    throw Object.assign(
      new Error(`下载不完整：${received}/${total}`),
      { sizeMismatch: true },
    );
  }

  emit({ type: 'progress', received, total: displayTotal || received, percent: 100, speed });
}

// -------------------------------------------------------------------------
// 线程 A：原逻辑（测速 + 快速线路优先 + 1MB/s 速度门限 + 无限换线兜底）
// opts.shouldStop(): 另一线程已完成时返回 true，本线程在下一轮检查时停止
// -------------------------------------------------------------------------
async function downloadPackage(accelUrls, dest, expectSize, emit, opts = {}) {
  const { shouldStop } = opts;
  mkdirSync(dirname(dest), { recursive: true });

  if (existsSync(dest) && expectSize > 0 && statSync(dest).size === expectSize) {
    emit({ type: 'log', text: `已存在同大小文件，跳过下载` });
    return { ok: true, path: dest };
  }

  const part = dest + '.part';
  rmSync(part, { force: true });

  let lastErr = '下载失败';

  // 读取快速线路记录（程序根目录 fast-lines.txt），映射到候选 URL
  const savedLines = loadPreferredLines();
  const savedUrls = [];
  for (const prefix of savedLines) {
    const u = accelUrls.find((x) => x.startsWith(prefix));
    if (u && !savedUrls.includes(u)) savedUrls.push(u);
  }
  if (savedUrls.length > 0) {
    emit({
      type: 'log',
      text: `已记住 ${savedUrls.length} 条快速线路（${fastLinesPath()}），优先使用：${savedUrls.map(hostOf).join('、')}`,
    });
  }

  const savedUrl = savedUrls.length > 0 ? savedUrls[0] : null;

  // 有快速线路 → 直接使用，跳过测速；否则按响应时间排序
  let urls;
  if (savedUrls.length > 0) {
    urls = [...savedUrls, ...accelUrls.filter((u) => !savedUrls.includes(u))];
    emit({ type: 'log', text: `直接使用快速线路开始下载（跳过测速）` });
  } else {
    try { urls = await speedTest(accelUrls, emit); }
    catch (e) {
      emit({ type: 'log', text: `测速失败（按原顺序）：${e.message}` });
      urls = accelUrls.slice();
    }
  }

  let remaining = urls.slice();
  let round = 0;
  let slowSwitchCount = 0;
  let savedUrlRetryCount = 0;
  const MAX_SAVED_RETRY = 2;
  let totalAttempts = 0;
  let hinted = false;

  while (true) {
    if (shouldStop && shouldStop()) {
      lastErr = '另一线程已完成，本线程停止';
      break;
    }
    if (totalAttempts >= MAX_ATTEMPTS_PER_THREAD) {
      lastErr = `尝试次数已达上限（${MAX_ATTEMPTS_PER_THREAD}）`;
      break;
    }

    if (remaining.length === 0) {
      round++;
      emit({ type: 'log', text: `全部线路已尝试，重新测速开始第 ${round} 轮（无限制重试）…` });
      try { remaining = await speedTest(urls, emit); }
      catch (e) {
        emit({ type: 'log', text: `重新测速失败（按原顺序）：${e.message}` });
        remaining = urls.slice();
      }
      if (remaining.length === 0) {
        lastErr = lastErr === '下载失败' ? '没有可用的下载线路' : lastErr;
        break;
      }
      await new Promise((r) => setTimeout(r, Math.min(round, 5) * 1000));
      continue;
    }

    const url = remaining.shift();
    const host = hostOf(url);
    totalAttempts++;
    emit({ type: 'log', text: `更新下载：尝试 ${host}` });
    emit({ type: 'phase', text: `下载中 · ${host}` });

    try {
      await downloadOne(url, part, expectSize, emit, 0, {
        minSpeedBps: MIN_DOWNLOAD_BPS,
        speedWindowMs: SPEED_WINDOW_MS,
      });

      const actualSize = statSync(part).size;
      if (expectSize > 0 && actualSize !== expectSize) {
        throw Object.assign(
          new Error(`落盘大小不符：${formatBytes(actualSize)} ≠ ${formatBytes(expectSize)}`),
          { sizeMismatch: true },
        );
      }

      rmSync(dest, { force: true });
      renameSync(part, dest);

      const usedPrefix = prefixOfUrl(url);
      if (usedPrefix) {
        const saved = savePreferredLine(usedPrefix, host);
        if (saved) {
          emit({ type: 'log', text: `已记住快速线路：${host}（${fastLinesPath()}）` });
        }
      }

      emit({ type: 'log', text: `更新下载：完成 ${dest}（源 ${host}，${formatBytes(actualSize)}）` });
      return { ok: true, path: dest };
    } catch (e) {
      lastErr = e.message || String(e);
      rmSync(part, { force: true });

      if (e.abortedBySpeed) {
        slowSwitchCount++;
        emit({ type: 'log', text: `⚡ ${host} 10s 均速 < 1 MB/s，准备换线（累计 ${slowSwitchCount} 次）` });

        if (
          slowSwitchCount >= SLOW_SWITCH_FALLBACK_THRESHOLD &&
          savedUrl && url !== savedUrl &&
          !remaining.includes(savedUrl) &&
          savedUrlRetryCount < MAX_SAVED_RETRY
        ) {
          emit({ type: 'log', text: `⚠ 累计 ${slowSwitchCount} 次不达标，回到记住线路：${hostOf(savedUrl)}` });
          remaining.unshift(savedUrl);
          savedUrlRetryCount++;
        } else {
          emit({ type: 'log', text: `重新测速中…` });
          try {
            const ranked = await speedTest([...remaining, url], emit);
            remaining = ranked.filter((u) => u !== url).concat([url]);
          } catch (e2) {
            emit({ type: 'log', text: `重新测速失败（保留原顺序）：${e2.message}` });
            remaining.push(url);
          }
        }
      } else if (e.sizeMismatch) {
        emit({ type: 'log', text: `✗ ${host} 大小异常：${lastErr}` });
        if (!hinted && totalAttempts >= 8) {
          hinted = true;
          emit({ type: 'log', text: `⚠ 已尝试 ${totalAttempts} 次仍未成功，请确认下载地址是有效的文件直链（GitHub 必须是 /releases/download/... 形式，而不是 release 页面）` });
        }
      } else {
        emit({ type: 'log', text: `更新下载失败（${host}）：${lastErr}` });
        if (!hinted && totalAttempts >= 12) {
          hinted = true;
          emit({ type: 'log', text: `⚠ 已尝试 ${totalAttempts} 次，请检查网络或下载地址` });
        }
      }
    }
  }

  return { ok: false, error: lastErr };
}

// -------------------------------------------------------------------------
// 线程 B：直接使用文本中的快速线路，不测速、不限速，直接下载
// opts.shouldStop(): 另一线程已完成时返回 true
// -------------------------------------------------------------------------
async function downloadPackageFast(accelUrls, dest, expectSize, emit, opts = {}) {
  const { shouldStop } = opts;
  mkdirSync(dirname(dest), { recursive: true });

  if (existsSync(dest) && expectSize > 0 && statSync(dest).size === expectSize) {
    emit({ type: 'log', text: `已存在同大小文件，跳过下载` });
    return { ok: true, path: dest };
  }

  const part = dest + '.part';
  rmSync(part, { force: true });

  // 只使用文本中记录的快速线路；无记录时退回候选原顺序
  const savedLines = loadPreferredLines();
  const savedUrls = [];
  for (const prefix of savedLines) {
    const u = accelUrls.find((x) => x.startsWith(prefix));
    if (u && !savedUrls.includes(u)) savedUrls.push(u);
  }

  let urls;
  if (savedUrls.length > 0) {
    urls = [...savedUrls, ...accelUrls.filter((u) => !savedUrls.includes(u))];
    emit({ type: 'log', text: `快速线路直连（不测速、不限速）：${savedUrls.map(hostOf).join('、')}` });
  } else {
    urls = accelUrls.slice();
    emit({ type: 'log', text: `文本中暂无快速线路，按候选顺序直连（不测速、不限速）` });
  }

  let lastErr = '下载失败';
  let round = 0;
  let remaining = urls.slice();
  let totalAttempts = 0;

  while (true) {
    if (shouldStop && shouldStop()) {
      lastErr = '另一线程已完成，本线程停止';
      break;
    }
    if (totalAttempts >= MAX_ATTEMPTS_PER_THREAD) {
      lastErr = `尝试次数已达上限（${MAX_ATTEMPTS_PER_THREAD}）`;
      break;
    }

    if (remaining.length === 0) {
      round++;
      emit({ type: 'log', text: `快速线路已全部尝试，开始第 ${round} 轮重试…` });
      remaining = urls.slice();
      if (remaining.length === 0) { lastErr = '没有可用的快速线路'; break; }
      await new Promise((r) => setTimeout(r, Math.min(round, 5) * 1000));
      continue;
    }

    const url = remaining.shift();
    const host = hostOf(url);
    totalAttempts++;
    emit({ type: 'log', text: `快速直连下载：尝试 ${host}` });
    emit({ type: 'phase', text: `快速直连下载中 · ${host}` });

    try {
      // 不测速、不限速
      await downloadOne(url, part, expectSize, emit, 0, { minSpeedBps: 0 });

      const actualSize = statSync(part).size;
      if (expectSize > 0 && actualSize !== expectSize) {
        throw Object.assign(
          new Error(`落盘大小不符：${formatBytes(actualSize)} ≠ ${formatBytes(expectSize)}`),
          { sizeMismatch: true },
        );
      }

      rmSync(dest, { force: true });
      renameSync(part, dest);

      const usedPrefix = prefixOfUrl(url);
      if (usedPrefix) {
        savePreferredLine(usedPrefix, host);
      }

      emit({ type: 'log', text: `快速直连完成 ${dest}（源 ${host}，${formatBytes(actualSize)}）` });
      return { ok: true, path: dest };
    } catch (e) {
      lastErr = e.message || String(e);
      rmSync(part, { force: true });
      if (e.sizeMismatch) {
        emit({ type: 'log', text: `✗ ${host} 大小异常：${lastErr}` });
      } else {
        emit({ type: 'log', text: `快速直连失败（${host}）：${lastErr}` });
      }
    }
  }

  return { ok: false, error: lastErr };
}

// =========================================================================
// [7] Electron 接口
// =========================================================================
let mainWindow = null;

function createWindow() {
  Menu.setApplicationMenu(null);
  mainWindow = new BrowserWindow({
    width: 820, height: 720, minWidth: 700, minHeight: 620,
    backgroundColor: '#0f1115', title: '下载加速器', autoHideMenuBar: true,
    webPreferences: {
      preload: join(__dirname, 'preload.js'),
      contextIsolation: true, nodeIntegration: false,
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
  try { return (await shell.openPath(dirPath)) || null; }
  catch (e) { return e.message || String(e); }
});

// 让 UI 可以打开快速线路文件（程序根目录）
ipcMain.handle('open-fast-lines', async () => {
  try {
    const p = fastLinesPath();
    if (!existsSync(p)) {
      mkdirSync(appRootDir(), { recursive: true });
      writeFileSync(p, [
        '# Win-Box 快速线路记录',
        '# 每行一个加速前缀 URL，越靠前越优先。第一行会被直接用于下载。',
        '# 可直接手动编辑：删除某行即可停用该线路。',
        '',
      ].join('\n'), 'utf8');
    }
    return (await shell.openPath(p)) || null;
  } catch (e) {
    return e.message || String(e);
  }
});

// 给某线程的 emit 加标签（并拦截 done，由外层统一发）
function makeTaggedEmit(emit, tag) {
  return (msg) => {
    if (!msg) return;
    if (msg.type === 'done') return;
    const out = { ...msg, thread: tag };
    if (msg.text) out.text = `[${tag}] ${msg.text}`;
    emit(out);
  };
}

ipcMain.handle('start-download', async (_e, { url, dest, filename }) => {
  const emit = (msg) => {
    if (mainWindow && !mainWindow.isDestroyed()) mainWindow.webContents.send('progress', msg);
  };

  // 抽回原始地址
  let rawUrl = (url || '').trim();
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
  emit({ type: 'log', text: `候选线路：${candidates.length} 条` });
  emit({ type: 'log', text: '' });

  const fullPath = join(dest, filename);
  emit({ type: 'log', text: `保存到：${fullPath}` });
  emit({ type: 'log', text: '' });

  try {
    // 探测真实大小
    emit({ type: 'phase', text: `探测文件真实大小…` });
    let expectedSize = 0;

    const direct = await probeRemoteSize(rawUrl);
    if (direct.status === 404) {
      throw new Error(`文件不存在（直连返回 HTTP 404），请检查下载地址`);
    }
    if ((direct.status === 200 || direct.status === 206) && direct.size >= 512) {
      expectedSize = direct.size;
      emit({ type: 'log', text: `文件真实大小：${formatBytes(expectedSize)}（直连探测）` });
    } else {
      for (const u of candidates.slice(0, 3)) {
        if (u === rawUrl) continue;
        const p = await probeRemoteSize(u);
        if ((p.status === 200 || p.status === 206) && p.size >= 512) {
          expectedSize = p.size;
          emit({ type: 'log', text: `文件真实大小：${formatBytes(expectedSize)}（代理探测）` });
          break;
        }
      }
    }
    if (!expectedSize) {
      emit({ type: 'log', text: `⚠ 无法探测真实大小，将只做 content-length 自洽校验` });
    }
    emit({ type: 'log', text: '' });

    if (isGithub) {
      // ★ 双线程并行
      const fastFilename = withSSuffix(filename);
      const fastPath = join(dest, fastFilename);

      emit({ type: 'log', text: `并行下载：线程A → ${filename}；线程B（快速线路直连）→ ${fastFilename}` });
      emit({ type: 'log', text: '' });

      const state = { mainSucceeded: false, fastSucceeded: false };
      const emitA = makeTaggedEmit(emit, 'A');
      const emitB = makeTaggedEmit(emit, 'B');

      const pA = downloadPackage(candidates, fullPath, expectedSize, emitA, {
        shouldStop: () => state.fastSucceeded,
      }).then((r) => { if (r && r.ok) state.mainSucceeded = true; return r; })
        .catch((e) => { throw e; });

      const pB = downloadPackageFast(candidates, fastPath, expectedSize, emitB, {
        shouldStop: () => state.mainSucceeded,
      }).then((r) => { if (r && r.ok) state.fastSucceeded = true; return r; })
        .catch((e) => { throw e; });

      const [ra, rb] = await Promise.allSettled([pA, pB]);

      const okA = ra.status === 'fulfilled' && ra.value && ra.value.ok;
      const okB = rb.status === 'fulfilled' && rb.value && rb.value.ok;
      const errA = ra.status === 'fulfilled'
        ? (ra.value && ra.value.error) || '失败'
        : (ra.reason && ra.reason.message) || '异常';
      const errB = rb.status === 'fulfilled'
        ? (rb.value && rb.value.error) || '失败'
        : (rb.reason && rb.reason.message) || '异常';

      if (okA || okB) {
        const paths = [];
        if (okA) paths.push(fullPath);
        if (okB) paths.push(fastPath);
        emit({ type: 'done', ok: true, message: `下载完成：${paths.join('，')}`, paths });
        return { ok: true, path: okA ? fullPath : fastPath, paths };
      }

      const msg = `两个线程均失败：A=${errA}；B=${errB}`;
      emit({ type: 'done', ok: false, message: msg });
      return { ok: false, error: msg };
    }

    // 非 GitHub：单线路，无速度门限，简单重试
    const part = fullPath + '.part';
    let attempts = 0;
    while (true) {
      attempts++;
      rmSync(part, { force: true });
      try {
        await downloadOne(rawUrl, part, expectedSize, emit, 0, { minSpeedBps: 0 });
        const sz = statSync(part).size;
        if (expectedSize > 0 && sz !== expectedSize) {
          throw Object.assign(
            new Error(`落盘大小不符：${formatBytes(sz)} ≠ ${formatBytes(expectedSize)}`),
            { sizeMismatch: true },
          );
        }
        rmSync(fullPath, { force: true });
        renameSync(part, fullPath);
        emit({ type: 'done', ok: true, message: `下载完成：${fullPath}` });
        return { ok: true, path: fullPath };
      } catch (e) {
        rmSync(part, { force: true });
        emit({ type: 'log', text: `非 GitHub 下载失败（第 ${attempts} 次）：${e.message}` });
        if (e.sizeMismatch) throw e;
        if (attempts >= 5) throw e;
        await new Promise((r) => setTimeout(r, 2000));
      }
    }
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
