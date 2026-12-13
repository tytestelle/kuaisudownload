// main.js — 100% 像素级复刻 Win-Box 的 UpdateService.ts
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
// [1] src/shared/update.ts 常量与纯函数 —— 照抄，未删减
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
const ACCEL_FINALISTS = 3;

// UpdateService.ts 内部常量
const PROBE_SMALL = { bytes: ACCEL_PROBE_BYTES, ms: ACCEL_PROBE_MS, headersTimeout: 2500 };
const PROBE_BIG = { bytes: 1536 * 1024, ms: 3000, headersTimeout: 3000 };
const SPEED_MIN_BYTES = 64 * 1024;
const UA = 'Win-Box-Updater';

// ★ 下载速度门限常量：10 秒内平均 < 1 MB/s 即换线
const MIN_DOWNLOAD_BPS = 1024 * 1024;   // 1 MiB/s
const SPEED_WINDOW_MS = 10000;          // 10 秒滚动窗口

// ★ 进度超过该比例后，即便速度慢也坚持用原线路跑完（不再切线路）
const NEAR_DONE_RATIO = 0.9;

// ★ 选线阶段最大重测轮数（每轮都会重新测所有候选线路，直到找到 ≥ 1 MiB/s 的线路）
const SPEEDTEST_MAX_ATTEMPTS = 5;

// ★ 记住的最快线路（持久化到用户数据目录）
const PREF_FILE_NAME = 'preferred-line.json';

// =========================================================================
// [2] 网络代理调度器（模仿原版的 dispatchChain）
// =========================================================================
const agent = new Agent({ connect: { timeout: 20000 } });
function dispatchChain(url, agentInstance) {
  return [agentInstance];
}

// =========================================================================
// [3] UpdateService.ts 算法移植
// =========================================================================
function sampleBps(s) {
  if (!s.ok || s.ms <= 0 || s.bytes <= 0) return 0;
  const ttfb = Math.max(0, Number(s.ttfb) || 0);
  const steadyMs = s.ms - ttfb;
  const useMs = steadyMs >= 100 ? steadyMs : s.ms;
  return Math.round((s.bytes * 1000) / useMs);
}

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

// 把已保存线路对应的候选 URL 提到最前（仅对「达标线路」应用）
function prioritizePreferred(urls, prefix) {
  if (!prefix) return urls;
  const hit = urls.filter((u) => u.startsWith(prefix));
  if (!hit.length) return urls;
  return [...hit, ...urls.filter((u) => !u.startsWith(prefix))];
}

// ---- 测速 ----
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
      return { url, bytes: 0, ms: Date.now() - t0, ok: false };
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
        got[i] = { url: urls[i], bytes: 0, ms: 0, ok: false };
      }
    }
  };
  await Promise.race([
    Promise.all(Array.from({ length: Math.max(1, Math.min(concurrency, urls.length)) }, worker)),
    new Promise((r) => setTimeout(r, opts.ms + 800)),
  ]);
  return urls.map((u, i) => got[i] ?? { url: u, bytes: 0, ms: 0, ok: false });
}

/**
 * 测速并挑选下载线路。
 *
 * 返回结构：{ qualified: [...], fallback: [...] }
 *  - qualified：实测速度 ≥ MIN_DOWNLOAD_BPS（默认 1 MiB/s）的「达标线路」，按速度从高到低排序
 *  - fallback：未达标的线路，仅作为兜底（只有达标线路全部失败时才使用）
 *
 * 行为：
 *  - 若第一轮没有达标线路，会循环重测（最多 SPEEDTEST_MAX_ATTEMPTS 轮），直到找到达标线路
 *  - 若所有轮次都没找到，退而求其次返回「最快线路」作为 fallback，并在日志里明确警告
 */
async function speedTest(urls, emit) {
  if (!urls || urls.length === 0) return { qualified: [], fallback: [] };

  // 只有一条候选：直接测速并判定
  if (urls.length === 1) {
    emit({ type: 'phase', text: `正在测速（唯一候选线路）…` });
    const s = await probeSpeed(urls[0], PROBE_BIG);
    const bps = sampleBps(s);
    emit({ type: 'log', text: `测速：${hostOf(urls[0])} ${Math.round(bps / 1024)} KB/s` });
    if (bps >= MIN_DOWNLOAD_BPS) return { qualified: urls, fallback: [] };
    return { qualified: [], fallback: urls };
  }

  const initialPool = urls.slice(0, ACCEL_PROBE_LIMIT);
  const rest = urls.slice(ACCEL_PROBE_LIMIT);
  let bestSoFar = null;        // 记录所有轮次里最快的一条，作为最终兜底
  let lastAliveUrls = null;    // 上一轮「活着」的线路，下一轮重点复测

  for (let attempt = 1; attempt <= SPEEDTEST_MAX_ATTEMPTS; attempt++) {
    // 第 1 轮测完整 pool；后续轮次只测上一轮活着的线路（更快），若不足 2 条则回到完整 pool
    const pool = (attempt === 1 || !lastAliveUrls || lastAliveUrls.length < 2)
      ? initialPool
      : lastAliveUrls;

    emit({
      type: 'phase',
      text: `第 ${attempt}/${SPEEDTEST_MAX_ATTEMPTS} 轮测速：正在为 ${pool.length} 条下载线路测速…`,
    });

    const small = await collectSamples(pool, PROBE_SMALL, ACCEL_PROBE_CONCURRENCY);
    const alive = small
      .filter((s) => s.ok && s.bytes >= SPEED_MIN_BYTES)
      .sort((a, b) => sampleBps(b) - sampleBps(a));

    for (const s of alive.slice(0, 8)) {
      emit({
        type: 'log',
        text: `测速(小样本)：${hostOf(s.url)} ${Math.round(sampleBps(s) / 1024)} KB/s`,
      });
    }

    if (alive.length === 0) {
      emit({
        type: 'log',
        text: `第 ${attempt} 轮：${pool.length} 条候选全部不可用${attempt < SPEEDTEST_MAX_ATTEMPTS ? '，即将重测…' : ''}`,
      });
      if (attempt < SPEEDTEST_MAX_ATTEMPTS) await new Promise((r) => setTimeout(r, 1500));
      continue;
    }

    lastAliveUrls = alive.map((s) => s.url);

    // 复测前 N 名（用大样本，速度更准）
    const finalists = alive.slice(0, ACCEL_FINALISTS);
    emit({ type: 'phase', text: `第 ${attempt} 轮：复测前 ${finalists.length} 名…` });
    const big = await collectSamples(finalists.map((s) => s.url), PROBE_BIG, finalists.length);
    for (const s of big) {
      emit({
        type: 'log',
        text: `测速(复测)：${hostOf(s.url)} ${Math.round(sampleBps(s) / 1024)} KB/s`,
      });
    }

    // 合并测速结果（复测值覆盖小样本）
    const bpsOf = new Map();
    for (const s of small) bpsOf.set(s.url, sampleBps(s));
    for (const s of big) bpsOf.set(s.url, sampleBps(s));

    // 达标线路：速度 ≥ MIN_DOWNLOAD_BPS
    const qualified = [...new Set([...small.map((s) => s.url), ...big.map((s) => s.url)])]
      .filter((u) => (bpsOf.get(u) || 0) >= MIN_DOWNLOAD_BPS)
      .sort((a, b) => (bpsOf.get(b) || 0) - (bpsOf.get(a) || 0));

    // 追踪历史最快线路（作为最终兜底）
    const fastest = alive[0];
    if (!bestSoFar || sampleBps(fastest) > bestSoFar.bps) {
      bestSoFar = { url: fastest.url, bps: sampleBps(fastest) };
    }

    if (qualified.length > 0) {
      // 达标！组装 fallback：alive 里未达标的（按速度排）+ 其余被测试过的 + 未进入 pool 的 rest
      const aliveNotQual = alive.map((s) => s.url).filter((u) => !qualified.includes(u));
      const testedNotQual = [...new Set(small.map((s) => s.url))]
        .filter((u) => !qualified.includes(u) && !aliveNotQual.includes(u));
      emit({
        type: 'log',
        text: `→ 达标线路（≥ ${(MIN_DOWNLOAD_BPS / 1024 / 1024).toFixed(1)} MB/s）：${qualified.map(hostOf).join('、')}`,
      });
      return { qualified, fallback: [...aliveNotQual, ...testedNotQual, ...rest] };
    }

    emit({
      type: 'log',
      text: `第 ${attempt} 轮：未找到 ≥ ${(MIN_DOWNLOAD_BPS / 1024 / 1024).toFixed(1)} MB/s 的线路（本轮最快 ${Math.round(sampleBps(fastest) / 1024)} KB/s）${attempt < SPEEDTEST_MAX_ATTEMPTS ? '，即将重测…' : ''}`,
    });
    if (attempt < SPEEDTEST_MAX_ATTEMPTS) await new Promise((r) => setTimeout(r, 1500));
  }

  // 所有轮次都没找到达标线路：退回用「最快线路」兜底（明确警告）
  const fallbackAll = bestSoFar
    ? [bestSoFar.url, ...initialPool.filter((u) => u !== bestSoFar.url), ...rest]
    : [...initialPool, ...rest];
  emit({
    type: 'log',
    text: `⚠ ${SPEEDTEST_MAX_ATTEMPTS} 轮测速均未找到 ≥ ${(MIN_DOWNLOAD_BPS / 1024 / 1024).toFixed(1)} MB/s 的线路，改用最快线路兜底${bestSoFar ? '：' + hostOf(bestSoFar.url) + ' ' + Math.round(bestSoFar.bps / 1024) + ' KB/s' : ''}`,
  });
  return { qualified: [], fallback: [...new Set(fallbackAll)] };
}

// ---- 下载 ----
// opts: { minSpeedBps?, speedWindowMs? }
// 当滚动窗口（默认 10s）内平均速度低于 minSpeedBps 时，主动 abort 并抛出 abortedBySpeed；
// 但进度已超过 NEAR_DONE_RATIO（默认 90%）时，即便慢也坚持用原线路跑完。
// 注意：本版本已移除断点续传，每次下载都从 0 开始。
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

  // 滚动窗口速度监控：任意约 10s 窗口平均 < 1MB/s 触发 abort
  // 但进度 > NEAR_DONE_RATIO（默认 90%）后不再判定，让原线路跑完
  if (minSpeedBps > 0) {
    const t0 = Date.now();
    const samples = [{ t: t0, bytes: 0 }];
    speedCheck = setInterval(() => {
      if (abortedBySpeed) return;

      // ★ 接近完成（>90%）时不再因速度慢切线路 ★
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
  // 无断点续传：清掉可能残留的旧分片
  rmSync(part, { force: true });

  let lastErr = '下载失败';

  // 读取上次记住的最快线路
  const savedPrefix = loadPreferredPrefix();
  if (savedPrefix) {
    emit({ type: 'log', text: `已记住线路：${hostOf(savedPrefix)}（${savedPrefix}），将优先尝试` });
  }

  let urls;
  try {
    const { qualified, fallback } = await speedTest(accelUrls, emit);
    // ★ 只有「达标线路」内部才做「记住线路优先」的重排；不达标线路只在最后兜底
    urls = [...prioritizePreferred(qualified, savedPrefix), ...fallback];
  } catch (e) {
    emit({ type: 'log', text: `更新测速失败（改按原顺序下载）：${e.message}` });
    urls = prioritizePreferred(accelUrls, savedPrefix);
  }

  // 速度门限 + 自动换线 + 无限制重试（无断点续传）
  let remaining = urls.slice();
  let round = 0;

  while (true) {
    if (remaining.length === 0) {
      round++;
      emit({ type: 'log', text: `全部线路已尝试，重新测速开始第 ${round} 轮（无限制重试）…` });
      try {
        const { qualified, fallback } = await speedTest(urls, emit);
        remaining = [...prioritizePreferred(qualified, savedPrefix), ...fallback];
      } catch (e) {
        emit({ type: 'log', text: `重新测速失败（按原顺序）：${e.message}` });
        remaining = prioritizePreferred(urls, savedPrefix);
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

      // 成功线路自动记住并持久化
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
      // 无断点续传：失败后丢弃分片，换线路从 0 重下
      rmSync(part, { force: true });

      if (e.abortedBySpeed) {
        emit({
          type: 'log',
          text: `⚡ ${host} 平均速度低于 ${(MIN_DOWNLOAD_BPS / 1024 / 1024).toFixed(1)} MB/s（${SPEED_WINDOW_MS / 1000}s），准备切换线路`,
        });

        // 重新测速（会强制找 ≥ 1 MiB/s 的线路）
        emit({ type: 'log', text: `重新测速中…` });
        try {
          const { qualified, fallback } = await speedTest([...remaining, url], emit);
          remaining = [...prioritizePreferred(qualified, savedPrefix), ...fallback];
        } catch (e2) {
          emit({ type: 'log', text: `重新测速失败（保留原顺序）：${e2.message}` });
          remaining.push(url);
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
// [4] Electron 接口与 UI 交互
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
    // 非 GitHub 的普通链接：单线路，不启用速度门限（无替代线路可换）
    // 无断点续传：先清旧分片，从头下载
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
