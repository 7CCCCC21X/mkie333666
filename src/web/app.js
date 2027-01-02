'use strict';
// Web console. Everything from the server is inserted as text, never as HTML.
(() => {
  const KEY = 'predict-console-token';
  const POLL_MS = 5000;
  const $ = (id) => document.getElementById(id);
  let token = sessionStorage.getItem(KEY);
  let tab = 'overview';
  let timer = 0;
  let busy = false;
  let again = false;
  let qualityBusy = false;
  let qualityStampKey = '';
  let qualityLastAt = 0;
  // 份额核对: the day it was last asked for and when, and what came back.
  let sharesBusy = false;
  let sharesDay = null;
  let sharesLastAt = 0;
  // Goes up with each saved change: an answer that was asked for before it is out of date.
  let sharesAsk = 0;
  let sharesData = null;
  let raceBusy = false;
  let raceHours = null;
  let raceLastAt = 0;
  // Counts up with every change that it depends on, like sharesAsk.
  let raceAsk = 0;
  let raceData = null;
  let live = false;
  let sessionGen = 0;
  let actionGen = 0;
  let controlGen = 0;
  let confirmGen = 0;
  let activeConfirm = null;
  let ruleDialogGen = 0;
  let ratioDialogGen = 0;
  let editWindowMs = null;
  const inFlight = new Set();
  const pollControllers = new Set();
  const etagCache = new Map();
  const WATCH_SORT_KEY = 'predict-console-watch-sort';
  let watchSelected = new Set();
  let overviewRankSort = { key: 'pnl', dir: 'desc' };
  let leaderDaySort = { key: 'pnl', dir: 'desc' };
  let leaderAllSort = { key: 'pnl', dir: 'desc' };
  let decisionRows = [];
  let signalRows = [];
  let alertRows = [];
  let reviewData = null;
  let rankWindow = 'all';
  let lastPerf = null;
  // Unchanged data is not drawn again, so focus, selection and hover survive a poll.
  const drawn = new Map();
  function changed(key, data) {
    const sig = JSON.stringify(data);
    if (drawn.get(key) === sig) return false;
    drawn.set(key, sig);
    return true;
  }

  class AuthError extends Error {}
  class SessionError extends Error {}
  class TunnelError extends Error {}
  class ApiError extends Error {}

  // ---------- formatting ----------
  const formats = new Map();
  function nf(max) {
    if (!formats.has(max)) formats.set(max, new Intl.NumberFormat('zh-CN', { maximumFractionDigits: max }));
    return formats.get(max);
  }
  function num(v, max = 2) {
    if (v === null || v === undefined || v === '') return '—';
    const n = Number(v);
    // A real minus sign keeps negative values aligned with the digits in tables.
    return Number.isFinite(n) ? nf(max).format(n).replace(/^-/, '\u2212') : String(v);
  }
  // An amount of money, cut off after the cent as the server cuts the amounts in its own
  // texts (units::short). The page rounded to the nearest cent instead, so one loss could
  // read 0.14 U in a review line and 0.15 U in a tile beside it.
  function cents(v) {
    if (typeof v === 'string') {
      const m = /^\s*([+-]?)(\d+)(?:\.(\d*))?\s*$/.exec(v);
      if (m) return Number(m[1] + m[2] + '.' + (m[3] || '0').slice(0, 2)) + 0;
    }
    const n = Number(v);
    if (!Number.isFinite(n)) return v;
    // A sum made here can stand a hair below the cent it means, as 0.1 + 0.7 does.
    return Math.sign(n) * Math.floor(Math.abs(n) * 100 + 1e-6) / 100 + 0;
  }
  const usd = (v) => (v === null || v === undefined ? '—' : num(v === '' ? v : cents(v), 2) + ' U');
  const timeFmt = new Intl.DateTimeFormat('zh-CN', {
    timeZone: 'Asia/Shanghai', hour12: false, month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit',
  });
  const clockFmt = new Intl.DateTimeFormat('zh-CN', {
    timeZone: 'Asia/Shanghai', hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit',
  });
  const minute = (text) => String(text || '').slice(5, 16);
  const when = (ms) => (typeof ms === 'number' && ms > 0 ? timeFmt.format(new Date(ms)) : '—');
  function bjtParts(ms) {
    const d = new Date(ms + 8 * 3600 * 1000);
    const pad = (n) => String(n).padStart(2, '0');
    return {
      y: d.getUTCFullYear(),
      m: pad(d.getUTCMonth() + 1),
      d: pad(d.getUTCDate()),
      h: pad(d.getUTCHours()),
      min: pad(d.getUTCMinutes()),
      s: pad(d.getUTCSeconds()),
    };
  }
  function formatActivityTime(ms, nowMs = Date.now()) {
    if (typeof ms !== 'number' || ms <= 0) return '—';
    const p = bjtParts(ms);
    const n = bjtParts(nowMs);
    if (p.y === n.y && p.m === n.m && p.d === n.d) return `${p.h}:${p.min}:${p.s}`;
    if (p.y === n.y) return `${p.m}-${p.d} ${p.h}:${p.min}:${p.s}`;
    return `${p.y}-${p.m}-${p.d} ${p.h}:${p.min}:${p.s}`;
  }
  function ago(ms) {
    if (typeof ms !== 'number' || ms < 0) return '';
    const s = Math.round(ms / 1000);
    if (s < 60) return s + ' 秒前';
    if (s < 3600) return Math.round(s / 60) + ' 分钟前';
    if (s < 172800) return Math.round(s / 3600) + ' 小时前';
    return Math.round(s / 86400) + ' 天前';
  }
  const SIDE = { BUY: '买', SELL: '卖' };
  const DIR = { U: '涨', D: '跌' };
  const REASON = { BUY: '买入下单', SELL: '卖出下单' };
  const reasonLabel = (r) => REASON[r] || r;
  const ADDRESS = /^0x[0-9a-f]{40}$/i;
  const TX_HASH = /^0x[0-9a-f]{64}$/i;
  const short = (s) => (typeof s === 'string' && s.length > 14 ? s.slice(0, 6) + '…' + s.slice(-4) : s || '—');

  // ---------- EIP-55 checksum & canonical external URLs ----------
  const KECCAK_M = (1n << 64n) - 1n;
  const KECCAK_RC = (() => {
    let lf = 1;
    const rc = [];
    for (let i = 0; i < 24; i++) {
      let c = 0n;
      for (let j = 0; j < 7; j++) {
        const bit = lf & 1;
        lf = ((lf << 1) ^ ((lf & 0x80) ? 0x71 : 0)) & 0xff;
        if (bit) c |= 1n << BigInt((1 << j) - 1);
      }
      rc.push(c);
    }
    return rc;
  })();
  const KECCAK_ROT = (() => {
    const rot = new Array(25).fill(0);
    let x = 1;
    let y = 0;
    for (let t = 0; t < 24; t++) {
      rot[x + 5 * y] = (((t + 1) * (t + 2)) / 2) % 64;
      [x, y] = [y, (2 * x + 3 * y) % 5];
    }
    return rot;
  })();
  const rol64 = (x, s) => (s ? ((x << BigInt(s)) | (x >> BigInt(64 - s))) & KECCAK_M : x);
  function keccak256Ascii(str) {
    const rate = 136;
    const bytes = Array.from(str, (c) => c.charCodeAt(0));
    bytes.push(0x01);
    while (bytes.length % rate !== 0) bytes.push(0);
    bytes[bytes.length - 1] |= 0x80;
    const st = new Array(25).fill(0n);
    for (let off = 0; off < bytes.length; off += rate) {
      for (let i = 0; i < 17; i++) {
        let lane = 0n;
        for (let b = 0; b < 8; b++) lane |= BigInt(bytes[off + i * 8 + b]) << BigInt(8 * b);
        st[i] ^= lane;
      }
      for (let r = 0; r < 24; r++) {
        const C = new Array(5);
        for (let x = 0; x < 5; x++) C[x] = st[x] ^ st[x + 5] ^ st[x + 10] ^ st[x + 15] ^ st[x + 20];
        for (let x = 0; x < 5; x++) {
          const D = C[(x + 4) % 5] ^ rol64(C[(x + 1) % 5], 1);
          for (let y = 0; y < 25; y += 5) st[x + y] ^= D;
        }
        const B = new Array(25);
        for (let x = 0; x < 5; x++) {
          for (let y = 0; y < 5; y++) B[y + 5 * ((2 * x + 3 * y) % 5)] = rol64(st[x + 5 * y], KECCAK_ROT[x + 5 * y]);
        }
        for (let x = 0; x < 5; x++) {
          for (let y = 0; y < 5; y++) st[x + 5 * y] = B[x + 5 * y] ^ ((~B[((x + 1) % 5) + 5 * y] & KECCAK_M) & B[((x + 2) % 5) + 5 * y]);
        }
        st[0] ^= KECCAK_RC[r];
      }
    }
    let hex = '';
    for (let i = 0; i < 4; i++) {
      const lane = st[i];
      for (let b = 0; b < 8; b++) hex += Number((lane >> BigInt(8 * b)) & 0xffn).toString(16).padStart(2, '0');
    }
    return hex;
  }
  const checksumCache = new Map();
  function checksumAddress(addr) {
    if (typeof addr !== 'string' || !ADDRESS.test(addr)) return null;
    const lower = addr.toLowerCase();
    const hit = checksumCache.get(lower);
    if (hit) return hit;
    const body = lower.slice(2);
    const hash = keccak256Ascii(body);
    let out = '0x';
    for (let i = 0; i < 40; i++) out += parseInt(hash[i], 16) >= 8 ? body[i].toUpperCase() : body[i];
    if (checksumCache.size > 4096) checksumCache.clear();
    checksumCache.set(lower, out);
    return out;
  }
  function predictPortfolioUrl(addr) {
    const cs = checksumAddress(addr);
    return cs ? 'https://predict.fun/zh-cn/portfolio/' + cs : null;
  }
  function bscscanAddressUrl(addr) {
    const cs = checksumAddress(addr);
    return cs ? 'https://bscscan.com/address/' + cs : null;
  }
  function bscscanTxUrl(tx) {
    if (typeof tx !== 'string' || !TX_HASH.test(tx)) return null;
    return 'https://bscscan.com/tx/' + tx.toLowerCase();
  }
  // An account on Polymarket stands in the ledger as "poly-" and its address.
  function polyAddress(id) {
    return typeof id === 'string' && id.startsWith('poly-') ? checksumAddress(id.slice(5)) : null;
  }
  function polygonscanUrl(kind, id) {
    if (kind === 'address') {
      const cs = checksumAddress(id);
      return cs ? 'https://polygonscan.com/address/' + cs : null;
    }
    return typeof id === 'string' && TX_HASH.test(id) ? 'https://polygonscan.com/tx/' + id.toLowerCase() : null;
  }
  function polymarketProfileUrl(addr) {
    const cs = checksumAddress(addr);
    return cs ? 'https://polymarket.com/profile/' + cs : null;
  }
  function extractWalletAddress(raw) {
    if (typeof raw !== 'string') return null;
    const token = raw.trim().replace(/^[<([（"'`]+|[>)\])）"'`]+$/g, '');
    if (!token) return null;
    if (ADDRESS.test(token)) return token.toLowerCase();
    if (!token.startsWith('https://')) return null;
    let parsed;
    try {
      parsed = new URL(token);
    } catch {
      return null;
    }
    if (parsed.protocol !== 'https:' || parsed.username || parsed.password || parsed.port) return null;
    const host = parsed.hostname.toLowerCase();
    const segs = parsed.pathname.split('/').filter(Boolean);
    let candidate = null;
    if (host === 'predict.fun') {
      if (segs.length === 2 && /^(portfolio|profile)$/i.test(segs[0])) candidate = segs[1];
      else if (segs.length === 3 && /^(zh-cn|en)$/i.test(segs[0]) && /^(portfolio|profile)$/i.test(segs[1])) candidate = segs[2];
    } else if (host === 'bscscan.com') {
      if (segs.length === 2 && /^address$/i.test(segs[0])) candidate = segs[1];
    }
    return candidate && ADDRESS.test(candidate) ? candidate.toLowerCase() : null;
  }
  // The id of the account on Polymarket that a link to its page, there or on Polygonscan,
  // or its id names. Its address alone can mean a wallet on Predict as well.
  function extractPolyId(raw) {
    const token = raw.trim().replace(/^[<([（"'`]+|[>)\])）"'`]+$/g, '');
    if (/^poly-0x[0-9a-f]{40}$/i.test(token)) return token.toLowerCase();
    if (!token.startsWith('https://')) return null;
    let parsed;
    try {
      parsed = new URL(token);
    } catch {
      return null;
    }
    if (parsed.username || parsed.password || parsed.port) return null;
    const host = parsed.hostname.toLowerCase();
    const segs = parsed.pathname.toLowerCase().split('/').filter(Boolean);
    const [kind, last] = [segs[segs.length - 2], segs[segs.length - 1] || ''];
    let candidate = null;
    if (host === 'polymarket.com' || host === 'www.polymarket.com') {
      if (kind === 'profile') candidate = last;
      else if (last.startsWith('@')) candidate = last.slice(1);
    } else if (host === 'polygonscan.com' && kind === 'address') {
      candidate = last;
    }
    return candidate && ADDRESS.test(candidate) ? 'poly-' + candidate : null;
  }
  function safeAlertLink(token) {
    if (typeof token !== 'string' || !token.startsWith('https://')) return null;
    let parsed;
    try {
      parsed = new URL(token);
    } catch {
      return null;
    }
    if (parsed.protocol !== 'https:' || parsed.username || parsed.password || parsed.port) return null;
    const host = parsed.hostname.toLowerCase();
    const segs = parsed.pathname.split('/').filter(Boolean);
    if (host === 'predict.fun') {
      let candidate = null;
      if (segs.length === 2 && /^(portfolio|profile)$/i.test(segs[0])) candidate = segs[1];
      else if (segs.length === 3 && /^(zh-cn|en)$/i.test(segs[0]) && /^(portfolio|profile)$/i.test(segs[1])) candidate = segs[2];
      const url = candidate ? predictPortfolioUrl(candidate) : null;
      return url ? { href: url, text: url } : null;
    }
    if (host === 'bscscan.com') {
      if (segs.length === 2 && /^address$/i.test(segs[0])) {
        const url = bscscanAddressUrl(segs[1]);
        return url ? { href: url, text: url } : null;
      }
      if (segs.length === 2 && /^tx$/i.test(segs[0])) {
        const url = bscscanTxUrl(segs[1]);
        return url ? { href: url, text: url } : null;
      }
    }
    if (segs.length === 2) {
      let url = null;
      if (host === 'polymarket.com' && segs[0] === 'profile') url = polymarketProfileUrl(segs[1]);
      if (host === 'polygonscan.com' && (segs[0] === 'address' || segs[0] === 'tx')) url = polygonscanUrl(segs[0], segs[1]);
      return url ? { href: url, text: url } : null;
    }
    return null;
  }
  function renderAlertBody(text) {
    const p = h('p', { class: 'alert-body' });
    const raw = String(text || '');
    const re = /https:\/\/[^\s<>()[\]"'`，。；：！？）】]+/g;
    let last = 0;
    let m;
    while ((m = re.exec(raw)) !== null) {
      if (m.index > last) p.append(document.createTextNode(raw.slice(last, m.index)));
      const found = m[0];
      const link = safeAlertLink(found);
      if (link) {
        p.append(h('a', {
          href: link.href,
          target: '_blank',
          rel: 'noopener noreferrer',
          text: link.text,
        }));
      } else {
        p.append(document.createTextNode(found));
      }
      last = m.index + found.length;
    }
    if (last < raw.length) p.append(document.createTextNode(raw.slice(last)));
    return p;
  }
  // Throws when nothing was copied, so that the caller can say so.
  async function copyText(text) {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      try {
        await navigator.clipboard.writeText(text);
        return;
      } catch {
        // Refused, as in a preview frame without the permission. The older way may work.
      }
    }
    const ta = document.createElement('textarea');
    ta.value = text;
    ta.setAttribute('readonly', '');
    ta.style.position = 'fixed';
    ta.style.opacity = '0';
    document.body.append(ta);
    let copied = false;
    try {
      ta.select();
      copied = document.execCommand('copy');
    } finally {
      ta.remove();
    }
    if (!copied) throw new Error('copy refused');
  }

  // ---------- DOM ----------
  function h(tag, props, ...kids) {
    const e = document.createElement(tag);
    if (props) {
      for (const [k, v] of Object.entries(props)) {
        if (v === null || v === undefined || v === false) continue;
        if (k === 'class') e.className = v;
        else if (k === 'text') e.textContent = String(v);
        else e.setAttribute(k, v === true ? '' : String(v));
      }
    }
    for (const kid of kids.flat()) {
      if (kid === null || kid === undefined || kid === false) continue;
      e.append(kid instanceof Node ? kid : String(kid));
    }
    return e;
  }
  // Like h(), skips null, undefined and false: replaceChildren would print them as text.
  const put = (id, ...nodes) => $(id).replaceChildren(...nodes.flat().filter((n) => n !== null && n !== undefined && n !== false).map((n) => (n instanceof Node ? n : String(n))));
  const ICON = { good: '✓', warning: '!', serious: '!', critical: '✕', neutral: '·' };
  // Status color always comes with an icon and words.
  function chip(level, label) {
    return h('span', { class: 'chip s-' + level }, h('span', { class: 'icon', 'aria-hidden': 'true', text: ICON[level] }), label);
  }
  function kpi(label, value, sub) {
    return h('div', { class: 'tile' },
      h('div', { class: 'label', text: label }),
      h('div', { class: 'value', text: value }),
      sub ? h('div', { class: 'sub', text: sub }) : null);
  }
  function address(addr) {
    const poly = polyAddress(addr);
    const cs = poly || checksumAddress(addr);
    if (!cs) return h('span', { class: 'mono', text: addr || '—' });
    return h('span', { class: 'addr-cell' },
      h('a', {
        class: 'mono',
        href: poly ? polygonscanUrl('address', cs) : bscscanAddressUrl(cs),
        target: '_blank',
        rel: 'noopener noreferrer',
        title: '在 ' + (poly ? 'PolygonScan' : 'BscScan') + ' 查看 ' + cs,
        text: short(cs),
      }),
      h('button', {
        type: 'button',
        class: 'copy-btn',
        'data-copy-addr': cs,
        title: '复制完整地址 ' + cs,
        'aria-label': '复制完整地址',
        text: '复制',
      }));
  }
  function who(addr, name) {
    const poly = polyAddress(addr);
    const cs = poly || checksumAddress(addr);
    const known = name && (!addr || name.toLowerCase() !== addr.slice(0, 10).toLowerCase() + '…');
    if (cs) {
      return h('a', {
        class: known ? null : 'mono',
        href: poly ? polymarketProfileUrl(cs) : predictPortfolioUrl(cs),
        target: '_blank',
        rel: 'noopener noreferrer',
        title: '在 ' + (poly ? 'Polymarket' : 'Predict') + ' 查看 ' + cs,
        text: known ? name : (poly ? 'Poly ' : '') + short(cs),
      });
    }
    return h('span', { title: addr || '' }, name || '—');
  }
  function parseDecToBigInt(v) {
    if (v === null || v === undefined || v === '') return null;
    const s = String(v).trim();
    const m = /^([+-]?)(\d+)(?:\.(\d+))?$/.exec(s);
    if (!m) return null;
    const sign = m[1] === '-' ? -1n : 1n;
    const whole = m[2];
    const frac = (m[3] || '').slice(0, 18).padEnd(18, '0');
    return sign * (BigInt(whole) * 1000000000000000000n + BigInt(frac));
  }
  function shiftDecLeft(decStr, places) {
    const [rawInt, rawFrac = ''] = decStr.split('.');
    const padded = rawInt.padStart(places + 1, '0');
    const newInt = padded.slice(0, padded.length - places).replace(/^0+(?=\d)/, '') || '0';
    const newFrac = (padded.slice(padded.length - places) + rawFrac).slice(0, 18).replace(/0+$/, '');
    return newFrac ? newInt + '.' + newFrac : newInt;
  }
  function shiftDecRight(decStr, places) {
    const [rawInt, rawFrac = ''] = decStr.split('.');
    const paddedFrac = rawFrac.padEnd(places, '0');
    const newInt = (rawInt + paddedFrac.slice(0, places)).replace(/^0+(?=\d)/, '') || '0';
    const newFrac = paddedFrac.slice(places).replace(/0+$/, '');
    return newFrac ? newInt + '.' + newFrac : newInt;
  }
  // A number alone is a percentage as well. Telegram asks for the sign.
  // `cap` is a limit a wallet may have of its own: left empty it is the global one.
  function parseRatioInput(raw, label = '跟单比例', cap = false) {
    let t = String(raw || '').trim();
    if (!t) return { ok: false, error: label + '不能为空' };
    if (t.endsWith('%') || t.endsWith('％')) t = t.slice(0, -1).trim();
    if (!/^\d+(?:\.\d{1,16})?$/.test(t)) {
      return { ok: false, error: label + '格式不正确，请填百分比，例如 5 或 5%' };
    }
    const dec = shiftDecLeft(t, 2);
    const bi = parseDecToBigInt(dec);
    if (bi === null) return { ok: false, error: label + '格式不正确' };
    if (bi <= 0n) {
      return {
        ok: false,
        error: label + (cap
          ? '不能为 0：不单独限制就留空，沿用全局设置'
          : '不能为 0（不会自动切回固定金额；如需恢复全局请选择继承全局）'),
      };
    }
    if (bi > 1000000000000000000n) {
      return { ok: false, error: label + '不能超过 100%' };
    }
    return { ok: true, value: dec };
  }
  function parseOptPctInput(raw, label, minPct = 0, maxPct = 100) {
    let t = String(raw ?? '').trim();
    if (!t) return { ok: true, value: '0' };
    if (t.endsWith('%') || t.endsWith('％')) t = t.slice(0, -1).trim();
    if (!/^\d+(?:\.\d{1,16})?$/.test(t)) {
      return { ok: false, error: label + '格式不正确（统一填百分比，如 5 或 10）' };
    }
    const n = Number(t);
    if (!Number.isFinite(n) || n < minPct || n > maxPct) {
      return { ok: false, error: label + '需在 ' + minPct + '% 到 ' + maxPct + '% 之间' };
    }
    if (n === 0) return { ok: true, value: '0' };
    return { ok: true, value: shiftDecLeft(t, 2) };
  }
  function decimalToPctInput(decStr) {
    if (decStr === null || decStr === undefined || decStr === '') return '';
    const s = String(decStr).trim();
    if (!/^\d+(?:\.\d+)?$/.test(s)) return '';
    return shiftDecRight(s, 2);
  }
  function formatRatioPct(decStr) {
    const p = decimalToPctInput(decStr);
    return p ? p + '%' : '—';
  }
  function bigIntToTrimmed(bi, maxFrac = 2) {
    if (bi === null || bi === undefined) return '—';
    const neg = bi < 0n;
    const abs = neg ? -bi : bi;
    const scale = 1000000000000000000n;
    const whole = abs / scale;
    const rem = abs % scale;
    const wholeStr = whole.toString().replace(/\B(?=(\d{3})+(?!\d))/g, ',');
    if (maxFrac <= 0 || rem === 0n) return (neg ? '\u2212' : '') + wholeStr;
    const fracFull = rem.toString().padStart(18, '0').slice(0, maxFrac).replace(/0+$/, '');
    return (neg ? '\u2212' : '') + (fracFull ? wholeStr + '.' + fracFull : wholeStr);
  }
  function cmpOptDec(aVal, bVal, dir) {
    const ba = parseDecToBigInt(aVal);
    const bb = parseDecToBigInt(bVal);
    if (ba === null && bb === null) return 0;
    if (ba === null) return 1;
    if (bb === null) return -1;
    if (ba === bb) return 0;
    const d = ba < bb ? -1 : 1;
    return dir === 'asc' ? d : -d;
  }
  function cmpOptNum(aVal, bVal, dir) {
    const na = (aVal === null || aVal === undefined || aVal === '') ? NaN : Number(aVal);
    const nb = (bVal === null || bVal === undefined || bVal === '') ? NaN : Number(bVal);
    const ha = Number.isFinite(na);
    const hb = Number.isFinite(nb);
    if (!ha && !hb) return 0;
    if (!ha) return 1;
    if (!hb) return -1;
    if (na === nb) return 0;
    return dir === 'asc' ? (na - nb) : (nb - na);
  }
  function toggleSortState(state, key, defaultDir = 'desc') {
    if (state.key === key) {
      state.dir = state.dir === 'desc' ? 'asc' : 'desc';
    } else {
      state.key = key;
      state.dir = defaultDir;
    }
  }
  // cols: { label, head, cls, num, wrap, sortKey, sortTitle, cell(row) }
  function table(cols, rows, opts = {}) {
    if (!rows.length) return h('p', { class: 'empty', text: opts.empty || '暂无数据' });
    const cls = (c) => [c.num ? 'num' : '', c.wrap ? 'wrap' : '', c.cls || ''].join(' ').trim() || null;
    const sort = opts.sort || null;
    const thCell = (c) => {
      if (c.head) {
        return h('th', { class: [c.num ? 'num' : '', c.cls || ''].join(' ').trim() || null, scope: 'col' }, c.head);
      }
      if (sort && c.sortKey) {
        const active = sort.key === c.sortKey;
        const ariaSort = active ? (sort.dir === 'asc' ? 'ascending' : 'descending') : 'none';
        const ind = active ? (sort.dir === 'asc' ? '↑' : '↓') : '↕';
        const btn = h('button', {
          type: 'button',
          class: 'th-sort',
          title: c.sortTitle || ('点击按「' + c.label + '」切换升/降序'),
        }, h('span', { text: c.label }), h('span', { class: 'sort-ind', 'aria-hidden': 'true', text: ind }));
        btn.addEventListener('click', () => sort.onSort(c.sortKey));
        return h('th', {
          class: [c.num ? 'num' : '', 'sortable', c.cls || ''].join(' ').trim(),
          scope: 'col',
          'aria-sort': ariaSort,
        }, btn);
      }
      return h('th', { class: [c.num ? 'num' : '', c.cls || ''].join(' ').trim() || null, scope: 'col', text: c.label });
    };
    return h('table', { class: opts.tableClass || null },
      h('thead', null, h('tr', null, cols.map(thCell))),
      h('tbody', null, rows.map((r) => h('tr', { class: opts.rowClass ? opts.rowClass(r) : null },
        cols.map((c) => h('td', { class: cls(c), 'data-label': c.label || '' }, c.cell(r)))))));
  }
  function kv(id, pairs) {
    put(id, ...pairs.flatMap(([k, v]) => [h('dt', { text: k }), h('dd', null, v)]));
  }

  // ---------- tooltip ----------
  const tooltip = $('tooltip');
  function hideTip() { tooltip.hidden = true; }
  function tip(target, value, detail) {
    const show = (x, y) => {
      tooltip.replaceChildren(h('strong', { text: value }), detail);
      tooltip.hidden = false;
      const r = tooltip.getBoundingClientRect();
      let left = x + 14;
      let top = y + 14;
      if (left + r.width > window.innerWidth - 8) left = Math.max(8, x - r.width - 14);
      if (top + r.height > window.innerHeight - 8) top = Math.max(8, y - r.height - 14);
      tooltip.style.left = left + 'px';
      tooltip.style.top = top + 'px';
    };
    target.addEventListener('pointermove', (e) => show(e.clientX, e.clientY));
    target.addEventListener('pointerleave', hideTip);
    target.addEventListener('focus', () => {
      const r = target.getBoundingClientRect();
      show(r.left + r.width / 2, r.bottom - 6);
    });
    target.addEventListener('blur', hideTip);
  }

  // ---------- server ----------
  const FETCH_TIMEOUT_MS = 20000;
  const pageConsoleVersion = (() => {
    const meta = document.querySelector('meta[name="console-version"]');
    const v = meta ? meta.getAttribute('content') : '';
    return v && v !== '__CONSOLE_VERSION__' ? v : '';
  })();
  let versionStale = false;
  let decisionsMeta = { total: 0, hasMore: false, nextBefore: null };
  let decisionsLoadedExtra = [];
  function showVersionBanner(serverVer) {
    if (versionStale) return;
    versionStale = true;
    const vb = $('version-banner');
    if (vb) {
      const span = vb.querySelector('span');
      if (span) {
        span.textContent = '控制台已更新' + (serverVer ? '（服务端 ' + serverVer + '）' : '') + '，请刷新页面后再保存配置。暂停和紧急停止不受影响，可以直接点。';
      }
      vb.hidden = false;
    }
  }
  if ($('version-reload')) {
    $('version-reload').addEventListener('click', () => window.location.reload());
  }
  async function api(path, method = 'GET', body = {}, timeoutMs = FETCH_TIMEOUT_MS) {
    // Same-origin cookies are only ever a proxy's own login, such as Cloud Shell's web
    // preview, which redirects to Google sign-in when its session cookie expires.
    // `redirect: 'manual'` lets us distinguish proxy session expiry (`opaqueredirect`)
    // from SSH tunnel drops (`502/503/504`) and console token rejections (`401`).
    const controller = typeof AbortController === 'function' ? new AbortController() : null;
    if (controller) {
      inFlight.add(controller);
      if (method === 'GET') pollControllers.add(controller);
    }
    const timeoutId = controller ? setTimeout(() => controller.abort(), timeoutMs) : 0;
    const headers = { 'X-Console-Token': token };
    if (pageConsoleVersion) headers['X-Console-Version'] = pageConsoleVersion;
    const cachedEntry = method === 'GET' ? etagCache.get(path) : null;
    if (cachedEntry && cachedEntry.etag) {
      headers['If-None-Match'] = cachedEntry.etag;
    }
    const init = {
      method, cache: 'no-store', credentials: 'same-origin', redirect: 'manual',
      headers,
      signal: controller ? controller.signal : undefined,
    };
    if (method === 'POST') {
      init.headers['Content-Type'] = 'application/json';
      init.body = JSON.stringify(body);
    }
    let res;
    try {
      try {
        res = await fetch(path, init);
      } catch (err) {
        if (err && err.name === 'AbortError') {
          const secs = Math.round(timeoutMs / 1000);
          throw new TunnelError('请求超时（' + secs + ' 秒），网络或 SSH/IAP 隧道响应缓慢');
        }
        if (typeof navigator !== 'undefined' && navigator.onLine === false) {
          throw new TunnelError('本机网络已断开，恢复后将自动重连');
        }
        throw new TunnelError('无法连接控制台服务，请确认隧道（console.sh）与控制台进程运行中');
      }
      if (res.status === 304 && cachedEntry) {
        const serverVer = res.headers && typeof res.headers.get === 'function' ? res.headers.get('X-Console-Version') : null;
        if (pageConsoleVersion && serverVer && serverVer !== pageConsoleVersion) {
          showVersionBanner(serverVer);
        }
        if (path.startsWith('/api/decisions') && res.headers && typeof res.headers.get === 'function') {
          const tot = Number(res.headers.get('X-Decisions-Total') || 0);
          const hm = res.headers.get('X-Decisions-Has-More') === 'true';
          const nbRaw = res.headers.get('X-Decisions-Next-Before');
          const nb = nbRaw ? Number(nbRaw) : null;
          if (!path.includes('before=')) {
            if (decisionsLoadedExtra.length > 0) {
              decisionsMeta.total = tot || decisionsMeta.total;
            } else {
              decisionsMeta = { total: tot, hasMore: hm, nextBefore: nb };
            }
          } else {
            decisionsMeta.total = tot || decisionsMeta.total;
            decisionsMeta.hasMore = hm;
            decisionsMeta.nextBefore = nb;
          }
        }
        return cachedEntry.data;
      }
      if (res.type === 'opaqueredirect' || (res.status >= 300 && res.status < 400)) {
        throw new SessionError('Google Cloud Shell 预览会话已过期，请刷新页面重新完成身份认证');
      }
      if (res.status === 401) throw new AuthError('令牌无效');
      if (res.status === 502 || res.status === 503 || res.status === 504) {
        throw new TunnelError('隧道或后端控制台暂未响应（HTTP ' + res.status + '），请确认 console.sh 与控制台进程正常运行');
      }
      const serverVer = res.headers && typeof res.headers.get === 'function' ? res.headers.get('X-Console-Version') : null;
      if (pageConsoleVersion && serverVer && serverVer !== pageConsoleVersion) {
        showVersionBanner(serverVer);
      }
      if (path.startsWith('/api/decisions') && res.headers && typeof res.headers.get === 'function') {
        const tot = Number(res.headers.get('X-Decisions-Total') || 0);
        const hm = res.headers.get('X-Decisions-Has-More') === 'true';
        const nbRaw = res.headers.get('X-Decisions-Next-Before');
        const nb = nbRaw ? Number(nbRaw) : null;
        if (!path.includes('before=')) {
          if (decisionsLoadedExtra.length > 0) {
            decisionsMeta.total = tot || decisionsMeta.total;
          } else {
            decisionsMeta = { total: tot, hasMore: hm, nextBefore: nb };
          }
        } else {
          decisionsMeta.total = tot || decisionsMeta.total;
          decisionsMeta.hasMore = hm;
          decisionsMeta.nextBefore = nb;
        }
      }
      let data = null;
      try {
        data = await res.json();
      } catch (err) {
        if (err && err.name === 'AbortError') {
          const secs = Math.round(timeoutMs / 1000);
          throw new TunnelError('读取控制台响应超时（' + secs + ' 秒），隧道可能已中断');
        }
        data = null;
      }
      if (!res.ok) throw new ApiError((data && data.error) || '请求失败（' + res.status + '）');
      // A saved change (ratio, limits, the list) is part of what 份额核对 says. The server
      // works it out anew after one, so the page asks again and does not wait out its minute.
      if (method === 'POST') {
        sharesLastAt = 0;
        sharesAsk += 1;
        raceLastAt = 0;
        raceAsk += 1;
      }
      if (method === 'GET' && res.headers && typeof res.headers.get === 'function') {
        const etag = res.headers.get('ETag');
        if (etag) {
          if (etagCache.size >= 32 && !etagCache.has(path)) {
            const oldest = etagCache.keys().next().value;
            if (oldest !== undefined) etagCache.delete(oldest);
          }
          etagCache.set(path, { etag, data });
        }
      }
      return data;
    } finally {
      if (timeoutId) clearTimeout(timeoutId);
      if (controller) {
        inFlight.delete(controller);
        pollControllers.delete(controller);
      }
    }
  }

  // ---------- overview ----------
  function renderHeader(o) {
    const pills = [h('span', { class: 'chip plain', text: o.live ? '实盘账本' : '模拟账本' })];
    if (o.reconcile_only) pills.push(chip('warning', '仅对账只读模式'));
    if (o.running) pills.push(chip('good', '常驻进程运行中'));
    else if (o.heartbeat_ms) pills.push(chip('critical', '常驻进程未运行，心跳 ' + ago(o.now - o.heartbeat_ms)));
    else pills.push(chip('critical', '常驻进程未运行'));
    if (o.emergency) pills.push(chip('critical', '紧急停止'));
    else if (o.paused) pills.push(chip('warning', '已暂停新开仓'));
    // Only the manual switches. The daily risk budget has its own meter, which can still refuse.
    else pills.push(chip('good', '未暂停开仓'));
    if (o.reorg) pills.push(chip('critical', '链重组停机'));
    if (o.pending) pills.push(chip('warning', '有未决订单'));
    const gaps = o.exit_gaps && typeof o.exit_gaps === 'object' ? Object.keys(o.exit_gaps).length : 0;
    if (gaps) pills.push(chip('warning', gaps + ' 个持仓退出差额待核对'));
    const sources = o.sources || {};
    const locks = Object.keys(sources).filter((k) => k.startsWith('lock:') && sources[k] === true);
    if (locks.length) pills.push(chip('serious', locks.length + ' 个市场已冻结'));
    const down = Object.keys(sources).filter((k) => k.startsWith('health:') && sources[k] === false);
    if (down.length) pills.push(chip('critical', down.length + ' 个数据源异常'));
    put('pills', ...pills);
    $('act-pause').disabled = !!(o.paused || o.emergency);
    $('act-emergency').disabled = !!o.emergency;
    $('act-resume').hidden = !!o.live;
    $('resume-note').hidden = !o.live;
    // The server refuses to resume while a reorg or an unknown order waits for review.
    const blocked = !!(o.reorg || o.pending);
    $('act-resume').disabled = !(o.paused || o.emergency) || blocked;
    $('act-resume').title = o.reorg
      ? '链重组停机中，先在服务器上执行 recover'
      : o.pending ? '有订单还没有结果，核对完才能恢复' : '';
  }

  function value(id, text, unit) {
    put(id, text, unit ? h('span', { class: 'unit', text: unit }) : null);
  }
  // Pure SVG equity curve (zero external libraries, strict CSP safe).
  function equityChart(points) {
    if (!points || !points.length) return h('p', { class: 'empty', text: '还没有已结算的场次' });
    const ns = 'http://www.w3.org/2000/svg';
    const el = (tag, attrs) => {
      const node = document.createElementNS(ns, tag);
      for (const [k, v] of Object.entries(attrs || {})) node.setAttribute(k, String(v));
      return node;
    };
    const W = 520;
    const H = 170;
    const pad = { l: 48, r: 14, t: 14, b: 22 };
    const vals = [0, ...points.map((p) => Number(p.cum) || 0)];
    let lo = Math.min(...vals);
    let hi = Math.max(...vals);
    if (hi === lo) {
      hi += 1;
      lo -= 1;
    }
    const span = hi - lo;
    const xAt = (i) => pad.l + (points.length === 1 ? (W - pad.l - pad.r) / 2 : (i / (points.length - 1)) * (W - pad.l - pad.r));
    const yAt = (v) => pad.t + ((hi - v) / span) * (H - pad.t - pad.b);
    const svg = el('svg', { class: 'equity-svg', viewBox: `0 0 ${W} ${H}`, role: 'img', 'aria-label': '资金收益曲线' });
    const zeroY = yAt(0);
    for (const v of [hi, 0, lo]) {
      const y = yAt(v);
      svg.append(el('line', { x1: pad.l, x2: W - pad.r, y1: y, y2: y, class: v === 0 ? 'equity-zero' : 'equity-grid' }));
      const label = el('text', { x: pad.l - 6, y: y + 4, 'text-anchor': 'end', class: 'equity-label' });
      label.textContent = (v > 0 ? '+' : '') + num(v, 1);
      svg.append(label);
    }
    const coords = points.map((p, i) => [xAt(i), yAt(Number(p.cum) || 0)]);
    const lastCum = Number(points[points.length - 1].cum) || 0;
    const tone = lastCum > 0 ? ' pos' : lastCum < 0 ? ' neg' : '';
    if (coords.length > 1) {
      const lineD = coords.map(([x, y], i) => (i ? 'L' : 'M') + x.toFixed(1) + ' ' + y.toFixed(1)).join(' ');
      const areaD = lineD + ` L${coords[coords.length - 1][0].toFixed(1)} ${zeroY.toFixed(1)} L${coords[0][0].toFixed(1)} ${zeroY.toFixed(1)} Z`;
      svg.append(el('path', { d: areaD, class: 'equity-area' + tone }));
      svg.append(el('path', { d: lineD, class: 'equity-line' + tone }));
    }
    const dotStep = Math.max(1, Math.ceil(points.length / 40));
    points.forEach((p, i) => {
      if (i % dotStep !== 0 && i !== points.length - 1) return;
      const [cx, cy] = coords[i];
      const dot = el('circle', { cx: cx.toFixed(1), cy: cy.toFixed(1), r: i === points.length - 1 ? 4 : 3, class: 'equity-dot' + tone, tabindex: '0' });
      tip(dot, '累计 ' + signed(p.cum_text), '市场 ' + p.market + '（' + p.window + '）· 本期 ' + signed(p.pnl_text) + (p.drawdown > 0 ? ' · 回撤 ' + usd(p.drawdown) : ''));
      svg.append(dot);
    });
    const firstLbl = el('text', { x: pad.l, y: H - 4, class: 'equity-label' });
    firstLbl.textContent = points[0].window || '';
    const lastLbl = el('text', { x: W - pad.r, y: H - 4, 'text-anchor': 'end', class: 'equity-label' });
    lastLbl.textContent = points[points.length - 1].window || '';
    svg.append(firstLbl, lastLbl);
    return svg;
  }
  function roiText(r) {
    if (!r || r.roi === null || r.roi === undefined) return '—';
    return (r.roi > 0 ? '+' : '') + num(r.roi, 1) + '%';
  }
  function pnlBadge(r) {
    if (!r || !r.settled) return '—';
    const cls = String(r.pnl).startsWith('+') ? 'pnl-pos' : String(r.pnl).startsWith('-') ? 'pnl-neg' : null;
    return h('strong', { class: cls, text: signed(r.pnl) });
  }
  function sortPerfRows(rows, st) {
    const dir = st.dir;
    const key = st.key;
    const mul = dir === 'asc' ? 1 : -1;
    return [...rows].sort((a, b) => {
      if (key === 'name') {
        const na = String(a.name || a.leader || '');
        const nb = String(b.name || b.leader || '');
        return mul * na.localeCompare(nb);
      }
      if (key === 'follow') return mul * (Number(!!a.follow) - Number(!!b.follow));
      if (key === 'rounds') return cmpOptNum(a.rounds, b.rounds, dir);
      if (key === 'wins') return cmpOptNum(a.wins, b.wins, dir);
      if (key === 'losses') return cmpOptNum(a.losses, b.losses, dir);
      if (key === 'rate') return cmpOptNum(a.win_rate, b.win_rate, dir) || cmpOptNum(a.rounds, b.rounds, 'desc');
      if (key === 'pnl') return cmpOptDec(a.settled ? a.pnl : null, b.settled ? b.pnl : null, dir);
      if (key === 'roi') return cmpOptNum(a.roi, b.roi, dir);
      if (key === 'cost') return cmpOptDec(a.cost, b.cost, dir);
      if (key === 'bet') return cmpOptNum(a.last_bet_ms || null, b.last_bet_ms || null, dir);
      return 0;
    });
  }
  function drawOverviewRank() {
    if (!lastPerf || !lastPerf.rankings) return;
    const rows = sortPerfRows(lastPerf.rankings[rankWindow] || [], overviewRankSort);
    for (const b of document.querySelectorAll('[data-rank]')) {
      const on = b.dataset.rank === rankWindow;
      b.className = 'mini' + (on ? ' primary' : '');
      b.setAttribute('aria-pressed', String(on));
    }
    const followLbl = live ? '实盘跟单' : '模拟跟单';
    put('o-rank', table([
      { label: '钱包', sortKey: 'name', cell: (r) => who(r.leader, r.name) },
      { label: '状态', sortKey: 'follow', cell: (r) => (r.follow ? chip('good', followLbl) : h('span', { class: 'muted', text: '已停跟' })) },
      { label: '场次（赢/输）', num: true, sortKey: 'rounds', cell: (r) => (r.settled ? num(r.rounds, 0) + '（' + num(r.wins, 0) + '/' + num(r.losses, 0) + '）' : num(r.rounds, 0)) },
      { label: '我的胜率', num: true, sortKey: 'rate', cell: rate },
      { label: '我的盈亏', num: true, sortKey: 'pnl', cell: pnlBadge },
      { label: 'ROI', num: true, sortKey: 'roi', cell: roiText },
      { label: '买入花费', num: true, sortKey: 'cost', cell: (r) => usd(r.cost) },
      { label: '最近投注', sortKey: 'bet', cell: lastBetCell },
    ], rows, {
      empty: '该时段暂无跟单记录',
      sort: {
        key: overviewRankSort.key,
        dir: overviewRankSort.dir,
        onSort: (k) => {
          toggleSortState(overviewRankSort, k, k === 'name' ? 'asc' : 'desc');
          drawOverviewRank();
        },
      },
    }));
  }
  function renderOverview(o) {
    live = !!o.live;
    renderHeader(o);
    const p = o.portfolio;
    const L = o.limits;
    const m = o.metrics;
    const perf = o.performance || {};
    const tdy = perf.today || {};
    const all = perf.overall || {};
    const st = perf.stats || {};
    $('k-cash-label').textContent = o.live ? '可用余额' : '策略现金';
    const availCash = o.available_cash !== null && o.available_cash !== undefined
      ? o.available_cash
      : (o.live && o.execution_cash !== null && o.execution_cash !== undefined ? o.execution_cash : p.cash);
    cashNow = availCash;
    value('k-cash', num(cents(availCash)), 'U');
    if (o.live) {
      const cashParts = [];
      if (o.cash_dirty) {
        cashParts.push('链上快照 ' + (o.execution_cash != null ? usd(o.execution_cash) : '—') + '（成交同步中）');
      } else {
        cashParts.push('链上余额已同步');
      }
      if (Number(perf.unredeemed) > 0) cashParts.push('待兑付约 ' + usd(perf.unredeemed));
      $('k-cash-sub').textContent = cashParts.join(' · ');
    } else {
      $('k-cash-sub').textContent = '策略本金 ' + usd(L.cash);
    }
    value('k-pnl-today', tdy.settled ? signed(tdy.pnl) : '—');
    $('k-pnl-today-sub').textContent = tdy.rounds ? '赢 ' + num(tdy.wins, 0) + ' 输 ' + num(tdy.losses, 0) + '，胜率 ' + rate(tdy) : '今天暂无下单';
    value('k-pnl-all', all.settled ? signed(all.pnl) : '—');
    const ret = perf.return_pct !== null && perf.return_pct !== undefined ? '，收益率 ' + (perf.return_pct > 0 ? '+' : '') + num(perf.return_pct, 1) + '%' : '';
    $('k-pnl-all-sub').textContent = all.rounds ? all.rounds + ' 期，胜率 ' + rate(all) + ret : '暂无已结算场次';
    value('k-dd', all.settled ? usd(st.max_drawdown) : '—');
    const payoffText = st.payoff_ratio !== null && st.payoff_ratio !== undefined
      ? ' · 盈亏比 ' + num(st.payoff_ratio, 2) + '（均赢 ' + usd(st.avg_win) + ' / 均亏 ' + usd(st.avg_loss) + '）'
      : '';
    $('k-dd-sub').textContent = all.settled
      ? '最大连胜 ' + num(st.max_win_streak, 0) + ' · 最大连亏 ' + num(st.max_loss_streak, 0) + payoffText
      : '';
    value('k-loss', num(cents(p.loss)), 'U');
    $('k-loss-sub').textContent = '北京时间当日，已实现部分';
    const openMarkets = p.open_markets !== undefined ? p.open_markets : p.open;
    value('k-open', openMarkets + ' / ' + L.max_markets, '个');
    const subPos = p.open > openMarkets ? '（共 ' + p.open + ' 个独立子仓位）' : '';
    $('k-open-sub').textContent = '持仓成本 ' + usd(p.open_basis) + subPos + '，已平仓 ' + p.closed + ' 个';
    value('k-orders', num(m.orders, 0), '笔');
    $('k-orders-sub').textContent = m.pending_orders !== undefined
      ? '未决 ' + num(m.pending_orders, 0) + '，已撤/部分 ' + num(m.cancelled_orders || 0, 0) + '，失败 ' + num(m.failed, 0)
      : '未完成 ' + m.incomplete + '，失败 ' + m.failed;

    renderHedges('o-hedges', o.hedges || []);
    renderCapitalBreakdown(o);
    renderShadowRequotes(o);

    if (changed('overview-perf', perf)) {
      lastPerf = perf;
      const pts = st.points || [];
      const settledTotal = st.settled_rounds ?? pts.length;
      $('o-curve-sub').textContent = settledTotal
        ? '已结算 ' + num(settledTotal, 0) + ' 期累计盈亏' + (settledTotal > pts.length ? '（曲线抽样 ' + pts.length + ' 点）' : '')
        : '';
      put('o-curve', equityChart(pts));
      drawOverviewRank();
    }

    // can_open: today's realized loss + open position cost + pending buy hold stays under the limit (BUG 16).
    const cbOverview = o.capital_breakdown || {};
    const pendingHold = Number(cbOverview.pending_buy_hold || 0);
    const used = Number(p.loss) + Number(p.open_basis) + pendingHold;
    const limit = Number(L.loss);
    const share = limit > 0 ? used / limit : 0;
    // A new order also has to fit: once less than one order is left, warn early.
    const tight = limit - used < Number(L.max_order);
    const level = share >= 1 ? 'critical' : share >= 0.7 || tight ? 'warning' : null;
    const meter = $('risk-meter');
    meter.className = 'meter' + (level ? ' s-' + level : '');
    meter.setAttribute('aria-valuemax', String(limit));
    meter.setAttribute('aria-valuenow', String(Math.min(used, limit)));
    $('risk-fill').style.width = Math.min(100, share * 100) + '%';
    const holdPart = pendingHold > 0 ? '，在途买入预占 ' + usd(pendingHold) : '';
    put('risk-text', '已用 ', h('strong', { text: usd(used) }), ' / 上限 ' + usd(L.loss) + '（' + num(share * 100, 1) + '%）。当日已实现亏损 ' + usd(p.loss) + '，持仓成本 ' + usd(p.open_basis) + holdPart + '。剩余 ' + usd(Math.max(0, limit - used)) + '。');
    put('risk-state', level === 'critical' ? chip('critical', '已到上限，新开仓会被拒绝')
      : level === 'warning' ? chip('warning', '接近上限') : chip('good', '额度充足'));

    // The total loss limit does not end with the day, so it has its own line.
    const T = L.total_loss;
    $('risk-total').hidden = !T;
    if (T) {
      const left = Math.max(0, Number(T.left) - Number(p.open_basis) - pendingHold);
      put('risk-total', '累计亏损 ', h('strong', { text: usd(T.lost) }), ' / 上限 ' + usd(T.limit) + '，' + minute(T.since) + ' 起算'
        + (Number(T.net) > 0 ? '，目前净赚 ' + usd(T.net) : '') + '。还能开 ' + usd(left) + '。',
      T.stopped ? chip('critical', '已用完，开仓已暂停') : left < Number(L.max_order) ? chip('warning', '接近上限') : null);
    }

    const capWarn = (o.capital_breakdown && Array.isArray(o.capital_breakdown.risk_warnings)) ? o.capital_breakdown.risk_warnings : [];
    const warnBox = $('o-risk-warnings');
    if (warnBox) {
      if (capWarn.length) {
        warnBox.hidden = false;
        warnBox.replaceChildren(...capWarn.map((msg) => h('div', { class: 'warn-item', text: '⚠️ ' + msg })));
      } else {
        warnBox.hidden = true;
        warnBox.replaceChildren();
      }
    }

    renderReasons(m);
    renderLatency(o);
    renderSources(o);
    renderRuntime(o);
    renderLimits(o);
  }

  function renderCapitalBreakdown(o) {
    const card = $('o-capital-card');
    if (!card) return;
    const cb = o.capital_breakdown;
    if (!cb || typeof cb !== 'object') {
      card.hidden = true;
      return;
    }
    card.hidden = false;
    const subParts = [];
    if (cb.daily_loss_to_cash_ratio !== null && cb.daily_loss_to_cash_ratio !== undefined) {
      subParts.push('日亏上限/可用余额 = ' + num(cb.daily_loss_to_cash_ratio, 2) + ' 倍');
    }
    if (cb.cash_dirty) subParts.push('成交同步中');
    $('o-capital-sub').textContent = subParts.join(' · ') || '与 Telegram /balance 同源口径';
    const unreal = cb.unrealized_pnl !== null && cb.unrealized_pnl !== undefined
      ? signed(cb.unrealized_pnl) + (cb.unrealized_stale ? '（盘口超 60 秒）' : '')
      : '—（' + (cb.unrealized_note || '缺少最新买盘报价') + '）';
    const holdText = Number(cb.pending_buy_hold || 0) > 0
      ? usd(cb.pending_buy_hold) + '（本金 ' + usd(cb.pending_buy_principal) + ' + 费率预占 ' + usd(cb.max_fee_hold) + '）'
      : '0 U';
    const nextText = (cb.global_next_executable_buy != null && cb.global_next_executable_buy !== cb.next_executable_buy)
      ? usd(cb.next_executable_buy) + '（全局默认 ' + usd(cb.global_next_executable_buy) + '，含单钱包规则）'
      : usd(cb.next_executable_buy);
    const rows = [
      ['确认余额', usd(cb.confirmed_cash)],
      ['在途买入预占', holdText],
      ['真实可用余额', h('strong', { text: usd(cb.available_cash) })],
      ['当前持仓成本', usd(cb.open_position_cost)],
      ['待兑付赢单', Number(cb.unredeemed_payout || 0) > 0 ? usd(cb.unredeemed_payout) : '0 U'],
      ['未实现盈亏', unreal],
      ['今日 / 累计已实现', (cb.realized_pnl_today != null ? signed(cb.realized_pnl_today) : '—') + ' / ' + (cb.realized_pnl_total != null ? signed(cb.realized_pnl_total) : '—')],
      ['下一单最高可执行', h('strong', { text: nextText })],
    ];
    if (cb.partial_realized_pnl && cb.partial_realized_pnl !== '0') {
      rows.push(['部分平仓已实现', signed(cb.partial_realized_pnl)]);
    }
    if (cb.unexplained_cash_delta && cb.unexplained_cash_delta !== '0') {
      rows.push(['未归因现金变动', signed(cb.unexplained_cash_delta) + '（非赢单兑付）']);
    }
    if (Number(cb.unattributed_shares_count || 0) > 0) {
      rows.push(['未归因链上份额', num(cb.unattributed_shares_count, 0) + ' 个持仓（不计入策略仓位）']);
    }
    kv('o-capital-detail', rows);
  }

  function renderShadowRequotes(o) {
    const card = $('o-shadow-card');
    if (!card) return;
    const list = Array.isArray(o.shadow_requotes) ? o.shadow_requotes : [];
    if (!list.length) {
      card.hidden = true;
      return;
    }
    card.hidden = false;
    const wouldFill = list.filter((x) => x.final_status === 'WOULD_FILL').length;
    const expired = list.filter((x) => x.final_status === 'EXPIRED' || x.final_status === 'CANCELLED').length;
    const watching = list.filter((x) => x.final_status === 'WATCHING').length;
    $('o-shadow-sub').textContent = '共 ' + list.length + ' 条：假设可成 ' + wouldFill + ' · 观察中 ' + watching + ' · 超窗未成 ' + expired;
    put('o-shadow-table', table([
      { label: '记录时间', cell: (r) => when(r.started_ms) },
      { label: '市场', cell: (r) => r.market },
      { label: '方向', cell: (r) => '买' + (DIR[r.dir] || r.dir) },
      {
        label: '影子结论',
        cell: (r) => {
          if (r.final_status === 'WOULD_FILL') return chip('good', '假设可成交');
          if (r.final_status === 'EXPIRED' || r.final_status === 'CANCELLED') return chip('neutral', '超窗未满足');
          return chip('warning', '观察中');
        },
      },
      { label: '限价', num: true, cell: (r) => num(r.limit, 4) },
      { label: '最优卖一', num: true, cell: (r) => (r.best_seen_ask ? num(r.best_seen_ask, 4) : '—') },
      { label: '说明', wrap: true, cell: (r) => r.note || r.venue_reason || '—' },
    ], [...list].reverse().slice(0, 20)));
  }

  function hedgeLeadersList(list) {
    const out = [];
    for (const [idx, item] of (list || []).entries()) {
      if (idx) out.push('、');
      out.push(who(item.address, item.name));
    }
    return out.length ? out : ['—'];
  }
  function renderHedges(id, hedges) {
    const box = $(id);
    if (!box) return;
    if (!Array.isArray(hedges) || !hedges.length) {
      box.hidden = true;
      box.replaceChildren();
      return;
    }
    const anyLoss = hedges.some((x) => x.guaranteed_loss);
    box.className = 'card hedge-card' + (anyLoss ? ' loss' : '');
    box.hidden = false;
    const items = hedges.map((x) => h('div', { class: 'hedge-item' },
      h('div', { class: 'hedge-head' },
        h('strong', { text: '市场 ' + x.market + '（对冲配对 ' + num(x.paired_qty, 4) + ' 份 · 合并总成本 ' + usd(x.total_cost) + '）' }),
        x.guaranteed_loss ? chip('critical', '双边结算均预计亏损') : chip('warning', '存在反向持仓')),
      h('div', null, '买涨：', ...hedgeLeadersList(x.up_leaders), ' · ' + num(x.up_qty, 4) + ' 份（成本 ' + usd(x.up_cost) + '）'),
      h('div', null, '买跌：', ...hedgeLeadersList(x.down_leaders), ' · ' + num(x.down_qty, 4) + ' 份（成本 ' + usd(x.down_cost) + '）'),
      h('div', { class: 'small' },
        '估算结算盈亏：若涨胜 ', h('strong', { text: signed(x.if_up_wins) }),
        ' ｜ 若跌胜 ', h('strong', { text: signed(x.if_down_wins) }),
        x.guaranteed_loss ? '（合并成本高于任一方向兑付，仅供参考，不自动干预独立跟单）' : '（仅作成本提示，各钱包仍独立执行）')));
    box.replaceChildren(
      h('div', { class: 'card-head' },
        h('h2', { text: '反向持仓成本提醒（' + hedges.length + ' 个市场）' }),
        chip(anyLoss ? 'critical' : 'warning', '仅提醒 · 不干预跟单')),
      h('div', { class: 'hedge-list' }, ...items),
    );
  }

  function renderReasons(m) {
    if (!changed('reasons', [m.reasons, m.samples])) return;
    const entries = Object.entries(m.reasons || {}).sort((a, b) => b[1] - a[1]);
    const total = entries.reduce((s, [, n]) => s + n, 0);
    $('reasons-sub').textContent = total ? '最近 ' + num(m.samples, 0) + ' 条决策，按次数排序' : '';
    if (!total) {
      put('reasons-chart', h('p', { class: 'empty', text: '还没有决策记录' }));
      put('reasons-table', h('p', { class: 'empty', text: '还没有决策记录' }));
      return;
    }
    const TOP = 8;
    const rows = entries.slice(0, TOP).map(([k, n]) => ({ name: reasonLabel(k), n, other: false }));
    if (entries.length > TOP) {
      const rest = entries.slice(TOP).reduce((s, [, n]) => s + n, 0);
      rows.push({ name: '其他 ' + (entries.length - TOP) + ' 类', n: rest, other: true });
    }
    const max = Math.max(...rows.map((r) => r.n));
    const pct = (n) => num((n / total) * 100, 1) + '%';
    put('reasons-chart', ...rows.map((r) => {
      const bar = h('div', { class: 'bar' + (r.other ? ' other' : '') });
      bar.style.width = Math.max(0.5, (r.n / max) * 82) + '%';
      const row = h('div', { class: 'bar-row', tabindex: '0', 'aria-label': r.name + '：' + r.n + ' 次，占 ' + pct(r.n) },
        h('span', { class: 'bar-name', text: r.name }),
        h('span', { class: 'bar-lane' }, bar, h('span', { class: 'bar-value', text: num(r.n, 0) })));
      tip(row, num(r.n, 0) + ' 次', r.name + '，占 ' + pct(r.n));
      return row;
    }));
    put('reasons-table', table([
      { label: '原因', cell: (r) => r.name },
      { label: '次数', num: true, cell: (r) => num(r.n, 0) },
      { label: '占比', num: true, cell: (r) => pct(r.n) },
    ], entries.map(([k, n]) => ({ name: reasonLabel(k), n }))));
  }

  function renderLatency(o) {
    const m = o.metrics;
    const cells = (v) => [0, 1, 2].map((i) => (Array.isArray(v) ? num(v[i], 0) : '—'));
    const rows = [
      ['链上出块到观察（秒，向上取整）', m.source_seconds_upper],
      ['决策耗时（微秒）', m.decision_us],
      [o.live ? '提交交易所（微秒）' : '模拟提交（微秒）', o.live ? m.venue_submit_us : m.paper_submit_us],
      [o.live ? '交易所确认（微秒）' : '模拟成交确认（微秒）', o.live ? m.venue_confirmation_us : m.paper_confirmation_us],
    ];
    put('latency', table([
      { label: '指标', cell: (r) => r[0] },
      { label: 'P50', num: true, cell: (r) => cells(r[1])[0] },
      { label: 'P95', num: true, cell: (r) => cells(r[1])[1] },
      { label: 'P99', num: true, cell: (r) => cells(r[1])[2] },
    ], rows));
  }

  function renderSources(o) {
    const items = [];
    const heldSet = new Set(Array.isArray(o.held_locks) ? o.held_locks : []);
    for (const [k, v] of Object.entries(o.sources || {}).sort()) {
      if (k.startsWith('health:')) {
        const name = k.slice(7);
        const why = typeof o.sources['why:' + name] === 'string' ? '：' + o.sources['why:' + name] : '';
        const brief = o.sources['brief:' + name];
        const back = typeof brief === 'number' && brief > 0 ? '（今日短暂中断 ' + brief + ' 次，已自动恢复）' : '';
        // The record of the chain is read as ever when it is behind, and its reason says so.
        const down = name === '链上记录' && why ? name + why.slice(1) : name + ' 不可用' + why;
        items.push(h('li', null, v === true ? chip('good', name + ' 正常' + back) : chip('critical', down)));
      } else if (k.startsWith('lock:') && v === true) {
        const mid = k.slice(5);
        items.push(h('li', null, heldSet.has(mid)
          ? chip('critical', '市场 ' + mid + ' 已冻结（有未平仓/在途单）')
          : chip('serious', '市场 ' + mid + ' 已冻结')));
      }
    }
    if (o.ws_degraded && typeof o.ws_degraded === 'object') {
      for (const [host, why] of Object.entries(o.ws_degraded)) {
        items.push(h('li', null, chip('warning', 'WSS ' + host + ' 异常（其余节点仍在运行）：' + why)));
      }
    }
    if (Number(o.ended_locks) > 0) {
      items.push(h('li', null, h('span', { class: 'chip plain', text: '已结束市场历史冻结 ' + num(o.ended_locks, 0) + ' 个（不影响新市场）' })));
    }
    if (!items.length) {
      items.push(h('li', { class: 'muted', text: o.feed === 'network' ? '数据源尚未报告状态' : '离线模式，没有连接外部数据源' }));
    }
    put('sources', ...items);

    const panel = $('locks-panel');
    const lm = o.locked_markets;
    if (panel && lm && lm.counts && lm.counts.total > 0) {
      panel.hidden = false;
      const c = lm.counts;
      $('locks-summary').textContent = '冻结市场四分类（共 ' + num(c.total, 0) + ' 个：在途单 ' + num(c.pending_orders, 0)
        + ' · 持仓 ' + num(c.held_positions, 0) + ' · 当前拦截 ' + num(c.active_blocking, 0)
        + ' · 已结束历史 ' + num(c.ended_historical, 0) + '）';
      const buckets = [
        ['有在途订单（最高优先级）', lm.pending_orders || [], 'critical'],
        ['有未结清持仓', lm.held_positions || [], 'serious'],
        ['当前交易中拦截新单', lm.active_blocking || [], 'warning'],
        ['已结束历史市场（不影响新市场）', lm.ended_historical || [], 'neutral'],
      ];
      const nodes = [];
      for (const [title, list, tone] of buckets) {
        if (!list.length) continue;
        nodes.push(h('div', { class: 'locks-bucket' },
          h('h3', null, chip(tone, title + ' · ' + list.length)),
          table([
            { label: '市场', cell: (r) => r.market },
            { label: '冻结原因', wrap: true, cell: (r) => r.reason || '原因未记录' },
            { label: '时间', cell: (r) => (r.locked_ms ? when(r.locked_ms) : '—') },
            { label: '处理建议', wrap: true, cell: (r) => r.advice || '—' },
          ], list)));
      }
      put('locks-body', ...nodes);
    } else if (panel) {
      panel.hidden = true;
    }
  }

  function delivery(d) {
    const names = { sent: '已发送', preview: '仅预览', queued: '排队中', failed: '失败' };
    const parts = Object.entries(d || {}).map(([k, n]) => (names[k] || k) + ' ' + n);
    return parts.length ? parts.join('，') : '无';
  }
  // The ledger keeps the confirmed head as {height, hash, time}.
  function blockText(head) {
    const height = head && typeof head === 'object' ? head.height : head;
    if (typeof height !== 'number') return null;
    return String(height) + (head && head.time > 0 ? '（' + when(head.time) + '）' : '');
  }
  function renderRuntime(o) {
    const poly = o.poly_followed || o.poly_watched
      ? '，Poly 账号跟单 ' + o.poly_followed + ' 个、只观察 ' + o.poly_watched + ' 个' : '';
    const pairs = [
      ['账本', (o.live ? '实盘' : '模拟') + (o.exchange_compiled ? '，已编入交易组件' : '，未编入交易组件')],
      ['数据源', { offline: '离线', network: '联网' }[o.feed] || '尚未运行'],
      ['心跳', o.heartbeat ? o.heartbeat + '（' + ago(o.now - o.heartbeat_ms) + '）' : '无'],
      ['最新确认区块', blockText(o.head) || '—'],
      ['Telegram', (o.telegram === 'enabled' ? '已启用发送' : '仅预览') + '；投递 ' + delivery(o.delivery)],
      ['观察范围', '初始钱包 ' + o.wallets + '，跟单账号 ' + o.signals + (o.follow_auto ? '（新关联账号自动跟单）' : '') + '，图谱账号 ' + o.accounts + '，待复核 ' + o.candidates + poly],
    ];
    if (o.live) {
      pairs.push(['执行钱包', address(o.executor)]);
      pairs.push(['钱包与资金', (o.wallet_ready ? '钱包已就绪' : '钱包未就绪') + '，' + (o.funds_ready ? '资金已就绪' : '资金未就绪')]);
    }
    if (o.db_health && typeof o.db_health === 'object') {
      const dh = o.db_health;
      const mb = ((dh.size_bytes || 0) / (1024 * 1024)).toFixed(2);
      const freeMb = ((dh.free_bytes || 0) / (1024 * 1024)).toFixed(2);
      const tb = dh.tables || {};
      const gr = dh.growth || {};
      pairs.push(['SQLite 体积', mb + ' MB（空闲页 ' + freeMb + ' MB，模式 ' + (dh.journal_mode || '—') + '，快照保留 ' + (dh.retention_days || 7) + ' 天）']);
      pairs.push(['核心表行数', '决策 ' + num(tb.decisions, 0) + ' · 订单 ' + num(tb.intents, 0) + ' · 盘口 ' + num(tb.books, 0) + ' · 原始 ' + num(tb.raw, 0) + ' · 诊断 ' + num(tb.diag_kv, 0)]);
      pairs.push(['24h 写入增量', '盘口 +' + num(gr.books_24h, 0) + '（1h +' + num(gr.books_1h, 0) + '）· 决策 +' + num(gr.decisions_24h, 0)]);
      const lp = dh.last_prune;
      pairs.push(['最近定期清理', lp && lp.time_ms ? when(lp.time_ms) + '（盘口 ' + num(lp.books, 0) + ' / 帧 ' + num(lp.market_frames, 0) + ' / 噪声 ' + num(lp.raw_noise, 0) + '）' : '尚未触发（每小时自动执行）']);
    }
    kv('runtime', pairs);
  }
  // The money limits in force. The console can change them: limits.risk holds them as the
  // server takes them back, limits.configured as the config or risk file sets them.
  let limitsView = null;
  // The cash the bot can spend, as the overview last showed it.
  let cashNow = null;
  // A decimal as the server prints it: "007.50" is "7.5".
  function norm(v) {
    const [whole, frac = ''] = String(v).trim().split('.');
    const w = whole.replace(/^0+(?=\d)/, '');
    const f = frac.replace(/0+$/, '');
    return f ? w + '.' + f : w;
  }
  const SIZING_MODE_CN = {
    target_cash: '按目标买入金额比例',
    target_shares: '按目标成交份额比例',
    balance: '按自身可用余额比例',
    target_net_position: '按目标实时净持仓比例',
  };
  const COPY_MODE_TEXT = {
    single_leader: '单地址先到先跟',
    independent: '多地址独立跟单',
    quorum: '多钱包同向确认',
  };
  const copyModeLabel = (m, conf) => {
    const mode = m || 'single_leader';
    if (mode === 'quorum') return COPY_MODE_TEXT.quorum + '（需 ' + (conf || 2) + ' 个账号同向）';
    return COPY_MODE_TEXT[mode] || mode;
  };
  // Why the bot itself did not send an order. Its code is only for the program.
  const heldBack = (o) => (o.cancel_source === 'PREFLIGHT' && o.error_message) || '';
  // Whether its state says so already.
  const stateSaysWhy = (o) => String(o.terminal_reason_cn || '').includes(heldBack(o));
  const sizeText = (r) => {
    if (Number(r.ratio) > 0) {
      const modeLabel = r.sizingMode === 'target_net_position'
        ? '按目标实时净持仓比例'
        : r.sizingMode === 'target_shares'
          ? '按目标成交份额比例'
          : r.sizingMode === 'balance'
            ? '按自身可用余额比例'
            : '按目标买入额比例';
      return modeLabel + ' ' + formatRatioPct(r.ratio) + '，不超过单笔上限';
    }
    return '固定 ' + usd(r.fixed);
  };
  function renderLimits(o) {
    const L = o.limits;
    const R = L.risk;
    const F = L.configured;
    // Spaced the way Chinese text sets a Latin word.
    const file = o.live ? '风控文件' : ' config.json ';
    limitsView = { R, L, live: !!o.live, editable: !!L.editable, cash: o.portfolio.cash, wallet: o.execution_cash };
    // A value set on the console shows the configured one next to it.
    const was = (same, text) => (same ? null : h('span', { class: 'was', text: file.trimStart() + '里是 ' + text }));
    const differs = (k) => norm(R[k]) !== norm(F[k]);
    const streakParts = [];
    if (L.max_loss_streak > 0) streakParts.push('全局连亏 ' + L.max_loss_streak + ' 期自动暂停');
    if (L.wallet_loss_streak > 0) {
      streakParts.push('单钱包连亏 ' + L.wallet_loss_streak + ' 期冷却 ' + (L.wallet_cooldown_mins || 30) + ' 分钟');
    }
    const st = L.streaks || {};
    if (st.global_losses > 0) streakParts.push('当前连亏 ' + st.global_losses + ' 期');
    const copyMode = L.copy_mode || R.copyMode || 'single_leader';
    const copyModeCell = copyMode === 'independent'
      ? [chip('good', COPY_MODE_TEXT.independent), ' 各钱包独立建仓、跟卖与计盈亏，共享总余额与全局总上限']
      : copyMode === 'quorum'
        ? [chip('warning', copyModeLabel(copyMode, L.confirmations)), ' 同向才开仓']
        : [COPY_MODE_TEXT.single_leader, was((R.copyMode || 'single_leader') === (F.copyMode || 'single_leader'), COPY_MODE_TEXT[F.copyMode || 'single_leader'] || '单地址先到先跟')];
    const confirmNote = L.confirmations > 1 ? '；仍需 ' + L.confirmations + ' 个账号同向确认与风控检查' : '；仍受风控与限价约束';
    const triggerCell = L.instant_follow
      ? [chip('good', '即时跟单'), ' 跳过 ' + num(L.window_ms / 1000, 1) + ' 秒满 ' + usd(L.trigger) + ' 门槛' + confirmNote]
      : '单账号 ' + num(L.window_ms / 1000, 1) + ' 秒内主动买入累计 ' + usd(L.trigger);
    const balPct = Number(L.max_balance_pct || 0);
    const chasePct = Number(L.max_chase_pct || 0);
    const maxOrderExtra = balPct > 0 ? '（且 ≤ 余额 ' + norm((balPct * 100).toFixed(2)) + '%）' : '';
    const chaseExtra = chasePct > 0 ? '，相对上限 +' + norm((chasePct * 100).toFixed(2)) + '%' : '';
    const execParts = [];
    execParts.push(L.exact_tick_recovery ? '单笔精确跳档还原开' : '精确跳档还原关');
    if (L.dynamic_shrink) {
      execParts.push('动态缩单（≥ ' + norm((Number(L.min_fill_ratio || 0.95) * 100).toFixed(2)) + '%）');
    } else {
      execParts.push('缩单关闭');
    }
    if (Number(L.limit_wait_ms || 0) > 0) {
      execParts.push('限价短等 ' + L.limit_wait_ms + ' ms');
    } else {
      execParts.push('限价短等关闭');
    }
    if (L.requote_on_zero_fill) {
      execParts.push(o.live ? '零成交影子重报实验开（只读）' : '零成交模拟重报开');
    }
    if (L.adds !== 'off') {
      const g = [];
      if (Number(L.add_min_interval_ms || 0) > 0) g.push('间隔≥' + L.add_min_interval_ms + 'ms');
      if (Number(L.add_max_order || 0) > 0) g.push('单次≤' + usd(L.add_max_order));
      if (L.add_no_raise_avg_cost) g.push('不抬高均价');
      if (Number(L.add_cutoff_ms || 0) > 0) g.push('收盘前' + Math.round(L.add_cutoff_ms / 1000) + 's禁加');
      execParts.push((L.adds === 'unlimited' ? '同向加仓不限次数' : '同向加仓 ≤ ' + L.max_adds + ' 次')
        + (g.length ? '（' + g.join('，') + '）' : '') + (L.adds_note || ''));
    } else {
      execParts.push('同向加仓关闭' + (L.adds_note || ''));
    }
    if (L.follow_maker_buys) {
      execParts.push('跟被动挂单开');
    } else {
      execParts.push('仅跟主动买入');
    }
    if (L.ioc_buys) execParts.push('实盘买单可部分成交（IOC）');
    if (L.final_sooner) execParts.push('确认加快开（按链上最终确认）');
    // Without nodes of its own it listens to none.
    const aheadLacks = L.ahead_nodes === 0 ? '，但没配置 AHEAD_WSS，没有在运行' : '';
    if (L.ahead_buys) execParts.push('提前下单开（买入没上链就跟）' + aheadLacks);
    else if (L.ahead_watch) execParts.push('提前看开（只记录）' + aheadLacks);
    let preRoundText;
    if (L.allow_pre_round === false) {
      preRoundText = '禁止盘前开仓（仅正式开盘后买入，不影响跟卖）';
    } else {
      const pr = [];
      if (Number(L.pre_round_secs || 0) > 0) pr.push('开盘前 ' + L.pre_round_secs + ' 秒内');
      if (Number(L.pre_round_max_order || 0) > 0) pr.push('单笔 ≤ ' + usd(L.pre_round_max_order));
      if (L.pre_round_allow_add === false) pr.push('盘前禁加仓');
      preRoundText = pr.length ? '允许（' + pr.join('，') + '）' : '允许（按交易所开盘时间）';
    }
    const netParts = [];
    if ((L.sizing_mode || R.sizingMode) === 'target_net_position' || L.catchup_enabled || L.catchup_use_current_limit || L.auto_sync_in_flight === false || L.small_fill_accumulate || L.allow_manual_takeover) {
      netParts.push(L.net_continuous_add === false ? '连续加仓关' : '连续加仓开');
      netParts.push(L.catchup_enabled
        ? '漏单补齐开（' + Math.round(Number(L.catchup_max_age_ms || 30000) / 1000) + 's' + (Number(L.catchup_max_order || 0) > 0 ? '，上限 ' + usd(L.catchup_max_order) : '') + '）'
        : '漏单补齐关');
      netParts.push(L.catchup_use_current_limit ? '补齐按当前价开' : '补齐按旧限价');
      netParts.push(L.auto_sync_in_flight === false ? '确认后自动补单关' : '确认后自动补单开');
      if (L.small_fill_accumulate) netParts.push('小额合并开');
      if (L.allow_manual_takeover) netParts.push('允许手动接管');
      if (Number(L.net_deviation_alert_bps || 0) > 0) netParts.push('偏离提醒 ≥ ' + norm((Number(L.net_deviation_alert_bps) / 100).toFixed(2)) + '%');
    }
    const pairs = [
      ['跟单模式', copyModeCell],
      o.live
        ? ['可用资金', '执行钱包全部可用（' + usd(o.execution_cash) + '，自动同步）']
        : ['策略本金', [usd(L.cash), was(!differs('capital'), usd(F.capital))]],
      ['下单金额', [sizeText(R), was(sizeText(R) === sizeText(F), sizeText(F))]],
      ['单笔上限', [usd(L.max_order) + maxOrderExtra, was(!differs('maxOrder'), usd(F.maxOrder))]],
      ['每期累计买入', [usd(L.max_market), was(!differs('maxMarket'), usd(F.maxMarket))]],
      ['同时持仓市场', [L.max_markets + ' 个', was(R.maxMarkets === F.maxMarkets, F.maxMarkets + ' 个')]],
      ['亏损与持仓成本上限', [usd(L.loss) + '（北京时间当日）', was(!differs('loss'), usd(F.loss))]],
      ['累计亏损上限', L.total_loss ? usd(L.total_loss.limit) + '（' + minute(L.total_loss.since) + ' 起算）' : '未设置（可在下方修改）'],
      ['触发', triggerCell],
      ['同向确认', copyMode === 'independent' ? '独立分仓（单钱包触发）' : L.confirmations + ' 个账号'],
      ['追价与最高买价', '固定追价 +' + num(L.chase, 4) + chaseExtra + '，最高 ' + num(L.max_price, 4)],
      ['盘口执行保护', execParts.join(' · ')],
      ...(netParts.length ? [['净持仓同步选项', netParts.join(' · ')]] : []),
      ['盘前开仓', preRoundText],
      ['连亏保护', streakParts.length ? streakParts.join('；') : '未开启（可在下方修改）'],
      ['收盘前停止开仓', num(L.cutoff_ms / 1000, 1) + ' 秒'],
    ];
    kv('limits', pairs);
    const restart = o.live ? '改风控文件后执行 sudo bash live.sh start' : '改 config.json 后重启模拟盘';
    $('limits-note').textContent = L.editable
      ? '跟单模式、按目标实时净持仓比例、漏单补齐、补齐按当前价、确认后自动补单、跟被动挂单、小额合并、金额风控、比例模式、余额占比上限、最高买价、固定追价、相对追价上限、单笔精确跳档还原、动态缩单（10%–100%）、限价短等、零成交影子重报实验、同向加仓护栏、盘前开仓开关、即时跟单和连亏保护均可在线调整（也支持 Telegram 私信点“跟单开关”或发 /switches、/catchup、/catchup_price、/autosync、/maker、/mode、/ratio 5% 50 net、/tracking、/gaps、/fixed、/chase、/instant），保存后从下一笔决策起生效。另有四个开关只能私信 Telegram 机器人改：/ioc 买单类型、/final 提早确认、/ahead 提前看、/aheadbuy 提前下单，当前状态见上面的“盘口执行保护”，没写就是关着（默认）。其余几项' + restart + '。在服务器上改了' + file + '里这些项中的任何一项再重启，全部以文件为准。'
      : '机器人换上新版本后，才能在这里在线调整风控参数（' + (o.live ? '实盘：sudo bash live.sh start' : '重启模拟盘') + '）。';
    const editing = !$('limits-form').hidden;
    $('limits-edit').hidden = !L.editable || editing;
    $('limits-instant').hidden = !L.editable || editing;
    $('limits-instant').textContent = L.instant_follow ? '关闭即时跟单' : '开启即时跟单';
    $('limits-instant').className = L.instant_follow ? '' : 'primary';
    if (editing && !L.editable) closeLimits(false);
  }

  // ---------- money limits form ----------
  const FIELDS = [
    { key: 'capital', id: 'f-capital', name: '策略本金' },
    { key: 'fixed', id: 'f-fixed', name: '每单金额' },
    { key: 'ratio', id: 'f-ratio', name: '比例' },
    { key: 'maxOrder', id: 'f-max-order', name: '单笔上限' },
    { key: 'maxMarket', id: 'f-max-market', name: '每期累计买入' },
    { key: 'maxMarkets', id: 'f-max-markets', name: '同时持仓市场', count: true },
    { key: 'loss', id: 'f-loss', name: '亏损上限' },
  ];
  const AMOUNT = /^\d{1,7}(\.\d{1,18})?$/;
  const COUNT = /^\d{1,4}$/;
  // The limits in force when the form opened. A change made meanwhile is refused.
  let editBase = null;
  function limitsError(text) {
    $('limits-error').textContent = text || '';
    $('limits-error').hidden = !text;
  }
  function showCopyMode() {
    const cm = $('f-copy-mode').value;
    $('row-confirmations').hidden = cm !== 'quorum';
    if (cm === 'quorum' && (!Number($('f-confirmations').value) || Number($('f-confirmations').value) < 2)) {
      $('f-confirmations').value = '2';
    }
  }
  function showCatchup() {
    const isNet = $('f-mode').value === 'target_net_position';
    const on = isNet && $('f-catchup-enabled') && $('f-catchup-enabled').value === 'on';
    if ($('row-catchup-max-age')) $('row-catchup-max-age').hidden = !on;
    if ($('row-catchup-max-order')) $('row-catchup-max-order').hidden = !on;
  }
  function showMode() {
    const mode = $('f-mode').value;
    const ratio = mode !== 'fixed';
    const isNet = mode === 'target_net_position';
    $('row-fixed').hidden = ratio;
    $('row-ratio').hidden = !ratio;
    if (isNet && !(Number($('f-ratio').value.replace(/[%％]+$/, '')) > 0)) {
      $('f-ratio').value = '5';
    } else if (ratio && Number($('f-ratio').value.replace(/[%％]+$/, '')) === 0) {
      $('f-ratio').value = '';
    }
    for (const id of [
      'net-pos-note', 'row-net-continuous-add', 'row-catchup-enabled',
      'row-catchup-cur-limit', 'row-auto-sync-in-flight',
      'row-small-fill-accum', 'row-allow-takeover', 'row-net-dev-alert',
    ]) {
      if ($(id)) $(id).hidden = !isNet;
    }
    showCatchup();
    showAddGuards();
  }
  function showShrink() {
    $('row-min-fill-ratio').hidden = $('f-dynamic-shrink').value !== 'on';
  }
  // What the form as it stands does about adding: 'off', 'limited' or 'unlimited'.
  function formAdds() {
    const isNet = $('f-mode').value === 'target_net_position';
    if (isNet && $('f-net-continuous-add').value === 'off') return 'off';
    if (Number($('f-max-adds').value) > 0) return 'limited';
    return isNet ? 'unlimited' : 'off';
  }
  function showAddGuards() {
    const adds = formAdds();
    const isNet = $('f-mode').value === 'target_net_position';
    $('add-limit-now').textContent = !isNet ? '' : adds === 'unlimited'
      ? '现在这样填：不限次数加仓。要禁止加仓，请把「净持仓连续加仓」选成关闭。'
      : adds === 'off' ? '现在这样填：禁止加仓（「净持仓连续加仓」是关着的，这里填几次都不起作用）。' : '';
    const on = adds !== 'off';
    $('row-add-min-interval').hidden = !on;
    $('row-add-max-order').hidden = !on;
    $('row-add-no-raise').hidden = !on;
    $('row-add-cutoff').hidden = !on;
  }
  function showPreRound() {
    const on = $('f-allow-pre-round').value !== 'off';
    $('row-pre-round-secs').hidden = !on;
    $('row-pre-round-max-order').hidden = !on;
    $('row-pre-round-allow-add').hidden = !on;
  }
  function showTriggerMode() {
    const instant = $('f-trigger-mode').value === 'instant';
    $('row-trigger').hidden = instant;
    $('row-window').hidden = instant;
  }
  function formatWindowSec(msVal) {
    const n = Number(msVal) || 0;
    return n % 1000 === 0 ? String(n / 1000) : norm((n / 1000).toFixed(3));
  }
  function openLimits() {
    if (!limitsView || !limitsView.editable) return;
    const v = limitsView;
    editBase = v.R;
    $('f-copy-mode').value = v.R.copyMode || v.L.copy_mode || 'single_leader';
    $('f-confirmations').value = String(v.R.confirmations || Math.max(2, Number(v.L.confirmations || 2)));
    for (const f of FIELDS) {
      if (f.key === 'ratio') {
        $(f.id).value = Number(v.R.ratio) > 0 ? decimalToPctInput(v.R.ratio) : '';
      } else {
        $(f.id).value = String(v.R[f.key]);
      }
      $(f.id).removeAttribute('aria-invalid');
    }
    $('f-total-loss').value = String(v.R.totalLoss || 0);
    $('f-max-balance-pct').value = Number(v.R.maxBalancePct || 0) > 0 ? decimalToPctInput(v.R.maxBalancePct) : '0';
    $('f-max-chase-pct').value = Number(v.R.maxChasePct || 0) > 0 ? decimalToPctInput(v.R.maxChasePct) : '0';
    $('f-exact-tick').value = v.R.exactTickRecovery ? 'on' : 'off';
    $('f-dynamic-shrink').value = v.R.dynamicShrink ? 'on' : 'off';
    $('f-min-fill-ratio').value = decimalToPctInput(v.R.minFillRatio !== undefined ? v.R.minFillRatio : (v.L.min_fill_ratio || '0.95')) || '95';
    $('f-limit-wait-ms').value = String(v.R.limitWaitMs || 0);
    $('f-requote-zero').value = v.R.requoteOnZeroFill ? 'on' : 'off';
    $('f-max-adds').value = String(v.R.maxAdds || 0);
    $('f-add-min-interval').value = String(v.R.addMinIntervalMs || 0);
    $('f-add-max-order').value = String(v.R.addMaxOrder !== undefined ? v.R.addMaxOrder : '0');
    $('f-add-no-raise').value = v.R.addNoRaiseAvgCost ? 'on' : 'off';
    $('f-add-cutoff').value = String(Math.round(Number(v.R.addCutoffMs || 0) / 1000));
    $('f-allow-pre-round').value = v.R.allowPreRound === false ? 'off' : 'on';
    $('f-pre-round-secs').value = String(v.R.preRoundSecs || 0);
    $('f-pre-round-max-order').value = String(v.R.preRoundMaxOrder !== undefined ? v.R.preRoundMaxOrder : '0');
    $('f-pre-round-allow-add').value = v.R.preRoundAllowAdd === false ? 'off' : 'on';
    if ($('f-net-continuous-add')) $('f-net-continuous-add').value = v.R.netContinuousAdd === false ? 'off' : 'on';
    if ($('f-catchup-enabled')) $('f-catchup-enabled').value = v.R.catchupEnabled ? 'on' : 'off';
    if ($('f-catchup-max-age')) {
      const ms = Number(v.R.catchupMaxAgeMs || v.L.catchup_max_age_ms || 30000);
      $('f-catchup-max-age').value = String(Math.max(1, Math.round(ms / 1000)));
    }
    if ($('f-catchup-max-order')) $('f-catchup-max-order').value = String(v.R.catchupMaxOrder !== undefined ? v.R.catchupMaxOrder : '0');
    if ($('f-catchup-cur-limit')) $('f-catchup-cur-limit').value = v.R.catchupUseCurrentLimit ? 'on' : 'off';
    if ($('f-auto-sync-in-flight')) $('f-auto-sync-in-flight').value = v.R.autoSyncInFlight === false ? 'off' : 'on';
    if ($('f-small-fill-accum')) $('f-small-fill-accum').value = v.R.smallFillAccumulate ? 'on' : 'off';
    if ($('f-allow-takeover')) $('f-allow-takeover').value = v.R.allowManualTakeover ? 'on' : 'off';
    if ($('f-net-dev-alert')) {
      const bps = Number(v.R.netDeviationAlertBps || 0);
      $('f-net-dev-alert').value = bps > 0 ? norm((bps / 100).toFixed(2)) : '0';
    }
    $('f-max-price').value = String(v.R.maxPrice !== undefined ? v.R.maxPrice : v.L.max_price);
    $('f-chase').value = String(v.R.chase !== undefined ? v.R.chase : v.L.chase);
    $('f-trigger-mode').value = v.R.instantFollow ? 'instant' : 'threshold';
    if ($('f-follow-maker-buys')) $('f-follow-maker-buys').value = v.R.followMakerBuys ? 'on' : 'off';
    $('f-trigger').value = String(v.R.trigger !== undefined ? v.R.trigger : v.L.trigger);
    editWindowMs = v.R.windowMs !== undefined ? Number(v.R.windowMs) : Number(v.L.window_ms);
    $('f-window-sec').value = formatWindowSec(editWindowMs);
    $('f-max-loss-streak').value = String(v.R.maxLossStreak || 0);
    $('f-wallet-loss-streak').value = String(v.R.walletLossStreak || 0);
    $('f-wallet-cooldown-mins').value = String(v.R.walletCooldownMins || 0);
    for (const id of [
      'f-confirmations', 'f-total-loss', 'f-max-balance-pct', 'f-max-chase-pct', 'f-min-fill-ratio', 'f-limit-wait-ms',
      'f-max-adds', 'f-add-min-interval', 'f-add-max-order', 'f-add-cutoff',
      'f-pre-round-secs', 'f-pre-round-max-order',
      'f-catchup-max-age', 'f-catchup-max-order', 'f-net-dev-alert',
      'f-max-price', 'f-chase', 'f-trigger', 'f-window-sec', 'f-max-loss-streak',
      'f-wallet-loss-streak', 'f-wallet-cooldown-mins',
    ]) {
      if ($(id)) $(id).removeAttribute('aria-invalid');
    }
    $('row-capital').hidden = v.live;
    $('f-mode').value = Number(v.R.ratio) > 0 ? (v.R.sizingMode || 'target_cash') : 'fixed';
    showCopyMode();
    showMode();
    showShrink();
    showAddGuards();
    showPreRound();
    showTriggerMode();
    limitsError('');
    $('limits-form-sub').textContent = v.live
      ? '执行钱包可用余额 ' + usd(v.wallet) + '（全部可用，自动同步）。保存前会先列出改动，确认后才生效。'
      : '现在策略现金 ' + usd(v.cash) + '。保存前会先列出改动，确认后才生效。';
    $('limits-form').hidden = false;
    $('limits-edit').hidden = true;
    $('limits-instant').hidden = true;
    $('f-copy-mode').focus();
  }
  function closeLimits(focus = true) {
    $('limits-form').hidden = true;
    editBase = null;
    editWindowMs = null;
    limitsError('');
    const show = !!(limitsView && limitsView.editable);
    $('limits-edit').hidden = !show;
    $('limits-instant').hidden = !show;
    if (focus && !$('limits-edit').hidden) $('limits-edit').focus();
  }
  // The form as the server takes it, or null after marking what cannot be read.
  function readLimits() {
    const copyMode = $('f-copy-mode').value || 'single_leader';
    const mode = $('f-mode').value;
    const ratio = mode !== 'fixed';
    const isNet = mode === 'target_net_position';
    const instant = $('f-trigger-mode').value === 'instant';
    const exactTickOn = $('f-exact-tick').value === 'on';
    const shrinkOn = $('f-dynamic-shrink').value === 'on';
    const requoteOn = $('f-requote-zero').value === 'on';
    const isLive = !!(limitsView && limitsView.live);
    const L = (limitsView && limitsView.L) || {};
    const out = {};
    const bad = [];
    if (copyMode !== 'single_leader') out.copyMode = copyMode;
    if (copyMode === 'quorum') {
      const cf = $('f-confirmations');
      const ct = cf.value.trim();
      const cn = Number(ct);
      if (!COUNT.test(ct) || cn < 2 || cn > 10) {
        cf.setAttribute('aria-invalid', 'true');
        bad.push('同向确认人数');
      } else {
        cf.removeAttribute('aria-invalid');
        out.confirmations = cn;
      }
    } else if (copyMode === 'single_leader') {
      if (editBase.copyMode === 'quorum') {
        out.confirmations = 1;
      } else if (editBase.confirmations !== undefined && editBase.confirmations !== null) {
        out.confirmations = editBase.confirmations;
      }
    }
    for (const f of FIELDS) {
      if (f.key === 'capital' && isLive) {
        out.capital = String(editBase.capital);
        continue;
      }
      const input = $(f.id);
      let text = input.value.trim();
      if (f.key === 'ratio') {
        if (!ratio) {
          input.removeAttribute('aria-invalid');
          out.ratio = '0';
          continue;
        }
        const p = parseRatioInput(text);
        if (!p.ok) {
          input.setAttribute('aria-invalid', 'true');
          limitsError(p.error);
          return null;
        }
        input.removeAttribute('aria-invalid');
        out.ratio = p.value;
        continue;
      }
      if (f.key === 'fixed' && ratio) text = String(editBase.fixed);
      const ok = (f.count ? COUNT : AMOUNT).test(text);
      if (ok) input.removeAttribute('aria-invalid');
      else input.setAttribute('aria-invalid', 'true');
      if (!ok) bad.push(f.name);
      else out[f.key] = f.count ? Number(text) : norm(text);
    }
    {
      const tl = $('f-total-loss');
      const tlt = tl.value.trim() || '0';
      if (!AMOUNT.test(tlt)) {
        tl.setAttribute('aria-invalid', 'true');
        bad.push('累计亏损上限');
      } else {
        tl.removeAttribute('aria-invalid');
        const tv = norm(tlt);
        if (Number(tv) > 0) out.totalLoss = tv;
      }
    }
    // BUG 02: when saving global fixed mode, preserve non-TargetNetPosition sizingMode
    // so per-wallet ratio rules inheriting TargetShares/Balance never drift;
    // reset TargetNetPosition back to target_cash so rollback to fixed mode is never blocked.
    if (ratio) {
      if (mode !== 'target_cash') out.sizingMode = mode;
    } else if (
      editBase &&
      editBase.sizingMode &&
      editBase.sizingMode !== 'target_cash' &&
      editBase.sizingMode !== 'target_net_position'
    ) {
      out.sizingMode = editBase.sizingMode;
    }
    if (isNet) {
      if ($('f-net-continuous-add') && $('f-net-continuous-add').value === 'off') {
        out.netContinuousAdd = false;
      }
      if ($('f-catchup-enabled') && $('f-catchup-enabled').value === 'on') {
        out.catchupEnabled = true;
        const ca = $('f-catchup-max-age');
        const cat = ca.value.trim() || '30';
        if (!COUNT.test(cat) || Number(cat) < 1 || Number(cat) > 300) {
          ca.setAttribute('aria-invalid', 'true');
          bad.push('漏单补齐有效期');
        } else {
          ca.removeAttribute('aria-invalid');
          out.catchupMaxAgeMs = Number(cat) * 1000;
        }
        const co = $('f-catchup-max-order');
        const cot = co.value.trim() || '0';
        if (!AMOUNT.test(cot)) {
          co.setAttribute('aria-invalid', 'true');
          bad.push('单次补齐上限');
        } else {
          co.removeAttribute('aria-invalid');
          const cv = norm(cot);
          if (Number(cv) > 0) out.catchupMaxOrder = cv;
        }
      } else if (editBase) {
        if (Number(editBase.catchupMaxAgeMs || 0) > 0) out.catchupMaxAgeMs = Number(editBase.catchupMaxAgeMs);
        if (editBase.catchupMaxOrder && Number(editBase.catchupMaxOrder) > 0) out.catchupMaxOrder = String(editBase.catchupMaxOrder);
      }
      if ($('f-catchup-cur-limit') && $('f-catchup-cur-limit').value === 'on') {
        out.catchupUseCurrentLimit = true;
      }
      if ($('f-auto-sync-in-flight') && $('f-auto-sync-in-flight').value === 'off') {
        out.autoSyncInFlight = false;
      }
      if ($('f-small-fill-accum') && $('f-small-fill-accum').value === 'on') {
        out.smallFillAccumulate = true;
      }
      if ($('f-allow-takeover') && $('f-allow-takeover').value === 'on') {
        out.allowManualTakeover = true;
      }
      const nd = $('f-net-dev-alert');
      if (nd) {
        const ndt = nd.value.trim() || '0';
        if (!AMOUNT.test(ndt) || Number(ndt) > 100) {
          nd.setAttribute('aria-invalid', 'true');
          bad.push('持仓偏离提醒阈值');
        } else {
          nd.removeAttribute('aria-invalid');
          const bps = Math.round(Number(ndt) * 100);
          if (bps > 0) out.netDeviationAlertBps = bps;
        }
      }
    } else if (editBase) {
      // Preserve net-position settings when editing other sizing modes.
      if (editBase.catchupEnabled) out.catchupEnabled = true;
      if (Number(editBase.catchupMaxAgeMs || 0) > 0) out.catchupMaxAgeMs = Number(editBase.catchupMaxAgeMs);
      if (editBase.catchupMaxOrder && Number(editBase.catchupMaxOrder) > 0) out.catchupMaxOrder = String(editBase.catchupMaxOrder);
      if (editBase.catchupUseCurrentLimit) out.catchupUseCurrentLimit = true;
      if (editBase.autoSyncInFlight === false) out.autoSyncInFlight = false;
      if (editBase.netContinuousAdd === false) out.netContinuousAdd = false;
      if (editBase.smallFillAccumulate) out.smallFillAccumulate = true;
      if (editBase.allowManualTakeover) out.allowManualTakeover = true;
      if (Number(editBase.netDeviationAlertBps || 0) > 0) out.netDeviationAlertBps = Number(editBase.netDeviationAlertBps);
    }
    if (instant) out.instantFollow = true;
    if ($('f-follow-maker-buys') && $('f-follow-maker-buys').value === 'on') {
      out.followMakerBuys = true;
    }
    // The form has no input for the order type of a live buy: Telegram's /ioc sets it, and a
    // save here keeps it as it is.
    if (editBase && editBase.iocBuys) out.iocBuys = true;
    // Nor one for how the bot's own orders and wallet count as confirmed: /final sets that.
    if (editBase && editBase.finalSooner) out.finalSooner = true;
    // Nor one for recording what the nodes push ahead of the chain: /ahead sets that.
    if (editBase && editBase.aheadWatch) out.aheadWatch = true;
    // Nor one for buying with a buy that is pushed ahead of the chain: /aheadbuy sets that.
    if (editBase && editBase.aheadBuys) out.aheadBuys = true;
    const readPctZeroOpt = (id, label, key) => {
      const inp = $(id);
      const p = parseOptPctInput(inp.value, label, 0, 100);
      if (!p.ok) {
        inp.setAttribute('aria-invalid', 'true');
        bad.push(label);
        return;
      }
      inp.removeAttribute('aria-invalid');
      if (Number(p.value) > 0) out[key] = p.value;
    };
    readPctZeroOpt('f-max-balance-pct', '单笔余额占比上限', 'maxBalancePct');
    readPctZeroOpt('f-max-chase-pct', '相对追价上限', 'maxChasePct');
    if (exactTickOn) out.exactTickRecovery = true;
    if (shrinkOn) {
      out.dynamicShrink = true;
      const mfr = $('f-min-fill-ratio');
      const p = parseOptPctInput(mfr.value.trim() || '95', '缩单最低比例', 10, 100);
      if (!p.ok) {
        mfr.setAttribute('aria-invalid', 'true');
        bad.push('缩单最低比例');
      } else {
        mfr.removeAttribute('aria-invalid');
        if (p.value !== '0.95') out.minFillRatio = p.value;
      }
    }
    {
      const lw = $('f-limit-wait-ms');
      const wt = lw.value.trim() || '0';
      if (!COUNT.test(wt) || Number(wt) > 2000) {
        lw.setAttribute('aria-invalid', 'true');
        bad.push('限价回落短等');
      } else {
        lw.removeAttribute('aria-invalid');
        const n = Number(wt);
        if (n > 0) out.limitWaitMs = n;
      }
    }
    if (requoteOn) out.requoteOnZeroFill = true;
    {
      const ma = $('f-max-adds');
      const at = ma.value.trim() || '0';
      if (!COUNT.test(at) || Number(at) > 10) {
        ma.setAttribute('aria-invalid', 'true');
        bad.push('同地址同向加仓上限');
      } else {
        ma.removeAttribute('aria-invalid');
        const n = Number(at);
        if (n > 0) out.maxAdds = n;
        if (formAdds() !== 'off') {
          const mi = $('f-add-min-interval');
          const mit = mi.value.trim() || '0';
          if (!/^\d{1,6}$/.test(mit) || Number(mit) > 300000) {
            mi.setAttribute('aria-invalid', 'true');
            bad.push('加仓最小间隔');
          } else {
            mi.removeAttribute('aria-invalid');
            if (Number(mit) > 0) out.addMinIntervalMs = Number(mit);
          }
          const amo = $('f-add-max-order');
          const amot = amo.value.trim() || '0';
          if (!AMOUNT.test(amot)) {
            amo.setAttribute('aria-invalid', 'true');
            bad.push('单次加仓上限');
          } else {
            amo.removeAttribute('aria-invalid');
            const v = norm(amot);
            if (Number(v) > 0) out.addMaxOrder = v;
          }
          if ($('f-add-no-raise').value === 'on') out.addNoRaiseAvgCost = true;
          const ac = $('f-add-cutoff');
          const act = ac.value.trim() || '0';
          if (!COUNT.test(act) || Number(act) > 300) {
            ac.setAttribute('aria-invalid', 'true');
            bad.push('收盘前禁止加仓');
          } else {
            ac.removeAttribute('aria-invalid');
            if (Number(act) > 0) out.addCutoffMs = Number(act) * 1000;
          }
        } else if (editBase) {
          // BUG 03: when adding is off (rows hidden), preserve prior add-on guardrail settings
          // instead of silently clearing them.
          if (Number(editBase.addMinIntervalMs || 0) > 0) out.addMinIntervalMs = Number(editBase.addMinIntervalMs);
          if (editBase.addMaxOrder && Number(editBase.addMaxOrder) > 0) out.addMaxOrder = String(editBase.addMaxOrder);
          if (editBase.addNoRaiseAvgCost) out.addNoRaiseAvgCost = true;
          if (Number(editBase.addCutoffMs || 0) > 0) out.addCutoffMs = Number(editBase.addCutoffMs);
        }
      }
    }
    {
      const allowPre = $('f-allow-pre-round').value !== 'off';
      if (!allowPre) {
        out.allowPreRound = false;
        if (editBase) {
          if (Number(editBase.preRoundSecs || 0) > 0) out.preRoundSecs = Number(editBase.preRoundSecs);
          if (editBase.preRoundMaxOrder && Number(editBase.preRoundMaxOrder) > 0) out.preRoundMaxOrder = String(editBase.preRoundMaxOrder);
          if (editBase.preRoundAllowAdd === false) out.preRoundAllowAdd = false;
        }
      } else {
        const ps = $('f-pre-round-secs');
        const pst = ps.value.trim() || '0';
        if (!COUNT.test(pst) || Number(pst) > 3600) {
          ps.setAttribute('aria-invalid', 'true');
          bad.push('盘前开仓窗口');
        } else {
          ps.removeAttribute('aria-invalid');
          if (Number(pst) > 0) out.preRoundSecs = Number(pst);
        }
        const pm = $('f-pre-round-max-order');
        const pmt = pm.value.trim() || '0';
        if (!AMOUNT.test(pmt)) {
          pm.setAttribute('aria-invalid', 'true');
          bad.push('盘前单笔上限');
        } else {
          pm.removeAttribute('aria-invalid');
          const pv = norm(pmt);
          if (Number(pv) > 0) out.preRoundMaxOrder = pv;
        }
        if ($('f-pre-round-allow-add').value === 'off') out.preRoundAllowAdd = false;
      }
    }
    const readDecOpt = (id, label, key, defVal) => {
      const inp = $(id);
      const t = inp.value.trim();
      if (!AMOUNT.test(t)) {
        inp.setAttribute('aria-invalid', 'true');
        bad.push(label);
        return;
      }
      inp.removeAttribute('aria-invalid');
      const v = norm(t);
      if (editBase[key] !== undefined || v !== norm(defVal)) out[key] = v;
    };
    readDecOpt('f-max-price', '最高买价', 'maxPrice', L.max_price);
    readDecOpt('f-chase', '固定追价', 'chase', L.chase);
    if (instant) {
      if (editBase.trigger !== undefined) out.trigger = editBase.trigger;
      if (editBase.windowMs !== undefined) out.windowMs = editBase.windowMs;
    } else {
      readDecOpt('f-trigger', '触发门槛', 'trigger', L.trigger);
      const winInp = $('f-window-sec');
      const winTxt = winInp.value.trim();
      const unchangedMs = editWindowMs !== null && winTxt === formatWindowSec(editWindowMs);
      const msVal = unchangedMs ? editWindowMs : Math.round(Number(winTxt) * 1000);
      if (!AMOUNT.test(winTxt) || !Number.isFinite(msVal) || msVal < 1000 || msVal >= 300000) {
        winInp.setAttribute('aria-invalid', 'true');
        bad.push('触发窗口');
      } else {
        winInp.removeAttribute('aria-invalid');
        if (editBase.windowMs !== undefined || msVal !== Number(L.window_ms)) out.windowMs = msVal;
      }
    }
    for (const [id, label, key] of [
      ['f-max-loss-streak', '全局连亏暂停', 'maxLossStreak'],
      ['f-wallet-loss-streak', '单钱包连亏冷却', 'walletLossStreak'],
      ['f-wallet-cooldown-mins', '单钱包冷却时间', 'walletCooldownMins'],
    ]) {
      const inp = $(id);
      const t = inp.value.trim() || '0';
      if (!COUNT.test(t)) {
        inp.setAttribute('aria-invalid', 'true');
        bad.push(label);
      } else {
        inp.removeAttribute('aria-invalid');
        const n = Number(t);
        if (n > 0) out[key] = n;
      }
    }
    if (bad.length) {
      limitsError(bad.join('、') + '：请填写有效数字（固定追价是 0 到 1 之间的价格，余额占比、相对追价 0–100%，同向确认 2–10，缩单最低 10–100%，短等 0–2000 毫秒，加仓 0–10 次，加仓间隔 0–300000 毫秒，补齐有效期 1–300 秒，偏离 0–100%，窗口 1–299 秒）');
      return null;
    }
    return out;
  }
  async function toggleInstantFollow() {
    if (!limitsView || !limitsView.editable) return;
    const sGen = sessionGen;
    const aGen = actionGen;
    const base = limitsView.R;
    const L = limitsView.L || {};
    const isLive = limitsView.live;
    const nextOn = !base.instantFollow;
    const limits = { ...base };
    if (nextOn) limits.instantFollow = true;
    else delete limits.instantFollow;
    const btn = $('limits-instant');
    btn.disabled = true;
    try {
      const check = await api('/api/limits', 'POST', { base, limits, check: true });
      if (sGen !== sessionGen || aGen !== actionGen) return;
      const lines = [...check.changes];
      const conf = L.confirmations > 1 ? '（仍需 ' + L.confirmations + ' 个账号同向确认与风控检查）' : '（仍受最高买价与风控额度约束）';
      lines.push(nextOn
        ? '开启后：目标钱包主动买入不再等待窗口内买满门槛' + conf + '。'
        : '关闭后：恢复按时间窗口与金额门槛触发。');
      lines.push(...check.notes.map((n) => '注意：' + n));
      const ok = await confirmed({
        title: nextOn ? '开启即时跟单？' : '关闭即时跟单？',
        text: lines.join('\n') + '\n\n保存后从下一笔决策起生效，Telegram 会收到提醒。',
        ok: nextOn ? '确认开启' : '确认关闭',
        danger: isLive && nextOn,
      });
      if (!ok || sGen !== sessionGen || aGen !== actionGen) return;
      const updated = await api('/api/limits', 'POST', { base, limits });
      if (sGen !== sessionGen) return;
      controlGen += 1;
      renderOverview(updated);
      flash(nextOn ? '已开启即时跟单，下一笔决策起生效' : '已关闭即时跟单，恢复门槛触发', 'ok');
      refresh();
    } catch (err) {
      if (err instanceof AuthError) return logout('令牌已失效，请重新输入');
      if (sGen === sessionGen && aGen === actionGen) flash(err.message, 'bad');
    } finally {
      btn.disabled = false;
    }
  }
  async function saveLimits(e) {
    e.preventDefault();
    if (!editBase) return;
    const limits = readLimits();
    if (!limits) return;
    const sGen = sessionGen;
    const aGen = actionGen;
    const base = editBase;
    const isLive = !!(limitsView && limitsView.live);
    const button = $('limits-save');
    button.disabled = true;
    limitsError('');
    try {
      // The server checks and lists the change without saving it.
      const check = await api('/api/limits', 'POST', { base, limits, check: true });
      if (sGen !== sessionGen || aGen !== actionGen) return;
      const lines = [...check.changes];
      if (check.preview) {
        const pv = check.preview;
        const parts = ['实际生效每单' + (pv.ratio_mode ? '上限 ' : ' ') + usd(pv.effective_order)];
        if (pv.cash_losses !== null && pv.cash_losses !== undefined) parts.push('按当前可用余额最坏可连亏 ' + num(pv.cash_losses, 0) + ' 单');
        if (pv.cap_losses !== null && pv.cap_losses !== undefined) parts.push('按日亏损上限最多 ' + num(pv.cap_losses, 0) + ' 单');
        if (pv.streak_pause > 0) parts.push('全局连亏 ' + num(pv.streak_pause, 0) + ' 期自动暂停');
        lines.push('生效预览：' + parts.join('，'));
      }
      lines.push(...check.notes.map((n) => '注意：' + n));
      const ok = await confirmed({
        title: '修改风控？',
        text: lines.join('\n') + '\n\n保存后从机器人的下一笔决策起生效，Telegram 会收到提醒。',
        ok: '确认修改',
        danger: isLive && check.raises,
      });
      if (!ok || sGen !== sessionGen || aGen !== actionGen) return;
      const updated = await api('/api/limits', 'POST', { base, limits });
      if (sGen !== sessionGen) return;
      controlGen += 1;
      renderOverview(updated);
      closeLimits();
      flash('风控已修改，下一笔决策起生效', 'ok');
      refresh();
    } catch (err) {
      if (err instanceof AuthError) return logout('令牌已失效，请重新输入');
      if (sGen === sessionGen && aGen === actionGen) limitsError(err.message);
    } finally {
      button.disabled = false;
    }
  }
  $('limits-edit').addEventListener('click', openLimits);
  $('limits-instant').addEventListener('click', toggleInstantFollow);
  $('limits-cancel').addEventListener('click', () => closeLimits());
  $('limits-form').addEventListener('submit', saveLimits);
  $('f-copy-mode').addEventListener('change', showCopyMode);
  $('f-mode').addEventListener('change', showMode);
  if ($('f-catchup-enabled')) $('f-catchup-enabled').addEventListener('change', showCatchup);
  $('f-dynamic-shrink').addEventListener('change', showShrink);
  $('f-max-adds').addEventListener('input', showAddGuards);
  $('f-net-continuous-add').addEventListener('change', showAddGuards);
  $('f-allow-pre-round').addEventListener('change', showPreRound);
  $('f-trigger-mode').addEventListener('change', showTriggerMode);
  if ($('d-cause')) $('d-cause').addEventListener('change', drawDecisions);
  if ($('dd-close')) $('dd-close').addEventListener('click', () => $('decision-dialog').close());

  function openDecisionDialog(d) {
    const dlg = $('decision-dialog');
    const body = $('dd-body');
    if (!dlg || !body) return;
    $('dd-title').textContent = '决策诊断 · 市场 ' + d.market + ' · ' + (SIDE[d.side] || d.side) + (DIR[d.dir] || d.dir);
    const sections = [];
    let timelineText = '出块 ' + when(d.source_ms) + ' → 观察 ' + when(d.observed_ms) + ' → 决策 ' + when(d.decided_ms) + '（本地 ' + num(d.decision_us, 0) + ' μs）';
    if (d.diag && d.diag.waited_ms !== null && d.diag.waited_ms !== undefined) {
      timelineText += ' → 限价短等 ' + num(d.diag.waited_ms, 0) + ' ms';
      if (d.diag.wait_resolved_ms !== null && d.diag.wait_resolved_ms !== undefined) {
        timelineText += '（完结 ' + when(d.diag.wait_resolved_ms) + '）';
      }
    }
    const submitted = d.submitted_to_venue !== undefined ? Boolean(d.submitted_to_venue) : Boolean(d.intent);
    const submitLabel = submitted
      ? '是（' + d.intent + '）'
      : (d.intent ? '否（提交前保护拦截/作废，未发往交易所 · ' + d.intent + '）' : '否');
    const basePairs = [
      ['目标钱包', who(d.wallet, d.name)],
      ['原始结论', reasonLabel(d.reason)],
      ['细分原因', d.cause_cn ? d.cause_cn + (d.cause_code ? ' (' + d.cause_code + ')' : '') : '—'],
      ['时间线', timelineText],
      ['是否提交订单', submitLabel],
    ];
    if (d.detail) basePairs.push(['详细说明', d.detail]);
    if (d.intent_status) {
      basePairs.push(['订单终态', orderChip(d.intent_status, d.terminal_reason_cn, d.part_by_design)]);
      if (d.unsettled) basePairs.push(['没有结果的原因', d.unsettled]);
      if (heldBack(d)) {
        basePairs.push(['没有发出的原因', heldBack(d)]);
      } else {
        if (d.raw_venue_status || d.cancel_source) {
          basePairs.push(['交易所原始状态 / 来源', (d.raw_venue_status || '—') + ' / ' + (d.cancel_source || '—')]);
        }
        if (d.error_code || d.error_message) {
          basePairs.push(['交易所返回错误', (d.error_code ? '[' + d.error_code + '] ' : '') + (d.error_message || '—')]);
        }
      }
      basePairs.push(['请求 / 成交', (d.requested != null ? (d.side === 'BUY' ? usd(d.requested) : num(d.requested, 4) + ' 份') : '—')
        + ' / 成交 ' + num(d.filled_qty || 0, 4) + ' 份（' + usd(d.filled_cash || 0)
        + (Number(d.filled_fee || 0) > 0 ? '，手续费 ' + num(d.filled_fee, 4) : '') + '）']);
    }
    const baseDl = h('dl', { class: 'kv' });
    for (const [k, v] of basePairs) {
      baseDl.append(h('dt', { text: k }), h('dd', null, v instanceof Node ? v : String(v)));
    }
    sections.push(h('div', { class: 'diag-section' }, h('h3', { text: '基础与终态' }), baseDl));

    const RATIO_SRC = {
      independent: '独立比例',
      global: '继承全局',
      fixed_wallet: '单钱包固定',
      fixed_global: '全局固定',
    };
    {
      const g = (d.diag && typeof d.diag === 'object') ? d.diag : {};
      const rSrc = d.ratio_source || g.ratio_source || null;
      const gRatio = d.global_ratio ?? g.global_ratio ?? null;
      const wRatio = d.wallet_ratio ?? g.wallet_ratio ?? null;
      const eRatio = d.effective_ratio ?? g.ratio ?? null;
      const tBefore = d.net_target_before ?? g.target_before ?? null;
      const tAfter = d.net_target_after ?? g.target_after ?? null;
      const oBefore = d.net_our_before ?? g.our_before ?? null;
      const desired = d.net_desired_qty ?? g.desired_qty ?? null;
      const plannedDelta = d.net_planned_delta ?? g.planned_delta ?? null;
      const catchup = d.net_catchup_shares ?? g.catchup_shares ?? null;
      const limWhy = d.net_limit_reason || g.limit_reason || null;
      const ratioPairs = [];
      if (d.sizing) ratioPairs.push(['下单方式 / 口径', d.sizing]);
      if (eRatio != null || rSrc) {
        const effStr = eRatio != null ? formatRatioPct(eRatio) + '（' + eRatio + '）' : '固定金额';
        const srcTag = rSrc ? (RATIO_SRC[rSrc] || rSrc) : '—';
        ratioPairs.push(['生效比例与来源', effStr + ' · ' + srcTag]);
      }
      if (gRatio != null || wRatio != null) {
        ratioPairs.push(['全局 / 独立比例', (gRatio != null ? formatRatioPct(gRatio) : '未设') + ' / ' + (wRatio != null ? formatRatioPct(wRatio) : '继承全局')]);
      }
      if (d.risk_version_used) ratioPairs.push(['下单风控版本', '#' + d.risk_version_used]);
      if (tBefore != null || tAfter != null) {
        ratioPairs.push(['目标净持仓（前 → 后）', num(tBefore ?? 0, 4) + ' → ' + num(tAfter ?? 0, 4) + ' 份']);
      }
      if (oBefore != null) ratioPairs.push(['我方成交前净持仓', num(oBefore, 4) + ' 份']);
      if (desired != null) ratioPairs.push(['理想目标份额', num(desired, 4) + ' 份']);
      if (plannedDelta != null) {
        ratioPairs.push(['计划新增 / 补齐', num(plannedDelta, 4) + ' 份' + (catchup != null && Number(catchup) > 0 ? '（含补齐 ' + num(catchup, 4) + ' 份）' : '')]);
      }
      if (limWhy) ratioPairs.push(['受限原因', chip('warning', limWhy)]);
      if (ratioPairs.length) {
        const rdl = h('dl', { class: 'kv' });
        for (const [k, v] of ratioPairs) rdl.append(h('dt', { text: k }), h('dd', null, v instanceof Node ? v : String(v)));
        sections.push(h('div', { class: 'diag-section' }, h('h3', { text: '比例与持仓快照（下单时留痕）' }), rdl));
      }
    }

    if (d.diag && typeof d.diag === 'object') {
      const g = d.diag;
      const diagPairs = [];
      if (g.target_cash != null) diagPairs.push(['目标金额 / 份额', usd(g.target_cash) + ' / ' + num(g.target_qty, 4) + ' 份']);
      if (g.raw_vwap != null) {
        let vwapText = num(g.raw_vwap, 6);
        if (g.recovered_vwap != null) {
          vwapText += '（单笔精确还原 ' + num(g.recovered_vwap, 4) + (g.tick_recovery_applied ? '，已启用' : '，未启用') + '）';
        }
        diagPairs.push(['目标原始均价', vwapText]);
      }
      if (g.precision_boundary_hit) diagPairs.push(['1-wei 精度边界', chip('warning', '命中相邻档位精度边界（开启精确跳档还原可还原）')]);
      if (g.planned_budget != null) diagPairs.push(['计划预算 / 比例', usd(g.planned_budget) + (g.ratio != null ? '（× ' + formatRatioPct(g.ratio) + '）' : '')]);
      if (g.strict_limit != null) {
        diagPairs.push(['严格限价 / 最高买价', num(g.strict_limit, 6) + '（追价 +' + num(g.chase || 0, 4) + '，最高 ' + num(g.max_price || 0, 4) + '）']);
      }
      if (g.max_exec_tick != null || g.tick != null) {
        diagPairs.push(['最高可成交档位 / Tick', num(g.max_exec_tick, 4) + ' / ' + num(g.tick, 4)]);
      }
      if (g.best_ask != null || g.next_ask != null) {
        diagPairs.push(['当时卖一 / 卖二', (g.best_ask != null ? num(g.best_ask, 4) : '无') + ' / ' + (g.next_ask != null ? num(g.next_ask, 4) : '—')]);
      }
      if (g.fillable_cash != null) {
        diagPairs.push(['限价内可买 / 覆盖率', usd(g.fillable_cash) + '（' + num(g.fillable_qty || 0, 4) + ' 份，覆盖 ' + (g.coverage_pct || '—') + '）']);
      }
      if (g.book_age_ms != null || g.signal_lag_ms != null) {
        diagPairs.push(['盘口新鲜度 / 信号滞后', num(g.book_age_ms, 0) + ' ms / ' + num(g.signal_lag_ms, 0) + ' ms']);
      }
      if (diagPairs.length) {
        const dl = h('dl', { class: 'kv' });
        for (const [k, v] of diagPairs) dl.append(h('dt', { text: k }), h('dd', null, v instanceof Node ? v : String(v)));
        sections.push(h('div', { class: 'diag-section' }, h('h3', { text: '盘口与价格精度诊断' }), dl));
      }
    }

    if (d.submit_book || d.exec_timing) {
      const pairs = [];
      if (d.submit_book) {
        const sb = d.submit_book;
        pairs.push(['提交前盘口', '最优价 ' + num(sb.best_price, 4) + ' · 限价深度 ' + usd(sb.depth_cash) + ' · 盘口年龄 ' + num(sb.book_age_ms, 0) + ' ms']);
      }
      if (d.exec_timing) {
        const et = d.exec_timing;
        const at = et.sending;
        if (at) {
          // Each step from the decision on, as far as it was reached.
          const from = (ms) => (et.reserved_ms != null && ms != null ? '+' + num(ms - et.reserved_ms, 0) + ' ms' : '—');
          pairs.push(['发单步骤（从决策算起）', '防重发标记落盘 ' + from(at.marked_ms) + ' · 签名开始 ' + from(at.signing_ms)
            + ' · 签名完成 ' + from(at.signed_ms) + ' · 请求开始 ' + from(at.sent_ms) + ' · 平台答复 ' + from(at.answered_ms)
            + (at.sent_ms == null ? '，请求没有发出' : at.accepted ? '，平台已接受' : at.answered_ms == null ? '，没等到答复' : '，平台没有接受')]);
        }
        pairs.push(['执行阶段耗时', '下单 ' + (et.submit_ms != null ? num(et.submit_ms, 0) + 'ms' : '—')
          + ' · 终态 ' + (et.venue_terminal_ms != null ? num(et.venue_terminal_ms, 0) + 'ms' : '—')
          + ' · 确认 ' + (et.confirm_ms != null ? num(et.confirm_ms, 0) + 'ms' : '—')]);
      }
      const dl = h('dl', { class: 'kv' });
      for (const [k, v] of pairs) dl.append(h('dt', { text: k }), h('dd', { text: v }));
      sections.push(h('div', { class: 'diag-section' }, h('h3', { text: '提交前盘口与执行计时' }), dl));
    }

    body.replaceChildren(...sections);
    if (typeof dlg.showModal === 'function') dlg.showModal();
    else dlg.setAttribute('open', '');
  }

  // ---------- decisions ----------
  // Rows beyond the first page that a tab keeps. What is cut off can be loaded again.
  const DECISIONS_KEPT = 5000;
  function mergeDecisions(fresh) {
    if (!decisionsLoadedExtra.length) return fresh;
    const seen = new Set(fresh.map((d) => d.id));
    // A refresh brings the newest page only. When none of its rows was shown before, more
    // decisions than a page holds have come since (a tab that was in the background), and
    // the rows in between were never loaded. A list with a hole in it reads as complete,
    // so the older pages go and "load more" goes on below the new first page.
    if (!decisionRows.some((d) => seen.has(d.id))) {
      const lowest = Math.min(...fresh.map((d) => d.rowid).filter(Number.isFinite));
      decisionsLoadedExtra = [];
      decisionsMeta.hasMore = Number.isFinite(lowest);
      decisionsMeta.nextBefore = Number.isFinite(lowest) ? lowest : null;
      if (fresh.length) flash('这段时间的新决策超过一页，已回到最新一页；更早的记录请再点“加载更多历史决策”');
      return fresh;
    }
    // Newer decisions push the oldest rows out of the first page. Those rows belong between
    // it and the older pages that were loaded: without them the list had a hole there, and
    // "load more" went on below it.
    const older = [];
    for (const old of decisionRows.concat(decisionsLoadedExtra)) {
      if (!seen.has(old.id)) {
        seen.add(old.id);
        older.push(old);
      }
    }
    if (older.every((d) => Number.isFinite(d.rowid))) older.sort((a, b) => b.rowid - a.rowid);
    if (older.length > DECISIONS_KEPT) {
      older.length = DECISIONS_KEPT;
      const last = older[older.length - 1];
      if (Number.isFinite(last.rowid)) {
        decisionsMeta.hasMore = true;
        decisionsMeta.nextBefore = last.rowid;
      }
    }
    decisionsLoadedExtra = older;
    return fresh.concat(older);
  }
  function updateDecisionsMoreBar() {
    const bar = $('d-more-bar');
    if (!bar) return;
    const total = Math.max(decisionsMeta.total || 0, decisionRows.length);
    const hasMore = !!decisionsMeta.hasMore && decisionsMeta.nextBefore != null;
    bar.hidden = !hasMore && total <= 200;
    if ($('d-more-info')) {
      $('d-more-info').textContent = '已加载 ' + decisionRows.length + ' / 共 ' + total + ' 条历史决策';
    }
    if ($('d-load-more')) {
      $('d-load-more').hidden = !hasMore;
    }
  }
  function renderDecisions(list) {
    decisionRows = mergeDecisions(list);
    const select = $('d-reason');
    const current = select.value;
    const reasons = [...new Set(decisionRows.map((d) => d.reason))].sort();
    select.replaceChildren(h('option', { value: '', text: '全部' }), ...reasons.map((r) => h('option', { value: r, text: reasonLabel(r) })));
    select.value = reasons.includes(current) ? current : '';

    const causeSel = $('d-cause');
    if (causeSel) {
      const curCause = causeSel.value;
      const causes = new Map();
      for (const d of decisionRows) {
        if (d.cause_code && !causes.has(d.cause_code)) {
          causes.set(d.cause_code, d.cause_cn || d.cause_code);
        }
      }
      const opts = [...causes.entries()].sort((a, b) => a[1].localeCompare(b[1]));
      causeSel.replaceChildren(
        h('option', { value: '', text: '全部' }),
        ...opts.map(([code, cn]) => h('option', { value: code, text: cn })),
      );
      causeSel.value = causes.has(curCause) ? curCause : '';
    }
    updateDecisionsMoreBar();
    drawDecisions();
  }
  async function loadMoreDecisions() {
    if (!decisionsMeta.hasMore || decisionsMeta.nextBefore == null) return;
    const btn = $('d-load-more');
    const sGen = sessionGen;
    if (btn) {
      btn.disabled = true;
      btn.textContent = '正在加载…';
    }
    try {
      const more = await api('/api/decisions?before=' + encodeURIComponent(String(decisionsMeta.nextBefore)) + '&limit=200');
      if (sGen !== sessionGen) return;
      if (Array.isArray(more) && more.length) {
        const seen = new Set(decisionRows.map((d) => d.id));
        for (const item of more) {
          if (!seen.has(item.id)) {
            seen.add(item.id);
            decisionsLoadedExtra.push(item);
          }
        }
        renderDecisions(decisionRows.slice(0, 200));
      } else {
        decisionsMeta.hasMore = false;
        updateDecisionsMoreBar();
      }
    } catch (err) {
      if (err instanceof AuthError) return logout('令牌已失效，请重新输入');
      if (sGen === sessionGen) flash(err.message, 'bad');
    } finally {
      if (btn) {
        btn.disabled = false;
        btn.textContent = '加载更多历史决策';
      }
    }
  }
  if ($('d-load-more')) $('d-load-more').addEventListener('click', loadMoreDecisions);
  const ROUTINE_BUY_SKIP = new Set(['未首次跨线', '本波已触发过', '被动买入', '仅观察', '等待同向确认', '历史补账', '重复', '空批次', '已提前下单', '小额暂存待合并', '已达目标净持仓比例']);
  function formatExecHint(book, timing, side) {
    const parts = [];
    if (book && typeof book === 'object') {
      const lbl = side === 'SELL' ? '买一' : '卖一';
      if (book.best_price) parts.push('提交前' + lbl + ' ' + num(book.best_price, 4));
      if (book.depth_cash) parts.push('限价深度 ' + usd(book.depth_cash));
      if (book.book_age_ms !== null && book.book_age_ms !== undefined) parts.push('盘口 ' + num(book.book_age_ms, 0) + 'ms');
    }
    if (timing && typeof timing === 'object') {
      if (timing.submit_ms !== null && timing.submit_ms !== undefined) parts.push('下单 ' + num(timing.submit_ms, 0) + 'ms');
      if (timing.venue_terminal_ms !== null && timing.venue_terminal_ms !== undefined) parts.push('终态 ' + num(timing.venue_terminal_ms, 0) + 'ms');
      if (timing.confirm_ms !== null && timing.confirm_ms !== undefined) parts.push('确认 ' + num(timing.confirm_ms, 0) + 'ms');
    }
    return parts.join(' · ');
  }
  // An IOC buy takes what the book has, so a part of it is its regular end (`byDesign`).
  function orderChip(status, reasonCn, byDesign) {
    if (byDesign && status === 'PARTIAL_CANCELLED') return chip('good', '部分成交（IOC，其余没有买）');
    const label = reasonCn || (ORDER[status] ? ORDER[status][1] : (status === 'CANCELLED' ? '已撤销' : String(status || '—')));
    const kind = ORDER[status] ? ORDER[status][0] : (status === 'CANCELLED' ? 'serious' : 'neutral');
    return chip(kind, label);
  }
  function drawDecisions() {
    const reason = $('d-reason').value;
    const cause = $('d-cause') ? $('d-cause').value : '';
    const hide = $('d-history').checked;
    const missedOnly = $('d-missed').checked;
    const rawQ = $('d-search').value.trim();
    const q = (extractPolyId(rawQ) || extractWalletAddress(rawQ) || rawQ).toLowerCase();
    const rows = decisionRows.filter((d) => {
      if (reason && d.reason !== reason) return false;
      if (cause && d.cause_code !== cause) return false;
      if (hide && d.history) return false;
      if (missedOnly) {
        const orderZeroMiss = d.intent && (d.intent_status === 'CANCELLED' || d.intent_status === 'FAILED')
          && Number(d.filled_qty || 0) === 0;
        const skippedMiss = !d.intent && !ROUTINE_BUY_SKIP.has(d.reason);
        if (d.history || d.side !== 'BUY' || (!skippedMiss && !orderZeroMiss)) return false;
      }
      if (q) {
        const hit = String(d.wallet || '').toLowerCase().includes(q)
          || String(d.name || '').toLowerCase().includes(q)
          || String(d.market || '').toLowerCase().includes(q)
          || String(d.reason || '').toLowerCase().includes(q)
          || String(reasonLabel(d.reason) || '').toLowerCase().includes(q)
          || String(d.detail || '').toLowerCase().includes(q)
          || String(d.cause_cn || '').toLowerCase().includes(q)
          || String(d.cause_code || '').toLowerCase().includes(q)
          || String(d.error_code || '').toLowerCase().includes(q)
          || String(d.error_message || '').toLowerCase().includes(q)
          || String(d.terminal_reason_cn || '').toLowerCase().includes(q);
        if (!hit) return false;
      }
      return true;
    });
    const total = Math.max(decisionsMeta.total || 0, decisionRows.length);
    $('d-count').textContent = '显示 ' + rows.length + ' / 已加载 ' + decisionRows.length + ' 条（总计 ' + total + ' 条）';
    put('d-table', table([
      { label: '观察时间', cell: (d) => when(d.observed_ms) },
      { label: '账号', cell: (d) => who(d.wallet, d.name) },
      { label: '市场', cell: (d) => d.market },
      { label: '买卖', cell: (d) => SIDE[d.side] || d.side },
      { label: '方向', cell: (d) => DIR[d.dir] || d.dir },
      {
        label: '结果',
        wrap: true,
        cell: (d) => {
          const nodes = [];
          nodes.push(d.intent ? h('strong', { text: reasonLabel(d.reason) }) : reasonLabel(d.reason));
          if (d.cause_cn && !d.intent) {
            const tone = d.diag && d.diag.precision_boundary_hit ? 'warning' : 'neutral';
            nodes.push(' ', chip(tone, d.cause_cn));
          }
          if (d.is_add) nodes.push(' ', chip('neutral', '加仓'));
          if (Number(d.requote_attempt || 0) > 0) nodes.push(' ', chip('warning', '重报#' + d.requote_attempt));
          if (d.intent_status) {
            const st = orderChip(d.intent_status, d.terminal_reason_cn, d.part_by_design);
            const tip = formatExecHint(d.submit_book, d.exec_timing, d.side);
            if (tip) st.title = tip;
            nodes.push(' ', st);
          }
          const sub = [];
          if (heldBack(d)) {
            if (!stateSaysWhy(d)) sub.push('没有发出：' + heldBack(d));
          } else if (d.error_code || d.error_message) {
            sub.push('返回 ' + (d.error_code ? '[' + d.error_code + '] ' : '') + (d.error_message || ''));
          }
          if (d.detail) sub.push(d.detail);
          if (d.intent && Number(d.filled_cash || 0) > 0) sub.push('成交 ' + usd(d.filled_cash));
          if (d.exec_timing && d.exec_timing.submit_ms !== null && d.exec_timing.submit_ms !== undefined) {
            const cf = d.exec_timing.confirm_ms !== null && d.exec_timing.confirm_ms !== undefined
              ? ' / 确认 ' + num(d.exec_timing.confirm_ms, 0) + 'ms'
              : '';
            sub.push('下单 ' + num(d.exec_timing.submit_ms, 0) + 'ms' + cf);
          }
          if (sub.length) nodes.push(h('span', { class: 'muted small', text: '（' + sub.join('；') + '）' }));
          return nodes.length === 1 ? nodes[0] : h('span', null, ...nodes);
        },
      },
      { label: '出块到观察', num: true, cell: (d) => (d.history ? '历史补账' : num((d.observed_ms - d.source_ms) / 1000, 1) + ' 秒') },
      { label: '决策耗时（微秒）', num: true, cell: (d) => num(d.decision_us, 0) },
      {
        label: '订单 / 诊断',
        cell: (d) => {
          const items = [];
          if (d.intent) items.push(h('span', { class: 'mono', title: d.intent, text: short(d.intent) }));
          if (d.diag || d.intent || d.detail) {
            const btn = h('button', { type: 'button', class: 'mini', text: '详情' });
            btn.addEventListener('click', () => openDecisionDialog(d));
            if (items.length) items.push(' ');
            items.push(btn);
          }
          return items.length ? h('span', null, ...items) : '';
        },
      },
    ], rows, { empty: '没有符合条件的决策', rowClass: (d) => (d.history ? 'dim' : null) }));
  }

  // ---------- positions ----------
  const ORDER = {
    FILLED: ['good', '已成交'], PENDING: ['warning', '待成交'], UNKNOWN: ['critical', '状态未知'],
    PARTIAL_CANCELLED: ['serious', '部分成交后撤销'], FAILED: ['critical', '失败'],
  };
  function orderState(s, reasonCn, byDesign) {
    if (reasonCn || byDesign) return orderChip(s, reasonCn, byDesign);
    if (ORDER[s]) return chip(ORDER[s][0], ORDER[s][1]);
    return s === 'CANCELLED' ? '已撤销' : String(s);
  }
  function positionState(p) {
    if (p.locked) return chip('serious', '已冻结');
    if (p.exit_gap && p.open) {
      return h('span', null,
        chip('warning', '待核对退出差额 ' + num(p.exit_gap.gap_qty, 4) + ' 份'),
        h('span', { class: 'muted small', text: '（理想 ' + num(p.exit_gap.ideal_qty, 4) + '）' }));
    }
    if (p.open) return '持有';
    if (p.winner) return '已结算，' + (DIR[p.winner] || p.winner) + '方胜';
    return '已平仓';
  }
  const NET_TRACK_TONE = {
    SYNCED: 'good',
    WAITING_NEW_ROUND: 'warning',
    HAS_GAP: 'warning',
    SMALL_ACCUM: 'neutral',
    OVERBUY_NO_ADD: 'serious',
    TAKEN_OVER: 'neutral',
  };
  async function runManualTakeover(row, mode) {
    const sGen = sessionGen;
    const aGen = ++actionGen;
    try {
      const preview = await api('/api/takeover', 'POST', {
        market: row.market,
        wallet: row.wallet,
        dir: row.dir,
        mode,
        check: true,
      });
      if (sGen !== sessionGen || aGen !== actionGen) return;
      if (!preview.snapshot_token) {
        flash('缺少接管快照令牌，请刷新页面后重试', 'bad');
        return;
      }
      const lines = [
        '市场：' + preview.market + ' · ' + (preview.name || short(preview.wallet)) + '（' + (DIR[preview.dir] || preview.dir) + '）',
        '接管方式：' + preview.mode_cn + '（轮次 #' + (preview.round_id ?? 0) + '）',
        '当前目标净持仓：' + num(preview.target_qty, 4) + ' 份 · 我方策略持仓：' + num(preview.our_qty, 4) + ' 份 · 理想目标（' + preview.ratio_pct + '）：' + num(preview.desired_qty, 4) + ' 份',
      ];
      for (const w of (preview.warnings || [])) lines.push('注意：' + w);
      if (!preview.allow_manual_takeover) {
        flash('未开启「允许手动接管已有旧持仓」开关，请先在总览页风控参数中开启并保存', 'bad');
        return;
      }
      const ok = await confirmed({
        title: '确认手动接管已有旧持仓？',
        text: lines.join('\n') + '\n\n确认后仅解除「等待新轮」隔离，不会立即盲目发单，也不会认领执行钱包手工持仓。快照 30 秒内有效。',
        ok: '确认接管',
        danger: live,
      });
      if (!ok || sGen !== sessionGen || aGen !== actionGen) return;
      const updated = await api('/api/takeover', 'POST', {
        market: row.market,
        wallet: row.wallet,
        dir: row.dir,
        mode,
        check: false,
        snapshot_token: preview.snapshot_token,
        round_id: preview.round_id,
        preview_ms: preview.preview_ms,
        expires_ms: preview.expires_ms,
        target_qty: preview.target_qty,
        our_qty: preview.our_qty,
        ratio: preview.ratio,
        risk_version: preview.risk_version,
      });
      if (sGen !== sessionGen) return;
      controlGen += 1;
      drawn.delete('positions');
      if (updated && updated.positions) renderPositions(updated);
      flash('已完成手动接管（' + preview.mode_cn + '），等待目标下次合格买入信号', 'ok');
      refresh();
    } catch (err) {
      if (err instanceof AuthError) return logout('令牌已失效，请重新输入');
      if (sGen === sessionGen) flash(err.message, 'bad');
    }
  }
  function renderNetTracking(list) {
    const card = $('p-net-track-card');
    if (!card) return;
    if (!Array.isArray(list) || !list.length) {
      card.hidden = true;
      return;
    }
    card.hidden = false;
    const waiting = list.filter((r) => r.waiting_new_round).length;
    const gaps = list.reduce((acc, r) => acc + Number(r.pending_gaps_count || 0), 0);
    if ($('p-net-track-sub')) {
      $('p-net-track-sub').textContent = '进行中 ' + list.length + ' 条' + (waiting ? ' · 等待新轮 ' + waiting + ' 条' : '') + (gaps ? ' · 有效漏单 ' + gaps + ' 笔' : '');
    }
    put('p-net-track-table', table([
      { label: '市场', cell: (r) => r.market },
      { label: '跟随账号', cell: (r) => who(r.wallet, r.name) },
      { label: '方向', cell: (r) => DIR[r.dir] || r.dir },
      {
        label: '状态',
        cell: (r) => {
          const tone = NET_TRACK_TONE[r.status_tag] || 'neutral';
          const nodes = [chip(tone, r.status_cn || r.status_tag)];
          if (r.price_improved_overbuy) {
            const b = chip('neutral', '价格改善略超');
            b.title = r.overbuy_note || '价格优于目标均价致份额略超目标比例，不补买且不自动卖出';
            nodes.push(' ', b);
          }
          return nodes.length === 1 ? nodes[0] : h('span', null, ...nodes);
        },
      },
      { label: '目标净仓', num: true, cell: (r) => num(r.target_qty, 4) },
      { label: '我方策略仓', num: true, cell: (r) => num(r.our_qty, 4) },
      { label: '理想目标', num: true, cell: (r) => num(r.desired_qty, 4) + '（目标 ' + (r.ratio_pct || '—') + '）' },
      {
        label: '实际比例 / 偏离',
        num: true,
        cell: (r) => {
          const act = r.actual_ratio_pct || '—';
          const dev = r.waiting_new_round ? '等待新轮' : (r.deviation_pct || '0%');
          const el = h('span', { text: act + '（' + dev + '）' });
          if (r.overbuy_note) el.title = r.overbuy_note;
          return el;
        },
      },
      {
        label: '漏单 / 说明',
        wrap: true,
        cell: (r) => {
          const parts = [];
          if (Number(r.pending_gaps_count || 0) > 0) {
            parts.push('待补 ' + num(r.pending_gaps_shares, 4) + ' 份（' + r.pending_gaps_count + ' 笔）');
          } else if (Number(r.expired_gaps_count || r.pending_gaps_total || 0) > 0) {
            parts.push('历史漏单 ' + (r.expired_gaps_count || r.pending_gaps_total) + ' 笔（已过补齐期）');
          }
          if (Number(r.small_accum_count || 0) > 0) {
            parts.push('小额暂存 ' + num(r.small_accum_shares, 4) + ' 份（' + r.small_accum_count + ' 笔）');
          }
          if (r.overbuy_note) parts.push(r.overbuy_note);
          if (!parts.length && r.last_action) return h('span', { class: 'muted small', text: r.last_action });
          return parts.length ? parts.join('；') : '—';
        },
      },
      {
        label: '操作',
        cell: (r) => {
          if (!r.can_takeover) return '';
          const btnFuture = h('button', { type: 'button', class: 'mini', text: '仅跟新增' });
          btnFuture.title = '手动接管：保留当前旧仓基线，只跟踪目标后续新增仓位';
          btnFuture.addEventListener('click', () => runManualTakeover(r, 'future_only'));
          const btnFull = h('button', { type: 'button', class: 'mini', text: '全仓接管' });
          btnFull.title = '手动接管：下次目标合格买入时按完整净持仓差额同步（受风控限制）';
          btnFull.addEventListener('click', () => runManualTakeover(r, 'full_sync'));
          return h('span', { class: 'act-group' }, btnFuture, btnFull);
        },
      },
    ], list, { empty: '暂无净持仓比例跟踪记录' }));
  }
  function renderPositions(d) {
    renderHedges('p-hedges', d.hedges || []);
    renderNetTracking(d.net_tracking || []);
    const more = d.closed_total > d.closed_shown ? '，显示最新 ' + d.closed_shown + ' 个' : '';
    $('p-sub').textContent = '现金 ' + usd(d.cash) + '，当日已实现亏损 ' + usd(d.loss) + '，已平仓 ' + d.closed_total + ' 个' + more;
    put('p-table', table([
      { label: '市场', cell: (p) => p.market },
      { label: '状态', cell: positionState },
      { label: '方向', cell: (p) => DIR[p.dir] || p.dir },
      { label: '份额', num: true, cell: (p) => num(p.qty, 4) },
      { label: '剩余成本', num: true, cell: (p) => usd(p.basis) },
      { label: '本期累计买入', num: true, cell: (p) => usd(p.spent) },
      { label: '跟随账号', cell: (p) => who(p.leader, p.name) },
      {
        label: '开仓 / 加仓',
        num: true,
        cell: (p) => (Number(p.adds || 0) > 0 ? p.opens + '（加仓 ' + p.adds + '）' : p.opens),
      },
    ], d.positions, { empty: '还没有策略持仓', rowClass: (p) => (p.open ? null : 'dim') }));
    put('o-table', table([
      {
        label: '订单',
        cell: (o) => {
          const idEl = h('span', { class: 'mono', title: o.hash || '', text: o.id });
          const tags = [];
          if (o.is_add) tags.push(' ', chip('neutral', '加仓'));
          if (o.ioc) tags.push(' ', chip('neutral', 'IOC'));
          if (Number(o.requote_attempt || 0) > 0) tags.push(' ', chip('warning', '重报#' + o.requote_attempt));
          return tags.length ? h('span', null, idEl, ...tags) : idEl;
        },
      },
      { label: '市场', cell: (o) => o.market },
      { label: '买卖', cell: (o) => SIDE[o.side] || o.side },
      { label: '方向', cell: (o) => DIR[o.dir] || o.dir },
      {
        label: '状态',
        wrap: true,
        cell: (o) => {
          const el = orderState(o.status, o.terminal_reason_cn, o.part_by_design);
          const extra = [];
          if (o.unsettled) extra.push('没有结果的原因：' + o.unsettled);
          if (heldBack(o)) {
            if (!stateSaysWhy(o)) extra.push('没有发出：' + heldBack(o));
          } else {
            if (o.cancel_source) extra.push('来源 ' + o.cancel_source);
            if (o.error_code || o.error_message) extra.push((o.error_code ? '[' + o.error_code + '] ' : '') + (o.error_message || ''));
          }
          const hint = formatExecHint(o.submit_book, o.exec_timing, o.side);
          if (hint) extra.push(hint);
          if (!extra.length) return el;
          return h('span', { title: extra.join(' · ') }, el, h('span', { class: 'muted small', text: ' ' + extra.join(' · ') }));
        },
      },
      { label: '请求', num: true, cell: (o) => (o.side === 'BUY' ? usd(o.requested) : num(o.requested, 4) + ' 份') },
      { label: '限价', num: true, cell: (o) => num(o.limit, 4) },
      { label: '预期均价', num: true, cell: (o) => num(o.expected && o.expected.avg, 4) },
      { label: '已成交份额', num: true, cell: (o) => num(o.filled && o.filled.qty, 4) },
      { label: '已成交金额', num: true, cell: (o) => usd(o.filled && o.filled.cash) },
      { label: '滑点', num: true, cell: (o) => (o.slippage ? num(o.slippage, 4) : '—') },
      { label: '跟随账号', cell: (o) => who(o.leader, o.name) },
    ], d.orders, { empty: '还没有策略订单' }));
  }

  // ---------- review ----------
  // The day shown; empty follows today, also past midnight.
  let reviewDay = '';
  const reviewPath = () => '/api/review' + (reviewDay ? '?day=' + encodeURIComponent(reviewDay) : '');
  const ROUND = { 赢: 'good', 输: 'serious', 订单待核对: 'warning' };
  function roundState(x) {
    return ROUND[x.state] ? chip(ROUND[x.state], x.state) : x.state;
  }
  // The server signs money itself: "+4.6", "-5", "0".
  function signed(v) {
    if (v === null || v === undefined) return '—';
    return String(v).replace(/^-/, '\u2212') + ' U';
  }
  const rate = (t) => (t.win_rate === null || t.win_rate === undefined ? '—' : t.win_rate + '%');
  function tallyTable(rows, empty, sortState, onRedraw) {
    const sorted = sortState ? sortPerfRows(rows || [], sortState) : (rows || []);
    return table([
      { label: '跟单对象', sortKey: 'name', cell: (r) => who(r.leader, r.name) },
      { label: '状态', sortKey: 'follow', cell: (r) => (r.follow ? chip('good', '跟单中') : chip('neutral', '已停跟')) },
      { label: '场次', num: true, sortKey: 'rounds', cell: (r) => num(r.rounds, 0) },
      { label: '赢', num: true, sortKey: 'wins', cell: (r) => num(r.wins, 0) },
      { label: '输', num: true, sortKey: 'losses', cell: (r) => num(r.losses, 0) },
      { label: '我的胜率', num: true, sortKey: 'rate', cell: rate },
      { label: '我的盈亏', num: true, sortKey: 'pnl', cell: pnlBadge },
      { label: 'ROI', num: true, sortKey: 'roi', cell: roiText },
      { label: '买入花费', num: true, sortKey: 'cost', cell: (r) => usd(r.cost) },
    ], sorted, {
      empty,
      sort: sortState && onRedraw ? {
        key: sortState.key,
        dir: sortState.dir,
        onSort: (k) => {
          toggleSortState(sortState, k, k === 'name' ? 'asc' : 'desc');
          onRedraw();
        },
      } : null,
    });
  }
  function drawReviewLeaders() {
    if (!reviewData) return;
    put('v-leaders', tallyTable(reviewData.leaders, '这一天没有下单', leaderDaySort, drawReviewLeaders));
    put('v-overall', tallyTable(reviewData.overall_leaders, '还没有下单的场次', leaderAllSort, drawReviewLeaders));
  }
  function renderReview(v) {
    reviewData = v;
    const sel = $('v-day');
    if (changed('review-days', [v.days, v.today])) {
      sel.replaceChildren(...v.days.map((d) => h('option', { value: d, text: d === v.today ? d + '（今天）' : d })));
    }
    sel.value = v.day;
    const leaderSel = $('v-leader');
    const prevLeader = leaderSel.value;
    const leaders = new Map();
    for (const r of [...(v.rounds || []), ...(v.missed || [])]) {
      if (r.leader && !leaders.has(r.leader)) leaders.set(r.leader, r.name || short(r.leader));
    }
    const leaderOpts = [...leaders.entries()].sort((a, b) => a[1].localeCompare(b[1]));
    leaderSel.replaceChildren(
      h('option', { value: '', text: '全部钱包' }),
      ...leaderOpts.map(([addr, name]) => h('option', { value: addr, text: name })),
    );
    leaderSel.value = leaders.has(prevLeader) ? prevLeader : '';

    const t = v.summary;
    const o = v.overall;
    const st = v.stats || {};
    const dst = v.day_stats || {};
    $('v-sub').textContent = o.rounds ? '开始以来 ' + o.rounds + ' 期，盈亏 ' + (o.settled ? signed(o.pnl) : '—') + '，胜率 ' + rate(o) : '还没有下单的场次';
    value('v-pnl', t.settled ? signed(t.pnl) : '—');
    $('v-pnl-sub').textContent = t.rounds ? '有结果的 ' + t.settled + ' 期，共花 ' + usd(t.cost) : '当天没有下单';
    value('v-rate', rate(t));
    $('v-rate-sub').textContent = t.settled ? '赢 ' + t.wins + ' 输 ' + t.losses + (t.flat ? ' 平 ' + t.flat : '') : '';
    value('v-rounds', String(t.rounds), '期');
    $('v-rounds-sub').textContent = t.waiting ? t.waiting + ' 期还没有结果' : (t.rounds ? '全部有结果' : '');
    const showDd = t.settled ? dst : st;
    value('v-dd', o.settled ? usd(showDd.max_drawdown) : '—');
    $('v-dd-sub').textContent = t.settled
      ? '当天连胜 ' + num(dst.max_win_streak, 0) + ' · 连亏 ' + num(dst.max_loss_streak, 0) + '（全部最大回撤 ' + usd(st.max_drawdown) + '）'
      : (o.settled ? '全部最大连胜 ' + num(st.max_win_streak, 0) + ' · 最大连亏 ' + num(st.max_loss_streak, 0) : '');
    // Predict accounts and Poly accounts are told of by different chains.
    const [ours, poly] = [v.delay_ms ?? null, v.poly_delay_ms ?? null];
    const delay = ours ?? poly;
    value('v-delay', delay === null ? '—' : ms(delay), delay === null ? null : '毫秒');
    $('v-delay-sub').textContent = (v.live ? '从目标成交的出块到接口回复' : '从目标成交的出块到模拟下单记账')
      + (poly === null ? '' : ours === null ? '，都是 Poly 账号' : '。Poly 账号 ' + ms(poly) + ' 毫秒');
    const pts = st.points || [];
    const settledTotal = st.settled_rounds ?? pts.length;
    const ratioNote = st.payoff_ratio !== null && st.payoff_ratio !== undefined
      ? ' · 均赢 ' + usd(st.avg_win) + ' / 均亏 ' + usd(st.avg_loss) + '（盈亏比 ' + num(st.payoff_ratio, 2) + '，保本胜率 ' + num(st.breakeven_pct, 1) + '%）'
      : '';
    $('v-curve-sub').textContent = settledTotal
      ? '全部已结算 ' + num(settledTotal, 0) + ' 期 · 最大回撤 ' + usd(st.max_drawdown) + ' · 最大连亏 ' + num(st.max_loss_streak, 0) + ' 期' + ratioNote
      : '';
    put('v-curve', equityChart(pts));
    const bk = v.missed_summary_buckets || {};
    if ($('v-missed-buckets')) {
      const tile = (label, val, unit, sub) => h('div', { class: 'tile' },
        h('div', { class: 'label', text: label }),
        h('div', { class: 'value', text: num(val || 0, 0) + (unit ? ' ' + unit : '') }),
        h('div', { class: 'sub', text: sub || '' }));
      put('v-missed-buckets',
        tile('整场完全未跟', bk.fully_missed_markets, '场', '当天有未买上且 0 成交'),
        tile('首错后成交', bk.first_missed_then_filled, '场', '先错过信号后买上'),
        tile('下单零成交', bk.ordered_zero_fill, '笔', '已提交后作废或失败'),
        tile('同向加仓拦截', bk.same_dir_addon_blocked, '笔', '含拆分订单去重与加仓护栏'),
        tile('风控主动拦截', bk.risk_blocked, '笔', '余额、限额或冷却保护'),
      );
      $('v-buckets-sub').textContent = Number(bk.precision_boundary_hits || 0) > 0
        ? '其中 ' + num(bk.precision_boundary_hits, 0) + ' 次命中 1-wei 精度边界（开启“单笔精确跳档还原”可处理）'
        : '按市场成交结果与细分原因码归类';
    }
    if ($('v-granular-reasons')) {
      const gr = v.granular_reasons || [];
      put('v-granular-reasons', gr.length ? table([
        { label: '细分原因码', cell: (r) => h('span', { class: 'mono', text: r.code }) },
        { label: '中文诊断', wrap: true, cell: (r) => r.reason },
        { label: '笔数', num: true, cell: (r) => num(r.count, 0) },
      ], gr) : null);
    }
    drawReviewTables();
    drawReviewLeaders();
    put('v-bands', table([
      { label: '买入价格区间', cell: (b) => b.band },
      { label: '场次', num: true, cell: (b) => num(b.rounds, 0) },
      { label: '赢', num: true, cell: (b) => num(b.wins, 0) },
      { label: '输', num: true, cell: (b) => num(b.losses, 0) },
      { label: '胜率', num: true, cell: rate },
      { label: '盈亏', num: true, cell: (b) => (b.settled ? h('strong', { text: signed(b.pnl) }) : '—') },
      { label: '买入花费', num: true, cell: (b) => usd(b.cost) },
    ], v.price_bands || [], { empty: '还没有已结算场次' }));
    $('v-fills').textContent = v.fills ? '这一天跟踪市场里的实时成交 ' + num(v.fills, 0) + ' 笔，跟单 ' + num(v.followed, 0) + ' 笔。' : '这一天没有实时成交记录。';
    put('v-reasons', v.reasons.length ? table([
      { label: '原因', wrap: true, cell: (r) => r.reason.replace(/^没跟：/, '') },
      { label: '笔数', num: true, cell: (r) => num(r.count, 0) },
    ], v.reasons) : null);
    // Shown with every day: what holds opening back now.
    put('v-now', (v.now || []).map((line) => h('li', { text: line })));
    const controls = v.controls || [];
    const frozen = v.frozen || [];
    const day = v.day === v.today ? '今天' : '这一天';
    $('v-events').textContent = controls.length || frozen.length
      ? day + '暂停和恢复 ' + num(v.controls_total, 0) + ' 次' + (v.controls_total > controls.length ? '，下面是最近 ' + controls.length + ' 次' : '') + '；冻结市场 ' + num(frozen.reduce((n, r) => n + r.count, 0), 0) + ' 次。'
      : day + '没有暂停开仓，也没有冻结市场。';
    put('v-controls', controls.map((e) => h('li', { text: when(e.time_ms) + ' ' + e.text })));
    put('v-frozen', frozen.length ? table([
      { label: '冻结原因', wrap: true, cell: (r) => r.reason },
      { label: '次数', num: true, cell: (r) => num(r.count, 0) },
      { label: '最近一次', cell: (r) => when(r.last_ms) },
      { label: '市场', cell: (r) => r.market },
    ], frozen) : null);
  }
  // 份额核对: what the accounts bought that day and how much of it we got after them.
  function renderShares(v) {
    sharesData = v;
    drawShares();
  }
  function drawShares() {
    const v = sharesData;
    if (!v) return;
    const leader = $('v-leader').value;
    const mine = (r) => !leader || r.leader === leader;
    const followed = v.followed.filter(mine).map((r) => ({ ...r, follow: true }));
    const watched = v.watched.filter(mine).map((r) => ({ ...r, follow: false }));
    const all = v.all;
    // Cut off after two decimals, as the server does in its own texts.
    const cut = (x) => num(cents(x));
    const got = Number(all.our_qty) > 0
      ? '我们买上 ' + cut(all.our_qty) + ' 份' + (all.part ? '（' + all.part + '）' : '')
      : (all.waiting ? '我们还没有买上' : '我们没有买上');
    $('v-shares-sub').textContent = v.followed.length
      ? num(v.followed.length, 0) + ' 个跟单对象买入 ' + cut(all.qty) + ' 份，' + got
        + (all.at_ratio ? '，照各自的比例约 ' + cut(all.at_ratio) + ' 份' : '')
      : '';
    const ways = (r) => {
      const named = r.went.slice(0, 4).map((x) => x.way + ' ' + cut(x.qty) + ' 份' + (x.part ? '（' + x.part + '）' : ''));
      const rest = r.went.slice(4).reduce((sum, x) => sum + Number(x.qty), 0);
      return [...named, rest ? '其他 ' + cut(rest) + ' 份' : ''].filter(Boolean).join('；') || '—';
    };
    put('v-shares', table([
      { label: '账号', cell: (r) => who(r.leader, r.name) },
      { label: '状态', cell: (r) => (r.follow ? chip('good', '跟单') : chip('neutral', '仅观察')) },
      { label: '对方买入（份）', num: true, cell: (r) => cut(r.qty) },
      { label: '对方花费', num: true, cell: (r) => usd(r.cash) },
      { label: '笔数', num: true, cell: (r) => num(r.buys, 0) },
      {
        label: '我们买上（份）',
        num: true,
        cell: (r) => (r.follow
          ? h('strong', { text: cut(r.our_qty) + (r.waiting ? '，' + num(r.waiting, 0) + ' 笔还没有结果' : '') })
          : '—'),
      },
      { label: '占对方', num: true, cell: (r) => (r.follow && r.part) || '—' },
      { label: '跟单设置', wrap: true, cell: (r) => (r.follow ? r.set : '—') },
      { label: '照比例约（份）', num: true, cell: (r) => (r.follow && r.at_ratio ? cut(r.at_ratio) : '—') },
      { label: '对方的份额去向', wrap: true, cell: ways },
    ], [...followed, ...watched], {
      empty: leader ? '这一天没有看到该钱包买入' : '这一天没有看到名单里的账号买入',
      tableClass: 'watch-table',
    }));
    // How far off the book was is added up over all accounts.
    put('v-shares-gaps', v.gaps.length && !leader ? table([
      { label: '因为盘口没买上的：卖一比我们的限价', cell: (r) => r.gap },
      { label: '对方的份额', num: true, cell: (r) => cut(r.qty) },
      { label: '占比', num: true, cell: (r) => r.part || '—' },
      { label: '笔数', num: true, cell: (r) => num(r.buys, 0) },
    ], v.gaps) : null);
    const notes = ['只算当时实时看到的成交，约每分钟更新一次。当前设置：' + v.sizing + '。'];
    if (v.late) notes.push('另有 ' + num(v.late, 0) + ' 笔买入是断线重连后才补看到的，来不及跟，没有算进来。');
    if (v.unread) notes.push('另有 ' + num(v.unread, 0) + ' 笔买入的成交记录读不出来，没有算进来。');
    $('v-shares-note').textContent = notes.join('');
  }
  function summarizeMissedByMarketClient(missed, rounds) {
    const map = new Map();
    const filledByMarket = new Map();
    for (const r of rounds) {
      filledByMarket.set(r.market, (filledByMarket.get(r.market) || 0) + (r.buys || 0));
    }
    for (const m of missed) {
      let row = map.get(m.market);
      if (!row) {
        row = {
          market: m.market,
          window: m.window || '',
          filled_buys: filledByMarket.get(m.market) || 0,
          missed_total: 0,
          order_unfilled: 0,
          latest_ms: m.time_ms || 0,
          causesMap: new Map(),
        };
        map.set(m.market, row);
      }
      const cnt = Number(m.count || 1);
      row.missed_total += cnt;
      if (m.kind === 'order') row.order_unfilled += cnt;
      if ((m.time_ms || 0) > row.latest_ms) row.latest_ms = m.time_ms || 0;
      row.causesMap.set(m.reason, (row.causesMap.get(m.reason) || 0) + cnt);
    }
    return [...map.values()]
      .sort((a, b) => (b.latest_ms - a.latest_ms) || String(b.market).localeCompare(String(a.market)))
      .map((row) => ({
        market: row.market,
        window: row.window,
        filled_buys: row.filled_buys,
        missed_total: row.missed_total,
        order_unfilled: row.order_unfilled,
        latest_ms: row.latest_ms,
        causes: [...row.causesMap.entries()]
          .sort((a, b) => (b[1] - a[1]) || a[0].localeCompare(b[0]))
          .map(([reason, count]) => ({ reason, count })),
      }));
  }
  function drawReviewTables() {
    const v = reviewData;
    if (!v) return;
    const leader = $('v-leader').value;
    const rounds = (v.rounds || []).filter((x) => !leader || x.leader === leader);
    const missed = (v.missed || []).filter((m) => !leader || m.leader === leader);
    put('v-table', table([
      { label: '市场', cell: (x) => x.market },
      { label: '时段', cell: (x) => x.window },
      { label: '盈亏', num: true, cell: (x) => (x.pnl === null ? '—' : h('strong', { text: signed(x.pnl) })) },
      { label: '结果', cell: roundState },
      { label: '跟随', cell: (x) => who(x.leader, x.name) },
      { label: '买', cell: (x) => (DIR[x.dir] || x.dir) + (x.reversed ? '，之后反手' : '') },
      { label: '胜方', cell: (x) => (x.winner ? DIR[x.winner] || x.winner : '—') },
      { label: '对方均价', num: true, cell: (x) => x.leader_price },
      { label: '我们均价', num: true, cell: (x) => x.price || '—' },
      // A round opened by an order made before the buy was in a block has no such time.
      { label: '出块到下单', num: true, cell: (x) => (x.delay_ms === null || x.delay_ms === undefined ? (x.ahead ? '上链前下单' : '—') : ms(x.delay_ms) + ' 毫秒') },
      { label: '买入花费', num: true, cell: (x) => usd(x.cost) },
      { label: '卖出所得', num: true, cell: (x) => (x.sells ? usd(x.proceeds) : '—') },
      { label: '结算可兑付', num: true, cell: (x) => (x.winner && x.payout !== null ? usd(x.payout) : '—') },
      { label: '对方之后卖出', wrap: true, cell: (x) => (x.exits ? x.exits.replace(/^对方之后卖出 /, '') : '—') },
    ], rounds, { empty: leader ? '该钱包这一天没有下单的场次' : (v.day === v.today ? '今天还没有下单的场次' : '这一天没有下单的场次') }));
    const byMarket = leader ? summarizeMissedByMarketClient(missed, rounds) : (v.missed_by_market || []);
    if ($('v-missed-markets-sub')) {
      $('v-missed-markets-sub').textContent = byMarket.length
        ? '共 ' + num(byMarket.length, 0) + ' 个市场出现未买上（最新在上）'
        : '这一天没有市场级漏单记录';
    }
    if ($('v-missed-markets')) {
      put('v-missed-markets', table([
        { label: '市场', cell: (r) => r.market },
        { label: '时段', cell: (r) => r.window || '—' },
        { label: '已成交', num: true, cell: (r) => (r.filled_buys ? chip('good', num(r.filled_buys, 0) + ' 笔') : '0') },
        { label: '未买上', num: true, cell: (r) => num(r.missed_total, 0) + ' 笔' },
        { label: '下单未成', num: true, cell: (r) => (r.order_unfilled ? chip('serious', num(r.order_unfilled, 0) + ' 笔') : '0') },
        {
          label: '主要未买上原因',
          wrap: true,
          cell: (r) => (r.causes || []).map((c) => c.reason + ' ×' + num(c.count, 0)).join('；') || '—',
        },
      ], byMarket, { empty: leader ? '该钱包这一天没有市场级漏单' : '没有市场级漏单' }));
    }
    const missedTotal = leader ? missed.length : (v.missed_total || missed.length);
    $('v-missed-sub').textContent = missedTotal
      ? '共 ' + num(missedTotal, 0) + ' 处' + (missedTotal > missed.length ? '，显示最新 ' + missed.length + ' 处' : '') + '，含下单未成交与跨线未开仓'
      : '没有未买上的记录';
    put('v-missed', table([
      { label: '时间', cell: (m) => when(m.time_ms) },
      { label: '市场', cell: (m) => m.market },
      { label: '时段', cell: (m) => m.window },
      { label: '跟随', cell: (m) => who(m.leader, m.name) },
      { label: '方向', cell: (m) => '买' + (DIR[m.dir] || m.dir) },
      { label: '情况', cell: (m) => chip(m.kind === 'order' ? 'serious' : 'warning', m.kind === 'order' ? '下单未成' : '未开仓') },
      { label: '原因', wrap: true, cell: (m) => (m.detail ? m.reason + '（' + m.detail + '）' : m.reason) },
      { label: '笔数', num: true, cell: (m) => num(m.count, 0) },
      {
        label: '对方均价 / 限价',
        num: true,
        cell: (m) => (m.leader_price || m.limit ? (m.leader_price || '—') + ' / ' + (m.limit || '—') : '—'),
      },
    ], missed, { empty: leader ? '该钱包这一天没有未买上的记录' : (v.day === v.today ? '今天没有未买上的记录' : '这一天没有未买上的记录') }));
  }

  // ---------- alerts ----------
  const KIND = {
    紧急停止: 'critical', 暂停新开仓: 'warning', 开仓仍在暂停: 'warning', 市场已冻结: 'serious', 本地恢复: 'good',
    自动恢复开仓: 'good',
    数据源状态: 'neutral', 复核队列已满: 'warning', 未买上: 'warning', 未卖出: 'warning', 钱包风控冷却: 'warning',
    反向持仓提醒: 'warning', 链上记录: 'warning',
    退出队列已满: 'serious', 异常手续费告警: 'warning', 持仓比例偏离提醒: 'warning',
    监控覆盖异常: 'warning', 持续查询失败: 'warning', 数据恢复: 'good', 提前下单未兑现: 'warning',
  };
  const ALERT_GROUPS = {
    risk: new Set(['紧急停止', '暂停新开仓', '自动恢复开仓', '开仓仍在暂停', '市场已冻结', '提前下单未兑现', '链上记录', '数据源状态', '复核队列已满', '本地恢复', '机器人状态', '机器人启动', '每日巡检', '钱包风控冷却', '反向持仓提醒', '退出队列已满', '异常手续费告警', '持仓比例偏离提醒', '监控覆盖异常', '持续查询失败', '数据恢复']),
    missed: new Set(['未买上', '未卖出']),
    trade: new Set(['实盘意图', '模拟跟单', '本人订单核对', '本期复盘', '首笔观察', '跳过', '手动接管已有持仓']),
    follow: new Set(['跟单名单已修改', '观察账号已添加', '屏蔽名单已修改', '自动跟单已开启', '自动跟单已关闭', '新关联账号', '余额超线', '风控已修改', '关联路径待复核', '资金钱包动向', '资金钱包已修改', 'Poly 名单已修改', 'Poly 地址待核对', '单钱包跟单比例已修改', '观察账号已删除', '观察账号已恢复', '自动唤醒']),
  };
  function renderAlerts(list) {
    alertRows = list || [];
    drawAlerts();
  }
  function drawAlerts() {
    const group = $('a-filter').value;
    const allowed = group ? ALERT_GROUPS[group] : null;
    const rows = allowed ? alertRows.filter((a) => allowed.has(a.kind)) : alertRows;
    $('a-count').textContent = alertRows.length
      ? '显示 ' + rows.length + ' / ' + alertRows.length + ' 条（最新 100 条提醒，与 Telegram 收到的内容相同）'
      : '最新 100 条提醒，与 Telegram 收到的内容相同。';
    if (!rows.length) {
      put('alerts', h('li', { class: 'empty', text: group ? '该分类下没有提醒' : '还没有提醒' }));
      return;
    }
    put('alerts', ...rows.map((a) => h('li', { class: 'alert' },
      h('div', { class: 'alert-head' },
        KIND[a.kind] ? chip(KIND[a.kind], a.kind) : h('span', { class: 'chip plain', text: a.kind }),
        h('span', { class: 'muted small', text: when(a.time_ms) }),
        h('span', { class: 'muted small', text: 'Telegram：' + delivery(a.delivery) })),
      renderAlertBody(a.text))));
  }

  // ---------- watch ----------
  const GROUP = {
    original9: '初始组', related3: '关联组', indirect1: '间接关联', watch_only: '自动发现', manual: '网页添加',
  };
  // The cluster page as the server last sent it, for the follow buttons and the import box.
  let watchView = null;
  const editable = () => !!(watchView && watchView.follow_editable);
  const LOCKED = '机器人换上新版本后，才能在这里修改。';
  // An account of either site as the cluster page has it.
  const accountOf = (view, id) => [...((view && view.accounts) || []), ...((view && view.poly) || [])].find((a) => a.address === id);
  const mini = (text, data) => h('button', { type: 'button', class: 'mini', ...data, text });
  const ACTIVITY_SOURCE = {
    tracked: '跟踪市场',
    rest_market: '市场 REST 对账',
    other: '其他市场',
    rest_v2: 'Predict V2',
    rest_v1: 'Predict V1',
    rest: 'Predict REST',
  };
  function activityStatusTip(a) {
    const st = a.activity_status;
    const parts = [];
    if (a.last_bet_ms) {
      const rel = ago(Date.now() - a.last_bet_ms);
      if (rel) parts.push(rel);
      const src = ACTIVITY_SOURCE[a.last_bet_source];
      if (src) parts.push('来源：' + src);
    }
    if (st && typeof st === 'object') {
      const fmtOk = (v) => (v === true ? '正常' : (v === false ? '失败' : '未查'));
      parts.push('V1 ' + fmtOk(st.v1_ok) + ' / V2 ' + fmtOk(st.v2_ok));
      if (st.last_checked_ms > 0) parts.push('最近查询 ' + formatActivityTime(st.last_checked_ms));
      if (st.consecutive_failures > 0) parts.push('连续失败 ' + st.consecutive_failures + ' 次');
      if (st.last_error) parts.push(st.last_error);
    } else if (a.predict_exists === false) {
      parts.push('未在 Predict 查到该地址');
    }
    return parts.join(' · ');
  }
  function lastBetCell(a) {
    const state = a.activity_state || (a.last_bet_ms ? 'ok' : 'pending');
    const tip = activityStatusTip(a);
    if (!a.last_bet_ms) {
      if (state === 'fail') return h('span', { title: tip || null }, chip('serious', '查询失败'));
      if (state === 'partial_fail') return h('span', { title: tip || null }, chip('warning', '部分查询失败'));
      if (state === 'empty') return h('span', { class: 'muted', title: tip || null, text: '已查未见成交' });
      return h('span', { class: 'muted', title: tip || null, text: '等待首次查询' });
    }
    const suffix = a.last_bet_tracked === false ? '（其他市场）' : '';
    const text = formatActivityTime(a.last_bet_ms) + suffix;
    if (state === 'fail') {
      return h('span', { title: tip || null }, text, ' ', chip('serious', '查询失败'));
    }
    if (state === 'partial_fail') {
      return h('span', { title: tip || null }, text, ' ', chip('warning', '部分查询失败'));
    }
    return h('span', { title: tip || null, text });
  }
  function walletRuleCell(a) {
    const parts = [];
    if (a.cooldown_until) {
      const mins = Math.max(1, Math.ceil((a.cooldown_until - Date.now()) / 60000));
      parts.push(chip('warning', '冷却剩 ' + mins + ' 分（至 ' + when(a.cooldown_until) + '）'));
    }
    if (a.wallet_losses > 0) parts.push(chip('serious', '连亏 ' + num(a.wallet_losses, 0) + ' 期'));
    const lossMeta = [];
    const dl = Number(a.wallet_daily_loss || 0);
    const openRisk = Number(a.wallet_open_risk || 0);
    if (a.rule && a.rule.dailyLoss !== undefined && a.rule.dailyLoss !== null) {
      const riskPart = openRisk > 0 ? ' + 在途/持仓 ' + usd(openRisk) : '';
      lossMeta.push('今日已亏 ' + usd(dl) + riskPart + ' / ' + usd(a.rule.dailyLoss) + '（剩 ' + usd(a.wallet_remaining_loss ?? Math.max(0, Number(a.rule.dailyLoss) - dl - openRisk)) + '）');
    } else if (dl > 0) {
      lossMeta.push('今日已亏 ' + usd(dl));
    }
    if (a.rule_text) {
      const effFixed = a.effective_rule && a.effective_rule.fixed;
      const capped = a.rule && a.rule.fixed !== undefined && a.rule.fixed !== null
        && effFixed !== undefined && effFixed !== null && norm(effFixed) !== norm(a.rule.fixed);
      lossMeta.push(a.rule_text + (capped ? '（受全局单笔上限限制，实际每单 ' + usd(effFixed) + '）' : ''));
    }
    if (lossMeta.length) parts.push(h('span', { class: 'small', text: lossMeta.join(' · ') }));
    if (!parts.length) return h('span', { class: 'muted', text: '沿用全局' });
    return h('span', null, ...parts.flatMap((el, idx) => (idx ? [' ', el] : [el])));
  }
  function myPerfRateCell(a) {
    const p = a.my_perf;
    if (!p || !p.rounds) return h('span', { class: 'muted', text: '—' });
    const tipParts = ['买入花费 ' + usd(p.cost)];
    if (p.payoff_ratio !== null && p.payoff_ratio !== undefined) {
      tipParts.push('盈亏比 ' + num(p.payoff_ratio, 2) + '（均赢 ' + usd(p.avg_win) + ' / 均亏 ' + usd(p.avg_loss) + '）');
    }
    if (p.h24 && p.h24.settled) tipParts.push('近 24h：' + p.h24.wins + '赢' + p.h24.losses + '输 ' + signed(p.h24.pnl));
    if (p.d7 && p.d7.settled) tipParts.push('近 7 天：' + p.d7.wins + '赢' + p.d7.losses + '输 ' + signed(p.d7.pnl));
    if (!p.settled) {
      return h('span', { class: 'muted small', title: tipParts.join(' · '), text: num(p.rounds, 0) + ' 期（待结算）' });
    }
    const wr = p.win_rate === null || p.win_rate === undefined ? '' : ' · ' + p.win_rate + '%';
    const text = num(p.rounds, 0) + ' 期（' + num(p.wins, 0) + '赢' + num(p.losses, 0) + '输）' + wr;
    return h('span', { title: tipParts.join(' · '), text });
  }
  function myPerfPnlCell(a) {
    const p = a.my_perf;
    if (!p || !p.settled) return h('span', { class: 'muted', text: '—' });
    const sub = [];
    if (p.roi !== null && p.roi !== undefined) sub.push('ROI ' + (p.roi > 0 ? '+' : '') + num(p.roi, 1) + '%');
    if (p.today_settled > 0 && p.today_rounds < p.rounds) sub.push('今日 ' + signed(p.today_pnl));
    return h('span', null,
      pnlBadge(p),
      sub.length ? h('span', { class: 'muted small', text: ' ' + sub.join(' · ') }) : '');
  }
  function accountNameCell(a) {
    const link = who(a.address, a.name);
    if (a.predict_exists === false) {
      const badge = chip('warning', 'Predict 无此地址');
      badge.title = 'Predict 账号接口返回 404 且无成交记录，可点击右侧“屏蔽”隐藏，不影响自动关联地址查询';
      return h('span', null, link, ' ', badge);
    }
    return link;
  }
  function tierCell(a) {
    const code = a.tier || 'normal';
    const label = (a.tier_icon ? a.tier_icon + ' ' : '') + (a.tier_label || '正常监控');
    const kind = code === 'priority' ? 'good' : (code === 'low' ? 'warning' : 'neutral');
    const tips = [];
    if (a.tier_reason) tips.push(a.tier_reason);
    if (a.balance_checked_ms) {
      tips.push('余额确认：' + formatActivityTime(a.balance_checked_ms) + (a.balance_block ? '（区块 ' + a.balance_block + '）' : ''));
    }
    if (a.next_poll_ms) tips.push('下次计划补查：' + formatActivityTime(a.next_poll_ms));
    if (a.last_wake_ms) tips.push('最近唤醒：' + formatActivityTime(a.last_wake_ms));
    const el = chip(kind, label);
    if (tips.length) el.title = tips.join(' · ');
    return el;
  }
  function isZeroRawCash(a) {
    if (a.cash === null || a.cash === undefined || a.cash === '') return false;
    return /^0(?:\.0+)?$/.test(String(a.cash).trim());
  }
  function isPositiveRawCash(a) {
    if (a.cash === null || a.cash === undefined || a.cash === '') return false;
    return !isZeroRawCash(a) && Number(a.cash) > 0;
  }
  function isWhaleRawCash(a) {
    if (!isPositiveRawCash(a)) return false;
    const bi = parseDecToBigInt(a.cash);
    if (bi !== null) return bi >= 1000000000000000000000n; // >= 1000 U
    return Number(a.cash) >= 1000;
  }
  function cashCell(a) {
    const tips = [];
    if (a.balance_checked_ms) {
      tips.push('确认时间：' + formatActivityTime(a.balance_checked_ms));
    }
    if (a.balance_block) tips.push('区块：' + a.balance_block);
    const title = tips.length ? tips.join(' · ') : '';
    if (a.cash === null || a.cash === undefined || a.cash === '') {
      return h('span', { class: 'cash-unknown', title: title || '尚未完成首次链上余额快照' }, '未知');
    }
    const cls = isWhaleRawCash(a) ? 'cash-whale' : (isPositiveRawCash(a) ? 'cash-pos' : 'cash-zero');
    return h('span', { class: cls, title: title || String(a.cash) + ' U' }, usd(a.cash));
  }
  function effectiveRatioCell(a) {
    const ri = a.ratio_info || {};
    const er = a.effective_rule || {};
    const src = ri.ratio_source || er.ratio_source || '';
    const effR = ri.effective_ratio ?? er.effective_ratio ?? er.ratio ?? null;
    if (effR != null && Number(effR) > 0) {
      const pct = formatRatioPct(effR);
      const isIndep = src === 'independent';
      const label = pct + (isIndep ? '（独立）' : '（全局）');
      const tip = isIndep
        ? '独立比例 ' + pct + '（全局默认 ' + (ri.global_ratio && Number(ri.global_ratio) > 0 ? formatRatioPct(ri.global_ratio) : '固定') + '）'
        : '继承全局默认比例 ' + pct;
      const el = chip(isIndep ? 'good' : 'neutral', label);
      el.title = tip;
      return el;
    }
    const fixedAmt = ri.fixed_amount ?? er.fixed ?? null;
    if (fixedAmt != null && Number(fixedAmt) > 0) {
      const isIndep = src === 'fixed_wallet';
      const el = chip(isIndep ? 'warning' : 'neutral', '固定 ' + usd(fixedAmt) + (isIndep ? '（独立）' : '（全局）'));
      el.title = isIndep ? '单钱包固定金额' : '继承全局固定金额';
      return el;
    }
    return h('span', { class: 'muted', text: '—' });
  }
  function sizingModeCell(a) {
    const er = a.effective_rule || {};
    const cn = er.sizing_mode_cn || (a.ratio_info && a.ratio_info.sizing_mode_cn) || '';
    if (!er.ratio_mode) return h('span', { class: 'muted small', text: '固定金额' });
    return h('span', { class: 'small', text: cn || '按比例' });
  }
  function actualRatioCell(a) {
    if (!a.net_tracking_count) return h('span', { class: 'muted', text: '—' });
    const parts = [];
    if (a.actual_ratio_pct) parts.push(a.actual_ratio_pct);
    if (a.net_deviation_pct) {
      const devAbs = Math.abs(Number(a.net_deviation_bps || 0));
      const tone = devAbs >= 1500 ? 'warning' : 'neutral';
      parts.push(chip(tone, '偏 ' + a.net_deviation_pct));
    }
    if (a.price_improved_overbuy) {
      parts.push(chip('neutral', '价格改善略超'));
    }
    if (!parts.length) return h('span', { class: 'muted', text: '等待新轮' });
    const tipText = '当前活跃净持仓跟踪 ' + a.net_tracking_count + ' 条'
      + (a.price_improved_overbuy ? ' · 价格优于目标均价致份额略超，不补买且不自动卖出' : '');
    return h('span', { title: tipText }, ...parts.flatMap((x, i) => (i ? [' ', x] : [x])));
  }
  function capCell(a) {
    const er = a.effective_rule || {};
    const mo = er.max_order != null ? usd(er.max_order) : '—';
    const mm = er.max_market != null ? usd(er.max_market) : '—';
    const tips = ['单笔上限 ' + mo, '单场上限 ' + mm];
    if (er.max_balance_pct) tips.push('单笔余额占比上限 ' + formatRatioPct(er.max_balance_pct));
    if (er.max_open_cost) tips.push('单钱包最大持仓成本 ' + usd(er.max_open_cost));
    return h('span', { class: 'small', title: tips.join(' · '), text: mo + ' / ' + mm });
  }
  function openCostCell(a) {
    const v = a.open_cost;
    if (v === null || v === undefined || /^0(?:\.0+)?$/.test(String(v).trim())) {
      return h('span', { class: 'muted', text: '—' });
    }
    return h('span', { class: 'cash-pos', title: '当前未平仓成本 ' + v + ' U' }, usd(v));
  }
  function todayPnlCell(a) {
    if (!a.today_pnl) return h('span', { class: 'muted', text: '—' });
    const s = String(a.today_pnl);
    const tone = s.startsWith('+') ? 'good' : (s.startsWith('-') ? 'serious' : 'neutral');
    return chip(tone, signed(s));
  }
  const TIER_RANK = { priority: 0, normal: 1, low: 2, dormant: 3 };
  const WATCH_SORT_DEFAULT_DIR = {
    name: 'asc',
    group: 'asc',
    follow: 'desc',
    ratio: 'desc',
    open_cost: 'desc',
    tier: 'asc',
    rate: 'desc',
    rounds: 'desc',
    pnl: 'desc',
    bet: 'desc',
    cash: 'desc',
    hops: 'desc',
  };
  function parseWatchSort(val) {
    if (!val || val === 'default') return { key: 'default', dir: 'desc' };
    const idx = val.lastIndexOf('_');
    if (idx <= 0) return { key: 'default', dir: 'desc' };
    const key = val.slice(0, idx);
    const dir = val.slice(idx + 1) === 'asc' ? 'asc' : 'desc';
    return { key, dir };
  }
  function setWatchSortValue(val) {
    const sel = $('w-sort');
    if (sel) {
      const exists = [...sel.options].some((o) => o.value === val);
      sel.value = exists ? val : 'default';
    }
    try { sessionStorage.setItem(WATCH_SORT_KEY, val || 'default'); } catch (_) {}
  }
  function toggleWatchSort(key) {
    const cur = parseWatchSort($('w-sort') ? $('w-sort').value : 'default');
    const nextDir = cur.key === key
      ? (cur.dir === 'desc' ? 'asc' : 'desc')
      : (WATCH_SORT_DEFAULT_DIR[key] || 'desc');
    setWatchSortValue(key + '_' + nextDir);
    drawWatchAccounts();
  }
  function matchesWatchFilter(a, filterKey, todayBjt) {
    if (filterKey === 'follow') return !!a.follow && !a.muted;
    if (filterKey === 'independent_ratio') return !!(a.rule && a.rule.ratio !== undefined && a.rule.ratio !== null);
    if (filterKey === 'watch_only') return !a.follow && !a.muted;
    if (filterKey === 'has_bal') return isPositiveRawCash(a);
    if (filterKey === 'whale') return isWhaleRawCash(a);
    if (filterKey === 'zero_bal') return isZeroRawCash(a);
    if (filterKey === 'zero_no_bet') return isZeroRawCash(a) && !(a.last_bet_ms && Number(a.last_bet_ms) > 0);
    if (filterKey === 'has_bet') return !!(a.last_bet_ms && Number(a.last_bet_ms) > 0);
    if (filterKey === 'has_perf') return !!(a.my_perf && a.my_perf.rounds > 0);
    if (filterKey === 'loss_or_cool') return Number(a.wallet_losses || 0) > 0 || !!(a.cooldown_until && a.cooldown_until > Date.now());
    if (filterKey === 'active') return ['priority', 'normal'].includes(a.tier || 'normal');
    if (filterKey === 'sleeping') return ['low', 'dormant'].includes(a.tier || 'normal');
    if (filterKey === 'error') return ['fail', 'partial_fail'].includes(a.activity_state || '');
    if (filterKey === 'position') return !!(a.has_open_position || a.has_target_position || a.has_pending_order);
    if (filterKey === 'woken') return !!(a.last_wake_ms && todayBjt > 0 && Number(a.last_wake_day || 0) === todayBjt);
    return true;
  }
  function updateBatchBar(filteredAccounts) {
    const bar = $('w-batch-bar');
    if (!bar) return;
    const edit = editable();
    if (!edit || !watchView) {
      bar.hidden = true;
      return;
    }
    const visibleSet = new Set(filteredAccounts.map((a) => a.address));
    const selectedRows = filteredAccounts.filter((a) => watchSelected.has(a.address));
    if (!selectedRows.length) {
      bar.hidden = true;
      return;
    }
    bar.hidden = false;
    const canFollow = selectedRows.filter((a) => !a.follow && !a.muted).length;
    const canUnfollow = selectedRows.filter((a) => a.follow).length;
    const canMute = selectedRows.filter((a) => !a.muted).length;
    const canDel = selectedRows.filter((a) => a.can_delete !== false).length;
    const blockedDel = selectedRows.length - canDel;
    const hiddenSelected = [...watchSelected].filter((addr) => !visibleSet.has(addr)).length;
    $('w-batch-count').textContent = '已选 ' + selectedRows.length + ' 个'
      + (hiddenSelected ? '（另有 ' + hiddenSelected + ' 个不在当前筛选）' : '')
      + (blockedDel ? ' · 其中 ' + blockedDel + ' 个有持仓/未结订单不可删除' : '');
    $('w-batch-follow').disabled = canFollow === 0;
    $('w-batch-follow').textContent = '批量跟单' + (canFollow ? ' (' + canFollow + ')' : '');
    $('w-batch-unfollow').disabled = canUnfollow === 0;
    $('w-batch-unfollow').textContent = '批量取消跟单' + (canUnfollow ? ' (' + canUnfollow + ')' : '');
    $('w-batch-mute').disabled = canMute === 0;
    $('w-batch-mute').textContent = '批量屏蔽' + (canMute ? ' (' + canMute + ')' : '');
    $('w-batch-delete').disabled = canDel === 0;
    $('w-batch-delete').textContent = '批量删除' + (canDel ? ' (' + canDel + ')' : '');
  }
  function drawWatchAccounts() {
    const w = watchView;
    if (!w) return;
    const edit = editable();
    const followed = w.live ? '实盘跟单' : '模拟跟单';
    const rawQ = $('w-search').value.trim();
    const q = (extractWalletAddress(rawQ) || rawQ).toLowerCase();
    const filterBy = $('w-filter') ? $('w-filter').value : 'all';
    const onlyFollow = $('w-only-follow').checked;
    const showMuted = $('w-show-muted') ? $('w-show-muted').checked : false;
    const sortBy = $('w-sort') ? $('w-sort').value : 'default';
    const sortState = parseWatchSort(sortBy);
    const mutedCount = Number(w.muted_count || 0);
    const missingCount = Number(w.missing_predict_count || 0);
    const deletedCount = Number(w.deleted_count || 0);
    const todayBjt = Number(w.today_bjt || 0);
    // Prune stale selections for accounts removed elsewhere.
    const validAddrSet = new Set((w.accounts || []).map((a) => a.address));
    for (const addr of [...watchSelected]) {
      if (!validAddrSet.has(addr)) watchSelected.delete(addr);
    }
    if ($('w-muted-count')) $('w-muted-count').textContent = mutedCount > 0 ? ' (' + mutedCount + ')' : '';
    const muteBtn = $('w-mute-missing');
    if (muteBtn) {
      muteBtn.hidden = !(edit && missingCount > 0);
      muteBtn.textContent = '屏蔽未在 Predict 查到 (' + missingCount + ')';
    }
    const delBtn = $('w-deleted-btn');
    if (delBtn) {
      delBtn.hidden = deletedCount <= 0;
      delBtn.textContent = '已删除 (' + deletedCount + ')';
    }
    const pool = (w.accounts || []).filter((a) => showMuted || !a.muted);
    // Quick filter pills with live counts
    const quickWrap = $('w-quick-filters');
    if (quickWrap) {
      const defs = [
        ['all', '全部'],
        ['follow', '跟单中'],
        ['independent_ratio', '独立比例'],
        ['watch_only', '仅观察'],
        ['has_bal', '有余额'],
        ['whale', '大额 ≥1000 U'],
        ['has_bet', '有投注'],
        ['has_perf', '有盈亏'],
        ['loss_or_cool', '连亏/冷却'],
        ['zero_no_bet', '0 U 无投注'],
      ];
      const activeKey = onlyFollow && filterBy === 'all' ? 'follow' : filterBy;
      quickWrap.replaceChildren(...defs.map(([k, label]) => {
        const cnt = k === 'all' ? pool.length : pool.filter((a) => matchesWatchFilter(a, k, todayBjt)).length;
        const btn = h('button', {
          type: 'button',
          class: 'qchip' + (activeKey === k ? ' active' : ''),
          'aria-pressed': String(activeKey === k),
        }, label, h('span', { class: 'qcount', text: num(cnt, 0) }));
        btn.addEventListener('click', () => {
          if ($('w-filter')) $('w-filter').value = k;
          if ($('w-only-follow')) $('w-only-follow').checked = false;
          drawWatchAccounts();
        });
        return btn;
      }));
    }
    const cmpDefault = (a, b) => Number(!!a.muted) - Number(!!b.muted)
      || Number(b.follow) - Number(a.follow)
      || Number(!a.name) - Number(!b.name)
      || String(a.name || '').localeCompare(String(b.name || ''))
      || String(a.address).localeCompare(String(b.address));
    const accounts = pool
      .filter((a) => {
        if (onlyFollow && !a.follow) return false;
        if (!matchesWatchFilter(a, filterBy, todayBjt)) return false;
        if (q) {
          const hit = String(a.address || '').toLowerCase().includes(q)
            || String(a.name || '').toLowerCase().includes(q)
            || String(GROUP[a.group] || a.group || '').toLowerCase().includes(q)
            || String(a.tier_label || '').toLowerCase().includes(q);
          if (!hit) return false;
        }
        return true;
      })
      .sort((a, b) => {
        const mutedCmp = Number(!!a.muted) - Number(!!b.muted);
        if (mutedCmp !== 0) return mutedCmp;
        const pa = a.my_perf;
        const pb = b.my_perf;
        const k = sortState.key;
        const dir = sortState.dir;
        const mul = dir === 'asc' ? 1 : -1;
        if (k === 'ratio') {
          const ra = a.ratio_info && a.ratio_info.effective_ratio;
          const rb = b.ratio_info && b.ratio_info.effective_ratio;
          return cmpOptDec(ra, rb, dir) || cmpDefault(a, b);
        }
        if (k === 'open_cost') {
          return cmpOptDec(a.open_cost, b.open_cost, dir) || cmpDefault(a, b);
        }
        if (k === 'cash') {
          return cmpOptDec(a.cash, b.cash, dir) || cmpDefault(a, b);
        }
        if (k === 'bet') {
          return cmpOptNum(a.last_bet_ms || null, b.last_bet_ms || null, dir) || cmpDefault(a, b);
        }
        if (k === 'pnl') {
          return cmpOptNum(pa && pa.settled ? pa.pnl_num : null, pb && pb.settled ? pb.pnl_num : null, dir)
            || cmpDefault(a, b);
        }
        if (k === 'rate') {
          return cmpOptNum(pa ? pa.win_rate : null, pb ? pb.win_rate : null, dir)
            || cmpOptNum(pa ? pa.rounds : 0, pb ? pb.rounds : 0, 'desc')
            || cmpDefault(a, b);
        }
        if (k === 'rounds') {
          return cmpOptNum(pa ? pa.rounds : 0, pb ? pb.rounds : 0, dir) || cmpDefault(a, b);
        }
        if (k === 'name') {
          const na = String(a.name || '').trim();
          const nb = String(b.name || '').trim();
          if (!na && !nb) return mul * String(a.address).localeCompare(String(b.address));
          if (!na) return 1;
          if (!nb) return -1;
          return mul * na.localeCompare(nb) || cmpDefault(a, b);
        }
        if (k === 'group') {
          const ga = String(GROUP[a.group] || a.group || '');
          const gb = String(GROUP[b.group] || b.group || '');
          return mul * ga.localeCompare(gb) || cmpDefault(a, b);
        }
        if (k === 'follow') {
          return mul * (Number(!!a.follow) - Number(!!b.follow)) || cmpDefault(a, b);
        }
        if (k === 'tier') {
          const ra = TIER_RANK[a.tier || 'normal'] ?? 9;
          const rb = TIER_RANK[b.tier || 'normal'] ?? 9;
          return mul * (ra - rb) || cmpDefault(a, b);
        }
        if (k === 'hops') {
          return cmpOptNum(a.hops || null, b.hops || null, dir) || cmpDefault(a, b);
        }
        return cmpDefault(a, b);
      });
    const visibleTotal = pool.length;
    const mutedPart = mutedCount > 0 && !showMuted ? ' · 已隐藏屏蔽 ' + mutedCount + ' 个' : '';
    const limitPart = w.follow_limit ? ' / ' + w.follow_limit : '';
    $('w-follow').textContent = (q || onlyFollow || filterBy !== 'all')
      ? '显示 ' + accounts.length + ' / ' + visibleTotal + ' 个（跟单 ' + w.follow_count + limitPart + ' 个' + mutedPart + '）'
      : '跟单 ' + w.follow_count + limitPart + ' 个' + mutedPart;
    const summaryBar = $('w-summary-bar');
    if (summaryBar) {
      let followCnt = 0;
      let indepRatioCnt = 0;
      let posCashCnt = 0;
      let betCnt = 0;
      let sumCash = 0;
      for (const a of accounts) {
        if (a.follow && !a.muted) followCnt += 1;
        if (a.rule && a.rule.ratio !== undefined && a.rule.ratio !== null) indepRatioCnt += 1;
        if (isPositiveRawCash(a)) {
          posCashCnt += 1;
          const c = Number(a.cash);
          if (Number.isFinite(c)) sumCash += c;
        }
        if (a.last_bet_ms && Number(a.last_bet_ms) > 0) betCnt += 1;
      }
      const gr = w.global_risk || {};
      const globalRatioText = gr.ratio && Number(gr.ratio) > 0
        ? formatRatioPct(gr.ratio) + '（' + (gr.sizing_mode_cn || '按比例') + '）'
        : '固定 ' + usd(gr.fixed || 0);
      summaryBar.replaceChildren(
        h('span', null, '当前显示 ', h('strong', { text: num(accounts.length, 0) }), ' / ', num(visibleTotal, 0), ' 个'),
        h('span', null, '跟单中 ', h('strong', { text: num(followCnt, 0) })),
        h('span', null, '全局默认 ', h('strong', { text: globalRatioText }), ' · 独立比例 ', h('strong', { text: num(indepRatioCnt, 0) }), ' 个'),
        h('span', null, '有余额 ', h('strong', { text: num(posCashCnt, 0) }), '（合计 ', h('strong', { text: usd(sumCash) }), '）'),
        h('span', null, '有投注 ', h('strong', { text: num(betCnt, 0) })),
        h('span', { class: 'muted', text: '提示：点击「生效比例」「最近确认现金」「最近投注」「我的盈亏」等列标题可一键切换升/降序' }),
      );
    }
    updateBatchBar(accounts);
    const allChecked = accounts.length > 0 && accounts.every((a) => watchSelected.has(a.address));
    const someChecked = accounts.some((a) => watchSelected.has(a.address));
    const selectAllCb = edit ? h('input', {
      type: 'checkbox',
      'aria-label': '全选当前显示的账号',
      title: '全选 / 取消全选当前显示的账号',
    }) : null;
    if (selectAllCb) {
      selectAllCb.checked = allChecked;
      selectAllCb.indeterminate = !allChecked && someChecked;
      selectAllCb.addEventListener('change', () => {
        if (selectAllCb.checked) {
          for (const a of accounts) watchSelected.add(a.address);
        } else {
          for (const a of accounts) watchSelected.delete(a.address);
        }
        drawWatchAccounts();
      });
    }
    const delMini = (a) => {
      const can = a.can_delete !== false;
      const btn = h('button', {
        type: 'button',
        class: 'mini danger',
        'data-delete-address': a.address,
        title: can ? '从观察名单删除（不删历史订单与复盘，随时可恢复）' : (a.delete_block_reason || '当前有持仓或未结订单，暂不能删除'),
        text: '删除',
      });
      if (!can) btn.disabled = true;
      return btn;
    };
    put('w-accounts', table([
      edit && {
        cls: 'chk-col',
        head: selectAllCb,
        cell: (a) => {
          const cb = h('input', {
            type: 'checkbox',
            'data-select-addr': a.address,
            'aria-label': '选择 ' + (a.name || short(a.address)),
          });
          cb.checked = watchSelected.has(a.address);
          cb.addEventListener('change', () => {
            if (cb.checked) watchSelected.add(a.address);
            else watchSelected.delete(a.address);
            const allNow = accounts.length > 0 && accounts.every((x) => watchSelected.has(x.address));
            const someNow = accounts.some((x) => watchSelected.has(x.address));
            if (selectAllCb) {
              selectAllCb.checked = allNow;
              selectAllCb.indeterminate = !allNow && someNow;
            }
            updateBatchBar(accounts);
          });
          return cb;
        },
      },
      { label: '名称', sortKey: 'name', cell: accountNameCell },
      { label: '分组', sortKey: 'group', cell: (a) => h('span', { title: a.group || '' }, GROUP[a.group] || a.group || '—') },
      { label: '地址', cell: (a) => address(a.address) },
      {
        label: '跟单权限',
        sortKey: 'follow',
        cell: (a) => (a.muted
          ? chip('neutral', '已屏蔽')
          : (a.follow ? chip('good', followed) : '仅观察')),
      },
      { label: '跟单模式', cell: sizingModeCell },
      { label: '生效比例', sortKey: 'ratio', cell: effectiveRatioCell },
      { label: '实际比例 / 偏差', cell: actualRatioCell },
      { label: '单笔 / 单场上限', num: true, cell: capCell },
      { label: '持仓成本', num: true, sortKey: 'open_cost', cell: openCostCell },
      { label: '今日盈亏', num: true, cell: todayPnlCell },
      { label: '我的跟单（胜率）', sortKey: 'rate', cell: myPerfRateCell },
      { label: '我的盈亏', num: true, sortKey: 'pnl', cell: myPerfPnlCell },
      { label: '独立风控', wrap: true, cell: walletRuleCell },
      { label: '监控分层', sortKey: 'tier', cell: tierCell },
      { label: '最近投注', sortKey: 'bet', cell: lastBetCell },
      { label: '最近确认现金', num: true, sortKey: 'cash', sortTitle: '点击按「最近确认现金」切换升/降序（未知金额自动排在末尾）', cell: cashCell },
      { label: '资金路径', num: true, sortKey: 'hops', cell: (a) => (a.hops ? a.hops + ' 跳' : '—') },
      edit && {
        label: '操作',
        cell: (a) => {
          if (a.muted) {
            return h('span', { class: 'act-group' },
              mini('取消屏蔽', { 'data-mute-address': a.address, 'data-mute': 'false' }),
              delMini(a));
          }
          const sleeping = a.tier === 'low' || a.tier === 'dormant';
          const hasIndepRatio = !!(a.rule && a.rule.ratio !== undefined && a.rule.ratio !== null);
          const btns = [
            mini('修改比例', { 'data-ratio-address': a.address }),
            mini('风控', { 'data-rule-address': a.address }),
          ];
          if (hasIndepRatio) {
            btns.push(mini('恢复全局比例', { 'data-reset-ratio-address': a.address }));
          }
          if (a.net_tracking_count > 0 || a.has_open_position) {
            btns.push(mini('持仓偏差', { 'data-jump-positions': a.address }));
          }
          btns.push(
            mini('历史交易', { 'data-jump-decisions': a.address }),
            mini(a.follow ? '取消跟单' : '跟单', { 'data-address': a.address, 'data-follow': String(!a.follow) }),
            sleeping
              ? mini('唤醒', { 'data-wake-address': a.address, 'data-refresh': 'false' })
              : mini('刷新', { 'data-wake-address': a.address, 'data-refresh': 'true' }),
            mini('屏蔽', { 'data-mute-address': a.address, 'data-mute': 'true' }),
            delMini(a),
          );
          return h('span', { class: 'act-group' }, ...btns);
        },
      },
    ].filter(Boolean), accounts, {
      tableClass: 'watch-table',
      rowClass: (a) => (a.muted ? 'dim' : (a.follow ? 'row-follow' : null)),
      empty: (q || onlyFollow || filterBy !== 'all') ? '没有符合条件的账号' : '没有观察账号',
      sort: {
        key: sortState.key,
        dir: sortState.dir,
        onSort: toggleWatchSort,
      },
    }));
  }
  function renderWatch(w) {
    watchView = w;
    const block = blockText(w.head);
    const head = block ? '，截至区块 ' + block : '';
    const mutedPart = Number(w.muted_count || 0) > 0 ? '，已屏蔽 ' + w.muted_count + ' 个' : '';
    const deletedPart = Number(w.deleted_count || 0) > 0 ? '，已删除 ' + w.deleted_count + ' 个' : '';
    $('w-sub').textContent = '图谱账号 ' + w.accounts.length + ' 个' + mutedPart + deletedPart + '，待复核 ' + w.candidates.length + ' 个，公共路径地址 ' + w.public + ' 个，合约 ' + w.contracts + ' 个，外部大额阈值 ' + usd(w.threshold) + head;
    const edit = editable();
    $('w-note').textContent = edit
      ? '跟单权限、监控分层和交易风控彼此独立：进入“低频监控”绝不代表取消跟单，实时成交与 USDT 转入监听始终保持开启；已屏蔽账号默认隐藏但不影响自动关联查询；已删除账号将彻底停止监控与自动发现（保留历史订单与复盘，随时可恢复或重新导入）。'
      : '机器人换上新版本后，才能在这里修改跟单名单和导入地址（' + (w.live ? '实盘：sudo bash live.sh start' : '重启模拟盘') + '）。';
    const trimmed = Array.isArray(w.historical_trimmed) ? w.historical_trimmed : [];
    const trimEl = $('w-trimmed-note');
    if (trimEl) {
      if (trimmed.length > 0) {
        const dropped = trimmed.flatMap((x) => x.dropped || []);
        trimEl.hidden = false;
        trimEl.textContent = '历史审计提醒：旧版 50 上限曾在重启时移出 ' + dropped.length + ' 个跟单账号（'
          + dropped.slice(0, 5).map(short).join('、') + (dropped.length > 5 ? ' 等' : '')
          + '）。系统不会自动重新开启实盘跟单，请按需在下方手动核对。';
      } else {
        trimEl.hidden = true;
        trimEl.textContent = '';
      }
    }
    const ms = w.monitor_summary || {};
    const tc = w.tier_config || {};
    const enabled = tc.enabled !== false;
    if ($('tier-mode-state')) {
      put('tier-mode-state', chip(enabled ? 'good' : 'neutral', enabled ? '智能降频：已开启' : '智能降频：已关闭（完整监控）'));
    }
    if ($('tier-toggle')) {
      $('tier-toggle').textContent = enabled ? '关闭智能降频（恢复完整监控）' : '开启智能降频';
      $('tier-toggle').disabled = !edit;
    }
    if ($('w-monitor-kpis')) {
      put('w-monitor-kpis',
        kpi('观察账号', num(ms.total_accounts ?? w.accounts.length, 0), '跟单 ' + num(ms.follow_count ?? w.follow_count, 0) + ' / ' + num(ms.follow_limit ?? w.follow_limit ?? 100, 0)),
        kpi('🟢 重点监控', num(ms.priority || 0, 0), '持仓 / 活跃 / 已唤醒'),
        kpi('🔵 正常监控', num(ms.normal || 0, 0), '有余额 / 常规核验'),
        kpi('🟡 低频监控', num(ms.low || 0, 0), '每 ' + num(tc.lowPollMins || 30, 0) + ' 分钟补查'),
        kpi('⚪ 长期休眠', num(ms.dormant || 0, 0), '每 ' + num(tc.dormantPollHours || 6, 0) + ' 小时补查'),
        kpi('今日自动唤醒', num(ms.woken_today || 0, 0), '异常 ' + num(ms.error_count || 0, 0) + ' · 待首查 ' + num(ms.pending_count || 0, 0)),
      );
    }
    if ($('w-monitor-sub')) {
      const sweep = ms.last_full_sweep_ms ? formatActivityTime(ms.last_full_sweep_ms) : '尚未完成首轮全量巡检';
      $('w-monitor-sub').textContent = '最近完整巡检：' + sweep + ' · 低频阈值：连续确认 0 U 且 ' + num(tc.lowIdleHours || 24, 0) + ' 小时无活动 · 休眠阈值：仅观察且 ' + num(tc.dormantIdleDays || 7, 0) + ' 天零余额无活动 · 后台并发：' + num(tc.signerConcurrency || 2, 0);
    }
    $('import-check').disabled = !edit;
    const auto = !!w.follow_auto;
    put('auto-state', chip(auto ? 'good' : 'neutral', auto ? '已打开' : '已关闭'));
    $('auto-note').textContent = '打开后，机器人核实的新关联账号（资金来自观察账号，并且已是 Predict 账号）会自动加入跟单'
      + (w.live ? '，满足跟单条件时用执行钱包的真钱下单' : '')
      + '。每加入一个都发 Telegram 提醒，可以在下面的表格里取消。只对打开后核实的账号生效，打开前已经在观察的账号不变；待复核地址要等核实后才会加入。';
    $('auto-toggle').textContent = auto ? '关闭自动跟单' : '打开自动跟单';
    $('auto-toggle').className = auto ? '' : 'primary';
    $('auto-toggle').disabled = !edit;
    drawWatchAccounts();
    put('w-candidates', table([
      { label: '地址', cell: (c) => address(c.address) },
      { label: '原因', wrap: true, cell: (c) => c.reason },
      { label: '最近转入', num: true, cell: (c) => (c.bnb ? (c.amount === null || c.amount === undefined ? '—' : num(c.amount, 6) + ' BNB') : usd(c.amount)) },
      { label: '来源', cell: (c) => address(c.from) },
      { label: '时间', cell: (c) => when(c.time_ms) },
      { label: '跳数', num: true, cell: (c) => c.hops },
      { label: '已尝试', num: true, cell: (c) => c.attempts },
      { label: '下次复核', cell: (c) => when(c.next_ms) },
      edit && { label: '操作', cell: (c) => mini('确认并跟单', { 'data-address': c.address, 'data-follow': 'true' }) },
    ].filter(Boolean), w.candidates, { empty: '没有待复核地址' }));
    drawPoly(w);
    drawFunders(w);
    const external = Object.entries(w.external_above || {}).sort((a, b) => Number(b[1]) - Number(a[1]));
    put('w-external', table([
      { label: '地址', cell: (e) => address(e[0]) },
      { label: '余额', num: true, cell: (e) => usd(e[1]) },
      edit && { label: '操作', cell: (e) => mini('导入…', { 'data-import': e[0] }) },
    ].filter(Boolean), external, { empty: '没有超过阈值的外部余额' }));
    const accNames = new Map((w.accounts || []).map((a) => [String(a.address || '').toLowerCase(), a.name || '']));
    const marks = Array.isArray(w.marks) ? w.marks : [];
    put('w-marks', table([
      { label: '账号', cell: (m) => who(m.address, accNames.get(String(m.address || '').toLowerCase()) || '') },
      { label: '分组', cell: (m) => GROUP[m.group] || m.group || '—' },
      { label: '现金', num: true, cell: (m) => usd(m.cash) },
      { label: '可跟踪持仓估值', num: true, cell: (m) => (m.tracked_position_value === null || m.tracked_position_value === undefined ? '未知' : usd(m.tracked_position_value)) },
      { label: '截至', cell: (m) => m.as_of || '—' },
    ], marks, { empty: '还没有余额估值' }));
  }

  // ---------- follow list ----------
  // The server says what saving would do, the person confirms, then it saves. Returns true
  // once saved. `report` shows a refusal. `opts` may carry `baseRevision` (must match the
  // check's revision so concurrent edits in another window cannot be silently undone) and
  // `stillValid` (returns false if the user edited the form or logged out in flight).
  async function saveFollow(items, report = (text) => flash(text, 'bad'), opts = {}) {
    const { baseRevision = null, stillValid = () => true } = opts;
    const session = token;
    const sGen = sessionGen;
    const aGen = actionGen;
    const valid = () => !!token && token === session && sGen === sessionGen && aGen === actionGen && stillValid();
    try {
      const plan = await api('/api/follow', 'POST', { items, check: true });
      if (!valid()) return false;
      if (baseRevision && plan.revision && plan.revision !== baseRevision) {
        report('跟单名单刚才已在其他窗口或设备修改，已刷新最新列表，请重新核对后再操作');
        refresh();
        return false;
      }
      const problems = [
        ...plan.rows.filter((r) => r.refused).map((r) => short(r.address) + '：' + r.refused),
        ...plan.problems,
      ];
      if (problems.length) {
        report(problems.join('；'));
        return false;
      }
      const rows = plan.rows.filter((r) => r.changes);
      if (!rows.length) {
        report('没有改动');
        return false;
      }
      const adds = rows.filter((r) => r.follow && !r.followed).length;
      const drops = rows.filter((r) => !r.follow && r.followed).length;
      const lines = rows.map((r) => r.text);
      lines.push('');
      if (adds) {
        const who = adds > 1 ? '这些账号' : '这个账号';
        lines.push(plan.live
          ? '注意：加入跟单后，' + who + '主动买入满足跟单条件时，机器人会用执行钱包的真钱下单。'
          : '加入跟单后，' + who + '主动买入满足跟单条件时，模拟盘会跟单。');
      }
      if (drops) lines.push('取消跟单后不再跟' + (drops > 1 ? '它们' : '它') + '开新仓，已有持仓仍跟随它减仓。');
      if (rows.some((r) => r.state !== 'account')) lines.push('新加的账号一般 15 秒内开始实时跟踪。');
      lines.push('保存后从机器人的下一笔决策起生效，Telegram 会收到提醒。跟单账号 ' + plan.before + ' → ' + plan.count + ' 个。');
      const ok = await confirmed({
        title: adds ? (plan.live ? '加入实盘跟单？' : '加入跟单？') : '保存改动？',
        text: lines.join('\n'),
        ok: adds ? '确认跟单' : '确认保存',
        danger: adds && plan.live,
      });
      if (!ok || !valid()) return false;
      if (!plan.revision) {
        report('缺少跟单名单版本号，请刷新页面核对后再保存');
        refresh();
        return false;
      }
      const view = await api('/api/follow', 'POST', { items, revision: plan.revision });
      if (!token || token !== session || sGen !== sessionGen) return false;
      controlGen += 1;
      drawn.delete('watch');
      if (tab === 'watch') renderWatch(view);
      const done = view.changes || [];
      flash(done.length > 3 ? '已保存 ' + done.length + ' 项改动' : '已保存：' + done.join('；'), 'ok');
      refresh();
      return true;
    } catch (err) {
      if (err instanceof AuthError) {
        logout('令牌已失效，请重新输入');
        return false;
      }
      if (valid()) {
        report(err.message);
        if (err.message && err.message.includes('其他窗口或设备修改')) refresh();
      }
      return false;
    }
  }
  let ratioWallet = null;
  let ratioRevision = null;
  function ratioError(text) {
    if (!$('ratio-error')) return;
    $('ratio-error').textContent = text || '';
    $('ratio-error').hidden = !text;
  }
  function currentRatioModalSelection() {
    const useIndep = $('rm-independent') && $('rm-independent').checked;
    if (!useIndep) {
      return { ok: true, clear_ratio: true, ratio: null };
    }
    const raw = $('ratio-pct-input') ? $('ratio-pct-input').value : '';
    const parsed = parseRatioInput(raw, '独立跟单比例');
    if (!parsed.ok) return { ok: false, error: parsed.error };
    return { ok: true, clear_ratio: false, ratio: parsed.value };
  }
  function renderRatioLivePreview() {
    const box = $('ratio-live-preview');
    if (!box || !watchView || !ratioWallet) return;
    const acc = accountOf(watchView, ratioWallet);
    if (!acc) return;
    const gr = watchView.global_risk || {};
    const er = acc.effective_rule || {};
    const own = acc.rule || {};
    const set = (v) => v !== undefined && v !== null && Number(v) > 0;
    // A fixed amount of the wallet's own goes before the global ratio.
    const ownFixed = set(own.fixed) && !set(own.ratio);
    const useIndep = $('rm-independent') && $('rm-independent').checked;
    if ($('ratio-input-wrap')) $('ratio-input-wrap').hidden = !useIndep;
    const curRaw = $('ratio-pct-input') ? $('ratio-pct-input').value.trim().replace(/[%％]+$/, '') : '';
    for (const btn of document.querySelectorAll('#ratio-dialog [data-ratio-preset]')) {
      btn.classList.toggle('active', useIndep && curRaw === btn.dataset.ratioPreset);
    }
    let effRatioDec = null;
    let sourceLabel = '';
    if (useIndep) {
      const p = parseRatioInput($('ratio-pct-input').value, '独立跟单比例');
      if (!p.ok) {
        box.replaceChildren(h('p', { class: 'muted small', text: '请输入大于 0% 且不超过 100% 的独立比例以查看实时测算示例。' }));
        return;
      }
      effRatioDec = p.value;
      sourceLabel = formatRatioPct(effRatioDec) + '（独立比例 · 内部值 ' + effRatioDec + '）';
    } else if (ownFixed) {
      box.replaceChildren(h('p', { class: 'small', text: '这个钱包现在每单固定 ' + usd(own.fixed) + '（在「风控」里单独设的），不按比例跟单。选这一项保存不会改变它：要按比例跟，请选「使用独立比例」；要回到全局设置，请到「风控」里清掉固定金额。' }));
      return;
    } else if (gr.ratio && Number(gr.ratio) > 0) {
      effRatioDec = String(gr.ratio);
      sourceLabel = formatRatioPct(effRatioDec) + '（继承全局默认比例）';
    } else {
      const fx = er.global_fixed ?? gr.fixed ?? 0;
      box.replaceChildren(h('p', { class: 'small', text: '继承全局默认：当前全局为固定金额模式（每单 ' + usd(fx) + '，单笔上限 ' + usd(er.max_order ?? gr.max_order) + '）。如需按比例跟单，请选「使用独立比例」或在总览页切换全局比例模式。' }));
      return;
    }
    const ratioBi = parseDecToBigInt(effRatioDec);
    const maxOrderStr = er.max_order ?? gr.max_order ?? '0';
    const maxOrderBi = parseDecToBigInt(maxOrderStr);
    const scale = 1000000000000000000n;
    const mode = own.sizingMode || gr.sizing_mode || 'target_cash';
    const by = SIZING_MODE_CN[mode] || '按比例';
    const grouped = (n) => n.toString().replace(/\B(?=(\d{3})+(?!\d))/g, ',');
    const over = (cashBi) => maxOrderBi !== null && maxOrderBi > 0n && cashBi > maxOrderBi;
    const head = [
      '实时测算：', h('strong', { text: sourceLabel }), ' · ', h('strong', { text: by }),
      ' · 单笔上限 ', h('strong', { text: usd(maxOrderStr) }),
    ];
    const note = ownFixed ? h('p', { class: 'small', text: '保存后去掉这个钱包每单固定 ' + usd(own.fixed) + ' 的设置，改为按比例。' }) : null;
    if (mode === 'balance') {
      // The amount follows our own cash and not what the trader buys.
      const cash = parseDecToBigInt(cashNow);
      let line = '每单用我们可用余额的 ' + formatRatioPct(effRatioDec) + '，和对方买多少无关。';
      if (cash !== null) {
        const raw = (cash * ratioBi) / scale;
        line += '现在可用 ' + usd(cashNow) + '，每单约 ' + bigIntToTrimmed(over(raw) ? maxOrderBi : raw, 2) + ' U' + (over(raw) ? '（已到单笔上限）' : '') + '。';
      }
      box.replaceChildren(
        h('div', { class: 'small' }, ...head, '（实盘仍严格受余额、最高买价与盘口深度限制）'),
        h('p', { class: 'small', text: line }),
        ...(note ? [note] : []),
      );
      return;
    }
    const byCash = mode === 'target_cash';
    const samples = [100n, 1000n, 10000n].map((size) => {
      const idealBi = (size * scale * ratioBi) / scale;
      // By shares, at 0.50 a share for the example. By cash, the amount itself.
      const costBi = byCash ? idealBi : idealBi / 2n;
      const capped = over(costBi);
      const execBi = !capped ? idealBi : (byCash ? maxOrderBi : maxOrderBi * 2n);
      const unit = byCash ? ' U' : ' 份';
      return {
        target: grouped(size) + unit,
        ideal: bigIntToTrimmed(idealBi, 2) + unit,
        cap: usd(maxOrderStr),
        exec: bigIntToTrimmed(execBi, 2) + unit + (capped ? '（受单笔上限约束）' : ''),
      };
    });
    const first = { target_cash: '对方买入金额', target_shares: '对方成交份额' }[mode] || '目标净仓';
    box.replaceChildren(
      h('div', { class: 'small' }, ...head, byCash
        ? '（实盘仍严格受余额、最高买价与盘口深度限制）'
        : '（下表按 0.50 U 均价示意，实盘仍严格受余额、最高买价与盘口深度限制）'),
      h('div', { class: 'ratio-preview-table' }, table([
        { label: first, num: true, cell: (r) => r.target },
        { label: byCash ? '我方预算' : '我方理想', num: true, cell: (r) => r.ideal },
        { label: '单笔上限', num: true, cell: (r) => r.cap },
        { label: '预计可买', num: true, cell: (r) => r.exec },
      ], samples)),
      ...(note ? [note] : []),
    );
  }
  function openRatioDialog(addr) {
    if (!watchView || !editable() || !$('ratio-dialog')) return;
    const acc = accountOf(watchView, addr);
    if (!acc) return;
    ratioDialogGen += 1;
    ratioWallet = addr;
    ratioRevision = watchView.wallet_rules_revision || null;
    const gr = watchView.global_risk || {};
    const ri = acc.ratio_info || {};
    const cs = polyAddress(addr) || checksumAddress(addr) || addr;
    const hasIndep = !!(acc.rule && acc.rule.ratio !== undefined && acc.rule.ratio !== null);
    const curEff = ri.display_cn || ri.display || (
      hasIndep
        ? formatRatioPct(acc.rule.ratio) + '（独立比例）'
        : (gr.ratio && Number(gr.ratio) > 0
          ? formatRatioPct(gr.ratio) + '（继承全局默认）'
          : '固定 ' + usd(gr.fixed || 0) + '（全局默认）')
    );
    $('ratio-title').textContent = '修改跟单比例 · ' + (acc.name || short(cs));
    $('ratio-sub').textContent = cs + ' · 当前生效：' + curEff + '（仅改比例，保留该钱包其余独立风控参数）';
    const globalLbl = gr.ratio && Number(gr.ratio) > 0
      ? '继承全局默认比例（当前全局 ' + formatRatioPct(gr.ratio) + '）'
      : '继承全局默认（当前全局固定 ' + usd(gr.fixed || 0) + '）';
    if ($('rm-global-label')) $('rm-global-label').textContent = globalLbl;
    $('rm-global').checked = !hasIndep;
    $('rm-independent').checked = hasIndep;
    $('ratio-pct-input').value = hasIndep
      ? decimalToPctInput(acc.rule.ratio)
      : (gr.ratio && Number(gr.ratio) > 0 ? decimalToPctInput(gr.ratio) : '5');
    if ($('ratio-eff-mode')) $('ratio-eff-mode').value = 'next_trade';
    if ($('ratio-reset')) $('ratio-reset').hidden = !hasIndep;
    ratioError('');
    $('ratio-save').disabled = false;
    if ($('ratio-reset')) $('ratio-reset').disabled = false;
    renderRatioLivePreview();
    $('ratio-dialog').showModal();
    if (hasIndep) $('ratio-pct-input').focus();
  }
  async function executeWalletRatioChange(wallet, nextRatio, clearRatio, effectiveMode, onErr, opts = {}) {
    const { closeModalOnDone = false, genCheck = null } = opts;
    const sGen = sessionGen;
    const aGen = ++actionGen;
    const valid = () => sGen === sessionGen && aGen === actionGen && (!genCheck || genCheck());
    try {
      const payload = {
        wallet,
        clear_ratio: !!clearRatio,
        effective_mode: effectiveMode || 'next_trade',
        check: true,
      };
      if (!clearRatio && nextRatio !== null && nextRatio !== undefined) payload.ratio = nextRatio;
      const pv = await api('/api/wallet-ratio', 'POST', payload);
      if (!valid()) return false;
      if (pv.unchanged && effectiveMode !== 'reevaluate_now') {
        onErr('比例未发生变化，无需保存');
        return false;
      }
      if (!pv.revision) {
        onErr('缺少服务端风控版本号，请刷新页面后重试');
        return false;
      }
      const lines = [
        '钱包：' + (pv.name || short(pv.wallet)) + '（' + (pv.eip55 || pv.wallet) + '）',
        '跟单比例：' + pv.old_ratio_cn + ' → ' + pv.new_ratio_cn,
        '计算口径：' + (pv.sizing_mode_cn || '—'),
        '生效时机：' + (pv.effective_mode_cn || '下一笔合格交易'),
      ];
      if (Array.isArray(pv.positions) && pv.positions.length > 0) {
        const effTargetText = (pv.total_effective_target_qty !== undefined
          && String(pv.total_effective_target_qty) !== String(pv.total_target_qty))
          ? '（计入比例有效基数 ' + num(pv.total_effective_target_qty, 4) + ' 份，已扣除旧仓基线）'
          : '';
        lines.push(
          '当前活跃仓位：目标净持仓 ' + num(pv.total_target_qty, 4) + ' 份' + effTargetText + ' · 我方当前 ' + num(pv.total_our_qty, 4) + ' 份',
          '理论理想持仓：' + num(pv.total_old_desired_qty, 4) + ' → ' + num(pv.total_new_desired_qty, 4) + ' 份（差额 ' + num(pv.total_possible_delta_shares, 4) + ' 份，估算新增资金 ' + usd(pv.est_added_cash) + '）',
        );
      } else {
        lines.push('当前该钱包无活跃持仓。');
      }
      if (pv.has_unresolved_orders) {
        lines.push('在途订单：待确认 ' + num(pv.pending_orders_count, 0) + ' 笔 · 状态未知 ' + num(pv.unknown_orders_count, 0) + ' 笔（不会撤改旧单）');
      }
      for (const w of (pv.risk_warnings || [])) lines.push('注意：' + w);
      const isReeval = pv.effective_mode === 'reevaluate_now';
      const title = clearRatio
        ? '确认恢复全局默认比例？'
        : (isReeval ? '确认修改比例并立即重新评估快照？' : '确认修改单钱包跟单比例？');
      const ok = await confirmed({
        title,
        text: lines.join('\n') + '\n\n保存后绝不会自动买入或卖出已有持仓，Telegram 会收到通知。',
        ok: clearRatio ? '确认恢复全局' : (isReeval ? '确认修改并重评快照' : '确认修改比例'),
        danger: !!(watchView && watchView.live) && (pv.raised || isReeval),
      });
      if (!ok || !valid()) return false;
      const commitPayload = {
        wallet,
        clear_ratio: !!clearRatio,
        effective_mode: effectiveMode || 'next_trade',
        check: false,
        revision: pv.revision,
        global_risk_revision: pv.global_risk_revision || (watchView && watchView.global_risk_revision) || '',
      };
      if (!clearRatio && nextRatio !== null && nextRatio !== undefined) commitPayload.ratio = nextRatio;
      const view = await api('/api/wallet-ratio', 'POST', commitPayload);
      if (sGen !== sessionGen) return false;
      controlGen += 1;
      drawn.delete('watch');
      if (tab === 'watch') renderWatch(view);
      if (closeModalOnDone && $('ratio-dialog') && $('ratio-dialog').open) {
        $('ratio-dialog').close();
        ratioWallet = null;
        ratioRevision = null;
      }
      flash(view.summary || (clearRatio ? '已恢复该钱包为全局默认比例' : '单钱包跟单比例已保存'), 'ok');
      refresh();
      return true;
    } catch (err) {
      if (err instanceof AuthError) {
        logout('令牌已失效，请重新输入');
        return false;
      }
      if (valid()) {
        onErr(err.message || '修改失败');
        if (err.message && err.message.includes('其他窗口或设备修改')) refresh();
      }
      return false;
    }
  }
  if ($('rm-global')) $('rm-global').addEventListener('change', () => { ratioError(''); renderRatioLivePreview(); });
  if ($('rm-independent')) {
    $('rm-independent').addEventListener('change', () => {
      ratioError('');
      renderRatioLivePreview();
      if ($('ratio-pct-input')) $('ratio-pct-input').focus();
    });
  }
  if ($('ratio-pct-input')) {
    $('ratio-pct-input').addEventListener('input', () => {
      if ($('rm-independent')) $('rm-independent').checked = true;
      ratioError('');
      renderRatioLivePreview();
    });
  }
  for (const btn of document.querySelectorAll('#ratio-dialog [data-ratio-preset]')) {
    btn.addEventListener('click', () => {
      if ($('rm-independent')) $('rm-independent').checked = true;
      if ($('ratio-pct-input')) $('ratio-pct-input').value = btn.dataset.ratioPreset;
      ratioError('');
      renderRatioLivePreview();
    });
  }
  if ($('ratio-cancel')) {
    $('ratio-cancel').addEventListener('click', () => {
      ratioDialogGen += 1;
      ratioWallet = null;
      ratioRevision = null;
      $('ratio-dialog').close();
    });
  }
  if ($('ratio-reset')) {
    $('ratio-reset').addEventListener('click', async () => {
      if (!ratioWallet) return;
      const gen = ratioDialogGen;
      const w = ratioWallet;
      $('ratio-save').disabled = true;
      $('ratio-reset').disabled = true;
      ratioError('');
      try {
        await executeWalletRatioChange(w, null, true, 'next_trade', ratioError, {
          closeModalOnDone: true,
          genCheck: () => gen === ratioDialogGen,
        });
      } finally {
        if (gen === ratioDialogGen) {
          $('ratio-save').disabled = false;
          $('ratio-reset').disabled = false;
        }
      }
    });
  }
  if ($('ratio-form')) {
    $('ratio-form').addEventListener('submit', async (e) => {
      e.preventDefault();
      if (!ratioWallet) return;
      const sel = currentRatioModalSelection();
      if (!sel.ok) return ratioError(sel.error);
      const effMode = $('ratio-eff-mode') ? $('ratio-eff-mode').value : 'next_trade';
      const gen = ratioDialogGen;
      const w = ratioWallet;
      $('ratio-save').disabled = true;
      if ($('ratio-reset')) $('ratio-reset').disabled = true;
      ratioError('');
      try {
        await executeWalletRatioChange(w, sel.ratio, sel.clear_ratio, effMode, ratioError, {
          closeModalOnDone: true,
          genCheck: () => gen === ratioDialogGen,
        });
      } finally {
        if (gen === ratioDialogGen) {
          $('ratio-save').disabled = false;
          if ($('ratio-reset')) $('ratio-reset').disabled = false;
        }
      }
    });
  }

  let ruleWallet = null;
  // The cluster page the open form was filled from. What the form leaves empty falls back to
  // the global limits in it, so the server checks that those are still in force as well.
  let ruleBase = null;
  function ruleError(text) {
    $('rule-error').textContent = text || '';
    $('rule-error').hidden = !text;
  }
  function openWalletRule(addr) {
    if (!watchView || !editable()) return;
    const acc = accountOf(watchView, addr);
    if (!acc) return;
    ruleDialogGen += 1;
    ruleWallet = addr;
    ruleBase = watchView;
    const r = acc.rule || {};
    $('rule-title').textContent = '单钱包风控 · ' + (acc.name || short(addr));
    $('rule-sub').textContent = (polyAddress(addr) || checksumAddress(addr) || addr) + '（留空项沿用全局风控；比例统一填百分比，如 5 表示 5%；立即从下一笔决策生效）';
    $('wr-ratio').value = r.ratio !== undefined && r.ratio !== null ? decimalToPctInput(r.ratio) : '';
    if ($('wr-sizing-mode')) $('wr-sizing-mode').value = r.sizingMode || '';
    if ($('wr-catchup-enabled')) {
      $('wr-catchup-enabled').value = r.catchupEnabled === true ? 'true' : (r.catchupEnabled === false ? 'false' : '');
    }
    if ($('wr-small-fill-accum')) {
      $('wr-small-fill-accum').value = r.smallFillAccumulate === true ? 'true' : (r.smallFillAccumulate === false ? 'false' : '');
    }
    $('wr-fixed').value = r.fixed !== undefined && r.fixed !== null ? String(r.fixed) : '';
    $('wr-max-order').value = r.maxOrder !== undefined && r.maxOrder !== null ? String(r.maxOrder) : '';
    if ($('wr-max-balance-pct')) $('wr-max-balance-pct').value = r.maxBalancePct !== undefined && r.maxBalancePct !== null ? decimalToPctInput(r.maxBalancePct) : '';
    $('wr-max-market').value = r.maxMarket !== undefined && r.maxMarket !== null ? String(r.maxMarket) : '';
    if ($('wr-max-open-cost')) $('wr-max-open-cost').value = r.maxOpenCost !== undefined && r.maxOpenCost !== null ? String(r.maxOpenCost) : '';
    $('wr-chase').value = r.chase !== undefined && r.chase !== null ? String(r.chase) : '';
    if ($('wr-max-chase-pct')) $('wr-max-chase-pct').value = r.maxChasePct !== undefined && r.maxChasePct !== null ? decimalToPctInput(r.maxChasePct) : '';
    $('wr-max-price').value = r.maxPrice !== undefined && r.maxPrice !== null ? String(r.maxPrice) : '';
    $('wr-daily-loss').value = r.dailyLoss !== undefined && r.dailyLoss !== null ? String(r.dailyLoss) : '';
    $('wr-loss-streak').value = r.lossStreak !== undefined && r.lossStreak !== null ? String(r.lossStreak) : '';
    $('wr-cooldown-mins').value = r.cooldownMins !== undefined && r.cooldownMins !== null ? String(r.cooldownMins) : '';
    $('wr-follow-sell').value = r.followSell === true ? 'true' : (r.followSell === false ? 'false' : '');
    $('wr-allow-reversal').value = r.allowReversal === true ? 'true' : (r.allowReversal === false ? 'false' : '');
    $('wr-max-adds').value = r.maxAdds !== undefined && r.maxAdds !== null ? String(r.maxAdds) : '';
    if ($('wr-add-max-order')) $('wr-add-max-order').value = r.addMaxOrder !== undefined && r.addMaxOrder !== null ? String(r.addMaxOrder) : '';
    if ($('wr-add-min-interval')) $('wr-add-min-interval').value = r.addMinIntervalMs !== undefined && r.addMinIntervalMs !== null ? String(r.addMinIntervalMs) : '';
    // The buys of an account on Polymarket come another way, where this says nothing.
    $('wr-buy-quiet-row').hidden = !!polyAddress(addr);
    $('wr-buy-quiet').value = r.buyQuietMs !== undefined && r.buyQuietMs !== null ? String(r.buyQuietMs) : '';
    ruleError('');
    $('rule-save').disabled = false;
    $('rule-clear').disabled = false;
    $('rule-dialog').showModal();
    $('wr-ratio').focus();
  }
  // How the amount of an order is worked out for a wallet with `rule`, in the server's order:
  // the wallet's own ratio, else its own fixed amount, else the global setting.
  function walletSizing(rule, gr) {
    const r = rule || {};
    const set = (v) => v !== undefined && v !== null && Number(v) > 0;
    const mode = r.sizingMode || gr.sizing_mode || 'target_cash';
    const by = SIZING_MODE_CN[mode] || '按比例';
    if (set(r.ratio)) return { ratio: String(r.ratio), mode, text: formatRatioPct(r.ratio) + '（' + by + '）' };
    if (set(r.fixed)) return { fixed: String(r.fixed), text: '每单固定 ' + usd(r.fixed) };
    if (set(gr.ratio)) return { ratio: String(gr.ratio), mode, text: formatRatioPct(gr.ratio) + '（' + by + '，比例沿用全局）' };
    return { fixed: String(gr.fixed || 0), text: '每单固定 ' + usd(gr.fixed || 0) + '（沿用全局）' };
  }
  function orderCap(rule, gr) {
    const own = parseDecToBigInt(rule && rule.maxOrder);
    const all = parseDecToBigInt(gr.max_order);
    if (own === null || own <= 0n) return all;
    return all === null || own < all ? own : all;
  }
  // What one order comes to when the trader buys 100 shares at 0.50, with `cash` to spend and
  // no more than `cap` an order. Null where it cannot be told.
  function sizingSample(sizing, cap, cash) {
    const scale = 1000000000000000000n;
    let raw;
    if (sizing.fixed !== undefined) {
      raw = parseDecToBigInt(sizing.fixed);
    } else {
      const ratio = parseDecToBigInt(sizing.ratio);
      if (ratio === null) return null;
      if (sizing.mode === 'balance') {
        if (cash === null) return null;
        raw = (cash * ratio) / scale;
      } else {
        // 100 shares at 0.50 are 50 U. That share of the shares costs that share of the cash.
        raw = 50n * ratio;
      }
    }
    if (raw === null) return null;
    const capped = cap !== null && cap > 0n && raw > cap;
    return { cash: capped ? cap : raw, capped };
  }
  function sampleText(sample) {
    return '约 ' + bigIntToTrimmed(sample.cash, 2) + ' U' + (sample.capped ? '（已到单笔上限）' : '');
  }
  // The lines to confirm when a wallet's order amount is worked out differently from now on.
  // None for a ratio or a fixed amount of its own that only becomes smaller.
  function sizingChange(prev, rule, gr) {
    const before = walletSizing(prev, gr);
    const after = walletSizing(rule, gr);
    if (before.text === after.text) return [];
    const less = (a, b) => {
      const x = parseDecToBigInt(a);
      const y = parseDecToBigInt(b);
      return x !== null && y !== null && x <= y;
    };
    const own = (r, k) => r && r[k] !== undefined && r[k] !== null;
    const dropped = (own(prev, 'ratio') && !own(rule, 'ratio')) || (own(prev, 'fixed') && !own(rule, 'fixed'));
    const smaller = (before.fixed !== undefined && after.fixed !== undefined && less(after.fixed, before.fixed))
      || (before.ratio !== undefined && after.ratio !== undefined && before.mode === after.mode && less(after.ratio, before.ratio));
    if (smaller && !dropped) return [];
    const lines = ['下单金额的算法：' + before.text + ' → ' + after.text];
    const cash = parseDecToBigInt(cashNow);
    const was = sizingSample(before, orderCap(prev, gr), cash);
    const now = sizingSample(after, orderCap(rule, gr), cash);
    if (was && now) {
      const usesCash = before.mode === 'balance' || after.mode === 'balance';
      lines.push('试算（对方买入 100 份、均价 0.50，共 50 U' + (usesCash ? '；我们可用余额 ' + usd(cashNow) : '') + '）：每单' + sampleText(was) + ' → ' + sampleText(now));
    }
    if (after.mode === 'balance' && before.mode !== 'balance') {
      lines.push('按自身可用余额比例：每单用我们可用余额的 ' + formatRatioPct(after.ratio) + '，和对方买多少无关');
    }
    return lines;
  }
  function globalSizeText(gr) {
    const size = Number(gr.ratio || 0) > 0 ? '跟单比例 ' + formatRatioPct(gr.ratio) : '每单固定 ' + usd(gr.fixed || 0);
    return size + '，单笔上限 ' + usd(gr.max_order || 0);
  }
  // After a refusal because something was changed elsewhere. The form holds only this wallet's
  // own settings: other global limits can be taken in and shown. Settings of single wallets
  // that were changed would be overwritten, so for those the form has to be opened again.
  async function rebaseRule() {
    const fresh = await api('/api/watch');
    if (!ruleBase || fresh.wallet_rules_revision !== ruleBase.wallet_rules_revision) {
      return '打开这个窗口之后，单钱包风控在别处改过。没有保存。请取消后重新打开，核对后再改。';
    }
    ruleBase = fresh;
    return '打开这个窗口之后，全局设置在别处改过。没有保存。现在全局' + globalSizeText(fresh.global_risk || {}) + '。请核对后再点一次。';
  }
  async function submitWalletRule(rule) {
    if (!ruleWallet || !ruleBase) return;
    const wallet = ruleWallet;
    const revision = ruleBase.wallet_rules_revision || '';
    const global_risk_revision = ruleBase.global_risk_revision || '';
    const gen = ruleDialogGen;
    const sGen = sessionGen;
    $('rule-save').disabled = true;
    $('rule-clear').disabled = true;
    ruleError('');
    try {
      const view = await api('/api/wallet-rule', 'POST', { wallet, rule, revision, global_risk_revision });
      if (sGen !== sessionGen) return;
      controlGen += 1;
      drawn.delete('watch');
      if (tab === 'watch') renderWatch(view);
      if (gen === ruleDialogGen) {
        $('rule-dialog').close();
        ruleWallet = null;
        ruleBase = null;
      }
      // What was entered above a global limit is saved, and does not count for now.
      const over = view.overruled || [];
      flash(!rule ? '已恢复该钱包为全局风控' : ['单钱包独立风控已保存', ...over].join('。'), over.length ? 'warn' : 'ok');
      refresh();
    } catch (err) {
      if (err instanceof AuthError) return logout('令牌已失效，请重新输入');
      if (sGen === sessionGen && gen === ruleDialogGen) {
        ruleError(err.message);
        if (err.message && err.message.includes('其他窗口或设备修改')) {
          refresh();
          const text = await rebaseRule().catch(() => '');
          if (text && sGen === sessionGen && gen === ruleDialogGen) ruleError(text);
        }
      }
    } finally {
      if (sGen === sessionGen && gen === ruleDialogGen) {
        $('rule-save').disabled = false;
        $('rule-clear').disabled = false;
      }
    }
  }
  $('rule-cancel').addEventListener('click', () => {
    ruleDialogGen += 1;
    ruleWallet = null;
    ruleBase = null;
    $('rule-dialog').close();
  });
  $('rule-clear').addEventListener('click', async () => {
    if (!ruleWallet || !ruleBase) return;
    const acc = accountOf(ruleBase, ruleWallet);
    if (acc && acc.rule) {
      const gen = ruleDialogGen;
      const sGen = sessionGen;
      const ok = await confirmed({
        title: '清除单钱包独立风控？',
        text: '将移除 ' + (acc.name || short(ruleWallet)) + ' 的独立规则（' + (acc.rule_text || '独立限制') + '），恢复沿用全局风控：' + globalSizeText(ruleBase.global_risk || {}) + '。\n若此前设定了更严格的单笔金额、最高买价或单钱包日亏损上限，清除后将按全局上限生效。',
        ok: '确认恢复全局',
        danger: !!(watchView && watchView.live),
      });
      if (!ok || sGen !== sessionGen || gen !== ruleDialogGen) return;
    }
    submitWalletRule(null);
  });
  $('rule-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const rule = {};
    const bad = [];
    for (const [id, key, label, cap] of [
      ['wr-ratio', 'ratio', '跟单比例', false],
      ['wr-max-balance-pct', 'maxBalancePct', '单笔余额占比上限', true],
      ['wr-max-chase-pct', 'maxChasePct', '相对追价上限', true],
    ]) {
      const el = $(id);
      if (!el) continue;
      const t = el.value.trim();
      if (!t) continue;
      const p = parseRatioInput(t, label, cap);
      if (!p.ok) return ruleError(p.error);
      rule[key] = p.value;
    }
    for (const [id, key, label, isCount] of [
      ['wr-fixed', 'fixed', '每单金额', false],
      ['wr-max-order', 'maxOrder', '单笔上限', false],
      ['wr-max-market', 'maxMarket', '单场累计上限', false],
      ['wr-max-open-cost', 'maxOpenCost', '最大持仓成本', false],
      ['wr-chase', 'chase', '允许追价', false],
      ['wr-max-price', 'maxPrice', '最高买价', false],
      ['wr-daily-loss', 'dailyLoss', '日亏损上限', false],
      ['wr-add-max-order', 'addMaxOrder', '单次加仓上限', false],
      ['wr-loss-streak', 'lossStreak', '连亏冷却期数', true],
      ['wr-cooldown-mins', 'cooldownMins', '冷却时长', true],
      ['wr-max-adds', 'maxAdds', '同向加仓上限', true],
    ]) {
      const el = $(id);
      if (!el) continue;
      const t = el.value.trim();
      if (!t) continue;
      if (!(isCount ? COUNT : AMOUNT).test(t)) {
        bad.push(label);
      } else {
        rule[key] = isCount ? Number(t) : norm(t);
      }
    }
    if ($('wr-add-min-interval')) {
      const mit = $('wr-add-min-interval').value.trim();
      if (mit) {
        if (!/^\d{1,6}$/.test(mit) || Number(mit) > 300000) {
          bad.push('加仓最小间隔（0–300000 毫秒）');
        } else {
          rule.addMinIntervalMs = Number(mit);
        }
      }
    }
    const wait = $('wr-buy-quiet').value.trim();
    if (wait) {
      if (!/^\d{1,3}$/.test(wait) || Number(wait) > 250) bad.push('买入合并等待（0–250 毫秒）');
      else rule.buyQuietMs = Number(wait);
    }
    if (rule.maxAdds !== undefined && rule.maxAdds > 10) {
      bad.push('同向加仓上限（0–10）');
    }
    const smVal = $('wr-sizing-mode') ? $('wr-sizing-mode').value : '';
    if (smVal) rule.sizingMode = smVal;
    const ceVal = $('wr-catchup-enabled') ? $('wr-catchup-enabled').value : '';
    if (ceVal === 'true') rule.catchupEnabled = true;
    else if (ceVal === 'false') rule.catchupEnabled = false;
    const sfVal = $('wr-small-fill-accum') ? $('wr-small-fill-accum').value : '';
    if (sfVal === 'true') rule.smallFillAccumulate = true;
    else if (sfVal === 'false') rule.smallFillAccumulate = false;
    const fsVal = $('wr-follow-sell').value;
    if (fsVal === 'true') rule.followSell = true;
    else if (fsVal === 'false') rule.followSell = false;
    const arVal = $('wr-allow-reversal').value;
    if (arVal === 'true') rule.allowReversal = true;
    else if (arVal === 'false') rule.allowReversal = false;
    if (bad.length) return ruleError(bad.join('、') + '：格式不正确');
    if (rule.ratio !== undefined && rule.fixed !== undefined) {
      return ruleError('单钱包不能同时设置固定金额和跟单比例，请二选一');
    }
    if (rule.fixed !== undefined && rule.sizingMode === 'target_net_position') {
      return ruleError('单钱包设置为「按目标实时净持仓比例」时不能同时填固定金额，请改填跟单比例（如 5 表示 5%）');
    }
    if (!ruleWallet || !ruleBase) return;
    const gr = ruleBase.global_risk || {};
    const globalHasRatio = !!(gr.ratio && Number(gr.ratio) > 0);
    if (rule.sizingMode === 'target_net_position' && rule.ratio === undefined && !globalHasRatio) {
      return ruleError('当前全局为固定金额模式，单钱包启用「按目标实时净持仓比例」时必须填写独立跟单比例（如 5 表示 5%），否则无法生效');
    }
    const nextRule = Object.keys(rule).length ? rule : null;
    // BUG 26 & B07: Require explicit confirmation before saving high-risk per-wallet rule changes
    // (including setting a first independent ratio above global or switching from fixed to ratio).
    const acc = accountOf(ruleBase, ruleWallet);
    const prev = (acc && acc.rule) || {};
    const risks = [];
    if (rule.followSell === false && prev.followSell !== false) {
      risks.push('关闭跟随卖出：目标减仓或清仓时机器人将不再跟随卖出，仓位持有至结算');
    }
    if (rule.maxAdds > 0 && Number(prev.maxAdds || 0) < rule.maxAdds) {
      risks.push('允许同向加仓（最多 ' + rule.maxAdds + ' 次，同时受全局同向加仓上限约束）');
    }
    if (rule.sizingMode === 'target_net_position' && prev.sizingMode !== 'target_net_position') {
      risks.push('启用单钱包「按目标实时净持仓比例」模式：支持目标连续加仓同步与等比例跟卖（已有旧仓默认等待新轮）');
    }
    if (rule.catchupEnabled === true && prev.catchupEnabled !== true) {
      risks.push('开启单钱包漏单补齐：仅在下次目标合格主动买入时，按原限价与有效期补齐');
    }
    if (rule.smallFillAccumulate === true && prev.smallFillAccumulate !== true) {
      risks.push('开启单钱包小额合并累计：低于起订量的目标买入将暂存并在下次买入累计达标后合并下单');
    }
    if (rule.allowReversal === true && prev.allowReversal !== true) {
      risks.push('允许同场平仓后反手 / 重开');
    }
    risks.push(...sizingChange(prev, rule, gr));
    const raisedNum = (k, label, unit = '', isPct = false) => {
      const fmtVal = (v) => (isPct ? formatRatioPct(v) : (String(v) + unit));
      if (rule[k] !== undefined && prev[k] !== undefined && Number(rule[k]) > Number(prev[k])) {
        risks.push('调高' + label + '：' + fmtVal(prev[k]) + ' → ' + fmtVal(rule[k]));
      } else if (rule[k] === undefined && prev[k] !== undefined) {
        risks.push('移除独立' + label + '限制（原 ' + fmtVal(prev[k]) + '），恢复沿用全局');
      }
    };
    raisedNum('maxOrder', '单笔上限', ' U');
    raisedNum('maxBalancePct', '单笔余额占比上限', '', true);
    raisedNum('maxMarket', '单场累计上限', ' U');
    raisedNum('maxOpenCost', '最大持仓成本', ' U');
    raisedNum('addMaxOrder', '单次加仓上限', ' U');
    raisedNum('dailyLoss', '单钱包日亏损上限', ' U');
    raisedNum('maxPrice', '最高买价', '');
    raisedNum('chase', '允许追价', '');
    raisedNum('maxChasePct', '相对追价上限', '', true);
    if (risks.length) {
      const gen = ruleDialogGen;
      const sGen = sessionGen;
      const whoLabel = acc ? (acc.name || short(ruleWallet)) : short(ruleWallet);
      const posLine = acc && acc.has_open_position
        ? '注意：该钱包当前存在未平仓策略持仓，规则保存后将从下一笔合格交易起生效（绝不自动买卖已有持仓）！'
        : '该钱包当前无未平仓策略持仓。';
      const ok = await confirmed({
        title: (watchView && watchView.live ? '确认实盘单钱包高风险修改？' : '确认单钱包风控修改？'),
        text: [
          '目标账号：' + whoLabel + '（' + (polyAddress(ruleWallet) || checksumAddress(ruleWallet) || ruleWallet) + '）',
          posLine,
          '',
          '本次将生效的风险改动：',
          ...risks.map((x) => '· ' + x),
        ].join('\n'),
        ok: '确认保存',
        danger: !!(watchView && watchView.live) || rule.followSell === false,
      });
      if (!ok || sGen !== sessionGen || gen !== ruleDialogGen) return;
    }
    submitWalletRule(nextRule);
  });
  async function saveMute(addresses, mute) {
    if (!watchView || !editable() || !addresses.length) return false;
    const baseRevision = watchView.follow_revision || '';
    if (!baseRevision) {
      flash('缺少跟单名单版本号，请刷新页面核对后再操作', 'bad');
      refresh();
      return false;
    }
    const session = token;
    const sGen = sessionGen;
    const aGen = ++actionGen;
    const valid = () => !!token && token === session && sGen === sessionGen && aGen === actionGen;
    const byAddr = new Map((watchView.accounts || []).map((a) => [a.address, a]));
    const rows = addresses.map((addr) => byAddr.get(addr)).filter(Boolean);
    const preview = rows.slice(0, 8).map((a) => (a.name ? a.name + ' ' : '') + short(a.address) + (a.follow ? '（当前跟单中）' : ''));
    if (rows.length > 8) preview.push('… 等共 ' + rows.length + ' 个地址');
    const dropping = rows.filter((a) => a.follow).length;
    const lines = [];
    if (mute) {
      lines.push('将屏蔽以下 ' + rows.length + ' 个地址：');
      lines.push(...preview, '');
      if (dropping) {
        lines.push('其中 ' + dropping + ' 个当前正在跟单，屏蔽后会自动取消跟单（已有持仓仍跟随它减仓）。');
      }
      lines.push('屏蔽后不再跟单、不发余额与观察提醒，且在列表中默认隐藏。');
      lines.push('自动关联地址查询不受影响，仍会正常跟踪资金往来并发现关联账号。');
      lines.push('随时可勾选“显示已屏蔽”并取消屏蔽。');
    } else {
      lines.push('将取消屏蔽：' + preview.join('、'), '');
      lines.push('取消屏蔽后默认恢复为“仅观察”，不会自动恢复跟单；如需跟单请再手动点击“跟单”。');
    }
    const ok = await confirmed({
      title: mute ? (rows.length > 1 ? '批量屏蔽地址？' : '屏蔽该地址？') : '取消屏蔽？',
      text: lines.join('\n'),
      ok: mute ? '确认屏蔽' : '取消屏蔽',
    });
    if (!ok || !valid()) return false;
    try {
      const view = await api('/api/mute', 'POST', { addresses, mute, revision: baseRevision });
      if (!token || token !== session || sGen !== sessionGen) return false;
      controlGen += 1;
      drawn.delete('watch');
      if (tab === 'watch') renderWatch(view);
      const done = view.changes || [];
      flash(done.length > 3 ? (mute ? '已屏蔽 ' : '已取消屏蔽 ') + done.length + ' 个地址' : done.join('；'), 'ok');
      refresh();
      return true;
    } catch (err) {
      if (err instanceof AuthError) {
        logout('令牌已失效，请重新输入');
        return false;
      }
      if (valid()) {
        flash(err.message, 'bad');
        if (err.message && err.message.includes('其他窗口或设备修改')) refresh();
      }
      return false;
    }
  }
  async function saveDelete(addresses) {
    if (!watchView || !editable() || !addresses.length) return false;
    const baseRevision = watchView.follow_revision || '';
    if (!baseRevision) {
      flash('缺少跟单名单版本号，请刷新页面核对后再删除', 'bad');
      refresh();
      return false;
    }
    const session = token;
    const sGen = sessionGen;
    const aGen = ++actionGen;
    const valid = () => !!token && token === session && sGen === sessionGen && aGen === actionGen;
    const byAddr = new Map((watchView.accounts || []).map((a) => [a.address, a]));
    const rows = addresses.map((addr) => byAddr.get(addr)).filter(Boolean);
    const blocked = rows.filter((a) => a.can_delete === false);
    const deletable = rows.filter((a) => a.can_delete !== false);
    if (!deletable.length) {
      flash(blocked[0] ? (blocked[0].delete_block_reason || '所选地址当前有持仓或未结订单，暂不能删除') : '没有可删除的地址', 'bad');
      return false;
    }
    const preview = deletable.slice(0, 8).map((a) => (a.name ? a.name + ' ' : '') + short(a.address) + (a.follow ? '（当前跟单中）' : ''));
    if (deletable.length > 8) preview.push('… 等共 ' + deletable.length + ' 个地址');
    const dropping = deletable.filter((a) => a.follow).length;
    const withRules = deletable.filter((a) => a.rule && Object.keys(a.rule).length > 0);
    const lines = ['将从观察名单中删除以下 ' + deletable.length + ' 个地址：', ...preview, ''];
    if (blocked.length) {
      lines.push('已自动跳过 ' + blocked.length + ' 个有未平仓持仓或未完成订单的地址。');
    }
    if (dropping) {
      lines.push('注意：其中 ' + dropping + ' 个当前正在跟单，删除后会同时取消跟单并停止一切监控。');
    }
    if (withRules.length) {
      const rulePreview = withRules
        .slice(0, 5)
        .map((a) => '· ' + (a.name || short(a.address)) + '：' + (a.rule_text || '独立风控 / 独立比例'));
      if (withRules.length > 5) rulePreview.push('· … 等共 ' + withRules.length + ' 个带独立规则的账号');
      lines.push('注意：以下 ' + withRules.length + ' 个账号的独立风控/独立比例及未补齐漏单将被同步清除：', ...rulePreview);
    }
    lines.push('删除后将停止该地址的轮询、跟单与自动关联发现，不再出现在“观察账号”表中。');
    lines.push('历史订单、复盘与盈亏记录完整保留；随时可在“已删除”列表一键恢复或重新导入地址。');
    const ok = await confirmed({
      title: deletable.length > 1 ? '批量删除观察账号？' : '删除该观察账号？',
      text: lines.join('\n'),
      ok: '确认删除',
      danger: true,
    });
    if (!ok || !valid()) return false;
    const targetAddrs = deletable.map((a) => a.address);
    const rulesRevision = watchView.wallet_rules_revision || '';
    try {
      const view = await api('/api/delete-accounts', 'POST', {
        addresses: targetAddrs,
        revision: baseRevision,
        wallet_rules_revision: rulesRevision,
      });
      if (!token || token !== session || sGen !== sessionGen) return false;
      for (const addr of targetAddrs) watchSelected.delete(addr);
      controlGen += 1;
      drawn.delete('watch');
      if (tab === 'watch') renderWatch(view);
      if ($('deleted-dialog') && $('deleted-dialog').open) drawDeletedDialog();
      const done = view.changes || [];
      flash(done.length > 3 ? '已删除 ' + done.length + ' 个观察账号' : done.join('；'), 'ok');
      refresh();
      return true;
    } catch (err) {
      if (err instanceof AuthError) {
        logout('令牌已失效，请重新输入');
        return false;
      }
      if (valid()) {
        flash(err.message, 'bad');
        if (err.message && err.message.includes('其他窗口或设备修改')) refresh();
      }
      return false;
    }
  }
  async function saveRestore(addresses) {
    if (!watchView || !editable() || !addresses.length) return false;
    const baseRevision = watchView.follow_revision || '';
    if (!baseRevision) {
      flash('缺少跟单名单版本号，请刷新页面核对后再恢复', 'bad');
      refresh();
      return false;
    }
    const session = token;
    const sGen = sessionGen;
    const aGen = ++actionGen;
    const valid = () => !!token && token === session && sGen === sessionGen && aGen === actionGen;
    try {
      const view = await api('/api/restore-accounts', 'POST', { addresses, revision: baseRevision });
      if (!token || token !== session || sGen !== sessionGen) return false;
      controlGen += 1;
      drawn.delete('watch');
      if (tab === 'watch') renderWatch(view);
      drawDeletedDialog();
      if (!(view.deleted_accounts || []).length && $('deleted-dialog') && $('deleted-dialog').open) {
        $('deleted-dialog').close();
      }
      const done = view.changes || [];
      flash(done.length > 3 ? '已恢复 ' + done.length + ' 个账号为仅观察' : done.join('；'), 'ok');
      refresh();
      return true;
    } catch (err) {
      if (err instanceof AuthError) {
        logout('令牌已失效，请重新输入');
        return false;
      }
      if (valid()) {
        flash(err.message, 'bad');
        if (err.message && err.message.includes('其他窗口或设备修改')) refresh();
      }
      return false;
    }
  }
  function drawDeletedDialog() {
    const rows = (watchView && watchView.deleted_accounts) || [];
    const edit = editable();
    const allBtn = $('del-restore-all');
    if (allBtn) {
      allBtn.hidden = !(edit && rows.length > 0);
      allBtn.textContent = '全部恢复为仅观察 (' + rows.length + ')';
    }
    put('del-table', table([
      { label: '名称', cell: (d) => who(d.address, d.name) },
      { label: '分组', cell: (d) => GROUP[d.group] || d.group || '—' },
      { label: '地址', cell: (d) => address(d.address) },
      { label: '删除时间', cell: (d) => (d.deleted_ms ? formatActivityTime(d.deleted_ms) : '—') },
      edit && {
        label: '操作',
        cell: (d) => mini('恢复为仅观察', { 'data-restore-address': d.address }),
      },
    ].filter(Boolean), rows, { empty: '没有已删除的账号' }));
  }
  function openDeletedDialog() {
    drawDeletedDialog();
    const dlg = $('deleted-dialog');
    if (!dlg) return;
    if (typeof dlg.showModal === 'function') dlg.showModal();
    else dlg.setAttribute('open', '');
  }
  if ($('w-deleted-btn')) {
    $('w-deleted-btn').addEventListener('click', openDeletedDialog);
  }
  if ($('del-close')) {
    $('del-close').addEventListener('click', () => $('deleted-dialog').close());
  }
  if ($('del-restore-all')) {
    $('del-restore-all').addEventListener('click', async () => {
      const rows = (watchView && watchView.deleted_accounts) || [];
      if (!rows.length) return;
      const btn = $('del-restore-all');
      btn.disabled = true;
      try {
        await saveRestore(rows.map((d) => d.address));
      } finally {
        btn.disabled = false;
      }
    });
  }
  if ($('del-table')) {
    $('del-table').addEventListener('click', async (e) => {
      const b = e.target.closest('button[data-restore-address]');
      if (!b || !editable()) return;
      b.disabled = true;
      try {
        await saveRestore([b.dataset.restoreAddress]);
      } finally {
        b.disabled = false;
      }
    });
  }
  function currentSelectedWatchRows() {
    if (!watchView) return [];
    const showMuted = $('w-show-muted') ? $('w-show-muted').checked : false;
    const onlyFollow = $('w-only-follow') ? $('w-only-follow').checked : false;
    const filterBy = $('w-filter') ? $('w-filter').value : 'all';
    const rawQ = $('w-search') ? $('w-search').value.trim() : '';
    const q = (extractWalletAddress(rawQ) || rawQ).toLowerCase();
    const todayBjt = Number(watchView.today_bjt || 0);
    return (watchView.accounts || []).filter((a) => {
      if (!watchSelected.has(a.address)) return false;
      if (!showMuted && a.muted) return false;
      if (onlyFollow && !a.follow) return false;
      if (!matchesWatchFilter(a, filterBy, todayBjt)) return false;
      if (q) {
        const hit = String(a.address || '').toLowerCase().includes(q)
          || String(a.name || '').toLowerCase().includes(q)
          || String(GROUP[a.group] || a.group || '').toLowerCase().includes(q)
          || String(a.tier_label || '').toLowerCase().includes(q);
        if (!hit) return false;
      }
      return true;
    });
  }
  if ($('w-batch-clear')) {
    $('w-batch-clear').addEventListener('click', () => {
      watchSelected.clear();
      drawWatchAccounts();
    });
  }
  if ($('w-batch-follow')) {
    $('w-batch-follow').addEventListener('click', async () => {
      const targets = currentSelectedWatchRows().filter((a) => !a.follow && !a.muted);
      if (!targets.length || !editable()) return;
      const baseRevision = watchView && watchView.follow_revision ? watchView.follow_revision : null;
      const btn = $('w-batch-follow');
      btn.disabled = true;
      try {
        const saved = await saveFollow(
          targets.map((a) => ({ address: a.address, follow: true })),
          (text) => flash(text, 'bad'),
          { baseRevision },
        );
        if (saved) {
          watchSelected.clear();
          drawWatchAccounts();
        }
      } finally {
        btn.disabled = false;
      }
    });
  }
  if ($('w-batch-unfollow')) {
    $('w-batch-unfollow').addEventListener('click', async () => {
      const targets = currentSelectedWatchRows().filter((a) => a.follow);
      if (!targets.length || !editable()) return;
      const baseRevision = watchView && watchView.follow_revision ? watchView.follow_revision : null;
      const btn = $('w-batch-unfollow');
      btn.disabled = true;
      try {
        const saved = await saveFollow(
          targets.map((a) => ({ address: a.address, follow: false })),
          (text) => flash(text, 'bad'),
          { baseRevision },
        );
        if (saved) {
          watchSelected.clear();
          drawWatchAccounts();
        }
      } finally {
        btn.disabled = false;
      }
    });
  }
  if ($('w-batch-mute')) {
    $('w-batch-mute').addEventListener('click', async () => {
      const targets = currentSelectedWatchRows().filter((a) => !a.muted).map((a) => a.address);
      if (!targets.length || !editable()) return;
      const btn = $('w-batch-mute');
      btn.disabled = true;
      try {
        const saved = await saveMute(targets, true);
        if (saved) {
          watchSelected.clear();
          drawWatchAccounts();
        }
      } finally {
        btn.disabled = false;
      }
    });
  }
  if ($('w-batch-delete')) {
    $('w-batch-delete').addEventListener('click', async () => {
      const targets = currentSelectedWatchRows().map((a) => a.address);
      if (!targets.length || !editable()) return;
      const btn = $('w-batch-delete');
      btn.disabled = true;
      try {
        await saveDelete(targets);
      } finally {
        btn.disabled = false;
      }
    });
  }
  for (const id of ['w-accounts', 'w-candidates', 'w-external', 'w-poly']) {
    $(id).addEventListener('click', async (e) => {
      const b = e.target.closest('button');
      if (!b || !$(id).contains(b)) return;
      if (b.classList.contains('th-sort')) return;
      if (b.dataset.import) {
        prefillImport(b.dataset.import);
        return;
      }
      if (b.dataset.ratioAddress) {
        openRatioDialog(b.dataset.ratioAddress);
        return;
      }
      if (b.dataset.resetRatioAddress) {
        if (!editable()) return;
        b.disabled = true;
        try {
          await executeWalletRatioChange(
            b.dataset.resetRatioAddress,
            null,
            true,
            'next_trade',
            (text) => flash(text, 'bad'),
          );
        } finally {
          b.disabled = false;
        }
        return;
      }
      if (b.dataset.jumpPositions) {
        select('positions', false);
        return;
      }
      if (b.dataset.jumpDecisions) {
        // The filters left from the last look would hide rows of this wallet, all of them
        // if it has none with that reason.
        $('d-reason').value = '';
        if ($('d-cause')) $('d-cause').value = '';
        $('d-missed').checked = false;
        $('d-history').checked = false;
        if ($('d-search')) $('d-search').value = b.dataset.jumpDecisions;
        select('decisions', false);
        drawDecisions();
        return;
      }
      if (b.dataset.ruleAddress) {
        openWalletRule(b.dataset.ruleAddress);
        return;
      }
      if (b.dataset.wakeAddress) {
        b.disabled = true;
        try {
          const isRefresh = b.dataset.refresh === 'true';
          const view = await api('/api/wake', 'POST', { address: b.dataset.wakeAddress, refresh: isRefresh });
          controlGen += 1;
          drawn.delete('watch');
          if (tab === 'watch') renderWatch(view);
          flash(isRefresh ? '已加入优先刷新队列（不改跟单权限）' : '已唤醒并加入优先核验队列（不改跟单权限）', 'ok');
          refresh();
        } catch (err) {
          if (err instanceof AuthError) return logout('令牌已失效，请重新输入');
          flash(err.message || '操作失败', 'bad');
        } finally {
          b.disabled = false;
        }
        return;
      }
      if (b.dataset.muteAddress) {
        if (!editable()) return;
        b.disabled = true;
        try {
          await saveMute([b.dataset.muteAddress], b.dataset.mute === 'true');
        } finally {
          b.disabled = false;
        }
        return;
      }
      if (b.dataset.deleteAddress) {
        if (!editable()) return;
        b.disabled = true;
        try {
          await saveDelete([b.dataset.deleteAddress]);
        } finally {
          b.disabled = false;
        }
        return;
      }
      if (!b.dataset.address || !editable()) return;
      const baseRevision = watchView && watchView.follow_revision ? watchView.follow_revision : null;
      b.disabled = true;
      try {
        await saveFollow(
          [{ address: b.dataset.address, follow: b.dataset.follow === 'true' }],
          (text) => flash(text, 'bad'),
          { baseRevision },
        );
      } finally {
        b.disabled = false;
      }
    });
  }
  if ($('w-filter')) {
    $('w-filter').addEventListener('change', () => drawWatchAccounts());
  }
  if ($('tier-toggle')) {
    $('tier-toggle').addEventListener('click', async () => {
      if (!watchView || !editable()) return;
      const tc = { ...(watchView.tier_config || {}) };
      const nextOn = tc.enabled === false;
      const ok = await confirmed({
        title: nextOn ? '开启智能降频监控？' : '关闭智能降频（恢复完整监控）？',
        text: nextOn
          ? '开启后，连续 2 次确认 0 U 且 24 小时无活动的账号将降低后台历史补查频率；实盘跟单权限、实时成交与 USDT 转入监听不受影响，收到转账或成交自动唤醒。'
          : '关闭后，所有观察账号立即恢复原有完整频率监控，不会改变任何跟单授权或风控参数。',
        ok: nextOn ? '开启智能降频' : '恢复完整监控',
      });
      if (!ok) return;
      tc.enabled = nextOn;
      $('tier-toggle').disabled = true;
      try {
        const view = await api('/api/monitor-tier', 'POST', { config: tc });
        controlGen += 1;
        drawn.delete('watch');
        if (tab === 'watch') renderWatch(view);
        flash(nextOn ? '智能降频监控已开启' : '已关闭智能降频，恢复完整监控模式', 'ok');
        refresh();
      } catch (err) {
        if (err instanceof AuthError) return logout('令牌已失效，请重新输入');
        flash(err.message || '保存失败', 'bad');
      } finally {
        $('tier-toggle').disabled = !editable();
      }
    });
  }
  $('w-mute-missing').addEventListener('click', async () => {
    if (!watchView || !editable()) return;
    const targets = (watchView.accounts || [])
      .filter((a) => !a.muted && a.predict_exists === false)
      .map((a) => a.address);
    if (!targets.length) return;
    const btn = $('w-mute-missing');
    btn.disabled = true;
    try {
      await saveMute(targets, true);
    } finally {
      btn.disabled = false;
    }
  });

  $('auto-toggle').addEventListener('click', async () => {
    if (!watchView || !editable()) return;
    const on = !watchView.follow_auto;
    const live = !!watchView.live;
    const ok = await confirmed(on ? {
      title: live ? '打开实盘自动跟单？' : '打开自动跟单？',
      text: [
        '打开后，机器人核实的新关联账号会自动加入跟单' + (live ? '，满足跟单条件时用执行钱包的真钱下单' : '') + '。',
        '资金往来不能证明是同一个人，可能跟到不相关的账号。单笔、单个市场和每天的亏损仍受资金参数限制。',
        '每自动加入一个账号都发 Telegram 提醒，可以在“观察账号”表里取消跟单。只对打开后核实的账号生效。',
      ].join('\n'),
      ok: '打开自动跟单',
      danger: live,
    } : {
      title: '关闭自动跟单？',
      text: '关闭后，新发现的账号只观察。已经自动加入的账号继续跟单，需要时在“观察账号”表里取消。',
      ok: '关闭自动跟单',
    });
    if (!ok) return;
    const button = $('auto-toggle');
    button.disabled = true;
    try {
      const view = await api('/api/follow-auto', 'POST', { on });
      controlGen += 1;
      drawn.delete('watch');
      if (tab === 'watch') renderWatch(view);
      flash(on ? '已打开新关联账号自动跟单' : '已关闭新关联账号自动跟单', 'ok');
      refresh();
    } catch (err) {
      if (err instanceof AuthError) return logout('令牌已失效，请重新输入');
      flash(err.message, 'bad');
    } finally {
      button.disabled = !editable();
    }
  });

  // ---------- accounts on Polymarket ----------
  // Bumped by every edit and check of the form and by a logout, as `fundersSeq` is.
  let polySeq = 0;
  function polyError(text) {
    $('poly-error').textContent = text || '';
    $('poly-error').hidden = !text;
  }
  function drawPoly(w) {
    const list = w.poly || [];
    const edit = editable();
    const copied = list.filter((a) => a.follow).length;
    $('poly-count').textContent = '跟单 ' + copied + ' 个，只观察 ' + (list.length - copied) + ' 个（最多 ' + (w.poly_limit || 20) + ' 个）';
    $('poly-note').textContent = '这些账号在 Polymarket 的 ' + (w.poly_rounds || 'BTC 涨跌场') + '下注后，机器人在 Predict 同一场买同方向' + (w.live ? '，用执行钱包的真钱' : '') + '。'
      + '比例、限额、追价、跟卖和 Predict 账号用同一套设置，也可以给单个账号单独设。从添加时起生效，之前的下注不跟。'
      + '两边结算规则不同：5 分钟场实测 864 场里 104 场（12%）结果相反，多在涨跌很小时，对方赢了我们也可能输。';
    put('w-poly', table([
      { label: '账号', cell: (a) => who(a.address, a.name) },
      { label: '地址', cell: (a) => address(a.address) },
      { label: '跟单权限', cell: (a) => (a.follow ? chip('good', w.live ? '实盘跟单' : '模拟跟单') : '仅观察') },
      { label: '最近下注', cell: (a) => (a.last_bet_ms
        ? formatActivityTime(a.last_bet_ms) + (a.last_bet_tracked === false ? '（其他市场）' : '')
        : h('span', { class: 'muted', text: '还没有看到下注' })) },
      { label: '生效比例', cell: effectiveRatioCell },
      { label: '单笔 / 单场上限', num: true, cell: capCell },
      { label: '我的跟单（胜率）', cell: myPerfRateCell },
      { label: '我的盈亏', num: true, cell: myPerfPnlCell },
      { label: '独立风控', wrap: true, cell: walletRuleCell },
      { label: 'Poly 余额', num: true, cell: (a) => (a.cash === null || a.cash === undefined ? h('span', { class: 'muted', text: '未知' }) : usd(a.cash)) },
      edit && {
        label: '操作',
        cls: 'stay',
        cell: (a) => h('span', { class: 'act-group' },
          mini('修改比例', { 'data-ratio-address': a.address }),
          mini('风控', { 'data-rule-address': a.address }),
          mini('历史交易', { 'data-jump-decisions': a.address }),
          mini(a.follow ? '改为只观察' : '跟单', { 'data-poly': a.address, 'data-poly-to': a.follow ? 'watch' : 'follow' }),
          a.can_delete === false
            ? h('span', { title: a.delete_block_reason || '' }, h('button', { type: 'button', class: 'mini', disabled: true, text: '移除' }))
            : mini('移除', { 'data-poly': a.address, 'data-poly-to': 'remove' })),
      },
    ].filter(Boolean), list, { tableClass: 'watch-table', empty: '还没有添加 Poly 账号' }));
    $('poly-form').hidden = !edit;
  }
  // Checks the change, asks, and saves it against the list the check saw. `to` is follow,
  // watch or remove. Whatever the person starts meanwhile, like a pause, ends it, and so
  // does `stillValid`: the form's text has changed.
  async function savePoly(text, to, report, stillValid = () => true) {
    if (!editable()) {
      report(LOCKED);
      return false;
    }
    const session = token;
    const sGen = sessionGen;
    const aGen = ++actionGen;
    const valid = () => !!token && token === session && sGen === sessionGen && aGen === actionGen && stillValid();
    const change = { text, follow: to === 'follow', remove: to === 'remove' };
    try {
      const plan = await api('/api/poly', 'POST', { ...change, check: true });
      if (!valid()) return false;
      const lines = plan.lines || [];
      const problems = plan.problems || [];
      if (problems.length || !plan.save) {
        report([...lines, ...problems, plan.save ? '' : '没有需要保存的改动。'].filter(Boolean).join('；'));
        return false;
      }
      const verb = { follow: '跟单', watch: '只观察', remove: '移除' }[to];
      const ok = await confirmed({
        title: verb + ' Poly 账号？',
        text: [...lines, '', '保存后跟单 ' + plan.count + ' 个 Poly 账号。' + (plan.terms || '')].join('\n'),
        ok: '确认' + verb,
        danger: to === 'follow' && !!(watchView && watchView.live),
      });
      if (!ok || !valid()) return false;
      const view = await api('/api/poly', 'POST', { ...change, revision: plan.revision });
      if (!token || token !== session || sGen !== sessionGen) return false;
      controlGen += 1;
      drawn.delete('watch');
      if (tab === 'watch') renderWatch(view);
      const now = view.poly || [];
      const copied = now.filter((a) => a.follow).length;
      flash('已保存：现在跟单 ' + copied + ' 个 Poly 账号，只观察 ' + (now.length - copied) + ' 个', 'ok');
      refresh();
      return true;
    } catch (err) {
      if (err instanceof AuthError) {
        logout('令牌已失效，请重新输入');
        return false;
      }
      if (valid()) {
        report(err.message);
        if (err.message && err.message.includes('刚被改过')) refresh();
      }
      return false;
    }
  }
  $('poly-text').addEventListener('input', () => {
    polySeq += 1;
    polyError('');
  });
  $('poly-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    polyError('');
    if (!$('poly-text').value.trim()) return polyError('请先填地址');
    // Without a button, as when a script submits the form, nothing is followed.
    const to = e.submitter && e.submitter.value === 'follow' ? 'follow' : 'watch';
    const buttons = [$('poly-follow'), $('poly-watch')];
    const seq = ++polySeq;
    for (const b of buttons) b.disabled = true;
    try {
      const saved = await savePoly($('poly-text').value, to, polyError, () => seq === polySeq);
      if (saved) $('poly-text').value = '';
    } finally {
      for (const b of buttons) b.disabled = false;
    }
  });
  $('w-poly').addEventListener('click', async (e) => {
    const b = e.target.closest('button[data-poly]');
    if (!b || !$('w-poly').contains(b)) return;
    b.disabled = true;
    try {
      await savePoly(b.dataset.poly, b.dataset.polyTo, (text) => flash(text, 'bad'));
    } finally {
      b.disabled = false;
    }
  });

  // ---------- funding wallets ----------
  const FUNDER_STATE = {
    ok: '在盯',
    public: '短时间内给很多地址转过账，已判为公共钱包，不再用它做关联',
    contract: '是合约地址，不能用它做关联',
  };
  // Bumped by every edit and check of the form and by a logout, so a late reply cannot open a
  // confirm box for text that has changed.
  let fundersSeq = 0;
  function fundersError(text) {
    $('funders-error').textContent = text || '';
    $('funders-error').hidden = !text;
  }
  function drawFunders(w) {
    const list = w.funders || [];
    const most = w.funders_limit || 20;
    $('funders-count').textContent = '你添加的 ' + list.length + ' 个（最多 ' + most + ' 个），内置 ' + (w.builtin_funders || 0) + ' 个';
    $('funders-note').textContent = '资金钱包是给新号打 Gas（BNB）或 USDT 的钱包。机器人盯它转出的每一笔：收到 Gas 的新地址进“待复核地址”，这个地址之后把 USDT 转给谁也一起跟进，核实是 Predict 账号后发“新关联账号”提醒。'
      + '从添加时起生效，之前的转账不补查。Gas 关联比 USDT 关联弱，这样发现的账号自动跟单时单笔上限先设为 5 U。';
    put('w-funders', table([
      { label: '地址', cell: (f) => address(f.address) },
      { label: '备注', wrap: true, cell: (f) => f.name || '—' },
      { label: '状态', wrap: true, cell: (f) => (f.state === 'ok' ? FUNDER_STATE.ok : h('span', { class: 'error', text: FUNDER_STATE[f.state] || f.state })) },
      { label: '添加时间', cell: (f) => when(f.added_ms) },
      { label: '操作', cell: (f) => mini('移除', { 'data-funder': f.address }) },
    ], list, { empty: '还没有添加资金钱包。内置的资金地址一直在盯。' }));
  }
  // Checks the change, asks, and saves it against the list the check saw. It ends as that of
  // the accounts on Polymarket does.
  async function saveFunders(items, remove, report, stillValid = () => true) {
    if (!editable()) {
      report(LOCKED);
      return false;
    }
    const session = token;
    const sGen = sessionGen;
    const aGen = ++actionGen;
    const valid = () => !!token && token === session && sGen === sessionGen && aGen === actionGen && stillValid();
    try {
      const plan = await api('/api/funders', 'POST', { items, remove, check: true });
      if (!valid()) return false;
      const lines = plan.lines || [];
      const problems = plan.problems || [];
      if (problems.length || !plan.save) {
        report([...lines, ...problems, plan.save ? '' : '没有需要保存的改动。'].filter(Boolean).join('；'));
        return false;
      }
      const text = [...lines, ''];
      if (remove) {
        text.push('移除后不再盯它转出的 Gas 和 USDT，因它而在复核的地址会一并移除。已经确认的关联账号不变。');
      } else {
        text.push('保存后盯 ' + plan.count + ' 个你添加的资金钱包。从保存起，它转 Gas 或 USDT 给谁都会跟进，之前的转账不补查。');
        // The switch as the check saw it. The save is refused when it has changed since.
        text.push('资金往来不能证明是同一个人。' + (plan.follow_auto ? '自动跟单开着：这样发现的新号核实后会自动加入跟单，因 Gas 关联的先按单笔 5 U' : '自动跟单关着：这样发现的新号只提醒，不会自己跟单') + '。');
      }
      const ok = await confirmed({
        title: remove ? '移除资金钱包？' : '添加资金钱包？',
        text: text.join('\n'),
        ok: remove ? '确认移除' : '确认添加',
      });
      if (!ok || !valid()) return false;
      const view = await api('/api/funders', 'POST', { items, remove, revision: plan.revision });
      if (!token || token !== session || sGen !== sessionGen) return false;
      controlGen += 1;
      drawn.delete('watch');
      if (tab === 'watch') renderWatch(view);
      // The last of these lines sums up, so a long list is told by what is watched now.
      const done = view.changes || [];
      flash(done.length > 3 ? '已保存，现在盯 ' + (view.funders || []).length + ' 个你添加的资金钱包' : '已保存：' + done.join('；'), 'ok');
      refresh();
      return true;
    } catch (err) {
      if (err instanceof AuthError) {
        logout('令牌已失效，请重新输入');
        return false;
      }
      if (valid()) {
        report(err.message);
        // The list or the switch was changed elsewhere: show them as they are now.
        if (err.message && err.message.includes('刚被改过')) refresh();
      }
      return false;
    }
  }
  $('funders-text').addEventListener('input', () => {
    fundersSeq += 1;
    fundersError('');
  });
  $('funders-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    fundersError('');
    const most = { items: (watchView && watchView.funders_limit) || 20, name: (watchView && watchView.name_chars) || 32 };
    const { items, bad } = parseImport($('funders-text').value, most);
    if (bad.length) {
      fundersError('不是有效的钱包地址：' + bad.slice(0, 3).map((x) => (x.length > 46 ? x.slice(0, 46) + '…' : x)).join('、') + (bad.length > 3 ? ' 等 ' + bad.length + ' 处' : '') + '。地址是 0x 加 40 位十六进制。');
      return;
    }
    if (!items.length) return fundersError('请先填地址');
    if (items.length > most.items) return fundersError('一次最多 ' + most.items + ' 个地址，现在有 ' + items.length + ' 个');
    const button = $('funders-add');
    const seq = ++fundersSeq;
    button.disabled = true;
    try {
      const saved = await saveFunders(items.map((i) => ({ address: i.address, name: i.name })), false, fundersError, () => seq === fundersSeq);
      if (saved) $('funders-text').value = '';
    } finally {
      button.disabled = false;
    }
  });
  $('w-funders').addEventListener('click', async (e) => {
    const b = e.target.closest('button[data-funder]');
    if (!b || !$('w-funders').contains(b)) return;
    b.disabled = true;
    try {
      await saveFunders([{ address: b.dataset.funder, name: '' }], true, (text) => flash(text, 'bad'));
    } finally {
      b.disabled = false;
    }
  });

  // ---------- import ----------
  const STATE = { new: '新地址', candidate: '待复核地址', account: '已在观察', invalid: '地址无效' };
  // The rows of the last check, each with the person's choice.
  let importRows = null;
  let importRevision = null;
  // Monotonic token incremented on every edit, cancel, logout, or new check so stale
  // in-flight /api/follow responses cannot overwrite newer input or open a wrong confirm box.
  let importSeq = 0;
  function importError(text) {
    $('import-error').textContent = text || '';
    $('import-error').hidden = !text;
  }
  // One address (or strict Predict/BscScan wallet URL) per line can carry a name after it.
  // Any 0x token or URL that does not resolve to a valid 20-byte wallet address is rejected.
  function parseImport(text, most) {
    const looksAddrOrUrl = (x) => /^0x/i.test(x) || x.includes('://') || /^(predict\.fun|bscscan\.com)\//i.test(x);
    const items = [];
    const seen = new Set();
    const bad = [];
    for (const line of text.split(/\r?\n/)) {
      const words = line.split(/[\s,，;；]+/).filter(Boolean);
      if (!words.length) continue;
      const found = [];
      const wrong = [];
      const nameWords = [];
      for (const word of words) {
        const extracted = extractWalletAddress(word);
        if (extracted) {
          found.push(extracted);
        } else if (looksAddrOrUrl(word)) {
          wrong.push(word);
        } else {
          nameWords.push(word);
        }
      }
      if (wrong.length) {
        bad.push(...wrong);
        continue;
      }
      if (!found.length) {
        bad.push(line.trim());
        continue;
      }
      const name = found.length === 1 ? Array.from(nameWords.join(' ')).slice(0, most.name).join('') : '';
      for (const a of found) {
        if (seen.has(a)) continue;
        seen.add(a);
        items.push({ address: a, follow: false, name });
      }
    }
    return { items, bad };
  }
  document.addEventListener('click', async (e) => {
    const btn = e.target && e.target.closest ? e.target.closest('button[data-copy-addr]') : null;
    if (!btn) return;
    const addr = btn.dataset.copyAddr;
    if (!addr) return;
    try {
      await copyText(addr);
      flash('已复制完整地址：' + short(addr), 'ok');
    } catch {
      flash('复制失败，请手动复制：' + addr, 'bad');
    }
  });
  function closeImport(clear) {
    importSeq += 1;
    importRows = null;
    importRevision = null;
    $('import-result').hidden = true;
    $('import-table').replaceChildren();
    importError('');
    if (clear) $('import-text').value = '';
  }
  function prefillImport(addr) {
    const text = $('import-text').value.trim();
    const show = checksumAddress(addr) || addr;
    if (!text.toLowerCase().includes(show.toLowerCase())) $('import-text').value = (text ? text + '\n' : '') + show + ' ';
    closeImport(false);
    $('import-text').focus();
    $('import-text').scrollIntoView({ block: 'center' });
  }
  function drawImport() {
    const rows = importRows;
    const usable = rows.filter((r) => !r.refused).length;
    const count = (state) => rows.filter((r) => !r.refused && r.state === state).length;
    const parts = [
      [count('new'), '个新地址'],
      [count('candidate'), '个待复核地址'],
      [count('account'), '个已在观察'],
      [rows.length - usable, '个不能导入，原因见表格'],
    ].filter((p) => p[0]).map((p) => p[0] + ' ' + p[1]);
    $('import-sub').textContent = rows.length + ' 个地址：' + parts.join('，') + '。'
      + (usable ? '逐个选好后点“导入”，保存前会再确认一次。' : '');
    put('import-table', table([
      { label: '地址', cell: (r) => address(r.address) },
      { label: '名称 / Predict', cell: (r) => who(r.address, r.name) },
      {
        label: '现在', wrap: true, cell: (r) => (STATE[r.state] || r.state)
          + (r.state === 'account' ? (r.followed ? '，跟单中' : '，只观察') : '')
          + (r.reason ? '（' + r.reason + '）' : ''),
      },
      {
        label: '导入为', wrap: true, cell: (r) => (r.refused
          ? h('span', { class: 'error', text: r.refused })
          : h('select', { 'data-index': r.index, 'aria-label': '导入 ' + r.address + ' 为' },
            h('option', { value: 'watch', text: '只观察', selected: !r.choice }),
            h('option', { value: 'follow', text: '跟单', selected: r.choice }))),
      },
    ], rows));
    $('import-save').disabled = !usable;
    $('import-result').hidden = false;
  }
  $('import-table').addEventListener('change', (e) => {
    const i = Number(e.target.dataset.index);
    if (importRows && importRows[i]) importRows[i].choice = e.target.value === 'follow';
  });
  $('import-text').addEventListener('input', () => {
    // Always bump importSeq even while an earlier check is still in flight.
    if (importRows) {
      closeImport(false);
    } else {
      importSeq += 1;
      importError('');
    }
  });
  $('import-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    importError('');
    const most = { items: (watchView && watchView.most_items) || 50, name: (watchView && watchView.name_chars) || 32 };
    const { items, bad } = parseImport($('import-text').value, most);
    if (bad.length) {
      importError('不是有效的钱包地址：' + bad.slice(0, 3).map((x) => (x.length > 46 ? x.slice(0, 46) + '…' : x)).join('、') + (bad.length > 3 ? ' 等 ' + bad.length + ' 处' : '') + '。地址是 0x 加 40 位十六进制字符');
      return;
    }
    if (!items.length) return importError('请先粘贴地址');
    if (items.length > most.items) return importError('一次最多 ' + most.items + ' 个地址，现在有 ' + items.length + ' 个');
    const seq = ++importSeq;
    const session = token;
    const button = $('import-check');
    button.disabled = true;
    try {
      const plan = await api('/api/follow', 'POST', { items, check: true });
      if (seq !== importSeq || !token || token !== session) return;
      importRevision = plan.revision || null;
      importRows = plan.rows.map((r, index) => ({ ...r, index, choice: r.state === 'account' && r.followed }));
      drawImport();
    } catch (err) {
      if (err instanceof AuthError) return logout('令牌已失效，请重新输入');
      if (seq === importSeq && token && token === session) importError(err.message);
    } finally {
      button.disabled = !editable();
    }
  });
  $('import-cancel').addEventListener('click', () => closeImport(false));
  $('import-save').addEventListener('click', async () => {
    if (!importRows) return;
    const seq = importSeq;
    // Only send addresses that are newly added or whose follow status the user actually changed,
    // so an untouched already-followed row cannot silently re-follow an address unfollowed elsewhere.
    const items = importRows
      .filter((r) => !r.refused && (r.state !== 'account' || !!r.choice !== !!r.followed))
      .map((r) => ({
        address: r.address, follow: !!r.choice, name: r.state === 'account' ? '' : r.name || '',
      }));
    if (!items.length) return importError('没有改动');
    const button = $('import-save');
    button.disabled = true;
    try {
      const saved = await saveFollow(items, importError, {
        baseRevision: importRevision,
        stillValid: () => seq === importSeq,
      });
      if (saved && seq === importSeq) closeImport(true);
    } finally {
      button.disabled = !importRows;
    }
  });

  // ---------- latency ----------
  // Milliseconds as people read them: whole above 10, finer below.
  function ms(v) {
    if (v === null || v === undefined) return '—';
    const n = Number(v);
    if (!Number.isFinite(n)) return '—';
    return num(n, Math.abs(n) >= 10 ? 0 : Math.abs(n) >= 1 ? 1 : 2);
  }
  const spreadCols = (label, extra = []) => [
    { label, cell: (r) => r[0] },
    ...['p50', 'p90', 'p95', 'p99', 'max'].map((k) => ({ label: k === 'max' ? '最大' : k.toUpperCase(), num: true, cell: (r) => ms(r[1] && r[1][k]) })),
    ...extra,
  ];
  const samples = { label: '样本', num: true, cell: (r) => (r[1] ? num(r[1].n, 0) : '—') };
  const HOWTO = [
    ['本机', 'predict-cluster latency'],
    ['Docker', 'docker compose exec bot predict-cluster latency'],
    ['谷歌云', 'bash google-cloud.sh latency'],
  ];
  function howto() {
    return h('div', { class: 'howto' },
      h('p', { class: 'empty', text: '还没有测速记录。在运行机器人的机器上执行下面任一命令，约 70 秒后刷新本页：' }),
      h('ul', { class: 'notes' }, HOWTO.map(([where, cmd]) => h('li', null, where + '：', h('code', { text: cmd })))));
  }
  function renderLatencyTab(v) {
    const runs = v.runs || [];
    const r = runs[0];
    if (!r) {
      $('l-when').textContent = '';
      $('l-sub').textContent = '';
      put('l-estimates', howto());
      put('l-stages');
      put('l-notes');
    } else {
      const s = r.stages || {};
      const e = r.estimates || {};
      const k = r.counts || {};
      const n = r.nodes || {};
      const batch = (r.settings || {}).sell_batch_ms;
      // Runs from before buys waited for the rest of a sweep have no such setting.
      const quiet = (r.settings || {}).buy_quiet_ms;
      $('l-when').textContent = when(r.started_ms) + '，测 ' + num(r.seconds, 0) + ' 秒';
      $('l-sub').textContent = '收到 ' + num(k.logs, 0) + ' 条成交日志，来自 ' + num(k.blocks, 0) + ' 个区块。单位：毫秒。BSC 节点 ' + (n.rpc || '—') + '，Predict 接口 ' + (n.api || '—') + '。';
      put('l-estimates', table(spreadCols('预估：出块 → 下单'), [
        [quiet > 0 ? '模拟买入，含 ' + num(quiet, 0) + ' 毫秒静默等待' : '模拟买入', e.paper_buy],
        ['模拟卖出，含 ' + num(batch, 0) + ' 毫秒合并等待', e.paper_sell],
        ['实盘：订单请求发出', e.live_sent],
        ['实盘：收到接口回复', e.live_ack],
      ]));
      const stages = [
        ['出块 → 收到推送，每个区块的第一条日志', s.push],
        ['收到推送 → 区块头就绪', s.header],
        ['出块 → 可以决策', s.ready],
        ['出块 → 收到推送，同一区块的其余日志', s.later],
        ['决策，本账本最近的实时决策', s.decision],
        ['模拟下单：预留并记账', s.order],
        ['落盘一次，数据目录所在磁盘', s.commit],
      ];
      // Runs from before the decision stopped waiting for the disk have no such row.
      if (s.commit_soft !== undefined) stages.push(['记账一次，不等磁盘确认', s.commit_soft]);
      stages.push(['Predict 接口往返', s.api]);
      // Runs from before pushed headers checked every header over HTTPS and have no comparison.
      if (s.header_https !== undefined) stages.push(['对照：收到推送 → HTTPS 节点答复区块头', s.header_https]);
      put('l-stages', table(spreadCols('阶段', [samples]), stages));
      const wait = num((r.settings || {}).header_wait_ms, 0);
      const notes = quiet > 0
        ? ['主动买入收到后先等同一钱包的后续成交：' + num(quiet, 0) + ' 毫秒内没有新的就决策，最多等 ' + num((r.settings || {}).buy_batch_ms, 0) + ' 毫秒。实盘两行也含这段等待。',
          '买入的静默等待和卖出的合并等待都从收到推送时开始计，与等区块头同时进行。']
        : ['卖出的合并等待从收到推送时开始计，与等区块头同时进行。'];
      if (k.heads === undefined) {
        notes.push('区块头第一次没查到 ' + num(k.header_misses, 0) + ' 次；等满 ' + wait + ' 毫秒仍未核对成功 ' + num(k.header_late, 0) + ' 个区块，常驻进程遇到这种区块会断开重连，其中的成交来不及跟单。');
        notes.push('区块哈希不一致 ' + num(k.hash_mismatch, 0) + ' 次；WebSocket 重连 ' + num(k.reconnects, 0) + ' 次。');
      } else {
        notes.push('区块头用 WSS 节点推送的：' + num(k.header_pushed_first, 0) + ' 个区块在第一条成交日志之前就推送到了，' + num(k.header_pushed_after, 0) + ' 个在之后由推送补上，' + num(k.header_https_first, 0) + ' 个由 HTTPS 节点先答。');
        notes.push('推送和 HTTPS 等满 ' + wait + ' 毫秒都没拿到区块头的 ' + num(k.header_late, 0) + ' 个，常驻进程遇到这种区块会断开重连，其中的成交来不及跟单；HTTPS 节点先答了另一个区块 ' + num(k.hash_mismatch, 0) + ' 次，常驻进程遇到会停下等复核；WebSocket 重连 ' + num(k.reconnects, 0) + ' 次。');
      }
      if (n.wss_nodes > 1) notes.push('配置了 ' + num(n.wss_nodes, 0) + ' 个 BSC WSS 节点，这次只测了第一个。常驻进程同时连着全部节点，每笔成交取最先推送的那个，实际收到推送只会和这里一样快或更快。');
      if (!s.decision) notes.push('该账本当时还没有实时决策，决策和模拟下单按 0 计，平时只有几十微秒。');
      if (r.api_key !== true) notes.push('当时未配置 PREDICT_API_KEY，接口回复 HTTP ' + (s.api_status ?? '—') + '，只测了网络往返。');
      notes.push('实盘两行用接口往返估算，测速不会真的下单。');
      put('l-notes', ...notes.map((t) => h('li', { text: t })));
    }
    // Real signals. Those of Poly accounts are in a table of their own, and so are the buys
    // that were made before a block held what they followed: their count starts elsewhere.
    const sites = [v.signals || {}, v.poly || {}, v.ahead || {}];
    const [n, m, early] = sites.map((sig) => ((sig.stages || {}).total || {}).n || 0);
    const counted = [[m || early ? 'Predict ' : '', n], ['Poly ', m], ['提前下单 ', early]].filter((x) => x[1]);
    $('s-sub').textContent = counted.length
      ? '最近 ' + counted.map((x) => x[0] + num(x[1], 0) + ' 次').join('、') + '实时决策，单位：毫秒' : '';
    const stagesOf = (sig, name, wait) => {
      const st = sig.stages || {};
      return table(spreadCols(name, [samples]), [
        ['出块 → 收到推送', st.push],
        ...(st.header ? [['收到推送 → 区块头就绪', st.header]] : []),
        [wait, st.wait],
        ['等待写入线程', st.queue],
        ['决策', st.decision],
        [v.live ? '下单：决策后到接口回复' : '模拟下单：预留并记账', st.order],
        ['出块 → 决策完成或下单完成', st.total],
        ['其中下单的信号：出块 → 下单完成', sig.orders],
      ]);
    };
    put('s-stages',
      n ? stagesOf(sites[0], m ? 'Predict 账号' : '阶段', '合并等待：卖出等同一订单，主动买入等同一钱包') : null,
      m ? stagesOf(sites[1], 'Poly 账号', '合并等待：同一个区块里的其余成交') : null,
      early ? earlyStages(sites[2].stages, v.live) : null,
      n || m || early ? null : h('p', { class: 'empty', text: '还没有实时信号。常驻进程以 FEED=network 运行并收到跟踪账号的成交后，这里会按阶段列出耗时。' }));
    signalRows = sites.flatMap((sig) => sig.recent || []).sort((a, b) => b.observed_ms - a.observed_ms).slice(0, 200);
    drawSignals();
    drawLanding(v);
    // History
    $('r-sub').textContent = runs.length ? '最近 ' + runs.length + ' 次，单位：毫秒' : '';
    const p = (x, key = 'p50') => ms(x && x[key]);
    put('r-table', table([
      { label: '时间', cell: (x) => when(x.started_ms) },
      { label: '秒数', num: true, cell: (x) => num(x.seconds, 0) },
      { label: 'BSC 节点', cell: (x) => (x.nodes || {}).rpc || '—' },
      { label: '区块', num: true, cell: (x) => num((x.counts || {}).blocks, 0) },
      { label: '可以决策 P50', num: true, cell: (x) => p((x.stages || {}).ready) },
      { label: '可以决策 P90', num: true, cell: (x) => p((x.stages || {}).ready, 'p90') },
      { label: '模拟买入 P50', num: true, cell: (x) => p((x.estimates || {}).paper_buy) },
      { label: '实盘回复 P50', num: true, cell: (x) => p((x.estimates || {}).live_ack) },
      { label: '接口往返 P50', num: true, cell: (x) => p((x.stages || {}).api) },
      { label: '落盘 P50', num: true, cell: (x) => p((x.stages || {}).commit) },
      { label: '未核对区块', num: true, cell: (x) => num((x.counts || {}).header_late, 0) },
    ], runs, { empty: '暂无' }));
  }
  // From the push of a node on, as no block held the fill then.
  function earlyStages(st, live) {
    return table(spreadCols('上链前下的单', [samples]), [
      ['收到节点推送 → 验完签名', st.header],
      ['等待写入线程', st.wait],
      ['决策', st.decision],
      [live ? '下单：决策后到接口回复' : '模拟下单：预留并记账', st.order],
      ['收到节点推送 → 下单完成', st.total],
      ['请求开始时离出块还有多久，负数是已出块', st.lead],
    ]);
  }
  // Where a buy can land, seen from the one it follows, in the order of the blocks. Those of
  // ROUTINE are always shown, the others once something has landed there.
  const SPOTS = [
    ['before', '早于对方'], ['same_tx', '同一笔交易'], ['same_before', '同块在前'],
    ['same_after', '同块在后'], ['next', '下一区块'], ['two', '晚 2 块'], ['more', '晚 3 块以上'],
    ['passive', '只有挂单成交'], ['none', '没买上'], ['waiting', '等结果'], ['unknown', '查不到区块'],
  ];
  const ROUTINE = new Set(['same_after', 'next', 'two', 'more', 'none']);
  // The columns for rows of which `of` gives the tally.
  function spotCols(rows, of) {
    const shown = SPOTS.filter(([key]) => ROUTINE.has(key) || rows.some((r) => of(r).spots[key]));
    return [
      { label: '跟上', num: true, cell: (r) => h('strong', { text: num(of(r).hits, 0) + ' / ' + num(of(r).all, 0) }) },
      { label: '跟上比例', num: true, cell: (r) => (of(r).rate === null ? '无数据' : of(r).rate + '%') },
      ...shown.map(([key, label]) => ({ label, num: true, cell: (r) => num(of(r).spots[key] || 0, 0) })),
    ];
  }
  // The newest live orders: how long each step took, what became of them, and where they
  // landed, seen from the fill.
  function drawLanding(v) {
    $('o-card').hidden = !v.live;
    if (!v.live) return;
    const own = v.execution || {};
    const orders = own.orders || { n: 0, sent: 0, unsent: 0, outcomes: [], reasons: [] };
    const timed = (own.leave || {}).n || 0;
    $('o-sub').textContent = orders.n ? '最近 ' + num(orders.n, 0) + ' 笔，单位：毫秒' : '';
    put('o-stages', timed ? table(spreadCols('阶段', [samples]), [
      ['决策 → 防重发标记落盘，含复核', own.prepare],
      ['签名', own.sign],
      ['决策 → 请求开始', own.leave],
      ['请求开始 → 接口回复', own.submit],
      ['请求开始 → 平台给出结果', own.venue],
      ['请求开始 → 链上核对完', own.confirm],
    ]) : h('p', {
      class: 'empty',
      text: orders.sent ? '这些订单是旧版本发的，没有记请求开始的时间' : '还没有发出过订单',
    }));
    const listed = (of) => of.map((x) => x.name + ' ' + num(x.n, 0)).join('、');
    const notes = [];
    if (orders.sent) notes.push('请求发出 ' + num(orders.sent, 0) + ' 笔：' + listed(orders.outcomes) + '。');
    if (orders.unsent) notes.push('没有发出 ' + num(orders.unsent, 0) + ' 笔：' + listed(orders.reasons) + '。它们没有发单时间，也不算在耗时里。');
    if (orders.unanswered) notes.push(num(orders.unanswered, 0) + ' 笔的请求没等到平台答复，结果按链上记录核对。');
    if (orders.timed < orders.sent) notes.push('其中 ' + num(orders.sent - orders.timed, 0) + ' 笔是旧版本发的，没有记请求开始的时间，不算在耗时里。');
    put('o-fates', ...notes.map((t) => h('li', { text: t })));
    const landed = v.landing || {};
    const kinds = [['成交上链后跟的买单', landed.followed], ['上链前下的买单', landed.ahead]];
    const rows = kinds.filter((x) => x[1] && x[1].all);
    put('o-blocks', rows.length ? table([
      { label: '买单', cell: (x) => x[0] },
      ...spotCols(rows, (x) => x[1]),
    ], rows) : h('p', { class: 'empty', text: '还没有跟单买单' }));
  }
  // 谁跟得快: who bought how many blocks after the first buy of an account.
  function renderRace(v) {
    raceData = v;
    const pick = $('race-account');
    const was = pick.value;
    pick.replaceChildren(...v.races.map((r) => h('option', {
      value: r.wallet,
      text: r.name + (r.follow ? '' : '（仅观察）') + '，' + num(r.chances, 0) + ' 次机会',
    })));
    if (v.races.some((r) => r.wallet === was)) pick.value = was;
    drawRace();
  }
  const dearer = (text) => {
    if (text === null || text === undefined) return '—';
    if (text === '0') return '一样';
    return text.startsWith('-') ? '便宜 ' + text.slice(1) : '贵 ' + text;
  };
  function drawRace() {
    const v = raceData;
    if (!v) return;
    $('race-pick').hidden = !v.races.length;
    const r = v.races.find((x) => x.wallet === $('race-account').value);
    $('race-sub').textContent = r ? '约每分钟更新一次' : '';
    if (!r) {
      put('race-table', h('p', { class: 'empty', text: '这段时间名单里的 Predict 账号没有主动买入过' }));
      put('race-notes');
      put('race-rows');
      return;
    }
    const runners = [...(r.us ? [r.us] : []), ...r.others];
    const blocks = (x) => (x === null ? '—' : num(x, 0));
    put('race-table', table([
      { label: '谁', cell: (x) => (x.wallet ? who(x.wallet, x.name) : h('strong', { text: x.name })) },
      ...spotCols(runners, (x) => x.tally),
      { label: '晚几块：中位', num: true, cell: (x) => blocks(x.behind_p50) },
      { label: '95%', num: true, cell: (x) => blocks(x.behind_p95) },
      { label: '最多', num: true, cell: (x) => blocks(x.behind_max) },
      { label: '均价比对方', num: true, cell: (x) => dearer(x.dearer) },
    ], runners, { empty: '还没有谁跟在它后面买过' }));
    const notes = [];
    if (r.v2.n) notes.push(num(r.v2.n, 0) + ' 次机会（' + r.v2.share + '%）走新合约，这种不能提前下单。');
    notes.push(r.in_one.share + '% 的首笔买入是一笔成交买完的，其余在同一个区块里分成了几笔。机器人收到买入后等一小会儿，就是为了把这几笔合成一单。几乎都一笔买完的，可以在它的单钱包风控里把“买入合并等待”填 0，收到就跟。');
    if (r.us) {
      notes.push(r.ordered.all
        ? '我们下过单的 ' + num(r.ordered.all, 0) + ' 次里跟上 ' + num(r.ordered.hits, 0) + ' 次（' + r.ordered.rate + '%）。'
        : '这些机会我们都没有下单。');
      if (r.skipped.length) notes.push('没下单的原因：' + r.skipped.map((x) => x[0] + ' ' + num(x[1], 0) + ' 次').join('、') + '。');
    } else {
      notes.push(v.live ? '这段时间没有跟它，所以没有我们的数。' : '模拟盘的订单不上链，这里只比较其他账号。');
    }
    if (r.chances < 100) notes.push('机会不到 100 次，比例会忽高忽低，先别下结论。');
    put('race-notes', ...notes.map((t) => h('li', { text: t })));
    const place = (p) => (p ? p.block + ' #' + p.index : '—');
    put('race-rows', r.rows.length ? table([
      { label: '出块时间', cell: (x) => when(x.at) },
      { label: '市场', cell: (x) => x.market + ' ' + (DIR[x.dir] || x.dir) },
      {
        label: '我们落在',
        cell: (x) => {
          const good = x.spot === 'same_after' || x.spot === 'next';
          const spot = chip(good ? 'good' : 'neutral', x.spot_cn);
          return x.ahead ? h('span', null, spot, ' ', chip('neutral', '上链前下单')) : spot;
        },
      },
      { label: '对方：区块 #序号', num: true, cell: (x) => place(x.theirs) },
      { label: '我们：区块 #序号', num: true, cell: (x) => place(x.ours) },
      { label: '对方均价', num: true, cell: (x) => num(x.price, 3) },
      { label: '我们均价', num: true, cell: (x) => (x.our_price ? num(x.our_price, 3) : '—') },
      { label: '对这笔的处理', wrap: true, cell: (x) => reasonLabel(x.reason) },
    ], r.rows) : null);
  }
  function drawSignals() {
    const only = $('s-orders').checked;
    const rows = signalRows.filter((d) => !only || d.ordered);
    $('s-filters').hidden = !signalRows.length;
    $('s-count').textContent = signalRows.length ? '显示 ' + rows.length + ' / ' + signalRows.length + ' 条（最新 200 条）' : '';
    put('s-recent', signalRows.length ? table([
      { label: '收到时间', cell: (d) => when(d.observed_ms) },
      { label: '账号', cell: (d) => who(d.wallet, d.name) },
      { label: '市场', cell: (d) => d.market },
      { label: '买卖', cell: (d) => (SIDE[d.side] || d.side) + (DIR[d.dir] || d.dir) },
      {
        label: '结果',
        cell: (d) => {
          const said = d.ordered ? h('strong', { text: reasonLabel(d.reason) }) : reasonLabel(d.reason);
          return d.ahead ? h('span', null, said, ' ', chip('neutral', '上链前')) : said;
        },
      },
      { label: '出块→收到', num: true, cell: (d) => ms(d.push) },
      { label: '区块头', num: true, cell: (d) => ms(d.header) },
      { label: '合并等待', num: true, cell: (d) => ms(d.wait) },
      { label: '排队', num: true, cell: (d) => ms(d.queue) },
      { label: '决策', num: true, cell: (d) => ms(d.decision) },
      { label: '下单', num: true, cell: (d) => ms(d.order) },
      { label: '合计', num: true, cell: (d) => h('strong', { text: ms(d.total) }) },
    ], rows, { empty: '没有下单的信号' }) : null);
  }

  function renderQuality(q) {
    if (!q || !q.summary) return;
    const s = q.summary;
    const parts = [];
    if (s.copy_success_rate_pct !== null && s.copy_success_rate_pct !== undefined) {
      parts.push('跟单成功率 ' + num(s.copy_success_rate_pct, 1) + '%');
    }
    if (s.miss_rate_pct !== null && s.miss_rate_pct !== undefined) {
      parts.push('漏单率 ' + num(s.miss_rate_pct, 1) + '%');
    }
    if (s.avg_slippage_cents !== null && s.avg_slippage_cents !== undefined) {
      parts.push('平均滑点 ' + (s.avg_slippage_cents > 0 ? '+' : '') + num(s.avg_slippage_cents, 2) + '¢');
    }
    if (s.fee_drag_u) parts.push('手续费损耗 ' + usd(s.fee_drag_u));
    if (s.avg_delay_ms !== null && s.avg_delay_ms !== undefined) {
      parts.push('平均延迟 ' + num(s.avg_delay_ms, 0) + ' ms');
    }
    // The server keeps this report for up to five minutes while no order, decision or
    // settlement is added: a later fill of an order that is still open shows that late.
    parts.push('统计最多晚 5 分钟');
    $('v-quality-sub').textContent = parts.join(' · ');
    const wallets = q.by_wallet || [];
    put('v-quality-wallets', table([
      { label: '钱包', cell: (r) => who(r.wallet, r.name) },
      { label: '目标场次', num: true, cell: (r) => num(r.target_rounds, 0) },
      { label: '目标胜率', num: true, cell: (r) => (r.target_win_rate_pct === null || r.target_win_rate_pct === undefined ? '—' : num(r.target_win_rate_pct, 1) + '%') },
      { label: '目标净盈亏', num: true, cell: (r) => (r.target_rounds ? signed(r.target_pnl_u) : '—') },
      { label: '我方场次', num: true, cell: (r) => num(r.my_rounds, 0) },
      { label: '我方胜率', num: true, cell: (r) => (r.my_win_rate_pct === null || r.my_win_rate_pct === undefined ? '—' : num(r.my_win_rate_pct, 1) + '%') },
      { label: '我方净盈亏', num: true, cell: (r) => (r.my_settled ? h('strong', { text: signed(r.my_pnl_u) }) : '—') },
      { label: '成功率', num: true, cell: (r) => (r.copy_success_rate_pct === null || r.copy_success_rate_pct === undefined ? '—' : num(r.copy_success_rate_pct, 1) + '%') },
      { label: '平均延迟', num: true, cell: (r) => (r.avg_delay_ms === null || r.avg_delay_ms === undefined ? '—' : num(r.avg_delay_ms, 0) + ' ms') },
      { label: '平均滑点', num: true, cell: (r) => (r.avg_slippage_cents === null || r.avg_slippage_cents === undefined ? '—' : (r.avg_slippage_cents > 0 ? '+' : '') + num(r.avg_slippage_cents, 2) + '¢') },
      { label: '手续费', num: true, cell: (r) => usd(r.fee_drag_u) },
      { label: '主要跳过原因', wrap: true, cell: (r) => r.top_skip || '—' },
    ], wallets, { empty: '暂无可归因的钱包交易记录' }));
    const divs = q.divergences || [];
    $('v-div-sub').textContent = divs.length ? '共发现 ' + divs.length + ' 笔“目标盈利但我方亏损”' : '暂无“目标盈利但我方亏损”的场次';
    put('v-quality-divs', table([
      { label: '市场', cell: (d) => d.market },
      { label: '时段', cell: (d) => d.window },
      { label: '钱包', cell: (d) => who(d.leader, d.name) },
      { label: '目标盈亏', num: true, cell: (d) => signed(d.target_pnl_u) },
      { label: '我方盈亏', num: true, cell: (d) => h('strong', { text: signed(d.my_pnl_u) }) },
      { label: '目标/我方均价', num: true, cell: (d) => num(d.leader_price_cents, 1) + '¢ / ' + (d.my_price_cents === null || d.my_price_cents === undefined ? '—' : num(d.my_price_cents, 1) + '¢') },
      { label: '滑点', num: true, cell: (d) => (d.slippage_cents === null || d.slippage_cents === undefined ? '—' : (d.slippage_cents > 0 ? '+' : '') + num(d.slippage_cents, 2) + '¢') },
      { label: '延迟', num: true, cell: (d) => (d.delay_ms === null || d.delay_ms === undefined ? '—' : num(d.delay_ms, 0) + ' ms') },
      { label: '归因诊断', wrap: true, cell: (d) => d.diagnosis || '—' },
    ], divs, { empty: '无背离场次' }));
  }

  // ---------- polling ----------
  const VIEWS = {
    overview: null,
    decisions: ['/api/decisions', renderDecisions],
    positions: ['/api/positions', renderPositions],
    review: [reviewPath, renderReview],
    alerts: ['/api/alerts', renderAlerts],
    watch: ['/api/watch', renderWatch],
    latency: ['/api/latency', renderLatencyTab],
  };
  let failStreak = 0;
  function banner(text, kind, action, isStale = false) {
    const b = $('banner');
    b.className = 'banner' + (kind ? ' ' + kind : '');
    if (isStale && text) b.dataset.stale = '1';
    else delete b.dataset.stale;
    if (!text) {
      b.replaceChildren();
      b.hidden = true;
      return;
    }
    if (action) {
      const btn = h('button', { type: 'button', class: 'mini', text: action.label });
      btn.style.marginLeft = '10px';
      btn.addEventListener('click', action.onClick);
      b.replaceChildren(h('span', { text }), btn);
    } else {
      b.textContent = text;
    }
    b.hidden = false;
  }
  let notice = 0;
  function flash(text, kind) {
    banner(text, kind, null, false);
    clearTimeout(notice);
    // Long enough to read it.
    notice = setTimeout(() => {
      if (!$('banner').dataset.stale) banner('');
    }, Math.max(6000, String(text).length * 150));
  }
  let pollGen = 0;
  function abortStalledPolls() {
    for (const c of [...pollControllers]) {
      try { c.abort(); } catch (_) {}
    }
    pollControllers.clear();
  }
  function reconnectNow() {
    pollGen += 1;
    abortStalledPolls();
    failStreak = 0;
    busy = false;
    again = false;
    refresh();
  }
  function setStale(err) {
    const severe = !!(err && (err instanceof SessionError || !(err instanceof TunnelError) || failStreak >= 2));
    $('main').classList.toggle('stale', severe);
    if (err instanceof SessionError) {
      clearTimeout(notice);
      banner(err.message, 'bad', { label: '刷新重新认证', onClick: () => window.location.reload() }, true);
    } else if (err && !severe) {
      clearTimeout(notice);
      const nextSec = Math.round(nextPollDelay() / 1000);
      banner('网络或隧道轻微波动（' + nextSec + ' 秒后自动重试）：' + err.message, 'warn', {
        label: '立即重连',
        onClick: reconnectNow,
      }, true);
    } else if (err) {
      clearTimeout(notice);
      const nextSec = Math.round(nextPollDelay() / 1000);
      banner('连接中断（' + nextSec + ' 秒后重试）：' + err.message, 'bad', {
        label: '立即重连',
        onClick: reconnectNow,
      }, true);
    } else if ($('banner').dataset.stale === '1') {
      banner('');
    }
  }
  function nextPollDelay() {
    if (failStreak <= 0) return POLL_MS;
    if (failStreak === 1) return 2000;
    return Math.min(30000, POLL_MS * Math.pow(2, Math.min(failStreak - 1, 3)));
  }
  async function refreshQuality(stampKey, force = false) {
    if (!token || document.hidden || tab !== 'review' || qualityBusy) return;
    if (!force && qualityStampKey === stampKey && (Date.now() - qualityLastAt) < 60000) return;
    qualityBusy = true;
    const sGen = sessionGen;
    try {
      const quality = await api('/api/quality', 'GET', {}, 30000);
      if (sGen !== sessionGen) {
        qualityBusy = false;
        return;
      }
      qualityStampKey = stampKey;
      qualityLastAt = Date.now();
      if (tab === 'review' && quality && changed('quality', quality)) renderQuality(quality);
    } catch (e) {
      if (sGen === sessionGen && e instanceof AuthError) {
        qualityBusy = false;
        logout('令牌已失效，请重新输入');
        return;
      }
      // Keep Review tab responsive even if heavy quality attribution times out transiently.
    }
    qualityBusy = false;
  }
  // Every fill of the day is read for it: asked for once a minute, and with another day.
  async function refreshShares(day) {
    if (!token || document.hidden || tab !== 'review' || sharesBusy || !day) return;
    if (sharesDay === day && drawn.has('shares') && (Date.now() - sharesLastAt) < 60000) return;
    if (sharesDay !== day) {
      sharesData = null;
      drawn.delete('shares');
      $('v-shares-sub').textContent = '正在核对……';
      $('v-shares-note').textContent = '';
      put('v-shares');
      put('v-shares-gaps');
    }
    sharesBusy = true;
    sharesDay = day;
    const sGen = sessionGen;
    const asked = sharesAsk;
    try {
      const v = await api('/api/shares?day=' + encodeURIComponent(day), 'GET', {}, 30000);
      if (sGen !== sessionGen) return;
      // The next round asks again, and until then the page keeps what it shows.
      if (asked !== sharesAsk) return;
      sharesLastAt = Date.now();
      // Another day may have been picked meanwhile: the next round asks for that one.
      if (tab === 'review' && v && v.day === reviewData?.day && changed('shares', v)) renderShares(v);
    } catch (e) {
      if (sGen !== sessionGen) return;
      if (e instanceof AuthError) {
        sharesBusy = false;
        logout('令牌已失效，请重新输入');
        return;
      }
      if (!sharesData) $('v-shares-sub').textContent = '没能读到，稍后再试';
    } finally {
      if (sGen === sessionGen) sharesBusy = false;
    }
  }
  // The same for 谁跟得快, which reads the fills of all accounts.
  async function refreshRace() {
    const hours = $('race-hours').value;
    if (!token || document.hidden || tab !== 'latency' || raceBusy) return;
    if (raceHours === hours && drawn.has('race') && (Date.now() - raceLastAt) < 60000) return;
    if (raceHours !== hours) {
      raceData = null;
      drawn.delete('race');
      $('race-sub').textContent = '正在统计……';
      put('race-table');
      put('race-notes');
      put('race-rows');
    }
    raceBusy = true;
    raceHours = hours;
    const sGen = sessionGen;
    const asked = raceAsk;
    try {
      const v = await api('/api/race?hours=' + encodeURIComponent(hours), 'GET', {}, 30000);
      if (sGen !== sessionGen || asked !== raceAsk) return;
      raceLastAt = Date.now();
      // Another stretch may have been picked meanwhile: the next round asks for that one.
      if (tab === 'latency' && v && String(v.hours) === $('race-hours').value && changed('race', v)) renderRace(v);
    } catch (e) {
      if (sGen !== sessionGen) return;
      if (e instanceof AuthError) {
        raceBusy = false;
        logout('令牌已失效，请重新输入');
        return;
      }
      if (!raceData) $('race-sub').textContent = '没能读到，稍后再试';
    } finally {
      if (sGen === sessionGen) raceBusy = false;
    }
  }
  async function refresh() {
    clearTimeout(timer);
    if (!token || document.hidden) return;
    if (busy) {
      again = true;
      return;
    }
    busy = true;
    const current = tab;
    const sGen = sessionGen;
    const pGen = pollGen;
    const cGen = controlGen;
    try {
      const view = VIEWS[current];
      const path = view && (typeof view[0] === 'function' ? view[0]() : view[0]);
      const reqs = [api('/api/overview'), view ? api(path) : null];
      const [o, data] = await Promise.all(reqs);
      if (sGen !== sessionGen || pGen !== pollGen) {
        if (pGen === pollGen) busy = false;
        return;
      }
      if (cGen !== controlGen) {
        // A control or risk change committed while this poll was in flight; re-poll instead of drawing stale data.
        busy = false;
        again = false;
        refresh();
        return;
      }
      failStreak = 0;
      renderOverview(o);
      if (view && current === tab && changed(current, data)) view[1](data);
      if (current === 'review' && tab === 'review') {
        const qKey = [
          o?.orders?.total ?? '',
          data?.overall?.rounds ?? '',
          data?.overall?.settled ?? '',
          data?.missed_total ?? '',
          data?.day ?? '',
        ].join(':');
        void refreshQuality(qKey, !drawn.has('quality'));
        void refreshShares(data?.day);
      }
      if (current === 'latency' && tab === 'latency') void refreshRace();
      setStale(null);
      $('updated').textContent = '更新于 ' + clockFmt.format(new Date());
    } catch (e) {
      if (sGen !== sessionGen || pGen !== pollGen) {
        if (pGen === pollGen) busy = false;
        return;
      }
      if (e instanceof AuthError) {
        busy = false;
        logout('令牌已失效，请重新输入');
        return;
      }
      failStreak += 1;
      setStale(e);
    }
    busy = false;
    if (again) {
      again = false;
      refresh();
    } else {
      timer = setTimeout(refresh, nextPollDelay());
    }
  }
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) {
      if (failStreak > 0) {
        reconnectNow();
      } else {
        refresh();
      }
    }
  });
  window.addEventListener('online', () => {
    if (token) reconnectNow();
  });

  // ---------- tabs ----------
  const tabs = [...document.querySelectorAll('[role="tab"]')];
  function select(name, focus) {
    tab = name;
    for (const b of tabs) {
      const on = b.dataset.tab === name;
      b.setAttribute('aria-selected', String(on));
      b.tabIndex = on ? 0 : -1;
      $('tab-' + b.dataset.tab).hidden = !on;
      if (on && focus) b.focus();
    }
    hideTip();
    refresh();
  }
  for (const b of tabs) {
    b.addEventListener('click', () => select(b.dataset.tab, false));
    b.addEventListener('keydown', (e) => {
      const i = tabs.indexOf(b);
      const next = e.key === 'ArrowRight' ? i + 1 : e.key === 'ArrowLeft' ? i - 1 : null;
      if (next === null) return;
      e.preventDefault();
      select(tabs[(next + tabs.length) % tabs.length].dataset.tab, true);
    });
  }
  $('v-day').addEventListener('change', (e) => {
    const today = [...e.target.options].find((o) => o.text.endsWith('（今天）'));
    reviewDay = today && today.value === e.target.value ? '' : e.target.value;
    refresh();
  });
  $('v-leader').addEventListener('change', () => {
    drawReviewTables();
    drawShares();
  });
  $('d-reason').addEventListener('change', drawDecisions);
  $('d-search').addEventListener('input', drawDecisions);
  $('d-missed').addEventListener('change', drawDecisions);
  $('d-history').addEventListener('change', drawDecisions);
  $('a-filter').addEventListener('change', drawAlerts);
  $('w-search').addEventListener('input', drawWatchAccounts);
  $('w-only-follow').addEventListener('change', drawWatchAccounts);
  $('w-show-muted').addEventListener('change', drawWatchAccounts);
  try {
    const savedSort = sessionStorage.getItem(WATCH_SORT_KEY);
    if (savedSort) setWatchSortValue(savedSort);
  } catch (_) {}
  $('w-sort').addEventListener('change', () => {
    setWatchSortValue($('w-sort').value);
    drawWatchAccounts();
  });
  $('s-orders').addEventListener('change', drawSignals);
  $('race-hours').addEventListener('change', () => { void refreshRace(); });
  $('race-account').addEventListener('change', drawRace);
  for (const b of document.querySelectorAll('[data-rank]')) {
    b.addEventListener('click', () => {
      rankWindow = b.dataset.rank;
      drawOverviewRank();
    });
  }
  $('reasons-toggle').addEventListener('click', () => {
    const table = $('reasons-table').hidden;
    $('reasons-table').hidden = !table;
    $('reasons-chart').hidden = table;
    $('reasons-toggle').textContent = table ? '图表' : '表格';
    $('reasons-toggle').setAttribute('aria-pressed', String(table));
  });

  // ---------- controls ----------
  // Exclusive confirmation dialog: opening a new confirmation immediately cancels any
  // prior unresolved confirmation so a single click can never execute two actions (R03/UX-01).
  function cancelPendingConfirm() {
    if (activeConfirm) {
      const cancel = activeConfirm;
      activeConfirm = null;
      cancel(false);
    }
    const d = $('confirm');
    if (d && d.open) d.close('cancel');
  }
  function confirmed(action) {
    cancelPendingConfirm();
    const d = $('confirm');
    const gen = ++confirmGen;
    $('confirm-title').textContent = action.title;
    $('confirm-text').textContent = action.text;
    const ok = $('confirm-ok');
    ok.textContent = action.ok;
    ok.className = action.danger ? 'danger-confirm' : 'primary';
    d.returnValue = '';
    return new Promise((resolve) => {
      let settled = false;
      const onClose = () => finish(gen === confirmGen && d.returnValue === 'ok');
      const finish = (val) => {
        if (settled) return;
        settled = true;
        d.removeEventListener('close', onClose);
        if (activeConfirm === finish) activeConfirm = null;
        resolve(val);
      };
      activeConfirm = finish;
      d.addEventListener('close', onClose);
      d.showModal();
      $('confirm-cancel').focus();
    });
  }
  $('confirm-ok').addEventListener('click', () => $('confirm').close('ok'));
  $('confirm-cancel').addEventListener('click', () => $('confirm').close('cancel'));

  function actions(live) {
    return {
      pause: {
        title: '暂停新开仓？', ok: '暂停新开仓', done: '已暂停新开仓',
        text: '暂停后不再开新仓。已有持仓仍会跟随目标账号减仓。',
      },
      emergency: {
        title: '紧急停止？', ok: '紧急停止', done: '已紧急停止', danger: true,
        text: '停止全部自动动作，包括减仓。' + (live
          ? '实盘账本只能在服务器上执行 resume 解除。'
          : '解除需点击“解除暂停”，或在服务器上执行 resume。'),
      },
      resume: {
        title: '解除暂停？', ok: '解除暂停', done: '已解除暂停',
        text: '恢复模拟开仓。链重组停机中或有订单没有结果时会被拒绝，冻结的市场不会解锁。',
      },
    };
  }
  async function act(name) {
    const sGen = sessionGen;
    const aGen = ++actionGen;
    const action = actions(live)[name];
    if (!(await confirmed(action))) return;
    if (sGen !== sessionGen || aGen !== actionGen) return;
    try {
      const res = await api('/api/control/' + name, 'POST');
      if (sGen !== sessionGen) return;
      controlGen += 1;
      if (res && res.portfolio) renderOverview(res);
      flash(action.done, 'ok');
      refresh();
    } catch (e) {
      if (e instanceof AuthError) return logout('令牌已失效，请重新输入');
      if (sGen === sessionGen) flash(e.message, 'bad');
    }
  }
  for (const name of ['pause', 'emergency', 'resume']) {
    $('act-' + name).addEventListener('click', () => act(name));
  }
  // ---------- login ----------
  function showLogin(message) {
    $('app').hidden = true;
    $('login').hidden = false;
    $('login-error').textContent = message || '';
    $('login-error').hidden = !message;
    $('token').value = '';
    $('token').focus();
  }
  function logout(message) {
    sessionGen += 1;
    pollGen += 1;
    actionGen += 1;
    controlGen += 1;
    confirmGen += 1;
    ruleDialogGen += 1;
    ratioDialogGen += 1;
    for (const c of [...inFlight]) {
      try { c.abort(); } catch (_) {}
    }
    inFlight.clear();
    pollControllers.clear();
    etagCache.clear();
    token = null;
    sessionStorage.removeItem(KEY);
    try { sessionStorage.removeItem(WATCH_SORT_KEY); } catch (_) {}
    clearTimeout(timer);
    clearTimeout(notice);
    busy = false;
    again = false;
    qualityBusy = false;
    qualityStampKey = '';
    qualityLastAt = 0;
    sharesBusy = false;
    sharesDay = null;
    sharesLastAt = 0;
    sharesData = null;
    raceBusy = false;
    raceHours = null;
    raceLastAt = 0;
    raceData = null;
    failStreak = 0;
    drawn.clear();
    watchSelected.clear();
    closeImport(true);
    fundersSeq += 1;
    fundersError('');
    $('funders-text').value = '';
    $('w-funders').replaceChildren();
    polySeq += 1;
    polyError('');
    $('poly-text').value = '';
    $('w-poly').replaceChildren();
    editBase = null;
    editWindowMs = null;
    limitsView = null;
    $('limits-form').hidden = true;
    $('limits-error').textContent = '';
    $('limits-error').hidden = true;
    cancelPendingConfirm();
    ruleWallet = null;
    ruleBase = null;
    ratioWallet = null;
    ratioRevision = null;
    if ($('rule-dialog').open) $('rule-dialog').close();
    if ($('ratio-dialog') && $('ratio-dialog').open) $('ratio-dialog').close();
    if ($('decision-dialog') && $('decision-dialog').open) $('decision-dialog').close();
    if ($('deleted-dialog') && $('deleted-dialog').open) $('deleted-dialog').close();
    watchView = null;
    decisionRows = [];
    decisionsLoadedExtra = [];
    decisionsMeta = { total: 0, hasMore: false, nextBefore: null };
    if ($('d-more-bar')) $('d-more-bar').hidden = true;
    if ($('p-net-track-table')) $('p-net-track-table').textContent = '';
    if ($('p-net-track-sub')) $('p-net-track-sub').textContent = '';
    if ($('p-net-track-card')) $('p-net-track-card').hidden = true;
    signalRows = [];
    alertRows = [];
    reviewData = null;
    lastPerf = null;
    rankWindow = 'all';
    overviewRankSort = { key: 'pnl', dir: 'desc' };
    leaderDaySort = { key: 'pnl', dir: 'desc' };
    leaderAllSort = { key: 'pnl', dir: 'desc' };
    reviewDay = '';
    $('d-reason').value = '';
    if ($('d-cause')) $('d-cause').value = '';
    $('d-search').value = '';
    $('d-missed').checked = false;
    $('d-history').checked = false;
    $('v-leader').value = '';
    $('a-filter').value = '';
    $('w-search').value = '';
    if ($('w-filter')) $('w-filter').value = 'all';
    $('w-only-follow').checked = false;
    $('w-show-muted').checked = false;
    $('w-sort').value = 'default';
    if ($('w-batch-bar')) $('w-batch-bar').hidden = true;
    $('s-orders').checked = false;
    banner('');
    hideTip();
    showLogin(message);
  }
  async function enter(candidate) {
    token = candidate;
    const o = await api('/api/overview');
    sessionStorage.setItem(KEY, candidate);
    $('login').hidden = true;
    $('app').hidden = false;
    renderOverview(o);
    select(tab, false);
  }
  $('login-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const candidate = $('token').value.trim();
    if (candidate.length < 16) {
      showLogin('令牌至少 16 个字符');
      return;
    }
    const button = $('login-submit');
    button.disabled = true;
    button.textContent = '正在验证…';
    try {
      await enter(candidate);
    } catch (err) {
      token = null;
      showLogin(err instanceof AuthError ? '令牌不正确' : err.message);
    } finally {
      button.disabled = false;
      button.textContent = '进入控制台';
    }
  });
  $('logout').addEventListener('click', () => logout(''));

  if (token) {
    enter(token).catch((err) => {
      token = null;
      sessionStorage.removeItem(KEY);
      showLogin(err instanceof AuthError ? '令牌已失效，请重新输入' : err.message);
    });
  } else {
    showLogin('');
  }
})();
