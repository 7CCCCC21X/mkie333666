'use strict';
// Web console. Everything from the server is inserted as text, never as HTML.
(() => {
  const KEY = 'predict-console-token';
  const POLL_MS = 3000;
  const $ = (id) => document.getElementById(id);
  let token = sessionStorage.getItem(KEY);
  let tab = 'overview';
  let timer = 0;
  let busy = false;
  let again = false;
  let live = false;
  let decisionRows = [];
  let signalRows = [];
  // Unchanged data is not drawn again, so focus, selection and hover survive a poll.
  const drawn = new Map();
  function changed(key, data) {
    const sig = JSON.stringify(data);
    if (drawn.get(key) === sig) return false;
    drawn.set(key, sig);
    return true;
  }

  class AuthError extends Error {}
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
  const usd = (v) => (v === null || v === undefined ? '—' : num(v, 2) + ' U');
  const timeFmt = new Intl.DateTimeFormat('zh-CN', {
    timeZone: 'Asia/Shanghai', hour12: false, month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit',
  });
  const clockFmt = new Intl.DateTimeFormat('zh-CN', {
    timeZone: 'Asia/Shanghai', hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit',
  });
  const when = (ms) => (typeof ms === 'number' && ms > 0 ? timeFmt.format(new Date(ms)) : '—');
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
  const ADDRESS = /^0x[0-9a-f]{40}$/;
  const short = (s) => (typeof s === 'string' && s.length > 14 ? s.slice(0, 6) + '…' + s.slice(-4) : s || '—');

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
  function address(addr) {
    if (typeof addr !== 'string' || !ADDRESS.test(addr)) return h('span', { class: 'mono', text: addr || '—' });
    return h('a', {
      class: 'mono', href: 'https://bscscan.com/address/' + encodeURIComponent(addr), target: '_blank',
      rel: 'noopener noreferrer', title: addr, text: short(addr),
    });
  }
  function who(addr, name) {
    if (!name) return address(addr);
    return h('span', { title: addr || '' }, name);
  }
  // cols: { label, num, wrap, cell(row) }
  function table(cols, rows, opts = {}) {
    if (!rows.length) return h('p', { class: 'empty', text: opts.empty || '暂无数据' });
    const cls = (c) => [c.num ? 'num' : '', c.wrap ? 'wrap' : ''].join(' ').trim() || null;
    return h('table', null,
      h('thead', null, h('tr', null, cols.map((c) => h('th', { class: c.num ? 'num' : null, scope: 'col', text: c.label })))),
      h('tbody', null, rows.map((r) => h('tr', { class: opts.rowClass ? opts.rowClass(r) : null },
        cols.map((c) => h('td', { class: cls(c) }, c.cell(r)))))));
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
  async function api(path, method = 'GET', body = {}) {
    // Same-origin cookies are only ever a proxy's own login, such as Cloud Shell's web
    // preview, which refuses requests without it. The console itself reads only the token.
    const init = {
      method, cache: 'no-store', credentials: 'same-origin', redirect: 'error',
      headers: { 'X-Console-Token': token },
    };
    if (method === 'POST') {
      init.headers['Content-Type'] = 'application/json';
      init.body = JSON.stringify(body);
    }
    let res;
    try {
      res = await fetch(path, init);
    } catch {
      throw new ApiError('无法连接控制台服务');
    }
    if (res.status === 401) throw new AuthError('令牌无效');
    let data = null;
    try {
      data = await res.json();
    } catch {
      data = null;
    }
    if (!res.ok) throw new ApiError((data && data.error) || '请求失败（' + res.status + '）');
    return data;
  }

  // ---------- overview ----------
  function renderHeader(o) {
    const pills = [h('span', { class: 'chip plain', text: o.live ? '实盘账本' : '模拟账本' })];
    if (o.running) pills.push(chip('good', '常驻进程运行中'));
    else if (o.heartbeat_ms) pills.push(chip('critical', '常驻进程未运行，心跳 ' + ago(o.now - o.heartbeat_ms)));
    else pills.push(chip('critical', '常驻进程未运行'));
    if (o.emergency) pills.push(chip('critical', '紧急停止'));
    else if (o.paused) pills.push(chip('warning', '已暂停新开仓'));
    // Only the manual switches. The daily risk budget has its own meter, which can still refuse.
    else pills.push(chip('good', '未暂停开仓'));
    if (o.reorg) pills.push(chip('critical', '链重组待核对'));
    if (o.pending) pills.push(chip('warning', '有未决订单'));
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
    $('act-resume').title = blocked ? '链重组或订单未知，需先在服务器上核对' : '';
  }

  function value(id, text, unit) {
    put(id, text, unit ? h('span', { class: 'unit', text: unit }) : null);
  }
  function renderOverview(o) {
    live = !!o.live;
    renderHeader(o);
    const p = o.portfolio;
    const L = o.limits;
    const m = o.metrics;
    value('k-cash', num(p.cash), 'U');
    $('k-cash-sub').textContent = o.live ? '执行钱包现金 ' + usd(o.execution_cash) : '策略本金 ' + usd(L.cash);
    value('k-loss', num(p.loss), 'U');
    $('k-loss-sub').textContent = '北京时间当日，已实现部分';
    value('k-open', p.open + ' / ' + L.max_markets, '个');
    $('k-open-sub').textContent = '持仓成本 ' + usd(p.open_basis) + '，已平仓 ' + p.closed + ' 个';
    value('k-orders', num(m.orders, 0), '笔');
    $('k-orders-sub').textContent = '未完成 ' + m.incomplete + '，失败 ' + m.failed;

    // can_open: today's realized loss plus the cost of open positions stays under the limit.
    const used = Number(p.loss) + Number(p.open_basis);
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
    put('risk-text', '已用 ', h('strong', { text: usd(used) }), ' / 上限 ' + usd(L.loss) + '（' + num(share * 100, 1) + '%）。当日已实现亏损 ' + usd(p.loss) + '，持仓成本 ' + usd(p.open_basis) + '。剩余 ' + usd(Math.max(0, limit - used)) + '。');
    put('risk-state', level === 'critical' ? chip('critical', '已到上限，新开仓会被拒绝')
      : level === 'warning' ? chip('warning', '接近上限') : chip('good', '额度充足'));

    renderReasons(m);
    renderLatency(o);
    renderSources(o);
    renderRuntime(o);
    renderLimits(o);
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
    for (const [k, v] of Object.entries(o.sources || {}).sort()) {
      if (k.startsWith('health:')) {
        const name = k.slice(7);
        const why = typeof o.sources['why:' + name] === 'string' ? '：' + o.sources['why:' + name] : '';
        const brief = o.sources['brief:' + name];
        const back = typeof brief === 'number' && brief > 0 ? '（今日短暂中断 ' + brief + ' 次，已自动恢复）' : '';
        items.push(h('li', null, v === true ? chip('good', name + ' 正常' + back) : chip('critical', name + ' 不可用' + why)));
      } else if (k.startsWith('lock:') && v === true) {
        items.push(h('li', null, chip('serious', '市场 ' + k.slice(5) + ' 已冻结')));
      }
    }
    if (!items.length) {
      items.push(h('li', { class: 'muted', text: o.feed === 'network' ? '数据源尚未报告状态' : '离线模式，没有连接外部数据源' }));
    }
    put('sources', ...items);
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
    const pairs = [
      ['账本', (o.live ? '实盘' : '模拟') + (o.exchange_compiled ? '，已编入交易组件' : '，未编入交易组件')],
      ['数据源', { offline: '离线', network: '联网' }[o.feed] || '尚未运行'],
      ['心跳', o.heartbeat ? o.heartbeat + '（' + ago(o.now - o.heartbeat_ms) + '）' : '无'],
      ['最新确认区块', blockText(o.head) || '—'],
      ['Telegram', (o.telegram === 'enabled' ? '已启用发送' : '仅预览') + '；投递 ' + delivery(o.delivery)],
      ['观察范围', '初始钱包 ' + o.wallets + '，信号账号 ' + o.signals + '，图谱账号 ' + o.accounts + '，待复核 ' + o.candidates],
    ];
    if (o.live) {
      pairs.push(['执行钱包', address(o.executor)]);
      pairs.push(['钱包与资金', (o.wallet_ready ? '钱包已就绪' : '钱包未就绪') + '，' + (o.funds_ready ? '资金已就绪' : '资金未就绪')]);
    }
    kv('runtime', pairs);
  }
  // The money limits in force. The console can change them: limits.risk holds them as the
  // server takes them back, limits.configured as the config or risk file sets them.
  let limitsView = null;
  // A decimal as the server prints it: "007.50" is "7.5".
  function norm(v) {
    const [whole, frac = ''] = String(v).trim().split('.');
    const w = whole.replace(/^0+(?=\d)/, '');
    const f = frac.replace(/0+$/, '');
    return f ? w + '.' + f : w;
  }
  const sizeText = (r) => (Number(r.ratio) > 0 ? '按目标买入额比例 ' + r.ratio + '，不超过单笔上限' : '固定 ' + usd(r.fixed));
  function renderLimits(o) {
    const L = o.limits;
    const R = L.risk;
    const F = L.configured;
    // Spaced the way Chinese text sets a Latin word.
    const file = o.live ? '风控文件' : ' config.json ';
    limitsView = { R, live: !!o.live, editable: !!L.editable, cash: o.portfolio.cash, wallet: o.execution_cash };
    // A value set on the console shows the configured one next to it.
    const was = (same, text) => (same ? null : h('span', { class: 'was', text: file.trimStart() + '里是 ' + text }));
    const differs = (k) => norm(R[k]) !== norm(F[k]);
    const pairs = [
      ['策略本金', [usd(L.cash), was(!differs('capital'), usd(F.capital))]],
      ['下单金额', [sizeText(R), was(sizeText(R) === sizeText(F), sizeText(F))]],
      ['单笔上限', [usd(L.max_order), was(!differs('maxOrder'), usd(F.maxOrder))]],
      ['每期累计买入', [usd(L.max_market), was(!differs('maxMarket'), usd(F.maxMarket))]],
      ['同时持仓市场', [L.max_markets + ' 个', was(R.maxMarkets === F.maxMarkets, F.maxMarkets + ' 个')]],
      ['亏损与持仓成本上限', [usd(L.loss) + '（北京时间当日）', was(!differs('loss'), usd(F.loss))]],
      ['触发', '单账号 ' + num(L.window_ms / 1000, 1) + ' 秒内主动买入累计 ' + usd(L.trigger)],
      ['同向确认', L.confirmations + ' 个账号'],
      ['追价与最高买价', '追价 ' + num(L.chase, 4) + '，最高 ' + num(L.max_price, 4)],
      ['收盘前停止开仓', num(L.cutoff_ms / 1000, 1) + ' 秒'],
    ];
    kv('limits', pairs);
    const restart = o.live ? '改风控文件后执行 sudo bash live.sh start' : '改 config.json 后重启模拟盘';
    $('limits-note').textContent = L.editable
      ? '前六项可以点“修改资金参数”调整，保存后从机器人的下一笔决策起生效，并发 Telegram 提醒。其余几项' + restart + '。在服务器上改了' + file + '里这六项中的任何一项再重启，六项全部以文件为准。'
      : '机器人换上新版本后，前六项才能在这里调整（' + (o.live ? '实盘：sudo bash live.sh start' : '重启模拟盘') + '）。';
    const editing = !$('limits-form').hidden;
    $('limits-edit').hidden = !L.editable || editing;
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
  const COUNT = /^\d{1,3}$/;
  // The limits in force when the form opened. A change made meanwhile is refused.
  let editBase = null;
  function limitsError(text) {
    $('limits-error').textContent = text || '';
    $('limits-error').hidden = !text;
  }
  function showMode() {
    const ratio = $('f-mode').value === 'ratio';
    $('row-fixed').hidden = ratio;
    $('row-ratio').hidden = !ratio;
    if (ratio && Number($('f-ratio').value) === 0) $('f-ratio').value = '';
  }
  function openLimits() {
    if (!limitsView || !limitsView.editable) return;
    const v = limitsView;
    editBase = v.R;
    for (const f of FIELDS) {
      $(f.id).value = String(v.R[f.key]);
      $(f.id).removeAttribute('aria-invalid');
    }
    $('f-mode').value = Number(v.R.ratio) > 0 ? 'ratio' : 'fixed';
    showMode();
    limitsError('');
    $('limits-form-sub').textContent = '现在策略现金 ' + usd(v.cash) + (v.live ? '，执行钱包现金 ' + usd(v.wallet) : '') + '。保存前会先列出改动，确认后才生效。';
    $('limits-form').hidden = false;
    $('limits-edit').hidden = true;
    $('f-capital').focus();
  }
  function closeLimits(focus = true) {
    $('limits-form').hidden = true;
    editBase = null;
    limitsError('');
    $('limits-edit').hidden = !(limitsView && limitsView.editable);
    if (focus && !$('limits-edit').hidden) $('limits-edit').focus();
  }
  // The form as the server takes it, or null after marking what cannot be read.
  function readLimits() {
    const ratio = $('f-mode').value === 'ratio';
    const out = {};
    const bad = [];
    for (const f of FIELDS) {
      const input = $(f.id);
      let text = input.value.trim();
      // Of the fixed amount and the ratio, the one not in use keeps its value or is zero.
      if (f.key === 'ratio' && !ratio) text = '0';
      if (f.key === 'fixed' && ratio) text = String(editBase.fixed);
      const ok = (f.count ? COUNT : AMOUNT).test(text);
      if (ok) input.removeAttribute('aria-invalid');
      else input.setAttribute('aria-invalid', 'true');
      if (!ok) bad.push(f.name);
      else out[f.key] = f.count ? Number(text) : norm(text);
    }
    if (bad.length) {
      limitsError(bad.join('、') + '：请填写数字，金额最多 18 位小数，市场个数填整数');
      return null;
    }
    return out;
  }
  async function saveLimits(e) {
    e.preventDefault();
    if (!editBase) return;
    const limits = readLimits();
    if (!limits) return;
    const base = editBase;
    const button = $('limits-save');
    button.disabled = true;
    limitsError('');
    try {
      // The server checks and lists the change without saving it.
      const check = await api('/api/limits', 'POST', { base, limits, check: true });
      const lines = [...check.changes, ...check.notes.map((n) => '注意：' + n)];
      const ok = await confirmed({
        title: '修改风控？',
        text: lines.join('\n') + '\n\n保存后从机器人的下一笔决策起生效，Telegram 会收到提醒。',
        ok: '确认修改',
        danger: limitsView.live && check.raises,
      });
      if (!ok) return;
      renderOverview(await api('/api/limits', 'POST', { base, limits }));
      closeLimits();
      flash('风控已修改，下一笔决策起生效', 'ok');
      refresh();
    } catch (err) {
      if (err instanceof AuthError) return logout('令牌已失效，请重新输入');
      limitsError(err.message);
    } finally {
      button.disabled = false;
    }
  }
  $('limits-edit').addEventListener('click', openLimits);
  $('limits-cancel').addEventListener('click', () => closeLimits());
  $('limits-form').addEventListener('submit', saveLimits);
  $('f-mode').addEventListener('change', showMode);

  // ---------- decisions ----------
  function renderDecisions(list) {
    decisionRows = list;
    const select = $('d-reason');
    const current = select.value;
    const reasons = [...new Set(list.map((d) => d.reason))].sort();
    select.replaceChildren(h('option', { value: '', text: '全部' }), ...reasons.map((r) => h('option', { value: r, text: reasonLabel(r) })));
    select.value = reasons.includes(current) ? current : '';
    drawDecisions();
  }
  function drawDecisions() {
    const reason = $('d-reason').value;
    const hide = $('d-history').checked;
    const rows = decisionRows.filter((d) => (!reason || d.reason === reason) && !(hide && d.history));
    $('d-count').textContent = '显示 ' + rows.length + ' / ' + decisionRows.length + ' 条（最新 200 条）';
    put('d-table', table([
      { label: '观察时间', cell: (d) => when(d.observed_ms) },
      { label: '账号', cell: (d) => who(d.wallet, d.name) },
      { label: '市场', cell: (d) => d.market },
      { label: '买卖', cell: (d) => SIDE[d.side] || d.side },
      { label: '方向', cell: (d) => DIR[d.dir] || d.dir },
      { label: '结果', cell: (d) => (d.intent ? h('strong', { text: reasonLabel(d.reason) }) : reasonLabel(d.reason)) },
      { label: '出块到观察', num: true, cell: (d) => (d.history ? '历史补账' : num((d.observed_ms - d.source_ms) / 1000, 1) + ' 秒') },
      { label: '决策耗时（微秒）', num: true, cell: (d) => num(d.decision_us, 0) },
      { label: '订单', cell: (d) => (d.intent ? h('span', { class: 'mono', title: d.intent, text: short(d.intent) }) : '') },
    ], rows, { empty: '没有符合条件的决策', rowClass: (d) => (d.history ? 'dim' : null) }));
  }

  // ---------- positions ----------
  const ORDER = {
    FILLED: ['good', '已成交'], PENDING: ['warning', '待成交'], UNKNOWN: ['critical', '状态未知'],
    PARTIAL_CANCELLED: ['serious', '部分成交后撤销'], FAILED: ['critical', '失败'],
  };
  function orderState(s) {
    if (ORDER[s]) return chip(ORDER[s][0], ORDER[s][1]);
    return s === 'CANCELLED' ? '已撤销' : String(s);
  }
  function positionState(p) {
    if (p.locked) return chip('serious', '已冻结');
    if (p.open) return '持有';
    if (p.winner) return '已结算，' + (DIR[p.winner] || p.winner) + '方胜';
    return '已平仓';
  }
  function renderPositions(d) {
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
      { label: '开仓次数', num: true, cell: (p) => p.opens },
    ], d.positions, { empty: '还没有策略持仓', rowClass: (p) => (p.open ? null : 'dim') }));
    put('o-table', table([
      { label: '订单', cell: (o) => h('span', { class: 'mono', title: o.hash || '', text: o.id }) },
      { label: '市场', cell: (o) => o.market },
      { label: '买卖', cell: (o) => SIDE[o.side] || o.side },
      { label: '方向', cell: (o) => DIR[o.dir] || o.dir },
      { label: '状态', cell: (o) => orderState(o.status) },
      { label: '请求', num: true, cell: (o) => (o.side === 'BUY' ? usd(o.requested) : num(o.requested, 4) + ' 份') },
      { label: '限价', num: true, cell: (o) => num(o.limit, 4) },
      { label: '预期均价', num: true, cell: (o) => num(o.expected && o.expected.avg, 4) },
      { label: '已成交份额', num: true, cell: (o) => num(o.filled && o.filled.qty, 4) },
      { label: '已成交金额', num: true, cell: (o) => usd(o.filled && o.filled.cash) },
      { label: '滑点', num: true, cell: (o) => (o.slippage ? num(o.slippage, 4) : '—') },
      { label: '跟随账号', cell: (o) => who(o.leader, o.name) },
    ], d.orders, { empty: '还没有策略订单' }));
  }

  // ---------- alerts ----------
  const KIND = {
    紧急停止: 'critical', 暂停新开仓: 'warning', 市场已冻结: 'serious', 本地恢复: 'good',
    数据源状态: 'neutral', 复核队列已满: 'warning',
  };
  function renderAlerts(list) {
    if (!list.length) {
      put('alerts', h('li', { class: 'empty', text: '还没有提醒' }));
      return;
    }
    put('alerts', ...list.map((a) => h('li', { class: 'alert' },
      h('div', { class: 'alert-head' },
        KIND[a.kind] ? chip(KIND[a.kind], a.kind) : h('span', { class: 'chip plain', text: a.kind }),
        h('span', { class: 'muted small', text: when(a.time_ms) }),
        h('span', { class: 'muted small', text: 'Telegram：' + delivery(a.delivery) })),
      h('p', { class: 'alert-body', text: a.text }))));
  }

  // ---------- watch ----------
  function renderWatch(w) {
    const block = blockText(w.head);
    const head = block ? '，截至区块 ' + block : '';
    $('w-sub').textContent = '图谱账号 ' + w.accounts.length + ' 个，待复核 ' + w.candidates.length + ' 个，公共路径地址 ' + w.public + ' 个，合约 ' + w.contracts + ' 个，外部大额阈值 ' + usd(w.threshold) + head;
    const accounts = [...w.accounts].sort((a, b) => Number(b.signal) - Number(a.signal) || String(a.name).localeCompare(String(b.name)));
    put('w-accounts', table([
      { label: '名称', cell: (a) => a.name || '—' },
      { label: '分组', cell: (a) => a.group || '—' },
      { label: '地址', cell: (a) => address(a.address) },
      { label: '信号账号', cell: (a) => (a.signal ? '是' : '否') },
      { label: '最近确认现金', num: true, cell: (a) => (a.cash === null || a.cash === undefined ? '未知' : usd(a.cash)) },
      { label: '资金路径', num: true, cell: (a) => (a.hops ? a.hops + ' 跳' : '—') },
    ], accounts, { empty: '没有观察账号' }));
    put('w-candidates', table([
      { label: '地址', cell: (c) => address(c.address) },
      { label: '原因', wrap: true, cell: (c) => c.reason },
      { label: '最近转入', num: true, cell: (c) => usd(c.amount) },
      { label: '来源', cell: (c) => address(c.from) },
      { label: '时间', cell: (c) => when(c.time_ms) },
      { label: '跳数', num: true, cell: (c) => c.hops },
      { label: '已尝试', num: true, cell: (c) => c.attempts },
      { label: '下次复核', cell: (c) => when(c.next_ms) },
    ], w.candidates, { empty: '没有待复核地址' }));
    const external = Object.entries(w.external_above || {}).sort((a, b) => Number(b[1]) - Number(a[1]));
    put('w-external', table([
      { label: '地址', cell: (e) => address(e[0]) },
      { label: '余额', num: true, cell: (e) => usd(e[1]) },
    ], external, { empty: '没有超过阈值的外部余额' }));
    const marks = Array.isArray(w.marks) ? w.marks : [];
    put('w-marks', table([
      { label: '地址', cell: (m) => address(m.address) },
      { label: '分组', cell: (m) => m.group || '—' },
      { label: '现金', num: true, cell: (m) => usd(m.cash) },
      { label: '可跟踪持仓估值', num: true, cell: (m) => (m.tracked_position_value === null || m.tracked_position_value === undefined ? '未知' : usd(m.tracked_position_value)) },
      { label: '截至', cell: (m) => m.as_of || '—' },
    ], marks, { empty: '还没有余额估值' }));
  }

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
    ...['p50', 'p90', 'p99', 'max'].map((k) => ({ label: k === 'max' ? '最大' : k.toUpperCase(), num: true, cell: (r) => ms(r[1] && r[1][k]) })),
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
      $('l-when').textContent = when(r.started_ms) + '，测 ' + num(r.seconds, 0) + ' 秒';
      $('l-sub').textContent = '收到 ' + num(k.logs, 0) + ' 条成交日志，来自 ' + num(k.blocks, 0) + ' 个区块。单位：毫秒。BSC 节点 ' + (n.rpc || '—') + '，Predict 接口 ' + (n.api || '—') + '。';
      put('l-estimates', table(spreadCols('预估：出块 → 下单'), [
        ['模拟买入', e.paper_buy],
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
        ['Predict 接口往返', s.api],
      ];
      // Runs from before pushed headers checked every header over HTTPS and have no comparison.
      if (s.header_https !== undefined) stages.push(['对照：收到推送 → HTTPS 节点答复区块头', s.header_https]);
      put('l-stages', table(spreadCols('阶段', [samples]), stages));
      const wait = num((r.settings || {}).header_wait_ms, 0);
      const notes = ['卖出的合并等待从收到推送时开始计，与等区块头同时进行。'];
      if (k.heads === undefined) {
        notes.push('区块头第一次没查到 ' + num(k.header_misses, 0) + ' 次；等满 ' + wait + ' 毫秒仍未核对成功 ' + num(k.header_late, 0) + ' 个区块，常驻进程遇到这种区块会断开重连，其中的成交来不及跟单。');
        notes.push('区块哈希不一致 ' + num(k.hash_mismatch, 0) + ' 次；WebSocket 重连 ' + num(k.reconnects, 0) + ' 次。');
      } else {
        notes.push('区块头用 WSS 节点推送的：' + num(k.header_pushed_first, 0) + ' 个区块在第一条成交日志之前就推送到了，' + num(k.header_pushed_after, 0) + ' 个在之后由推送补上，' + num(k.header_https_first, 0) + ' 个由 HTTPS 节点先答。');
        notes.push('推送和 HTTPS 等满 ' + wait + ' 毫秒都没拿到区块头的 ' + num(k.header_late, 0) + ' 个，常驻进程遇到这种区块会断开重连，其中的成交来不及跟单；HTTPS 节点先答了另一个区块 ' + num(k.hash_mismatch, 0) + ' 次，常驻进程遇到会停下等复核；WebSocket 重连 ' + num(k.reconnects, 0) + ' 次。');
      }
      if (!s.decision) notes.push('该账本当时还没有实时决策，决策和模拟下单按 0 计，平时只有几十微秒。');
      if (r.api_key !== true) notes.push('当时未配置 PREDICT_API_KEY，接口回复 HTTP ' + (s.api_status ?? '—') + '，只测了网络往返。');
      notes.push('实盘两行用接口往返估算，测速不会真的下单。');
      put('l-notes', ...notes.map((t) => h('li', { text: t })));
    }
    // Real signals
    const sig = v.signals || {};
    const st = sig.stages || {};
    $('s-sub').textContent = st.push ? '最近 ' + num(st.push.n, 0) + ' 次实时决策，单位：毫秒' : '';
    put('s-stages', st.push ? table(spreadCols('阶段', [samples]), [
      ['出块 → 收到推送', st.push],
      ['收到推送 → 区块头就绪', st.header],
      ['卖出合并等待', st.wait],
      ['等待写入线程', st.queue],
      ['决策', st.decision],
      [v.live ? '下单：决策后到接口回复' : '模拟下单：预留并记账', st.order],
      ['出块 → 决策完成或下单完成', st.total],
      ['其中下单的信号：出块 → 下单完成', sig.orders],
    ]) : h('p', { class: 'empty', text: '还没有实时信号。常驻进程以 FEED=network 运行并收到跟踪账号的成交后，这里会按阶段列出耗时。' }));
    signalRows = sig.recent || [];
    drawSignals();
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
      { label: '结果', cell: (d) => (d.ordered ? h('strong', { text: reasonLabel(d.reason) }) : reasonLabel(d.reason)) },
      { label: '出块→收到', num: true, cell: (d) => ms(d.push) },
      { label: '区块头', num: true, cell: (d) => ms(d.header) },
      { label: '合并等待', num: true, cell: (d) => ms(d.wait) },
      { label: '排队', num: true, cell: (d) => ms(d.queue) },
      { label: '决策', num: true, cell: (d) => ms(d.decision) },
      { label: '下单', num: true, cell: (d) => ms(d.order) },
      { label: '合计', num: true, cell: (d) => h('strong', { text: ms(d.total) }) },
    ], rows, { empty: '没有下单的信号' }) : null);
  }

  // ---------- polling ----------
  const VIEWS = {
    overview: null,
    decisions: ['/api/decisions', renderDecisions],
    positions: ['/api/positions', renderPositions],
    alerts: ['/api/alerts', renderAlerts],
    watch: ['/api/watch', renderWatch],
    latency: ['/api/latency', renderLatencyTab],
  };
  function banner(text, kind) {
    const b = $('banner');
    b.className = 'banner' + (kind ? ' ' + kind : '');
    b.textContent = text;
    b.hidden = !text;
  }
  let notice = 0;
  function flash(text, kind) {
    banner(text, kind);
    clearTimeout(notice);
    notice = setTimeout(() => banner(''), 6000);
  }
  function setStale(error) {
    $('main').classList.toggle('stale', !!error);
    if (error) {
      clearTimeout(notice);
      banner('连接中断，正在重试：' + error, 'bad');
    } else if ($('banner').classList.contains('bad') && $('banner').textContent.startsWith('连接中断')) {
      banner('');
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
    try {
      const view = VIEWS[current];
      const [o, data] = await Promise.all([api('/api/overview'), view ? api(view[0]) : null]);
      renderOverview(o);
      if (view && current === tab && changed(current, data)) view[1](data);
      setStale(null);
      $('updated').textContent = '更新于 ' + clockFmt.format(new Date());
    } catch (e) {
      if (e instanceof AuthError) {
        busy = false;
        logout('令牌已失效，请重新输入');
        return;
      }
      setStale(e.message);
    }
    busy = false;
    if (again) {
      again = false;
      refresh();
    } else {
      timer = setTimeout(refresh, POLL_MS);
    }
  }
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) refresh();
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
  $('d-reason').addEventListener('change', drawDecisions);
  $('d-history').addEventListener('change', drawDecisions);
  $('s-orders').addEventListener('change', drawSignals);
  $('reasons-toggle').addEventListener('click', () => {
    const table = $('reasons-table').hidden;
    $('reasons-table').hidden = !table;
    $('reasons-chart').hidden = table;
    $('reasons-toggle').textContent = table ? '图表' : '表格';
    $('reasons-toggle').setAttribute('aria-pressed', String(table));
  });

  // ---------- controls ----------
  function confirmed(action) {
    const d = $('confirm');
    $('confirm-title').textContent = action.title;
    $('confirm-text').textContent = action.text;
    const ok = $('confirm-ok');
    ok.textContent = action.ok;
    ok.className = action.danger ? 'danger-confirm' : 'primary';
    d.returnValue = '';
    return new Promise((resolve) => {
      d.addEventListener('close', () => resolve(d.returnValue === 'ok'), { once: true });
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
        text: '恢复模拟开仓。出现链重组或订单状态未知时会被拒绝，冻结的市场不会解锁。',
      },
    };
  }
  async function act(name) {
    const action = actions(live)[name];
    if (!(await confirmed(action))) return;
    try {
      renderOverview(await api('/api/control/' + name, 'POST'));
      flash(action.done, 'ok');
      refresh();
    } catch (e) {
      if (e instanceof AuthError) return logout('令牌已失效，请重新输入');
      flash(e.message, 'bad');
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
    token = null;
    sessionStorage.removeItem(KEY);
    clearTimeout(timer);
    drawn.clear();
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
