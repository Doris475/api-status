// 模型状态 · GitHub Actions 巡检脚本
// 由 .github/workflows/status.yml 调用，无需手动运行。
// 环境变量：
//   SITES       必填，站点 JSON 数组（网页「模型状态 → 站点设置 → 生成 SITES 配置」可直接复制）
//   FILTER      可选，模型筛选正则，默认 claude|gemini；想全测就填 .
//   GITHUB_TOKEN 由 Actions 自动注入，用来读上一轮的数据

import fs from 'node:fs';

const SITES = JSON.parse(process.env.SITES || '[]');
const FILTER = new RegExp(process.env.FILTER || 'claude|gemini', 'i');
const TOKEN = process.env.GITHUB_TOKEN || '';
const REPO = process.env.GITHUB_REPOSITORY || '';
const KEEP = 24 * 3600 * 1000;
const CONCURRENCY = 12;
const TIMEOUT = 30000;
const OUT = 'status.json';

function basesOf(base) {
  const b = String(base || '').trim().replace(/\/+$/, '');
  if (!b) return [];
  return /\/v1$/i.test(b) ? [b] : [b + '/v1', b];
}

async function loadPrev() {
  if (!REPO || !TOKEN) return [];
  try {
    const r = await fetch('https://api.github.com/repos/' + REPO + '/contents/' + OUT + '?ref=data', {
      headers: { Authorization: 'Bearer ' + TOKEN, Accept: 'application/vnd.github+json' }
    });
    if (!r.ok) return [];
    const j = await r.json();
    const txt = Buffer.from(j.content || '', 'base64').toString('utf8');
    return (JSON.parse(txt).probes || []);
  } catch (e) {
    return [];
  }
}

async function readModels(site) {
  for (const b of basesOf(site.base)) {
    try {
      const r = await fetch(b + '/models', {
        headers: site.key ? { Authorization: 'Bearer ' + site.key } : {},
        signal: AbortSignal.timeout(15000)
      });
      if (!r.ok) continue;
      const j = await r.json();
      const arr = (j && (j.data || j.models)) || [];
      const models = arr.map((x) => (typeof x === 'string' ? x : (x && (x.id || x.name)))).filter(Boolean);
      return { base: b, models };
    } catch (e) { /* 试下一个候选 */ }
  }
  return { base: '', models: [] };
}

async function probe(site, base, model) {
  const t0 = Date.now();
  try {
    const r = await fetch(base + '/chat/completions', {
      method: 'POST',
      headers: Object.assign({ 'Content-Type': 'application/json' }, site.key ? { Authorization: 'Bearer ' + site.key } : {}),
      body: JSON.stringify({ model: model, messages: [{ role: 'user', content: 'hi' }], max_tokens: 1, stream: true }),
      signal: AbortSignal.timeout(TIMEOUT)
    });
    if (!r.ok) return { ok: 0, ms: Date.now() - t0, ttfb: 0 };
    if (r.body) {
      const rd = r.body.getReader();
      let got = false, ttfb = 0;
      while (true) {
        const c = await rd.read();
        if (c.done) break;
        if (c.value && c.value.length) { got = true; ttfb = Date.now() - t0; break; }
      }
      try { rd.cancel(); } catch (e) { /* ignore */ }
      return { ok: got ? 1 : 0, ms: Date.now() - t0, ttfb: ttfb };
    }
    const txt = await r.text();
    const ms = Date.now() - t0;
    return { ok: txt ? 1 : 0, ms: ms, ttfb: ms };
  } catch (e) {
    return { ok: 0, ms: Date.now() - t0, ttfb: 0 };
  }
}

async function pool(items, limit, fn) {
  let i = 0;
  const workers = Array.from({ length: Math.min(limit, items.length || 1) }, async () => {
    while (i < items.length) {
      const k = i;
      i += 1;
      await fn(items[k], k);
    }
  });
  await Promise.all(workers);
}

async function main() {
  if (!Array.isArray(SITES) || !SITES.length) {
    console.error('SITES 没配置，去 Settings → Secrets and variables → Actions 加一个 SITES');
    process.exit(1);
  }
  const now = Date.now();
  const prev = await loadPrev();
  const probes = prev.filter((p) => p && now - p.t < KEEP);

  // 1) 先把所有站的模型清单拉出来
  const jobs = [];
  const broken = [];
  for (const s of SITES) {
    const got = await readModels(s);
    if (!got.base) { broken.push(s.name || s.base); continue; }
    const hits = got.models.filter((m) => FILTER.test(m));
    console.log('[清单] ' + (s.name || s.base) + '：' + got.models.length + ' 个模型，命中 ' + hits.length);
    hits.forEach((m) => jobs.push({ s: s, base: got.base, m: m }));
  }
  if (broken.length) console.log('[清单] 读不到模型的站：' + broken.join('、'));

  // 2) 全部并发测一遍
  let done = 0, fail = 0;
  const t0 = Date.now();
  await pool(jobs, CONCURRENCY, async (j) => {
    const r = await probe(j.s, j.base, j.m);
    probes.push({ t: Date.now(), m: j.m, ok: r.ok ? 1 : 0, ms: r.ms, ttfb: r.ttfb || 0 });
    done += 1;
    if (!r.ok) fail += 1;
    if (done % 20 === 0) console.log('  已测 ' + done + '/' + jobs.length);
  });
  console.log('本轮：' + done + ' 个模型，失败 ' + fail + '，用时 ' + ((Date.now() - t0) / 1000).toFixed(1) + 's');

  // 3) 去重（按模型 + 时间），裁到 24 小时，写文件
  const seen = new Set();
  const merged = [];
  probes.sort((a, b) => a.t - b.t).forEach((p) => {
    const k = p.m + '|' + p.t;
    if (seen.has(k)) return;
    seen.add(k);
    merged.push(p);
  });
  const keep = merged.filter((p) => Date.now() - p.t < KEEP);
  fs.writeFileSync(OUT, JSON.stringify({ v: 2, at: Date.now(), probes: keep }));
  console.log('共 ' + keep.length + ' 条记录，写到 ' + OUT);
}

main().catch((e) => { console.error(e); process.exit(1); });
