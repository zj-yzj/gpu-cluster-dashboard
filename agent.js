'use strict';
// GPU Cluster Dashboard — zero-dependency Node backend.
//
// Architecture: one *persistent streaming SSH connection* to the jump host. The
// handshake (and any relay hop) is paid exactly once; the jump host then loops
// over the cluster's private network collecting from every node and streams the
// frames back. Reconnects itself, and switches route when the network changes.
//
// Nothing is installed on the cluster nodes: collect.sh is base64'd, piped in
// over stdin and executed with bash on the fly.

const http = require('http');
const fs = require('fs');
const os = require('os');
const net = require('net');
const path = require('path');
const crypto = require('crypto');
const { spawn, exec } = require('child_process');

const ROOT = __dirname;

// ---------------------------------------------------------------- arguments --
// Flags and the optional config filename can appear in any order:
//   node agent.js                       -> config.json
//   node agent.js config.relay.json     -> that file
//   node agent.js --demo                -> fake data, no SSH, no cluster needed
//   node agent.js --no-open             -> do not launch a browser (headless boxes)
//   node agent.js --forward status|on|off
const argv = process.argv.slice(2);
const DEMO = argv.includes('--demo');
const NO_OPEN = argv.includes('--no-open');
const fwdIdx = argv.indexOf('--forward');
const FORWARD_CLI = fwdIdx !== -1 ? (argv[fwdIdx + 1] || 'status') : null;
const configArg = argv.find((a) => !a.startsWith('--') && a !== FORWARD_CLI);

// ------------------------------------------------------------------- config --
function loadConfig() {
  const candidates = configArg ? [configArg] : ['config.json'];
  // A fresh clone has no config.json yet — let `--demo` fall back to the example
  // so the dashboard can be previewed with a single command.
  if (DEMO) candidates.push('config.example.json');

  for (const name of candidates) {
    const full = path.join(ROOT, name);
    if (!fs.existsSync(full)) continue;
    try {
      return { config: JSON.parse(fs.readFileSync(full, 'utf8')), file: name };
    } catch (e) {
      console.error(`\n  [FATAL] ${name} is not valid JSON: ${e.message}\n`);
      process.exit(1);
    }
  }
  console.error(
    `\n  [FATAL] config file not found: ${candidates[0]}\n` +
    `  Copy the example and edit it:\n` +
    `      cp config.example.json config.json      (Windows: copy config.example.json config.json)\n` +
    `  Or preview the dashboard with fake data, no cluster required:\n` +
    `      node agent.js --demo\n`
  );
  process.exit(1);
}
const { config, file: configFile } = loadConfig();

// Demo mode is a local preview: never expose it on all interfaces.
// sshUser doubles as "who am I", so point it at a user that exists in the fake
// data — otherwise the own-jobs highlight has nothing to highlight.
if (DEMO) { config.role = 'client'; config.peerApiBase = ''; config.sshUser = 'alice'; }

const collectScript = DEMO ? '' : fs.readFileSync(path.join(ROOT, 'collect.sh'), 'utf8').replace(/\r\n/g, '\n');

// ------------------------------------------------------- config validation --
// Node addresses and usernames are interpolated into a shell command that runs
// on the jump host. Config is trusted input, but a stray quote or space would
// silently produce a broken (or surprising) command — so reject it up front.
const SAFE_HOST = /^[A-Za-z0-9._:-]+$/;
function validateConfig() {
  const errs = [];
  if (!Array.isArray(config.nodes) || config.nodes.length === 0) errs.push('"nodes" must be a non-empty array');
  for (const n of config.nodes || []) {
    if (!n.name) errs.push('every node needs a "name"');
    if (!n.ip || !SAFE_HOST.test(n.ip)) errs.push(`node "${n.name}": "ip" is missing or contains unsafe characters`);
    const u = n.user || config.sshUser;
    if (u && !SAFE_HOST.test(u)) errs.push(`node "${n.name}": ssh user "${u}" contains unsafe characters`);
  }
  if (!DEMO) {
    for (const key of ['direct', 'relay']) {
      const r = (config.routes || {})[key];
      if (r && r.probeHost && !SAFE_HOST.test(r.probeHost)) errs.push(`routes.${key}.probeHost contains unsafe characters`);
    }
  }
  if (errs.length) {
    console.error('\n  [FATAL] invalid ' + configFile + ':\n' + errs.map((e) => '    - ' + e).join('\n') + '\n');
    process.exit(1);
  }
}
validateConfig();

// The token is the ONLY thing standing between a relay's 0.0.0.0 listener and
// the outside world, so refuse to start a relay with a placeholder token.
// `Bearer ` + '' would otherwise authenticate an empty token.
function validateToken() {
  if (DEMO) return;
  const t = String(config.apiToken || '');
  const placeholder = /^(REPLACE_ME|CHANGE_ME|MUST_BE_IDENTICAL|your[-_])/i.test(t);
  if (t.length >= 16 && !placeholder) return;
  const how = `      node -e "console.log(require('crypto').randomBytes(24).toString('hex'))"`;
  if (config.role === 'relay') {
    console.error(
      `\n  [FATAL] apiToken is empty, too short, or still a placeholder.\n` +
      `  A relay listens on 0.0.0.0, so without a real token anyone who can reach\n` +
      `  port ${config.port} could read your metrics and toggle port forwarding.\n` +
      `  Generate one and put the SAME value in both configs:\n${how}\n`
    );
    process.exit(1);
  }
  if (config.peerApiBase) {
    console.error(`  [WARN] apiToken looks like a placeholder — calls to the peer will fail auth. Generate one:\n${how}`);
  }
}
validateToken();

const PEER_CONFIGURED = !!(config.peerApiBase && config.peerName) || config.role === 'relay';

const cache = {
  nodes: {}, links: { direct: false, relay: false }, route: null,
  updatedAt: null, lastRouteCheck: 0,
};

// ----------------------------------------- read SSH banner (liveness probe) --
// A TCP handshake is not proof of reachability: VPN/TUN clients happily accept
// the connection and only fail later. Requiring the "SSH-2.0-..." banner means
// we only call a route up when a real sshd answered.
function readBanner(host, port, timeoutMs) {
  return new Promise((resolve) => {
    let done = false;
    const sock = net.connect(port, host);
    const finish = (v) => { if (!done) { done = true; try { sock.destroy(); } catch (e) {} resolve(v); } };
    sock.setTimeout(timeoutMs);
    sock.on('data', (buf) => { const s = buf.toString('ascii'); finish(s.startsWith('SSH-') ? s.trim() : null); });
    sock.on('timeout', () => finish(null));
    sock.on('error', () => finish(null));
  });
}

// ------------------------------------- pick a route: direct first, else relay --
async function checkLinks() {
  const d = config.routes.direct, r = config.routes.relay;
  const [db, rb] = await Promise.all([
    d && d.probeHost ? readBanner(d.probeHost, d.probePort, config.bannerTimeoutMs) : Promise.resolve(null),
    r && r.probeHost ? readBanner(r.probeHost, r.probePort, config.bannerTimeoutMs) : Promise.resolve(null),
  ]);
  cache.links = { direct: !!db, relay: !!rb };
  cache.route = db ? { key: 'direct', ...d } : (rb ? { key: 'relay', ...r } : null);
  cache.lastRouteCheck = Date.now();
}

// ------------------- derive a short task label + tell services from compute --
function deriveTask(args) {
  if (!args) return { label: '', kind: 'compute' };
  const isSvc = /vllm|comfyui|api_server|uvicorn|gunicorn|\bflask\b|jupyter|notebook|tensorboard|\bserve\b|triton/i.test(args);
  let label = '';
  if (/vllm/i.test(args)) {
    const m = args.match(/--served-model-name\s+(\S+)/) || args.match(/--model\s+(\S+)/);
    label = 'vLLM' + (m ? ' · ' + m[1].split(/[\\/]/).pop() : '');
  } else if (/comfyui/i.test(args) || /main\.py.*\b8188\b/.test(args)) {
    label = 'ComfyUI';
  } else {
    const mod = args.match(/\s-m\s+(\S+)/);
    if (mod) {
      const segs = mod[1].split('.');
      let last = segs[segs.length - 1];
      if (/^(_+|__main__|main|_submit)$/.test(last) && segs.length > 1) last = segs[0];
      label = last;
    } else {
      const py = args.match(/(\S+\.py)/);
      label = py ? py[1].split(/[\\/]/).pop() : (args.trim().split(/\s+/)[0] || '').split(/[\\/]/).pop();
    }
    const ds = args.match(/--(?:dataset|data_name|task)[=\s]+(\S+)/);
    if (ds && label.length + ds[1].length < 26) label += ' · ' + ds[1];
  }
  return { label: label.slice(0, 42), kind: isSvc ? 'service' : 'compute' };
}

// -------- per-GPU utilisation history: powers the sparkline and "stalled" ----
const pollMs = Math.max(1000, Number(config.pollIntervalMs) || 5000);
const hardMs = Math.max(1000, Number(config.sshHardTimeoutMs) || 60000);
const staleMs = hardMs + pollMs + 5000;

function snapshot(now = Date.now()) {
  return Object.fromEntries(Object.entries(cache.nodes).map(([name, n]) =>
    [name, n.online && !DEMO && now - n.updatedAt > staleMs
      ? { online: false, updatedAt: n.updatedAt, gpuModel: n.gpuModel, reasonCode: 'stale' }
      : n]));
}

const utilHist = {}; // "node:index" -> recent utilisation samples
const HIST_LEN = 36; // sliding window (~3 min at a 5 s poll)
function trackIdle(node, gpus) {
  const now = Date.now();
  for (const g of gpus) {
    const k = node + ':' + g.index;
    const arr = utilHist[k] || (utilHist[k] = []);
    if (!cache.nodes[node]?.online || now - arr.at(-1)?.time > staleMs) arr.length = 0;
    arr.push({ time: now, util: g.util });
    if (arr.length > HIST_LEN) arr.shift();
    let streak = 0;
    for (let i = arr.length - 1; i >= 0; i--) { if (arr[i].util === 0) streak++; else break; }
    g.idleSecs = streak ? Math.floor((now - arr[arr.length - streak].time) / 1000) : 0;
    g.hist = arr.map(sample => sample.util);
    // Holding >2 GB of VRAM at exactly 0% for the whole window: a compute job
    // that is almost certainly hung, not one that is between steps.
    g.stalled = !g.idle && g.memUsed > 2048 && streak >= HIST_LEN && g.top && g.top.kind === 'compute';
  }
}

// ------------------------------- parse the sectioned output of collect.sh ----
function parseCollect(out) {
  const sec = {};
  let cur = null;
  for (const line of out.split('\n')) {
    const m = line.match(/^===(\w+)===\s*$/);
    if (m) { cur = m[1]; sec[cur] = []; continue; }
    if (cur && line.trim() !== '') sec[cur].push(line.replace(/\r$/, ''));
  }
  const gpus = (sec.GPUS || []).map((l) => {
    const p = l.split(',').map((s) => s.trim());
    if (p.length < 6 || p.slice(0, 4).some(v => !/^\d+$/.test(v)) ||
        +p[1] > 100 || !+p[3] || +p[2] > +p[3] || !p[4]) return null;
    return { index: +p[0], util: +p[1], memUsed: +p[2], memTotal: +p[3], uuid: p[4], name: p.slice(5).join(',').trim(), _users: {} };
  });
  if (!gpus.length || gpus.includes(null)) return null;
  const byIndex = {}, uuidToIndex = {};
  for (const g of gpus) { byIndex[g.index] = g; uuidToIndex[g.uuid] = g.index; }
  const pidInfo = {};
  for (const l of sec.PROC || []) {
    const mm = l.match(/^\s*(\d+)\s+(\d+)\s+(\S+)\s+(.*)$/);
    if (mm) { const dt = deriveTask(mm[4]); pidInfo[mm[1]] = { user: mm[3], etimes: +mm[2], task: dt.label, kind: dt.kind, full: mm[4].trim() }; }
  }
  for (const l of sec.APPS || []) {
    const [uuid, pid, mem] = l.split(',').map((s) => s.trim());
    const idx = uuidToIndex[uuid];
    if (idx === undefined || !byIndex[idx]) continue;
    const info = pidInfo[pid] || { user: '(unknown)', etimes: null, task: '', kind: 'compute', full: '' };
    const g = byIndex[idx];
    const memN = +mem || 0;
    g._users[info.user] = (g._users[info.user] || 0) + memN;
    if (!g._top || memN > g._top.mem) g._top = { mem: memN, user: info.user, etimes: info.etimes, task: info.task, kind: info.kind, full: info.full };
  }
  const sys = {};
  for (const l of sec.SYS || []) {
    let m;
    if ((m = l.match(/^host=(.+)/))) sys.host = m[1].trim();
    else if ((m = l.match(/^cores=(\d+)/))) sys.cores = +m[1];
    else if ((m = l.match(/^load=(.+)/))) sys.load = m[1].trim().split(/\s+/).map(Number);
    else if ((m = l.match(/^mem=(\d+)\/(\d+)/))) { sys.memUsedMB = +m[1]; sys.memTotalMB = +m[2]; }
  }
  for (const g of gpus) {
    g.users = Object.entries(g._users).map(([user, mem]) => ({ user, mem })).sort((a, b) => b.mem - a.mem);
    if (g._top) g.top = { user: g._top.user, dur: g._top.etimes, task: g._top.task, kind: g._top.kind, full: g._top.full };
    delete g._users; delete g._top; delete g.uuid;
    g.idle = g.util === 0 && g.memUsed < 1024;
  }
  return { gpus, sys };
}

// ---- build the loop script that runs ON the jump host, inside the cluster ---
function buildLoopScript() {
  const b64 = Buffer.from(collectScript).toString('base64');
  // No ControlMaster: a wedged control socket hangs every later connection.
  // Each node gets its OWN loop so a fast node is never held back by a slow one
  // (nvidia-smi can take tens of seconds on a fully loaded node).
  // flock keeps concurrent node output from interleaving mid-frame.
  const lines = [
    "C='" + b64 + "'",
    'O="-o BatchMode=yes -o StrictHostKeyChecking=no -o ConnectTimeout=8"',
    `T="timeout ${hardMs / 1000}"; command -v timeout >/dev/null 2>&1 || T=""`,
    'LK=/tmp/.gpudash.lock',
  ];
  for (const n of config.nodes) {
    const user = n.user || config.sshUser;
    const port = n.port || config.nodePort || 22;
    const target = (user ? user + '@' : '') + n.ip;
    lines.push(
      '(while true; do',
      '  out=$($T ssh $O -p ' + port + ' ' + target + ' "echo $C | base64 -d | bash" 2>/dev/null)',
      "  { flock 9; printf '@@@NODE " + n.name + "\\n%s\\n@@@ENDNODE\\n' \"$out\"; } 9>$LK",
      `  sleep ${pollMs / 1000}`,
      'done) &',
    );
  }
  lines.push('wait');
  return lines.join('\n') + '\n';
}

// ------------------------------------------- persistent streaming collector --
let collectorProc = null, lastFrameAt = 0, streamBuf = '', lastRouteKey = null, lastSpawnAt = 0;

function parseNodeBlock(block) {
  const m = block.match(/@@@NODE (\S+)\n([\s\S]*)$/);
  if (!m) return;
  const name = m[1], out = m[2];
  const cfg = config.nodes.find((n) => n.name === name) || {};
  if (!out.includes('===END===')) {
    cache.nodes[name] = { online: false, gpuModel: cfg.gpuModel, reasonCode: 'collect_timeout' };
  } else {
    const parsed = parseCollect(out);
    if (parsed) {
      trackIdle(name, parsed.gpus);
      cache.nodes[name] = { online: true, gpuModel: cfg.gpuModel, ...parsed };
    } else {
      cache.nodes[name] = { online: false, gpuModel: cfg.gpuModel, reasonCode: 'invalid_gpu_data' };
    }
  }
  cache.nodes[name].updatedAt = cache.updatedAt = Date.now();
  lastFrameAt = Date.now(); // any node reporting means the pipe is alive
}

function onData(chunk) {
  streamBuf += chunk;
  let idx;
  while ((idx = streamBuf.indexOf('@@@ENDNODE')) !== -1) {
    parseNodeBlock(streamBuf.slice(0, idx));
    streamBuf = streamBuf.slice(idx + 10);
  }
  if (streamBuf.length > 200000) streamBuf = streamBuf.slice(-40000);
}

// Open one collector pipe. Killing the old one first; restarts belong to the
// supervisor and nowhere else.
function startCollector() {
  lastSpawnAt = Date.now();
  if (collectorProc) { try { collectorProc.kill(); } catch (e) {} collectorProc = null; }
  if (!cache.route) {
    for (const n of config.nodes) cache.nodes[n.name] = { online: false, gpuModel: n.gpuModel, reasonCode: 'no_route' };
    cache.updatedAt = Date.now();
    return; // no route: let the supervisor try again next round
  }
  // Until a node's first frame arrives it is absent from the cache, and the UI
  // would report it as offline for an unknown reason. Say what is actually
  // happening instead. Nodes that already have data keep it across a restart.
  for (const n of config.nodes) {
    if (!cache.nodes[n.name]) cache.nodes[n.name] = { online: false, gpuModel: n.gpuModel, reasonCode: 'awaiting' };
  }
  const jump = cache.route.jump; // ssh alias of the jump host, per route
  lastRouteKey = cache.route.key;
  const args = ['-o', 'BatchMode=yes', '-o', `ConnectTimeout=${config.sshConnectTimeout}`,
    '-o', 'ServerAliveInterval=15', '-o', 'ServerAliveCountMax=3', '-o', 'StrictHostKeyChecking=accept-new',
    jump, 'bash -s'];
  const p = spawn('ssh', args, { windowsHide: true });
  collectorProc = p; streamBuf = ''; lastFrameAt = Date.now();
  const clear = () => { if (collectorProc === p) collectorProc = null; }; // drop the ref only; supervisor restarts
  p.stdout.on('data', onData);
  p.stderr.on('data', (d) => { const s = ('' + d).trim(); if (s) console.error('[collector-err]', s.slice(0, 160)); });
  p.on('close', clear);
  p.on('error', clear);
  try { p.stdin.write(buildLoopScript()); } catch (e) {} // keep stdin open so the loop stays resident
  console.log(`[collector] connected to jump host via "${cache.route.key}", streaming`);
}

// The supervisor is the ONLY authority on restarts. It checks unconditionally
// every 15 s and depends on no event callback, so after the laptop sleeps for
// hours or the network drops, one round after waking is enough to recover.
async function supervisor() {
  try { await checkLinks(); } catch (e) {}
  const routeChanged = cache.route && cache.route.key !== lastRouteKey;
  const stale = Date.now() - lastFrameAt > Math.max(40000, staleMs);
  const dead = !collectorProc;
  const cooled = Date.now() - lastSpawnAt > 12000; // give a fresh pipe time to produce a frame
  if ((dead || stale || routeChanged) && cooled) {
    // lastSpawnAt is still 0 on the very first pass, where "dead" is expected
    // and logging it as a restart just looks like an error.
    if (lastSpawnAt) console.error(`[supervisor] restarting collector dead=${dead} stale=${stale} routeChanged=${routeChanged}`);
    startCollector();
  }
}

// ------------------------------------------------------------- demo dataset --
// Fake but plausible data so the dashboard can be previewed (and screenshotted)
// with no cluster at all. Deliberately covers every card state: idle, mid-load,
// saturated, resident service, and a stalled job.
const demoState = {};
function initDemo() {
  const SCENARIOS = {
    0: [ // first node: busy, one stalled job, two free cards
      { base: 92, user: 'alice', task: 'train_gpt · wikitext', kind: 'compute', dur: 7400, mem: 0.78, full: 'python -m src.train --model gpt2-large --dataset wikitext-103 --bs 8' },
      { base: 78, user: 'alice', task: 'train_gpt · wikitext', kind: 'compute', dur: 7400, mem: 0.74, full: 'python -m src.train --model gpt2-large --dataset wikitext-103 --bs 8' },
      // "me" as a small co-tenant behind a much larger allocation: the case a
      // top-user-only occupant row silently hides.
      { base: 55, user: 'bob', task: 'vLLM · Qwen2.5-7B', kind: 'service', dur: 271000, mem: 0.88, co: [{ user: 'alice', mem: 1430 }, { user: 'carol', mem: 880 }], full: 'python -m vllm.entrypoints.openai.api_server --served-model-name Qwen2.5-7B --port 8000' },
      { base: 0, user: 'dave', task: 'finetune_lora', kind: 'compute', dur: 19800, mem: 0.56, full: 'python -m peft.finetune --dataset alpaca --lora_r 16' }, // stalls
      { idle: true },
      { base: 45, user: 'carol', task: 'eval_mmlu', kind: 'compute', dur: 1560, mem: 0.31, full: 'python -m lm_eval --tasks mmlu --model hf --batch_size 4' },
      { idle: true },
      { base: 99, user: 'erin', task: 'diffusion_sweep', kind: 'compute', dur: 3300, mem: 0.92, co: [{ user: 'frank', mem: 2048 }], full: 'python -m sweep.run --config configs/sd_xl.yaml' },
    ],
    1: [ // second node: mostly free
      { idle: true }, { idle: true }, { idle: true },
      { base: 33, user: 'bob', task: 'preprocess_shards', kind: 'compute', dur: 640, mem: 0.18, full: 'python -m data.preprocess --shards 128' },
      { idle: true },
      { base: 21, user: 'carol', task: 'ComfyUI', kind: 'service', dur: 96000, mem: 0.42, full: 'python main.py --listen 0.0.0.0 --port 8188' },
      { idle: true },
      { base: 88, user: 'dave', task: 'rl_ppo · halfcheetah', kind: 'compute', dur: 12200, mem: 0.63, full: 'python -m rl.train --algo ppo --env halfcheetah' },
    ],
    2: [ // third node: fewer, bigger cards — proves per-node GPU counts differ
      { base: 100, user: 'alice', task: 'pretrain_moe', kind: 'compute', dur: 158000, mem: 0.95, full: 'torchrun --nproc_per_node 4 -m src.pretrain --moe --seq 4096' },
      { base: 97, user: 'alice', task: 'pretrain_moe', kind: 'compute', dur: 158000, mem: 0.95, full: 'torchrun --nproc_per_node 4 -m src.pretrain --moe --seq 4096' },
      { base: 71, user: 'erin', task: 'vLLM · Llama-3-70B', kind: 'service', dur: 43000, mem: 0.86, full: 'python -m vllm.entrypoints.openai.api_server --served-model-name Llama-3-70B --tp 2' },
      { idle: true },
    ],
  };
  config.nodes.forEach((n, ni) => {
    const memTotal = (() => {
      const m = /(\d+)\s*GB/i.exec(n.gpuModel || '');
      return m ? +m[1] * 1024 : 24576;
    })();
    const plan = SCENARIOS[ni % 3];
    const count = n.gpuCount || plan.length;
    for (let i = 0; i < count; i++) {
      const s = plan[i % plan.length];
      const st = { ...s, memTotal, hist: [] };
      // Seed a full window so the sparkline is meaningful on the very first frame.
      for (let k = 0; k < HIST_LEN; k++) st.hist.push(s.idle || s.base === 0 ? 0 : jitter(s.base, k));
      demoState[n.name + ':' + i] = st;
    }
  });
}
// Deterministic wobble — no randomness, so screenshots are reproducible.
function jitter(base, k) {
  const w = Math.sin(k * 0.7) * 6 + Math.sin(k * 0.23) * 4;
  return Math.max(0, Math.min(100, Math.round(base + w)));
}
let demoFrame = 0;
function demoTick() {
  demoFrame++;
  config.nodes.forEach((n, ni) => {
    const gpus = [];
    let i = 0;
    while (demoState[n.name + ':' + i]) {
      const st = demoState[n.name + ':' + i];
      // base 0 means "stalled": pinned at exactly 0%, which is what makes the
      // real detector fire. Anything else would contradict the badge.
      const util = st.idle || st.base === 0 ? 0 : jitter(st.base, demoFrame + i * 3);
      st.hist.push(util);
      if (st.hist.length > HIST_LEN) st.hist.shift();
      const g = {
        index: i,
        util,
        memUsed: st.idle ? 4 : Math.round(st.memTotal * st.mem),
        memTotal: st.memTotal,
        name: n.gpuModel || 'NVIDIA GPU',
        idle: !!st.idle,
        hist: st.hist.slice(),
        idleSecs: st.idle || st.base === 0 ? st.hist.length * 5 : 0,
        users: st.idle ? [] : [{ user: st.user, mem: Math.round(st.memTotal * st.mem) }],
        stalled: !st.idle && st.base === 0,
      };
      // co-tenants, then order by VRAM exactly like the real parser does
      if (!st.idle && st.co) for (const cu of st.co) g.users.push({ user: cu.user, mem: cu.mem });
      if (g.users.length > 1) g.users.sort((a, b) => b.mem - a.mem);
      if (!st.idle) g.top = { user: st.user, dur: st.dur + demoFrame * 5, task: st.task, kind: st.kind, full: st.full };
      gpus.push(g);
      i++;
    }
    const busy = gpus.filter((g) => !g.idle).length;
    const cores = [64, 96, 128][ni % 3];
    const memTotalMB = [515000, 772000, 1030000][ni % 3];
    cache.nodes[n.name] = {
      online: true,
      gpuModel: n.gpuModel,
      gpus,
      sys: {
        host: n.name + '.demo',
        cores,
        load: [busy * 7.5 + 2, busy * 7.1 + 2, busy * 6.8 + 2],
        memUsedMB: Math.round(memTotalMB * (0.18 + busy * 0.06)),
        memTotalMB,
      },
    };
  });
  cache.links = { direct: true, relay: false };
  cache.route = { key: 'direct', label: null };
  cache.updatedAt = Date.now();
}

// ------------------------------------------------- local CPU / memory stats --
let prevCpu = os.cpus().map((c) => c.times);
function localMetrics() {
  const cpus = os.cpus();
  let idle = 0, total = 0;
  cpus.forEach((c, i) => {
    const t = c.times, pr = prevCpu[i] || t;
    idle += t.idle - pr.idle;
    total += (t.user + t.nice + t.sys + t.idle + t.irq) - (pr.user + pr.nice + pr.sys + pr.idle + pr.irq);
  });
  prevCpu = cpus.map((c) => c.times);
  const memTotal = os.totalmem(), memFree = os.freemem();
  return {
    host: os.hostname(), cores: cpus.length,
    cpuPct: total > 0 ? Math.round(100 * (1 - idle / total)) : 0,
    memUsedMB: Math.round((memTotal - memFree) / 1048576),
    memTotalMB: Math.round(memTotal / 1048576),
    platform: process.platform,
  };
}

// --------------------------------- port forwarding + peer link (2-machine) --
let myMetrics = null;   // own metrics, refreshed on a timer so the CPU delta is not skewed by HTTP traffic
let peerPushed = null;  // relay side: the last metrics the client pushed
let demoForwardOn = false;

function execP(cmd, timeoutMs = 15000) {
  return new Promise((resolve) => exec(cmd, { timeout: timeoutMs, windowsHide: true }, (err, stdout, stderr) => resolve({ err, stdout: '' + stdout, stderr: '' + stderr })));
}
// Only a relay actually runs netsh (needs Administrator).
async function forwardStatusLocal() {
  if (DEMO) return { on: demoForwardOn };
  const { stdout } = await execP('netsh interface portproxy show v4tov4');
  const lp = String(config.forward.listenPort), tgt = config.forward.target;
  return { on: stdout.split('\n').some((l) => l.includes(lp) && l.includes(tgt)) };
}
async function forwardSetLocal(action) {
  if (DEMO) { demoForwardOn = action === 'start'; return { ok: true, state: demoForwardOn ? 'on' : 'off', error: null }; }
  const f = config.forward;
  const cmd = action === 'start'
    ? `netsh interface portproxy add v4tov4 listenport=${f.listenPort} listenaddress=0.0.0.0 connectport=${f.targetPort} connectaddress=${f.target}`
    : `netsh interface portproxy delete v4tov4 listenport=${f.listenPort} listenaddress=0.0.0.0`;
  const { err, stderr } = await execP(cmd);
  const st = await forwardStatusLocal();
  return { ok: !err, state: st.on ? 'on' : 'off', error: err ? (stderr.trim() || err.message) : null };
}
// The client reaches the relay's inbound API through this (outbound only).
async function peerFetch(pathname, method = 'GET', body = null) {
  if (!config.peerApiBase) throw new Error('no peer configured');
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 6000);
  try {
    const res = await fetch(config.peerApiBase + pathname, {
      method,
      headers: Object.assign({ Authorization: 'Bearer ' + config.apiToken }, body ? { 'Content-Type': 'application/json' } : {}),
      body: body ? JSON.stringify(body) : undefined,
      signal: ctrl.signal,
    });
    if (!res.ok) throw new Error('peer HTTP ' + res.status);
    return await res.json();
  } finally { clearTimeout(timer); }
}
async function pushLocalToPeer() {
  try { await peerFetch('/api/peer-push', 'POST', { metrics: myMetrics, name: os.hostname() }); } catch (e) {}
}
function readBody(req) {
  return new Promise((resolve) => {
    let d = '';
    req.on('data', (c) => { d += c; if (d.length > 1e6) req.destroy(); });
    req.on('end', () => { try { resolve(JSON.parse(d || '{}')); } catch (e) { resolve({}); } });
  });
}

// -------------------------------------------------------------------- HTTP --
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.svg': 'image/svg+xml', '.ico': 'image/x-icon' };
function json(res, obj) { res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(Buffer.from(JSON.stringify(obj))); }

function isLocalReq(req) {
  const a = req.socket.remoteAddress || '';
  return a === '127.0.0.1' || a === '::1' || a === '::ffff:127.0.0.1';
}
// Constant-time compare so the token cannot be recovered byte-by-byte.
function authed(req) {
  const got = Buffer.from(String(req.headers['authorization'] || ''));
  const want = Buffer.from('Bearer ' + config.apiToken);
  return got.length === want.length && crypto.timingSafeEqual(got, want) && String(config.apiToken).length > 0;
}

// The loopback exemption below (browser on this machine needs no token) is what
// makes the two checks that follow necessary.
const LOOPBACK_NAMES = new Set(['localhost', '127.0.0.1', '::1', '[::1]']);

// Anti DNS-rebinding: an attacker page on evil.com whose DNS points at
// 127.0.0.1 arrives from a loopback socket and would otherwise be trusted, but
// its Host header still says evil.com.
function hostOk(req) {
  const h = String(req.headers.host || '').toLowerCase();
  return LOOPBACK_NAMES.has(h.replace(/:\d+$/, ''));
}
// Anti-CSRF: a cross-site form POST is a "simple request", so it never triggers
// a CORS preflight and would otherwise reach /api/forward/start unchallenged.
function originOk(req) {
  const sfs = req.headers['sec-fetch-site'];
  if (sfs && sfs !== 'same-origin' && sfs !== 'none') return false;
  const o = req.headers.origin;
  if (!o) return true; // same-origin GETs and non-browser clients omit Origin
  try {
    const u = new URL(o);
    return LOOPBACK_NAMES.has(u.hostname.toLowerCase()) && u.port === String(config.port);
  } catch (e) { return false; }
}

const server = http.createServer(async (req, res) => {
  const p = new URL(req.url, 'http://localhost').pathname;
  if (!authed(req)) {
    // Anything not carrying the token must be the browser on this very machine.
    if (!isLocalReq(req)) { res.writeHead(401); res.end('unauthorized'); return; }
    if (!hostOk(req)) { res.writeHead(403); res.end('forbidden: unexpected Host header (DNS-rebinding protection)'); return; }
    if (!originOk(req)) { res.writeHead(403); res.end('forbidden: cross-site request blocked (CSRF protection)'); return; }
  }
  try {
    if (p === '/api/cluster') return json(res, {
      role: config.role,
      demo: DEMO,
      // Who "I" am on the cluster, so the UI can pin and highlight my own jobs.
      // On a shared cluster the first question is "which cards am I on?", and
      // sorting occupants purely by VRAM buries a small job behind a big one.
      me: config.sshUser || '',
      // A card that is occupied but has plenty of VRAM free and little compute
      // running is genuinely usable. Binary idle/busy hides that entirely.
      thresholds: {
        shareableFreeMB: config.shareableFreeMB != null ? config.shareableFreeMB : 8192,
        shareableMaxUtil: config.shareableMaxUtil != null ? config.shareableMaxUtil : 40,
      },
      nodeList: config.nodes.map((n) => ({ name: n.name, gpuModel: n.gpuModel || '', gpuCount: n.gpuCount || 0 })),
      route: cache.route ? { key: cache.route.key, label: cache.route.label || null } : null,
      links: cache.links,
      nodes: snapshot(),
      updatedAt: cache.updatedAt,
    });
    if (p === '/api/local') return json(res, Object.assign({ role: config.role, peerName: config.peerName || '', peerConfigured: PEER_CONFIGURED, demo: DEMO }, myMetrics || {}));
    if (p === '/api/peer') {
      if (!PEER_CONFIGURED) return json(res, { unavailable: true, unconfigured: true });
      if (config.role === 'relay') return json(res, peerPushed || { unavailable: true, reasonCode: 'peer_not_pushing' });
      try { return json(res, await peerFetch('/api/local')); } catch (e) { return json(res, { unavailable: true, reasonCode: 'peer_offline' }); }
    }
    if (p === '/api/peer-push' && req.method === 'POST') {
      const body = await readBody(req);
      peerPushed = Object.assign({ name: body.name, at: Date.now() }, body.metrics || {});
      return json(res, { ok: true });
    }
    if (p === '/api/forward') {
      if (DEMO) return json(res, { state: demoForwardOn ? 'on' : 'off', controllable: true });
      if (config.role === 'relay') { const s = await forwardStatusLocal(); return json(res, { state: s.on ? 'on' : 'off', controllable: true }); }
      if (!PEER_CONFIGURED) return json(res, { state: 'unknown', controllable: false, unconfigured: true });
      try { const s = await peerFetch('/api/forward'); return json(res, Object.assign({ controllable: true }, s)); }
      catch (e) { return json(res, { state: 'unknown', controllable: false, reasonCode: 'peer_offline' }); }
    }
    if ((p === '/api/forward/start' || p === '/api/forward/stop') && req.method === 'POST') {
      const action = p.endsWith('start') ? 'start' : 'stop';
      if (DEMO || config.role === 'relay') return json(res, await forwardSetLocal(action));
      if (!PEER_CONFIGURED) return json(res, { ok: false, reasonCode: 'peer_unconfigured' });
      try { return json(res, await peerFetch(p, 'POST', {})); }
      catch (e) { return json(res, { ok: false, reasonCode: 'peer_offline' }); }
    }
  } catch (e) { res.writeHead(500); res.end('err: ' + e.message); return; }
  // static files
  let rel = p === '/' ? 'index.html' : p.replace(/^\/+/, '');
  const fp = path.join(ROOT, 'public', path.normalize(rel).replace(/^(\.\.[\\/])+/, ''));
  fs.readFile(fp, (e, data) => {
    if (e) { res.writeHead(404); res.end('not found'); return; }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(fp)] || 'application/octet-stream' });
    res.end(data);
  });
});

process.on('uncaughtException', (e) => console.error('[uncaught]', e.message));

function openBrowser(url) {
  try {
    if (process.platform === 'win32') spawn('cmd', ['/c', 'start', '', url], { detached: true, stdio: 'ignore', windowsHide: true }).unref();
    else if (process.platform === 'darwin') spawn('open', [url], { detached: true, stdio: 'ignore' }).unref();
    else spawn('xdg-open', [url], { detached: true, stdio: 'ignore' }).unref();
  } catch (e) { /* headless box: just print the URL */ }
}

// ------------------------------------------ `--forward on|off|status` (CLI) --
// netsh portproxy is a persistent OS setting, not owned by this process: it
// survives closing the dashboard. Without this, the only switch lives in a UI
// that is unreachable once the dashboard is closed.
async function forwardCli() {
  if (config.role !== 'relay') {
    console.error('  --forward only works on the relay machine (role="relay"), where the port proxy lives.');
    process.exit(1);
  }
  const want = String(FORWARD_CLI).toLowerCase();
  if (want === 'status') {
    const s = await forwardStatusLocal();
    console.log(`  port forwarding ${config.forward.listenPort} -> ${config.forward.target}:${config.forward.targetPort} is ${s.on ? 'ON' : 'OFF'}`);
    process.exit(0);
  }
  if (want !== 'on' && want !== 'off') { console.error('  usage: node agent.js --forward on|off|status'); process.exit(1); }
  const r = await forwardSetLocal(want === 'on' ? 'start' : 'stop');
  console.log(`  port forwarding is now ${r.state.toUpperCase()}${r.error ? ' (error: ' + r.error + ')' : ''}`);
  console.log(r.ok ? '' : '  hint: this needs an Administrator shell.');
  process.exit(r.ok ? 0 : 1);
}

if (FORWARD_CLI) {
  forwardCli();
} else {
  const bindAddr = config.role === 'relay' ? '0.0.0.0' : '127.0.0.1'; // a relay must be reachable by its peer
  server.listen(config.port, bindAddr, () => {
    const url = `http://localhost:${config.port}`;
    // ASCII only: the Windows console mangles non-ASCII under most code pages.
    console.log(`\n  GPU Cluster Dashboard - role=${config.role}${DEMO ? ' [DEMO DATA]' : ''}, config=${configFile}`);
    console.log(`  ${url}    (Ctrl+C to stop)\n`);
    myMetrics = localMetrics();
    setInterval(() => { myMetrics = localMetrics(); }, 5000);
    if (DEMO) {
      initDemo();
      demoTick();
      setInterval(demoTick, Math.max(1000, config.pollIntervalMs || 5000));
    } else {
      supervisor();                   // probe the route and start collecting immediately
      setInterval(supervisor, 15000); // the single self-healing loop
      if (config.role === 'client' && config.peerApiBase) setInterval(pushLocalToPeer, 10000);
    }
    if (config.openBrowser !== false && !NO_OPEN) openBrowser(url);
  });
}
