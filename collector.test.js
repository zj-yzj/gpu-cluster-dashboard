const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const src = fs.readFileSync('agent.js', 'utf8');
let now = 1000;
const ctx = vm.createContext({
  config: { nodes: [], pollIntervalMs: 2000, sshHardTimeoutMs: 10000 },
  cache: { nodes: {} }, Date: { now: () => now }, DEMO: false, Buffer, collectScript: ''
});
vm.runInContext(src.slice(src.indexOf('const pollMs'), src.indexOf('function onData')), ctx);
const frame = (name, row = '0,0,100,16000,GPU-1,Test') =>
  ctx.parseNodeBlock('@@@NODE ' + name + '\n===GPUS===\n' + row + '\n===END===');
frame('a');
now += 3200;
frame('a');
assert.equal(ctx.snapshot().a.gpus[0].idleSecs, 3);
now += 18000;
frame('b');
assert.equal(ctx.snapshot().a.online, false);
assert.equal(ctx.snapshot().b.online, true);
frame('a');
assert.equal(ctx.snapshot().a.gpus[0].hist.length, 1);
for (const row of ['', '0,0,N/A,16000,GPU-1,Test', 'driver failure']) {
  frame('a', row);
  assert.equal(ctx.snapshot().a.online, false);
}
assert.match(ctx.buildLoopScript(), /timeout 10"/);
