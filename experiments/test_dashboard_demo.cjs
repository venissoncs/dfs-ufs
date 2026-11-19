// Ensaio real e exclusivo: requer o Compose de demonstração em execução.
// node experiments/test_dashboard_demo.cjs [http://localhost:8000]
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {webcrypto} = require('node:crypto');
const {execFileSync} = require('node:child_process');
const base = process.argv[2] || 'http://localhost:8000';
const nativeFetch = global.fetch;
global.crypto = webcrypto;
global.File = require('node:buffer').File;
global.fetch = (url, options) => nativeFetch(new URL(url, base), {
  ...options, headers: {'X-DFS-Demo': '1', ...options?.headers}});
global.currentDir = '/';
global.prompt = () => '0123456789abcdef'.repeat(4);
const controls = {'upload-input': {files: [], value: ''}, 'upload-btn': {},
  'upload-n': {value: '3'}, 'demo-create-btn': {}, 'integrity-result': {}};
let blob, toast;
global.document = {getElementById: id => controls[id], createElement: () => ({click() {}})};
URL.createObjectURL = value => {blob = value; return 'blob:test';};
URL.revokeObjectURL = () => {};
const nativeTimeout = global.setTimeout;
global.setTimeout = (fn, delay, ...args) => {
  const timer = nativeTimeout(fn, delay, ...args);
  if (delay === 60000) timer.unref();
  return timer;
};
global.showToast = value => {toast = value;};
global.loadDirectory = global.inspectFile = global.fetchLogs = async () => {};
require('node:vm').runInThisContext(fs.readFileSync(path.join(__dirname, '../controller/static/transfers.js'), 'utf8'));
const sleep = ms => new Promise(resolve => nativeTimeout(resolve, ms));
async function api(route, options) {
  let res;
  for (let attempt = 0; attempt < 3; attempt++) {
    try {res = await fetch(route, options); break;}
    catch (err) {if (attempt === 2) throw err; await sleep(300);}
  }
  const data = await res.json();
  assert(res.ok, JSON.stringify(data));
  return data;
}
async function wait(check) {
  const end = Date.now() + 90000;
  while (Date.now() < end) {if (await check()) return; await sleep(500);}
  throw Error('Tempo esgotado para recuperação.');
}
let remote, stopped;
(async () => {
  await wait(async () => {try {return (await fetch('/cluster/status')).ok;} catch (_) {return false;}});
  const settings = await api('/dashboard/settings');
  assert(settings.docker_demo_enabled, 'Inicie com docker-compose.demo.yml');
  // A validação usa WebCrypto e o código efetivo do navegador.
  await createDemoFile();
  assert(!toast?.startsWith('Erro:'), toast);
  remote = currentDir + '/demonstracao.bin';
  const metadata = () => api('/files/metadata?path=' + encodeURIComponent(remote));
  const healthy = async () => {
    const m = await metadata();
    return m.state === 'INTEGRO' && m.chunks.length === 2 && m.chunks.every(c =>
      c.live_replicas_count === 3 && new Set(c.replicas.map(r => r.host_id)).size === 3 &&
      (!stopped || c.replicas.every(r => r.node_id !== stopped)));
  };
  await wait(healthy);
  async function download() {
    blob = null;
    await downloadFile(remote);
    assert(!toast.startsWith('Erro:'), toast);
    assert(blob);
    const bytes = new Uint8Array(await blob.arrayBuffer());
    assert.equal(bytes.length, 5 * 1024 * 1024);
    for (let i = 0; i < bytes.length; i++) assert.equal(bytes[i], i % 251);
    assert.match(controls['integrity-result'].textContent, /Original e download: IGUAIS/);
  }
  await download();
  console.log('[OK] Arquivo gerado no navegador, dois blocos, N=3 e hash do original.');
  stopped = (await metadata()).chunks[0].replicas[0].node_id;
  await api(`/dashboard/demo/nodes/${stopped}/stop`, {method: 'POST'});
  assert.equal(execFileSync('docker', ['inspect', '--format', '{{.State.Running}}', 'dfs-' + stopped], {encoding: 'utf8'}).trim(), 'false');
  await wait(healthy);
  await download();
  console.log('[OK] Contêiner realmente parado, detecção por heartbeat, N=3 restaurado e leitura correta.');
  await api(`/dashboard/demo/nodes/${stopped}/start`, {method: 'POST'});
  const returned = stopped;
  stopped = null;
  await wait(async () => (await api('/cluster/status')).nodes.some(n => n.node_id === returned && n.state === 'VIVO'));
  const chunk = (await metadata()).chunks[0], rep = chunk.replicas[0];
  await api(`/dashboard/simulate-corruption?chunk_id=${chunk.chunk_id}&node_id=${rep.node_id}&disk_id=${rep.disk_id}`, {method: 'POST'});
  await api('/dashboard/scrub-now', {method: 'POST'});
  await wait(healthy);
  await download();
  const events = (await api('/dashboard/logs?limit=200')).events;
  assert(events.some(e => e.event === 'DEMO_CORRUPTION_INJECTED' && e.target_id === chunk.chunk_id));
  assert(events.some(e => /CORRUPTION_DETECTED/.test(e.event) && e.target_id === chunk.chunk_id));
  console.log('[OK] Corrupção no volume Docker, detecção nos logs do painel e hash preservado após reparo.');
  assert.equal((await fetch('/dashboard/demo/nodes/controller/stop', {method: 'POST'})).status, 400);
  assert.equal((await fetch('/dashboard/demo/nodes/node1/remove', {method: 'POST'})).status, 400);
  assert.equal((await nativeFetch(base + '/dashboard/demo/nodes/node1/stop', {method: 'POST'})).status, 403);
  assert.equal((await fetch('/dashboard/simulate-corruption?chunk_id=..&node_id=node1&disk_id=disk1', {method: 'POST'})).status, 404);
  console.log('[OK] Ações limitadas aos nós de armazenamento e réplicas cadastradas.');
})().catch(err => {console.error(err); process.exitCode = 1;}).finally(async () => {
  if (stopped) await api(`/dashboard/demo/nodes/${stopped}/start`, {method: 'POST'});
  if (remote) {
    await api('/files?path=' + encodeURIComponent(remote), {method: 'DELETE'});
    await api('/dirs?path=' + encodeURIComponent(currentDir), {method: 'DELETE'});
  }
});
