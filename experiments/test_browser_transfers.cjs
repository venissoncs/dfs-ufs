// Executa o mesmo JavaScript do painel com WebCrypto e fetch reais, sem dependências.
// O DOM mínimo abaixo verifica o protocolo; não substitui uma inspeção visual do painel.
const fs = require("node:fs");
const vm = require("node:vm");
const assert = require("node:assert/strict");
const { webcrypto } = require("node:crypto");

const base = process.argv[2] || "http://127.0.0.1:18000";
const originalFetch = global.fetch;
global.crypto = webcrypto;
global.fetch = (url, options) => originalFetch(new URL(url, base), options);
global.prompt = () => "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
global.currentDir = "/browser";
const bytes = Uint8Array.from({length: 8192}, (_, i) => i % 256);
const controls = {
  "upload-input": {files: [{name: "direct.bin", arrayBuffer: async () => bytes.buffer}], value: ""},
  "upload-btn": {}, "upload-n": {value: "3"}
};
let downloadedBlob, lastToast;
global.document = {
  getElementById: id => controls[id],
  createElement: () => ({click() {}})
};
URL.createObjectURL = blob => { downloadedBlob = blob; return "blob:test"; };
URL.revokeObjectURL = () => {};
// Evita manter o processo aberto só pelo prazo de revogação de URLs do navegador.
const nativeSetTimeout = global.setTimeout;
global.setTimeout = (fn, delay, ...args) => {
  const timer = nativeSetTimeout(fn, delay, ...args);
  if (delay === 60000) timer.unref();
  return timer;
};
global.showToast = text => { lastToast = text; };
global.loadDirectory = global.inspectFile = global.fetchLogs = async () => {};
vm.runInThisContext(fs.readFileSync(require("node:path").join(__dirname, "../controller/static/transfers.js"), "utf8"));

(async () => {
  const mkdir = await fetch("/dirs", {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify({path: "/browser"})});
  assert(mkdir.ok);
  await uploadFile({preventDefault() {}});
  assert(!lastToast.startsWith("Erro:"), lastToast);
  await downloadFile("/browser/direct.bin");
  assert(!lastToast.startsWith("Erro:"), lastToast);
  assert(downloadedBlob);
  assert.deepEqual(new Uint8Array(await downloadedBlob.arrayBuffer()), bytes);
  // Arquivo cifrado pela CLI: WebCrypto deve decifrar o formato nonce+ciphertext+tag.
  downloadedBlob = null;
  await downloadFile("/equipe4/testes/dados.bin");
  assert(!lastToast.startsWith("Erro:"), lastToast);
  assert(downloadedBlob);
  // Preflight real: o navegador precisa de permissão para falar com o storage node.
  const meta = await (await fetch("/files/metadata?path=/browser/direct.bin")).json();
  const target = meta.chunks[0].replicas[0].url;
  const cors = await originalFetch(`${target}/chunks/preflight`, {method: "OPTIONS", headers: {
    Origin: "http://localhost:8000", "Access-Control-Request-Method": "PUT",
    "Access-Control-Request-Headers": "x-disk-id,x-expected-hash"
  }});
  assert.equal(cors.headers.get("access-control-allow-origin"), "http://localhost:8000");
  console.log("[OK] Transferência direta, WebCrypto, compatibilidade AES com a CLI e CORS.");
})().catch(err => { console.error(err); process.exitCode = 1; });
