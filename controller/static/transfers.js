// Os bytes trafegam entre o navegador e os nós, sem passar pelo controlador.
async function checkedFetch(url, options) {
  const res = await fetch(url, options);
  if (!res.ok) {
    let detail = `HTTP ${res.status}`;
    try { detail = (await res.json()).detail || detail; } catch (_) {}
    throw new Error(detail);
  }
  return res;
}

async function sha256(data) {
  const hash = await crypto.subtle.digest("SHA-256", data);
  return Array.from(new Uint8Array(hash), b => b.toString(16).padStart(2, "0")).join("");
}

async function browserKey() {
  if (!globalThis.crypto?.subtle) throw new Error("Use localhost ou HTTPS para criptografia no navegador.");
  const field = document.getElementById("client-key");
  const hex = field ? field.value.trim() : prompt("Informe a chave AES-256 do cliente (64 caracteres hexadecimais):");
  if (!hex || !/^[0-9a-fA-F]{64}$/.test(hex)) throw new Error("Preencha a chave AES do cliente com 64 caracteres hexadecimais (encryption.key_hex no config.yaml).");
  return crypto.subtle.importKey("raw", Uint8Array.from(hex.match(/../g), b => parseInt(b, 16)),
    "AES-GCM", false, ["encrypt", "decrypt"]);
}

const originalHashes = new Map();

function showIntegrity(path, expected, actual, original) {
  const box = document.getElementById("integrity-result");
  if (box) box.textContent = `Arquivo: ${path}\nSHA-256 dos metadados: ${expected}\nSHA-256 do download: ${actual}\n` +
    (original ? `SHA-256 do original: ${original}\nOriginal e download: ${original === actual ? "IGUAIS" : "DIFERENTES"}` :
      "Original não registrado nesta aba. Download confere com os metadados.");
}

async function createDemoFile() {
  const btn = document.getElementById("demo-create-btn");
  btn.disabled = true;
  try {
    currentDir = `/demonstracao-painel/${crypto.randomUUID()}`;
    await checkedFetch("/dirs", {method: "POST", headers: {"Content-Type": "application/json"},
      body: JSON.stringify({path: currentDir})});
    document.getElementById("upload-n").value = "3";
    const raw = new Uint8Array(5 * 1024 * 1024);
    for (let i = 0; i < raw.length; i++) raw[i] = i % 251;
    await uploadFile({preventDefault() {}}, new File([raw], "demonstracao.bin"));
  } catch (err) { showToast(`Erro: ${err.message}`); }
  finally { btn.disabled = false; }
}

async function uploadFile(ev, providedFile) {
  ev.preventDefault();
  const input = document.getElementById("upload-input"), btn = document.getElementById("upload-btn");
  if (!providedFile && !input.files.length) return;
  const file = providedFile || input.files[0];
  let fileId = null;
  btn.disabled = true;
  btn.textContent = "Salvando...";
  try {
    const cfg = await (await checkedFetch("/dashboard/settings")).json();
    const key = cfg.encryption_enabled ? await browserKey() : null;
    const raw = new Uint8Array(await file.arrayBuffer()), parts = [], chunks = [];
    for (let offset = 0, index = 0; offset < Math.max(1, raw.length); offset += cfg.chunk_size_bytes, index++) {
      let data = raw.slice(offset, offset + cfg.chunk_size_bytes);
      if (key) {
        const iv = crypto.getRandomValues(new Uint8Array(12));
        const encrypted = new Uint8Array(await crypto.subtle.encrypt({name: "AES-GCM", iv}, key, data));
        data = new Uint8Array(iv.length + encrypted.length);
        data.set(iv); data.set(encrypted, iv.length);
      }
      chunks.push({index, chunk_id: crypto.randomUUID(), size: data.length, hash: await sha256(data)});
      parts.push(data);
    }
    const path = `${currentDir === "/" ? "" : currentDir}/${file.name}`;
    const alloc = await (await checkedFetch("/files/allocate", {
      method: "POST", headers: {"Content-Type": "application/json"},
      body: JSON.stringify({path, size: raw.length, file_hash: await sha256(raw), encrypted: !!key,
        replication_factor: Number(document.getElementById("upload-n").value || 3), chunks})
    })).json();
    fileId = alloc.file_id;
    for (let i = 0; i < chunks.length; i++) {
      await checkedFetch(`/files/uploads/${fileId}/renew`, {method: "POST"});
      let stored = 0;
      for (const target of alloc.allocations[chunks[i].chunk_id]) {
        try {
          await checkedFetch(`${target.url}/chunks/${chunks[i].chunk_id}`, {
            method: "PUT", body: parts[i], signal: AbortSignal.timeout(30000),
            headers: {"X-Disk-Id": target.disk_id, "X-Expected-Hash": chunks[i].hash}
          });
          if (++stored >= alloc.write_quorum_w) break;
        } catch (err) { console.warn("Falha no destino", target.node_id, err); }
      }
      if (stored < alloc.write_quorum_w) throw new Error("Quórum de escrita não atingido.");
    }
    const result = await (await checkedFetch(`/files/uploads/${fileId}/complete`, {method: "POST"})).json();
    fileId = null;
    originalHashes.set(path, await sha256(raw));
    const evidence = document.getElementById("integrity-result");
    if (evidence) evidence.textContent = `Original: ${path}\nSHA-256: ${originalHashes.get(path)}\nEnvio: ${result.state}. Aguarde INTEGRO e três réplicas antes de derrubar um nó.`;
    input.value = "";
    showToast(`Arquivo salvo: ${result.state}`);
    await loadDirectory(currentDir);
    await inspectFile(path);
    await fetchLogs();
  } catch (err) {
    if (fileId) { try { await fetch(`/files/uploads/${fileId}`, {method: "DELETE"}); } catch (_) {} }
    showToast(`Erro: ${err.message}`);
  } finally {
    btn.disabled = false;
    btn.textContent = "Enviar";
  }
}

async function downloadFile(path) {
  try {
    const meta = await (await checkedFetch(`/files/metadata?path=${encodeURIComponent(path)}`)).json();
    const key = meta.encrypted ? await browserKey() : null, parts = [];
    for (const chunk of meta.chunks.sort((a, b) => a.index - b.index)) {
      let data = null;
      for (const rep of chunk.replicas) {
        try {
          const res = await checkedFetch(`${rep.url}/chunks/${chunk.chunk_id}?disk_id=${encodeURIComponent(rep.disk_id)}`,
            {signal: AbortSignal.timeout(30000)});
          const bytes = new Uint8Array(await res.arrayBuffer());
          if (await sha256(bytes) !== chunk.hash) {
            await checkedFetch("/cluster/report-corruption", {method: "POST", headers: {"Content-Type": "application/json"},
              body: JSON.stringify({chunk_id: chunk.chunk_id, node_id: rep.node_id, disk_id: rep.disk_id, detected_by: "browser_read"})});
            continue;
          }
          data = bytes; break;
        } catch (_) {}
      }
      if (!data) throw new Error("Nenhuma réplica íntegra disponível.");
      if (key) data = new Uint8Array(await crypto.subtle.decrypt({name: "AES-GCM", iv: data.slice(0, 12)}, key, data.slice(12)));
      parts.push(data);
    }
    const blob = new Blob(parts);
    const actual = await sha256(await blob.arrayBuffer()), original = originalHashes.get(path);
    if (actual !== meta.file_hash) throw new Error("Hash final do arquivo inválido.");
    if (original && original !== actual) throw new Error("Download diferente do original enviado nesta aba.");
    showIntegrity(path, meta.file_hash, actual, original);
    showToast("Download verificado: SHA-256 confere" + (original ? " com o original." : " com os metadados."));
    const url = URL.createObjectURL(blob), link = document.createElement("a");
    link.href = url; link.download = path.split("/").pop(); link.click();
    setTimeout(() => URL.revokeObjectURL(url), 60000);
  } catch (err) { showToast(`Erro: ${err.message}`); }
}
