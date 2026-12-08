const CAP = 2000;
const LABELS = {
  "tcp-client": ["连接", "断开"],
  "tcp-server": ["开始监听", "停止监听"],
  "udp": ["绑定端口", "关闭"],
  serial: ["打开串口", "关闭串口"],
};
const BUSY = {
  "tcp-client": "正在连接",
  "tcp-server": "正在监听",
  udp: "正在绑定",
  serial: "正在打开",
};

const $ = (id) => document.getElementById(id);

const lamp = $("lamp");
const linkState = $("link-state");
const rxCount = $("rx-count");
const txCount = $("tx-count");
const netFields = $("net-fields");
const serialFields = $("serial-fields");
const remoteHostField = $("remote-host-field");
const remotePortField = $("remote-port-field");
const remoteHost = $("remote-host");
const remotePort = $("remote-port");
const localPort = $("local-port");
const localPortLabel = $("local-port-label");
const localPortHint = $("local-port-hint");
const localHostLabel = $("local-host-label");
const localHost = $("local-host");
const clientField = $("client-field");
const clientTarget = $("client-target");
const clientCount = $("client-count");
const serialPort = $("serial-port");
const connectBtn = $("connect");
const statusEl = $("status");
const log = $("log");
const empty = $("empty");
const pausedBanner = $("paused-banner");
const payload = $("payload");
const sendBtn = $("send");
const intervalInput = $("interval");
const loopInput = $("loop");
const eol = $("eol");
const hexView = $("hex-view");
const showTime = $("show-time");
const autoscroll = $("autoscroll");
const pauseInput = $("pause");
const encodingSelect = $("encoding");
const presetDialog = $("preset-dialog");
const presetList = $("preset-list");
const presetName = $("preset-name");
const presetDialogStatus = $("preset-dialog-status");

const LAST_KEY = "trace-last";
const CONFIG_KEY = "trace-config-presets";
const DATA_KEY = "trace-data-presets";

let mode = "tcp-client";
let connected = false;
let busy = false;
let sessionGen = 0;
let seenDown = 0;
let rxBytes = 0;
let txBytes = 0;
let entries = [];
let renderedWhilePaused = false;
let loopTimer = null;
let sending = false;
let restoring = false;
let configPresets = [];
let dataPresets = [];
let presetKind = "config";

function tauri() {
  if (!window.__TAURI__?.core || !window.__TAURI__?.event) {
    throw new Error("请在 YJ-NaNa 窗口里打开");
  }
  return window.__TAURI__;
}

function errText(error) {
  if (typeof error === "string") return error;
  if (error && typeof error === "object" && error.message) return error.message;
  return String(error);
}

function setStatus(text, kind) {
  statusEl.textContent = text || "";
  statusEl.className = kind ? `status ${kind}` : "status";
}

function formatSize(size) {
  if (size < 1024) return `${size} B`;
  const kb = size / 1024;
  if (kb < 1024) return `${kb.toFixed(kb < 10 ? 2 : 1)} KB`;
  return `${(kb / 1024).toFixed(2)} MB`;
}

function formatTime(ts) {
  const date = new Date(ts);
  const pad = (value, width = 2) => String(value).padStart(width, "0");
  return `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}.${pad(date.getMilliseconds(), 3)}`;
}

function textEncoding() {
  return encodingSelect.value === "gbk" ? "gbk" : "utf-8";
}

function formatPayload(bytes) {
  if (hexView.checked) {
    let text = "";
    for (let i = 0; i < bytes.length; i += 1) {
      if (i) text += " ";
      text += bytes[i].toString(16).padStart(2, "0").toUpperCase();
    }
    return text;
  }
  try {
    return new TextDecoder(textEncoding()).decode(bytes);
  } catch {
    return new TextDecoder().decode(bytes);
  }
}

function bytesFromB64(b64) {
  if (!b64) return new Uint8Array();
  const binary = atob(b64);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i += 1) bytes[i] = binary.charCodeAt(i);
  return bytes;
}

function connectLabel() {
  return LABELS[mode][connected ? 1 : 0];
}

function setMode(next) {
  if (connected || busy) return;
  mode = next;
  for (const tab of document.querySelectorAll(".mode")) {
    tab.setAttribute("aria-selected", String(tab.dataset.mode === mode));
  }
  const serial = mode === "serial";
  const server = mode === "tcp-server";
  serialFields.hidden = !serial;
  netFields.hidden = serial;
  remoteHostField.hidden = server;
  remotePortField.hidden = server;
  clientField.hidden = !server;
  localPortLabel.textContent = server ? "监听端口" : "本地端口";
  localHostLabel.textContent = server ? "监听地址" : "本地地址";
  localPortHint.hidden = mode !== "tcp-client";
  if (server && Number(localPort.value) === 0) localPort.value = "8080";
  connectBtn.textContent = connectLabel();
  payload.placeholder = sendMode() === "hex" ? "例如 01 0A FF" : "要发送的内容";
  if (!restoring) saveLast();
}

function sendMode() {
  return document.querySelector('input[name="send-mode"]:checked')?.value || "text";
}

function setConnected(up) {
  connected = up;
  lamp.classList.toggle("live", up);
  if (!up) linkState.textContent = "未连接";
  connectBtn.textContent = connectLabel();
  connectBtn.classList.toggle("live", up);
  connectBtn.disabled = false;
  sendBtn.disabled = !up;
  for (const tab of document.querySelectorAll(".mode")) tab.disabled = up;
  for (const el of document.querySelectorAll("#net-fields input, #net-fields select, #serial-fields input, #serial-fields select, #refresh-ports")) {
    const keep =
      el.id === "client-target" ||
      (mode === "udp" && (el.id === "remote-host" || el.id === "remote-port"));
    el.disabled = up && !keep;
  }
  if (!up) stopLoop();
  else if (loopInput.checked) startLoop();
}

function applyLinkDetail(detail) {
  if (detail) linkState.textContent = detail;
}

function renderEntry(entry) {
  const row = document.createElement("div");
  row.className = `log-row ${entry.dir}`;
  const meta = document.createElement("div");
  meta.className = "meta";
  const time = document.createElement("time");
  time.dateTime = new Date(entry.ts).toISOString();
  time.textContent = formatTime(entry.ts);
  const dir = document.createElement("span");
  dir.className = "dir";
  dir.textContent = entry.dir === "rx" ? "收" : entry.dir === "tx" ? "发" : "注";
  meta.append(time, dir);
  if (entry.peer) {
    const peer = document.createElement("span");
    peer.className = "peer";
    peer.textContent = entry.peer;
    meta.append(peer);
  }
  if (entry.dir !== "sys") {
    const size = document.createElement("span");
    size.className = "size";
    size.textContent = `${entry.bytes.length} B`;
    meta.append(size);
  }
  const data = document.createElement("pre");
  data.className = "data";
  data.textContent = entry.dir === "sys" ? entry.text : formatPayload(entry.bytes);
  row.append(meta, data);
  return row;
}

function rebuild() {
  const fragment = document.createDocumentFragment();
  for (const entry of entries) fragment.append(renderEntry(entry));
  log.replaceChildren(fragment);
  empty.hidden = entries.length > 0;
  renderedWhilePaused = false;
  if (autoscroll.checked && !pauseInput.checked) log.scrollTop = log.scrollHeight;
}

function pushEntry(entry) {
  entries.push(entry);
  if (entry.dir === "rx") rxBytes += entry.bytes.length;
  if (entry.dir === "tx") txBytes += entry.bytes.length;
  rxCount.textContent = formatSize(rxBytes);
  txCount.textContent = formatSize(txBytes);
  if (entries.length > CAP) entries.splice(0, entries.length - CAP);
  if (pauseInput.checked) {
    renderedWhilePaused = true;
    empty.hidden = entries.length > 0;
    return;
  }
  if (renderedWhilePaused || log.childElementCount + 1 !== entries.length) {
    rebuild();
    return;
  }
  log.append(renderEntry(entry));
  empty.hidden = true;
  if (autoscroll.checked) log.scrollTop = log.scrollHeight;
}

function currentCfg() {
  return {
    mode,
    remoteHost: remoteHost.value.trim(),
    remotePort: Number(remotePort.value) || 0,
    localHost: localHost.value,
    localPort: Number(localPort.value) || 0,
    serialPort: serialPort.value,
    baud: Number($("baud").value) || 0,
    dataBits: Number($("data-bits").value) || 8,
    parity: $("parity").value,
    stopBits: Number($("stop-bits").value) || 1,
  };
}

async function toggleConnection() {
  if (busy) return;
  if (connected) {
    busy = true;
    connectBtn.disabled = true;
    try {
      await tauri().core.invoke("stop_session");
      setConnected(false);
      setStatus("", "");
    } catch (error) {
      setStatus(errText(error), "bad");
      connectBtn.disabled = false;
    } finally {
      busy = false;
    }
    return;
  }

  busy = true;
  connectBtn.disabled = true;
  connectBtn.textContent = BUSY[mode];
  setStatus("", "");
  try {
    const result = await tauri().core.invoke("start_session", { cfg: currentCfg() });
    sessionGen = result.generation;
    if (seenDown === result.generation) setConnected(false);
    else {
      setConnected(true);
      applyLinkDetail(result.detail);
    }
  } catch (error) {
    setConnected(false);
    setStatus(errText(error), "bad");
  } finally {
    busy = false;
    if (!connected) connectBtn.disabled = false;
  }
}

async function send(fromLoop) {
  if (!connected || sending) return;
  const clientId = clientTarget.value ? Number(clientTarget.value) : null;
  sending = true;
  try {
    await tauri().core.invoke("send_data", {
      cfg: {
        text: payload.value,
        mode: sendMode(),
        eol: eol.value,
        encoding: textEncoding(),
        clientId,
        udpHost: remoteHost.value.trim(),
        udpPort: Number(remotePort.value) || 0,
      },
    });
    if (!fromLoop) setStatus("", "");
  } catch (error) {
    setStatus(errText(error), "bad");
    if (fromLoop) {
      loopInput.checked = false;
      stopLoop();
    }
  } finally {
    sending = false;
  }
}

function stopLoop() {
  if (loopTimer) clearInterval(loopTimer);
  loopTimer = null;
}

function startLoop() {
  stopLoop();
  const ms = Math.max(10, Number(intervalInput.value) || 1000);
  intervalInput.value = String(ms);
  loopTimer = setInterval(() => send(true), ms);
}

function syncLoop() {
  stopLoop();
  if (connected && loopInput.checked) startLoop();
}

function resetClients() {
  clientTarget.replaceChildren(new Option("全部客户端", ""));
  clientCount.textContent = "还没有客户端";
}

function updateClientCount() {
  const count = Math.max(0, clientTarget.options.length - 1);
  clientCount.textContent = count > 0 ? `${count} 个客户端` : "还没有客户端";
}

function onClients(event) {
  if (event.action === "reset") {
    resetClients();
    return;
  }
  if (event.action === "join") {
    clientTarget.append(new Option(event.peer, String(event.id)));
  }
  if (event.action === "leave") {
    clientTarget.querySelector(`option[value="${event.id}"]`)?.remove();
  }
  updateClientCount();
}

async function refreshPorts() {
  const ports = await tauri().core.invoke("list_serial_ports");
  const previous = serialPort.value;
  serialPort.replaceChildren();
  if (!ports.length) {
    serialPort.append(new Option("没有发现串口", ""));
    return;
  }
  for (const port of ports) {
    const label = port.detail ? `${port.name}  ${port.detail}` : port.name;
    serialPort.append(new Option(label, port.name));
  }
  if ([...serialPort.options].some((option) => option.value === previous)) {
    serialPort.value = previous;
  }
}

async function loadAddrs() {
  const ips = await tauri().core.invoke("list_local_addrs");
  const previous = localHost.value || "0.0.0.0";
  localHost.replaceChildren();
  for (const ip of ips) localHost.append(new Option(ip, ip));
  if ([...localHost.options].some((option) => option.value === previous)) {
    localHost.value = previous;
  }
}

function readJson(key, fallback) {
  try {
    const value = JSON.parse(localStorage.getItem(key) || "");
    return value ?? fallback;
  } catch {
    return fallback;
  }
}

function writeJson(key, value) {
  localStorage.setItem(key, JSON.stringify(value));
}

function saveLast() {
  if (restoring) return;
  writeJson(LAST_KEY, {
    mode,
    remoteHost: remoteHost.value,
    remotePort: remotePort.value,
    localHost: localHost.value,
    localPort: localPort.value,
    serialPort: serialPort.value,
    baud: $("baud").value,
    dataBits: $("data-bits").value,
    parity: $("parity").value,
    stopBits: $("stop-bits").value,
    payload: payload.value,
    sendMode: sendMode(),
    eol: eol.value,
    interval: intervalInput.value,
    loop: loopInput.checked,
    hexView: hexView.checked,
    showTime: showTime.checked,
    autoscroll: autoscroll.checked,
    encoding: textEncoding(),
  });
}

function applySettings(saved) {
  if (!saved || typeof saved !== "object") {
    setMode("tcp-client");
    return;
  }
  restoring = true;
  if (saved.remoteHost != null) remoteHost.value = saved.remoteHost;
  if (saved.remotePort != null) remotePort.value = saved.remotePort;
  if (saved.localHost != null) localHost.value = saved.localHost;
  if (saved.localPort != null) localPort.value = saved.localPort;
  if (saved.serialPort != null) serialPort.value = saved.serialPort;
  if (saved.baud != null) $("baud").value = saved.baud;
  if (saved.dataBits != null) $("data-bits").value = saved.dataBits;
  if (saved.parity != null) $("parity").value = saved.parity;
  if (saved.stopBits != null) $("stop-bits").value = saved.stopBits;
  if (saved.payload != null) payload.value = saved.payload;
  if (saved.sendMode) {
    const radio = document.querySelector(`input[name="send-mode"][value="${saved.sendMode}"]`);
    if (radio) radio.checked = true;
  }
  if (saved.eol) eol.value = saved.eol;
  if (saved.interval != null) intervalInput.value = saved.interval;
  if (typeof saved.loop === "boolean") loopInput.checked = saved.loop;
  if (typeof saved.hexView === "boolean") hexView.checked = saved.hexView;
  if (typeof saved.showTime === "boolean") showTime.checked = saved.showTime;
  if (typeof saved.autoscroll === "boolean") autoscroll.checked = saved.autoscroll;
  if (saved.encoding === "gbk" || saved.encoding === "utf-8") encodingSelect.value = saved.encoding;
  log.classList.toggle("hide-time", !showTime.checked);
  payload.placeholder = sendMode() === "hex" ? "例如 01 0A FF" : "要发送的内容";
  setMode(saved.mode || "tcp-client");
  if (saved.localPort != null) localPort.value = saved.localPort;
  restoring = false;
}

function loadStores() {
  const configs = readJson(CONFIG_KEY, []);
  const datas = readJson(DATA_KEY, []);
  configPresets = Array.isArray(configs) ? configs.filter((item) => item && item.name) : [];
  dataPresets = Array.isArray(datas) ? datas.filter((item) => item && item.name) : [];
}

function setDialogStatus(text, kind) {
  presetDialogStatus.textContent = text || "";
  presetDialogStatus.className = kind ? `status ${kind}` : "status";
}

function configSummary(item) {
  if (item.mode === "serial") return `串口  ${item.serialPort || "未选端口"}  ${item.baud || ""}`;
  if (item.mode === "tcp-server") return `TCP 服务端  ${item.localHost || ""}:${item.localPort || ""}`;
  if (item.mode === "udp") return `UDP  本地 ${item.localPort || ""}  远端 ${item.remoteHost || ""}:${item.remotePort || ""}`;
  return `TCP 客户端  ${item.remoteHost || ""}:${item.remotePort || ""}`;
}

function dataSummary(item) {
  const kind = item.mode === "hex" ? "十六进制" : item.encoding === "gbk" ? "文本 GBK" : "文本 UTF-8";
  const text = String(item.text || "").replace(/\s+/g, " ").trim();
  const short = text.length > 28 ? `${text.slice(0, 28)}…` : text;
  return short ? `${kind}  ${short}` : kind;
}

function renderPresetList() {
  const items = presetKind === "config" ? configPresets : dataPresets;
  presetList.replaceChildren();
  $("preset-empty").hidden = items.length > 0;
  for (const item of items) {
    const row = document.createElement("div");
    row.className = "preset-row";
    const pick = document.createElement("button");
    pick.type = "button";
    pick.className = "preset-pick";
    const title = document.createElement("strong");
    title.textContent = item.name;
    const detail = document.createElement("span");
    detail.textContent = presetKind === "config" ? configSummary(item) : dataSummary(item);
    pick.append(title, detail);
    pick.addEventListener("click", () => {
      if (presetKind === "config") loadConfigItem(item);
      else fillDataItem(item);
    });
    row.append(pick);
    if (presetKind === "data") {
      const tryBtn = document.createElement("button");
      tryBtn.type = "button";
      tryBtn.className = "ghost";
      tryBtn.textContent = "立即发送";
      tryBtn.addEventListener("click", () => {
        tryDataItem(item).catch((error) => setDialogStatus(errText(error), "bad"));
      });
      row.append(tryBtn);
    }
    const remove = document.createElement("button");
    remove.type = "button";
    remove.className = "ghost";
    remove.textContent = "删除";
    remove.addEventListener("click", () => deletePresetItem(item.name));
    row.append(remove);
    presetList.append(row);
  }
}

function openPresetDialog(kind) {
  presetKind = kind;
  $("preset-dialog-title").textContent = kind === "config" ? "预设配置" : "预设数据";
  presetName.value = "";
  setDialogStatus("", "");
  renderPresetList();
  presetDialog.showModal();
  presetName.focus();
}

function closePresetDialog() {
  if (presetDialog.open) presetDialog.close();
}

function currentConfig(name) {
  return {
    name,
    mode,
    remoteHost: remoteHost.value,
    remotePort: remotePort.value,
    localHost: localHost.value,
    localPort: localPort.value,
    serialPort: serialPort.value,
    baud: $("baud").value,
    dataBits: $("data-bits").value,
    parity: $("parity").value,
    stopBits: $("stop-bits").value,
  };
}

function saveConfigPreset() {
  const name = presetName.value.trim();
  if (!name) {
    setDialogStatus("先写配置名称", "bad");
    return;
  }
  const item = currentConfig(name);
  const index = configPresets.findIndex((entry) => entry.name === name);
  if (index >= 0) configPresets[index] = item;
  else configPresets.push(item);
  writeJson(CONFIG_KEY, configPresets);
  presetName.value = "";
  renderPresetList();
  setDialogStatus("配置已保存", "ok");
}

function loadConfigItem(item) {
  if (connected || busy) {
    setDialogStatus("先断开再载入配置", "bad");
    return;
  }
  const last = readJson(LAST_KEY, {});
  applySettings({
    ...(last && typeof last === "object" ? last : {}),
    mode: item.mode,
    remoteHost: item.remoteHost,
    remotePort: item.remotePort,
    localHost: item.localHost,
    localPort: item.localPort,
    serialPort: item.serialPort,
    baud: item.baud,
    dataBits: item.dataBits,
    parity: item.parity,
    stopBits: item.stopBits,
  });
  saveLast();
  closePresetDialog();
  setStatus("配置已载入", "ok");
}

function currentData(name) {
  return {
    name,
    text: payload.value,
    mode: sendMode(),
    eol: eol.value,
    encoding: textEncoding(),
  };
}

function saveDataPreset() {
  const name = presetName.value.trim();
  if (!name) {
    setDialogStatus("先写数据名称", "bad");
    return;
  }
  const item = currentData(name);
  const index = dataPresets.findIndex((entry) => entry.name === name);
  if (index >= 0) dataPresets[index] = item;
  else dataPresets.push(item);
  writeJson(DATA_KEY, dataPresets);
  presetName.value = "";
  renderPresetList();
  setDialogStatus("数据已保存", "ok");
}

function applyDataPreset(item) {
  payload.value = item.text || "";
  const radio = document.querySelector(`input[name="send-mode"][value="${item.mode}"]`);
  if (radio) radio.checked = true;
  if (item.eol) eol.value = item.eol;
  if (item.encoding === "gbk" || item.encoding === "utf-8") encodingSelect.value = item.encoding;
  payload.placeholder = sendMode() === "hex" ? "例如 01 0A FF" : "要发送的内容";
  saveLast();
  if (pauseInput.checked) renderedWhilePaused = true;
  else rebuild();
}

function fillDataItem(item) {
  applyDataPreset(item);
  closePresetDialog();
  setStatus("已填入发送框", "ok");
}

async function tryDataItem(item) {
  applyDataPreset(item);
  if (!connected) {
    setDialogStatus("还没有连接", "bad");
    return;
  }
  closePresetDialog();
  await send(false);
}

function deletePresetItem(name) {
  if (presetKind === "config") {
    configPresets = configPresets.filter((item) => item.name !== name);
    writeJson(CONFIG_KEY, configPresets);
    setDialogStatus("配置已删除", "ok");
  } else {
    dataPresets = dataPresets.filter((item) => item.name !== name);
    writeJson(DATA_KEY, dataPresets);
    setDialogStatus("数据已删除", "ok");
  }
  renderPresetList();
}

function saveOpenPreset() {
  if (presetKind === "config") saveConfigPreset();
  else saveDataPreset();
}

function selectSavedOption(select, value) {
  if (!value) return;
  if ([...select.options].some((option) => option.value === value)) select.value = value;
}

function logText() {
  return entries
    .map((entry) => {
      const time = showTime.checked ? `${formatTime(entry.ts)}  ` : "";
      const dir = entry.dir === "rx" ? "收" : entry.dir === "tx" ? "发" : "注";
      const peer = entry.peer ? `  ${entry.peer}` : "";
      const body = entry.dir === "sys" ? entry.text : formatPayload(entry.bytes);
      return `${time}${dir}${peer}\n${body}`;
    })
    .join("\n\n");
}

function bind() {
  for (const tab of document.querySelectorAll(".mode")) {
    tab.addEventListener("click", () => setMode(tab.dataset.mode));
  }
  $("modes").addEventListener("keydown", (event) => {
    if (!["ArrowRight", "ArrowLeft", "ArrowDown", "ArrowUp"].includes(event.key)) return;
    const tabs = [...document.querySelectorAll(".mode")];
    const index = tabs.indexOf(document.activeElement);
    if (index < 0) return;
    event.preventDefault();
    const direction = event.key === "ArrowRight" || event.key === "ArrowDown" ? 1 : -1;
    const next = tabs[(index + direction + tabs.length) % tabs.length];
    next.focus();
    next.click();
  });
  connectBtn.addEventListener("click", toggleConnection);
  $("refresh-ports").addEventListener("click", () => {
    refreshPorts().catch((error) => setStatus(errText(error), "bad"));
  });
  $("composer").addEventListener("submit", (event) => {
    event.preventDefault();
    send(false);
  });
  $("composer").addEventListener("keydown", (event) => {
    if (event.key === "Enter" && event.target.id !== "payload") event.preventDefault();
  });
  payload.addEventListener("keydown", (event) => {
    if (event.key === "Enter" && (event.ctrlKey || event.metaKey)) {
      event.preventDefault();
      send(false);
    }
  });
  for (const input of document.querySelectorAll('input[name="send-mode"]')) {
    input.addEventListener("change", () => {
      payload.placeholder = sendMode() === "hex" ? "例如 01 0A FF" : "要发送的内容";
    });
  }
  loopInput.addEventListener("change", syncLoop);
  intervalInput.addEventListener("change", syncLoop);
  hexView.addEventListener("change", () => {
    if (pauseInput.checked) renderedWhilePaused = true;
    else rebuild();
  });
  showTime.addEventListener("change", () => log.classList.toggle("hide-time", !showTime.checked));
  pauseInput.addEventListener("change", () => {
    pausedBanner.hidden = !pauseInput.checked;
    if (!pauseInput.checked) rebuild();
  });
  $("clear").addEventListener("click", () => {
    entries = [];
    rebuild();
  });
  $("reset-counts").addEventListener("click", () => {
    rxBytes = 0;
    txBytes = 0;
    rxCount.textContent = formatSize(0);
    txCount.textContent = formatSize(0);
  });
  $("save").addEventListener("click", async () => {
    try {
      const saved = await tauri().core.invoke("save_log", { content: logText() });
      if (saved) setStatus("记录已保存", "ok");
    } catch (error) {
      setStatus(errText(error), "bad");
    }
  });
  document.querySelector(".rail").addEventListener("input", saveLast);
  document.querySelector(".rail").addEventListener("change", saveLast);
  $("composer").addEventListener("input", saveLast);
  $("composer").addEventListener("change", saveLast);
  document.querySelector(".stage-bar").addEventListener("change", saveLast);
  encodingSelect.addEventListener("change", () => {
    if (pauseInput.checked) renderedWhilePaused = true;
    else rebuild();
  });
  $("open-config-presets").addEventListener("click", () => openPresetDialog("config"));
  $("open-data-presets").addEventListener("click", () => openPresetDialog("data"));
  $("preset-dialog-close").addEventListener("click", closePresetDialog);
  $("preset-save").addEventListener("click", saveOpenPreset);
  presetName.addEventListener("keydown", (event) => {
    if (event.key === "Enter") {
      event.preventDefault();
      saveOpenPreset();
    }
  });
  presetDialog.addEventListener("click", (event) => {
    if (event.target === presetDialog) closePresetDialog();
  });
}

async function init() {
  bind();
  loadStores();
  const saved = readJson(LAST_KEY, null);
  applySettings(saved);
  try {
    const { listen } = tauri().event;
    await listen("trace", (event) => {
      const payload = event.payload;
      pushEntry({
        dir: payload.dir,
        bytes: bytesFromB64(payload.b64),
        text: payload.text || "",
        peer: payload.peer || "",
        ts: payload.ts,
      });
    });
    await listen("clients", (event) => onClients(event.payload));
    await listen("link", (event) => {
      const payload = event.payload;
      if (!payload.up) {
        seenDown = payload.generation;
        if (payload.generation === sessionGen) setConnected(false);
        return;
      }
      if (payload.generation === sessionGen) applyLinkDetail(payload.detail);
    });
    await loadAddrs();
    selectSavedOption(localHost, saved?.localHost);
    await refreshPorts();
    selectSavedOption(serialPort, saved?.serialPort);
    saveLast();
  } catch (error) {
    setStatus(errText(error), "bad");
  }
}

init();
