"use strict";

const byId = id => document.getElementById(id);
const numbers = new Intl.NumberFormat();
const decimals = new Intl.NumberFormat(undefined, { maximumFractionDigits: 1 });
const percent = new Intl.NumberFormat(undefined, { style: "percent", maximumFractionDigits: 1 });
const clock = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit" });
const dateTime = new Intl.DateTimeFormat(undefined, { dateStyle: "short", timeStyle: "medium" });
const range = byId("range");
const canvas = byId("volume");
let stream;
let snapshot;
let staleAfter = 30000;
let connectedAt;

function status(label, state = "waiting") {
  byId("connection").dataset.state = state;
  byId("connection").textContent = label;
}

function empty(container, message) {
  const paragraph = document.createElement("p");
  paragraph.className = "empty";
  paragraph.textContent = message;
  container.replaceChildren(paragraph);
}

function renderRows(id, rows, emptyMessage) {
  const container = byId(id);
  if (!rows.length) {
    empty(container, emptyMessage);
    return;
  }
  container.replaceChildren(...rows.map(({ name, value, fraction }) => {
    const row = document.createElement("div");
    row.className = "row";
    const label = document.createElement("div");
    label.className = "row-label";
    const title = document.createElement("span");
    title.textContent = name;
    const count = document.createElement("span");
    count.textContent = value;
    label.append(title, count);
    row.append(label);
    if (fraction !== undefined) {
      const bar = document.createElement("progress");
      bar.max = 1;
      bar.value = fraction;
      bar.setAttribute("aria-label", name);
      row.append(bar);
    }
    return row;
  }));
}

function drawVolume() {
  if (!snapshot?.total_posts || canvas.hidden) return;
  const { width, height } = canvas.getBoundingClientRect();
  if (!width || !height) return;
  const ratio = window.devicePixelRatio || 1;
  canvas.width = Math.round(width * ratio);
  canvas.height = Math.round(height * ratio);
  const context = canvas.getContext("2d");
  context.scale(ratio, ratio);
  context.font = "12px system-ui";
  const { volume, spikes } = snapshot;
  const peak = Math.max(...volume.map(point => point.count));
  const step = Math.ceil(peak / 4);
  const top = 12;
  const bottom = height - 28;
  const left = Math.max(32, context.measureText(numbers.format(step * 4)).width + 10);
  const right = width - 6;
  const x = index => volume.length === 1 ? (left + right) / 2
    : left + index * (right - left) / (volume.length - 1);
  const y = count => bottom - count * (bottom - top) / (step * 4);
  context.fillStyle = "#a0aec4";
  context.strokeStyle = "#273349";
  context.textAlign = "right";
  for (let tick = 0; tick <= 4; tick++) {
    const position = y(tick * step);
    context.beginPath();
    context.moveTo(left, position);
    context.lineTo(right, position);
    context.stroke();
    context.fillText(numbers.format(tick * step), left - 8, position + 4);
  }
  const labelCount = Math.min(volume.length, width < 480 ? 3 : 5);
  for (let label = 0; label < labelCount; label++) {
    const index = labelCount === 1 ? 0 : Math.round(label * (volume.length - 1) / (labelCount - 1));
    context.textAlign = label === 0 ? "left" : label === labelCount - 1 ? "right" : "center";
    context.fillText(clock.format(new Date(volume[index].minute)), x(index), height - 6);
  }
  const gradient = context.createLinearGradient(0, top, 0, bottom);
  gradient.addColorStop(0, "#65e8c867");
  gradient.addColorStop(1, "#65e8c805");
  context.beginPath();
  volume.forEach((point, index) => {
    if (index === 0) context.moveTo(x(index), y(point.count));
    else context.lineTo(x(index), y(point.count));
  });
  context.strokeStyle = "#65e8c8";
  context.lineWidth = 2;
  context.stroke();
  context.lineTo(x(volume.length - 1), bottom);
  context.lineTo(x(0), bottom);
  context.closePath();
  context.fillStyle = gradient;
  context.fill();
  const spikeMinutes = new Set(spikes.map(point => point.minute));
  context.fillStyle = "#ffd288";
  volume.forEach((point, index) => {
    if (volume.length > 1 && !spikeMinutes.has(point.minute)) return;
    context.beginPath();
    context.arc(x(index), y(point.count), 4, 0, 2 * Math.PI);
    context.fill();
  });
  canvas.setAttribute("aria-label", `Post volume by minute. Peak ${numbers.format(peak)} posts.`);
}

function render(data) {
  byId("posts").textContent = numbers.format(data.total_posts);
  byId("users").textContent = numbers.format(data.active_users);
  byId("period").textContent = `${dateTime.formatRange(new Date(data.start), new Date(data.end))} · Local time`;
  byId("updated").textContent = `Last updated ${dateTime.format(new Date(data.updated_at))}`;
  canvas.hidden = data.total_posts === 0;
  byId("volume-message").hidden = !canvas.hidden;
  byId("volume-message").textContent = "No posts in this time range.";
  drawVolume();
  renderRows("hashtags", data.hashtags.map(item => ({
    name: `#${item.name}`, value: numbers.format(item.count),
    fraction: item.count / data.hashtags[0].count,
  })), "No hashtags in this time range.");
  const languageTotal = data.languages.reduce((total, item) => total + item.count, 0);
  renderRows("languages", data.languages.map(item => ({
    name: item.name, value: `${numbers.format(item.count)} · ${percent.format(item.count / languageTotal)}`,
    fraction: item.count / languageTotal,
  })), "No languages in this time range.");
  renderRows("spikes", data.spikes.slice().reverse().map(item => ({
    name: dateTime.format(new Date(item.minute)),
    value: `${numbers.format(item.count)} posts · ${decimals.format(item.baseline)} average`,
  })), "No trend spikes in this time range.");
}

function updateStatus() {
  if (stream?.readyState !== EventSource.OPEN) return;
  const updatedAt = snapshot ? new Date(snapshot.updated_at).getTime() : connectedAt;
  if (Date.now() - updatedAt > staleAfter) status(snapshot ? "Updates delayed" : "Waiting for data");
  else if (snapshot) status("Live", "live");
  else status("Waiting for snapshot");
}

function connect() {
  stream?.close();
  snapshot = null;
  status("Connecting");
  byId("period").textContent = "Waiting for the first snapshot";
  byId("updated").textContent = "Last updated —";
  byId("posts").textContent = "—";
  byId("users").textContent = "—";
  canvas.hidden = true;
  byId("volume-message").hidden = false;
  byId("volume-message").textContent = "Loading post volume…";
  empty(byId("hashtags"), "Loading hashtags…");
  empty(byId("languages"), "Loading languages…");
  empty(byId("spikes"), "Loading trend spikes…");
  const source = byId("live-source").value;
  if (source !== "all") {
    let timer;
    const session = {close() { clearTimeout(timer); if (stream === session) stream = null; }};
    stream = session;
    const refresh = async () => {
      try {
        const query = new URLSearchParams({minutes: range.value, source});
        const response = await fetch("/api/snapshot?" + query, {cache:"no-store", signal:AbortSignal.timeout(12000)});
        if (!response.ok) throw new Error();
        const data = await response.json();
        if (stream !== session) return;
        snapshot = data;
        render(data);
        status(data.total_posts ? "Observed" : "Coverage unknown");
        if (!data.total_posts) {
          byId("posts").textContent = byId("users").textContent = "?";
          byId("volume-message").textContent = "No observations. Source coverage is unknown.";
        }
      } catch { if (stream === session) status("Unavailable"); }
      if (stream === session) timer = setTimeout(refresh, 15000);
    };
    refresh();
    return;
  }
  const connection = new EventSource(`/api/events?minutes=${encodeURIComponent(range.value)}`);
  stream = connection;
  connection.onopen = () => {
    if (stream !== connection) return;
    connectedAt = Date.now();
    updateStatus();
  };
  connection.addEventListener("snapshot", event => {
    if (stream !== connection) return;
    snapshot = JSON.parse(event.data);
    render(snapshot);
    updateStatus();
  });
  connection.onerror = () => {
    if (stream === connection) status("Reconnecting");
  };
}

function describeWindow(minutes) {
  if (minutes === 1440) return "Last 24 hours";
  if (minutes % 60 === 0) return `Last ${minutes / 60} ${minutes === 60 ? "hour" : "hours"}`;
  return `Last ${minutes} ${minutes === 1 ? "minute" : "minutes"}`;
}

async function initialize() {
  try {
    const response = await fetch("/api/windows");
    if (!response.ok) throw new Error("Time ranges unavailable");
    const options = await response.json();
    staleAfter = options.stale_after_seconds * 1000;
    range.replaceChildren(...options.windows.map(minutes => new Option(describeWindow(minutes), minutes)));
    const prefs = (await window.accountReady)?.prefs;
    range.value = options.windows.includes(prefs?.hours * 60) ? prefs.hours * 60 : options.default;
    if (prefs) byId("live-source").value = prefs.source;
    range.disabled = false;
    connect();
  } catch {
    status("Service unavailable");
    byId("period").textContent = "Retrying dashboard setup…";
    window.setTimeout(initialize, 5000);
  }
}

range.addEventListener("change", connect);
byId("live-source").addEventListener("change", connect);
new ResizeObserver(drawVolume).observe(canvas);
window.setInterval(updateStatus, 1000);
window.addEventListener("pagehide", () => stream?.close());
window.addEventListener("pageshow", event => {
  if (event.persisted && !range.disabled) connect();
});
initialize();
