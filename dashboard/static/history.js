(() => {
  const byId = id => document.getElementById(id);
  const form = byId("history-form");
  const names = {github:"GitHub", hackernews:"Hacker News", bluesky:"Bluesky", unattributed:"Legacy", all:"Combined"};
  const iso = date => new Date(date).toISOString().slice(0,10);
  const status = byId("history-status");
  const output = byId("history-output");
  const root = "/api/intelligence/";
  const fields = form.elements;
  fields.start.value = iso(Date.now() - 7 * 86400000);
  fields.end.value = iso(Date.now());
  async function read(path) {
    const response = await fetch(root + path, {cache:"no-store", signal:AbortSignal.timeout(12000)});
    if (!response.ok) throw new Error("Unavailable");
    return response.json();
  }
  async function activity() {
    const node = byId("activity-status");
    try {
      const data = await read("activity");
      node.textContent = "Observed in 24h · " + ["bluesky","hackernews","github"].map(key => {
        const row = data.sources.find(item => item.source === key);
        return names[key] + (row ? " " + row.events.toLocaleString() + " (last event " +
          new Date(row.latest).toLocaleString() + ")" : " unavailable");
      }).join(" · ") + ". Freshness alone cannot confirm coverage.";
    } catch { node.textContent = "Source activity unavailable."; }
  }
  activity();
  setInterval(activity, 60000);
  let serial = 0;
  form.addEventListener("submit", async event => {
    event.preventDefault();
    const current = ++serial;
    const query = new URLSearchParams(new FormData(form));
    const revision = byId("revision")?.value;
    if (revision) query.set("revision", revision);
    for (const key of ["start","end"]) query.set(key, query.get(key) + "T00:00:00Z");
    output.replaceChildren();
    status.textContent = "Loading finalized statistics…";
    try {
      const data = await read("history?" + query);
      if (current !== serial) return;
      status.textContent = (data.rows.length ? "" : "No finalized observations in this range. ") +
        (data.revision ? "Revision " + data.revision + ". " : "All monitored events. ") +
        "Partial coverage. Missing buckets are unknown. " +
        (data.sealed_before ? "Finalized before " + data.sealed_before + "." : "No finalized history yet.");
      if (!data.rows.length) return;
      const table = document.createElement("table");
      function row(values) {
        const tr = table.insertRow();
        for (const value of values) tr.insertCell().textContent = value;
        return tr;
      }
      row(["UTC bucket","Source","Metric","Entity / kind","Count","Trend","Positive","Neutral","Negative","Classified","Source voice share"]);
      const max = Math.max(...data.rows.map(item => item.n));
      for (const item of data.rows) {
        const scores = item.metric === "mentions" ?
          [item.positive,item.neutral,item.negative,(item.positive+item.neutral+item.negative) + "/" + item.n,(item.share_of_voice*100).toFixed(1)+"%"] : [];
        const tr = row([item.bucket.slice(0,13).replace("T"," "), names[item.source], item.metric,
          item.dimension,item.n,"",...scores]);
        const bar = document.createElement("meter");
        bar.max = max;
        bar.value = item.n;
        tr.cells[5].append(bar);
      }
      output.append(table);
    } catch {
      if (current === serial) status.textContent = "History unavailable. Check date order and use month starts for monthly data.";
    }
  });
})();
