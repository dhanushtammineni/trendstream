(() => {
  const get = id => document.getElementById(id);
  const status = get("research-status"), output = get("research-output");
  const question = get("research-question");
  let controller;
  const element = (tag, text) => {
    const node = document.createElement(tag);
    node.textContent = text;
    return node;
  };
  function notify(text, state) {
    status.textContent = text;
    status.dataset.state = state;
  }
  function render(report) {
    notify(report.status.replaceAll("_", " "), report.status === "error" ? "error" :
      report.status === "complete" ? "complete" : "partial");
    const query = report.scope?.query;
    output.append(element("h3", report.question));
    if (query) output.append(element("small", [query.start, query.end, query.source,
      "Revision " + query.revision_id, ...Object.values(report.scope.names)].join(" · ")));
    const refs = new Map(report.evidence.map((e, i) => [e.id, i + 1]));
    if (!report.findings.length) output.append(element("p", report.summary));
    for (const [index, item] of report.findings.entries()) {
      if (index === 0) output.append(element("h3", "Executive summary"));
      if (index === 1) output.append(element("h3", "Key findings"));
      const row = element("p", (index ? item.section + " · " : "") + item.statement + " ");
      const number = refs.get(item.citation);
      if (number) {
        const link = element("a", "[" + number + "]");
        link.href = "#research-ref-" + number;
        row.append(link);
      }
      output.append(row);
    }
    output.append(element("p", report.conclusion), element("h3", "Coverage and limitations"));
    if (query && report.execution.steps.includes("previous")) {
      output.append(element("p", "Previous interval · " + report.scope.previous_start + " – " + query.start));
    }
    for (const note of report.limitations) output.append(element("p", note));
    output.append(element("small", report.execution.steps.join(" → ") + " · " +
      report.execution.elapsed_ms + " ms"));
    if (refs.size) output.append(element("h3", "Supporting evidence"));
    for (const evidence of report.evidence) {
      const n = refs.get(evidence.id);
      const row = document.createElement("article");
      row.id = "research-ref-" + n;
      row.append(element("strong", "[" + n + "] " + evidence.kind + " · " + evidence.metric),
        element("p", Object.entries(evidence.values).filter(([,v]) => v != null)
          .map(([k,v]) => k.replaceAll("_"," ") + " " + v).join(" · ")),
        element("small", [evidence.source, ...evidence.entities, evidence.occurred_at ||
          evidence.start + " – " + evidence.end, evidence.coverage].join(" · ")));
      if (evidence.url && /^https:\/\/(bsky\.app|news\.ycombinator\.com|github\.com)\//.test(evidence.url)) {
        const link = element("a", " Open original");
        link.href = evidence.url;
        link.target = "_blank";
        link.rel = "noopener noreferrer";
        row.append(link);
      }
      output.append(row);
    }
  }
  get("research-examples").addEventListener("change", event => {
    if (event.target.value) question.value = event.target.value;
  });
  get("research-cancel").addEventListener("click", () => controller?.abort());
  get("research-form").addEventListener("submit", async event => {
    event.preventDefault();
    if (controller) return;
    output.replaceChildren();
    const entities = [...get("entity-choices").querySelectorAll(":checked")].map(el => el.value);
    if (!entities.length || !get("revision").value || !get("start").value || !get("end").value) {
      notify("Select a revision, entities and time range above.", "error");
      return;
    }
    controller = new AbortController();
    get("research-run").disabled = true;
    get("research-cancel").hidden = false;
    notify("Researching selected observations…", "loading");
    try {
      const response = await fetch("/api/research", {method: "POST", signal: controller.signal,
        headers: {"Content-Type":"application/json"}, cache:"no-store",
        body: JSON.stringify({question: question.value.trim(), project_id: Number(get("project").value),
          watchlist_id: Number(get("watchlist").value), revision_id: Number(get("revision").value),
          source: get("source").value, entities, grain: get("research-grain").value,
          start: new Date(get("start").value).toISOString(), end: new Date(get("end").value).toISOString()})});
      const result = await response.json();
      if (result.status) render(result);
      else notify(typeof result.detail === "string" ? result.detail : "Check the question, entities and dates.", "error");
    } catch {
      notify(controller.signal.aborted ? "Research cancelled." : "Research unavailable.", "error");
    } finally {
      controller = null;
      get("research-run").disabled = false;
      get("research-cancel").hidden = true;
    }
  });
})();
