(() => {
  const node = id => document.getElementById(id);
  const api = "/api/intelligence";
  const numbers = new Intl.NumberFormat();
  const percent = new Intl.NumberFormat(undefined, {style: "percent", maximumFractionDigits: 1});
  const palette = ["#65e8c8", "#91aaff", "#ffd288", "#f1a4e4", "#e9ff8c", "#f2997a"];
  let projects = [], detail, config, lastReport, requestId = 0, catalogId = 0;
  let busy = false;
  const el = (tag, value) => {
    const element = document.createElement(tag);
    if (value !== undefined) element.textContent = value;
    return element;
  };
  const format = (value, formatter = numbers) => value == null ? "Unavailable" : formatter.format(value);
  const status = (id, message, state = "") => {
    node(id).textContent = message;
    node(id).dataset.state = state;
  };
  async function request(path, method = "GET", body) {
    const response = await fetch(api + path, {
      method, cache: "no-store", signal: AbortSignal.timeout(15000),
      headers: body ? {"Content-Type": "application/json"} : {},
      body: body ? JSON.stringify(body) : undefined,
    });
    const result = await response.json();
    if (!response.ok) {
      const message = Array.isArray(result.detail) ? result.detail.map(item => item.msg).join(" ") : result.detail;
      throw new Error(message || "The request could not be completed.");
    }
    return result;
  }
  function options(id, values, selected) {
    const select = node(id);
    const items = values.map(([value, name]) => {
      const option = el("option", name);
      option.value = value;
      return option;
    });
    if (!items.length) {
      const placeholder = el("option", "None available");
      placeholder.value = "";
      items.push(placeholder);
    }
    select.replaceChildren(...items);
    if (items.some(option => option.value === String(selected))) select.value = selected;
  }
  function input(label, value = "", attributes = {}) {
    const container = el("label", label);
    const field = Object.assign(el("input"), {value}, attributes);
    container.append(field);
    return [container, field];
  }
  function choice(label, values, selected) {
    const container = el("label", label);
    const field = el("select");
    for (const value of values) {
      const option = el("option", value);
      option.value = value;
      field.append(option);
    }
    field.value = selected;
    container.append(field);
    return [container, field];
  }
  function action(label, handler) {
    const button = el("button", label);
    button.type = "button";
    button.addEventListener("click", handler);
    return button;
  }
  function addRule(target, rule = {}) {
    if (target.children.length >= 16) return;
    const row = el("div");
    row.className = "rule-fields";
    const [phraseLabel, phrase] = input("Phrase", rule.phrase, {required: true, maxLength: 80});
    const [methodLabel, method] = choice("Method", ["keyword", "alias"], rule.method || "keyword");
    const [contextLabel, context] = input("Required context (comma-separated)", rule.required?.join(", ") || "");
    const [excludedLabel, excluded] = input("Exclusions (comma-separated)", rule.excluded?.join(", ") || "");
    const split = value => value.split(",").map(part => part.trim()).filter(Boolean);
    row.readRule = () => ({phrase: phrase.value, method: method.value, required: split(context.value), excluded: split(excluded.value)});
    row.append(phraseLabel, methodLabel, contextLabel, excludedLabel, action("Remove rule", () => row.remove()));
    target.append(row);
  }
  function addEntity(entity = {}) {
    const target = node("editor-entities");
    if (target.children.length >= 20) return;
    const fieldset = el("fieldset");
    const fields = el("div");
    const rules = el("div");
    fields.className = "entity-fields";
    const [nameLabel, name] = input("Display name", entity.name, {required: true, maxLength: 120});
    const [keyLabel, key] = input("Stable key", entity.key, {required: true, pattern: "[a-z][a-z0-9\\-]{0,39}"});
    const [kindLabel, kind] = choice("Type", ["brand", "product"], entity.kind || "brand");
    const [roleLabel, role] = choice("Role", ["competitor", "focal"], entity.role || "competitor");
    const [parentLabel, parent] = input("Parent brand key (optional)", entity.parent_key || "");
    fields.append(nameLabel, keyLabel, kindLabel, roleLabel, parentLabel);
    fieldset.append(el("legend", entity.name || "Tracked entity"), fields, rules,
      action("Add rule", () => addRule(rules)), action("Remove entity", () => fieldset.remove()));
    fieldset.readEntity = () => ({name: name.value, key: key.value, kind: kind.value, role: role.value,
      parent_key: parent.value || null, rules: [...rules.children].map(row => row.readRule())});
    (entity.rules || [{}]).forEach(rule => addRule(rules, rule));
    target.append(fieldset);
  }
  function resetEditor() {
    node("watchlist-name").value = detail?.name || "";
    node("editor-entities").replaceChildren();
    detail?.configuration.entities.forEach(addEntity);
    node("save-revision").disabled = !detail;
  }
  async function loadRevision() {
    const id = ++catalogId;
    requestId++;
    node("results").hidden = true;
    const revision = Number(node("revision").value);
    const next = detail && revision === detail.configuration.id ? detail.configuration :
      detail && await request(`/watchlists/${detail.id}/revisions/${revision}`);
    if (id !== catalogId) return;
    config = next;
    const choices = config?.entities.map(entity => {
      const label = el("label");
      const checkbox = Object.assign(el("input"), {type: "checkbox", checked: true, value: entity.key});
      label.append(checkbox, document.createTextNode(entity.name));
      return label;
    }) || [];
    node("entity-choices").replaceChildren(...choices);
    if (choices.length) await report();
    else status("report-status", "Add a watchlist with tracked entities to begin.");
  }
  async function loadWatchlist() {
    const id = ++catalogId;
    ++requestId;
    node("results").hidden = true;
    status("report-status", "Loading watchlist…");
    const selected = node("watchlist").value;
    const next = selected ? await request(`/watchlists/${selected}`) : null;
    if (id !== catalogId) return;
    detail = next;
    options("revision", detail?.revisions.map(item => [item.id, new Date(item.effective_at).toLocaleString()]) || []);
    resetEditor();
    await loadRevision();
  }
  async function loadProject(selected) {
    const project = projects.find(item => item.id === Number(node("project").value));
    options("watchlist", project?.watchlists.map(item => [item.id, item.name]) || [], selected);
    await loadWatchlist();
  }
  async function refresh(project = node("project").value, watchlist = node("watchlist").value) {
    projects = await request("/projects");
    options("project", projects.map(item => [item.id, item.name]), project);
    await loadProject(watchlist);
  }
  function rows(table, values, heading = false) {
    const row = el("tr");
    values.forEach(value => row.append(el(heading ? "th" : "td", value)));
    table.append(row);
  }
  function trendValue(point, key) {
    const count = point.counts[key];
    const coverage = point.coverage;
    if (count || (coverage.aggregate_range_available && coverage.source_status !== "incomplete")) return count;
    return null;
  }
  function draw() {
    if (!lastReport || node("results").hidden) return;
    const {trend, entities} = lastReport;
    const canvas = node("mention-chart");
    const width = canvas.clientWidth, height = canvas.clientHeight;
    const scale = window.devicePixelRatio || 1;
    canvas.width = width * scale;
    canvas.height = height * scale;
    const ctx = canvas.getContext("2d");
    ctx.scale(scale, scale);
    const left = 44, top = 12, bottom = height - 30;
    const max = Math.max(1, ...trend.map(point => Math.max(...Object.values(point.counts))));
    const x = index => left + (width - left - 12) * index / Math.max(1, trend.length - 1);
    const y = value => bottom - (bottom - top) * value / max;
    ctx.font = "12px system-ui";
    ctx.fillStyle = "#a0aec4";
    for (const tick of new Set([0, Math.round(max / 2), max])) {
      ctx.fillText(numbers.format(tick), 2, y(tick) + 4);
      ctx.strokeStyle = "#273349";
      ctx.beginPath();
      ctx.moveTo(left, y(tick));
      ctx.lineTo(width, y(tick));
      ctx.stroke();
    }
    entities.forEach((entity, index) => {
      ctx.strokeStyle = palette[index % palette.length];
      ctx.fillStyle = ctx.strokeStyle;
      ctx.lineWidth = 2;
      ctx.setLineDash(index >= palette.length ? [5, 3 + Math.floor(index / palette.length)] : []);
      ctx.beginPath();
      let connected = false;
      trend.forEach((point, i) => {
        const value = trendValue(point, entity.key);
        if (value !== null) {
          if (connected) ctx.lineTo(x(i), y(value));
          else ctx.moveTo(x(i), y(value));
          ctx.fillRect(x(i) - 1, y(value) - 1, 2, 2);
        }
        connected = value !== null;
      });
      ctx.stroke();
    });
  }
  function list(id, items, empty) {
    node(id).replaceChildren(...(items.length ? items.map(item => el("li", item)) : [el("li", empty)]));
  }
  function render(data) {
    lastReport = data;
    const names = Object.fromEntries(config.entities.map(entity => [entity.key, entity.name]));
    const unknown = !data.total_mentions && data.coverage.source_status === "incomplete";
    node("mentions").textContent = format(unknown ? null : data.total_mentions);
    node("authors").textContent = format(unknown ? null : data.unique_authors);
    node("comparison").replaceChildren();
    data.entities.forEach(entity => rows(node("comparison"), [names[entity.key], format(unknown ? null : entity.mentions),
      format(unknown ? null : entity.unique_authors), entity.growth == null && entity.change != null ?
        `${entity.change >= 0 ? "+" : ""}${entity.change} mentions` : format(entity.growth, percent),
      format(entity.share_of_voice, percent)]));
    const legend = data.entities.map((entity, index) => {
      const label = el("span", names[entity.key]);
      label.style.color = palette[index % palette.length];
      return label;
    });
    node("chart-legend").replaceChildren(...legend);
    const table = el("table");
    rows(table, ["Bucket (local time)", ...data.entities.map(entity => names[entity.key])], true);
    data.trend.forEach(point => rows(table, [new Date(point.start).toLocaleString(),
      ...data.entities.map(entity => format(trendValue(point, entity.key)))]));
    node("trend-table").replaceChildren(table);
    node("trend-range").textContent = new Date(data.start).toLocaleString() + " – " + new Date(data.end).toLocaleString();
    list("brand-tags", data.hashtags.map(item => `#${item.tag} · ${format(item.posts)} posts`), "No retained hashtags in this period.");
    list("phrases", data.emerging_phrases.map(item => `${item.phrase} · ${format(item.posts)} posts`), "No emerging phrases with comparable evidence.");
    const posts = data.posts.map(post => {
      const item = el("li");
      const link = el("a", "View on " + ({github:"GitHub", hackernews:"Hacker News"}[post.source] || "Bluesky"));
      const url = new URL(post.source_url);
      if (["https://bsky.app","https://github.com","https://news.ycombinator.com"].includes(url.origin) && !url.username && !url.password) link.href = url.href;
      link.target = "_blank";
      link.rel = "noopener noreferrer";
      item.append(el("small", `${new Date(post.occurred_at).toLocaleString()} · ${post.entities.map(key => names[key]).join(", ")}`),
        el("p", post.body), link);
      return item;
    });
    node("evidence").replaceChildren(...(posts.length ? posts : [el("li", "No retained supporting posts in this period.")]));
    const coverage = data.coverage;
    const warnings = [];
    if (coverage.source_status === "incomplete") warnings.push("Source coverage is incomplete or unverified for this period.");
    if (coverage.source_status === "live_observed") warnings.push("Live events were observed across this period. Late or missing events can change these counts.");
    if (coverage.source_status === "archive_scanned") warnings.push("The local archive was scanned for this period. Upstream completeness is unknown.");
    if (coverage.source_status === "mixed") warnings.push("Archive scans and live observations cover this period. Missing or late events can change these counts.");
    if (data.previous_coverage?.source_status === "incomplete" || data.previous_coverage?.aggregate_range_available === false)
      warnings.push("Previous period coverage is insufficient for growth comparisons.");
    if (!coverage.aggregate_range_available) warnings.push("Some hours are outside retained totals or include a partial hour without evidence.");
    if (coverage.evidence_available === false) warnings.push("Evidence expired. Use history for finalized statistics.");
    if (!coverage.exact_authors_available) warnings.push("Part of this period has aggregate-only history.");
    if (data.sampled) warnings.push("Hashtags and phrases use up to 500 recent supporting posts per period.");
    if (data.total_mentions === 0) warnings.push("No matches recorded for the selection.");
    status("report-status", warnings.join(" "), warnings.length ? "partial" : "");
    node("results").hidden = false;
    draw();
  }
  async function report({quiet = false} = {}) {
    if (busy && quiet) return;
    const id = ++requestId;
    const entities = [...node("entity-choices").querySelectorAll(":checked")].map(input => input.value);
    if (!detail || !entities.length) {
      node("results").hidden = true;
      status("report-status", "Select at least one tracked brand or product.");
      return;
    }
    busy = true;
    if (!quiet) status("report-status", "Loading comparison…");
    try {
      const result = await request(`/watchlists/${detail.id}/analytics`, "POST", {
        revision_id: config.id, entities, source: node("source").value || "all",
        start: new Date(node("start").value).toISOString(), end: new Date(node("end").value).toISOString(),
      });
      if (id === requestId) render(result);
    } catch (error) {
      if (id === requestId) {
        node("results").hidden = true;
        status("report-status", error.message, "error");
      }
    } finally {
      busy = false;
    }
  }
  function run(task, field = "report-status") {
    return task.catch(error => status(field, error.message, "error"));
  }
  function localTime(date) {
    return new Date(date.getTime() - date.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
  }
  const now = new Date();
  node("start").value = localTime(new Date(now.getTime() - 86400000));
  node("end").value = localTime(now);
  node("project").addEventListener("change", () => run(loadProject()));
  node("watchlist").addEventListener("change", () => run(loadWatchlist()));
  node("revision").addEventListener("change", () => run(loadRevision()));
  node("add-entity").addEventListener("click", () => addEntity());
  node("report-form").addEventListener("submit", event => { event.preventDefault(); void report(); });
  node("project-form").addEventListener("submit", event => {
    event.preventDefault();
    void run((async () => {
      const rename = event.submitter.value === "rename";
      const project = node("project").value;
      if (rename && !project) throw new Error("Select a project first.");
      const result = await request(rename ? "/projects/" + project : "/projects", rename ? "PUT" : "POST",
        {name: new FormData(event.target).get("name")});
      event.target.reset();
      await refresh(result.id);
      status("management-status", rename ? "Project renamed." : "Project created.");
    })(), "management-status");
  });
  node("watchlist-form").addEventListener("submit", event => {
    event.preventDefault();
    void run((async () => {
      const project = node("project").value;
      if (!project) throw new Error("Select or create a project first.");
      const body = {name: node("watchlist-name").value,
        entities: [...node("editor-entities").children].map(item => item.readEntity())};
      const editing = event.submitter.value === "edit";
      if (editing) body.expected_revision = detail.configuration.id;
      const result = await request(editing ? `/watchlists/${detail.id}` : `/projects/${project}/watchlists`,
        editing ? "PUT" : "POST", body);
      await refresh(project, result.id);
      status("management-status", editing ? "New revision saved." : "Watchlist created.");
    })(), "management-status");
  });
  window.addEventListener("resize", draw);
  // Reuse the shared SSE connection as a refresh clock after a successful comparison.
  const live = new EventSource("/api/events");
  let refreshedAt = 0;
  live.addEventListener("snapshot", () => {
    if (lastReport && !document.hidden && !node("results").hidden && Date.now() - refreshedAt > 15000) {
      refreshedAt = Date.now();
      void report({quiet: true});
    }
  });
  async function initial() {
    if (!window.accountReady) return refresh();
    const {me,prefs} = await window.accountReady;
    node("management").hidden = node("research").hidden = me.role === "viewer";
    node("start").value = localTime(new Date(now.getTime() - prefs.hours * 3600000));
    const args = new URLSearchParams(location.search);
    const source = args.get("source");
    node("source").value = ["all","bluesky","github","hackernews"].includes(source) ? source : prefs.source;
    const preferred = prefs.space === me.space ? prefs : {};
    await refresh(args.get("project") || preferred.project_id, args.get("watchlist") || preferred.watchlist_id);
    const revision=args.get("revision");
    if (detail?.revisions.some(r=>String(r.id)===revision)) {
      node("revision").value=revision;
      await loadRevision();
    }
  }
  void run(initial());
})();
