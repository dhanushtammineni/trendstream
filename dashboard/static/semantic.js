"use strict";

(() => {
  const byId = id => document.getElementById(id);
  const form = byId("semantic-form");
  const submit = form.querySelector("button");
  const searchStatus = byId("semantic-status");
  const searchResults = byId("semantic-results");
  const topicStatus = byId("topics-status");
  const topics = byId("topic-results");
  const refresh = byId("topics-refresh");
  const date = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });
  const number = new Intl.NumberFormat();
  const similarity = new Intl.NumberFormat(undefined, { minimumFractionDigits: 3, maximumFractionDigits: 3 });

  function element(tag, text, className) {
    const node = document.createElement(tag);
    if (text !== undefined) node.textContent = text;
    if (className) node.className = className;
    return node;
  }

  function report(node, text, error = false) {
    node.textContent = text;
    node.dataset.error = String(error);
  }

  async function request(url, options) {
    const response = await fetch(url, options);
    if (response.ok) return response.json();
    const error = await response.json().catch(() => null);
    throw new Error(typeof error?.detail === "string" ? error.detail : "The service could not complete the request.");
  }

  function renderPost(node, post, score) {
    node.append(element("p", post.post_text, "post-text"));
    const timestamp = date.format(new Date(post.occurred_at));
    const meta = score === undefined ? timestamp : `Cosine similarity ${similarity.format(score)} · ${timestamp}`;
    node.append(element("p", meta, "post-meta"));
    if (post.source_url) node.append(sourceLink({url: post.source_url, source_id: post.event_id.split(":")[0]}));
  }

  function sourceLink(source) {
    if (!source.url) return element("span", source.source_id);
    let url;
    try {
      url = new URL(source.url);
    } catch {
      return element("span", source.source_id);
    }
    if (url.username || url.password || (!["https://github.com", "https://news.ycombinator.com"].includes(url.origin) && (url.origin !== "https://bsky.app" ||
        !/^\/profile\/did:[^/]+\/post\/[^/]+$/.test(url.pathname)))) {
      return element("span", source.source_id);
    }
    const link = element("a", source.source_id);
    link.href = url.href;
    link.target = "_blank";
    link.rel = "noopener noreferrer";
    return link;
  }

  function renderAnswer(result, status, output) {
    const messages = {
      answered: "Answer based on sampled posts.",
      insufficient_evidence: "The sampled posts contain insufficient evidence.",
      unavailable: result.reason === "provider_not_configured"
        ? "AI provider is not configured." : "AI provider is temporarily unavailable.",
      invalid_generation: "The AI response could not be validated.",
    };
    report(status, messages[result.status], ["unavailable", "invalid_generation"].includes(result.status));
    const sources = new Map(result.sources.map(source => [source.source_id, source]));
    for (const claim of result.claims) {
      const line = element("p", claim.text);
      for (const id of claim.source_ids) {
        if (sources.has(id)) line.append(" ", sourceLink(sources.get(id)));
      }
      output.append(line);
    }
    if (result.sources.length) {
      const posts = element("ul", undefined, "topic-posts");
      for (const source of result.sources) {
        const item = element("li");
        item.append(sourceLink(source));
        renderPost(item, source, source.similarity ?? undefined);
        posts.append(item);
      }
      output.append(posts);
    }
  }

  async function runAnswer(button, status, output, url, body) {
    if (button.disabled) return;
    button.disabled = true;
    output.replaceChildren();
    report(status, "Analyzing posts…");
    try {
      const options = { method: "POST" };
      if (body) {
        options.headers = { "Content-Type": "application/json" };
        options.body = JSON.stringify(body);
      }
      renderAnswer(await request(url, options), status, output);
    } catch (error) {
      report(status, error.message, true);
    } finally {
      button.disabled = false;
    }
  }

  const askForm = byId("ask-form");
  askForm.addEventListener("submit", event => {
    event.preventDefault();
    const status = byId("ask-status");
    const body = { source: byId('live-source')?.value || 'all', question: byId("ask-question").value.trim() };
    const start = byId("ask-start").value;
    const end = byId("ask-end").value;
    if (!body.question || (start && end && new Date(start) >= new Date(end))) {
      report(status, "Enter a question and check the time range.", true);
      return;
    }
    if (start) body.start = new Date(start).toISOString();
    if (end) body.end = new Date(end).toISOString();
    void runAnswer(askForm.querySelector("button"), status, byId("ask-results"), "/api/ask", body);
  });

  let renderedRun;

  form.addEventListener("submit", async event => {
    event.preventDefault();
    if (submit.disabled) return;
    const q = byId("semantic-query").value.trim();
    if (!q) {
      report(searchStatus, "Enter a search query.", true);
      return;
    }
    const body = { source: byId('live-source')?.value || 'all', query: q, top_k: Number(byId("semantic-limit").value) };
    const hours = byId("semantic-range").value;
    if (hours) body.start = new Date(Date.now() - Number(hours) * 3600000).toISOString();
    submit.disabled = true;
    searchResults.replaceChildren();
    report(searchStatus, "Searching public posts…");
    try {
      const result = await request("/api/search", {
        method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body),
      });
      searchResults.replaceChildren(...result.matches.map(post => {
        const item = element("li", undefined, "semantic-result");
        renderPost(item, post, post.similarity);
        return item;
      }));
      report(searchStatus, result.evidence_status === "expired" ? "Evidence expired. Use finalized history." : result.matches.length
        ? `${number.format(result.matches.length)} matching posts` : "No embedded posts in this range.");
    } catch (error) {
      report(searchStatus, error.message, true);
    } finally {
      submit.disabled = false;
    }
  });

  async function loadTopics() {
    if (refresh.disabled) return;
    refresh.disabled = true;
    report(topicStatus, "Loading recent topics…");
    try {
      const run = await request("/api/topics");
      if (!run) {
        renderedRun = undefined;
        topics.replaceChildren();
        report(topicStatus, "Waiting for the first topic discovery run.");
        return;
      }
      const window = date.formatRange(new Date(run.window_start), new Date(run.window_end));
      const sample = `${window} · ${number.format(run.sample_count)} sampled · Run at ${date.format(new Date(run.created_at))}`;
      if (!run.topics.length) {
        renderedRun = undefined;
        topics.replaceChildren();
        const messages = {
          empty: "No embedded posts in this window.",
          insufficient_samples: "Waiting for more posts to discover topics.",
          complete: "No topics met the clustering threshold.",
        };
        report(topicStatus, `${messages[run.status]} ${sample}`);
        return;
      }
      report(topicStatus, `${sample} · ${number.format(run.noise_count)} unassigned`);
      if (renderedRun === run.run_id) return;
      renderedRun = run.run_id;
      topics.replaceChildren(...run.topics.map(topic => {
        const card = element("article", undefined, "semantic-result");
        const count = `${number.format(topic.member_count)} posts`;
        const share = element("progress");
        share.max = run.sample_count;
        share.value = topic.member_count;
        share.setAttribute("aria-label", `${count} in ${topic.label}`);
        const posts = element("ul", undefined, "topic-posts");
        for (const post of topic.representatives) {
          const item = element("li");
          renderPost(item, post);
          posts.append(item);
        }
        const summarize = element("button", "Generate summary");
        const status = element("p", undefined, "semantic-status");
        status.setAttribute("role", "status");
        const output = element("div");
        summarize.addEventListener("click", () => runAnswer(
          summarize, status, output, `/api/topics/${run.run_id}/${topic.cluster_index}/summary`,
        ));
        card.append(element("h3", topic.label), element("p", count, "post-meta"), share,
          summarize, status, output, posts);
        return card;
      }));
    } catch (error) {
      renderedRun = undefined;
      topics.replaceChildren();
      report(topicStatus, error.message, true);
    } finally {
      refresh.disabled = false;
    }
  }

  refresh.addEventListener("click", loadTopics);
  window.setInterval(() => { if (!document.hidden) loadTopics(); }, 60000);
  loadTopics();
})();
