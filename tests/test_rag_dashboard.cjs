"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const test = require("node:test");
const vm = require("node:vm");

class Element {
  constructor(tag) {
    this.tag = tag;
    this.children = [];
    this.dataset = {};
    this.handlers = {};
    this.textContent = "";
    this.value = "";
    this.disabled = false;
  }
  append(...items) { this.children.push(...items); }
  replaceChildren(...items) { this.children = items; }
  querySelector() { return this.button ??= new Element("button"); }
  addEventListener(name, callback) { this.handlers[name] = callback; }
  setAttribute() {}
}

const tick = () => new Promise(resolve => setImmediate(resolve));
const path = require("node:path").join(__dirname, "../dashboard/static/semantic.js");
const timestamp = "2025-01-01T16:00:00Z";
const html = '<img src=x onerror=alert(1)>';

test("Ask and topic summary preserve literal output and only link allowed sources", async () => {
  const calls = [];
  const nodes = new Map();
  const byId = id => {
    if (!nodes.has(id)) nodes.set(id, new Element(id));
    return nodes.get(id);
  };
  let status = "answered";
  let complete;
  const generation = () => ({
    status,
    reason: status === "unavailable" ? "provider_not_configured" : null,
    claims: status === "answered" ? [{ text: html, source_ids: ["S1", "S2"] }] : [],
    sources: [
      { source_id: "S1", url: "https://bsky.app/profile/did:plc:example/post/record", post_text: html,
        occurred_at: timestamp, similarity: null },
      { source_id: "S2", url: "javascript:alert(1)", post_text: "Some post", occurred_at: timestamp },
    ],
  });
  vm.runInNewContext(fs.readFileSync(path, "utf8"), {
    URL,
    document: { getElementById: byId, createElement: tag => new Element(tag) },
    window: { setInterval() {} },
    async fetch(url, options) {
      calls.push([url, options]);
      if (url === "/api/topics") {
        return { ok: true, json: async () => ({
          run_id: 7, sample_count: 5, noise_count: 0, window_start: "2025-01-01T15:00:00Z",
          window_end: timestamp, created_at: timestamp,
          topics: [{ cluster_index: 2, label: "rail", member_count: 5, representatives: [] }],
        }) };
      }
      return new Promise(resolve => { complete = () => resolve({ ok: true, json: async () => generation() }); });
    },
  });
  await tick();
  const topic = byId("topic-results").children[0];
  assert.equal(topic.children[0].textContent, "rail");
  const submit = () => byId("ask-form").handlers.submit({ preventDefault() {} });
  byId("ask-question").value = "Where do trains depart?";
  submit();
  assert.equal(calls.at(-1)[0], "/api/ask");
  assert.equal(JSON.parse(calls.at(-1)[1].body).question, byId("ask-question").value);
  assert.match(byId("ask-status").textContent, /Analyzing/);
  complete();
  await tick();
  const [claim, posts] = byId("ask-results").children;
  assert.equal(claim.textContent, html);
  assert.equal(claim.children[1].tag, "a");
  assert.equal(claim.children[1].rel, "noopener noreferrer");
  assert.equal(claim.children[3].tag, "span");
  assert.equal(posts.children[0].children[1].textContent, html);
  assert.match(posts.children[0].children[2].textContent, /2025/);

  status = "insufficient_evidence";
  submit();
  complete();
  await tick();
  assert.match(byId("ask-status").textContent, /insufficient evidence/);

  status = "unavailable";
  topic.children.find(child => child.tag === "button").handlers.click();
  assert.equal(calls.at(-1)[0], "/api/topics/7/2/summary");
  complete();
  await tick();
  assert.match(topic.children.find(child => child.dataset.error === "true").textContent, /not configured/);
  assert.equal(topic.children[0].textContent, "rail");
});
