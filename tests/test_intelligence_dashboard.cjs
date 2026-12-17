"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");

class Element {
  constructor(tag) {
    Object.assign(this, {tag, children: [], handlers: {}, style: {}, dataset: {}, value: ""});
  }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) {
    this.children = children;
    if (children[0]?.tag === "option") this.value = children[0].value;
  }
  addEventListener(name, handler) { this.handlers[name] = handler; }
  querySelectorAll() { return this.children.flatMap(label => label.children.filter(child => child.checked)); }
  getContext() {
    return Object.fromEntries(["scale", "fillText", "beginPath", "moveTo", "lineTo", "stroke", "setLineDash",
      "fillRect"].map(method => [method, () => {}]));
  }
}

const tick = () => new Promise(resolve => setImmediate(resolve));
const script = fs.readFileSync(path.join(__dirname, "../dashboard/static/intelligence.js"), "utf8");
const timestamp = "2026-12-13T15:00:00Z";
const literal = '<img src=x onerror="alert(1)">';

test("comparison distinguishes uncovered buckets, validates links and handles API errors", async () => {
  const nodes = new Map();
  const byId = id => {
    if (!nodes.has(id)) nodes.set(id, new Element(id));
    return nodes.get(id);
  };
  const coverage = {source_status: "incomplete", aggregate_range_available: false, exact_authors_available: false};
  const config = {id: 7, entities: [{key: "openai", name: "OpenAI", rules: []}]};
  let failed = false;
  let submitted;
  vm.runInNewContext(script, {
    URL, AbortSignal,
    document: {getElementById: byId, createElement: tag => new Element(tag), createTextNode: text => text},
    window: {addEventListener() {}},
    EventSource: class { addEventListener() {} },
    async fetch(url, options) {
      if (url.endsWith("/projects")) {
        return {ok: true, json: async () => [{id: 1, name: "AI", watchlists: [{id: 3, name: "Providers"}]}]};
      }
      if (url.endsWith("/watchlists/3")) {
        return {ok: true, json: async () => ({
          id: 3, name: "Providers", configuration: config, revisions: [{id: 7, effective_at: timestamp}],
        })};
      }
      submitted = JSON.parse(options.body);
      if (failed) return {ok: false, json: async () => ({detail: "Intelligence database unavailable"})};
      return {ok: true, json: async () => ({
        total_mentions: 1, unique_authors: null, start: timestamp, end: timestamp,
        coverage, entities: [{key: "openai", mentions: 1, unique_authors: null, share_of_voice: 1}],
        trend: [{start: timestamp, counts: {openai: 0}, coverage}], hashtags: [], emerging_phrases: [],
        posts: [
          {body: literal, occurred_at: timestamp, entities: ["openai"], source_url: "https://bsky.app/profile/test/post/1"},
          {body: "Unsafe link", occurred_at: timestamp, entities: ["openai"], source_url: "javascript:alert(1)"},
        ],
      })};
    },
  });
  await tick();
  assert.deepEqual(submitted.entities, ["openai"]);
  assert.equal(submitted.revision_id, 7);
  assert.equal(byId("report-status").dataset.state, "partial");
  assert.equal(byId("authors").textContent, "Unavailable");
  assert.equal(byId("trend-table").children[0].children[1].children[1].textContent, "Unavailable");
  const [safe, blocked] = byId("evidence").children;
  assert.equal(safe.children[1].textContent, literal);
  assert.equal(safe.children[2].rel, "noopener noreferrer");
  assert.equal(blocked.children[2].href, undefined);
  failed = true;
  byId("report-form").handlers.submit({preventDefault() {}});
  await tick();
  assert.equal(byId("results").hidden, true);
  assert.match(byId("report-status").textContent, /database unavailable/);
});

test("Intelligence frontend uses clean UTF-8 punctuation", () => {
  for (const ext of ["html", "js", "css"]) {
    const bytes = fs.readFileSync(path.join(__dirname, "../dashboard/static/intelligence." + ext));
    assert.doesNotMatch(new TextDecoder("utf-8", {fatal: true}).decode(bytes), /[ÃÂ�]|â[†€]/u);
  }
  assert.match(script, /Loading comparison…/);
});
