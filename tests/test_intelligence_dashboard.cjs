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
const base = fs.readFileSync(path.join(__dirname, "../dashboard/static/intelligence.js"), "utf8");
const hook = 'node("results").hidden = false;';
const script = base.replace(hook, hook + "\n" + fs.readFileSync(path.join(__dirname, "../intelligence/signals.js"), "utf8"));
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
  let failed = false, state = "classified";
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
      if (url.endsWith("/anomalies") && state !== "classified")
        return {ok: true, json: async () => []};
      if (url.endsWith("/anomalies")) return {ok: true, json: async () => [{
        entity_key: "openai", kind: "negative_spike", hour_start: timestamp, observed: .7, baseline: .1,
        severity: 6, evidence: ["javascript:alert(1)", "https://bsky.app/profile/test/post/1"],
      }]};
      const sentiment = {counts: {positive: 1, negative: 0, neutral: 0},
        shares: {positive: 1, negative: 0, neutral: 0}, classified: 1, unavailable: 0, net: 1, coverage: 1};
      if (state !== "classified") Object.assign(sentiment, {
        classified: 0, unavailable: state === "empty" ? 0 : 1, net: null,
        coverage: state === "empty" ? null : 0, counts: {positive: 0, neutral: 0, negative: 0},
        shares: {positive: null, neutral: null, negative: null},
      });
      submitted = JSON.parse(options.body);
      if (failed) return {ok: false, json: async () => ({detail: "Intelligence database unavailable"})};
      return {ok: true, json: async () => ({
        total_mentions: state === "empty" ? 0 : 1, unique_authors: null, start: timestamp, end: timestamp,
        coverage, sentiment, revision_id: 7, entities: [{sentiment, previous_sentiment: sentiment, key: "openai", mentions: 1, unique_authors: null, share_of_voice: 1}],
        trend: [{start: timestamp, counts: {openai: 0}, sentiment: {openai: sentiment}, coverage}], hashtags: [], emerging_phrases: [],
        posts: state === "empty" ? [] : [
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
  const panel = byId("signals");
  assert.equal(panel.children[2].children[0].children[1].textContent, "100%");
  const history = panel.children.find(child => child.tag === "details");
  assert.match(history.children[0].textContent, /Sentiment trends/);
  assert.equal(history.children[3].children[0].children.length, 0); // incomplete history leaves a gap
  const anomaly = panel.children.at(-1).children[0];
  assert.match(anomaly.textContent, /negative spike/);
  assert.equal(anomaly.children.length, 1);
  assert.equal(anomaly.children[0].rel, "noopener noreferrer");
  const [safe, blocked] = byId("evidence").children;
  assert.equal(safe.children[1].textContent, literal);
  assert.equal(safe.children[2].rel, "noopener noreferrer");
  assert.equal(blocked.children[2].href, undefined);
  assert.equal(panel.children[3].children.length, 3); // distribution segments
  const textOf = el => [el.textContent, ...el.children.map(textOf)].join(" ");
  assert.match(textOf(panel), /Insufficient data/);
  for (const mode of ["empty", "unavailable"]) {
    state = mode;
    byId("report-form").handlers.submit({preventDefault() {}});
    assert.match(byId("report-status").textContent, /Loading comparison/);
    await tick();
    assert.match(textOf(panel), mode === "empty" ? /No matching conversations/ : /No attributable classifications/);
    assert.match(textOf(panel), /No recorded deviations/);
    assert.equal(panel.children[2].children[0].children[1].textContent, "Unavailable");
  }
  byId("source").value = "github";
  byId("report-form").handlers.submit({preventDefault() {}});
  await tick();
  assert.equal(submitted.source, "github");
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

test("history sends UTC source and revision, reports gaps and failures", async () => {
  const nodes = new Map();
  function get(id) {
    if (!nodes.has(id)) nodes.set(id, new Element(id));
    return nodes.get(id);
  }
  const form = get("history-form");
  form.elements = {start:{},end:{}};
  get("revision").value = "12";
  let last, fail = false;
  vm.runInNewContext(fs.readFileSync(path.join(__dirname,"../dashboard/static/history.js"),"utf8"), {
    document:{getElementById:get}, URLSearchParams, AbortSignal, setInterval() {},
    FormData: class { constructor() { return [["source","github"],["grain","day"],
      ["start","2026-02-01"],["end","2026-02-02"]]; } },
    fetch:async url => {
      last = url;
      return {ok:!fail,json:async()=>({sources:[],rows:[],revision:12})};
    }
  });
  await tick();
  assert.match(get("activity-status").textContent,/GitHub unavailable/);
  await form.handlers.submit({preventDefault(){}});
  const params = new URL(last,"http://localhost").searchParams;
  assert.equal(params.get("revision"),"12");
  assert.equal(params.get("source"),"github");
  assert.equal(params.get("end"),"2026-02-02T00:00:00Z");
  assert.match(get("history-status").textContent,/No finalized/);
  fail = true;
  await form.handlers.submit({preventDefault(){}});
  assert.match(get("history-status").textContent,/unavailable/);
});
