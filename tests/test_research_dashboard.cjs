"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const test = require("node:test");
const vm = require("node:vm");
const script = fs.readFileSync("dashboard/static/research.js","utf8");

class Node {
  constructor() { this.children=[]; this.dataset={}; this.value="1"; }
  addEventListener(name, handler) { this[name]=handler; }
  querySelectorAll() { return [{value:"rail"}]; }
  append(...items) { this.children.push(...items); }
  replaceChildren() { this.children=[]; }
  set innerHTML(value) { throw new Error("Unsafe HTML"); }
}
function setup(fetch) {
  const nodes = {};
  const byId = key => nodes[key] ||= new Node();
  vm.runInNewContext(script,{document:{getElementById:byId, createElement:()=>new Node()},fetch,AbortController});
  byId("start").value="2025-01-01T00:00";
  byId("end").value="2025-01-02T00:00";
  byId("research-question").value="Show mentions";
  return {byId,submit:()=>byId("research-form").submit({preventDefault(){}})};
}
for (const status of ["complete","partial","insufficient_evidence","provider_unavailable"]) {
  test("Research loading and "+status, async () => {
    const literal="<img onerror=alert(1)>";
    const {byId,submit}=setup(async (url, options)=>{
      assert.equal(url,"/api/research");
      assert.deepEqual(JSON.parse(options.body).entities,["rail"]);
      return {json:async()=>({status,question:"Show mentions",summary:"Summary",
        findings:[{statement:"Three",section:"activity",citation:"E1"}],
        evidence:[{id:"E1",kind:"text",metric:"post",entities:["rail"],values:{excerpt:literal},
          url:"javascript:alert(1)"}],execution:{steps:["activity"],elapsed_ms:1},
        limitations:["Unknown coverage"],conclusion:"Observed only"})};
    });
    const pending=submit();
    assert.equal(byId("research-status").dataset.state,"loading");
    await pending;
    assert.equal(byId("research-status").textContent,status.replaceAll("_"," "));
    const content=JSON.stringify(byId("research-output"));
    assert.ok(content.includes(literal));
    assert.ok(content.includes("#research-ref-1"));
    assert.ok(!content.includes("javascript:"));
    assert.equal(byId("research-run").disabled,false);
  });
}
test("Research service error", async()=>{
  const {byId,submit}=setup(async()=>{throw new Error("internal exception");});
  await submit();
  assert.equal(byId("research-status").textContent,"Research unavailable.");
});
test("Research cancellation",async()=>{
  const {byId,submit}=setup((_,opts)=>new Promise((resolve,reject)=>opts.signal.addEventListener("abort",()=>reject())));
  const pending=submit();
  byId("research-cancel").click();
  await pending;
  assert.equal(byId("research-status").textContent,"Research cancelled.");
});
