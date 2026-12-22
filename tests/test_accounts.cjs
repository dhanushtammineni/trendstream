const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");

class Element {
  constructor(text="",value="") {
    this.textContent=text;
    this.value=value;
    this.children=[];
    this.elements={timezone:{},hours:{},notifications:{}};
  }
  set innerHTML(_) { throw Error("Unsafe HTML"); }
  setAttribute() {}
  append(...nodes) { this.children.push(...nodes); }
  after(node) { this.next=node; }
  replaceChildren(...nodes) {
    this.children=this.options=nodes;
    this.value=nodes[0]?.value ?? "";
  }
  get selectedOptions() { return this.options.filter(x=>x.selected); }
  addEventListener(event,fn) { this[event]=fn; }
  querySelector() { return this; }
}
function browser() {
  const nodes={};
  const id=k=>nodes[k]??=new Element();
  const window={Headers,URLSearchParams,Option:Element,setInterval(){},addEventListener(){},
    FormData:class { constructor(form) { return Object.entries(form.values); } },
    location:{replace(path){this.path=path;},reload(){this.reloaded=true;}},
    document:{getElementById:id,querySelector:id,createElement:()=>new Element()}};
  window.window=window;
  const run=name=>vm.runInNewContext(fs.readFileSync("dashboard/static/"+name+".js","utf8"),window);
  return {window,id,run};
}
const tick=()=>new Promise(resolve=>setImmediate(resolve));

test("Login clears password and sends guarded requests",async()=>{
  const {window,id,run}=browser();
  window.fetch=async(path,opts)=>{
    assert.equal(path,"/api/auth/login");
    assert.equal(opts.headers["X-TrendStream"],"1");
    return {ok:true};
  };
  run("login");
  id("password").value="fixture";
  await id("login-form").submit({preventDefault(){}});
  assert.equal(id("password").value,"");
  assert.equal(window.location.path,"/intelligence");
});

test("Workspace selection is bound to the active session",async()=>{
  const {window,id,run}=browser();
  const calls=[];
  window.fetch=async(path,opts)=>{
    calls.push([path,opts]);
    return {ok:true,json:async()=>path==="/api/workspaces"?[{id:"a"},{id:"b"}]:{space:"a"}};
  };
  run("session");
  await window.accountReady;
  const picker=id("header").next.children[1];
  picker.value="b";
  await picker.change();
  const [path,opts]=calls.at(-1);
  assert.equal(path,"/api/workspaces/b/select");
  assert.equal(opts.headers.get("X-Workspace"),"a");
  assert.equal(opts.headers.get("X-TrendStream"),"1");
  assert.ok(window.location.reloaded);
});

test("Inbox and history render text, rule forms pin scope and revision",async()=>{
  const {window,id,run}=browser();
  window.accountReady={me:{role:"editor",space:"a"},prefs:{timezone:"UTC"}};
  const writes={};
  const question="<img src=x onerror=alert(1)>";
  window.accountAPI=async(path,method,data)=>{
    if(method) writes[path]=data;
    if(path==="intelligence/projects") return [{id:2,watchlists:[{id:3}]}];
    if(path==="intelligence/watchlists/3") return {configuration:{id:4,entities:[{key:"rail"}]}};
    if(path.startsWith("notifications?")) return {unread:1,items:[{id:7,created_at:1}]};
    if(path.startsWith("reports?")) return [{query:{question,entities:[],start:1,end:2},created_at:3}];
    return [];
  };
  run("account");
  await tick();
  assert.equal(id("account-status").textContent,"Up to date");
  assert.equal(id("reports").children[0].children[0].textContent,question);
  await id("notices").children[0].children.at(-1).onclick();
  assert.ok("notifications/7/read" in writes);
  for(const name of ["alert","schedule"]) {
    const target=id(name);
    target.values=name==="alert"?{metric:"volume",subject:"rail",coverage:"90"}:{cadence:"daily"};
    target.submit({target,preventDefault(){}});
    await tick();
    const body=writes[name+"s"];
    assert.equal(body.revision_id,4);
    assert.equal(body.watchlist_id,3);
    assert.equal(body.entities[0],"rail");
  }
  assert.equal(writes.alerts.coverage,0.9);
});
