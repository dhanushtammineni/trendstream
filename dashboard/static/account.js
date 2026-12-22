(() => {
  const id = name => document.getElementById(name);
  const api = window.accountAPI;
  const status = (message,error=false) => {
    id("account-status").textContent = message;
    id("account-status").className = error ? "error" : "";
  };
  const el = (tag,text) => Object.assign(document.createElement(tag),{textContent:text});
  const action = async task => {
    status("Working…");
    try { await task(); status("Up to date"); }
    catch (e) { status(e.message || "Unable to load this section.",true); }
  };
  const button = (label,task) => {
    const b=el("button",label);
    b.onclick=()=>action(async()=>{ b.disabled=true; try { await task(); } finally { b.disabled=false; } });
    return b;
  };
  const fill=(node,items,choice) => {
    node.replaceChildren(...items.map(([k,v])=>new Option(v,k)));
    if (items.some(([k])=>String(k)===String(choice))) node.value=choice;
  };
  const list=(key,items,render,append=false) => {
    if (!append) id(key).replaceChildren();
    if (!items.length && !append) id(key).append(el("p","No entries yet."));
    for(const item of items) {
      const row=document.createElement("article");
      render(row,item);
      id(key).append(row);
    }
  };
  const submit=(key,fn) => id(key).addEventListener("submit",event=>{
    event.preventDefault();
    const data=Object.fromEntries(new FormData(event.target));
    const trigger=event.submitter || event.target.querySelector('button');
    void action(async()=>{trigger.disabled=true;
      try { await fn(data); } finally { trigger.disabled=false; }
    });
  });
  let me,prefs,projects,revision,lastNotice,lastReport;
  const date=t=>t ? new Date(t).toLocaleString(undefined,{timeZone:prefs.timezone,timeZoneName:"short"}) : "Pending";
  const editable=()=>me.role!=="viewer";
  const names = ["all","bluesky","hackernews","github"];
  const filter=()=>({project_id:Number(id("project").value),watchlist_id:Number(id("watchlist").value),source:id("source").value});
  function link(row,scope) {
    const a=el("a","Watchlist and anomalies");
    a.href="/intelligence?"+new URLSearchParams({project:scope.project_id,watchlist:scope.watchlist_id,
      revision:scope.revision_id,source:scope.source});
    row.append(a);
  }
  async function loadWatchlist() {
    const wid=id("watchlist").value;
    revision=null;
    const config=wid ? (await api("intelligence/watchlists/"+wid)).configuration : null;
    if (id("watchlist").value!==wid) return;
    revision=config;
    const options=(revision?.entities||[]).map(e=>[e.key,e.name]);
    fill(id("subject"),options);
    fill(id("selected"),options);
    for (const option of id("selected").options) option.selected=true;
    for (const name of ["alert","schedule"]) id(name).querySelector("button").disabled=!revision;
  }
  async function loadProject(wid) {
    const project=projects.find(p=>p.id===Number(id("project").value));
    fill(id("watchlist"),(project?.watchlists||[]).map(w=>[w.id,w.name]),wid);
    await loadWatchlist();
  }
  async function rules(kind) {
    list(kind+"s",await api("rules/"+kind),(row,r)=>{
      const c=r.config;
      const description=kind==="alert" ? [c.metric,c.operator,c.threshold,"over",c.hours,"h"].join(" ") :
        [c.cadence,c.clock,c.timezone].join(" ");
      row.append(el("strong","#"+r.id+" · "+description+" · "+c.entities.join(", ")),
        el("p",[c.source,"v"+r.version,r.enabled ? "Next "+date(r.due) : "Disabled",
          r.last_status||"No runs",r.last_at ? date(r.last_at) : ""].join(" · ")));
      link(row,c);
      if (editable()) {
        row.append(button(r.enabled?"Disable":"Enable",async()=>{
          await api(kind+"s/"+r.id,"PUT",{...c,enabled:!r.enabled}); await rules(kind);
        }));
        if (kind==="schedule" && r.enabled) row.append(button("Run now",async()=>{
          await api("schedules/"+r.id+"/run","POST"); await runs();
        }));
      }
    });
  }
  async function runs() {
    list("runs",await api("executions"),(row,j)=>{
      row.append(el("p","Schedule #"+j.rule_id+" · "+date(j.scheduled_for)+" · "+j.state+" · attempts "+j.attempts));
      if(j.report_id) row.append(button("Open report",()=>open(j.report_id)));
    });
  }
  function occurrence(row,data) {
    row.append(el("strong",data.evidence.subject+" · "+data.rule.metric+" · "+data.measurement),
      el("p",date(data.start)+" – "+date(data.end)+" · "+data.rule.source+" · coverage "+Math.round(data.coverage*100)+"%"));
    link(row,data.rule);
  }
  async function inbox(older=false) {
    const response=await api("notifications?limit=10"+(older?"&before="+lastNotice:""));
    lastNotice=response.items.at(-1)?.id;
    id("more").hidden=response.items.length<10;
    id("read-all").textContent="Mark all read ("+response.unread+")";
    list("notices",response.items,(row,item)=>{
      row.append(el("p",date(item.created_at)+(item.read_at?" · Read":" · New")));
      if(item.report_id) row.append(button("Open scheduled report",()=>open(item.report_id)));
      if(item.data) occurrence(row,item.data);
      if(!item.read_at) row.append(button("Mark read",async()=>{
        await api("notifications/"+item.id+"/read","POST"); await inbox();
      }));
    },older);
    list("occurrences",await api("occurrences?limit=10"),(row,item)=>occurrence(row,item.data));
  }
  async function history(older=false) {
    const params=new URLSearchParams({limit:"10"});
    if(older) params.set("before",lastReport);
    if(id("filter-project").value) params.set("project",id("filter-project").value);
    if(id("filter-status").value) params.set("status",id("filter-status").value);
    if(id("since").value) params.set("since",id("since").value+"T00:00:00Z");
    const items=await api("reports?"+params);
    lastReport=items.at(-1)?.id;
    id("older").hidden=items.length<10;
    list("reports",items,(row,item)=>{
      const q=item.query;
      row.append(el("strong",q.question),el("p",[date(item.created_at),item.status,item.generation].join(" · ")),
        el("p",[q.source,q.entities.join(", "),date(q.start),date(q.end)].join(" · ")),
        button("Open",()=>open(item.id)));
      if (editable()) row.append(button("Run same scope",async()=>{
        await api("research","POST",q);await history();
      }),button("Delete saved report",async()=>{
        if(!confirm("Delete this saved report?")) return;
        await api("reports/"+item.id,"DELETE");
        id("detail").replaceChildren();await history();
      }));
    },older);
  }
  async function open(rid) {
    const item=await api("reports/"+rid),report=item.report,node=id("detail");
    node.replaceChildren(el("h3",item.query.question),el("p",item.status+" · "+item.generation),el("p",report.summary));
    for(const f of report.findings) {
      const ref=el("a"," ["+f.citation+"]");
      ref.href="#saved-"+f.citation;
      const p=el("p",f.statement); p.append(ref); node.append(p);
    }
    node.append(el("p",report.conclusion),el("p",report.limitations.join(" ")));
    for(const e of report.evidence) {
      const p=el("p",[e.id,e.metric,e.source,...e.entities,date(e.start),date(e.end),JSON.stringify(e.values)].join(" · "));
      p.id="saved-"+e.id; node.append(p);
    }
    node.scrollIntoView();node.scrollTop=0;
  }
  async function members() {
    list("members",await api("members"),(row,m)=>{
      row.append(el("p",m.login+" · "+m.role),button("Remove",async()=>{
        if(confirm("Remove membership?")) { await api("members/"+m.uid,"DELETE"); await members(); }
      }));
    });
  }
  async function refresh() {
    await Promise.all([inbox(),rules("alert"),rules("schedule"),runs(),history()]);
  }
  void action(async()=>{
    ({me,prefs}=await window.accountReady);
    projects=await api("intelligence/projects");
    id("admin").hidden=me.role!=="owner";
    id("alert").hidden=id("schedule").hidden=!editable();
    const opts=projects.map(p=>[p.id,p.name]);
    fill(id("project"),opts,prefs.space===me.space ? prefs.project_id : null);
    fill(id("filter-project"),[["","All projects"],...opts]);
    fill(id("filter-status"),["","complete","partial","insufficient_evidence","clarification_required","provider_unavailable","error"].map(k=>[k,k||"All statuses"]));
    fill(id("source"),names.map(k=>[k,k]),prefs.source);
    fill(id("weekday"),["Monday","Tuesday","Wednesday","Thursday","Friday","Saturday","Sunday"].map((d,i)=>[i,d]));
    id("schedule").elements.timezone.value=prefs.timezone;
    id("project").onchange=()=>action(()=>loadProject());
    id("watchlist").onchange=()=>action(loadWatchlist);
    await loadProject(prefs.space===me.space ? prefs.watchlist_id : null);
    const form=id("preferences").elements;
    form.hours.value=prefs.hours;form.timezone.value=prefs.timezone;form.notifications.checked=prefs.notifications;
    submit("preferences",async data=>{
      const f=filter();
      prefs=await api("preferences","PUT",{...data,space:me.space,source:f.source,
        project_id:f.project_id||null,watchlist_id:f.watchlist_id||null,notifications:form.notifications.checked});
      await refresh();
    });
    submit("space",async data=>{
      const created=await api("workspaces","POST",data);
      await api("workspaces/"+created.id+"/select","POST");location.reload();
    });
    submit("member",async data=>{await api("members","PUT",data);await members();});
    submit("password",async data=>{
      try { await api("auth/password","POST",data);location.replace("/login"); }
      finally { id("password").reset(); }
    });
    submit("alert",async data=>{
      const subject=id("subject").value;
      const entities=[subject,...(data.metric==="share_change" ? revision.entities.map(e=>e.key).filter(k=>k!==subject):[])];
      await api("alerts","POST",{...filter(),revision_id:revision.id,entities,...data,coverage:Number(data.coverage)/100});
      await rules("alert");
    });
    submit("schedule",async data=>{
      await api("schedules","POST",{...filter(),revision_id:revision.id,
        entities:[...id("selected").selectedOptions].map(o=>o.value),...data});
      await rules("schedule");
    });
    submit("filters",()=>history());
    id("older").onclick=()=>action(()=>history(true));
    id("refresh").onclick=()=>action(refresh);
    id("more").onclick=()=>action(()=>inbox(true));
    id("read-all").onclick=()=>action(async()=>{await api("notifications/read","POST");await inbox();});
    if(me.role==="owner") await members();
    await refresh();
    if(!projects.length) status("Create a project and watchlist in Intelligence to configure rules.");
  });
})();
