(() => {
  const send = window.fetch.bind(window);
  const ready = send("/api/auth/me", {cache:"no-store"}).then(async response => {
    if (!response.ok) { location.replace("/login"); throw new Error("Sign in required"); }
    return response.json();
  });
  // Restrict the guard and active workspace header to our own API.
  window.fetch = async (url, options = {}) => {
    if (typeof url !== "string" || !url.startsWith("/api/")) return send(url, options);
    const me = await ready;
    const headers = new Headers(options.headers);
    headers.set("X-Workspace", me.space);
    if (options.method && options.method !== "GET") headers.set("X-TrendStream", "1");
    const result = await send(url, {...options, headers, cache:"no-store"});
    if (result.status === 401 && url !== "/api/auth/password") location.replace("/login");
    if (result.status === 409 && result.clone) {
      const problem = await result.clone().json();
      if (problem.detail?.startsWith("Workspace changed")) location.reload();
    }
    return result;
  };
  async function api(path, method = "GET", data = {}) {
    const response = await fetch("/api/" + path,{method,headers:{"Content-Type":"application/json"},
      body:method === "GET" ? undefined : JSON.stringify(data)});
    const result = await response.json();
    if (!response.ok) throw new Error(typeof result.detail === "string" ? result.detail : "Operation failed.");
    return result;
  }
  window.accountAPI = api;
  window.accountReady = ready.then(async me => {
    const [spaces,prefs] = await Promise.all([api("workspaces"),api("preferences")]);
    const bar = document.createElement("nav");
    bar.className = "account-bar shell";
    const identity = document.createElement("span");
    identity.textContent = me.login + " · " + me.role;
    const picker = document.createElement("select");
    picker.setAttribute("aria-label","Active workspace");
    picker.replaceChildren(...spaces.map(s=>new Option(s.name,s.id)));
    picker.value = me.space;
    picker.addEventListener("change",async () => {
      try { await api("workspaces/"+picker.value+"/select","POST"); location.reload(); }
      catch { picker.value=me.space; identity.textContent="Workspace unavailable"; }
    });
    const account = document.createElement("a");
    account.href="/account";
    account.textContent="Inbox & settings";
    const logout = document.createElement("button");
    logout.textContent="Sign out";
    logout.onclick=async () => {
      try { await api("auth/logout","POST"); location.replace("/login"); }
      catch { identity.textContent="Sign out failed. Retry."; }
    };
    bar.append(identity,picker,account,logout);
    document.querySelector("header").after(bar);
    async function count() {
      try {
        const data = await api("notifications?limit=1");
        account.textContent="Inbox ("+data.unread+") & settings";
      } catch { account.textContent="Inbox unavailable"; }
    }
    void count();
    setInterval(count,30000);
    return {me,spaces,prefs};
  });
  window.addEventListener("pageshow",e=>{ if(e.persisted) location.reload(); });
})();
