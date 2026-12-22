document.getElementById("login-form").addEventListener("submit", async event => {
  event.preventDefault();
  const action = event.submitter?.value || "login";
  const status = document.getElementById("status");
  const password = document.getElementById("password");
  status.textContent = "Checking account…";
  try {
    const response = await fetch("/api/auth/" + action, {method:"POST",
      headers:{"Content-Type":"application/json", "X-TrendStream":"1"},
      body:JSON.stringify({login:document.getElementById("login").value,password:password.value})});
    if (response.ok && action === "login") location.replace("/intelligence");
    else status.textContent = (await response.json()).detail;
  } catch { status.textContent = "Account service unavailable."; }
  finally { password.value = ""; }
});
