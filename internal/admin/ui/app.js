"use strict";
const $ = selector => document.querySelector(selector);
const esc = value => String(value ?? "").replace(/[&<>"']/g, c =>
  ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"})[c]);
const path = encodeURIComponent;
const count = n => Number(n || 0).toLocaleString("zh-CN");
const money = n => "$" + (Number(n || 0) / 1e6).toFixed(6);
const usd = n => money(n) + `<small class="sub">${count(n)} µUSD</small>`;
const date = ms => new Date(ms).toLocaleString("zh-CN", {hour12:false});
const list = text => text.split(/[,，\n]/).map(s => s.trim()).filter(Boolean);
const badge = (label, tone = "") => `<span class="badge ${tone}">${esc(label)}</span>`;
const btn = (action, label, i = "", tone = "") =>
  `<button type="button" data-act="${action}" data-index="${i}" class="${tone}">${label}</button>`;
const cards = pairs => `<div class="cards">${pairs.map(([k,v]) =>
  `<div class="card"><small>${k}</small><strong>${v}</strong></div>`).join("")}</div>`;
const table = (labels, rows) => `<div class="panel scroll"><table><thead><tr>
  ${labels.map(k => `<th>${k}</th>`).join("")}</tr></thead><tbody>
  ${rows.map(row => "<tr>" + row.map(value => `<td>${value}</td>`).join("") + "</tr>").join("")}
  </tbody></table>${rows.length ? "" : '<div class="empty">暂无记录</div>'}</div>`;
const toolbar = (left,right) => `<div class="toolbar"><div class="actions">${left}</div><div class="actions">${right}</div></div>`;
const dropdown = (id,label,items,selected) => `<select id="${id}" name="${id}" aria-label="${label}">
  ${items.map(([v,k])=>`<option value="${esc(v)}" ${v===selected?"selected":""}>${esc(k)}</option>`).join("")}</select>`;
const field = (label, name, value="", attrs="", width="") =>
  `<label class="${width}">${label}<input name="${name}" value="${esc(value)}" ${attrs}></label>`;
const num = (label,name,v=0,min=0,max=10000000000) =>
  field(label,name,v,`type="number" min="${min}" max="${max}" required step="1"`);
const view = $("#view"), login = $("#login"), editor = $("#editor");
let page = "upstreams", tenant = "", period = "24h", rows = [], revision = 0, timer;
let refreshingBalances = false, usageUntil = 0, upstreamUsage = [], tenantProviders = [];
const showsBalances = () => page==="upstreams" || page==="tenants";
const sessionKey = "fluxgate.admin";
function notice(message) {
  const toast = $("#toast");
  toast.textContent = message;
  toast.hidden = false;
  clearTimeout(timer);
  timer = setTimeout(() => toast.hidden = true, 3500);
}
function logout() {
  revision++;
  sessionStorage.removeItem(sessionKey);
  editor.close();
  editor.replaceChildren();
  view.replaceChildren();
  rows = [];
  upstreamUsage = [];
  tenantProviders = [];
  usageUntil = 0;
  tenant = "";
  $("#state").textContent = "未登录";
  $("#state").className = "";
  $("#updated").textContent = "";
  $("#sign-in").reset();
  if (!login.open) login.showModal();
}
async function api(route, method="GET", body, token=sessionStorage.getItem(sessionKey)) {
  const res = await fetch("./v1/" + route, {
    method, headers:{"Authorization":"Bearer "+token, "Content-Type":"application/json"},
    body: body === undefined ? undefined : JSON.stringify(body), cache:"no-store"
  });
  if (res.status === 401 && token === sessionStorage.getItem(sessionKey)) logout();
  if (!res.ok) throw Error(({
    400:"请检查参数，并至少保留一个启用的上游。",401:"管理令牌无效，请重新输入。",
    404:"记录不存在，请刷新。",409:"请求编号已用于其他充值，请核对流水。",
    503:"控制服务不可用，请核对变更结果后重试。"
  })[res.status] || "请求失败 · HTTP "+res.status);
  return res.json();
}
function rechargeLink(raw, label="去官网充值 ↗") {
  if (typeof raw!=="string" || !/^https?:\/\/[^/]/i.test(raw) || /[\\\s\x00-\x1f\x7f]/.test(raw)) return "";
  try {
    const url = new URL(raw);
    if (!url.hostname || url.username || url.password || url.port==="0") return "";
    return `<a class="recharge" href="${esc(url.href)}" target="_blank" rel="noopener noreferrer">${esc(label)}</a>`;
  } catch { return ""; }
}
const balanceAmount = n => Number(n || 0).toLocaleString("zh-CN",{minimumFractionDigits:2,maximumFractionDigits:6});
function balanceCell(s) {
  if (!s || s.error==="not_checked") return badge("待探测");
  if (s.status==="unsupported") return badge("本地仿真 / 免费");
  if (s.status==="unconfigured") return badge(s.provider==="aliyun_bss" ? "未配置只读 AK" : "未配置密钥");
  if (s.status==="error") {
    const errors={invalid_credentials:"凭据无效",permission_denied:"无查询权限",rate_limited:"查询受限",
      invalid_response:"余额格式异常",request_failed:"请求失败",upstream_error:"厂商服务异常"};
    return badge(errors[s.error] || "探测失败","bad");
  }
  const detail = (s.details || []).map(d => {
    const parts = s.provider==="aliyun_bss"
      ? "现金 "+balanceAmount(d.cash_balance)+" · 信用额度 "+balanceAmount(d.credit_amount)
      : "赠送 "+balanceAmount(d.granted_balance)+" · 充值 "+balanceAmount(d.topped_up_balance);
    return `<span class="sub">${esc(d.currency)} · ${esc(parts)}</span>`;
  }).join("");
  return `<strong class="amount">${esc(balanceAmount(s.balance))} ${esc(s.currency)}</strong>` +
    (s.low_balance ? badge("低余额预警","bad") : "") + detail;
}
function providerBalance(u) {
  if (u.billing_provider==="none") return badge("监控已关闭");
  if (u.topup_url && u.balance?.status==="unsupported") return badge("未配置余额监控");
  return balanceCell(u.balance);
}
const lastProbe = u => u.balance?.checked_at_unix_ms ? esc(date(u.balance.checked_at_unix_ms)) : "—";
const refreshButton = () => btn("balances",refreshingBalances?"余额查询中…":"刷新厂商余额");
function providerTable() {
  const usage = new Map(upstreamUsage.map(m=>[m.upstream,m]));
  return table(["上游","厂商真实余额","网关累计消耗 · USD","上次探测","充值入口"],rows.map(u=>{
    const m=usage.get(u.name) || {};
    return [`<b>${esc(u.name)}</b>`,providerBalance(u),
      `<b>${money(m.cost_micros)}</b><span class="sub">${count(m.requests)} 请求 · ${count(m.total_tokens)} Token</span>`,
      lastProbe(u),rechargeLink(u.topup_url) || "—"];
  }));
}
function upstreamView(data) {
  rows = data.upstreams;
  const active = rows.filter(u => u.enabled);
  const states = {closed:["Closed","good"], half_open:["HalfOpen","warn"], open:["Open","bad"]};
  return cards([["逻辑模型",new Set(active.flatMap(u=>u.models)).size],["启用上游",active.length+" / "+rows.length],
    ["熔断中",active.filter(u=>u.breaker_state==="open").length],["生效版本",data.version ? "v"+data.version : "YAML"]]) +
    toolbar("<h3>厂商余额与用量</h3><small>账户余额按原币种显示，网关费用为估算值</small>",
      refreshButton()) + providerTable() +
    toolbar("<h3>路由配置</h3><small>每 5 秒刷新健康状态</small>",btn("reload","同步重载")+btn("add","＋ 新增上游","","primary")) +
    table(["上游 / 地址","健康状态","EWMA","逻辑模型 → 上游模型","权重 / 优先级","RPM / TPM","操作"],rows.map((u,i)=>[
      `<b>${esc(u.name)}</b><span class="sub">${esc(u.base_url)}</span>`,
      u.enabled ? badge(...(states[u.breaker_state] || ["待采样"])) : badge("已停用"),
      u.sampled ? u.ewma_ms.toFixed(1)+" ms" : "—",
      u.models.map(m=>`<code>${esc(m)}</code>` + (Object.hasOwn(u.model_map||{},m)?" → "+esc(u.model_map[m]):"")).join("<br>"),
      u.weight+" / "+u.priority, (u.rpm_limit||"∞")+" / "+(u.tpm_limit||"∞"),
      btn("edit","编辑",i)+btn("toggle",u.enabled?"停用":"启用",i)+btn("remove","删除",i,"danger")
    ]));
}
function keysView(data,filter) {
  rows = data.keys;
  return toolbar(filter,btn("newKey","＋ 创建 API Key","","primary")) +
    table(["名称 / 前缀","租户","状态","RPM / TPM","允许模型","创建时间","操作"],rows.map((k,i)=>[
      `<b>${esc(k.name||"未命名")}</b><span class="sub">${esc(k.key_prefix||k.key_id)}</span>`,
      esc(k.tenant_id), k.revoked?badge("已吊销","bad"):badge("有效","good"),
      (k.rpm_limit||"∞")+" / "+(k.tpm_limit||"∞"),esc(k.allowed_models?.join(", ")||"全部"),
      date(k.created_at_unix_ms),btn("editKey","编辑",i)+btn("revoke",k.revoked?"恢复":"吊销",i,k.revoked?"":"danger")
    ]));
}
function providerCards() {
  const items = tenantProviders.map(u=>{
    const link = rechargeLink(u.topup_url);
    const provider = u.balance?.provider || u.billing_provider;
    if (!link && (!provider || provider==="none" || provider==="auto")) return "";
    return `<article class="panel">
      <div class="provider-row"><b>${esc(u.name)}</b>${link}</div>
      <div>${providerBalance(u)}</div><small>上次探测 · ${lastProbe(u)}</small>
    </article>`;
  }).join("");
  return items || '<small>暂无开启余额监控或配置官网充值链接的上游。</small>';
}
function tenantsView(data) {
  rows = data.tenants;
  return toolbar("<h3>厂商真实余额与官网充值</h3>",refreshButton())+
    '<p>厂商账户余额按原币种显示，实际付款请前往官网收银台。下方租户充值仅增加网关内部预算。</p>'+
    `<div id="provider-cards">${providerCards()}</div>`+
    toolbar("<h3>租户账户</h3>","<small>1 USD = 1,000,000 µUSD</small>")+
    table(["租户","可用余额","冻结预扣","累计结算","用量事件","活跃密钥","操作"],rows.map((t,i)=>[
      esc(t.tenant_id),usd(t.balance_micros),usd(t.reserved_micros),usd(t.total_settled_micros),
      count(t.usage_event_count),count(t.active_key_count),btn("credit","充值",i,"primary")+btn("history","充值流水",i)
    ]));
}
function chart(buckets) {
  if (!buckets.length) return '<div class="empty">当前时间范围内暂无请求</div>';
  const peak = Math.max(1,...buckets.map(b=>b.requests));
  const step = 910/buckets.length;
  const bars = buckets.map((b,i)=>{
    const height = 150*b.requests/peak;
    return `<rect x="${60+(i+.5)*step-Math.min(step*.38,25)}" y="${172-height}" width="${Math.min(step*.76,50)}" height="${height}" rx="2">
      <title>${date(b.bucket_unix_ms)} · ${count(b.requests)} 请求 · ${count(b.total_tokens)} Token · ${money(b.cost_micros)}</title></rect>`;
  }).join("");
  const grid = [0,.5,1].map(v=>`<path d="M60 ${172-150*v}h910" stroke="#344255"/><text x="50" text-anchor="end" y="${176-150*v}">${count(peak*v)}</text>`).join("");
  return `<svg viewBox="0 0 1000 210" role="img" aria-label="按小时聚合的请求量">${grid}${bars}
    <text x="60" y="200">${date(buckets[0].bucket_unix_ms)}</text>
    <text x="970" y="200" text-anchor="end">${date(buckets.at(-1).bucket_unix_ms)}</text></svg>`;
}
function usageView(data,filter) {
  const s = data.summary, rate = n => s.total_requests ? (100*n/s.total_requests).toFixed(1)+"%" : "—";
  const breakdown = (label,items,key) => table([label,"请求","错误","输入 Token","输出 Token","总 Token","估算费用 · USD","平均 TTFT"],items.map(m=>[
    esc(m[key] || "未归属"),count(m.requests),count(m.error_requests),count(m.prompt_tokens),count(m.completion_tokens),
    count(m.total_tokens),money(m.cost_micros),Number(m.avg_ttft_ms || 0).toFixed(1)+" ms"
  ]));
  return toolbar(filter, dropdown("period","时间范围",[["1h","近 1 小时"],["24h","近 24 小时"],["7d","近 7 天"],["all","全部时间"]],period)) +
    cards([["总请求数",count(s.total_requests)],["成功率",rate(s.success_requests)],["缓存命中率",rate(s.cache_hits)],
      ["总 Token",count(s.total_tokens)],["费用 · USD",money(s.total_cost_micros)],["平均 TTFT",s.avg_ttft_ms.toFixed(1)+" ms"]]) +
    `<div class="panel"><div class="panel-title"><h3>每小时请求量</h3><small>仅显示有请求的时段 · 本地时间</small></div><div class="chart">${chart(data.by_bucket)}</div></div>` +
    toolbar("<h3>按模型统计</h3>","")+breakdown("模型",data.by_model,"model")+
    toolbar("<h3>按上游厂商统计</h3>","")+breakdown("上游",data.by_upstream,"upstream");
}
async function refresh(automatic=false, result=null) {
  // Poll provider snapshots without repeating the tenant ledger aggregation.
  if (automatic && page==="tenants") {
    const container = $("#provider-cards"), id = revision;
    if (!container) return;
    const providers = await api("upstreams");
    if (id!==revision || editor.open || !container.isConnected) return;
    tenantProviders = providers.upstreams;
    container.innerHTML = providerCards();
    return;
  }
  const id = ++revision;
  const route = {keys:"keys?tenant_id="+path(tenant),usage:"usage/stats?window="+period+"&tenant_id="+path(tenant)}[page] || page;
  const filtered = page==="keys" || page==="usage";
  // Keep the five-second health updates independent of full ledger scans.
  const needUsage = page==="upstreams" && (!automatic || Date.now()>=usageUntil);
  const [data,accounts,usage,providers] = await Promise.all([api(route),filtered ? api("tenants") : null,
    needUsage ? result || api("upstreams/balances") : null, page==="tenants" ? api("upstreams") : null]);
  if (id!==revision || !sessionStorage.getItem(sessionKey)) return;
  if (providers) tenantProviders = providers.upstreams;
  if (usage) {
    upstreamUsage = usage.by_upstream;
    usageUntil = Date.now()+60000;
  }
  const filter = filtered ? dropdown("tenant","租户",[["","全部租户"],...accounts.tenants.map(t=>[t.tenant_id,t.tenant_id])],tenant) : "";
  view.innerHTML = ({upstreams:upstreamView,keys:keysView,tenants:tenantsView,usage:usageView})[page](data,filter);
  if (showsBalances()) $('[data-act="balances"]').disabled=refreshingBalances;
  $("#updated").textContent = "更新于 "+new Date().toLocaleTimeString("zh-CN",{hour12:false});
  $("#state").textContent = "已连接";
  $("#state").className = "online";
}
function load() { refresh().catch(e=>notice(e.message)); }
function selectPage(button) {
  page = button.dataset.page;
  document.querySelectorAll("nav button").forEach(b=>b.setAttribute("aria-current",b===button?"page":"false"));
  $("h1").textContent = button.textContent;
  view.replaceChildren();
  if (sessionStorage.getItem(sessionKey)) load();
}
function modal(title,content,submit,label="保存",footer="") {
  editor.innerHTML = `<form autocomplete="off"><h2 id="editor-title">${esc(title)}</h2>${content}
    <div role="alert"></div><div class="actions">${btn("close",submit?"取消":"关闭")}
    ${submit?`<button class="primary">${label}</button>`:""}</div></form>${footer}`;
  if (!editor.open) editor.showModal();
  const form = editor.querySelector("form");
  form.onsubmit = async e => {
    e.preventDefault();
    if (!submit) return;
    e.submitter.disabled = true;
    try {
      const after = await submit(Object.fromEntries(new FormData(form)));
      if (form.isConnected && editor.open) {
        editor.close();
        if (after) after();
        load();
      }
    } catch (error) {form.querySelector("[role=alert]").textContent=error.message;}
    finally {e.submitter.disabled = false;}
  };
}
editor.addEventListener("close",()=>{if (!editor.open) editor.replaceChildren()});
editor.addEventListener("click",e=>{if(e.target.dataset.act==="close") editor.close()});
const limits = o => num("RPM · 0 为不限","rpm_limit",o.rpm_limit)+num("TPM · 0 为不限","tpm_limit",o.tpm_limit);
function billingFields(u) {
  const providers=[["auto","自动识别"],["deepseek","DeepSeek"],["aliyun_bss","阿里云 BSS"],["none","关闭"]];
  return `<fieldset class="fields">
    <legend>厂商余额监控与充值（可选）</legend>
    <label>余额探测类型${dropdown("billing_provider","余额探测类型",providers,u.billing_provider || "auto")}</label>
    ${field("低余额预警阈值 · 厂商原币种","low_balance_threshold",u.low_balance_threshold ?? 0,'type="number" min="0" step="any" required')}
    <small class="wide">阈值为 0 时，仅在账户不可用或余额耗尽时告警。阿里云需授权只读查询账户余额，建议使用 \${ENV} 引用。</small>
    ${field("RAM AccessKey ID","billing_access_key_id","",'type="password" autocomplete="new-password"')}
    ${field("RAM AccessKey Secret","billing_access_key_secret","",'type="password" autocomplete="new-password"')}
    ${u.has_billing_credentials?'<label class="check wide"><input name="keep_billing" type="checkbox" checked>两项留空时保留原凭据，取消勾选可清除</label>':""}
    ${field("官方充值页 URL","topup_url",u.has_custom_topup_url?u.topup_url:"",'type="url" placeholder="留空使用官方入口"')}
    ${field("余额接口覆盖 URL","billing_endpoint",u.billing_endpoint,'type="url" placeholder="留空使用默认接口"')}
  </fieldset>`;
}
function upstreamForm(u={}) {
  const existing = !!u.name;
  modal(existing?"编辑上游":"新增上游",`<div class="fields">
    ${field("上游名称","name",u.name,existing?"readonly":"required")}
    ${field("Base URL","base_url",u.base_url,'type="url" required placeholder="https://example.org/v1"')}
    ${field("逻辑模型 · 用逗号分隔","models",u.models?.join(", "),"required","wide")}
    ${field("上游密钥 · 可使用环境变量引用","api_key","",`type="password" placeholder="${u.has_api_key?"留空保留已配置密钥":"可选"}"`,"wide")}
    ${num("权重","weight",u.weight??1,1,2147483647)}${num("优先级 · 数值越小越优先","priority",u.priority,0,2147483647)}
    ${limits(u)}${num("超时 · ms","timeout_ms",u.timeout_ms??120000,1)}
    <label class="check"><input name="enabled" type="checkbox" ${u.enabled===false?"":"checked"}>启用上游</label>
    <label class="wide">模型映射 · JSON 对象<textarea name="model_map">${esc(JSON.stringify(u.model_map||{}))}</textarea></label>
    <label class="wide">请求头 · 留空保留，输入 {} 清除<textarea name="headers" placeholder="可选，使用 JSON 对象"></textarea></label>
    ${u.has_api_key?'<label class="check wide"><input type="checkbox" name="clear">清除原密钥</label>':""}
  </div>${billingFields(u)}`,async v=>{
    if (!!v.billing_access_key_id !== !!v.billing_access_key_secret) throw Error("请成对填写 RAM AccessKey ID 和 Secret。");
    const body = {provider_type:"openai",base_url:v.base_url,models:list(v.models),model_map:JSON.parse(v.model_map||"{}"),
      billing_provider:v.billing_provider,low_balance_threshold:+v.low_balance_threshold,topup_url:v.topup_url,billing_endpoint:v.billing_endpoint,
      billing_access_key_id:v.billing_access_key_id,billing_access_key_secret:v.billing_access_key_secret,
      keep_existing_billing_credentials:!!v.keep_billing && !v.billing_access_key_id,
      api_key:v.api_key,keep_existing_api_key:existing&&!v.api_key&&!v.clear,enabled:!!v.enabled,
      weight:+v.weight,priority:+v.priority,rpm_limit:+v.rpm_limit,tpm_limit:+v.tpm_limit,timeout_ms:+v.timeout_ms};
    if (v.headers.trim()) body.extra_headers=JSON.parse(v.headers);
    await api("upstreams/"+path(v.name),"PUT",body);
  },"保存并生效");
}
function reveal(key) {
  modal("明文仅展示一次",`<p>请立即复制并妥善保存，关闭后无法再次查看。</p>
    <input readonly id="plaintext" aria-label="新密钥" value="${esc(key)}">${btn("copy","复制密钥","","primary")}`);
  $('[data-act="copy"]').onclick=async e=>{
    $("#plaintext").select();
    try {await navigator.clipboard.writeText(key); e.target.textContent="已复制";}
    catch {e.target.textContent="请按 Ctrl+C 复制";}
  };
}
function keyForm(k={}) {
  const editing=!!k.key_id;
  modal(editing?"编辑密钥":"创建 API Key",`<div class="fields">
    ${field("租户 ID","tenant_id",k.tenant_id||tenant||"demo",editing?"readonly":"required")}
    ${field("密钥名称","name",k.name)}
    ${limits(k)}
    ${field("允许模型 · 逗号分隔，留空允许全部","models",k.allowed_models?.join(", "),"","wide")}
    ${editing?"":num("新租户初始余额 · µUSD","balance",0,0,Number.MAX_SAFE_INTEGER)}
    </div>${editing?"":"<p>已有租户的余额保持不变。密钥明文仅展示一次。</p>"}`,async v=>{
    const body={name:v.name,rpm_limit:+v.rpm_limit,tpm_limit:+v.tpm_limit,allowed_models:list(v.models)};
    if (editing) await api("keys/"+path(k.key_id),"PATCH",body);
    else {
      const data=await api("keys","POST",{...body,tenant_id:v.tenant_id,initial_balance_micros:+v.balance});
      return ()=>reveal(data.plaintext_key);
    }
  },editing?"保存":"创建");
}
function uuid() {
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  bytes[6]=(bytes[6]&15)|64; bytes[8]=(bytes[8]&63)|128;
  return Array.from(bytes,(b,i)=>([4,6,8,10].includes(i)?"-":"")+b.toString(16).padStart(2,"0")).join("");
}
function credit(t) {
  const id=uuid();
  const links = tenantProviders.map(u=>{
    const link = rechargeLink(u.topup_url,"去 "+u.name+" 官网充值 ↗");
    return link ? `<div class="provider-row">${link}<div>${providerBalance(u)}</div></div>` : "";
  }).join("");
  const footer = `<section class="provider-links"><h3>厂商官网充值入口</h3>
    <p>上方表单仅增加该租户的网关内部预算。给 DeepSeek、阿里云等账户充值，请点下方入口前往官网。</p>
    ${links || "<small>暂无可用的官网充值入口。</small>"}</section>`;
  modal("充值 · "+t.tenant_id,num("内部预算充值金额 · µUSD","amount",1000000,1,Number.MAX_SAFE_INTEGER)+
    field("备注","note")+field("充值编号 · 重试沿用此编号","id",id,"readonly"),async v=>{
    const data=await api("tenants/"+path(t.tenant_id)+"/topup","POST",{topup_id:id,amount_micros:+v.amount,note:v.note});
    return ()=>notice((data.applied?"已入账":"已处理，未重复入账")+" · 余额 "+money(data.balance_micros));
  },"确认充值",footer);
}
view.onchange=e=>{
  if (e.target.id==="tenant") tenant=e.target.value;
  if (e.target.id==="period") period=e.target.value;
  load();
};
view.onclick=async e=>{
  const b=e.target.closest("button[data-act]");
  if (!b) return;
  const o=rows[b.dataset.index];
  b.disabled=true;
  try {
    switch(b.dataset.act) {
      case "add":return upstreamForm();
      case "edit":return upstreamForm(o);
      case "balances":{
        refreshingBalances=true;
        b.textContent="余额查询中…";
        const token=sessionStorage.getItem(sessionKey);
        let result;
        try { result=await api("upstreams/balances/refresh","POST"); }
        finally {
          refreshingBalances=false;
          const current=$('[data-act="balances"]');
          if (current) {current.disabled=false; current.textContent="刷新厂商余额";}
        }
        if (token===sessionStorage.getItem(sessionKey) && showsBalances()) await refresh(false,result);
        return;
      }
      case "reload":await api("upstreams/reload","POST");break;
      case "toggle":await api("upstreams/"+path(o.name),"PUT",{
        base_url:o.base_url,provider_type:o.provider_type,models:o.models,model_map:o.model_map,
        weight:o.weight,priority:o.priority,timeout_ms:o.timeout_ms,rpm_limit:o.rpm_limit,tpm_limit:o.tpm_limit,
        enabled:!o.enabled,keep_existing_api_key:true,keep_existing_billing_credentials:true,
        billing_provider:o.billing_provider,billing_endpoint:o.billing_endpoint,low_balance_threshold:o.low_balance_threshold,
        topup_url:o.has_custom_topup_url?o.topup_url:""
      });break;
      case "remove":return modal("删除上游",`<p>确认删除 ${esc(o.name)}？将立即停止向该节点分配新请求。</p>`,
        async()=>{await api("upstreams/"+path(o.name),"DELETE")},"确认删除");
      case "newKey":return keyForm();
      case "editKey":return keyForm(o);
      case "revoke":await api("keys/"+path(o.key_id),"PATCH",{revoked:!o.revoked});break;
      case "credit":return credit(o);
      case "history":{
        const data=await api("tenants/"+path(o.tenant_id)+"/topups");
        return modal("充值流水 · "+o.tenant_id,table(["时间","金额","备注 / 充值编号"],data.topups.map(t=>[
          date(t.created_at_unix_ms),usd(t.amount_micros),esc(t.note)+`<small class="sub">${esc(t.topup_id)}</small>`
        ])));
      }
    }
    load();
  } catch (error) {notice(error.message);}
  finally {b.disabled=false;}
};
$("#sign-in").onsubmit=async e=>{
  e.preventDefault();
  const form=e.currentTarget, token=form.elements.token.value;
  e.submitter.disabled=true;
  try {
    await api("upstreams","GET",undefined,token);
    sessionStorage.setItem(sessionKey,token);
    form.reset(); form.querySelector("[role=alert]").textContent="";
    login.close(); load();
  } catch(error) {form.querySelector("[role=alert]").textContent=error.message;}
  finally {e.submitter.disabled=false;}
};
login.oncancel=e=>e.preventDefault();
$("#refresh").onclick=load;
$("#logout").onclick=logout;
document.querySelectorAll("nav button").forEach(b=>b.onclick=()=>selectPage(b));
selectPage($("nav button"));
if (!sessionStorage.getItem(sessionKey)) logout();
setInterval(()=>{
  if (!document.hidden && !refreshingBalances && showsBalances() && !editor.open && !login.open && sessionStorage.getItem(sessionKey)) {
    refresh(true).catch(e=>notice(e.message));
  }
},5000);
