"use strict";
const $=id=>document.getElementById(id);
const names={DISPATCH:"等待回执",ACCEPTED:"已接收",RESUME_CHECK:"续跑待验证",QUEUED:"排队中",PREPARING:"准备输入",RUNNING:"运行中",VERIFYING:"校验结果",
  PAUSED:"已暂停",YIELD_REQUESTED:"正在让行",COMPLETED:"已完成",FAILED:"运行失败",
  UNKNOWN:"状态未知",REVIEW:"需要核对",BLOCKED:"已阻断",UNCONFIRMED:"提交待核对"};
const reasons={FIFO:'等待控制器按优先级领取，同级按登记顺序运行。',SLOT:"CPU 正在计算，空闲后才能领取下一条。",OPERATOR_CPU:"等待本机执行器领取。普通任务优先。",OPERATOR:"等待管理员启动这一轮试验。",SEQUENCE:"等待本轮前序步骤完成。",
  ORDINARY:"普通任务先运行，全部结束后会重新核对断点。",RECHECK:"普通任务已结束，正在复核断点。",
  LOST:"调度状态无法确认。请联系管理员核对原请求，勿重复提交。",HOLD:"本轮调度已停止，等待管理员核对。",
  MISSING:"主断点不可用，已阻止续跑。没有从头启动。",DISABLED:"账号已停用，任务不会自动重启。",WORKSPACE:"目录或登记信息异常，请联系管理员核查。",
  GROMPP:"生成输入文件失败。",MDRUN:"计算程序退出，请联系管理员核对。",TIMEOUT:"计算超过时限，进程已退出。",
  OUTPUT:"程序或结果校验未通过，未开放下载。",INTERRUPTED:"执行进程失去联系，队列已停止派发。请联系管理员，勿重复提交。"};
const waiting=["QUEUED","ACCEPTED","PAUSED","DISPATCH"];
const live=["PREPARING","RESUME_CHECK","RUNNING","VERIFYING","YIELD_REQUESTED"];
let intake=false, inputs=[], recurring=false, minutes=10, threads=1;
let bearer=null, demo=true, bridge=false, template=null, pending=null, identity=0, serial=0, admin=false;
function status(text,bad=false){$("status").textContent=text;$("status").className=bad?"error":"";}
function el(tag,text,cls=""){const n=document.createElement(tag);n.textContent=text;n.className=cls;return n;}
function displayError(e){
  if(e.name==="AbortError")return;
  if(e.code===401 && bearer){signedOut();status("登录已失效，请重新登录。",true);return;}
  if(e.code===409&&bridge&&intake){status("登记窗口已关闭、名额已满或请求号重复，请先核对任务记录。",true);return;}
  if(e.code===409&&bridge){status("本轮名额已满或请求号冲突，请核对任务记录。",true);return;}
  const messages={401:"账号或密码有误、账号已停用或登录过于频繁。",409:"请求冲突或已达任务上限，请先核对已有记录。",
    400:"输入有误，请检查名称、账号是否重复或密码长度。",403:"请使用服务启动时显示的本机地址。"};
  status(messages[e.code]||e.hint||"暂时无法连接服务。请刷新任务记录，避免重复提交。",true);
}
async function api(path,data,download=false){
  const id=identity, headers={};
  if(bearer)headers.Authorization="Bearer "+bearer;
  const opts={headers,cache:"no-store",credentials:"omit"};
  if(data!==undefined){headers["Content-Type"]="application/json";opts.method="POST";opts.body=JSON.stringify(data);}
  const res=await fetch("/api/"+path,opts);
  const value=download&&res.ok?await res.blob():await res.json();
  if(identity!==id && path!=="logout")throw new DOMException("Session changed","AbortError");
  if(!res.ok)throw Object.assign(new Error(),{code:res.status});
  return value;
}
function bind(node,action){
  node.addEventListener(node.tagName==="FORM"?"submit":"click",async e=>{
    e.preventDefault();
    const button=node.tagName==="FORM"?node.querySelector("button"):node;
    if(button.disabled)return;
    const id=identity;
    button.disabled=true;
    try{await action(node.tagName==="FORM"?Object.fromEntries(new FormData(node)):null);}
    catch(err){if(id===identity)displayError(err);}
    finally{button.disabled=false;}
  });
}
function button(text,action){const b=el("button",text,"quiet");b.type="button";bind(b,action);return b;}
function resetTask(){
  pending=null;$("newtask").reset();if(intake)describe();$("check").textContent="";
  $("enqueue").textContent=demo?"提交演示任务":"检查任务";
}
function signedOut(){
  ++identity;++serial;bearer=null;admin=false;template=null;
  for(const id of ["dashboard","management","people","signout"])$(id).hidden=true;
  $("login").hidden=false;$("empty").hidden=false;
  for(const id of ["who","rows","members","stamp","active","waiting","done","review"])$(id).replaceChildren();
  inputs=[];$("inputs").replaceChildren();$("metadata").textContent="";
  $("member").reset();$("signin").reset();resetTask();
}
async function members(){
  if(!admin)return;
  const result=await api("members");
  const list=$("members");list.replaceChildren();
  if(!result.members.length)list.append(el("p","还没有成员。"));
  for(const m of result.members){
    const row=el("div","","bar");
    const label=m.enabled?"停用":"重新启用";
    row.append(el("b",m.name),el("span",m.enabled?"已启用":"已停用","pill "+(m.enabled?"good":"")),
      button(label,async()=>{
        if(m.enabled&&!confirm("停用 "+m.name+"？现有登录将失效，已启动的任务会继续运行。"+
          (bridge?"执行授权会被撤销，重新启用账号不会恢复原授权。":"")))return;
        await api("members/"+(m.enabled?"disable":"enable"),{user_id:m.user_id});
        status("已"+label+" "+m.name);await members();
      }));
    list.append(row);
  }
}
function job(t){
  const card=el("article","","card job"), top=el("div","","bar");
  const s=t.execution_state, ok=s==="COMPLETED", running=live.includes(s);
  const tone=ok?"good":running?"live":s==="QUEUED"&&!t.waiting_for_review?"":s==="FAILED"?"bad":"warn";
  top.append(el("h3",t.label),el("span",t.waiting_for_review?"等待队列核对":names[s]||"需核对","pill "+tone));
  card.append(top);
  if(t.priority==="exploration")card.classList.add("explore");
  const received={CPU:"本机 CPU 队列",LOCAL:"已在本地登记，尚未派发",UNCERTAIN:"已记录派发意图，尚未核实 Slurm 回执",SLURM:"Slurm 已接收"};
  if(t.input_name)card.append(el("small",t.input_name+" · "+t.atoms.toLocaleString()+" 个原子 · "+t.total_steps.toLocaleString()+" 步"));
  if(t.receipt)card.append(el("p",received[t.receipt],"receipt"));
  if(t.created)card.append(el("small","登记于 "+new Date(t.created*1000).toLocaleString()+
    (t.receipt?"":" · 本机队列 · "+(t.sample==="quick"?"短测试":"标准测试"))));
  if(t.sample&&!t.receipt&&s==="QUEUED"&&!t.waiting_for_review)card.append(el("p","等待本机执行器领取，未提交到 Slurm。"));
  if(t.saved!=null){
    card.append(el("p",t.resumed!=null?"已核实从第 "+t.resumed.toLocaleString()+" 步续跑":
      "断点记录在第 "+t.saved.toLocaleString()+" 步，尚未核实续跑。","checkpoint"));
  }
  if(t.priority)card.append(el("small",t.priority==="normal"?"普通任务":"低优先级探索"));
  if(t.receipt&&s==="ACCEPTED")card.append(el("p","等待批处理启动确认，尚未取得进度。"));
  if(t.receipt&&s==="DISPATCH")card.append(el("p","正在核对调度回执，请勿重复提交。"));
  const seen=t.observed||(!t.receipt&&t.steps>0&&["RUNNING","COMPLETED"].includes(s)?t.updated:null);
  if(t.total_steps && t.steps!=null && (t.steps>0||seen||t.synthetic&&s!=="UNKNOWN")){
    const bar=el("progress","");bar.max=t.total_steps;bar.value=t.steps;bar.setAttribute("aria-label",t.label+" 进度");
    const text=t.steps.toLocaleString()+" / "+t.total_steps.toLocaleString()+" 步";
    card.append(bar,el("small",text+" · "+Math.floor(100*t.steps/t.total_steps)+"%"));
  }
  else if(t.total_steps)card.append(el("p","还没有可核实的步数"));
  if(seen)card.append(el("small","步数观测于 "+new Date(seen*1000).toLocaleString()));
  if(t.reason)card.append(el("p",reasons[t.reason]||"请联系管理员核查。"));

  if(t.waiting_for_review)card.append(el("p","队列中有任务状态未知，核对前不会继续派发。"));
  if(!t.receipt&&t.submission_state!=="SUBMITTED"){
    card.append(el("p","尚未确认提交。请核对原请求，勿新建相同任务。"),
      button("核对原请求",async()=>{
        const r=await api("reconcile",{request_id:t.request_id});
        status(r.submission_state==="SUBMITTED"?"已找到原记录。":"仍未确认，请联系管理员。未重新提交。");
        await refresh();
      }));
  }
  if(ok&&t.result_sha256){
    card.append(el("p","末帧已校验 · 下载到浏览器设置的下载位置"),
      button("下载末帧 GRO",async()=>{
        const blob=await api("result",{request_id:t.request_id},true);
        const a=el("a","");a.href=URL.createObjectURL(blob);
        a.download=t.request_id+".gro";a.click();setTimeout(()=>URL.revokeObjectURL(a.href),2000);
      }));
  }
  const info=el("details","");info.append(el("summary","高级 · 请求与回执"),el("small","原请求"),el("code",t.request_id));
  if(t.attempts)t.attempts.forEach((r,i)=>{
    info.append(el("small","第 "+(i+1)+" 段 · "+(r.native?"Slurm #"+r.native+" · "+r.submitted+" UTC":"回执未确认")),el("code",r.request));
  });
  if(t.input_sha256)info.append(el("small","TPR SHA-256"),el("code",t.input_sha256));
  if(t.exit_code!=null)info.append(el("small","退出码 "+t.exit_code));
  if(t.result_sha256)info.append(el("small","末帧 SHA-256"),el("code",t.result_sha256));
  if(t.updated)info.append(el("small","最后更新 "+new Date(t.updated*1000).toLocaleString()));
  card.append(info);card.dataset.id=t.request_id;return card;
}
function describe(){
  const t=inputs.find(item=>item.id===$("inputs").value);
  $("metadata").textContent=t?t.atoms.toLocaleString()+" 个原子 · "+t.steps.toLocaleString()+" 步 · SHA-256 "+t.digest.slice(0,12)+"…":"";
}
$("inputs").addEventListener("change",describe);
async function refresh(){
  const seq=++serial;
  const {tasks,synthetic,bridge:mode,intake:local,recurring:node,minutes:limit,ordinary_threads:threadCount}=await api("tasks");
  if(synthetic!==demo||!!mode!==bridge||!!local!==intake||!!node!==recurring||(recurring&&(minutes!==limit||threads!==(threadCount||1)))){signedOut();status("工作区模式已更换，请重新打开页面。",true);return;}
  if(seq!==serial)return;
  if(intake){
    const data=await api("inputs");
    if(seq!==serial)return;
    if(JSON.stringify(inputs)!==JSON.stringify(data.inputs)){
      inputs=data.inputs;
      const chosen=$("inputs").value;
      $("inputs").replaceChildren(...inputs.map(t=>new Option(t.name,t.id)));
      if(inputs.some(t=>t.id===chosen))$("inputs").value=chosen;
      describe();
    }
    $("newtask").hidden=!inputs.length;
    $("hint").textContent=inputs.length?"选择已导入的文件。步数由 TPR 决定。":"请先在本机私有工作区导入 TPR。导入后列表将自动刷新。";
    if(recurring){
      const stage=data.window;
      $("newtask").hidden=stage!=="AVAILABLE"||!inputs.length;
      const selector=$("newtask").elements.priority;
      if(template!=="lead" && selector.options.length!==1)
        selector.replaceChildren(new Option("普通任务","normal",true,true));
      if(template==="lead" && selector.options.length!==2)
        selector.replaceChildren(new Option("普通任务","normal",true,true),new Option("低优先级探索","exploration"));
      $("hint").textContent=({
        AVAILABLE:inputs.length?"可登记已核验的 TPR。普通任务优先，同级按登记顺序执行。":"当前没有通过核验的输入，请联系管理员。",
        SETUP:"等待本机执行器核验 TPR。",
        MAINTENANCE:"管理员已暂停新登记。已登记的任务仍保留，请勿重复提交。",
        CAPACITY:"已达到本期记录上限，请联系管理员保全记录并安排维护。",
        ARMED:"探索正在启动，确认运行后可登记新任务。",
        SEALED:"正在核验或执行续跑。完成后自动恢复登记。",
        DONE:"正在保存本次结果。",
        HALT:"控制器异常或已失联。请核对原请求，勿重复提交。",
        UNBOUND:admin?"请创建两名成员，由本机管理员绑定独立执行身份。":"请联系管理员核对执行身份。"
      })[stage]||"队列暂不可登记。";
    }else if(bridge){
      const stage=data.window;
      const open=stage==="ACCEPTING", lead=stage==="READY"&&template==="lead";
      $("newtask").hidden=!(open||lead)||!inputs.length;
      const selector=$("newtask").elements.priority;
      const value=open?"normal":"exploration";
      if(selector.options.length!==1||selector.value!==value)
        selector.replaceChildren(new Option(open?"普通任务":"低优先级探索",value,true,true));
      $("hint").textContent=({
        UNBOUND:admin?"请创建两名成员，由本机操作者绑定试验身份。":"请联系管理员绑定试验身份，然后重新登录。",
        SETUP:"等待工作进程核验私有输入。",
        READY:lead?"选择一个输入，登记本轮探索。":"探索启动后即可登记普通任务。",
        ARMED:"等待管理员启动探索。启动后可登记普通任务。",
        ACCEPTING:"可登记普通任务。按登记顺序执行，队列排空后关闭登记。",
        FULL:"本轮已登记 8 条普通任务，名额已满。",
        SEALED:"登记已结束，正在核验剩余步骤。",
        DONE:"本轮已结束。可在任务记录中下载末帧。",
        HALT:"控制器停止或失联。请联系管理员核对原请求，勿重复提交。"
      })[stage]||"请刷新页面，确认是否可登记。";
    }
    $("empty").querySelector("p").textContent=bridge?"这里只显示自己的任务。":inputs.length?"选择输入并确认登记后，在这里查看任务和下载末帧。":"输入校验通过后才能创建任务。";
  }
  const count={active:0,waiting:0,done:0,review:0};
  const old=new Map(Array.from($("rows").children,n=>[n.dataset.id,n]));
  const rank=t=>live.includes(t.execution_state)?0:waiting.includes(t.execution_state)?1:t.execution_state==="COMPLETED"?3:2;
  tasks.sort((a,b)=>rank(a)-rank(b));
  let index=0;
  for(const t of tasks){
    const s=t.execution_state;
    count[live.includes(s)?"active":waiting.includes(s)?"waiting":s==="COMPLETED"?"done":"review"]++;
    const before=old.get(t.request_id), signature=JSON.stringify(t);
    let node=before;
    if(before?.dataset.signature!==signature){
      node=job(t);node.dataset.signature=signature;
      if(before?.querySelector("details").open)node.querySelector("details").open=true;
      if(before)before.replaceWith(node);
    }
    const current=$("rows").children[index++];
    if(node!==current)$("rows").insertBefore(node,current||null);
    old.delete(t.request_id);
  }
  for(const n of old.values())n.remove();
  for(const [id,value] of Object.entries(count))$(id).textContent=value;
  if(bridge&&!intake&&template){
    const capacity=template==="explore"?1:2;
    if(tasks.length>=capacity){
      $("newtask").hidden=true;
      $("newtask").parentElement.querySelector("h2").textContent="本轮已登记";
      $("hint").textContent="已用完本轮 "+capacity+" 个名额。请在任务记录查看进度，无需再次提交。";
    }
  }
  $("empty").hidden=tasks.length>0;
  $("stamp").textContent=new Date().toLocaleTimeString()+" 更新";
  if(pending?.sent && tasks.some(t=>t.request_id===pending.request_id)){
    resetTask();status("已找到原请求，请查看任务记录。");
  }
}
bind($("signin"),async data=>{
  try{
    bearer=(await api("login",data)).bearer;
    const me=await api("me");admin=me.role==="admin";
    if(bridge&&intake){
      template=me.template;
      $("newtask").hidden=true;
    }else if(bridge){
      template=me.template;
      $("newtask").hidden=!template;
      $("newtask").parentElement.querySelector("h2").textContent=template?"新建任务":"试验权限";
      $("empty").querySelector("p").textContent=template?"填写名称并确认登记后，在这里查看任务进度。":"管理员分配试验身份后，重新登录即可登记。";
      $("hint").textContent=me.template==="explore"?"低优先级探索 · 600 万步 · 限 1 条":
        me.template==="ordinary"?"普通任务 · 2,000 步 · 限 2 条":admin?"请创建两个成员，再由本机操作者分配试验身份。":"当前账号尚未获得试验授权。";
      $("samplefield").querySelector("select").replaceChildren(new Option("固定氩气样例",me.template||""));
    }
    $("who").textContent=me.name+(admin?" · 管理员":"");$("people").hidden=!admin;
    $("login").hidden=true;$("dashboard").hidden=false;$("signout").hidden=false;
    status("");await refresh();
  }finally{$("signin").reset();}
});
bind($("signout"),async()=>{
  const out=api("logout",{});signedOut();status("已退出登录。");
  try{await out;}catch(e){if(e.name!=="AbortError"&&!bearer)status("本页已退出，无法确认服务端注销。",true);}
});
bind($("people"),async()=>{$("management").hidden=false;await members();});
bind($("close"),async()=>{$("management").hidden=true;$("member").reset();});
bind($("member"),async data=>{
  try{await api("members",data);status("已创建 "+data.name+"，请单独交付登录信息。");await members();}
  finally{$("member").reset();}
});
bind($("refresh"),async()=>{status("");await refresh();});
$("newtask").addEventListener("input",()=>{
  if(!pending?.sent){pending=null;$("check").textContent="";$("enqueue").textContent=demo?"提交演示任务":"检查任务";}
});
bind($("newtask"),async data=>{
  const label=data.label.trim();
  if(!/^[\p{L}\p{N}_][\p{L}\p{N}_. -]{0,47}$/u.test(label))
    throw {hint:"名称限 1–48 个字符，请用文字、数字或下划线开头，可含空格、点和短横线。"};
  const fields=intake?{label,input_id:data.input_id,priority:data.priority}:demo?{label,priority:data.priority,steps:Number(data.steps)}:{label,sample:data.sample};
  const signature=JSON.stringify(fields);
  if(pending?.sent){
    await refresh();
    if(pending)status("未找到原请求，请联系管理员核对，勿重复提交。",true);
    return;
  }
  if(!pending||pending.signature!==signature){
    const request_id=crypto.randomUUID();
    if(!demo){
      const checked=await api("preflight",fields);
      pending={request_id,signature};
      $("check").textContent=intake&&bridge?"已校验 "+checked.total_steps.toLocaleString()+" 步。"+threads+" 个 CPU 线程，每段上限 "+minutes+" 分钟。确认后先登记，收到 Slurm 回执才算派发。":intake?"已校验 "+checked.total_steps.toLocaleString()+" 步。单核 CPU，限时 5 分钟。确认后等待本机领取。":(bridge?"权限和名额已确认。将登记 ":"工作区可用。将提交 ")+checked.total_steps.toLocaleString()+" 步，计算前还会校验输入。";
      $("enqueue").textContent="确认提交";return;
    }
    pending={request_id,signature};
  }
  const request=pending;request.sent=true;
  $("enqueue").textContent="查询原请求";
  try{
    await api("tasks",{...fields,request_id:request.request_id});
    resetTask();status("「"+label+"」"+(bridge?"已在本地登记，Slurm 回执请看任务记录。":demo?"已加入演示队列。":"已加入本机队列，等待操作者领取。"));await refresh();
    if(window.matchMedia("(max-width:730px)").matches)$("summary").scrollIntoView();
  }catch(e){
    if([400,409].includes(e.code))resetTask();
    else if(identity && pending===request)$("check").textContent="响应未确认，请只查询原请求 "+request.request_id;
    throw e;
  }
});
async function init(){
  const mode=await api("mode");recurring=!!mode.recurring;minutes=mode.minutes||10;threads=mode.ordinary_threads||1;demo=mode.synthetic;bridge=!!mode.bridge;intake=!!mode.intake;
  $("mode").textContent=demo?"演示模式":"本机 CPU 样例";
  $("intro").textContent=demo?"体验排队流程。演示任务不会启动实际计算。":"提交固定的 GROMACS 样例，查看计算进度并下载末帧。";
  $("samplefield").hidden=demo||bridge;$("demofields").hidden=!demo;
  $("hint").textContent=demo?"填写名称和步数，选择优先级。":"64 个氩原子 · GROMACS · 单核 CPU";
  $("help").textContent=demo?"由本机操作者执行演示推进命令。":"任务按提交顺序领取。需由本机操作者启动计算进程。这里只接受内置样例，无法上传脚本或指定目录。";
  if(bridge){
    $("mode").textContent="Slurm 隔离试验";
    $("intro").textContent="仅限离线试验。请用已分配的测试账号登录。";
    $("help").textContent="先登记一条探索和两条普通任务。管理员启动后，探索先占用唯一的 CPU 槽，再让两条普通任务先完成。续跑必须通过断点校验。每个工作区只运行一轮。";
  }
  if(intake){
    $("mode").textContent="本机 TPR 队列";
    $("login").querySelector(".note").textContent="使用初始化工作区时创建的账号。刷新后需要重新登录。";
    $("intro").textContent="使用本机工作区账号登录，提交已导入的 GROMACS 输入。";
    $("help").textContent="在本机将 TPR 放进 inbox，执行导入命令。本机执行器依次领取任务。原始输出保存在 jobs 下对应请求号的目录。";
    $("samplefield").hidden=true;$("demofields").hidden=false;$("stepfield").hidden=true;
    $("inputfields").hidden=false;$("inputs").required=true;
    $("newtask").hidden=true;
    if(recurring){
      $("mode").textContent="Slurm 单节点 CPU 队列";
      $("intro").textContent="选择已核验的个人 TPR，检查参数后登记。只有收到 Slurm 回执才算派发。";
      $("help").textContent=threads>1?"仅普通任务，使用 "+threads+" 个 CPU 线程，限时 "+minutes+" 分钟。完成后可下载本人的末帧。":"每段限 "+minutes+" 分钟。探索可让行一次，普通任务排空后从核验过的断点续跑。续跑期间暂不登记。完成后可下载本人的末帧。";
    }else if(bridge){
      $("mode").textContent="Slurm 单核 CPU 试验";
      $("intro").textContent="登录后可选择已核验的私有 TPR，查看任务进度并下载末帧。";
      $("help").textContent="本轮仅允许一条探索。探索启动后可登记最多 8 条普通任务。探索让行后，只有断点、输出和资源释放均通过核验才能续跑一次。";
    }else $("newtask").before(el("p","普通任务优先领取。运行中的探索任务会先跑完。","note"));
  }
  $("examples").hidden=!demo;
  resetTask();$("signin").querySelector("button").disabled=false;
}
init().catch(displayError);
setInterval(()=>{if(bearer&&!document.hidden&&!$("dashboard").hidden)refresh().catch(displayError);},2000);

// Static, de-identified, never fed into task counts or dispatch.
const playback=[["normal", 40710], ["missing", 39610], ["failed", 40210]];
function replay([kind,step]){
  const n=step.toLocaleString();
  const events=["探索任务先开始，两条普通任务随后进入队列。",
    "探索任务已退出并释放资源。断点保存在第 "+n+" 步，等待普通任务。",
    kind==="failed"?"第一条普通任务失败。核实退出并释放资源后，第二条任务完成。":"两条普通任务依次完成，资源已释放。",
    kind==="missing"?"复核时缺少主断点，已阻止续跑，没有从头计算。":"已核实从第 "+n+" 步续跑，最终完成 6,000,000 步。"];
  $("events").replaceChildren(...events.map(t=>el("li",t)));
  for(const b of $("cases").children)b.setAttribute("aria-pressed",String(b.dataset.case===kind));
}
for(const row of playback){
  const b=button({normal:"正常续跑",missing:"缺少主断点",failed:"普通任务失败"}[row[0]],()=>replay(row));
  b.dataset.case=row[0];$("cases").append(b);
}
replay(playback[0]);
