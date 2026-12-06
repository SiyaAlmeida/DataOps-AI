import { useEffect, useState } from "react";
import { BrowserRouter, NavLink, Navigate, Route, Routes, useLocation, useNavigate } from "react-router-dom";
import {
  Activity, AlertTriangle, BarChart3, Boxes, ChevronLeft, ChevronRight, CircleDot,
  Database, GitBranch, LayoutDashboard, LogOut, Moon, RefreshCw, Sun,
  TableProperties, Workflow, Search, Bell, Server, CheckCircle2, XCircle, Clock3, Settings as SettingsIcon
} from "lucide-react";
import { LineChart, Line, AreaChart, Area, BarChart, Bar, XAxis, YAxis, Tooltip, ResponsiveContainer, CartesianGrid, Legend } from "recharts";
import { api } from "./services/api";

type Page<T> = { items: T[]; total: number; limit: number; offset: number };

const nav = [
  ["Overview", "/", LayoutDashboard], ["Pipelines", "/pipelines", Workflow],
  ["Ingestion", "/ingestion", Activity], ["Datasets", "/datasets", Database],
  ["Data Quality", "/quality", CheckCircle2], ["Observability", "/observability", BarChart3],
  ["Issues", "/issues", AlertTriangle], ["CDC Monitoring", "/cdc", CircleDot],
  ["Data Lineage", "/lineage", GitBranch], ["Settings", "/settings", SettingsIcon],
] as const;

function Login() {
  const navigate = useNavigate();
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);

  async function submit(e: React.FormEvent) {
    e.preventDefault(); setLoading(true); setError("");
    try {
      const result = await api.post<{ access_token: string; role: string; expires_in: number }>("/api/v1/auth/token", { username, password });
      sessionStorage.setItem("dataops_access_token", result.access_token);
      sessionStorage.setItem("dataops_user_role", result.role);
      navigate("/");
    } catch (e) {
      setError(e instanceof Error ? e.message : "Login failed");
    } finally { setLoading(false); }
  }

  return <main className="login-shell"><section className="login-card">
    <div className="brand-mark"><Boxes size={22}/></div><p className="eyebrow">DataOps AI</p>
    <h1>Sign in to your workspace</h1><p className="muted">Pipeline reliability and data observability</p>
    <form onSubmit={submit}><label>Username<input value={username} onChange={e=>setUsername(e.target.value)} required autoComplete="username" /></label>
    <label>Password<input type="password" value={password} onChange={e=>setPassword(e.target.value)} required autoComplete="current-password" /></label>
    {error && <div className="alert error"><AlertTriangle size={16}/>{error}</div>}
    <button className="primary" disabled={loading}>{loading ? "Signing in…" : "Sign in"}</button></form>
  </section></main>;
}

function Status({ value }: { value?: string }) {
  const v = (value || "unknown").toLowerCase();
  const tone = ["succeeded", "passed", "running", "available", "active", "open", "acknowledged"].includes(v) ? (v === "open" || v === "acknowledged" ? "warning" : "success") : ["failed", "error", "rejected", "unavailable"].includes(v) ? "danger" : "neutral";
  return <span className={`status ${tone}`}><span/> {value || "Unknown"}</span>;
}

function Card({ title, value, icon: Icon, detail }: { title:string; value:string|number; icon:any; detail?:string }) {
  return <article className="kpi-card"><div><p>{title}</p><h3>{value}</h3>{detail && <small>{detail}</small>}</div><div className="kpi-icon"><Icon size={19}/></div></article>;
}

function Panel({ title, action, children }: { title:string; action?:React.ReactNode; children:React.ReactNode }) {
  return <section className="panel"><header><h2>{title}</h2>{action}</header><div className="panel-body">{children}</div></section>;
}

function Loading() { return <div className="loading"><div className="spinner"/><span>Loading data…</span></div>; }
function Empty({ text="No records found" }: {text?:string}) { return <div className="empty"><Database size={22}/><span>{text}</span></div>; }

function useFetch<T>(loader: () => Promise<T>, deps: unknown[] = []) {
  const [data, setData] = useState<T>(); const [error, setError] = useState(""); const [loading, setLoading] = useState(true);
  async function run() { setLoading(true); setError(""); try { setData(await loader()); } catch(e) { setError(e instanceof Error ? e.message : "Unable to load data"); } finally { setLoading(false); } }
  useEffect(() => { run(); }, deps);
  return { data, error, loading, reload: run };
}

function Overview() {
  const refreshKey = useState(0)[0];
  const summary = useFetch(() => api.get<any>("/api/v1/overview"), [refreshKey]);
  const pipelines = useFetch(() => api.get<any[]>("/api/v1/observability/pipeline-trends?limit=100"), [refreshKey]);
  const quality = useFetch(() => api.get<any>("/api/v1/quality/statistics"), [refreshKey]);
  const batches = useFetch(() => api.get<Page<any>>("/api/v1/ingestion/batches?limit=100"), [refreshKey]);
  const issues = useFetch(() => api.get<Page<any>>("/api/v1/issues?limit=5"), [refreshKey]);
  const s = summary.data;
  const trendMap = new Map<string, any>();
  (pipelines.data || []).forEach(r => { const d=(r.started_at||"").slice(0,10)||"Unknown"; const x=trendMap.get(d)||{date:d,succeeded:0,failed:0,running:0}; if(r.status==="succeeded")x.succeeded++; if(r.status==="failed")x.failed++; if(r.status==="running")x.running++; trendMap.set(d,x); });
  const trends=[...trendMap.values()].reverse().slice(-14);
  const batchMap = new Map<string, number>();
  (batches.data?.items||[]).forEach(b=>{ const d=(b.started_at||"").slice(0,10)||"Unknown"; batchMap.set(d,(batchMap.get(d)||0)+(b.records_loaded||0)); });
  const batchTrends=[...batchMap.entries()].map(([date,records])=>({date,records})).reverse().slice(-14);

  return <><div className="page-heading"><div><p className="eyebrow">Operations center</p><h1>Platform Overview</h1></div><button className="icon-button" title="Refresh overview" onClick={()=>summary.reload()}><RefreshCw size={17}/></button></div>
  {summary.loading ? <Loading/> : summary.error ? <div className="alert error"><AlertTriangle size={16}/>{summary.error}</div> : s && <>
    <div className="kpi-grid">
      <Card title="Total datasets" value={s.total_datasets} icon={Database}/><Card title="Total pipelines" value={s.total_pipelines} icon={Workflow}/>
      <Card title="Successful runs" value={s.successful_pipeline_runs} icon={CheckCircle2}/><Card title="Failed runs" value={s.failed_pipeline_runs} icon={XCircle}/>
      <Card title="Running pipelines" value={s.running_pipeline_runs} icon={Clock3}/><Card title="Success rate" value={`${s.pipeline_success_rate_pct}%`} icon={Activity}/>
      <Card title="Records ingested" value={Number(s.records_ingested||0).toLocaleString()} icon={TableProperties}/><Card title="Failed quality checks" value={quality.data?.failed_checks ?? s.failed_quality_checks} icon={AlertTriangle}/>
      <Card title="Open issues" value={s.open_issues} icon={AlertTriangle}/><Card title="Active CDC" value={s.active_cdc_connectors} icon={CircleDot}/>
    </div>
    <div className="grid-two"><Panel title="Pipeline execution trend"><div className="chart"><ResponsiveContainer><AreaChart data={trends}><CartesianGrid strokeDasharray="3 3"/><XAxis dataKey="date"/><YAxis/><Tooltip/><Legend/><Area type="monotone" dataKey="succeeded" stroke="#22c55e" fill="#22c55e22"/><Area type="monotone" dataKey="failed" stroke="#ef4444" fill="#ef444422"/></AreaChart></ResponsiveContainer></div></Panel>
      <Panel title="Ingestion trend"><div className="chart"><ResponsiveContainer><BarChart data={batchTrends}><CartesianGrid strokeDasharray="3 3"/><XAxis dataKey="date"/><YAxis/><Tooltip/><Bar dataKey="records" fill="#3b82f6" radius={[4,4,0,0]}/></BarChart></ResponsiveContainer></div></Panel></div>
    <div className="grid-two"><Panel title="Quality summary"><div className="quality-bars"><div><span>Passed</span><strong>{quality.data?.passed_checks ?? 0}</strong></div><div><span>Failed</span><strong>{quality.data?.failed_checks ?? 0}</strong></div><div><span>Warning</span><strong>{quality.data?.warning_checks ?? 0}</strong></div></div></Panel>
      <Panel title="Recent issues">{issues.loading?<Loading/>:issues.error?<div className="alert error">{issues.error}</div>:!issues.data?.items.length?<Empty/>:<div className="compact-list">{issues.data.items.map((i:any)=><div key={i.id}><span><Status value={i.severity}/><b>{i.issue_detail?.title || i.rule_key || i.fingerprint}</b></span><small>{i.dataset_name}</small></div>)}</div>}</Panel></div>
  </>}
  </>;
}

function Table({ columns, rows }: { columns:{key:string;label:string;render?: (row:any)=>React.ReactNode}[]; rows:any[] }) {
  if (!rows.length) return <Empty/>;
  return <div className="table-wrap"><table><thead><tr>{columns.map(c=><th key={c.key}>{c.label}</th>)}</tr></thead><tbody>{rows.map((r,i)=><tr key={r.id||i}>{columns.map(c=><td key={c.key}>{c.render?c.render(r):String(r[c.key]??"—")}</td>)}</tr>)}</tbody></table></div>;
}

function Pipelines() {
  const [search, setSearch] = useState("");
  const { data, error, loading, reload } = useFetch(() => api.get<Page<any>>("/api/v1/pipelines?limit=100"));
  const [selected, setSelected] = useState<any>(null);
  const [runs, setRuns] = useState<any[]>([]);
  const [tasks, setTasks] = useState<any[]>([]);
  const [triggering, setTriggering] = useState("");

  async function open(p: any) {
    setSelected(p);
    try {
      const r = await api.get<Page<any>>(`/api/v1/pipelines/${p.id}/runs?limit=50`);
      setRuns(r.items || []);
      if (r.items?.[0]) {
        try {
          const t = await api.get<Page<any>>(`/api/v1/pipelines/runs/${r.items[0].id}/tasks?limit=200`);
          setTasks(t.items || []);
        } catch { setTasks([]); }
      } else { setTasks([]); }
    } catch { setRuns([]); setTasks([]); }
  }

  async function trigger(p: any) {
    if (!confirm(`Trigger pipeline "${p.name}"?`)) return;
    setTriggering(p.id);
    try {
      await api.post(`/api/v1/pipelines/${p.id}/trigger`);
      alert("Pipeline trigger request accepted.");
      reload();
      await open(p);
    } catch (e) { alert(e instanceof Error ? e.message : "Unable to trigger pipeline"); }
    finally { setTriggering(""); }
  }

  const items = (data?.items || []).filter((p: any) => p.name.toLowerCase().includes(search.toLowerCase()));

  return (
    <>
      <div className="page-heading">
        <div><p className="eyebrow">Orchestration</p><h1>Pipelines</h1></div>
        <button className="icon-button" onClick={reload}><RefreshCw size={17}/></button>
      </div>
      <Panel title="Pipeline definitions" action={<div className="search-box"><Search size={15}/><input placeholder="Search pipelines" value={search} onChange={(e) => setSearch(e.target.value)}/></div>}>
        {loading ? <Loading/> : error ? <div className="alert error">{error}</div> : (
          <Table
            columns={[
              { key: "name", label: "Pipeline", render: (r: any) => <button className="text-button" onClick={() => open(r)}>{r.name}</button> },
              { key: "description", label: "Description" },
              { key: "is_active", label: "Status", render: (r: any) => <Status value={r.is_active ? "active" : "inactive"}/> },
              { key: "actions", label: "Action", render: (r: any) => <button className="secondary" disabled={triggering === r.id} onClick={() => trigger(r)}>{triggering === r.id ? "Triggering…" : "Trigger"}</button> },
            ]}
            rows={items}
          />
        )}
      </Panel>
      {selected && (
        <Panel title={`${selected.name} — details`}>
          <div className="grid-two">
            <div>
              <h3>Execution history</h3>
              {!runs.length ? <Empty text="No execution history"/> : (
                <Table columns={[
                  { key: "status", label: "Status", render: (r: any) => <Status value={r.status}/> },
                  { key: "started_at", label: "Started" },
                  { key: "finished_at", label: "Finished" },
                  { key: "rows_written", label: "Rows written" },
                  { key: "error_message", label: "Error", render: (r: any) => <span className="truncate">{r.error_message || "—"}</span> },
                ]} rows={runs}/>
              )}
            </div>
            <div>
              <h3>Latest tasks</h3>
              {!tasks.length ? <Empty text="No Airflow task metadata"/> : (
                <Table columns={[
                  { key: "task_id", label: "Task" },
                  { key: "status", label: "Status", render: (r: any) => <Status value={r.status}/> },
                  { key: "try_number", label: "Attempt" },
                  { key: "duration_seconds", label: "Duration" },
                  { key: "error_detail", label: "Error", render: (r: any) => <span className="truncate">{r.error_detail || "—"}</span> },
                ]} rows={tasks}/>
              )}
            </div>
          </div>
        </Panel>
      )}
    </>
  );
}

function Ingestion(){
 const sources=useFetch(()=>api.get<Page<any>>("/api/v1/ingestion/sources?limit=100")); const batches=useFetch(()=>api.get<Page<any>>("/api/v1/ingestion/batches?limit=100")); const rejected=useFetch(()=>api.get<Page<any>>("/api/v1/ingestion/rejected-records?limit=100"));
 return <><div className="page-heading"><div><p className="eyebrow">Data movement</p><h1>Ingestion</h1></div><button className="icon-button" onClick={()=>{sources.reload();batches.reload();rejected.reload();}}><RefreshCw size={17}/></button></div>
 <Panel title="Configured sources">{sources.loading?<Loading/>:sources.error?<div className="alert error">{sources.error}</div>:<Table columns={[{key:"name",label:"Source"},{key:"source_type",label:"Type"},{key:"is_active",label:"Status",render:r=><Status value={r.is_active?"active":"inactive"}/>},{key:"updated_at",label:"Last updated"}]} rows={sources.data?.items||[]}/>}</Panel>
 <Panel title="Ingestion history">{batches.loading?<Loading/>:batches.error?<div className="alert error">{batches.error}</div>:<Table columns={[{key:"dataset_name",label:"Dataset"},{key:"source_name",label:"Source"},{key:"status",label:"Status",render:r=><Status value={r.status}/>},{key:"records_loaded",label:"Loaded"},{key:"records_rejected",label:"Rejected"},{key:"started_at",label:"Started"},{key:"watermark_after",label:"Watermark"},{key:"error_detail",label:"Error",render:r=><span className="truncate">{r.error_detail||"—"}</span>}]} rows={batches.data?.items||[]}/>}</Panel>
 <Panel title="Rejected records">{rejected.loading?<Loading/>:rejected.error?<div className="alert error">{rejected.error}</div>:<Table columns={[{key:"dataset_name",label:"Dataset"},{key:"record_key",label:"Record key"},{key:"rejection_reason",label:"Reason"},{key:"source_locator",label:"Source"},{key:"rejected_at",label:"Rejected at"}]} rows={rejected.data?.items||[]}/>}</Panel></>;
}

function Datasets(){const [search,setSearch]=useState(""); const [selected,setSelected]=useState<any>(null); const [detail,setDetail]=useState<any>(null); const catalog=useFetch(()=>api.get<Page<any>>("/api/v1/datasets?limit=200"));
 async function open(r:any){setSelected(r);try{const d=await api.get<any>(`/api/v1/datasets/${r.name}`);setDetail(d);}catch(e){setDetail({error:e instanceof Error?e.message:"Unable to load dataset"});}}
 const rows=(catalog.data?.items||[]).filter(r=>r.name.toLowerCase().includes(search.toLowerCase()));
 return <><div className="page-heading"><div><p className="eyebrow">Data catalogue</p><h1>Datasets</h1></div></div><div className="grid-two"><Panel title="Dataset catalogue" action={<div className="search-box"><Search size={15}/><input placeholder="Search datasets" value={search} onChange={e=>setSearch(e.target.value)}/></div>}>{catalog.loading?<Loading/>:catalog.error?<div className="alert error">{catalog.error}</div>:<Table columns={[{key:"name",label:"Dataset",render:r=><button className="text-button" onClick={()=>open(r)}>{r.name}</button>},{key:"schema_name",label:"Schema"},{key:"table_name",label:"Table"},{key:"updated_at",label:"Updated"}]} rows={rows}/>}</Panel><Panel title={selected?`${selected.name} — details`:"Dataset details"}>{!detail?<Empty text="Select a dataset"/>:detail.error?<div className="alert error">{detail.error}</div>:<div className="detail-grid"><div><small>Schema</small><b>{detail.schema_name}</b></div><div><small>Table</small><b>{detail.table_name}</b></div><div><small>Record count</small><b>{detail.record_count?.toLocaleString()}</b></div><div><small>Primary key</small><b>{detail.primary_key?.join(", ")||"—"}</b></div><div className="full"><small>Fields</small><code>{detail.fields?.join(", ")||"—"}</code></div></div>}</Panel></div></>;
}

function Quality(){const [dataset,setDataset]=useState(""); const rules=useFetch(()=>api.get<Page<any>>(`/api/v1/quality/rules?limit=200${dataset?`&dataset=${dataset}`:""}`),[dataset]); const checks=useFetch(()=>api.get<Page<any>>(`/api/v1/quality/checks?limit=100${dataset?`&dataset=${dataset}`:""}`),[dataset]); const stats=useFetch(()=>api.get<any>(`/api/v1/quality/statistics${dataset?`?dataset=${dataset}`:""}`),[dataset]);
 return <><div className="page-heading"><div><p className="eyebrow">Validation</p><h1>Data Quality</h1></div><select className="filter" value={dataset} onChange={e=>setDataset(e.target.value)}><option value="">All datasets</option>{["customers","orders","order_items","products","payments","inventory","shipments","returns"].map(d=><option key={d}>{d}</option>)}</select></div>
 {stats.loading?<Loading/>:stats.error?<div className="alert error">{stats.error}</div>:<div className="kpi-grid four"><Card title="Total checks" value={stats.data?.total_checks||0} icon={Activity}/><Card title="Passed" value={stats.data?.passed_checks||0} icon={CheckCircle2}/><Card title="Failed" value={stats.data?.failed_checks||0} icon={XCircle}/><Card title="Pass percentage" value={`${stats.data?.total_checks?((stats.data.passed_checks/stats.data.total_checks)*100).toFixed(1):0}%`} icon={BarChart3}/></div>}
 <Panel title="Quality rules">{rules.loading?<Loading/>:rules.error?<div className="alert error">{rules.error}</div>:<Table columns={[{key:"id",label:"Rule"},{key:"dataset",label:"Dataset"},{key:"column",label:"Column"},{key:"type",label:"Type"},{key:"severity",label:"Severity",render:r=><Status value={r.severity}/>},{key:"description",label:"Description"}]} rows={rules.data?.items||[]}/>}</Panel>
 <Panel title="Check history">{checks.loading?<Loading/>:checks.error?<div className="alert error">{checks.error}</div>:<Table columns={[{key:"dataset_name",label:"Dataset"},{key:"layer",label:"Layer"},{key:"status",label:"Status",render:r=><Status value={r.status}/>},{key:"records_evaluated",label:"Evaluated"},{key:"records_failed",label:"Failed"},{key:"started_at",label:"Started"},{key:"duration_seconds",label:"Duration"}]} rows={checks.data?.items||[]}/>}</Panel></>;
}

function Observability(){const freshness=useFetch(()=>api.get<any[]>("/api/v1/observability/freshness")); const volumes=useFetch(()=>api.get<Page<any>>("/api/v1/observability/volumes?limit=200")); const trends=useFetch(()=>api.get<any[]>("/api/v1/observability/pipeline-trends?limit=200"));
 const volumeData=(volumes.data?.items||[]).map(r=>({date:(r.observed_at||"").slice(0,10),value:r.metric_value,name:r.dataset_name,metric:r.metric_name})).reverse().slice(-30);
 return <><div className="page-heading"><div><p className="eyebrow">Monitoring</p><h1>Observability</h1></div></div>
 <Panel title="Freshness monitoring">{freshness.loading?<Loading/>:freshness.error?<div className="alert error">{freshness.error}</div>:<Table columns={[{key:"dataset_name",label:"Dataset"},{key:"layer",label:"Layer"},{key:"age_seconds",label:"Age (seconds)"},{key:"status",label:"Status",render:r=><Status value={r.status}/>},{key:"observed_at",label:"Observed"}]} rows={freshness.data||[]}/>}</Panel>
 <div className="grid-two"><Panel title="Volume history"><div className="chart"><ResponsiveContainer><LineChart data={volumeData}><CartesianGrid strokeDasharray="3 3"/><XAxis dataKey="date"/><YAxis/><Tooltip/><Line type="monotone" dataKey="value" stroke="#7c3aed"/></LineChart></ResponsiveContainer></div></Panel><Panel title="Pipeline health">{trends.loading?<Loading/>:trends.error?<div className="alert error">{trends.error}</div>:<Table columns={[{key:"dag_id",label:"DAG"},{key:"status",label:"Status",render:r=><Status value={r.status}/>},{key:"duration_seconds",label:"Duration"},{key:"retry_count",label:"Retries"},{key:"started_at",label:"Started"}]} rows={trends.data||[]}/>}</Panel></div></>;
}

function Issues(){const [statusFilter,setStatusFilter]=useState(""); const [severity,setSeverity]=useState(""); const issues=useFetch(()=>api.get<Page<any>>(`/api/v1/issues?limit=100${statusFilter?`&status=${statusFilter}`:""}${severity?`&severity=${severity}`:""}`),[statusFilter,severity]); const role=sessionStorage.getItem("dataops_user_role");
 async function update(issue:any,next:string){if(!confirm(`Change issue status to ${next}?`))return;try{await api.patch(`/api/v1/issues/${issue.id}`,{status:next,notes:"Updated from DataOps dashboard"});issues.reload();}catch(e){alert(e instanceof Error?e.message:"Unable to update issue");}}
 return <><div className="page-heading"><div><p className="eyebrow">Incident management</p><h1>Issues</h1></div><div className="filters"><select className="filter" value={statusFilter} onChange={e=>setStatusFilter(e.target.value)}><option value="">All statuses</option>{["open","acknowledged","resolved","ignored"].map(v=><option key={v}>{v}</option>)}</select><select className="filter" value={severity} onChange={e=>setSeverity(e.target.value)}><option value="">All severity</option>{["critical","high","medium","low"].map(v=><option key={v}>{v}</option>)}</select></div></div>
 <Panel title="Issue tracker">{issues.loading?<Loading/>:issues.error?<div className="alert error">{issues.error}</div>:<Table columns={[{key:"fingerprint",label:"Issue"},{key:"dataset_name",label:"Dataset"},{key:"severity",label:"Severity",render:r=><Status value={r.severity}/>},{key:"status",label:"Status",render:r=><Status value={r.status}/>},{key:"occurrence_count",label:"Occurrences"},{key:"last_seen_at",label:"Last seen"},{key:"actions",label:"Actions",render:r=>role==="admin"?<div className="row-actions"><button className="secondary" onClick={()=>update(r,"acknowledged")}>Acknowledge</button><button className="primary small" onClick={()=>update(r,"resolved")}>Resolve</button></div>:<span className="muted">Viewer</span>}]} rows={issues.data?.items||[]}/>}</Panel></>;
}

function CDC(){const connectors=useFetch(()=>api.get<any>("/api/v1/cdc/connectors?limit=100")); const consumer=useFetch(()=>api.get<any>("/api/v1/cdc/consumer")); const topics=useFetch(()=>api.get<any>("/api/v1/cdc/topics")); const events=useFetch(()=>api.get<Page<any>>("/api/v1/cdc/events?limit=100"));
 return <><div className="page-heading"><div><p className="eyebrow">Streaming</p><h1>CDC Monitoring</h1></div></div>
 <div className="grid-three"><Panel title="Connectors">{connectors.loading?<Loading/>:connectors.error?<div className="alert error">{connectors.error}</div>:connectors.data?.items?.length?<div className="compact-list">{connectors.data.items.map((c:any)=><div key={c.connector_name}><span><Server size={15}/><b>{c.connector_name}</b></span><Status value={c.status}/></div>)}</div>:<Empty/>}</Panel><Panel title="Consumer">{consumer.loading?<Loading/>:consumer.error?<div className="alert error">{consumer.error}</div>:consumer.data?.consumer?<div className="detail-grid"><div><small>Group</small><b>{consumer.data.consumer.consumer_group}</b></div><div><small>Status</small><Status value={consumer.data.consumer.status}/></div><div><small>Processed</small><b>{consumer.data.consumer.events_processed}</b></div><div><small>Rejected</small><b>{consumer.data.consumer.events_rejected}</b></div></div>:<Empty text={consumer.data?.status||"Consumer not started"}/>}</Panel><Panel title="Topics">{topics.loading?<Loading/>:topics.error?<div className="alert error">{topics.error}</div>:topics.data?.topics?.length?<div className="compact-list">{topics.data.topics.map((t:any)=><div key={t.name}><span><b>{t.name}</b></span><Status value={t.available?"available":"unavailable"}/></div>)}</div>:<Empty text={topics.data?.status||"No topic status"}/>}</Panel></div>
 <Panel title="Recent CDC events">{events.loading?<Loading/>:events.error?<div className="alert error">{events.error}</div>:<Table columns={[{key:"dataset_name",label:"Dataset"},{key:"operation",label:"Operation"},{key:"topic",label:"Topic"},{key:"partition_id",label:"Partition"},{key:"offset_id",label:"Offset"},{key:"status",label:"Status",render:r=><Status value={r.status}/>},{key:"received_at",label:"Received"},{key:"error_detail",label:"Error",render:r=><span className="truncate">{r.error_detail||"—"}</span>}]} rows={events.data?.items||[]}/>}</Panel></>;
}

function Lineage(){const [dataset,setDataset]=useState("customers"); const graph=useFetch(()=>api.get<any>(`/api/v1/lineage?dataset=${dataset}&limit=100`),[dataset]);
 return <><div className="page-heading"><div><p className="eyebrow">Data flow</p><h1>Data Lineage</h1></div><select className="filter" value={dataset} onChange={e=>setDataset(e.target.value)}>{["customers","orders","order_items","products","payments","inventory","shipments","returns"].map(d=><option key={d}>{d}</option>)}</select></div>
 <Panel title={`${dataset} lineage`}>{graph.loading?<Loading/>:graph.error?<div className="alert error">{graph.error}</div>:!graph.data?.nodes.length?<Empty/>:<div className="lineage"><div className="lineage-lanes">{["source","bronze","silver","gold"].map(layer=>{const nodes=graph.data.nodes.filter((n:any)=>n.type===layer||(n.type==="source"&&layer==="source")||(n.layer===layer));return <div className="lineage-lane" key={layer}><span>{layer}</span>{nodes.length?nodes.map((n:any)=><div className={`lineage-node ${n.layer||n.type}`} key={n.id}>{n.dataset||n.id}</div>):<div className="lineage-node neutral">No persisted node</div>}</div>})}</div><div className="edge-summary">{graph.data.edges.length} lineage edge(s) · {graph.data.transformations.length} transformation run(s)</div></div>}</Panel></>;
}

function Settings(){const [theme,setTheme]=useState(document.documentElement.dataset.theme||"dark"); useEffect(()=>{document.documentElement.dataset.theme=theme;localStorage.setItem("dataops_theme",theme)},[theme]);
 return <><div className="page-heading"><div><p className="eyebrow">Workspace</p><h1>Settings</h1></div></div><Panel title="Preferences"><div className="settings-grid"><div><small>Theme</small><button className="secondary" onClick={()=>setTheme(theme==="dark"?"light":"dark")}>{theme==="dark"?<Sun size={16}/>:<Moon size={16}/>} Switch to {theme==="dark"?"light":"dark"}</button></div><div><small>API base URL</small><b>{import.meta.env.VITE_API_BASE_URL||"http://127.0.0.1:8000"}</b></div><div><small>Authentication storage</small><b>Browser sessionStorage</b><p className="muted">For this JWT implementation, tokens expire when the browser session ends.</p></div></div></Panel></>;
}

function Shell(){
 const [collapsed,setCollapsed]=useState(false); const location=useLocation(); const navigate=useNavigate(); const role=sessionStorage.getItem("dataops_user_role")||"viewer";
 const title=nav.find(([_,path])=>path===location.pathname)?.[0]||"DataOps AI";
 useEffect(()=>{const theme=localStorage.getItem("dataops_theme")||"dark";document.documentElement.dataset.theme=theme},[]);
 function logout(){sessionStorage.clear();navigate("/login");}
 return <div className={`app-shell ${collapsed?"collapsed":""}`}><aside><div className="sidebar-brand"><div className="brand-mark"><Boxes size={20}/></div>{!collapsed&&<div><b>DataOps AI</b><small>Monitoring</small></div>}</div><nav>{nav.map(([label,path,Icon])=>{const active=location.pathname===path;return <NavLink key={path} to={path} className={active?"active":""} title={label}><Icon size={18}/>{!collapsed&&<span>{label}</span>}</NavLink>})}</nav><button className="collapse" onClick={()=>setCollapsed(!collapsed)}>{collapsed?<ChevronRight size={16}/>:<ChevronLeft size={16}/>}</button></aside>
 <div className="workspace"><header className="topbar"><div><p>Workspace / {title}</p><h1>{title}</h1></div><div className="top-actions"><div className="global-search"><Search size={15}/><input placeholder="Search…" onClick={()=>navigate("/datasets")}/></div><button className="icon-button" title="Notifications"><Bell size={17}/></button><div className="avatar" title={role}>{role.slice(0,1).toUpperCase()}</div><button className="icon-button" title="Logout" onClick={logout}><LogOut size={17}/></button></div></header><main className="content"><Routes><Route path="/" element={<Overview/>}/><Route path="/pipelines" element={<Pipelines/>}/><Route path="/ingestion" element={<Ingestion/>}/><Route path="/datasets" element={<Datasets/>}/><Route path="/quality" element={<Quality/>}/><Route path="/observability" element={<Observability/>}/><Route path="/issues" element={<Issues/>}/><Route path="/cdc" element={<CDC/>}/><Route path="/lineage" element={<Lineage/>}/><Route path="/settings" element={<Settings/>}/><Route path="*" element={<Navigate to="/"/>}/></Routes></main></div></div>;
}

function Protected(){return sessionStorage.getItem("dataops_access_token")?<Shell/>:<Navigate to="/login"/>}
export function App(){return <BrowserRouter><Routes><Route path="/login" element={<Login/>}/><Route path="/*" element={<Protected/>}/></Routes></BrowserRouter>}
export default App;
