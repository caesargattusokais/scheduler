import type {
  ActiveSession,
  AlertEpisodeView,
  AuditArchiveResult,
  AuditEntry,
  AuditIntegrity,
  CreateEventRequest,
  CreateTaskRequest,
  CreateDagRequest,
  Dag,
  DagDetail,
  DagRun,
  DagRunNode,
  DlqBulkResult,
  DlqRow,
  DlqSummary,
  Execution,
  ExecutionDetail,
  ExecutionSlo,
  ExecutionSummary,
  InboundEvent,
  LoginResponse,
  MeResponse,
  OperatorEntry,
  OutboundNotification,
  OutboundWebhook,
  Page,
  ParsedMetric,
  RunDetail,
  RuntimeConfigEntry,
  SessionsRevokeResult,
  Shard,
  StuckRow,
  ReclaimableShard,
  ReconcileDecision,
  Task,
  UpdateTaskRequest,
  UpsertOperatorRequest,
  WebhookRequest,
} from './types';

// 清理旧版自报身份的残留 key(原 localStorage 'scheduler.operator');会话身份现由 HttpOnly cookie 承载。
localStorage.removeItem('scheduler.operator');

/** 认证错误友好化:后端 message 是英文固定文案,这里翻译成中文;未知文案原样透出,无 message 则按状态码兜底。 */
async function authError(res: Response): Promise<Error> {
  let serverMsg = '';
  try {
    const body = (await res.json()) as { message?: string };
    if (body && typeof body.message === 'string' && body.message) serverMsg = body.message;
  } catch { /* 非 JSON 体,忽略走兜底 */ }
  const fallback: Record<number, string> = {
    400: '操作者名或密码不符合要求:名字须为 2–32 位字母/数字/点/连字符/下划线,密码至少 8 位且包含数字',
    401: '操作者名或密码不正确',
    409: '该操作者名已被占用,或注册尝试过于频繁,请换个名字或稍后再试',
    429: '尝试过于频繁,请稍后再试',
  };
  // 后端固定文案 → 中文(AuthService/PasswordPolicy 的既有 message,勿与后端文案脱钩)。
  const zh: Array<[string, string]> = [
    ['operator name already taken', '该操作者名已被占用,请换个名字或直接登录'],
    ['registration attempts locked (backoff)', '注册尝试过于频繁,请稍后再试'],
    ['operator name must be 2-32 chars', '名字须为 2–32 位字母/数字/点/连字符/下划线'],
    ['password must contain at least one digit', '密码须至少包含一个数字'],
    ['password must be at least', '密码长度不足'],
  ];
  const msg = serverMsg && zh.find(([en]) => serverMsg.startsWith(en))?.[1]
    || serverMsg
    || fallback[res.status]
    || `请求失败(HTTP ${res.status})`;
  return new Error(msg);
}

async function req<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, {
    // 同源 fetch 自动携带 HttpOnly 会话 cookie(Path=/api),无需 credentials 标志。
    headers: {
      ...(init?.body ? { 'Content-Type': 'application/json' } : {}),
      ...(init?.headers as Record<string, string> | undefined),
    },
    ...init,
  });
  if (!res.ok) throw new Error(`${res.status} ${await res.text()}`);
  if (res.status === 204) return undefined as T; // 无响应体(如 DELETE)
  return res.json() as Promise<T>;
}

// ---- 认证(强认证:HttpOnly 会话 cookie,浏览器自动存储/携带) ----
/** 登录:POST /auth/login。浏览器据 Set-Cookie 自动落 HttpOnly 会话 cookie(本函数不手动读 cookie)。失败抛友好中文文案(见 authError)。 */
export const login = async (name: string, password: string): Promise<LoginResponse> => {
  const res = await fetch('/api/v1/auth/login', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ name, password }),
  });
  if (!res.ok) throw await authError(res);
  return res.json() as Promise<LoginResponse>;
};
/**
 * 自助注册:POST /auth/register。建 OPERATOR 活跃账号 + 注册即登录(响应同 login)。
 * 名字格式/口令策略违反 → 400;名字已占用/注册退避 → 409。失败抛友好中文文案(见 authError)。
 */
export const register = async (name: string, password: string): Promise<LoginResponse> => {
  const res = await fetch('/api/v1/auth/register', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ name, password }),
  });
  if (!res.ok) throw await authError(res);
  return res.json() as Promise<LoginResponse>;
};
/** 当前会话身份:401 → 未认证(AuthGate 据此跳登录页)。 */
export const me = (): Promise<MeResponse> => req<MeResponse>('/api/v1/auth/me');
/** 登出:注销服务端会话并清除 cookie。 */
export const logout = (): Promise<void> => req<void>('/api/v1/auth/logout', { method: 'POST' });
/** 设密码(ADMIN 专属服务端收口):成功后该操作者的既有会话被撤销,需重新登录。 */
export const setPassword = (name: string, password: string): Promise<void> =>
  req<void>(`/api/v1/operators/${encodeURIComponent(name)}/password`, {
    method: 'POST',
    body: JSON.stringify({ password }),
  });

// ---- 自助改密(登录态自证)+ 首登强制改密 ----
/** 自助改密:验当前密 + 落新密 + 撤销旧会话 + 无缝签发新会话(cookie 自动更新)。成功必清服务端 must_change 标。
 *  当前密不符 → 后端 401;新密过短 → 400。返回 200 {operator, expiresAt}(同登录形)。 */
export const changePassword = (currentPassword: string, newPassword: string): Promise<LoginResponse> =>
  req<LoginResponse>('/api/v1/auth/change-password', { method: 'POST', body: JSON.stringify({ currentPassword, newPassword }) });

// 首登强制改密":登录时若 mustChangePassword=true,把本次提交的(共享默认)口令暂存,交 ForcePasswordChange 预填当前密,
// 免去重输默认口令。仅内存、一次性消费;页面刷新则失效(回到须自填当前密)。
let pendingCurrentPassword: string | null = null;
export function setPendingCurrentPassword(pw: string): void {
  pendingCurrentPassword = pw;
}
export function consumePendingCurrentPassword(): string | null {
  const p = pendingCurrentPassword;
  pendingCurrentPassword = null;
  return p;
}

/** 把可选查询参数拼成查询串(空值/空串跳过)。 */
function qstr(p: object): string {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(p)) {
    if (v !== undefined && v !== null && v !== '') q.set(k, String(v));
  }
  const s = q.toString();
  return s ? `?${s}` : '';
}

// ---- 任务 ----
export interface ListTasksParams {
  name?: string;
  paused?: boolean;
  limit?: number;
  offset?: number;
}
export const listTasks = (p: ListTasksParams = {}): Promise<Page<Task>> =>
  req<Page<Task>>(`/api/v1/tasks${qstr(p)}`);
/** 已注册 handler 的 ref 列表,供任务表单下拉框枚举。 */
export const listHandlerRefs = () => req<string[]>('/api/v1/handlers');
export const createTask = (b: CreateTaskRequest) =>
  req<Task>('/api/v1/tasks', { method: 'POST', body: JSON.stringify(b) });
export const updateTask = (id: number, b: UpdateTaskRequest) =>
  req<Task>(`/api/v1/tasks/${id}`, { method: 'PUT', body: JSON.stringify(b) });
export const pauseTask = (id: number) => req<Task>(`/api/v1/tasks/${id}/pause`, { method: 'POST' });
export const resumeTask = (id: number) => req<Task>(`/api/v1/tasks/${id}/resume`, { method: 'POST' });
export const triggerTask = (id: number) => req<Execution>(`/api/v1/tasks/${id}/trigger`, { method: 'POST' });
/** 删除任务:仅当无执行记录且未被 DAG 引用(否则后端 409);成功 → 204。 */
export const deleteTask = (id: number) =>
  req<void>(`/api/v1/tasks/${id}`, { method: 'DELETE' });

/** DLQ 治理:读某任务的自动重放上限(0=不自动重放)。 */
export const getTaskDlqReplays = (id: number) =>
  req<number>(`/api/v1/tasks/${id}/dlq-replays`);
/** DLQ 治理:写某任务的自动重放上限(≥0),返回写入后的值。 */
export const setTaskDlqReplays = (id: number, maxReplays: number) =>
  req<number>(`/api/v1/tasks/${id}/dlq-replays`, { method: 'POST', body: JSON.stringify({ maxReplays }) });

export interface ListExecutionsParams {
  taskId?: number;
  status?: string;
  from?: string; // ISO-8601 with offset
  to?: string;   // ISO-8601 with offset
  limit?: number;
  offset?: number;
}

export const listExecutions = (p: ListExecutionsParams = {}): Promise<Page<Execution>> =>
  req<Page<Execution>>(`/api/v1/executions${qstr(p)}`);

/** 执行页控制面快照:一次取齐总量 / 近 24h / 状态分布 / 热点任务。 */
export const getExecutionSummary = (): Promise<ExecutionSummary> =>
  req<ExecutionSummary>('/api/v1/executions/summary');

export const getExecutionDetail = (id: number) =>
  req<ExecutionDetail>(`/api/v1/executions/${id}`);

export const cancelExecution = (id: number) =>
  req<Execution>(`/api/v1/executions/${id}/cancel`, { method: 'POST' });
/** M6.5 真重跑:引用某一轮终态执行,复制其 args 新建一轮并溯源(rerun_of)。源非终态 → 后端 409。 */
export const rerunExecution = (id: number) =>
  req<Execution>(`/api/v1/executions/${id}/rerun`, { method: 'POST' });

export interface ListDlqParams {
  taskId?: number;
  limit?: number;
  offset?: number;
}
export const getDlq = (p: ListDlqParams = {}): Promise<Page<DlqRow>> =>
  req<Page<DlqRow>>(`/api/v1/executions/dlq${qstr(p)}`);

/** DLQ 聚合快照:总量 + 按任务 + 按归一化根因 + 最早一条。治理页头部用,一次请求替代逐页翻表。 */
export const getDlqSummary = (): Promise<DlqSummary> =>
  req<DlqSummary>('/api/v1/executions/dlq/summary');

/** 批量重排死信:一次处置一整组(上限 200)。非死信/已被他人处置的 id 静默跳过,重复点同一组幂等。 */
export const requeueDlqBatch = (shardIds: number[]): Promise<DlqBulkResult> =>
  req<DlqBulkResult>('/api/v1/executions/dlq/requeue', {
    method: 'POST', body: JSON.stringify({ shardIds }),
  });

export const requeueShard = (shardId: number) =>
  req<Shard>(`/api/v1/executions/shards/${shardId}/requeue`, { method: 'POST' });

/** E2-B 卡死视图:属主仍 ALIVE 但已超运行预算的 RUNNING 分片(只读,驱动卡死页)。 */
export const getStuck = (p: { taskId?: number; limit?: number; offset?: number } = {}): Promise<Page<StuckRow>> =>
  req<Page<StuckRow>>(`/api/v1/executions/stuck${qstr(p)}`);

/** E2-B 强制放弃:属主必须已非 ALIVE(后端 409 兜底);需先停 worker。 */
export const forceAbandonShard = (shardId: number) =>
  req<Shard>(`/api/v1/executions/shards/${shardId}/abandon`, { method: 'POST' });

// ---- E3 对账可观测(只读)----
export interface ListReconcileBacklogParams { taskId?: number; limit?: number; offset?: number; }
/** 待回收积压明细(对账积压页)。 */
export const getReconcileBacklog = (p: ListReconcileBacklogParams = {}): Promise<Page<ReclaimableShard>> =>
  req<Page<ReclaimableShard>>(`/api/v1/reconcile/backlog${qstr(p)}`);
/** 最近决策流水(对账流水页)。 */
export const getReconcileActivity = (p: { limit?: number; offset?: number } = {}): Promise<Page<ReconcileDecision>> =>
  req<Page<ReconcileDecision>>(`/api/v1/reconcile/activity${qstr(p)}`);

// ---- DAG ----
export interface ListDagsParams {
  name?: string;
  limit?: number;
  offset?: number;
}
export const listDags = (p: ListDagsParams = {}): Promise<Page<Dag>> =>
  req<Page<Dag>>(`/api/v1/dags${qstr(p)}`);
/** 建工作流:DAG 定义是数据,仅存 dag/dag_node/dag_edge 三表,不改代码。 */
export const createDag = (b: CreateDagRequest) =>
  req<Dag>('/api/v1/dags', { method: 'POST', body: JSON.stringify(b) });
/** 1c 编辑工作流:整份定义重写 + version++(镜像 PUT /dags/{id});已封印批次不受影响。 */
export const updateDag = (id: number, b: CreateDagRequest) =>
  req<Dag>(`/api/v1/dags/${id}`, { method: 'PUT', body: JSON.stringify(b) });
export const getDag = (id: number) => req<DagDetail>(`/api/v1/dags/${id}`);
export const pauseDag = (id: number) => req<Dag>(`/api/v1/dags/${id}/pause`, { method: 'POST' });
export const resumeDag = (id: number) => req<Dag>(`/api/v1/dags/${id}/resume`, { method: 'POST' });
export const triggerDag = (id: number) => req<DagRun>(`/api/v1/dags/${id}/trigger`, { method: 'POST' });
export interface ListDagRunsParams {
  dagId?: number;
  status?: string;
  limit?: number;
  offset?: number;
}
export const listDagRuns = (p: ListDagRunsParams = {}): Promise<Page<DagRun>> =>
  req<Page<DagRun>>(`/api/v1/dags/runs${qstr(p)}`);
export const getRunDetail = (runId: number) => req<RunDetail>(`/api/v1/dags/runs/${runId}`);
export const cancelRun = (runId: number) =>
  req<RunDetail>(`/api/v1/dags/runs/${runId}/cancel`, { method: 'POST' });
export const rerunNode = (runId: number, nodeId: number) =>
  req<DagRunNode>(`/api/v1/dags/runs/${runId}/nodes/${nodeId}/rerun`, { method: 'POST' });

// ---- 指标(只读 /actuator/prometheus, spec §1.5) ----
export const parsePrometheus = (text: string): ParsedMetric[] => {
  const out: ParsedMetric[] = [];
  for (const raw of text.split('\n')) {
    const line = raw.trim();
    if (!line || line.startsWith('#') || line === 'help' || !line.length) continue;
    const space = line.lastIndexOf(' ');
    if (space < 0) continue;
    const head = line.slice(0, space);
    const value = Number(line.slice(space + 1));
    if (Number.isNaN(value)) continue;
    const brace = head.indexOf('{');
    if (brace === -1) { out.push({ name: head, tags: {}, value }); continue; }
    const name = head.slice(0, brace);
    const tags: Record<string, string> = {};
    for (const pair of head.slice(brace + 1, -1).split(',')) {
      const eq = pair.indexOf('=');
      if (eq > 0) tags[pair.slice(0, eq).trim()] = pair.slice(eq + 1).replace(/^"|"$/g, '');
    }
    out.push({ name, tags, value });
  }
  return out;
};
export const fetchMetrics = async (): Promise<ParsedMetric[]> => {
  const res = await fetch('/actuator/prometheus');
  if (!res.ok) throw new Error(`${res.status} ${await res.text()}`);
  return parsePrometheus(await res.text());
};
// ---- 4-2 执行 SLO 快照(DB 聚合,补流式 gauge 没有的维度)——近窗父延迟/分片均长/per-task/失败细分。
export const getExecutionSlo = (windowSeconds?: number) =>
  req<ExecutionSlo>(`/api/v1/metrics/executions${windowSeconds ? `?windowSeconds=${windowSeconds}` : ''}`);

// ---- 审计(只读) ----
export interface ListAuditsParams {
  operator?: string;
  action?: string;
  targetType?: string;
  targetId?: number;
  from?: string; // ISO-8601 with offset
  to?: string;
  hasDiff?: boolean; // true → 仅真正改过字段的行(diff 非空对象)
  diffField?: string; // 顶层 JSONB 键:改过该字段的行(如 "cron")
  beforeField?: string; // 顶层 JSONB 键:操作前快照含该字段的行(如 "shardCount")
  metaField?: string; // 顶层 JSONB 键:meta 含该字段的行
  limit?: number;
  offset?: number;
}
export const listAudits = (p: ListAuditsParams = {}): Promise<Page<AuditEntry>> =>
  req<Page<AuditEntry>>(`/api/v1/audits${qstr(p)}`);
/** 审计页动作筛选下拉数据源:app_audit 中实际出现过的动作(distinct 字母序),随数据自动更新。 */
export const listAuditActions = () => req<string[]>('/api/v1/audits/actions');
/** 审计取证链完整性:全量入链且无篡改 → verified。 */
export const getAuditIntegrity = () => req<AuditIntegrity>('/api/v1/audits/integrity');
/** 归档 occurred_at 早于 olderThan(ISO)的审计行,即删即重链(ADMIN 专属)。返回本次归档行数。 */
export const archiveAudits = (olderThan: string, limit?: number) =>
  req<AuditArchiveResult>(`/api/v1/audits/archive?olderThan=${encodeURIComponent(olderThan)}${limit ? `&limit=${limit}` : ''}`, { method: 'POST' });

// ---- 操作者目录(仅 ADMIN,OperatorInterceptor 收口) ----
export const listOperators = () => req<OperatorEntry[]>('/api/v1/operators');
export const upsertOperator = (b: UpsertOperatorRequest) =>
  req<OperatorEntry>('/api/v1/operators', { method: 'POST', body: JSON.stringify(b) });
export const deactivateOperator = (name: string) =>
  req<void>(`/api/v1/operators/${encodeURIComponent(name)}/deactivate`, { method: 'POST' });
/** 列操作者活动会话(ADMIN):未撤销且未过期;每条含截断哈希展示键 + 建立/到期时刻。 */
export const listSessions = (name: string) =>
  req<ActiveSession[]>(`/api/v1/operators/${encodeURIComponent(name)}/sessions`);
/** 强制登出(ADMIN):撤销该操作者全部活动会话(疑似受攻陷时当下中止),返回本次撤销数并留审计。 */
export const revokeSessions = (name: string) =>
  req<SessionsRevokeResult>(`/api/v1/operators/${encodeURIComponent(name)}/sessions/revoke`, { method: 'POST' });

// ---- 3b 入站事件(事件触发) ----
export interface ListEventsParams { limit?: number; offset?: number; }
/** 入站事件列表(按 id 降序):观察每条事件的路由分派状态。 */
export const listEvents = (p: ListEventsParams = {}): Promise<Page<InboundEvent>> =>
  req<Page<InboundEvent>>(`/api/v1/events${qstr(p)}`);
/** 提交事件:落 PENDING 待事件引擎分派(dedupeKey 重放幂等,命中既有行)。 */
export const postEvent = (b: CreateEventRequest) =>
  req<InboundEvent>('/api/v1/events', { method: 'POST', body: JSON.stringify(b) });
/** 系统真实出现过的 route key 去重列表(任务表单事件路由下拉候选)。 */
export const listEventRoutes = (): Promise<string[]> => req<string[]>('/api/v1/events/routes');

// ---- 4-1 通知告警闭环:webhook 订阅 CRUD(写 ADMIN)+ 投递历史(读) ----
/** 订阅端点列表(读开放)。 */
export const listWebhooks = () => req<OutboundWebhook[]>('/api/v1/webhooks');
/** 新建订阅(ADMIN):url 必填;kinds 缺省空 = 订阅全部。 */
export const createWebhook = (b: WebhookRequest) =>
  req<OutboundWebhook>('/api/v1/webhooks', { method: 'POST', body: JSON.stringify(b) });
/** 更新订阅(ADMIN)。 */
export const updateWebhook = (id: number, b: WebhookRequest) =>
  req<OutboundWebhook>(`/api/v1/webhooks/${id}`, { method: 'PUT', body: JSON.stringify(b) });
/** 删除订阅(ADMIN)。 */
export const deleteWebhook = (id: number) =>
  req<void>(`/api/v1/webhooks/${id}`, { method: 'DELETE' });
export interface ListNotificationsParams { kind?: string; status?: string; limit?: number; offset?: number; }
/** 投递历史分页(读):按 kind/status 过滤,created_at DESC。 */
export const listNotifications = (p: ListNotificationsParams = {}): Promise<Page<OutboundNotification>> =>
  req<Page<OutboundNotification>>(`/api/v1/notifications${qstr(p)}`);

// ---- 告警 episode(只读,AlertEngine 后端迁移):OPEN 活动列表 + RESOLVED 历史分页 ----
/** 当前打开的告警 episode(status='OPEN',小量非分页列表,可为空)。 */
export const listAlertEpisodes = (): Promise<AlertEpisodeView[]> =>
  req<AlertEpisodeView[]>('/api/v1/alerts/active');
/** 已解决告警历史分页(status='RESOLVED')。 */
export const listAlertHistory = (p: { limit?: number; offset?: number } = {}): Promise<Page<AlertEpisodeView>> =>
  req<Page<AlertEpisodeView>>(`/api/v1/alerts/history${qstr(p)}`);

/** 写操作错误:告警端点的 409 message 已是可直接展示的中文(「该告警已被 bob 认领」),
 *  优先透出;无 message 才按状态码兜底。区别于 authError 里的英文文案映射表。 */
async function actionError(res: Response): Promise<Error> {
  let serverMsg = '';
  try {
    const body = (await res.json()) as { message?: string };
    if (body && typeof body.message === 'string' && body.message) serverMsg = body.message;
  } catch { /* 非 JSON 体,忽略走兜底 */ }
  const fallback: Record<number, string> = {
    401: '登录已失效,请重新登录',
    404: '该告警不存在或已被清理',
    409: '告警状态已变化,请刷新后重试',
  };
  return new Error(serverMsg || fallback[res.status] || `操作失败(HTTP ${res.status})`);
}

/**
 * 认领告警(标记「谁在处理」)。这不是「解决」——告警是否恢复仍由后端 AlertEngine 按真实信号判定。
 * takeover=true 表示从别人手里接手;已被他人认领且未显式接手时后端返回 409,message 里点名持有人。
 */
export const ackAlert = async (id: number, takeover = false): Promise<AlertEpisodeView> => {
  const res = await fetch(`/api/v1/alerts/${id}/ack`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ takeover }),
  });
  if (!res.ok) throw await actionError(res);
  return res.json() as Promise<AlertEpisodeView>;
};

/** 解除认领(放弃处理 / 处理完但信号尚未回落)。幂等:本就无人认领时后端原样返回。 */
export const unackAlert = async (id: number): Promise<AlertEpisodeView> => {
  const res = await fetch(`/api/v1/alerts/${id}/unack`, { method: 'POST' });
  if (!res.ok) throw await actionError(res);
  return res.json() as Promise<AlertEpisodeView>;
};

// ---- 运行时设置(热键,DB 覆盖重载):GET 列全部;PUT 改值(ADMIN,写记审计) ----
/** 列出全部运行时热键:包含默认值与 DB 覆盖来源/操作者/时间(读侧全量展示)。 */
export const listRuntimeConfig = (): Promise<RuntimeConfigEntry[]> =>
  req<RuntimeConfigEntry[]>('/api/v1/runtime-config');
/** 改某热键 DB 值(ADMIN;写经审计,下一调度拍生效,无需重启)。返回写入后的完整条目。 */
export const setRuntimeConfig = (key: string, value: string): Promise<RuntimeConfigEntry> =>
  req<RuntimeConfigEntry>(`/api/v1/runtime-config/${encodeURIComponent(key)}`, {
    method: 'PUT',
    body: JSON.stringify({ value }),
  });
