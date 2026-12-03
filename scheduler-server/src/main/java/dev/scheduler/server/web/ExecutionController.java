package dev.scheduler.server.web;

import dev.scheduler.core.Execution;
import dev.scheduler.core.ExecutionStatus;
import dev.scheduler.core.IdempotencyKeys;
import dev.scheduler.core.Shard;
import dev.scheduler.core.TargetType;
import dev.scheduler.persistence.DlqSummary;
import dev.scheduler.persistence.ExecutionRepository;
import dev.scheduler.persistence.ShardRepository;
import dev.scheduler.persistence.TaskRef;
import dev.scheduler.persistence.WorkerRepository;
import dev.scheduler.server.security.CurrentOperator;
import dev.scheduler.server.service.AuditRecorder;
import dev.scheduler.server.service.DlqView;
import dev.scheduler.server.service.ExecutionDetail;
import dev.scheduler.server.service.ExecutionQueryService;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** 执行控制面(spec §5.1):列表/详情/取消/死信。
 *  M3 真正认领/运行单元是 execution_shard;父 execution 为 header(只存 DUE→终态,controller 从不写其 RUNNING)。
 *  取消:父级联(仍有 RUNNING shard → 协作取消 202,否则直取消 200);详情派生父 status(RUNNING);
 *  DLQ 列 shard;/shards/{id}/requeue 重排死信 shard(execution 级 requeue 已随 M3 移除)。 */
@RestController
@RequestMapping("/api/v1/executions")
public class ExecutionController {

  private final ExecutionRepository executions;
  private final ShardRepository shards;
  private final WorkerRepository workers;
  private final ExecutionQueryService queryService;
  private final AuditRecorder auditor;
  private final CurrentOperator current;
  /** 活性窗(秒):卡死视图与强制放弃的活体门与 Reconciler 同源(scheduler.worker.stale-after-seconds,spec §12)。 */
  private final int staleAfterSeconds;

  /** E2-B 卡死视图行(persistence StuckShard + task 名/handlerRef + 派生超龄秒)。 */
  public record StuckView(long shardId, long executionId, int shardIndex, String taskName,
                          String handlerRef, String workerId, int attempt, Instant startedAt,
                          long ageSeconds, long timeoutSeconds, Instant lastProgressAt,
                          long progressAgeSeconds, Integer progressTimeoutSeconds) {}

  public ExecutionController(ExecutionRepository executions, ShardRepository shards,
                             WorkerRepository workers, JdbcTemplate jdbc, AuditRecorder auditor,
                             CurrentOperator current,
                             @Value("${scheduler.worker.stale-after-seconds:30}") int staleAfterSeconds) {
    this.executions = executions;
    this.shards = shards;
    this.workers = workers;
    this.queryService = new ExecutionQueryService(jdbc, executions, shards);
    this.auditor = auditor;
    this.current = current;
    this.staleAfterSeconds = staleAfterSeconds;
  }

  @GetMapping
  public Page<Execution> list(
      @RequestParam(required = false) Long taskId,
      @RequestParam(required = false) String status,
      @RequestParam(required = false) String from,
      @RequestParam(required = false) String to,
      @RequestParam(required = false) Integer limit,
      @RequestParam(required = false) Integer offset) {
    return queryService.list(taskId, status,
        parseInstant(from), parseInstant(to), limit, offset);
  }

  /** 执行页聚合快照:总量 / 近 24h / 按状态 / 热点任务,供控制面 hero 与分布条一次取齐。 */
  @GetMapping("/summary")
  public ExecutionQueryService.ExecutionSummary summary() {
    return queryService.summary();
  }

  private static Instant parseInstant(String s) {
    if (s == null || s.isBlank()) return null;
    try {
      return Instant.parse(s); // ISO-8601 带偏移
    } catch (DateTimeParseException e) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
          "invalid `from`/`to` (expected ISO-8601 with offset): " + s);
    }
  }

  /** 详情:父 header + 其分片;展示的父 status 为派生值(非终态父且含 RUNNING shard → 读作 RUNNING)。 */
  @GetMapping("/{id}")
  public ExecutionDetail get(@PathVariable long id) {
    return queryService.getDetail(id).orElseThrow(() -> notFound("execution " + id));
  }

  /** 可被重跑的源轮状态:终态(SUCCESS/PARTIAL_SUCCESS/FAILED/CANCELED)或 ORPHANED(已结束、不可复原地)轮。 */
  private static final Set<ExecutionStatus> RERUNNABLE =
      Set.of(ExecutionStatus.SUCCESS, ExecutionStatus.PARTIAL_SUCCESS, ExecutionStatus.FAILED,
          ExecutionStatus.CANCELED, ExecutionStatus.ORPHANED);

  /**
   * 重跑指定一轮执行(M6.5 真重跑):引用该源轮,复制其 args 并落 rerun_of 溯源,新建一轮父 + 全部分片。
   * 源轮不存在 → 404;源轮非终态(DUE/RUNNING)→ 409。同一源轮可多次重跑,每次生成独立一轮(键 rerun:&lt;srcId&gt;:&lt;uuid&gt;)。
   */
  @PostMapping("/{id}/rerun")
  public ResponseEntity<Execution> rerun(
      @PathVariable long id,
      @RequestParam(value = "idempotencyKey", required = false) String idempotencyKey) {
    Execution source = executions.findById(id).orElseThrow(() -> notFound("execution " + id));
    if (!RERUNNABLE.contains(source.status())) {
      throw new ResponseStatusException(HttpStatus.CONFLICT,
          "execution " + id + " is " + source.status() + " and cannot be rerun (only terminal/orphaned can)");
    }
    String suffix = idempotencyKey != null ? idempotencyKey : UUID.randomUUID().toString();
    String key = IdempotencyKeys.forTaskRerun(source.id(), suffix);
    Execution created = shards.createParentWithShards(
        source.taskId(), key, source.shardCount(), source.args(), source.id());
    auditor.record(current.get(), "execution.rerun", TargetType.EXECUTION, created.id(), Map.of(), null, executionBefore(source));
    return ResponseEntity.status(HttpStatus.CREATED).body(created);
  }

  /** DLQ 列表:FAILED 且已标 dead_letter 标记的分片,taskId 过滤 + limit/offset 分页。
   *  每行补所属任务名/handlerRef 与该分片最近一次失败日志(failureDetail),供诊断页展示。 */
  @GetMapping("/dlq")
  public Page<DlqView> dlq(
      @RequestParam(required = false) Long taskId,
      @RequestParam(required = false) Integer limit,
      @RequestParam(required = false) Integer offset) {
    Paging p = Paging.of(limit, offset);
    List<Shard> ss = shards.findDeathLetterShards(taskId, p.limit(), p.offset());
    long total = shards.countDeathLetterShards(taskId);
    List<Long> ids = ss.stream().map(Shard::id).toList();
    Map<Long, String> failed = shards.findFailureDetailsByShardIds(ids);
    Map<Long, TaskRef> refs = shards.findTaskRefsByShardIds(ids);
    List<DlqView> items = ss.stream().map(s -> {
      TaskRef r = refs.get(s.id());
      return new DlqView(
          s.id(), s.executionId(), s.shardIndex(), s.shardData(), s.status(), s.attempt(),
          s.workerId(), s.leaseUntil(), s.nextRetryAt(), s.cancelRequested(), s.deadLetter(),
          s.startedAt(), s.finishedAt(), s.resultPayload(),
          r == null ? null : r.name(), r == null ? null : r.handlerRef(), failed.get(s.id()));
    }).toList();
    return new Page<>(items, total, p.offset(), p.limit());
  }

  /**
   * 死信分片手动重新入队:FAILED shard → DUE 复位 attempt=0/next_retry_at=NULL/dead_letter=false,返回 200 + 现态。
   * 分片不存在 → 404;存在但已非 FAILED → 409。
   */
  @PostMapping("/shards/{shardId}/requeue")
  public ResponseEntity<Shard> requeue(
      @PathVariable long shardId) {
    Shard s = shards.findShard(shardId).orElseThrow(() -> notFound("shard " + shardId));
    if (s.status() != ExecutionStatus.FAILED) {
      throw new ResponseStatusException(HttpStatus.CONFLICT,
          "shard " + shardId + " is " + s.status() + " and cannot be requeued (only FAILED can)");
    }
    shards.requeueShard(shardId);
    auditor.record(current.get(), "shard.requeue", TargetType.SHARD, shardId, Map.of(), null, shardBefore(s));
    return ResponseEntity.ok(
        shards.findShard(shardId).orElseThrow(() -> notFound("shard " + shardId)));
  }

  /** 单次批量重排的硬上限:一次点击最多处置 200 条。队列可能上千条,但不给「一键清空」——
   *  同一根因未修时批量重放只会把分片再刷一轮失败,分批处置逼着人先看一眼原因。 */
  private static final int DLQ_BULK_MAX = 200;

  /** 批量重排请求(显式 id 列表,不按「任务全部」隐式选择:处置范围必须与屏幕上看到的一致)。 */
  public record DlqBulkRequeueRequest(List<Long> shardIds) {}

  /** 批量重排结果:真正重排的条数 + 被守卫跳过的条数(竞态/已被他人处置/已非死信)。 */
  public record DlqBulkRequeueResult(int requeued, int skipped) {}

  /** DLQ 聚合快照(治理页头部):谁在吐、什么根因、积压多久。只读,不做权限区分。 */
  @GetMapping("/dlq/summary")
  public DlqSummary dlqSummary() {
    return shards.dlqSummary();
  }

  /**
   * 批量重排死信:一次点击把屏幕上这一组同因分片全部放回队列。
   *
   * <p>为什么需要它:死信往往成百上千条同根因,逐条点「重放出队」在实际运维里等于没做处置能力。
   * 但也不提供无限量清空 —— 上限 {@value #DLQ_BULK_MAX} 条,且只对仍在死信态的分片生效(CAS 在仓储层),
   * 重复点击同一组幂等。</p>
   *
   * <p>审计记一条(dlq.bulk_requeue,target=NONE):批量动作没有单一资源可归属,
   * meta 里带条数与前 20 个 shardId 供事后追查。</p>
   */
  @PostMapping("/dlq/requeue")
  public DlqBulkRequeueResult bulkRequeue(@RequestBody(required = false) DlqBulkRequeueRequest body) {
    List<Long> ids = body == null ? null : body.shardIds();
    if (ids == null || ids.isEmpty()) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "shardIds 不能为空");
    }
    if (ids.size() > DLQ_BULK_MAX) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
          "单次最多重排 " + DLQ_BULK_MAX + " 条,请分批处置(本次 " + ids.size() + " 条)");
    }
    List<Long> done = shards.requeueDeadLetterShards(ids);
    int skipped = ids.size() - done.size();
    auditor.record(current.get(), "dlq.bulk_requeue", TargetType.NONE, 0L,
        Map.of("requested", ids.size(), "requeued", done.size(), "skipped", skipped,
            "shardIds", done.stream().limit(20).toList()));
    return new DlqBulkRequeueResult(done.size(), skipped);
  }

  /** E2-B 卡死视图:属主仍 ALIVE 但已超运行预算的 RUNNING 分片(只读观测;运维判「慢 vs 真卡」+ 触发强制放弃)。
   *  分页在内存切片(卡死分片通常极少,简单为先)。 */
  @GetMapping("/stuck")
  public Page<StuckView> stuck(
      @RequestParam(required = false) Long taskId,
      @RequestParam(required = false) Integer limit,
      @RequestParam(required = false) Integer offset) {
    Paging p = Paging.of(limit, offset);
    List<ShardRepository.StuckShard> ss = shards.findStuckAliveRunning(taskId, staleAfterSeconds);
    List<Long> ids = ss.stream().map(ShardRepository.StuckShard::id).toList();
    Map<Long, TaskRef> refs = shards.findTaskRefsByShardIds(ids);
    List<StuckView> all = ss.stream().map(x -> {
      TaskRef r = refs.get(x.id());
      long age = Duration.between(x.startedAt(), Instant.now()).getSeconds();
      Instant anchor = x.lastProgressAt() != null ? x.lastProgressAt() : x.startedAt();
      long progressAge = anchor == null ? age : Duration.between(anchor, Instant.now()).getSeconds();
      return new StuckView(x.id(), x.executionId(), x.shardIndex(),
          r == null ? null : r.name(), r == null ? null : r.handlerRef(),
          x.workerId(), x.attempt(), x.startedAt(), age, x.timeoutSeconds(),
          x.lastProgressAt(), progressAge, x.progressTimeoutSeconds());
    }).toList();
    List<StuckView> items = all.stream().skip(p.offset()).limit(p.limit()).toList();
    return new Page<>(items, all.size(), p.offset(), p.limit());
  }

  /** E2-B 强制放弃:运维显式回收「属主卡住」的 RUNNING 分片(mirror requeue 全套)。
   *  安全前门:属主仍 ALIVE → 409(强制先停 worker 再放弃)。放行后:防御性 markOffline + RUNNING→FAILED
   *  ("operator force-abandon") + requeue(→DUE attempt=0)换干净 attempt,审计留痕。 */
  @PostMapping("/shards/{shardId}/abandon")
  public ResponseEntity<Shard> abandon(
      @PathVariable long shardId) {
    Shard s = shards.findShard(shardId).orElseThrow(() -> notFound("shard " + shardId));
    if (s.status() != ExecutionStatus.RUNNING || s.workerId() == null) {
      throw new ResponseStatusException(HttpStatus.CONFLICT,
          "shard " + shardId + " is " + s.status() + " and cannot be force-abandoned (only RUNNING with an owner)");
    }
    if (workers.isAlive(s.workerId(), staleAfterSeconds)) {
      throw new ResponseStatusException(HttpStatus.CONFLICT,
          "owner worker " + s.workerId() + " is still ALIVE; stop it before force-abandon");
    }
    // 防御性摘活(即便守卫已过仍兜底):回拨锚点由 DB now() 计算(与 isAlive 读侧单一时钟,不受 JVM/DB 偏斜),
    // 回拨量 GREATEST(600s, 2×窗) 在仓储内算 —— 严格超出配置窗,否则刚判死的属主立刻复活。
    workers.markOfflineBackdated(s.workerId(), staleAfterSeconds);
    shards.markStatus(shardId, ExecutionStatus.FAILED, s.workerId(), "operator force-abandon");
    shards.requeueShard(shardId);
    auditor.record(current.get(), "shard.force-abandon", TargetType.SHARD, shardId, Map.of(), null, shardBefore(s));
    return ResponseEntity.ok(shards.findShard(shardId).orElseThrow(() -> notFound("shard " + shardId)));
  }

  /**
   * 父级级联取消(header 语义,父只在 DUE↔终态):
   * <ul>
   *   <li>已 CANCELED → 幂等 200。</li>
   *   <li>终态(SUCCESS/FAILED)→ 409,不可取消。</li>
   *   <li>父非终态(DUE):仍有 RUNNING shard → {@code requestCancelParent} 协作取消(置位 RUNNING 片、
   *       DUE 片编 CANCELED、父置 cancel_requested),返回 202 + 派生现态(父 DUE + RUNNING 片 → 读作 RUNNING);
   *       否则 → {@code cancelParentImmediate} 直取消(父 → CANCELED,全部非终态片 → CANCELED),
   *       返回 200 + 派生现态(CANCELED)。</li>
   * </ul>
   */
  @PostMapping("/{id}/cancel")
  public ResponseEntity<Execution> cancel(
      @PathVariable long id) {
    Execution e = executions.findById(id).orElseThrow(() -> notFound("execution " + id));
    if (e.status() == ExecutionStatus.CANCELED) {
      return ResponseEntity.ok(e); // 幂等:已取消,不记
    }
    if (e.status() != ExecutionStatus.DUE) {
      throw new ResponseStatusException(HttpStatus.CONFLICT,
          "execution " + id + " is " + e.status() + " and cannot be cancelled (only DUE can)");
    }
    if (shards.hasRunningShard(id)) {
      shards.requestCancelParent(id); // 有 RUNNING 片 → 协作取消
      auditor.record(current.get(), "execution.cancel", TargetType.EXECUTION, id, Map.of(), null, executionBefore(e));
      return ResponseEntity.accepted().body(derived(id));
    }
    shards.cancelParentImmediate(id); // 无 RUNNING 片 → 直取消(父 → CANCELED)
    auditor.record(current.get(), "execution.cancel", TargetType.EXECUTION, id, Map.of(), null, executionBefore(e));
    return ResponseEntity.ok(derived(id));
  }

  /** 审计 before = 操作前全量 Execution 定义(15 组件,含 rerunOf):供取证;Instant 收敛 ISO-8601 文本。 */
  private Map<String, Object> executionBefore(Execution e) {
    Map<String, Object> b = new LinkedHashMap<>();
    b.put("id", e.id());
    b.put("taskId", e.taskId());
    b.put("status", e.status());
    b.put("idempotencyKey", e.idempotencyKey());
    b.put("args", e.args());
    b.put("shardIndex", e.shardIndex());
    b.put("shardCount", e.shardCount());
    b.put("attempt", e.attempt());
    b.put("workerId", e.workerId());
    b.put("leaseUntil", ts(e.leaseUntil()));
    b.put("nextRetryAt", ts(e.nextRetryAt()));
    b.put("startedAt", ts(e.startedAt()));
    b.put("finishedAt", ts(e.finishedAt()));
    b.put("resultPayload", e.resultPayload());
    b.put("rerunOf", e.rerunOf());
    return b;
  }

  /** 审计 before = 操作前全量 Shard 定义(14 组件,含复位前 attempt/deadLetter):取证复位前状态。 */
  private Map<String, Object> shardBefore(Shard s) {
    Map<String, Object> b = new LinkedHashMap<>();
    b.put("id", s.id());
    b.put("executionId", s.executionId());
    b.put("shardIndex", s.shardIndex());
    b.put("shardData", s.shardData());
    b.put("status", s.status());
    b.put("attempt", s.attempt());
    b.put("workerId", s.workerId());
    b.put("leaseUntil", ts(s.leaseUntil()));
    b.put("nextRetryAt", ts(s.nextRetryAt()));
    b.put("cancelRequested", s.cancelRequested());
    b.put("deadLetter", s.deadLetter());
    b.put("startedAt", ts(s.startedAt()));
    b.put("finishedAt", ts(s.finishedAt()));
    b.put("resultPayload", s.resultPayload());
    return b;
  }

  /** Instant → ISO-8601 文本(null 保留);审计序列化不完全依赖 ObjectMapper 的 jsr310 注册。 */
  private static String ts(Instant i) { return i == null ? null : i.toString(); }

  /** 由当前父行 + 其分片派生控制面展示的父 status(读取只映射,不写库)。 */
  private Execution derived(long id) {
    Execution parent = executions.findById(id).orElseThrow(() -> notFound("execution " + id));
    List<Shard> ss = shards.findShards(id);
    return new Execution(parent.id(), parent.taskId(),
        ExecutionQueryService.deriveStatus(parent, ss),
        parent.idempotencyKey(), parent.args(), parent.shardIndex(), parent.shardCount(),
        parent.attempt(), parent.workerId(), parent.leaseUntil(), parent.nextRetryAt(),
        parent.startedAt(), parent.finishedAt(), parent.resultPayload(), parent.rerunOf());
  }

  private static ResponseStatusException notFound(String what) {
    return new ResponseStatusException(HttpStatus.NOT_FOUND, what);
  }
}
