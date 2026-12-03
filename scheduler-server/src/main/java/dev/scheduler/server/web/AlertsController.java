package dev.scheduler.server.web;

import dev.scheduler.core.AlertEpisodeView;
import dev.scheduler.core.TargetType;
import dev.scheduler.persistence.AlertRepository;
import dev.scheduler.server.security.CurrentOperator;
import dev.scheduler.server.service.AuditRecorder;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * 告警 API。
 * <ul>
 *   <li>读(开放):GET /alerts/active 活跃(OPEN)全量;GET /alerts/history RESOLVED 分页。</li>
 *   <li>写(需登录操作者,OPERATOR 即可,由 OperatorInterceptor 统一把关):
 *       POST /alerts/{id}/ack 认领、POST /alerts/{id}/unack 解除认领。</li>
 * </ul>
 *
 * <p><b>为什么只有「认领」没有人「手动解决」</b>:episode 的 PENDING→OPEN→RESOLVED 由
 * {@link dev.scheduler.server.service.AlertEngine} 按信号严格独占推进。人工置 RESOLVED 会在下一拍被引擎
 * 判为「该 key 无活跃行」而重新 INSERT 一条新 PENDING —— 告警当场复活且历史断成两截。
 * 所以人工干预只落在「谁在处理」这一维(acked_by/acked_at),告警是否恢复仍由真实信号决定:
 * 值回落 → 引擎自动 RESOLVED → 随历史归档。这也正是运维该有的闭环。
 */
@RestController
@RequestMapping("/api/v1/alerts")
public class AlertsController {
  private final AlertRepository alerts;
  private final AuditRecorder auditor;
  private final CurrentOperator current;

  public AlertsController(AlertRepository alerts, AuditRecorder auditor, CurrentOperator current) {
    this.alerts = alerts;
    this.auditor = auditor;
    this.current = current;
  }

  @GetMapping("/active")
  public List<AlertEpisodeView> active() {
    return alerts.findActive();
  }

  @GetMapping("/history")
  public Page<AlertEpisodeView> history(
      @RequestParam(required = false) Integer limit,
      @RequestParam(required = false) Integer offset) {
    Paging p = Paging.of(limit, offset);
    List<AlertEpisodeView> items = alerts.findResolved(p.limit(), p.offset());
    return new Page<>(items, alerts.countResolved(), p.offset(), p.limit());
  }

  /** 认领请求体。{@code takeover=true} = 从别人手里接手;缺省/省略时对已被他人认领的告警返回 409,
   *  让前端能把「已被 X 认领」显示成一个需要显式确认的动作,而不是静默抢单。 */
  public record AckRequest(Boolean takeover) {}

  /** 认领:标记「谁在处理」。幂等(自己已认领→原样返回);已被他人认领需 takeover;已解决→409。 */
  @PostMapping("/{id}/ack")
  public AlertEpisodeView ack(@PathVariable long id,
                              @RequestBody(required = false) AckRequest req) {
    String me = requireOperator();
    AlertEpisodeView v = find(id);
    requireActive(v, "认领");

    String holder = v.ackedBy();
    if (me.equals(holder)) return v; // 幂等:重复点击不产生多余审计
    boolean takeover = req != null && Boolean.TRUE.equals(req.takeover());
    if (holder != null && !takeover) {
      throw new ResponseStatusException(HttpStatus.CONFLICT,
          "该告警已被 " + holder + " 认领 —— 要接手请确认接手");
    }
    // 0 行 = 并发下引擎刚把它推成 RESOLVED,不能假装认领成功。
    if (alerts.ack(id, me, Instant.now()) == 0) {
      throw new ResponseStatusException(HttpStatus.CONFLICT, "告警已恢复,无需认领");
    }

    Map<String, Object> meta = new LinkedHashMap<>();
    meta.put("rule", v.rule());
    meta.put("takeover", takeover);
    if (holder != null) meta.put("previousHolder", holder);
    auditor.record(me, "alert.ack", TargetType.ALERT, id, meta);
    return reload(id, v);
  }

  /** 解除认领(放弃处理 / 处理完但信号还没回落)。幂等:本就无人认领→原样返回。 */
  @PostMapping("/{id}/unack")
  public AlertEpisodeView unack(@PathVariable long id) {
    String me = requireOperator();
    AlertEpisodeView v = find(id);
    requireActive(v, "解除认领");
    String holder = v.ackedBy();
    if (holder == null) return v; // 幂等
    alerts.unack(id);

    Map<String, Object> meta = new LinkedHashMap<>();
    meta.put("rule", v.rule());
    meta.put("previousHolder", holder);
    auditor.record(me, "alert.unack", TargetType.ALERT, id, meta);
    return reload(id, v);
  }

  /** 写端点身份:拦截器已保证有效会话,这里只兜底(单测直调控制器时可能为 null)。 */
  private String requireOperator() {
    String me = current.get();
    if (me == null) throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "需要登录操作者");
    return me;
  }

  private AlertEpisodeView find(long id) {
    Optional<AlertEpisodeView> v = alerts.findViewById(id);
    if (v.isEmpty()) throw new ResponseStatusException(HttpStatus.NOT_FOUND, "告警不存在(id=" + id + ")");
    return v.get();
  }

  /** 已恢复的告警不能再认领/解除:它的处置记录已经随历史归档,再改会篡改复盘据。 */
  private void requireActive(AlertEpisodeView v, String action) {
    if ("RESOLVED".equals(v.status())) {
      throw new ResponseStatusException(HttpStatus.CONFLICT,
          "告警已恢复,无法" + action + "(历史记录不可再改)");
    }
  }

  /** 写后回读,把带 acked_* 的最新形状返回给前端(避免前端只更新本地状态而与 DB 分叉)。 */
  private AlertEpisodeView reload(long id, AlertEpisodeView fallback) {
    return alerts.findViewById(id).orElse(fallback);
  }
}
