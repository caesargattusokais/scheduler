package dev.scheduler.server.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.scheduler.persistence.AuditRepository;
import dev.scheduler.persistence.DagRepository;
import dev.scheduler.persistence.ExecutionRepository;
import dev.scheduler.persistence.NotificationRepository;
import dev.scheduler.persistence.ReconcileDecisionRepository;
import dev.scheduler.persistence.ShardRepository;
import dev.scheduler.persistence.TaskRepository;
import dev.scheduler.persistence.AlertRepository;
import dev.scheduler.persistence.WorkerRepository;
import dev.scheduler.persistence.retry.FailureResolver;
import dev.scheduler.server.reconcile.ReconcileTelemetry;
import dev.scheduler.server.reconcile.Reconciler;
import dev.scheduler.server.security.CurrentOperator;
import dev.scheduler.server.service.AlertEngine;
import dev.scheduler.server.service.AuditRecorder;
import dev.scheduler.server.service.ExecutionMetrics;
import dev.scheduler.server.service.NotificationFirer;
import dev.scheduler.server.service.RuntimeConfigService;
import dev.scheduler.server.web.ExecutionController;
import dev.scheduler.server.web.ReconcileController;
import io.micrometer.core.instrument.binder.MeterBinder;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.reflect.Field;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.AutowiredAnnotationBeanPostProcessor;
import org.springframework.beans.factory.support.AbstractBeanDefinition;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.context.support.PropertySourcesPlaceholderConfigurer;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * 活性窗「同源」不变量的装配守卫(spec §12):5 处读者必须读同一个属性键
 * {@code scheduler.worker.stale-after-seconds}、且默认值同为 30。
 *
 * <p>动机的关键在「键」而非「透传」:既有守卫测试({@link ReconcileMetricsWiringTest} 等)都以构造器字面量
 * 注入窗口,只证明「类把实参透传」,不证明「5 处 {@code @Value} 指向同一个键」。任何一处键名拼错或默认值被改,
 * 整套测试仍绿,而运行时会出现「对账器按 60s 回收、看板按 30s 报积压」的静默漂移。
 *
 * <p>实现:用 {@link GenericApplicationContext}(纯容器,不扫描 {@code @Configuration} 的全部 {@code @Bean})
 * 直接注册生产 {@code Beans} 的 3 个工厂方法(经 {@link RootBeanDefinition#setFactoryMethodName}) + 2 个
 * {@code @RestController},让 Spring 真正解析工厂方法/构造器参数上的 {@code @Value}——不在测试里另抄注解。
 * 依赖全为 Mockito mock,不连 DB、不依赖 Docker。两个场景互补:
 * <ul>
 *   <li>设 property=60 → 抓「键名拼错」(拼错的键读不到 60,回落默认 30 → 断言失败);</li>
 *   <li>不设 property → 抓「默认值漂移」(某处默认值被改成非 30 → 断言失败)。</li>
 * </ul>
 * 单一场景不足:设了 property 时改默认值不影响解析结果;不设 property 时拼错键名仍读到同一个默认值。
 */
class LivenessWindowWiringTest {
  private static final String KEY = "scheduler.worker.stale-after-seconds";

  private static GenericApplicationContext context(Integer configuredStale) {
    GenericApplicationContext ctx = new GenericApplicationContext();
    if (configuredStale != null) {
      ctx.getEnvironment().getPropertySources().addFirst(
          new MapPropertySource("test", Map.of(KEY, configuredStale)));
    }
    // @Value 注解解析 + ${...} 占位符求值;GenericApplicationContext 默认不注册任何 BPP,须显式加。
    ctx.registerBean(AutowiredAnnotationBeanPostProcessor.class);
    ctx.registerBean(PropertySourcesPlaceholderConfigurer.class);
    // 工厂方法参数上的 @Value 由 ConstructorResolver 求值,依赖 bean factory 的 embeddedValueResolvers;显式挂上。
    ctx.getBeanFactory().addEmbeddedValueResolver(
        value -> ctx.getEnvironment().resolveRequiredPlaceholders(value));
    ((org.springframework.beans.factory.support.DefaultListableBeanFactory) ctx.getBeanFactory())
        .setAutowireCandidateResolver(
            new org.springframework.context.annotation.ContextAnnotationAutowireCandidateResolver());

    ctx.registerBean("beans", Beans.class, Beans::new);
    ctx.registerBean(TaskRepository.class, () -> mock(TaskRepository.class));
    ctx.registerBean(ShardRepository.class, () -> mock(ShardRepository.class));
    ctx.registerBean(FailureResolver.class, () -> mock(FailureResolver.class));
    ctx.registerBean(NotificationFirer.class, () -> mock(NotificationFirer.class));
    ctx.registerBean(ReconcileTelemetry.class, () -> mock(ReconcileTelemetry.class));
    ctx.registerBean(ReconcileDecisionRepository.class, () -> mock(ReconcileDecisionRepository.class));
    ctx.registerBean(ExecutionMetrics.class, () -> mock(ExecutionMetrics.class));
    ctx.registerBean(NotificationRepository.class, () -> mock(NotificationRepository.class));
    ctx.registerBean(AuditRepository.class, () -> mock(AuditRepository.class));
    ctx.registerBean(WorkerRepository.class, () -> mock(WorkerRepository.class));
    ctx.registerBean(DagRepository.class, () -> mock(DagRepository.class));
    ctx.registerBean(RuntimeConfigService.class, () -> mock(RuntimeConfigService.class));
    ctx.registerBean(AlertRepository.class, () -> mock(AlertRepository.class));
    ctx.registerBean(ExecutionRepository.class, () -> mock(ExecutionRepository.class));
    ctx.registerBean(JdbcTemplate.class, () -> mock(JdbcTemplate.class));
    ctx.registerBean(AuditRecorder.class, () -> mock(AuditRecorder.class));
    ctx.registerBean(CurrentOperator.class, () -> mock(CurrentOperator.class));

    factoryMethod(ctx, "reconciler", "reconciler", Reconciler.class);
    factoryMethod(ctx, "reconcileMetrics", "reconcileMetrics", MeterBinder.class);
    factoryMethod(ctx, "alertEngine", "alertEngine", AlertEngine.class);
    ctx.registerBean(ExecutionController.class);
    ctx.registerBean(ReconcileController.class);
    ctx.refresh();
    return ctx;
  }

  private static void factoryMethod(GenericApplicationContext ctx, String beanName,
                                    String methodName, Class<?> returnType) {
    RootBeanDefinition bd = new RootBeanDefinition(returnType);
    bd.setFactoryBeanName("beans");
    bd.setFactoryMethodName(methodName);
    bd.setAutowireMode(AbstractBeanDefinition.AUTOWIRE_CONSTRUCTOR);
    ctx.registerBeanDefinition(beanName, bd);
  }

  private static int staleOf(Object bean, String name) {
    try {
      Field f = bean.getClass().getDeclaredField("staleAfterSeconds");
      f.setAccessible(true);
      return (int) f.get(bean);
    } catch (ReflectiveOperationException e) {
      throw new AssertionError("read staleAfterSeconds from " + name, e);
    }
  }

  private static void assertAllReaders(GenericApplicationContext ctx, int expected) {
    assertEquals(expected, staleOf(ctx.getBean(Reconciler.class), "Reconciler"));
    assertEquals(expected, staleOf(ctx.getBean(AlertEngine.class), "AlertEngine"));
    assertEquals(expected, staleOf(ctx.getBean(ExecutionController.class), "ExecutionController"));
    assertEquals(expected, staleOf(ctx.getBean(ReconcileController.class), "ReconcileController"));

    ShardRepository shards = ctx.getBean(ShardRepository.class);
    when(shards.countReclaimableRunning(nullable(Long.class), anyInt())).thenReturn(42L);
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ctx.getBean("reconcileMetrics", MeterBinder.class).bindTo(registry);
    assertEquals(42.0, registry.get("scheduler_reconcile_backlog").gauge().value());
    verify(shards).countReclaimableRunning(isNull(), eq(expected));
  }

  /** 键名守卫:配置非默认 60 时,5 处必须全部看到 60(任一处键名拼错会回落默认 30 → 失败)。 */
  @Test void configuredWindow_allReadersSeeSameKey() {
    try (GenericApplicationContext ctx = context(60)) {
      assertAllReaders(ctx, 60);
    }
  }

  /** 默认值守卫:不注入 property 时,5 处必须全部看到默认 30(任一处默认值被改 → 失败)。 */
  @Test void defaultWindow_allReadersSeeThirty() {
    try (GenericApplicationContext ctx = context(null)) {
      assertAllReaders(ctx, 30);
    }
  }
}
