package dev.scheduler.worker.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

import dev.scheduler.persistence.WorkerRepository;
import dev.scheduler.worker.handler.HandlerRegistry;
import dev.scheduler.worker.registration.WorkerRegistrar;
import java.lang.reflect.Field;
import java.time.Clock;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.AutowiredAnnotationBeanPostProcessor;
import org.springframework.beans.factory.support.AbstractBeanDefinition;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.context.support.PropertySourcesPlaceholderConfigurer;
import org.springframework.core.env.MapPropertySource;
import org.springframework.context.annotation.ContextAnnotationAutowireCandidateResolver;

/**
 * worker 侧活性窗同源守卫:worker 是独立 Spring 上下文,不进 server 的
 * {@code LivenessWindowWiringTest}。这里单独钉住 {@code WorkerConfig.workerRegistrar} 工厂方法上的
 * {@code @Value},确保它与 server 5 处读者读<b>同一个键</b>、默认值同为 30——否则 server 按 600s
 * 判死、worker 按 30s 自清(60s 行被删)→ 配置窗被静默压回,正是 P2 修的漂移。
 *
 * <p>两个场景互补:设 property=600 抓键名拼错;不设 property 抓默认值漂移。
 */
class WorkerLivenessWindowWiringTest {
  private static final String KEY = "scheduler.worker.stale-after-seconds";

  private static WorkerRegistrar registrar(Integer configuredStale) {
    GenericApplicationContext ctx = new GenericApplicationContext();
    if (configuredStale != null) {
      ctx.getEnvironment().getPropertySources().addFirst(
          new MapPropertySource("test", Map.of(KEY, configuredStale)));
    }
    ctx.registerBean(AutowiredAnnotationBeanPostProcessor.class);
    ctx.registerBean(PropertySourcesPlaceholderConfigurer.class);
    ctx.getBeanFactory().addEmbeddedValueResolver(
        value -> ctx.getEnvironment().resolveRequiredPlaceholders(value));
    ((DefaultListableBeanFactory) ctx.getBeanFactory())
        .setAutowireCandidateResolver(new ContextAnnotationAutowireCandidateResolver());

    ctx.registerBean("config", WorkerConfig.class, WorkerConfig::new);
    ctx.registerBean(WorkerRepository.class, () -> mock(WorkerRepository.class));
    ctx.registerBean(HandlerRegistry.class, () -> mock(HandlerRegistry.class));
    ctx.registerBean("schedulerWorkerId", String.class, () -> "w-test");
    ctx.registerBean(Clock.class, () -> Clock.systemUTC());

    RootBeanDefinition bd = new RootBeanDefinition(WorkerRegistrar.class);
    bd.setFactoryBeanName("config");
    bd.setFactoryMethodName("workerRegistrar");
    bd.setAutowireMode(AbstractBeanDefinition.AUTOWIRE_CONSTRUCTOR);
    ctx.registerBeanDefinition("workerRegistrar", bd);
    ctx.refresh();
    return ctx.getBean(WorkerRegistrar.class);
  }

  private static int staleOf(WorkerRegistrar registrar) {
    try {
      Field f = WorkerRegistrar.class.getDeclaredField("staleAfterSeconds");
      f.setAccessible(true);
      return (int) f.get(registrar);
    } catch (ReflectiveOperationException e) {
      throw new AssertionError("read staleAfterSeconds", e);
    }
  }

  @Test void configuredWindow_workerRegistrarSeesSameKey() {
    WorkerRegistrar r = registrar(600);
    assertEquals(600, staleOf(r), "worker 必须读同一个键,否则与 server 判死窗漂移");
    assertEquals(1200L, r.purgeBackoffSeconds(), "清理阈值须随配置放大到 2×600");
  }

  @Test void defaultWindow_workerRegistrarSeesThirty() {
    WorkerRegistrar r = registrar(null);
    assertEquals(30, staleOf(r), "默认值须与 server 侧一致为 30");
    assertEquals(60L, r.purgeBackoffSeconds(), "默认 30 时清理阈值 60(守住下限)");
  }
}
