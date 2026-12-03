package dev.scheduler.server.web;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.server.ResponseStatusException;

/**
 * 校验/缺失/冲突等异常 → 干净的 HTTP 语义响应。
 *
 * <p>{@link ResponseStatusException} 也在这里统一收口:交给 Spring 默认解析器时,错误体要么依赖
 * {@code server.error.include-message} 配置(漏配就只剩一具 {status,error,path} 空壳),
 * 要么在 MockMvc 下经过 {@code /error} 转发而 body 全空。自带 reason 的异常理应自带响应体 ——
 * 统一成 {@code {"message": "..."}},前端就能直接把后端的原话展示给用户。
 */
@RestControllerAdvice
public class ApiExceptionHandler {

  public record ApiError(String message) {}

  @ExceptionHandler(IllegalArgumentException.class)
  public ResponseEntity<ApiError> badRequest(IllegalArgumentException ex) {
    return ResponseEntity.badRequest().body(new ApiError(ex.getMessage()));
  }

  @ExceptionHandler(IllegalStateException.class)
  public ResponseEntity<ApiError> conflict(IllegalStateException ex) {
    return ResponseEntity.status(HttpStatus.CONFLICT).body(new ApiError(ex.getMessage()));
  }

  /** 保留原状态码,只把 reason 落成语义一致的 message 体(404「告警不存在」/409「已被 bob 认领」等)。 */
  @ExceptionHandler(ResponseStatusException.class)
  public ResponseEntity<ApiError> statusException(ResponseStatusException ex) {
    return ResponseEntity.status(ex.getStatusCode())
        .body(new ApiError(ex.getReason() != null ? ex.getReason() : ex.getStatusCode().toString()));
  }
}
