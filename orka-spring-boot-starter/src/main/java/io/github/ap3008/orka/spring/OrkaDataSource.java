package io.github.ap3008.orka.spring;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks the {@code DataSource} bean whose PostgreSQL database ORKA keeps its tables in. Without it,
 * ORKA uses the application's only or primary {@code DataSource}, so most applications don't need
 * it.
 *
 * <pre>{@code
 * @Bean(defaultCandidate = false)
 * @OrkaDataSource
 * DataSource orkaDataSource() { ... }
 * }</pre>
 *
 * <p>{@code defaultCandidate = false} keeps the rest of the application, and Spring Boot, on the
 * {@code DataSource} they use now.
 */
@Documented
@Target({ElementType.METHOD, ElementType.TYPE})
@Retention(RetentionPolicy.RUNTIME)
public @interface OrkaDataSource {}
