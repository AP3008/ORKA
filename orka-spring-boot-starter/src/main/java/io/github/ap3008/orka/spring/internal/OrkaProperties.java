package io.github.ap3008.orka.spring.internal;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * ORKA's settings for the whole application.
 *
 * @param migrate Whether ORKA creates and updates its tables when the application starts. They live
 *     in a schema of their own, {@code orka}. With {@code false}, ORKA only checks that they are
 *     there and new enough, and you create and update them with the SQL files in ORKA's jar. Use
 *     that if the application's database user may not create tables.
 */
@ConfigurationProperties("orka")
record OrkaProperties(@DefaultValue("true") boolean migrate) {}
