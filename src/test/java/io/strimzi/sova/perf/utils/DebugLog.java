/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.perf.utils;

import java.nio.file.Path;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.FileAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.layout.PatternLayout;

/**
 * Sends Sova's logs at DEBUG, among them the time of every collection phase, to a file for the
 * length of a recording, while the console keeps getting INFO and above as before.
 */
final class DebugLog {
    private static final String LOGGER_NAME = "io.strimzi.sova";

    private final LoggerContext context;
    private final FileAppender appender;

    private DebugLog(LoggerContext context, FileAppender appender) {
        this.context = context;
        this.appender = appender;
    }

    static DebugLog start(Path file) {
        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        Configuration config = context.getConfiguration();
        FileAppender appender = FileAppender.newBuilder()
                .setName("sova-perf-debug")
                .withFileName(file.toString())
                .setLayout(PatternLayout.newBuilder().withPattern("%d{ISO8601} %-5p [%t] %c{1} - %m%n").build())
                .build();
        appender.start();

        config.addAppender(appender);

        // Not additive: the root logger's console appender would print DEBUG too. The console is
        // added here at INFO instead, so the console output stays as it was.
        LoggerConfig sova = new LoggerConfig(LOGGER_NAME, Level.DEBUG, false);
        sova.addAppender(appender, Level.DEBUG, null);
        for (Appender console : config.getRootLogger().getAppenders().values()) {
            sova.addAppender(console, Level.INFO, null);
        }
        config.addLogger(LOGGER_NAME, sova);
        context.updateLoggers();

        return new DebugLog(context, appender);
    }

    void close() {
        Configuration config = context.getConfiguration();
        config.removeLogger(LOGGER_NAME);
        context.updateLoggers();
        appender.stop();
    }
}
