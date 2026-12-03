/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.perf.utils;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * The CSV files of a perf run: plain, comma separated, with a header row.
 */
final class Csv {
    private Csv() {
    }

    /**
     * @param file   the file to create
     * @param header the header row
     * @return a writer the caller flushes after every row, so a killed JVM leaves the rows it wrote
     * @throws IOException if the file cannot be created
     */
    static PrintWriter open(Path file, String header) throws IOException {
        PrintWriter writer = new PrintWriter(Files.newBufferedWriter(file, StandardCharsets.UTF_8));
        writer.println(header);
        writer.flush();
        return writer;
    }

    /**
     * @param value a free text value, such as a thread name or metric tags
     * @return the value quoted for a CSV cell
     */
    static String quote(String value) {
        return "\"" + value.replace("\"", "\"\"") + "\"";
    }
}
