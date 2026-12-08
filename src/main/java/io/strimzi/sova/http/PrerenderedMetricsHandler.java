/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.http;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

import io.prometheus.metrics.config.EscapingScheme;
import io.prometheus.metrics.expositionformats.PrometheusTextFormatWriter;
import io.strimzi.sova.metrics.MetricsRegistry;
import io.strimzi.sova.metrics.RenderedResponse;

/**
 * Serves {@code GET /metrics} from the response {@link MetricsRegistry} prepared once per cycle,
 * instead of rendering every series on every scrape.
 *
 * <p>The body is the prepared Kafka series followed by the families of
 * {@link MetricsRegistry#processRegistry()}, rendered per request because they are small and
 * change between scrapes. A client that accepts gzip, such as Prometheus, gets both parts as one
 * gzip member, see {@link RenderedResponse}; other clients get plain text, decompressed on the fly.
 *
 * <p>Always the Prometheus text format 0.0.4: no OpenMetrics or protobuf negotiation, and no
 * {@code name[]} filtering.
 */
final class PrerenderedMetricsHandler implements HttpHandler {
    private static final Logger LOGGER = LoggerFactory.getLogger(PrerenderedMetricsHandler.class);

    private final MetricsRegistry registry;

    PrerenderedMetricsHandler(MetricsRegistry registry) {
        this.registry = registry;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            String method = exchange.getRequestMethod();
            if (!"GET".equals(method) && !"HEAD".equals(method)) {
                exchange.getResponseHeaders().set("Allow", "GET, HEAD");
                exchange.sendResponseHeaders(405, -1);
                return;
            }

            exchange.getResponseHeaders().set("Content-Type", PrometheusTextFormatWriter.CONTENT_TYPE);
            RenderedResponse rendered = registry.rendered();

            byte[] process;
            try {
                process = processText();
            } catch (RuntimeException e) {
                // A collector of the per-scrape families threw: a bare 500, never the stack trace, which goes to the log
                LOGGER.warn("Prometheus scrape failed", e);
                exchange.sendResponseHeaders(500, -1);
                return;
            }

            if (acceptsGzip(exchange)) {
                RenderedResponse.Tail tail = RenderedResponse.Tail.of(process);
                exchange.getResponseHeaders().set("Content-Encoding", "gzip");

                if ("HEAD".equals(method)) {
                    exchange.sendResponseHeaders(200, -1);
                    return;
                }

                exchange.sendResponseHeaders(200, rendered.gzipLength(tail));
                rendered.writeGzip(exchange.getResponseBody(), tail);
            } else {
                if ("HEAD".equals(method)) {
                    exchange.sendResponseHeaders(200, -1);
                    return;
                }

                exchange.sendResponseHeaders(200, rendered.uncompressedBytes() + process.length);
                OutputStream body = exchange.getResponseBody();
                rendered.writeText(body);
                body.write(process);
            }
        } catch (IOException e) {
            // Mostly a client that gave up, such as Prometheus at its scrape timeout
            LOGGER.debug("Writing a scrape response failed", e);
        }
    }

    private byte[] processText() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        PrometheusTextFormatWriter.create().write(out, registry.processRegistry().scrape(), EscapingScheme.DEFAULT);
        return out.toByteArray();
    }

    /**
     * Whether {@code Accept-Encoding} lists gzip with a quality above zero: {@code gzip;q=0}
     * refuses it. Any other quality counts the same, as there is no other encoding to prefer.
     */
    private static boolean acceptsGzip(HttpExchange exchange) {
        for (String value : exchange.getRequestHeaders().getOrDefault("Accept-Encoding", List.of())) {
            for (String coding : value.split(",")) {
                String[] parts = coding.split(";");
                if ("gzip".equalsIgnoreCase(parts[0].trim()) && quality(parts) > 0) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * @param parts a coding and its parameters, split on {@code ;}
     * @return its {@code q} value, 1 without one, or 0 when it is not a number, so plain text is
     *         served, which every client can read
     */
    private static double quality(String[] parts) {
        for (int i = 1; i < parts.length; i++) {
            String parameter = parts[i].trim();
            if (parameter.regionMatches(true, 0, "q=", 0, 2)) {
                try {
                    return Double.parseDouble(parameter.substring(2).trim());
                } catch (NumberFormatException e) {
                    return 0;
                }
            }
        }
        return 1;
    }
}
