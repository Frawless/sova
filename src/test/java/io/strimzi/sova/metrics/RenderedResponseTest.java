/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Random;
import java.util.zip.CRC32;
import java.util.zip.GZIPInputStream;

import org.junit.jupiter.api.Test;

import io.prometheus.metrics.config.EscapingScheme;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.expositionformats.PrometheusTextFormatWriter;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests the response prepared once per cycle and the single gzip member built from it per scrape.
 */
@SuppressWarnings("checkstyle:ClassDataAbstractionCoupling")
class RenderedResponseTest {

    @Test
    void crc32CombineMatchesTheCrcOfTheConcatenation() {
        Random random = new Random(42);
        for (int[] lengths : new int[][] {{0, 0}, {0, 17}, {17, 0}, {1, 1}, {1000, 3}, {70_000, 123_457}}) {
            byte[] first = new byte[lengths[0]];
            byte[] second = new byte[lengths[1]];
            random.nextBytes(first);
            random.nextBytes(second);

            CRC32 whole = new CRC32();
            whole.update(first);
            whole.update(second);

            assertEquals((int) whole.getValue(),
                RenderedResponse.crc32Combine(crc(first), crc(second), second.length),
                lengths[0] + " + " + lengths[1] + " bytes");
        }
    }

    @Test
    void gzipBodyIsTheRenderedTextFollowedByTheTail() throws IOException {
        MetricSnapshots families = families(20_000);
        RenderedResponse rendered = render(families, 123L);
        byte[] tailText = "sova_tail 1\n".getBytes(StandardCharsets.UTF_8);
        RenderedResponse.Tail tail = RenderedResponse.Tail.of(tailText);

        ByteArrayOutputStream body = new ByteArrayOutputStream();
        rendered.writeGzip(body, tail);

        assertEquals(rendered.gzipLength(tail), body.size());
        // GZIPInputStream checks the trailer's CRC-32 and length, so a wrong combine fails here
        assertEquals(text(families) + "sova_tail 1\n", gunzip(body.toByteArray()));
        assertEquals(123L, rendered.collectedAtMs());
    }

    @Test
    void plainTextIsTheRenderedText() throws IOException {
        MetricSnapshots families = families(20_000);
        RenderedResponse rendered = render(families, 0L);

        ByteArrayOutputStream body = new ByteArrayOutputStream();
        rendered.writeText(body);

        String expected = text(families);
        assertEquals(expected, body.toString(StandardCharsets.UTF_8));
        assertEquals(expected.getBytes(StandardCharsets.UTF_8).length, rendered.uncompressedBytes());
    }

    @Test
    void emptyFamiliesStillMakeAValidResponse() throws IOException {
        RenderedResponse rendered = render(MetricSnapshots.of(), 0L);
        RenderedResponse.Tail tail = RenderedResponse.Tail.of(new byte[0]);

        ByteArrayOutputStream body = new ByteArrayOutputStream();
        rendered.writeGzip(body, tail);

        assertEquals("", gunzip(body.toByteArray()));
    }

    @Test
    void textWrittenOneByteAtATimeIsKeptAsWritten() throws IOException {
        byte[] text = "kafka_brokers 3.0\n".getBytes(StandardCharsets.UTF_8);
        RenderedResponse rendered = RenderedResponse.render(out -> {
            for (byte b : text) {
                out.write(b);
            }
        }, 0L);

        ByteArrayOutputStream body = new ByteArrayOutputStream();
        rendered.writeText(body);

        assertEquals("kafka_brokers 3.0\n", body.toString(StandardCharsets.UTF_8));
    }

    @Test
    void aFailingTextSourceFailsTheRender() {
        RenderedResponse.TextSource failing = out -> {
            throw new IOException("cannot write");
        };

        assertThrows(UncheckedIOException.class, () -> RenderedResponse.render(failing, 0L));
    }

    @Test
    void corruptDataFailsToDecompressWithAnIOException() {
        // A first byte of 0xff declares the reserved deflate block type 3
        RenderedResponse corrupt = new RenderedResponse(new byte[] {(byte) 0xff, 0, 0}, 0, 10, 0L);

        assertThrows(IOException.class, () -> corrupt.writeText(new ByteArrayOutputStream()));
    }

    /** A gauge with many series, so the text spans many compression buffers. */
    private static MetricSnapshots families(int series) {
        PrometheusRegistry registry = new PrometheusRegistry();
        Gauge gauge = Gauge.builder().name("test_lag").help("Test").labelNames("group", "partition").register(registry);
        for (int i = 0; i < series; i++) {
            gauge.labelValues("group-" + (i % 97), Integer.toString(i)).set(i);
        }
        return registry.scrape();
    }

    private static String text(MetricSnapshots families) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        PrometheusTextFormatWriter.create().write(out, families, EscapingScheme.DEFAULT);
        return out.toString(StandardCharsets.UTF_8);
    }

    private static int crc(byte[] data) {
        CRC32 crc = new CRC32();
        crc.update(data);
        return (int) crc.getValue();
    }

    private static String gunzip(byte[] gzip) throws IOException {
        try (InputStream in = new GZIPInputStream(new ByteArrayInputStream(gzip))) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static RenderedResponse render(MetricSnapshots families, long collectedAtMs) {
        return RenderedResponse.render(out -> PrometheusTextFormatWriter.create().write(out, families, EscapingScheme.DEFAULT),
                collectedAtMs);
    }
}
