/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.zip.CRC32;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

import io.prometheus.metrics.config.EscapingScheme;
import io.prometheus.metrics.expositionformats.PrometheusTextFormatWriter;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;

/**
 * Metric families of one collection cycle, rendered once in the Prometheus text format and
 * compressed, to be served to every scrape until the next cycle.
 *
 * <p>A scrape appends a small text rendered per request (the process and JVM families), and the
 * whole response must be one gzip member: curl, for one, decodes only the first member of a
 * multi-member body. So the prepared part is kept as raw deflate data ending with a sync flush, a
 * byte-aligned block boundary after which more blocks can follow, together with its CRC-32 and
 * length. Per scrape, {@link #writeGzip} writes a gzip header, the prepared data, the appended text
 * compressed as the final block, and a trailer whose CRC-32 combines the two parts.
 *
 * @param deflate           raw deflate data of the rendered text, ending with a sync flush
 * @param crc               CRC-32 of the rendered text
 * @param uncompressedBytes size of the rendered text
 * @param collectedAtMs     collection time of the cycle it was rendered from, epoch millis
 */
public record RenderedResponse(byte[] deflate, int crc, long uncompressedBytes, long collectedAtMs) {
    private static final byte[] GZIP_HEADER = {0x1f, (byte) 0x8b, 8, 0, 0, 0, 0, 0, 0, (byte) 0xff};
    private static final int GZIP_TRAILER_BYTES = 8;
    private static final int BUFFER = 64 * 1024;

    /**
     * Writes the text of a response.
     */
    @FunctionalInterface
    public interface TextSource {
        /**
         * @param out where to write the text; not to be closed
         * @throws IOException if writing fails
         */
        void writeTo(OutputStream out) throws IOException;
    }

    /**
     * Renders metric families into compressed Prometheus text. The text is streamed into the
     * compressor, so the uncompressed text is never held in memory as a whole.
     *
     * @param families      the families to render
     * @param collectedAtMs collection time of the cycle they come from
     * @return the rendered response
     */
    public static RenderedResponse render(MetricSnapshots families, long collectedAtMs) {
        return render(out -> PrometheusTextFormatWriter.create().write(out, families, EscapingScheme.DEFAULT),
                collectedAtMs);
    }

    /**
     * Compresses the text a source writes. The text is streamed into the compressor, so it is never
     * held in memory as a whole.
     *
     * @param text          writes the text
     * @param collectedAtMs collection time of the cycle it comes from
     * @return the rendered response
     */
    public static RenderedResponse render(TextSource text, long collectedAtMs) {
        // Fastest level: the response is rendered once per cycle, and on a large cluster the level
        // decides whether that takes seconds or tens of seconds, for a somewhat larger body
        Deflater deflater = new Deflater(Deflater.BEST_SPEED, true);
        try {
            DeflatingOutputStream out = new DeflatingOutputStream(deflater);
            text.writeTo(out);
            out.syncFlush();
            return new RenderedResponse(out.compressed.toByteArray(), (int) out.crc.getValue(), out.count, collectedAtMs);
        } catch (IOException e) {
            // Only in-memory streams are involved, which do not throw
            throw new UncheckedIOException(e);
        } finally {
            deflater.end();
        }
    }

    /**
     * The text appended to a prepared response, compressed as the final deflate block.
     *
     * @param deflate raw deflate data, the last block final
     * @param crc     CRC-32 of the text
     * @param length  size of the text
     */
    public record Tail(byte[] deflate, int crc, long length) {
        /**
         * @param text the text to append
         * @return the text compressed as the final block
         */
        public static Tail of(byte[] text) {
            Deflater deflater = new Deflater(Deflater.DEFAULT_COMPRESSION, true);
            try {
                deflater.setInput(text);
                deflater.finish();
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                byte[] buffer = new byte[BUFFER];
                while (!deflater.finished()) {
                    out.write(buffer, 0, deflater.deflate(buffer));
                }
                CRC32 crc = new CRC32();
                crc.update(text);
                return new Tail(out.toByteArray(), (int) crc.getValue(), text.length);
            } finally {
                deflater.end();
            }
        }
    }

    /**
     * @param tail the text appended per scrape
     * @return the size of the gzip body {@link #writeGzip} writes
     */
    public long gzipLength(Tail tail) {
        return GZIP_HEADER.length + deflate.length + tail.deflate().length + GZIP_TRAILER_BYTES;
    }

    /**
     * Writes this response followed by the tail as one gzip member.
     *
     * @param out  where to write
     * @param tail the text appended per scrape
     * @throws IOException if writing fails
     */
    public void writeGzip(OutputStream out, Tail tail) throws IOException {
        out.write(GZIP_HEADER);
        out.write(deflate);
        out.write(tail.deflate());
        int crc32 = crc32Combine(crc, tail.crc(), tail.length());
        long size = uncompressedBytes + tail.length();
        byte[] trailer = new byte[GZIP_TRAILER_BYTES];
        for (int i = 0; i < 4; i++) {
            // Little-endian; the cast keeps only the low byte, so >> and >>> give the same result
            trailer[i] = (byte) (crc32 >> (8 * i));
            trailer[4 + i] = (byte) (size >> (8 * i));
        }
        out.write(trailer);
    }

    /**
     * Writes the uncompressed text of this response, decompressing it on the fly.
     *
     * @param out where to write
     * @throws IOException if writing fails
     */
    public void writeText(OutputStream out) throws IOException {
        Inflater inflater = new Inflater(true);
        try {
            inflater.setInput(deflate);
            byte[] buffer = new byte[BUFFER];
            // The data ends with a sync flush, not a final block, so it is done when it needs input
            while (!inflater.needsInput()) {
                out.write(buffer, 0, inflater.inflate(buffer));
            }
        } catch (DataFormatException e) {
            throw new IOException("The prepared scrape response is corrupt", e);
        } finally {
            inflater.end();
        }
    }

    // CRC-32 of two concatenated blocks from the CRC-32 of each, as zlib's crc32_combine: the CRC
    // of the first is shifted over the length of the second by multiplying with x^(8 * length)
    // modulo the CRC polynomial, in the reflected bit order CRC-32 uses.
    private static final int POLY = 0xedb88320;
    private static final int[] X2N = new int[32];

    static {
        int p = 1 << 30; // x^1
        X2N[0] = p;
        for (int n = 1; n < 32; n++) {
            p = multModP(p, p);
            X2N[n] = p;
        }
    }

    /**
     * @param crc1    CRC-32 of the first block
     * @param crc2    CRC-32 of the second block
     * @param length2 length of the second block
     * @return CRC-32 of the first block followed by the second
     */
    static int crc32Combine(int crc1, int crc2, long length2) {
        return multModP(x2nModP(length2, 3), crc1) ^ crc2;
    }

    private static int multModP(int a, int b) {
        int m = 1 << 31;
        int p = 0;
        while (true) {
            if ((a & m) != 0) {
                p ^= b;
                if ((a & (m - 1)) == 0) {
                    break;
                }
            }
            m >>>= 1;
            b = (b & 1) != 0 ? (b >>> 1) ^ POLY : b >>> 1;
        }
        return p;
    }

    private static int x2nModP(long n, int k) {
        int p = 1 << 31; // x^0
        while (n != 0) {
            if ((n & 1) != 0) {
                p = multModP(X2N[k & 31], p);
            }
            n >>>= 1;
            k++;
        }
        return p;
    }

    /** Compresses what is written to it into raw deflate data, counting and checksumming the input. */
    private static final class DeflatingOutputStream extends OutputStream {
        private final Deflater deflater;
        private final ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        private final CRC32 crc = new CRC32();
        private final byte[] buffer = new byte[BUFFER];
        private long count;

        DeflatingOutputStream(Deflater deflater) {
            this.deflater = deflater;
        }

        @Override
        public void write(int b) {
            write(new byte[] {(byte) b}, 0, 1);
        }

        @Override
        public void write(byte[] b, int off, int len) {
            crc.update(b, off, len);
            count += len;
            deflater.setInput(b, off, len);
            while (!deflater.needsInput()) {
                compressed.write(buffer, 0, deflater.deflate(buffer, 0, buffer.length, Deflater.NO_FLUSH));
            }
        }

        void syncFlush() {
            int written;
            do {
                written = deflater.deflate(buffer, 0, buffer.length, Deflater.SYNC_FLUSH);
                compressed.write(buffer, 0, written);
            } while (written == buffer.length);
        }
    }
}
