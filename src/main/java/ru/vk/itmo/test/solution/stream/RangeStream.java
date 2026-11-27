package ru.vk.itmo.test.solution.stream;

import one.nio.http.Response;
import one.nio.net.Session;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.dao.Entry;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.util.Iterator;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.nio.charset.StandardCharsets.US_ASCII;

public final class RangeStream {

    private static final Logger log = LoggerFactory.getLogger(RangeStream.class);

    private static final byte[] HEX = "0123456789abcdef".getBytes(US_ASCII);
    private static final byte[] LAST_CHUNK = {'0', '\r', '\n', '\r', '\n'};
    private static final int SIZE_LINE_RESERVE = 2 * Integer.BYTES + 2;
    private static final int CHUNK_TRAILER = 2;
    private static final int MIN_PAYLOAD = 16;

    private static final int KEY = 0;
    private static final int SEPARATOR = 1;
    private static final int VALUE = 2;

    private final StreamingSession session;
    private final Iterator<Entry<MemorySegment>> entries;
    private final Executor executor;
    private final byte[] buffer;
    private final int payloadLimit;

    private Entry<MemorySegment> current;
    private int phase;
    private long offset;

    public RangeStream(
            StreamingSession session,
            Iterator<Entry<MemorySegment>> entries,
            Executor executor,
            int bufferSize
    ) {
        if (bufferSize < SIZE_LINE_RESERVE + MIN_PAYLOAD + CHUNK_TRAILER + LAST_CHUNK.length) {
            throw new IllegalArgumentException("Chunk buffer is too small: " + bufferSize);
        }
        this.session = session;
        this.entries = entries;
        this.executor = executor;
        this.buffer = new byte[bufferSize];
        this.payloadLimit = bufferSize - CHUNK_TRAILER - LAST_CHUNK.length;
    }

    public void start(Response headers) throws IOException {
        session.startStream(headers);
        produce();
    }

    private void schedule() {
        try {
            executor.execute(this::produce);
        } catch (RejectedExecutionException e) {
            log.warn("Range chunk rejected, closing session", e);
            session.scheduleClose();
        }
    }

    private void produce() {
        final Chunk chunk;
        try {
            chunk = nextChunk();
        } catch (RuntimeException e) {
            log.error("Range iteration failed", e);
            session.scheduleClose();
            return;
        }
        try {
            session.write(chunk);
        } catch (IOException e) {
            log.debug("Cannot send range chunk", e);
            session.scheduleClose();
        }
    }

    private Chunk nextChunk() {
        final int payloadStart = SIZE_LINE_RESERVE;
        final int payloadEnd = fillPayload(payloadStart);
        final int size = payloadEnd - payloadStart;
        if (size == 0) {
            System.arraycopy(LAST_CHUNK, 0, buffer, 0, LAST_CHUNK.length);
            return new Chunk(0, LAST_CHUNK.length, true);
        }

        int start = payloadStart;
        buffer[--start] = '\n';
        buffer[--start] = '\r';
        int remainingSize = size;
        do {
            buffer[--start] = HEX[remainingSize & 0xF];
            remainingSize >>>= 4;
        } while (remainingSize != 0);

        int end = payloadEnd;
        buffer[end++] = '\r';
        buffer[end++] = '\n';
        final boolean last = current == null && !entries.hasNext();
        if (last) {
            System.arraycopy(LAST_CHUNK, 0, buffer, end, LAST_CHUNK.length);
            end += LAST_CHUNK.length;
        }
        return new Chunk(start, end - start, last);
    }

    private int fillPayload(int start) {
        int end = start;
        while (end < payloadLimit) {
            if (current == null) {
                if (!entries.hasNext()) {
                    break;
                }
                current = entries.next();
                phase = KEY;
                offset = 0;
            }
            switch (phase) {
                case KEY -> {
                    end = copy(current.key(), end);
                    if (offset == current.key().byteSize()) {
                        phase = SEPARATOR;
                    }
                }
                case SEPARATOR -> {
                    buffer[end++] = '\n';
                    phase = VALUE;
                    offset = 0;
                }
                default -> {
                    end = copy(current.value(), end);
                    if (offset == current.value().byteSize()) {
                        current = null;
                    }
                }
            }
        }
        return end;
    }

    private int copy(MemorySegment segment, int end) {
        final int length = (int) Math.min(segment.byteSize() - offset, payloadLimit - end);
        MemorySegment.copy(segment, JAVA_BYTE, offset, buffer, end, length);
        offset += length;
        return end + length;
    }

    private final class Chunk extends Session.ArrayQueueItem {

        private final boolean last;

        Chunk(int from, int count, boolean last) {
            super(buffer, from, count, 0);
            this.last = last;
        }

        @Override
        public void release() {
            if (remaining() > 0) {
                return;
            }
            if (last) {
                session.finishStream();
            } else {
                schedule();
            }
        }
    }
}
