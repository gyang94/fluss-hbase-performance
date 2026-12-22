package benchmark.core;

import site.ycsb.ByteArrayByteIterator;
import site.ycsb.ByteIterator;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

public record Event(Key key, int status, int score, long rev, byte[] payload) {
    // The YCSB boundary carries one fixed-size metadata field and the original payload.
    public HashMap<String, ByteIterator> fields() {
        var fields = new HashMap<String, ByteIterator>(4);
        putFields(fields, "");
        return fields;
    }

    void putFields(Map<String, ByteIterator> fields, String prefix) {
        byte[] meta = ByteBuffer.allocate(16).putInt(status).putInt(score).putLong(rev).array();
        fields.put(prefix + "meta", new ByteArrayByteIterator(meta));
        fields.put(prefix + "payload", new ByteArrayByteIterator(payload));
    }

    public static Event fromFields(Key key, Map<String, ByteIterator> fields) {
        return fromFields(key, fields, "");
    }

    static Event fromFields(Key key, Map<String, ByteIterator> fields, String prefix) {
        var meta = ByteBuffer.wrap(fields.get(prefix + "meta").toArray());
        return new Event(key, meta.getInt(), meta.getInt(), meta.getLong(), fields.get(prefix + "payload").toArray());
    }

    public static int score(Key key) {
        return (int) ((73L * (key.seq() / 5) + key.uid()) % 200);
    }

    public static Event generate(Key key, int width, long rev) {
        byte[] payload = new byte[996];
        long index = key.uid() * width + key.seq();
        new Random(20261216L ^ (index << 20) ^ rev).nextBytes(payload);
        return new Event(key, key.seq() % 5, score(key), rev, payload);
    }

    public void verify(int width) {
        Event expected = generate(key, width, rev);
        if (rev < 0 || status != expected.status || score != expected.score
                || !Arrays.equals(payload, expected.payload)) {
            throw new IllegalStateException("Invalid content for " + key + " rev=" + rev);
        }
    }
}
