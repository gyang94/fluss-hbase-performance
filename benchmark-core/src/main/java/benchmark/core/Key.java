package benchmark.core;

import java.nio.ByteBuffer;

public record Key(long uid, int seq) implements Comparable<Key> {
    public Key {
        if (uid < 0 || seq < 0) {
            throw new IllegalArgumentException("Negative key component");
        }
    }

    public byte[] bytes() {
        return ByteBuffer.allocate(12).putLong(uid).putInt(seq).array();
    }

    public String external() {
        return uid + ":" + seq;
    }

    public static Key parse(String key) {
        int split = key.indexOf(':');
        return new Key(Long.parseLong(key, 0, split, 10), Integer.parseInt(key, split + 1, key.length(), 10));
    }

    public static Key decode(byte[] bytes) {
        if (bytes.length != 12) {
            throw new IllegalArgumentException("Expected a 12-byte key");
        }
        var buffer = ByteBuffer.wrap(bytes);
        return new Key(buffer.getLong(), buffer.getInt());
    }

    @Override
    public int compareTo(Key other) {
        int order = Long.compare(uid, other.uid);
        return order != 0 ? order : Integer.compare(seq, other.seq);
    }
}
