package benchmark.core;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** A resolved read request. The key is the point or the inclusive lower bound. */
public record Query(Scenario op, Key start, int width) {
    public Query(Scenario op, Key start) {
        this(op, start, op.width());
    }

    public Query {
        if (op.write() || op.mixed() || op.batch()) {
            throw new IllegalArgumentException("Expected a single key or range");
        }
    }

    public static Query of(Scenario op, long uid, int offset) {
        return of(op, uid, offset, op.width());
    }

    static Query of(Scenario op, long uid, int offset, int width) {
        int seq = op.crossUser() ? 500 : op.window() > 0 || op.point() ? offset : 0;
        return new Query(op, new Key(uid, seq), width);
    }

    public Key end() {
        if (op.crossUser()) {
            return new Key(start.uid() + 10, 500);
        }
        int length = op.window() > 0 ? op.window() : width;
        return new Key(start.uid(), start.seq() + length);
    }

    public int expectedCount() {
        if (op.crossUser()) {
            return 10_000;
        }
        if (op.threshold() >= 0) {
            return Math.min(200 - op.threshold(), op.limit());
        }
        if (op.point()) {
            return op == Scenario.G02 ? 0 : 1;
        }
        return Math.min(end().seq() - start.seq(), op.limit());
    }

    public List<Key> expectedKeys() {
        if (op.point()) {
            return op == Scenario.G02 ? List.of() : List.of(start);
        }
        int count = op.crossUser() ? 10_000 : end().seq() - start.seq();
        List<Key> keys = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            int pos = start.seq() + i;
            Key key = new Key(start.uid() + pos / width, pos % width);
            if (op.threshold() < 0 || (key.seq() % 5 == 1 && Event.score(key) >= op.threshold())) {
                keys.add(key);
            }
        }
        if (op.reverse()) {
            Collections.reverse(keys);
        }
        return keys.subList(0, Math.min(keys.size(), op.limit()));
    }

    public void verify(List<Event> rows) {
        List<Key> expected = expectedKeys();
        if (rows.size() != expected.size()) {
            throw new IllegalStateException(this + " expected " + expected.size() + " rows, got " + rows.size());
        }
        List<Key> actual = new ArrayList<>(rows.size());
        for (Event event : rows) {
            event.verify(width);
            actual.add(event.key());
        }
        if (op.prefix()) {
            Collections.sort(actual);
        }
        if (!actual.equals(expected)) {
            throw new IllegalStateException("Wrong keys or order for " + this);
        }
    }
}
