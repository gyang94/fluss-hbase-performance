package benchmark.core;

import site.ycsb.WorkloadException;

import java.util.Properties;
import java.util.Random;
import java.util.stream.Stream;

/** One YCSB READ contains distinct primary keys drawn without replacement. */
record BatchLookup(Scenario scenario, int size, int users, int population, int width) {
    static BatchLookup from(Scenario scenario, int users, Properties props) throws WorkloadException {
        int width = WorkloadSettings.width(scenario, props);
        int population = switch (scenario) {
            case B06 -> width;
            case B07 -> users;
            default -> users * width;
        };
        int size = WorkloadSettings.integer(scenario, props, "lookup.batch.size", 1, population);
        return new BatchLookup(scenario, size, users, population, width);
    }

    // Generate keys on demand so a streaming client can submit the first key immediately.
    Stream<Key> draw(Random random) {
        int uid = scenario == Scenario.B06 ? random.nextInt(users) : 0;
        return random.ints(0, population).distinct().limit(size).mapToObj(id -> switch (scenario) {
            case B06 -> new Key(uid, id);
            case B07 -> new Key(id, random.nextInt(width));
            default -> new Key(id / width, id % width);
        });
    }
}
