package benchmark.core;

import site.ycsb.WorkloadException;

import java.io.IOException;
import java.util.Properties;

/** Validate YCSB properties once during initialization, outside the request path. */
final class WorkloadSettings {
    private WorkloadSettings() {}

    private static final Properties EXTENDED = new Properties();

    static {
        try (var input = WorkloadSettings.class.getResourceAsStream("extended.properties")) {
            if (input == null) {
                throw new IOException("Missing extended.properties");
            }
            EXTENDED.load(input);
        } catch (IOException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    static int integer(Scenario scenario, Properties props, String key, int min, int max)
            throws WorkloadException {
        String value = props.getProperty(key, EXTENDED.getProperty(scenario.name() + "." + key));
        if (value == null) {
            throw new WorkloadException("Missing " + key + " for " + scenario.name()
                    + ". Load workloads/" + scenario.name() + ".properties");
        }
        try {
            int parsed = Integer.parseInt(value.trim());
            if (parsed >= min && parsed <= max) {
                return parsed;
            }
        } catch (NumberFormatException ignored) {
            // Report the supported range for malformed values as well.
        }
        throw new WorkloadException(key + " for " + scenario.name() + " must be an integer in ["
                + min + "," + max + "], got " + value);
    }

    // Only the first wave shares a configurable table layout. Other cases use fixed ranges.
    static int width(Scenario scenario, Properties props) throws WorkloadException {
        return switch (scenario) {
            case I01, B04, P01, U01, M01, M02 -> props.getProperty("rows.per.user") != null
                    ? integer(scenario, props, "rows.per.user", 1, Integer.MAX_VALUE) : scenario.width();
            default -> scenario.width();
        };
    }
}
