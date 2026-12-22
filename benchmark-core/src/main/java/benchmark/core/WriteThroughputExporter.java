package benchmark.core;

import site.ycsb.measurements.exporter.TextMeasurementsExporter;

import java.io.IOException;
import java.io.OutputStream;

/** Use YCSB's own wall clock, including worker setup, final flush and completion callbacks. */
public final class WriteThroughputExporter extends TextMeasurementsExporter {
    private long runtimeMs;

    public WriteThroughputExporter(OutputStream out) {
        super(out);
    }

    @Override
    public void write(String operation, String name, long value) throws IOException {
        super.write(operation, name, value);
        if (operation.equals("OVERALL") && name.equals("RunTime(ms)")) {
            runtimeMs = value;
        } else if (runtimeMs > 0 && name.equals("Operations")
                && (operation.equals("INSERT-ACK") || operation.equals("UPDATE-ACK") || operation.equals("READ-ACK"))) {
            super.write(operation, "Throughput(rows/sec)", value * 1000.0 / runtimeMs);
        }
    }
}
