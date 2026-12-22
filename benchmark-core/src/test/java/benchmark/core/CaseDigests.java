package benchmark.core;

import java.security.MessageDigest;
import java.util.HexFormat;

/** Emits only digests so scripts/verify.py can compare large ranges without parsing result sets. */
public final class CaseDigests {
    public static void main(String[] args) throws Exception {
        var sha = MessageDigest.getInstance("SHA-256");
        for (Scenario op : Scenario.values()) {
            if (op.write() || op.mixed() || op.batch()) {
                continue;
            }
            for (int uid : new int[]{0, 42, 989}) {
                int start = switch (uid) {
                    case 0 -> 0;
                    case 42 -> 200;
                    default -> 1000 - Math.max(1, op.window());
                };
                Query query = Query.of(op, op == Scenario.G02 ? uid + 1000 : uid, start);
                var keys = query.expectedKeys();
                for (Key key : keys) {
                    sha.update(key.bytes());
                }
                System.out.printf("%s %d %d %d %s%n", op, uid, start, keys.size(),
                        HexFormat.of().formatHex(sha.digest()));
            }
        }
    }
}
