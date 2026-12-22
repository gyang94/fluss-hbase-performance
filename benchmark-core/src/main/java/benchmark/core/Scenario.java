package benchmark.core;

/** Workload scenarios. Mixed scenarios expand into individual requests. */
public enum Scenario {
    I01, U01, G01, G02,
    B01, B02, B03, B04, B05, B06, B07,
    S01, S02, S03, S04,
    P01, P02, P03,
    R01, R02, R03,
    F01, F02, F03, F04,
    L01, L02, L03, L04, L05,
    M01, M02, M03, M04, M05;

    public boolean batch() {
        return switch (this) {
            case B01, B02, B03, B04, B05, B06, B07 -> true;
            default -> false;
        };
    }

    public int width() {
        return switch (this) {
            case P02 -> 100;
            case P03 -> 10;
            default -> 1000;
        };
    }

    public boolean write() {
        return this == I01 || this == U01;
    }

    public boolean point() {
        return this == G01 || this == G02;
    }

    public boolean prefix() {
        return this == P01 || this == P02 || this == P03;
    }

    public boolean reverse() {
        return this == R01 || this == R02 || this == R03;
    }

    public boolean crossUser() {
        return this == S04 || this == R03;
    }

    public boolean mixed() {
        return switch (this) {
            case M01, M02, M03, M04, M05 -> true;
            default -> false;
        };
    }

    public boolean countedMix() {
        return this == M01 || this == M02;
    }

    public int window() {
        return switch (this) {
            case S01, R01 -> 100;
            case S02 -> 10;
            case S03 -> 500;
            default -> 0;
        };
    }

    public int threshold() {
        return switch (this) {
            case F01, L01, L02, L03 -> 100;
            case F02, L04 -> 190;
            case F03, L05 -> 199;
            case F04 -> 200;
            default -> -1;
        };
    }

    public int limit() {
        return switch (this) {
            case R02, L01, L04, L05 -> 10;
            case L02 -> 1;
            case L03 -> 50;
            default -> Integer.MAX_VALUE;
        };
    }
}
