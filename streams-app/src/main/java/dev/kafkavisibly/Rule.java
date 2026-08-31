package dev.kafkavisibly;

/**
 * Elementary cellular automaton step. The only physics in the project
 * (BLUEPRINT §4.1) — everything else is Kafka.
 */
public final class Rule {
    private Rule() {}

    /** Next state of a cell under {@code rule} (0–255), given its neighbourhood. */
    public static int next(int rule, int left, int centre, int right) {
        int idx = (left << 2) | (centre << 1) | right;
        return (rule >> idx) & 1;
    }
}
