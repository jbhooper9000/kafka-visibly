package dev.kafkavisibly;

/**
 * Entry point. Skeleton — implement at milestone M1 (BLUEPRINT §7).
 *
 * The topology to build is specified in BLUEPRINT §4:
 *
 *   cells (source)
 *     -> flatMap into three neighbour contributions        (§4.2)
 *     -> .repartition(Repartitioned.as("neighbourhood"))   (§4.2, invariant P5)
 *     -> NeighbourhoodProcessor, store "slots"             (§4.3, invariants P1 P3 P4)
 *     -> Governor, store "holding", wall-clock punctuator  (§4.4, invariant P2)
 *     -> .to("cells")   // feedback closes through the broker, on purpose
 *
 * Plus a plain KafkaConsumer thread on "control" feeding a Knobs object (§4.5).
 * All configuration comes from the env vars listed in §4.6; INSTANCE defaults
 * to the container hostname.
 */
public final class App {
    public static void main(String[] args) {
        // TODO(M1): read env config (§4.6).
        // TODO(M1): start the Knobs control-consumer thread (§4.5).
        // TODO(M1): build the topology (§4.2-§4.4) and start KafkaStreams,
        //           with a shutdown hook calling streams.close().
        throw new UnsupportedOperationException(
            "Not implemented yet - see BLUEPRINT.md, milestone M1");
    }
}
