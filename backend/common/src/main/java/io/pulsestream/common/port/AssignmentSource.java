package io.pulsestream.common.port;

import java.util.List;

/** Partitions of {@code orders} this pod currently consumes. */
public interface AssignmentSource {

    List<Integer> assignedPartitions();
}
