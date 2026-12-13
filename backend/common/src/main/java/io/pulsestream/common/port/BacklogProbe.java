package io.pulsestream.common.port;

import java.util.Map;

/** Unprocessed messages per partition of {@code orders}. */
public interface BacklogProbe {

    Map<Integer, Long> backlog();
}
