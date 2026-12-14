package com.scheduler.service;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

public final class DagValidator {

    private DagValidator() {
    }

    /**
     * Checks whether adding edge (jobId -> dependsOnId) introduces a cycle.
     * A cycle exists iff jobId is already reachable from dependsOnId along dependency edges.
     */
    public static boolean wouldCreateCycle(
            UUID jobId,
            UUID dependsOnId,
            Function<UUID, List<UUID>> dependenciesLookup
    ) {
        if (jobId.equals(dependsOnId)) {
            return true;
        }
        Set<UUID> visited = new HashSet<>();
        Deque<UUID> queue = new ArrayDeque<>();
        queue.add(dependsOnId);
        visited.add(dependsOnId);

        while (!queue.isEmpty()) {
            UUID current = queue.poll();
            for (UUID parent : dependenciesLookup.apply(current)) {
                if (parent.equals(jobId)) {
                    return true;
                }
                if (visited.add(parent)) {
                    queue.add(parent);
                }
            }
        }
        return false;
    }
}
