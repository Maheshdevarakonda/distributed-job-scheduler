package com.scheduler;

import com.scheduler.service.DagValidator;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class DagValidatorUnitTest {

    @Test
    void detectsSelfLoop() {
        UUID a = UUID.randomUUID();
        assertThat(DagValidator.wouldCreateCycle(a, a, id -> List.of())).isTrue();
    }

    @Test
    void detectsTransitiveCycle() {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        UUID c = UUID.randomUUID();

        // Current edges: B depends on A, C depends on B (C -> B -> A)
        Map<UUID, List<UUID>> graph = Map.of(
                b, List.of(a),
                c, List.of(b)
        );

        // Adding A -> C would close cycle A -> C -> B -> A
        assertThat(DagValidator.wouldCreateCycle(a, c, id -> graph.getOrDefault(id, List.of()))).isTrue();
    }

    @Test
    void allowsValidDiamondDag() {
        UUID root = UUID.randomUUID();
        UUID left = UUID.randomUUID();
        UUID right = UUID.randomUUID();
        UUID leaf = UUID.randomUUID();

        Map<UUID, List<UUID>> graph = Map.of(
                left, List.of(root),
                right, List.of(root),
                leaf, List.of(left)
        );

        // Adding leaf -> right keeps it acyclic
        assertThat(DagValidator.wouldCreateCycle(leaf, right, id -> graph.getOrDefault(id, List.of()))).isFalse();
    }
}
