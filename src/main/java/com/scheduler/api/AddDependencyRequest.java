package com.scheduler.api;

import jakarta.validation.constraints.NotNull;

import java.util.UUID;

public record AddDependencyRequest(@NotNull UUID dependsOnJobId) {
}
