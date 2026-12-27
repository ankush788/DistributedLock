package com.DistributedLock.dto;

import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Snapshot of all acquired locks, queued waiters, and wait-for dependencies stored in Redis.
 */
@Schema(description = "Snapshot of acquired locks, queued waiters, and wait-for graph from Redis")
public record ActiveLocksResponseDto(
        List<ActiveLockHolder> acquire,
        List<ActiveStreamInfo> queue,
        Map<String, Set<String>> waitGraph
) {
    public record ActiveLockHolder(
            String lockName,
            String clientId,
            long ttlSeconds
    ) {}

    public record ActiveStreamInfo(
            String lockName,
            String clientId,
            int queuePosition,
            long ttlSeconds
    ) {}
}
