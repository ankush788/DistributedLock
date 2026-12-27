package com.DistributedLock.deadlock;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Redis-backed Directed "Wait-For Graph" tracking active locks and client dependencies.
 *
 * Redis Keys:
 * - lock:meta:holders            (Hash)  : lockName -> clientId currently holding the lock
 * - lock:meta:waiters            (Set)   : all waitingClientIds with outgoing wait edges
 * - lock:meta:wait:<clientId>    (Set)   : holdingClientIds that <clientId> is waiting for
 *
 * Survives backend restarts and stays shared across multiple service instances.
 */
@Slf4j
@Component
public class LockDependencyGraph {

    public static final String HOLDERS_KEY = "lock:meta:holders";
    public static final String WAITERS_INDEX_KEY = "lock:meta:waiters";
    public static final String WAIT_PREFIX = "lock:meta:wait:";

    private final StringRedisTemplate redisTemplate;

    // Fallback maps used ONLY in unit tests that instantiate via new LockDependencyGraph()
    private final Map<String, String> localLockHolders;
    private final Map<String, Set<String>> localWaitGraph;

    @Autowired
    public LockDependencyGraph(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
        this.localLockHolders = null;
        this.localWaitGraph = null;
    }

    /**
     * Unit-test-only constructor (in-memory fallback when no Redis template is provided).
     */
    public LockDependencyGraph() {
        this.redisTemplate = null;
        this.localLockHolders = new ConcurrentHashMap<>();
        this.localWaitGraph = new ConcurrentHashMap<>();
    }

    public void recordAcquired(String lockName, String clientId) {
        if (redisTemplate != null) {
            redisTemplate.opsForHash().put(HOLDERS_KEY, lockName, clientId);
        } else {
            localLockHolders.put(lockName, clientId);
        }
        log.debug("Graph: Client '{}' acquired lock '{}'", clientId, lockName);
    }

    public void recordWaiting(String waitingClientId, String holdingClientId) {
        if (redisTemplate != null) {
            redisTemplate.opsForSet().add(WAIT_PREFIX + waitingClientId, holdingClientId);
            redisTemplate.opsForSet().add(WAITERS_INDEX_KEY, waitingClientId);
        } else {
            localWaitGraph.computeIfAbsent(waitingClientId, k -> ConcurrentHashMap.newKeySet()).add(holdingClientId);
        }
        log.debug("Graph: Edge added [{} -> {}]", waitingClientId, holdingClientId);
    }

    public void updateWaiting(String waitingClientId, String oldHolder, String newHolder) {
        if (redisTemplate != null) {
            if (oldHolder != null) {
                redisTemplate.opsForSet().remove(WAIT_PREFIX + waitingClientId, oldHolder);
            }
            if (newHolder != null) {
                recordWaiting(waitingClientId, newHolder);
            } else {
                Long size = redisTemplate.opsForSet().size(WAIT_PREFIX + waitingClientId);
                if (size == null || size == 0) {
                    redisTemplate.opsForSet().remove(WAITERS_INDEX_KEY, waitingClientId);
                }
            }
        } else {
            Set<String> targets = localWaitGraph.get(waitingClientId);
            if (targets != null && oldHolder != null) {
                targets.remove(oldHolder);
            }
            if (newHolder != null) {
                recordWaiting(waitingClientId, newHolder);
            }
        }
        log.debug("Graph: Updated edge for [{}] from [{}] to [{}]", waitingClientId, oldHolder, newHolder);
    }

    public void removeClient(String clientId) {
        if (redisTemplate != null) {
            redisTemplate.delete(WAIT_PREFIX + clientId);
            redisTemplate.opsForSet().remove(WAITERS_INDEX_KEY, clientId);
            removeIncomingEdges(clientId);
        } else {
            localWaitGraph.remove(clientId);
            localWaitGraph.values().forEach(targets -> targets.remove(clientId));
        }
    }

    public void recordReleased(String lockName, String clientId) {
        if (redisTemplate != null) {
            Object current = redisTemplate.opsForHash().get(HOLDERS_KEY, lockName);
            if (clientId.equals(current)) {
                redisTemplate.opsForHash().delete(HOLDERS_KEY, lockName);
            }
            removeIncomingEdges(clientId);
        } else {
            localLockHolders.remove(lockName, clientId);
            localWaitGraph.values().forEach(targets -> targets.remove(clientId));
        }
        log.debug("Graph: Lock '{}' released by client '{}'", lockName, clientId);
    }

    public String getLockHolder(String lockName) {
        if (redisTemplate != null) {
            Object value = redisTemplate.opsForHash().get(HOLDERS_KEY, lockName);
            return value != null ? value.toString() : null;
        }
        return localLockHolders.get(lockName);
    }

    /**
     * Returns all tracked lock holders (lockName -> clientId).
     */
    public Map<String, String> getAllHolders() {
        if (redisTemplate != null) {
            Map<Object, Object> raw = redisTemplate.opsForHash().entries(HOLDERS_KEY);
            Map<String, String> result = new LinkedHashMap<>();
            raw.forEach((k, v) -> {
                if (k != null && v != null) {
                    result.put(k.toString(), v.toString());
                }
            });
            return result;
        }
        return new LinkedHashMap<>(localLockHolders);
    }

    public void removeHolderEntry(String lockName) {
        if (redisTemplate != null) {
            redisTemplate.opsForHash().delete(HOLDERS_KEY, lockName);
        } else {
            localLockHolders.remove(lockName);
        }
    }

    public Map<String, Set<String>> getWaitGraph() {
        if (redisTemplate != null) {
            Set<String> waiters = redisTemplate.opsForSet().members(WAITERS_INDEX_KEY);
            if (waiters == null || waiters.isEmpty()) {
                return Collections.emptyMap();
            }
            Map<String, Set<String>> snapshot = new HashMap<>();
            for (String waiter : waiters) {
                Set<String> targets = redisTemplate.opsForSet().members(WAIT_PREFIX + waiter);
                if (targets != null && !targets.isEmpty()) {
                    snapshot.put(waiter, targets);
                } else {
                    redisTemplate.opsForSet().remove(WAITERS_INDEX_KEY, waiter);
                }
            }
            return Collections.unmodifiableMap(snapshot);
        }
        return Collections.unmodifiableMap(localWaitGraph);
    }

    public void clear() {
        if (redisTemplate != null) {
            Set<String> waiters = redisTemplate.opsForSet().members(WAITERS_INDEX_KEY);
            if (waiters != null) {
                for (String waiter : waiters) {
                    redisTemplate.delete(WAIT_PREFIX + waiter);
                }
            }
            redisTemplate.delete(WAITERS_INDEX_KEY);
            redisTemplate.delete(HOLDERS_KEY);
        } else {
            localLockHolders.clear();
            localWaitGraph.clear();
        }
    }

    private void removeIncomingEdges(String holderClientId) {
        Set<String> waiters = redisTemplate.opsForSet().members(WAITERS_INDEX_KEY);
        if (waiters == null || waiters.isEmpty()) {
            return;
        }
        for (String waiter : waiters) {
            String key = WAIT_PREFIX + waiter;
            redisTemplate.opsForSet().remove(key, holderClientId);
            Long remaining = redisTemplate.opsForSet().size(key);
            if (remaining == null || remaining == 0) {
                redisTemplate.opsForSet().remove(WAITERS_INDEX_KEY, waiter);
            }
        }
    }
}
