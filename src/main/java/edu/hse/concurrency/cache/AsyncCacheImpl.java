package edu.hse.concurrency.cache;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;

public class AsyncCacheImpl<K, V> implements AsyncCache<K, V> {

    private final Object lock = new Object();
    private final Map<K, Entry<K, V>> entries = new HashMap<>();
    private final Set<CompletableFuture<V>> pending = new HashSet<>();
    private final CacheLoader<K, V> loader;
    private final LongSupplier nanoTime;
    private final long freshNanos;
    private final long totalNanos;
    private final long timeoutNanos;
    private final ThreadPoolExecutor workers;
    private final ScheduledThreadPoolExecutor timers;
    private boolean closed;

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader) {
        this(config, loader, System::nanoTime);
    }

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader, LongSupplier nanoTime) {
        Objects.requireNonNull(config, "config");
        this.loader = Objects.requireNonNull(loader, "loader");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        freshNanos = config.freshTtl().toNanos();
        totalNanos = freshNanos + config.staleTtl().toNanos();
        timeoutNanos = config.loadTimeout().toNanos();
        workers = new ThreadPoolExecutor(config.workers(), config.workers(), 0, TimeUnit.NANOSECONDS,
                new ArrayBlockingQueue<>(config.queueCapacity()),
                Thread.ofPlatform().name("cache-worker-", 0).factory(), new ThreadPoolExecutor.AbortPolicy());
        timers = new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().name("cache-timer-", 0).factory());
        timers.setRemoveOnCancelPolicy(true);
    }

    @Override
    public CompletableFuture<V> get(K key) {
        Objects.requireNonNull(key, "key");
        Attempt<K, V> attempt;
        Throwable failure = null;
        V cached = null;
        CompletableFuture<V> waiting = null;
        synchronized (lock) {
            if (closed) {
                return CompletableFuture.failedFuture(new IllegalStateException("cache is closed"));
            }
            Entry<K, V> entry = entries.computeIfAbsent(key, ignored -> new Entry<>());
            long age = entry.value == null ? Long.MAX_VALUE : nanoTime.getAsLong() - entry.published;
            if (entry.value != null && age < freshNanos) {
                return CompletableFuture.completedFuture(entry.value);
            }
            if (entry.value != null && age < totalNanos) {
                cached = entry.value;
            }
            attempt = entry.attempt;
            if (attempt == null) {
                attempt = new Attempt<>(key, entry, this);
                entry.attempt = attempt;
                try {
                    workers.execute(attempt);
                    Attempt<K, V> scheduled = attempt;
                    attempt.timer = timers.schedule(() -> Thread.startVirtualThread(() -> expire(scheduled)),
                            Math.max(0, timeoutNanos - (System.nanoTime() - attempt.startedAt)),
                            TimeUnit.NANOSECONDS);
                } catch (RejectedExecutionException rejected) {
                    attempt.finished = true;
                    entry.attempt = null;
                    failure = rejected;
                }
            }
            if (cached == null) {
                if (failure == null && (attempt.expired
                        || System.nanoTime() - attempt.startedAt >= timeoutNanos)) {
                    return CompletableFuture.failedFuture(new TimeoutException("load timed out"));
                }
                waiting = attempt.result.handleAsync((value, error) -> {
                    if (error != null) {
                        throw new CompletionException(error);
                    }
                    return value;
                }, Thread::startVirtualThread);
                pending.add(waiting);
                CompletableFuture<V> registered = waiting;
                waiting.whenComplete((value, error) -> {
                    synchronized (lock) {
                        pending.remove(registered);
                    }
                });
            }
        }
        if (failure != null) {
            attempt.result.completeExceptionally(failure);
        }
        if (cached != null) {
            return CompletableFuture.completedFuture(cached);
        }
        return waiting;
    }

    @Override
    public void close() {
        var attempts = new ArrayList<Attempt<K, V>>();
        ArrayList<CompletableFuture<V>> waiters;
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            waiters = new ArrayList<>(pending);
            pending.clear();
            for (Entry<K, V> entry : entries.values()) {
                if (entry.attempt != null) {
                    Attempt<K, V> attempt = entry.attempt;
                    attempt.finished = true;
                    attempt.timer.cancel(false);
                    attempts.add(attempt);
                }
            }
            entries.clear();
        }
        workers.shutdownNow();
        timers.shutdownNow();
        for (Attempt<K, V> attempt : attempts) {
            attempt.result.completeExceptionally(new IllegalStateException("cache is closed"));
        }
        for (CompletableFuture<V> waiter : waiters) {
            waiter.completeExceptionally(new IllegalStateException("cache is closed"));
        }
    }

    private void expire(Attempt<K, V> attempt) {
        synchronized (lock) {
            if (closed || attempt.finished) {
                return;
            }
            attempt.expired = true;
            if (!attempt.running) {
                workers.remove(attempt);
                attempt.finished = true;
                attempt.entry.attempt = null;
            }
        }
        attempt.result.completeExceptionally(new TimeoutException("load timed out"));
    }

    private void finish(Attempt<K, V> attempt, V value, Throwable error) {
        Throwable failure = error;
        while (failure instanceof CompletionException && failure.getCause() != null) {
            failure = failure.getCause();
        }
        if (failure == null && value == null) {
            failure = new NullPointerException("loader returned null value");
        }
        synchronized (lock) {
            if (closed || attempt.finished) {
                return;
            }
            attempt.finished = true;
            attempt.entry.attempt = null;
            attempt.timer.cancel(false);
            if (attempt.expired || System.nanoTime() - attempt.startedAt >= timeoutNanos) {
                failure = new TimeoutException("load timed out");
            } else if (failure == null) {
                attempt.entry.value = value;
                attempt.entry.published = nanoTime.getAsLong();
            }
        }
        if (failure == null) {
            attempt.result.complete(value);
        } else {
            attempt.result.completeExceptionally(failure);
        }
    }

    void load(Attempt<K, V> attempt) {
        boolean timedOut;
        synchronized (lock) {
            if (closed || attempt.finished) {
                return;
            }
            timedOut = System.nanoTime() - attempt.startedAt >= timeoutNanos;
            if (!timedOut) {
                attempt.running = true;
            }
        }
        if (timedOut) {
            expire(attempt);
            return;
        }
        try {
            Objects.requireNonNull(loader.load(attempt.key, this), "loader returned null stage")
                    .whenComplete((value, error) -> finish(attempt, value, error));
        } catch (Throwable error) {
            finish(attempt, null, error);
        }
    }
}
