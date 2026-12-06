package edu.hse.concurrency.cache;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(10)
class AsyncCacheContractTest {

    private static final CacheConfig CONFIG = new CacheConfig(Duration.ofSeconds(1), Duration.ofSeconds(2),
            Duration.ofSeconds(3), 1, 8);

    private static Throwable failure(CompletableFuture<?> future) {
        return assertThrows(ExecutionException.class, () -> future.get(3, SECONDS)).getCause();
    }

    @Test
    void publicationStartsTheTtlAndZeroStaleExpiresAtTheBoundary() throws Exception {
        var clock = new AtomicLong();
        var calls = new AtomicInteger();
        var source = new CompletableFuture<String>();
        var config = new CacheConfig(Duration.ofNanos(10), Duration.ZERO, Duration.ofSeconds(3), 1, 8);
        try (var cache = new AsyncCacheImpl<String, String>(config, (key, owner) ->
                calls.incrementAndGet() == 1 ? source : CompletableFuture.completedFuture("second"), clock::get)) {
            var first = cache.get("key");
            clock.set(100);
            source.complete("first");
            assertEquals("first", first.get(3, SECONDS));
            clock.set(109);
            assertEquals("first", cache.get("key").get(3, SECONDS));
            assertEquals(1, calls.get());
            clock.set(110);
            assertEquals("second", cache.get("key").get(3, SECONDS));
            assertEquals(2, calls.get());
        }
    }

    @Test
    void concurrentMissesAndForcedCompletionRemainIndependent() throws Exception {
        var calls = new AtomicInteger();
        var source = new CompletableFuture<String>();
        var ready = new CountDownLatch(64);
        var release = new CountDownLatch(1);
        try (var cache = new AsyncCacheImpl<String, String>(CONFIG, (key, owner) -> {
            calls.incrementAndGet();
            return source;
        }); var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var requests = new ArrayList<CompletableFuture<CompletableFuture<String>>>();
            for (int i = 0; i < 64; i++) {
                requests.add(CompletableFuture.supplyAsync(() -> {
                    ready.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException interrupted) {
                        throw new CompletionException(interrupted);
                    }
                    return cache.get("key");
                }, clients));
            }
            assertTrue(ready.await(3, SECONDS));
            release.countDown();
            var waiters = new ArrayList<CompletableFuture<String>>();
            for (var request : requests) {
                waiters.add(request.get(3, SECONDS));
            }
            assertNotSame(waiters.get(0), waiters.get(1));
            waiters.get(0).complete("local");
            waiters.get(1).completeExceptionally(new IOException("local"));
            waiters.get(2).cancel(true);
            source.complete("shared");
            for (int i = 3; i < waiters.size(); i++) {
                assertEquals("shared", waiters.get(i).get(3, SECONDS));
            }
            assertEquals("shared", cache.get("key").get(3, SECONDS));
            assertEquals(1, calls.get());
        }
    }

    @Test
    void loaderFailuresAreUnwrappedAndCanBeRetried() throws Exception {
        var expected = new IOException("unavailable");
        for (int mode = 0; mode < 4; mode++) {
            int selected = mode;
            var calls = new AtomicInteger();
            try (var cache = new AsyncCacheImpl<String, String>(CONFIG, (key, owner) -> {
                if (calls.incrementAndGet() > 1) {
                    return CompletableFuture.completedFuture("ready");
                }
                return switch (selected) {
                    case 0 -> throw new CompletionException(new CompletionException(expected));
                    case 1 -> CompletableFuture.failedFuture(new CompletionException(new CompletionException(expected)));
                    case 2 -> null;
                    default -> CompletableFuture.completedFuture(null);
                };
            })) {
                var error = failure(cache.get("key"));
                if (mode < 2) {
                    assertSame(expected, error);
                } else {
                    assertInstanceOf(NullPointerException.class, error);
                }
                assertEquals("ready", cache.get("key").get(3, SECONDS));
            }
        }
    }

    @Test
    void queuedTimeoutRemovesTheTaskWithoutCallingTheLoader() throws Exception {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var queuedCalls = new AtomicInteger();
        var config = new CacheConfig(Duration.ofSeconds(1), Duration.ZERO, Duration.ofMillis(200), 1, 1);
        try (var cache = new AsyncCacheImpl<String, String>(config, (key, owner) -> {
            if (key.equals("busy")) {
                started.countDown();
                release.await();
            } else if (key.equals("queued")) {
                queuedCalls.incrementAndGet();
            }
            return CompletableFuture.completedFuture(key);
        })) {
            var busy = cache.get("busy");
            assertTrue(started.await(3, SECONDS));
            var queued = cache.get("queued");
            assertInstanceOf(TimeoutException.class, failure(busy));
            assertInstanceOf(TimeoutException.class, failure(queued));
            var replacement = cache.get("replacement");
            assertFalse(replacement.isDone());
            release.countDown();
            assertEquals("replacement", replacement.get(3, SECONDS));
            assertEquals(0, queuedCalls.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    void lateResultDoesNotPublishOrReleaseARunningAttemptEarly() throws Exception {
        var calls = new AtomicInteger();
        var started = new CountDownLatch(1);
        var source = new CompletableFuture<String>();
        var config = new CacheConfig(Duration.ofSeconds(1), Duration.ZERO, Duration.ofMillis(200), 1, 8);
        try (var cache = new AsyncCacheImpl<String, String>(config, (key, owner) -> {
            started.countDown();
            return calls.incrementAndGet() == 1 ? source : CompletableFuture.completedFuture("new");
        })) {
            var first = cache.get("key");
            assertTrue(started.await(3, SECONDS));
            assertInstanceOf(TimeoutException.class, failure(first));
            var lateJoiner = cache.get("key");
            assertTrue(lateJoiner.isDone());
            assertInstanceOf(TimeoutException.class, failure(lateJoiner));
            assertEquals(1, calls.get());
            source.complete("late");
            assertEquals("new", cache.get("key").get(3, SECONDS));
            assertEquals(2, calls.get());
        }
    }

    @Test
    void refreshTimeoutRunsWithoutWaitersAndDoesNotChangeTheRecord() throws Exception {
        var clock = new AtomicLong();
        var calls = new AtomicInteger();
        var refresh = new CompletableFuture<String>();
        var config = new CacheConfig(Duration.ofNanos(10), Duration.ofNanos(20), Duration.ofMillis(200), 1, 8);
        try (var cache = new AsyncCacheImpl<String, String>(config, (key, owner) ->
                calls.incrementAndGet() == 1 ? CompletableFuture.completedFuture("old") : refresh, clock::get)) {
            assertEquals("old", cache.get("key").get(3, SECONDS));
            clock.set(10);
            assertEquals("old", cache.get("key").get(3, SECONDS));
            Thread.sleep(300);
            clock.set(30);
            var expired = cache.get("key");
            assertTrue(expired.isDone());
            assertInstanceOf(TimeoutException.class, failure(expired));
            refresh.complete("late");
            clock.set(10);
            assertEquals("old", cache.get("key").get(3, SECONDS));
        }
    }

    @Test
    void refreshFailureKeepsTheOldValueAndAllowsRetry() throws Exception {
        var clock = new AtomicLong();
        var calls = new AtomicInteger();
        var refresh = new CompletableFuture<String>();
        try (var cache = new AsyncCacheImpl<String, String>(CONFIG, (key, owner) -> switch (calls.incrementAndGet()) {
            case 1 -> CompletableFuture.completedFuture("old");
            case 2 -> refresh;
            default -> CompletableFuture.completedFuture("new");
        }, clock::get)) {
            assertEquals("old", cache.get("key").get(3, SECONDS));
            clock.set(Duration.ofSeconds(1).toNanos());
            assertEquals("old", cache.get("key").get(3, SECONDS));
            clock.set(Duration.ofSeconds(3).toNanos());
            var waiting = cache.get("key");
            refresh.completeExceptionally(new IOException("unavailable"));
            assertInstanceOf(IOException.class, failure(waiting));
            clock.set(Duration.ofSeconds(1).toNanos());
            assertEquals("old", cache.get("key").get(3, SECONDS));
            clock.set(Duration.ofSeconds(3).toNanos());
            assertEquals("new", cache.get("key").get(3, SECONDS));
        }
    }

    @Test
    void fullQueuePreservesFreshAndStaleHitsAndRejectedRefreshCanRetry() throws Exception {
        var clock = new AtomicLong();
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var config = new CacheConfig(Duration.ofNanos(10), Duration.ofNanos(20), Duration.ofSeconds(3), 1, 1);
        try (var cache = new AsyncCacheImpl<String, String>(config, (key, owner) -> {
            if (key.equals("busy")) {
                started.countDown();
                release.await();
            }
            return CompletableFuture.completedFuture(key);
        }, clock::get)) {
            assertEquals("hit", cache.get("hit").get(3, SECONDS));
            var busy = cache.get("busy");
            assertTrue(started.await(3, SECONDS));
            var queued = cache.get("queued");
            assertInstanceOf(RejectedExecutionException.class, failure(cache.get("overflow")));
            var fresh = cache.get("hit");
            assertTrue(fresh.isDone());
            assertEquals("hit", fresh.get(3, SECONDS));
            clock.set(10);
            var stale = cache.get("hit");
            assertTrue(stale.isDone());
            assertEquals("hit", stale.get(3, SECONDS));
            release.countDown();
            busy.get(3, SECONDS);
            queued.get(3, SECONDS);
            clock.set(30);
            assertEquals("hit", cache.get("hit").get(3, SECONDS));
        } finally {
            release.countDown();
        }
    }

    @Test
    void userContinuationCanEnterTheCacheFromAnotherThread() throws Exception {
        var source = new CompletableFuture<String>();
        try (var cache = new AsyncCacheImpl<String, String>(CONFIG, (key, owner) -> source)) {
            var waiting = cache.get("key");
            var callback = waiting.thenApply(value -> {
                try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
                    return clients.submit(() -> cache.get("key")).get(1, SECONDS).get(1, SECONDS);
                } catch (Exception failure) {
                    throw new CompletionException(failure);
                }
            });
            source.complete("ready");
            assertEquals("ready", callback.get(3, SECONDS));
        }
    }

    @Test
    void slowContinuationDoesNotDelayOtherWaitersOrTimeouts() throws Exception {
        var source = new CompletableFuture<String>();
        var blocked = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var config = new CacheConfig(Duration.ofSeconds(1), Duration.ZERO, Duration.ofMillis(200), 1, 8);
        try (var cache = new AsyncCacheImpl<String, String>(config, (key, owner) -> source)) {
            var first = cache.get("key");
            var second = cache.get("key");
            second.whenComplete((value, error) -> {
                blocked.countDown();
                try {
                    release.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(blocked.await(3, SECONDS));
            assertInstanceOf(TimeoutException.class, failure(first));
            assertInstanceOf(TimeoutException.class, failure(cache.get("another")));
        } finally {
            release.countDown();
            source.complete("late");
        }
    }

    @Test
    void closeDoesNotWaitForALoaderIgnoringInterruption() throws Exception {
        var started = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var cache = new AsyncCacheImpl<String, String>(CONFIG, (key, owner) -> {
            started.countDown();
            try {
                release.await();
            } catch (InterruptedException error) {
                interrupted.countDown();
                release.await();
            }
            return CompletableFuture.completedFuture("late");
        }); var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var waiting = cache.get("key");
            assertTrue(started.await(3, SECONDS));
            clients.submit(cache::close).get(1, SECONDS);
            assertInstanceOf(IllegalStateException.class, failure(waiting));
            assertTrue(interrupted.await(3, SECONDS));
        } finally {
            release.countDown();
        }
    }

    @Test
    void constructorArgumentsAndNullKeysAreRejectedIncludingAfterClose() {
        CacheLoader<String, String> loader = (key, owner) -> CompletableFuture.completedFuture(key);
        assertThrows(NullPointerException.class, () -> new AsyncCacheImpl<>(null, loader));
        assertThrows(NullPointerException.class, () -> new AsyncCacheImpl<>(CONFIG, null));
        assertThrows(NullPointerException.class, () -> new AsyncCacheImpl<>(CONFIG, loader, null));
        try (var cache = new AsyncCacheImpl<>(CONFIG, loader)) {
            assertThrows(NullPointerException.class, () -> cache.get(null));
            cache.close();
            cache.close();
            assertThrows(NullPointerException.class, () -> cache.get(null));
            assertInstanceOf(IllegalStateException.class, failure(cache.get("key")));
        }
    }

    @Test
    void closeInterruptsTheLoaderAndCompletesQueuedWaiters() throws Exception {
        var started = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var config = new CacheConfig(Duration.ofSeconds(1), Duration.ZERO, Duration.ofSeconds(3), 1, 1);
        try (var cache = new AsyncCacheImpl<String, String>(config, (key, owner) -> {
            started.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException error) {
                interrupted.countDown();
                throw error;
            }
            return CompletableFuture.completedFuture(key);
        })) {
            var running = cache.get("running");
            assertTrue(started.await(3, SECONDS));
            var queued = cache.get("queued");
            cache.close();
            assertInstanceOf(IllegalStateException.class, failure(running));
            assertInstanceOf(IllegalStateException.class, failure(queued));
            assertTrue(interrupted.await(3, SECONDS));
        }
    }
}
