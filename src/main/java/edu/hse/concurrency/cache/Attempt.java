package edu.hse.concurrency.cache;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;

final class Attempt<K, V> implements Runnable {

    final K key;
    final Entry<K, V> entry;
    final long startedAt = System.nanoTime();
    final CompletableFuture<V> result = new CompletableFuture<>();
    ScheduledFuture<?> timer;
    boolean running;
    boolean expired;
    boolean finished;

    private final AsyncCacheImpl<K, V> cache;

    Attempt(K key, Entry<K, V> entry, AsyncCacheImpl<K, V> cache) {
        this.key = key;
        this.entry = entry;
        this.cache = cache;
    }

    @Override
    public void run() {
        cache.load(this);
    }
}
