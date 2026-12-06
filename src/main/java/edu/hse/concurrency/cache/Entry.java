package edu.hse.concurrency.cache;

final class Entry<K, V> {

    V value;
    long published;
    Attempt<K, V> attempt;
}
