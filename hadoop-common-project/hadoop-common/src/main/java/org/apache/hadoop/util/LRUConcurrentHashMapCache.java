package org.apache.hadoop.util;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * thread Safe LRU cache with a configurable maximum cache size.
 */
public class LRUConcurrentHashMapCache<K, V> {

  // Maximum size of the cache
  private final int maxSize;

  private ConcurrentHashMap<K, V> map;
  private ConcurrentLinkedQueue<K> queue;

  /**
   * Constructor.
   *
   * @param maxSize max size of the cache
   */
  public LRUConcurrentHashMapCache(final int maxSize) {
    this.maxSize = maxSize;
    map = new ConcurrentHashMap<K, V>(maxSize);
    queue = new ConcurrentLinkedQueue<K>();
  }

  public void put(final K key, final V value) {
    if (map.containsKey(key)) {
      queue.remove(key);
    }

    while (queue.size() >= maxSize) {
      K oldestKey = queue.poll();
      if (null != oldestKey) {
        map.remove(oldestKey);
      }
    }
    queue.add(key);
    map.put(key, value);
  }

  public V get(final K key) {

    if (map.containsKey(key)) {
      queue.remove(key);
      queue.add(key);
    }
    return map.get(key);
  }

  public ConcurrentHashMap<K, V> getMap() {
    return map;
  }
}
