/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.accumulo.classloader.ccl;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.function.Supplier;

/**
 * Shares the result of concurrent work for the same key without executing it under a map lock.
 * Completed work is not cached.
 */
final class InFlightLoads<K,V> {

  private final ConcurrentHashMap<K,FutureTask<V>> running = new ConcurrentHashMap<>();

  V execute(K key, Supplier<V> work) {
    var existing = running.get(key);
    if (existing != null) {
      return await(existing);
    }
    var task = new FutureTask<>(work::get);
    existing = running.putIfAbsent(key, task);
    if (existing != null) {
      return await(existing);
    }
    try {
      task.run();
      return await(task);
    } finally {
      running.remove(key, task);
    }
  }

  private static <V> V await(FutureTask<V> task) {
    try {
      return task.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted while waiting for an in-flight load", e);
    } catch (ExecutionException e) {
      var cause = e.getCause();
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw new IllegalStateException(cause);
    }
  }
}
