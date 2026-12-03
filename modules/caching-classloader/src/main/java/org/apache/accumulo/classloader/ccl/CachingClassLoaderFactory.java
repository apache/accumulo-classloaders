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

import static java.util.Objects.requireNonNull;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.ref.Cleaner;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import org.apache.accumulo.classloader.ccl.LocalStore.HardLinkFailedException;
import org.apache.accumulo.classloader.ccl.manifest.Manifest;
import org.apache.accumulo.classloader.ccl.manifest.Resource;
import org.apache.accumulo.core.spi.common.ContextClassLoaderEnvironment;
import org.apache.accumulo.core.spi.common.ContextClassLoaderFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.base.Preconditions;
import com.google.common.base.Stopwatch;
import com.google.common.base.Suppliers;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * A ContextClassLoaderFactory implementation where the context is based on a JSON-formatted
 * {@link Manifest} file at a URL specified in the parameter for the {@link #getClassLoader(String)}
 * method. The manifest contains a monitor interval and a set of {@link Resource} URLs to transport
 * from their remote storage location to the local disk, where it will be used to construct and
 * return a {@link ClassLoader}.
 *
 * <p>
 * The manifest URL will be monitored for updates at the monitor interval specified in the manifest,
 * and the class loader instance will be updated if any changes to the manifest occur. If the
 * monitoring fails for a period configurable with the {@value #PROP_GRACE_PERIOD} property, then
 * monitoring will discontinue until the next time the {@link #getClassLoader(String)} is called for
 * that manifest URL.
 *
 * <p>
 * Each resource in the manifest is defined by a URL to the file, a checksum algorithm, and a
 * checksum.
 *
 * <p>
 * The URLs supplied for the manifest and for the resources may use any URL type with a registered
 * provider in your application, such as: file, http, https, or hdfs.
 *
 * <p>
 * Properties to control this factory's behavior can be passed via
 * {@link #init(ContextClassLoaderEnvironment)} and include the following:
 *
 * <ul>
 * <li>{@value #PROP_CACHE_DIR}: (required) the location of the local storage for holding
 * resources</li>
 * <li>{@value #PROP_ALLOWED_URLS}: (required) a Java regular expression of allowable URLs to access
 * for both manifests and resources</li>
 * <li>{@value #PROP_GRACE_PERIOD}: (optional; default: 0) the number of minutes to tolerate
 * failures while attempting to monitor a manifest URL before causing an error in the application; a
 * value of 0 will tolerate failures indefinitely</li>
 * </ul>
 *
 * <p>
 * The storage directory may be shared by multiple processes using this factory. Temporary files,
 * download-in-progress signal files, hard-links, and atomic file system moves are used to ensure
 * that processes do not conflict with one another, and to ensure network efficiency by avoiding
 * concurrent downloads for the same resource files.
 */
public class CachingClassLoaderFactory implements ContextClassLoaderFactory {

  public static final String PROP_CACHE_DIR = "general.custom.classloader.ccl.cache.dir";

  public static final String PROP_GRACE_PERIOD =
      "general.custom.classloader.ccl.update.grace.minutes";

  public static final String PROP_ALLOWED_URLS =
      "general.custom.classloader.ccl.allowed.urls.pattern";

  private static final Logger LOG = LoggerFactory.getLogger(CachingClassLoaderFactory.class);
  private static final Cleaner CLEANER = Cleaner.create();

  private static final AtomicLong monitorThreadCounter = new AtomicLong(0);

  // executor for the monitor tasks
  private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(0, r -> {
    var t = new Thread(r);
    t.setName("url-context-monitor-thread-" + monitorThreadCounter.getAndIncrement());
    t.setDaemon(true);
    return t;
  });

  // stores the latest seen manifest for a remote URL; URI types are used here for the key
  // instead of URL because URL.hashCode could trigger network activity for hostname lookups
  private final ConcurrentHashMap<URI,Manifest> monitoredManifests = new ConcurrentHashMap<>();

  private final ManifestLoader<URI,URLClassLoader> initialLoads = new ManifestLoader<>();

  private final DeduplicationCache<DeduplicationCacheKey,LocalStore,URLClassLoader> classloaders =
      new DeduplicationCache<>(CachingClassLoaderFactory::createClassLoader, Duration.ofHours(24),
          null);

  private final AtomicReference<LocalStore> localStore = new AtomicReference<>();

  private final Map<URI,Stopwatch> classloaderFailures = new HashMap<>();
  private volatile Supplier<Duration> updateFailureGracePeriodMins;

  // this is a BiConsumer so we can pass a type in the String
  private volatile BiConsumer<String,URL> allowedUrlChecker;

  /**
   * Schedule a task to execute at {@code interval} seconds to update the cached resources if the
   * manifest has changed. The task schedules a follow-on task at the update interval value (if it
   * changed) and the task is successful or throws a handled exception. When an unhandled exception
   * is thrown, then the corresponding entry in the manifests map is cleared. The next call to
   * {@code #getClassLoader(String)} will recreate the manifests map entry and schedule the monitor
   * task.
   */
  private void monitor(final URI uri, long interval) {
    LOG.trace("Monitoring manifest {} for changes at {} second intervals", uri, interval);
    var unused = executor.schedule(() -> {
      try {
        checkMonitoredUrl(uri, interval);
      } catch (Throwable t) {
        LOG.error("Unhandled exception occurred in manifest monitor thread. Removing manifest {}.",
            uri, t);
        monitoredManifests.remove(uri);
        throw t;
      }
    }, interval, TimeUnit.SECONDS);
    assert unused != null;
  }

  @Override
  public void init(ContextClassLoaderEnvironment env) {
    String baseDir = requireNonNull(env.getConfiguration().get(PROP_CACHE_DIR),
        "Property " + PROP_CACHE_DIR + " not set, cannot create cache directory.");

    // these suppliers are used so we can update these config properties without restarting,
    // but limit the frequency at which we check the config for the grace period and the url pattern
    var maxFrequency = Duration.ofMinutes(1);
    updateFailureGracePeriodMins = Suppliers.memoizeWithExpiration(() -> {
      String graceProp = env.getConfiguration().get(PROP_GRACE_PERIOD);
      long graceMins = graceProp == null ? 0 : Long.parseLong(graceProp);
      return Duration.ofMinutes(graceMins);
    }, maxFrequency);
    Supplier<
        Pattern> allowedUrlsPattern =
            Suppliers.memoizeWithExpiration(
                () -> Pattern.compile(requireNonNull(env.getConfiguration().get(PROP_ALLOWED_URLS),
                    "Property " + PROP_ALLOWED_URLS + " not set, no URLs are allowed")),
                maxFrequency);

    allowedUrlChecker = (locationType, url) -> {
      var p = allowedUrlsPattern.get();
      Preconditions.checkArgument(p.matcher(url.toExternalForm()).matches(),
          "Context %s URL (%s) not allowed by pattern (%s)", locationType, url.toExternalForm(),
          p.pattern());
    };
    try {
      // check the allowed URLs pattern, getting it ready for first use, and warning if it is bad
      var unused = allowedUrlsPattern.get();
      assert unused != null;
    } catch (RuntimeException npe) {
      LOG.warn(
          "Property {} is not set or contains an invalid pattern ()."
              + " No ClassLoader instances will be created until it is set.",
          PROP_ALLOWED_URLS, env.getConfiguration().get(PROP_ALLOWED_URLS), npe);
    }
    try {
      localStore.set(new LocalStore(baseDir, allowedUrlChecker));
    } catch (IOException e) {
      throw new UncheckedIOException("Unable to create the local storage area at " + baseDir, e);
    }
  }

  @Override
  public ClassLoader getClassLoader(final String manifestUrl) throws ContextClassLoaderException {
    Preconditions.checkState(localStore.get() != null,
        "init not called before calling getClassLoader");
    URI manifestURI = URI.create(requireNonNull(manifestUrl, "manifest URL must be supplied"));
    try {
      return getOrCreateLoader(manifestURI);
    } catch (RuntimeException e) {
      throw new ContextClassLoaderException(e.getMessage(), e);
    }
  }

  private URLClassLoader getOrCreateLoader(URI uri) {
    while (true) {
      var manifest = monitoredManifests.get(uri);
      if (manifest == null) {
        var loader = initialLoads.execute(uri, () -> loadInitialManifest(uri));
        if (loader != null) {
          return loader;
        }
      } else {
        var key = new DeduplicationCacheKey(uri, manifest);
        var loader = classloaders.getIfPresent(key);
        if (loader != null) {
          return loader;
        }
        loader = classloaders.computeIfAbsent(key, localStore::get);
        // Serialize this check with the monitor's idle eviction, not the loader creation.
        // Compare snapshots by identity: an equal manifest may belong to a replacement entry.
        @SuppressWarnings("ReferenceEquality")
        boolean stillCurrent =
            monitoredManifests.computeIfPresent(uri, (k, current) -> current) == manifest;
        if (stillCurrent) {
          return loader;
        }
      }
    }
  }

  private URLClassLoader loadInitialManifest(URI uri) {
    // A previous load may have already published a manifest before we registered this load.
    if (monitoredManifests.containsKey(uri)) {
      return null;
    }
    final Manifest manifest;
    try {
      manifest = downloadManifest(uri);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    var loader =
        classloaders.computeIfAbsent(new DeduplicationCacheKey(uri, manifest), localStore::get);
    if (monitoredManifests.putIfAbsent(uri, manifest) != null) {
      return null;
    }
    // Monitoring only starts once the manifest and its first loader are available.
    monitor(uri, manifest.getMonitorIntervalSeconds());
    return loader;
  }

  Manifest downloadManifest(URI uri) throws IOException {
    LOG.trace("Retrieving manifest from {}", uri);
    URL url = uri.toURL();
    allowedUrlChecker.accept("manifest", url);
    return Manifest.download(url);
  }

  private void checkMonitoredUrl(URI uri, long interval) {
    Manifest current = monitoredManifests.compute(uri, (key, previous) -> {
      if (previous == null) {
        // manifest has been removed from the map, no need to check for update
        LOG.debug("Manifest for {} not present, no longer monitoring for changes", uri);
        return null;
      }
      // check for any classloaders still in the cache that were created for a manifest
      // found at this URL
      if (!classloaders.anyMatch(cacheKey -> cacheKey.getLocation().equals(uri))) {
        LOG.debug("ClassLoader for {} not present, no longer monitoring for changes", uri);
        return null;
      }
      return previous;
    });
    if (current == null) {
      return;
    }
    long nextInterval = interval;
    try {
      final Manifest update = downloadManifest(uri);
      if (!current.getChecksum().equals(update.getChecksum())) {
        LOG.debug("Context manifest for {} has changed", uri);
        localStore.get().storeContext(update);
        monitoredManifests.put(uri, update);
        nextInterval = update.getMonitorIntervalSeconds();
        classloaderFailures.remove(uri);
      } else {
        LOG.trace("Context manifest for {} has not changed", uri);
      }
      // reschedule this task to run if the manifest exists.
      // Atomically lock on the key and only reschedule if the value is present.
      final long finalMonitorInterval = nextInterval;
      monitoredManifests.compute(uri, (k, v) -> {
        if (v != null) {
          monitor(uri, finalMonitorInterval);
        }
        return v;
      });
    } catch (IOException | RuntimeException e) {
      LOG.error("Error parsing updated manifest at {}. Classloader NOT updated!", uri, e);
      final Stopwatch failureTimer = classloaderFailures.get(uri);
      var gracePeriod = updateFailureGracePeriodMins.get();
      if (gracePeriod.isZero()) {
        // failure monitoring is disabled
        LOG.debug("Property {} not set, not tracking classloader failures for {}",
            PROP_GRACE_PERIOD, uri);
      } else if (failureTimer == null) {
        // first failure, start the timer
        classloaderFailures.put(uri, Stopwatch.createStarted());
        LOG.debug(
            "Tracking classloader failures for {}, will NOT return working classloader if failures continue for {} minutes",
            uri, gracePeriod.toMinutes());
      } else if (failureTimer.elapsed().compareTo(gracePeriod) > 0) {
        // has been failing for the grace period
        // unset the classloader reference so that the failure
        // will return from getClassLoader in the calling thread
        LOG.info("Grace period for failing classloader has elapsed for {}", uri);
        monitoredManifests.remove(uri);
        classloaderFailures.remove(uri);
      } else {
        LOG.trace("Failing to update classloader for {} within the grace period", uri, e);
      }
      // reschedule this task to run if the manifest exists.
      // Don't put this in finally block as we only want to reschedule
      // on success or handled exception
      // Atomically lock on the key and only reschedule if the value is present.
      final long finalMonitorInterval = nextInterval;
      monitoredManifests.compute(uri, (k, v) -> {
        if (v != null) {
          monitor(uri, finalMonitorInterval);
        }
        return v;
      });
    }
  }

  @SuppressFBWarnings(value = "DP_CREATE_CLASSLOADER_INSIDE_DO_PRIVILEGED",
      justification = "doPrivileged is deprecated without replacement and removed in newer Java")
  static URLClassLoader createClassLoader(DeduplicationCacheKey cacheKey, LocalStore localStore) {
    // use a LinkedHashSet to preserve the order of the resources
    final var hardLinks = new LinkedHashSet<Path>();
    Path hardLinksDir = null;

    var manifest = cacheKey.getManifest();

    // stage the downloads before attempting hard link creation
    localStore.storeContext(manifest);

    // keep trying to hard-link all the resources if the hard-linking fails
    while (hardLinksDir == null) {
      hardLinks.clear();
      try {
        hardLinksDir = localStore.createWorkingHardLinks(manifest, hardLinks::add);
        LOG.trace("Created hard links at {} for {}", hardLinksDir, cacheKey);
      } catch (HardLinkFailedException e) {
        var failedHardLinksDir = e.getDestinationDirectory();
        LOG.warn(
            "Exception creating a hard link in {} due to missing resource {}; attempting re-download of context resources",
            failedHardLinksDir, e.getMissingResource(), e);
        try {
          LocalStore.recursiveDelete(failedHardLinksDir);
        } catch (IOException ioe) {
          LOG.warn(
              "Saw exception removing directory {} after hard link creation failure; this should be cleaned up manually",
              failedHardLinksDir, ioe);
        }
        localStore.storeContext(manifest);
      }
    }

    URL[] urls = hardLinks.stream().map(p -> {
      try {
        LOG.trace("Added resource {} to classpath", p);
        return p.toUri().toURL();
      } catch (MalformedURLException e) {
        // shouldn't be possible, since these are file-based URLs
        throw new UncheckedIOException(e);
      }
    }).toArray(URL[]::new);

    final var cl = new URLClassLoader(cacheKey.toString(), urls,
        CachingClassLoaderFactory.class.getClassLoader());
    LOG.info("New classloader created for {}", cacheKey);

    final var cleanDir = hardLinksDir;
    CLEANER.register(cl, () -> {
      try {
        LocalStore.recursiveDelete(cleanDir);
      } catch (IOException e) {
        LOG.warn("Saw exception when executing cleaner on directory {}", cleanDir, e);
      }
    });
    return cl;
  }

}
