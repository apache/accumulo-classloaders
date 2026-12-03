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
package org.apache.accumulo.classloader.ccl.manifest;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URL;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

import org.apache.commons.codec.digest.DigestUtils;

import com.google.common.base.Preconditions;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

public class Manifest {

  // pretty-print uses Unix newline
  private static final Gson GSON =
      new GsonBuilder().disableJdkUnsafe().setPrettyPrinting().create();

  public static class SerializedManifest {
    private String comment;
    private int monitorIntervalSeconds;
    private LinkedHashSet<Resource> resources;

    // for serialization
    public SerializedManifest() {}

    // for Manifest.create method
    private SerializedManifest(String comment, int monitorIntervalSeconds,
        LinkedHashSet<Resource> resources) {
      super();
      this.comment = comment;
      this.monitorIntervalSeconds = monitorIntervalSeconds;
      this.resources = resources;
    }

    private int getMonitorIntervalSeconds() {
      return monitorIntervalSeconds;
    }

    private LinkedHashSet<Resource> getResources() {
      return resources;
    }

    private String toJson() {
      // GSON pretty print uses Unix line-endings, and may or may not have a trailing one, so
      // ensure a trailing one exists, so it's included in checksum computations and in
      // any files written from this (for better readability)
      return GSON.toJson(this).stripTrailing() + "\n";
    }

    private Manifest toManifest() {
      return new Manifest(comment, monitorIntervalSeconds, resources, SHA_512, toJson());
    }

  }

  @SuppressFBWarnings(value = "URLCONNECTION_SSRF_FD",
      justification = "user-supplied URL is the intended functionality")
  public static Manifest create(String comment, int monitorIntervalSecs, String algorithm,
      URL... sources) throws IOException {
    // use a LinkedHashSet to preserve the order of the resources
    LinkedHashSet<Resource> resources = new LinkedHashSet<>();
    for (URL u : sources) {
      try (InputStream is = new BufferedInputStream(u.openStream())) {
        String checksum = new DigestUtils(algorithm).digestAsHex(is);
        resources.add(new Resource(u, algorithm, checksum));
      }
    }
    return new SerializedManifest(comment, monitorIntervalSecs, resources).toManifest();
  }

  public static Manifest createForTest(String comment, int monitorIntervalSecs,
      LinkedHashSet<Resource> resources) {
    return new SerializedManifest(comment, monitorIntervalSecs, resources).toManifest();
  }

  @SuppressFBWarnings(value = "URLCONNECTION_SSRF_FD",
      justification = "user-supplied URL is the intended functionality")
  public static Manifest download(final URL url) throws IOException {
    final Manifest manifest;
    try (InputStream is = url.openStream()) {
      manifest = fromStream(is);
    }
    if (manifest == null) {
      throw new EOFException("InputStream does not contain a valid manifest at " + url);
    }
    return manifest;
  }

  static Manifest fromStream(InputStream is) {
    SerializedManifest manifest =
        GSON.fromJson(new InputStreamReader(is, UTF_8), SerializedManifest.class);
    if (manifest == null || manifest.getMonitorIntervalSeconds() <= 0
        || manifest.getResources() == null) {
      return null;
    }
    return manifest.toManifest();
  }

  private static final String SHA_512 = "SHA-512";

  private final String comment;
  private final int monitorIntervalSeconds;
  private final Set<Resource> resources;
  private final String checksum;
  private final String manifestJson;
  private final int hashcode;

  private Manifest(String comment, int monitorIntervalSeconds, LinkedHashSet<Resource> resources,
      String algorithm, String manifestJson) {
    this.comment = comment; // optional, may be null
    Preconditions.checkArgument(monitorIntervalSeconds > 0,
        "monitor interval must be greater than zero");
    this.monitorIntervalSeconds = monitorIntervalSeconds;
    this.resources = Collections
        .unmodifiableSet(requireNonNull(resources, "resources must be supplied, but may be empty"));
    this.manifestJson = requireNonNull(manifestJson, "manifest json cannot be null");
    this.hashcode = Objects.hash(manifestJson);
    this.checksum = new DigestUtils(algorithm).digestAsHex(manifestJson);
  }

  public String getComment() {
    return comment;
  }

  public int getMonitorIntervalSeconds() {
    return monitorIntervalSeconds;
  }

  public Set<Resource> getResources() {
    return resources;
  }

  @Override
  public int hashCode() {
    return hashcode;
  }

  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    return obj instanceof Manifest ? Objects.equals(manifestJson, ((Manifest) obj).manifestJson)
        : false;
  }

  public String getChecksumAlgorithm() {
    return SHA_512;
  }

  public String getChecksum() {
    return checksum;
  }

  public String toJson() {
    return manifestJson;
  }

}
