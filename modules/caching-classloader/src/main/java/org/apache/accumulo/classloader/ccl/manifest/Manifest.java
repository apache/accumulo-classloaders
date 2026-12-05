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
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;

import org.apache.commons.codec.digest.DigestUtils;

import com.google.common.base.Preconditions;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.TypeAdapter;
import com.google.gson.reflect.TypeToken;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import com.google.gson.stream.JsonWriter;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

public final class Manifest {

  // pretty-print uses Unix newline
  private static final Gson GSON = new GsonBuilder().disableJdkUnsafe().setPrettyPrinting()
      .registerTypeAdapter(Manifest.class, new ManifestTypeAdapter())
      .registerTypeAdapter(Resource.class, new ResourceTypeAdapter()).create();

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
    return new Manifest(comment, monitorIntervalSecs, resources);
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
    var manifest = GSON.fromJson(new InputStreamReader(is, UTF_8), Manifest.class);
    if (manifest == null || manifest.getMonitorIntervalSeconds() <= 0
        || manifest.getResources() == null) {
      return null;
    }
    return manifest;
  }

  private static final String SHA_512 = "SHA-512";

  // serialized fields for json
  // use a LinkedHashSet to preserve the order specified in the file
  private final String comment;
  private final int monitorIntervalSeconds;
  private final Set<Resource> resources;

  // these are marked transient to communicate that they aren't part of the manifest, but computed;
  // however, we control the serialization explicitly in the type adaptor, so these being marked as
  // transient don't actually affect anything
  private final transient String normalizedJson;
  private final transient String checksum;

  public Manifest(String comment, int monitorIntervalSeconds, LinkedHashSet<Resource> resources) {
    this(comment, monitorIntervalSeconds, resources,
        ManifestTypeAdapter.createNormalizedJSON(comment, monitorIntervalSeconds, resources));
  }

  private Manifest(String comment, int monitorIntervalSeconds, LinkedHashSet<Resource> resources,
      String normalizedJson) {
    this.comment = comment; // optional, may be null
    Preconditions.checkArgument(monitorIntervalSeconds > 0,
        "monitor interval must be greater than zero");
    this.monitorIntervalSeconds = monitorIntervalSeconds;
    this.resources = Collections.unmodifiableSet(new LinkedHashSet<>(
        requireNonNull(resources, "resources must be supplied, but may be empty")));

    // set transient fields
    this.normalizedJson = requireNonNull(normalizedJson);
    this.checksum = new DigestUtils(SHA_512).digestAsHex(normalizedJson);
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
    return normalizedJson.hashCode();
  }

  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    return obj instanceof Manifest ? normalizedJson.equals(((Manifest) obj).normalizedJson) : false;
  }

  public String getChecksumAlgorithm() {
    return SHA_512;
  }

  public String getChecksum() {
    return checksum;
  }

  public String toJson() {
    return normalizedJson;
  }

  private static final class ResourceTypeAdapter extends TypeAdapter<Resource> {

    private static final String LOCATION_FIELD = "location";
    private static final String ALGORITHM_FIELD = "algorithm";
    private static final String CHECKSUM_FIELD = "checksum";

    @Override
    public Resource read(JsonReader in) throws IOException {
      if (in.peek() == JsonToken.NULL) {
        in.nextNull();
        return null;
      }

      URL location = null;
      String algorithm = null;
      String checksum = null;
      in.beginObject();
      while (in.hasNext()) {
        switch (in.nextName()) {
          case LOCATION_FIELD:
            if (in.peek() == JsonToken.NULL) {
              in.nextNull();
            } else {
              try {
                location = URI.create(in.nextString()).toURL();
              } catch (MalformedURLException e) {
                throw new IllegalArgumentException(e);
              }
            }
            break;
          case ALGORITHM_FIELD:
            algorithm = in.nextString();
            break;
          case CHECKSUM_FIELD:
            checksum = in.nextString();
            break;
          default:
            in.skipValue();
        }
      }
      in.endObject();
      return new Resource(location, algorithm, checksum);
    }

    @Override
    public void write(JsonWriter out, Resource resource) throws IOException {
      if (resource == null) {
        out.nullValue();
        return;
      }
      out.beginObject();
      out.name(LOCATION_FIELD).value(resource.getLocation().toExternalForm());
      out.name(ALGORITHM_FIELD).value(resource.getAlgorithm());
      out.name(CHECKSUM_FIELD).value(resource.getChecksum());
      out.endObject();
    }
  }

  private static final class ManifestTypeAdapter extends TypeAdapter<Manifest> {

    private static final String COMMENT_FIELD = "comment";
    private static final String MONITOR_INTERVAL_SECONDS_FIELD = "monitorIntervalSeconds";
    private static final String RESOURCES_FIELD = "resources";

    private static String createNormalizedJSON(String comment, int monitorIntervalSeconds,
        LinkedHashSet<Resource> resources) {
      JsonObject object = new JsonObject();
      if (comment != null) {
        object.addProperty(COMMENT_FIELD, comment);
      }
      object.addProperty(MONITOR_INTERVAL_SECONDS_FIELD, monitorIntervalSeconds);
      object.add(RESOURCES_FIELD, GSON.toJsonTree(resources));
      return GSON.toJson(object).stripTrailing() + "\n";
    }

    @Override
    public Manifest read(JsonReader in) throws IOException {
      JsonElement element = JsonParser.parseReader(in);
      if (element == null || element.isJsonNull()) {
        return null;
      }
      JsonObject object = element.getAsJsonObject();
      String comment = GSON.fromJson(object.get(COMMENT_FIELD), String.class);
      Integer monitorInterval =
          GSON.fromJson(object.get(MONITOR_INTERVAL_SECONDS_FIELD), Integer.class);
      LinkedHashSet<Resource> resources = GSON.fromJson(object.get(RESOURCES_FIELD),
          new TypeToken<LinkedHashSet<Resource>>() {}.getType());
      if (monitorInterval == null || monitorInterval <= 0 || resources == null) {
        return null;
      }
      return new Manifest(comment, monitorInterval, resources);
    }

    @Override
    public void write(JsonWriter out, Manifest manifest) throws IOException {
      if (manifest == null) {
        out.nullValue();
      } else {
        out.jsonValue(manifest.toJson());
      }
    }
  }

}
