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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.InputStream;
import java.net.URL;
import java.net.URLConnection;
import java.net.URLStreamHandler;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;

class ManifestTest {

  private static final SecureRandom RAND = new SecureRandom();

  private static String mockJson(int withResourceCount) {
    final String COMMA = ",";

    StringBuilder json = new StringBuilder().append("{");
    json.append("'comment': 'an optional comment'");
    json.append(COMMA);
    json.append("'monitorIntervalSeconds': 5");
    if (withResourceCount >= 0) {
      json.append(COMMA);
      json.append("'resources': [");
      for (int i = 0; i < withResourceCount; i++) {
        if (i > 0) {
          json.append(COMMA);
        }
        var n = i;
        if (withResourceCount == 10) {
          // special value to make all resources the same to test deduplication
          n = 0;
        }
        json.append("{'location': 'file:/home/user/ClassLoaderTestA/" + n + ".jar'").append(COMMA);
        json.append("'algorithm': 'MOCK',").append("'checksum': '" + n + "'}");
      }
      json.append("]");
    }
    return json.append("}").toString().replace("'", "\"");
  }

  @Test
  void testDownloadTimeouts() throws Exception {
    var url = manifestUrlExpectingTimeouts(30_000, 30_000);
    assertEquals(5, Manifest.download(url).getMonitorIntervalSeconds());

    url = manifestUrlExpectingTimeouts(123, 456);
    assertEquals(5, Manifest.download(url, 123, 456).getMonitorIntervalSeconds());
  }

  private static URL manifestUrlExpectingTimeouts(int connectTimeout, int readTimeout)
      throws Exception {
    return new URL(null, "test:/manifest.json", new URLStreamHandler() {
      @Override
      protected URLConnection openConnection(URL url) {
        return new URLConnection(url) {
          @Override
          public void connect() {
            assertEquals(connectTimeout, getConnectTimeout());
            assertEquals(readTimeout, getReadTimeout());
            connected = true;
          }

          @Override
          public InputStream getInputStream() {
            connect();
            return new ByteArrayInputStream(mockJson(0).getBytes(UTF_8));
          }
        };
      }
    });
  }

  @Test
  void testCreate() throws Exception {
    var manifest = Manifest.create(null, 27, "SHA-512", Path.of("pom.xml").toUri().toURL());
    assertEquals(null, manifest.getComment());
    assertEquals(27, manifest.getMonitorIntervalSeconds());
    assertEquals("SHA-512", manifest.getChecksumAlgorithm());
    assertNotNull(manifest.getChecksum());
    assertEquals(1, manifest.getResources().size());

    var json = manifest.toJson();
    try (var in = new ByteArrayInputStream(json.getBytes(UTF_8))) {
      var manifest2 = Manifest.fromStream(in);
      assertNotSame(manifest, manifest2);
      assertEquals(manifest, manifest2);
    }
  }

  @Test
  void testSerializationRegression() throws Exception {
    URL resourceALoc = ManifestTest.class.getResource("/static-resources/resourceA.txt");
    assertNotNull(resourceALoc);
    URL resourceBLoc = ManifestTest.class.getResource("/static-resources/resourceB.txt");
    assertNotNull(resourceBLoc);
    URL resourceCLoc = ManifestTest.class.getResource("/static-resources/resourceC.txt");
    assertNotNull(resourceCLoc);

    var manifest = Manifest.create(null, 27, "SHA-512", resourceALoc, resourceBLoc, resourceCLoc);
    assertEquals(null, manifest.getComment());
    assertEquals(27, manifest.getMonitorIntervalSeconds());
    assertEquals("SHA-512", manifest.getChecksumAlgorithm());
    assertNotNull(manifest.getChecksum());
    assertEquals(3, manifest.getResources().size());

    // The generated manifest will contain paths that are specific to where this
    // build is run. Let's normalize the locations.
    File jarEFile = Path.of(resourceALoc.toURI()).toFile();
    String location = jarEFile.getParentFile().getParentFile().toURI().toURL().toString();
    String m = manifest.toJson().replace(location.substring(0, location.length() - 1), "");
    try (InputStream is = ManifestTest.class.getResourceAsStream("/sample-manifest-1.0.0.json")) {
      String orig = new String(is.readAllBytes(), UTF_8);
      assertEquals(orig, m);
    }
  }

  @Test
  void testDeserializing() throws Exception {
    int resourceCount = RAND.nextInt(100) + 15;
    final var json = mockJson(resourceCount);
    try (var in = new ByteArrayInputStream(json.getBytes(UTF_8))) {
      var manifest = Manifest.fromStream(in);
      assertEquals("an optional comment", manifest.getComment());
      assertEquals(5, manifest.getMonitorIntervalSeconds());
      assertEquals(resourceCount, manifest.getResources().size());
      var resources = manifest.getResources();
      var iter = resources.iterator();
      for (int i = 0; i < resourceCount; i++) {
        var r = iter.next();
        assertEquals(i + ".jar", r.getFileName());
        assertEquals("MOCK", r.getAlgorithm());
        assertEquals(String.valueOf(i), r.getChecksum());
      }
      assertFalse(iter.hasNext());
    }
  }

  @Test
  void testDeserializationWithDeduplication() throws Exception {
    Pattern numExpectedJar = Pattern.compile("0[.]jar");
    var json = mockJson(1);
    var jsonWithDuplicates = mockJson(10);
    assertNotEquals(json, jsonWithDuplicates);
    assertEquals(1, numExpectedJar.matcher(json).results().count());
    assertEquals(10, numExpectedJar.matcher(jsonWithDuplicates).results().count());
    final Manifest manifest;
    try (var in = new ByteArrayInputStream(json.getBytes(UTF_8))) {
      manifest = Manifest.fromStream(in);
    }
    final Manifest manifestFromDuplicates;
    try (var in = new ByteArrayInputStream(jsonWithDuplicates.getBytes(UTF_8))) {
      manifestFromDuplicates = Manifest.fromStream(in);
    }
    assertEquals(manifest, manifestFromDuplicates);
    assertEquals(manifest.toJson(), manifestFromDuplicates.toJson());
    assertEquals("an optional comment", manifest.getComment());
    assertEquals(5, manifest.getMonitorIntervalSeconds());
    assertEquals(1, manifest.getResources().size());
    var resources = manifest.getResources();
    var iter = resources.iterator();
    var r = iter.next();
    assertEquals("0.jar", r.getFileName());
    assertEquals("MOCK", r.getAlgorithm());
    assertEquals(String.valueOf(0), r.getChecksum());
    assertFalse(iter.hasNext());
  }

  @Test
  void testReadNormalizesAndPreservesResourceOrder() {
    // Noncanonical field order is normalized, while the original resource order is preserved.
    String input = "{\"resources\":["
        + "{\"location\":\"file:/first.jar\",\"algorithm\":\"MOCK\",\"checksum\":\"one\"},"
        + "{\"location\":\"file:/second.jar\",\"algorithm\":\"MOCK\",\"checksum\":\"two\"}],"
        + "\"monitorIntervalSeconds\":30,\"comment\":\"test manifest\"}";

    Manifest manifest = Manifest.fromStream(new ByteArrayInputStream(input.getBytes(UTF_8)));

    assertEquals("test manifest", manifest.getComment());
    assertEquals(30, manifest.getMonitorIntervalSeconds());
    assertEquals("first.jar", manifest.getResources().iterator().next().getFileName());
    StringBuilder expectedNormalizedJson = new StringBuilder();
    expectedNormalizedJson.append("{\n");
    expectedNormalizedJson.append("  \"comment\": \"test manifest\",\n");
    expectedNormalizedJson.append("  \"monitorIntervalSeconds\": 30,\n");
    expectedNormalizedJson.append("  \"resources\": [\n");
    expectedNormalizedJson.append("    {\n");
    expectedNormalizedJson.append("      \"location\": \"file:/first.jar\",\n");
    expectedNormalizedJson.append("      \"algorithm\": \"MOCK\",\n");
    expectedNormalizedJson.append("      \"checksum\": \"one\"\n");
    expectedNormalizedJson.append("    },\n");
    expectedNormalizedJson.append("    {\n");
    expectedNormalizedJson.append("      \"location\": \"file:/second.jar\",\n");
    expectedNormalizedJson.append("      \"algorithm\": \"MOCK\",\n");
    expectedNormalizedJson.append("      \"checksum\": \"two\"\n");
    expectedNormalizedJson.append("    }\n");
    expectedNormalizedJson.append("  ]\n");
    expectedNormalizedJson.append("}\n");
    assertEquals(expectedNormalizedJson.toString(), manifest.toJson());

    Manifest roundTripped =
        Manifest.fromStream(new ByteArrayInputStream(manifest.toJson().getBytes(UTF_8)));
    assertEquals(manifest, roundTripped);
    assertEquals(manifest.getChecksum(), roundTripped.getChecksum());
  }

  @Test
  void testReadMissingFields() {
    // The comment is optional and defaults to null.
    Manifest withoutComment = Manifest.fromStream(new ByteArrayInputStream(
        "{\"monitorIntervalSeconds\":30,\"resources\":[]}".getBytes(UTF_8)));
    assertNull(withoutComment.getComment());

    // A manifest without a monitor interval is invalid.
    assertNull(Manifest.fromStream(new ByteArrayInputStream("{\"resources\":[]}".getBytes(UTF_8))));
    // A manifest without resources is invalid.
    assertNull(Manifest
        .fromStream(new ByteArrayInputStream("{\"monitorIntervalSeconds\":30}".getBytes(UTF_8))));
  }

  @Test
  void testReadJsonNull() {
    // JSON null represents the absence of a manifest.
    assertNull(Manifest.fromStream(new ByteArrayInputStream("null".getBytes(UTF_8))));
  }
}
