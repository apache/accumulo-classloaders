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

import static org.apache.accumulo.classloader.ccl.CachingClassLoaderFactory.createClassLoader;
import static org.apache.accumulo.classloader.ccl.CachingClassLoaderFactoryTest.DESC;
import static org.apache.accumulo.classloader.ccl.CachingClassLoaderFactoryTest.MONITOR_INTERVAL_SECS;
import static org.apache.accumulo.classloader.ccl.LocalStore.MANIFESTS_DIR;
import static org.apache.accumulo.classloader.ccl.LocalStore.RESOURCES_DIR;
import static org.apache.accumulo.classloader.ccl.LocalStore.WORKING_DIR;
import static org.apache.accumulo.classloader.ccl.LocalStore.checksumForFileName;
import static org.apache.accumulo.classloader.ccl.LocalStore.localResourceName;
import static org.apache.accumulo.classloader.ccl.TestUtils.testClassFailsToLoad;
import static org.apache.accumulo.classloader.ccl.TestUtils.testClassLoads;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.net.URI;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Collectors;

import org.apache.accumulo.classloader.ccl.TestUtils.TestClassInfo;
import org.apache.accumulo.classloader.ccl.manifest.Manifest;
import org.apache.accumulo.classloader.ccl.manifest.Resource;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.eclipse.jetty.server.Server;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

public class LocalStoreTest {

  @TempDir(cleanup = CleanupMode.ON_SUCCESS)
  private static Path tempDir;

  // a mock URL checker that allows all for test
  private static final void allowAllUrls(String type, URL url) {};

  private static MiniDFSCluster hdfs;
  private static Server jetty;
  private static Manifest manifest;
  private static TestClassInfo classA;
  private static TestClassInfo classB;
  private static TestClassInfo classC;
  private static TestClassInfo classD;
  private Path baseCacheDir;

  @BeforeAll
  public static void beforeAll() throws Exception {
    // Find the Test jar files
    final URL jarAOrigLocation = LocalStoreTest.class.getResource("/ClassLoaderTestA/TestA.jar");
    assertNotNull(jarAOrigLocation);
    final URL jarBOrigLocation = LocalStoreTest.class.getResource("/ClassLoaderTestB/TestB.jar");
    assertNotNull(jarBOrigLocation);
    final URL jarCOrigLocation = LocalStoreTest.class.getResource("/ClassLoaderTestC/TestC.jar");
    assertNotNull(jarCOrigLocation);

    // Put B into HDFS
    hdfs = TestUtils.getMiniCluster();
    final FileSystem fs = hdfs.getFileSystem();
    assertTrue(fs.mkdirs(new org.apache.hadoop.fs.Path("/contextB")));
    final var dst = new org.apache.hadoop.fs.Path("/contextB/TestB.jar");
    fs.copyFromLocalFile(new org.apache.hadoop.fs.Path(jarBOrigLocation.toURI()), dst);
    assertTrue(fs.exists(dst));
    final URL jarBNewLocation = fs.getUri().resolve(dst.toUri()).toURL();

    // Put C into Jetty
    var jarCParentDirectory = Path.of(jarCOrigLocation.toURI()).getParent();
    assertNotNull(jarCParentDirectory);
    jetty = TestUtils.getJetty(jarCParentDirectory);
    final URL jarCNewLocation = jetty.getURI().resolve("TestC.jar").toURL();

    // Create with all three resources
    final LinkedHashSet<Resource> resources = new LinkedHashSet<>();
    resources.add(new Resource(jarAOrigLocation, "SHA-256",
        TestUtils.computeResourceChecksum("SHA-256", jarAOrigLocation)));
    resources.add(new Resource(jarBNewLocation, "SHA-512",
        TestUtils.computeResourceChecksum("SHA-512", jarBOrigLocation)));
    resources.add(new Resource(jarCNewLocation, "SHA-1",
        TestUtils.computeResourceChecksum("SHA-1", jarCOrigLocation)));

    manifest = new Manifest(DESC, MONITOR_INTERVAL_SECS, resources);
    classA = new TestClassInfo("test.TestObjectA", "Hello from A");
    classB = new TestClassInfo("test.TestObjectB", "Hello from B");
    classC = new TestClassInfo("test.TestObjectC", "Hello from C");
    classD = new TestClassInfo("test.TestObjectD", "Hello from D");
  }

  @AfterAll
  public static void afterAll() throws Exception {
    if (jetty != null) {
      jetty.stop();
      jetty.join();
    }
    if (hdfs != null) {
      hdfs.shutdown();
    }
  }

  @BeforeEach
  public void createBaseDir(TestInfo info) {
    baseCacheDir = tempDir.resolve(info.getTestMethod().orElseThrow().getName());
  }

  @SuppressFBWarnings(value = "NP_NULL_PARAM_DEREF_NONVIRTUAL",
      justification = "testing for null deref is the whole point of this test")
  @Test
  public void testPropertyNotSet() {
    // test baseDir not set
    assertThrows(NullPointerException.class,
        () -> new LocalStore((Path) null, LocalStoreTest::allowAllUrls));
    assertThrows(NullPointerException.class,
        () -> new LocalStore((String) null, LocalStoreTest::allowAllUrls));
    // test URL checker not set
    assertThrows(NullPointerException.class, () -> new LocalStore(baseCacheDir, null));
  }

  @Test
  public void testCreateBaseDirs() throws Exception {
    // these dirs are documented, so need to update docs when changing constant values
    assertEquals("manifests", MANIFESTS_DIR);
    assertEquals("resources", RESOURCES_DIR);
    assertEquals("working", WORKING_DIR);

    assertFalse(Files.exists(baseCacheDir));
    var localStore = new LocalStore(baseCacheDir, LocalStoreTest::allowAllUrls);
    assertTrue(Files.exists(baseCacheDir));
    assertTrue(Files.exists(baseCacheDir.resolve(MANIFESTS_DIR)));
    assertTrue(Files.exists(baseCacheDir.resolve(RESOURCES_DIR)));
    assertTrue(Files.exists(baseCacheDir.resolve(WORKING_DIR)));
    assertEquals(baseCacheDir.resolve(MANIFESTS_DIR), localStore.manifestsDir());
    assertEquals(baseCacheDir.resolve(RESOURCES_DIR), localStore.resourcesDir());
    assertEquals(baseCacheDir.resolve(WORKING_DIR), localStore.workingDir());
  }

  @Test
  public void testCreateBaseDirsMultipleTimes() throws Exception {
    assertFalse(Files.exists(baseCacheDir));
    assertNotNull(new LocalStore(baseCacheDir, LocalStoreTest::allowAllUrls));
    assertNotNull(new LocalStore(baseCacheDir, LocalStoreTest::allowAllUrls));
    assertNotNull(new LocalStore(baseCacheDir, LocalStoreTest::allowAllUrls));
    assertNotNull(new LocalStore(baseCacheDir, LocalStoreTest::allowAllUrls));
    assertTrue(Files.exists(baseCacheDir));
  }

  private static Resource rsrc(String filename, String algorithm, String checksum) {
    return new Resource() {
      @Override
      public String getFileName() {
        return filename;
      }

      @Override
      public String getAlgorithm() {
        return normalizeAlgorithm(algorithm);
      }

      @Override
      public String getChecksum() {
        return checksum;
      }
    };
  }

  @Test
  public void testLocalFileName() {
    // regular jar, test various algorithm name normalizations
    assertEquals("f0-MD5-chk0.jar", localResourceName(rsrc("f0.jar", "md5", "chk0")));
    assertEquals("f0-MD5-chk0.jar", localResourceName(rsrc("f0.jar", "MD5", "chk0")));
    assertEquals("f0-SHA-1-chk0.jar", localResourceName(rsrc("f0.jar", "sha1", "chk0")));
    assertEquals("f0-SHA-1-chk0.jar", localResourceName(rsrc("f0.jar", "Sha-1", "chk0")));
    assertEquals("f0-SHA-1-chk0.jar", localResourceName(rsrc("f0.jar", "SHA-1", "chk0")));
    assertEquals("f0-SHA-512-chk0.jar", localResourceName(rsrc("f0.jar", "sha512", "chk0")));
    assertEquals("f0-SHA-512_224-chk0.jar",
        localResourceName(rsrc("f0.jar", "sha512/224", "chk0")));
    assertEquals("f0-SHA3-224-chk0.jar", localResourceName(rsrc("f0.jar", "sha3-224", "chk0")));

    // regular war
    assertEquals("f1-mock-chk1.war", localResourceName(rsrc("f1.war", "mock", "chk1")));
    // dotfile war
    assertEquals(".f1-mock-chk1.war", localResourceName(rsrc(".f1.war", "mock", "chk1")));
    // regular jar (has multiple dots)
    assertEquals("f2-1.0-mock-chk2.jar", localResourceName(rsrc("f2-1.0.jar", "mock", "chk2")));
    // dotfile jar (has multiple dots)
    assertEquals(".f2-1.0-mock-chk2.jar", localResourceName(rsrc(".f2-1.0.jar", "mock", "chk2")));
    // regular file with no suffix
    assertEquals("f3-mock-chk3", localResourceName(rsrc("f3", "mock", "chk3")));

    // weird files with trailing dots and no file suffix
    assertEquals("f4.-mock-chk4", localResourceName(rsrc("f4.", "mock", "chk4")));
    assertEquals("f4..-mock-chk4", localResourceName(rsrc("f4..", "mock", "chk4")));
    assertEquals("f4...-mock-chk4", localResourceName(rsrc("f4...", "mock", "chk4")));
    // weird dotfiles that don't really have a suffix
    assertEquals(".f5-mock-chk5", localResourceName(rsrc(".f5", "mock", "chk5")));
    assertEquals("..f5-mock-chk5", localResourceName(rsrc("..f5", "mock", "chk5")));
    // weird files with weird dots, but do have a valid suffix
    assertEquals("f6.-mock-chk6.jar", localResourceName(rsrc("f6..jar", "mock", "chk6")));
    assertEquals("f6..-mock-chk6.jar", localResourceName(rsrc("f6...jar", "mock", "chk6")));
    assertEquals(".f6-mock-chk6.jar", localResourceName(rsrc(".f6.jar", "mock", "chk6")));
    assertEquals("..f6-mock-chk6.jar", localResourceName(rsrc("..f6.jar", "mock", "chk6")));
    assertEquals(".f6.-mock-chk6.jar", localResourceName(rsrc(".f6..jar", "mock", "chk6")));
    assertEquals("..f6.-mock-chk6.jar", localResourceName(rsrc("..f6..jar", "mock", "chk6")));
  }

  @Test
  public void testStoreContext() throws Exception {
    var localStore = new LocalStore(baseCacheDir, LocalStoreTest::allowAllUrls);
    localStore.storeContext(manifest);

    // Confirm the 3 jars are cached locally
    assertTrue(Files.exists(baseCacheDir));
    assertTrue(Files.exists(
        baseCacheDir.resolve(MANIFESTS_DIR).resolve(checksumForFileName(manifest) + ".json")));
    for (Resource r : manifest.getResources()) {
      assertTrue(Files.exists(baseCacheDir.resolve(RESOURCES_DIR).resolve(localResourceName(r))));
    }
  }

  @Test
  public void testClassLoader() throws Exception {
    var localStore = new LocalStore(baseCacheDir, LocalStoreTest::allowAllUrls);
    localStore.storeContext(manifest);
    var cacheKey = new DeduplicationCacheKey(URI.create("loc"), manifest);
    var cl = createClassLoader(cacheKey, localStore);

    testClassLoads(cl, classA);
    testClassLoads(cl, classB);
    testClassLoads(cl, classC);
  }

  @Test
  public void testClassLoaderUpdate() throws Exception {
    var localStore = new LocalStore(baseCacheDir, LocalStoreTest::allowAllUrls);
    localStore.storeContext(manifest);
    var cacheKey = new DeduplicationCacheKey(URI.create("loc"), manifest);
    final var cl = createClassLoader(cacheKey, localStore);

    testClassLoads(cl, classA);
    testClassLoads(cl, classB);
    testClassLoads(cl, classC);

    // keep all but C
    var updatedResources =
        manifest.getResources().stream().limit(manifest.getResources().size() - 1)
            .collect(Collectors.toCollection(LinkedHashSet::new));
    assertEquals(manifest.getResources().size() - 1, updatedResources.size());
    var removedResource = manifest.getResources().stream().reduce((a, b) -> b).orElseThrow();

    // Add D
    final URL jarDOrigLocation = LocalStoreTest.class.getResource("/ClassLoaderTestD/TestD.jar");
    assertNotNull(jarDOrigLocation);
    updatedResources.add(new Resource(jarDOrigLocation, "SHA-512",
        TestUtils.computeResourceChecksum("SHA-512", jarDOrigLocation)));

    var update = new Manifest(DESC, MONITOR_INTERVAL_SECS, updatedResources);
    localStore.storeContext(update);

    // Confirm the 3 jars are cached locally
    assertTrue(Files.exists(
        baseCacheDir.resolve(MANIFESTS_DIR).resolve(checksumForFileName(update) + ".json")));
    for (Resource r : update.getResources()) {
      assertFalse(r.getFileName().contains("C"));
      assertTrue(Files.exists(baseCacheDir.resolve(RESOURCES_DIR).resolve(localResourceName(r))));
    }

    assertTrue(removedResource.getFileName().contains("C"),
        "cache location should still contain 'C'");
    assertTrue(Files
        .exists(baseCacheDir.resolve(RESOURCES_DIR).resolve(localResourceName(removedResource))));

    cacheKey = new DeduplicationCacheKey(URI.create("loc"), update);
    final var updatedCl = createClassLoader(cacheKey, localStore);

    assertNotEquals(cl, updatedCl);
    testClassLoads(updatedCl, classA);
    testClassLoads(updatedCl, classB);
    testClassFailsToLoad(updatedCl, classC);
    testClassLoads(updatedCl, classD);
  }

  private static long getWorkingDirCount(LocalStore localStore) throws IOException {
    try (var s = Files.list(localStore.workingDir()).filter(Files::isDirectory)) {
      return s.count();
    }
  }

  @Test
  public void testClassLoaderDirCleanup() throws Exception {
    var localStore = new LocalStore(baseCacheDir, LocalStoreTest::allowAllUrls);
    assertEquals(0, getWorkingDirCount(localStore));
    localStore.storeContext(manifest);
    var cacheKey = new DeduplicationCacheKey(URI.create("loc"), manifest);
    assertEquals(0, getWorkingDirCount(localStore));

    final var endBackgroundThread = new CountDownLatch(1);
    var createdClassLoader = new CountDownLatch(1);
    Thread t = new Thread(() -> {
      final var cl = createClassLoader(cacheKey, localStore);
      createdClassLoader.countDown();
      try {
        testClassLoads(cl, classA);
        endBackgroundThread.await();
      } catch (Exception e) {
        fail(e);
      }
      // hold a strong reference in the background thread long enough to prevent cleanup
      assertNotNull(cl);
    });
    t.start();
    createdClassLoader.await();

    assertEquals(1, getWorkingDirCount(localStore));

    endBackgroundThread.countDown();

    // wait for classloader to be garbage collected and its cleaner to run
    while (getWorkingDirCount(localStore) != 0) {
      System.gc();
      Thread.sleep(50);
    }
  }
}
