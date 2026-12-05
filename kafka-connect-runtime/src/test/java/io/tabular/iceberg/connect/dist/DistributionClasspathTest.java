/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package io.tabular.iceberg.connect.dist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Enumeration;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Checks the assembled distribution zip, with only its own jars on the class path, can read
 * Parquet files. The normal test runtime has hadoop-client (and so hadoop-mapreduce-client-core)
 * on the class path, which hides a jar missing from the distribution.
 */
class DistributionClasspathTest {

  private static final String DIST_ZIP_PROP = "iceberg.connect.dist.zip";
  private static final String FILE_INPUT_FORMAT =
      "org.apache.hadoop.mapreduce.lib.input.FileInputFormat";

  @TempDir Path tempDir;

  private List<Path> libJars;
  private URLClassLoader distLoader;

  @BeforeEach
  public void before() throws IOException {
    String zip = System.getProperty(DIST_ZIP_PROP);
    assertThat(zip).as("system property " + DIST_ZIP_PROP).isNotNull();
    libJars = extractLibJars(new File(zip), tempDir.resolve("dist"));
    assertThat(libJars).isNotEmpty();
    URL[] urls = libJars.stream().map(DistributionClasspathTest::toUrl).toArray(URL[]::new);
    // platform loader as parent, so nothing from the test class path is visible
    distLoader = new URLClassLoader("dist", urls, ClassLoader.getPlatformClassLoader());
  }

  @AfterEach
  public void after() throws IOException {
    if (distLoader != null) {
      distLoader.close();
    }
  }

  @Test
  public void testDistributionIsIsolatedFromTestClasspath() {
    assertThatThrownBy(() -> distLoader.loadClass("org.junit.jupiter.api.Test"))
        .isInstanceOf(ClassNotFoundException.class);
    assertThatThrownBy(() -> distLoader.loadClass(DistributionParquetProbe.class.getName()))
        .isInstanceOf(ClassNotFoundException.class);
  }

  @Test
  public void testDistributionContainsMapReduceClientCoreMatchingHadoopCommon() {
    List<String> names =
        libJars.stream().map(p -> p.getFileName().toString()).collect(Collectors.toList());
    String hadoopCommon =
        names.stream().filter(n -> n.startsWith("hadoop-common-")).findFirst().orElse(null);
    assertThat(hadoopCommon).isNotNull();
    String hadoopVersion =
        hadoopCommon.substring("hadoop-common-".length(), hadoopCommon.length() - ".jar".length());
    assertThat(names).contains("hadoop-mapreduce-client-core-" + hadoopVersion + ".jar");
  }

  @Test
  public void testManifestMatchesBuildVersionAndDeliveryGuarantees() throws IOException {
    try (ZipFile zip = new ZipFile(System.getProperty(DIST_ZIP_PROP))) {
      ZipEntry manifest =
          zip.stream()
              .filter(entry -> entry.getName().endsWith("/manifest.json"))
              .findFirst()
              .orElseThrow(() -> new AssertionError("Distribution manifest is missing"));
      JsonNode metadata = new ObjectMapper().readTree(zip.getInputStream(manifest));
      assertThat(metadata.path("version").asText())
          .isEqualTo(System.getProperty("iceberg.connect.dist.version"));
      assertThat(metadata.path("features").path("delivery_guarantee").toString())
          .contains("\"at_least_once\"", "\"exactly_once\"");
    }
  }

  @Test
  public void testDistributionLoadsParquetMapReduceClass() throws Exception {
    Class<?> fileInputFormat = Class.forName(FILE_INPUT_FORMAT, true, distLoader);
    assertThat(fileInputFormat.getClassLoader()).isSameAs(distLoader);
    String location = fileInputFormat.getProtectionDomain().getCodeSource().getLocation().getPath();
    assertThat(new File(location).getName()).startsWith("hadoop-mapreduce-client-core-");

    // parquet-hadoop's ParquetInputFormat extends FileInputFormat
    Class<?> parquetInputFormat =
        Class.forName("org.apache.parquet.hadoop.ParquetInputFormat", true, distLoader);
    assertThat(fileInputFormat.isAssignableFrom(parquetInputFormat)).isTrue();
  }

  @Test
  public void testDistributionUsesOneAwsSdkAndSendsPutRows() throws Exception {
    long definitions = 0;
    for (Path jar : libJars) {
      try (ZipFile zip = new ZipFile(jar.toFile())) {
        if (zip.getEntry("software/amazon/awssdk/core/SdkBytes.class") != null) {
          definitions++;
        }
      }
    }
    assertThat(definitions).as("AWS SDK core must not be shadowed by a bundled copy").isEqualTo(1);
    assertThat(Class.forName("org.apache.iceberg.aws.s3.S3FileIO", true, distLoader)).isNotNull();
    assertThat(Class.forName(
        "software.amazon.awssdk.s3accessgrants.plugin.S3AccessGrantsPlugin", true, distLoader))
        .isNotNull();
    try (ProbeLoader probeLoader = new ProbeLoader(distLoader)) {
      Class<?> probeClass = probeLoader.loadClass(DistributionS3TablesProbe.class.getName());
      @SuppressWarnings("unchecked")
      Callable<List<String>> probe =
          (Callable<List<String>>) probeClass.getConstructor().newInstance();
      ClassLoader previous = Thread.currentThread().getContextClassLoader();
      Thread.currentThread().setContextClassLoader(probeLoader);
      try {
        assertThat(probe.call()).containsExactly("1", "true", "{\"id\":1}\n");
      } finally {
        Thread.currentThread().setContextClassLoader(previous);
      }
    }
  }

  @Test
  public void testS3TablesClientWithWorkerContextClassLoader() throws Exception {
    URL[] urls = libJars.stream().map(DistributionClasspathTest::toUrl).toArray(URL[]::new);
    URL workerBundle = new File(System.getProperty("iceberg.connect.worker.aws.bundle")).toURI().toURL();
    // The Connect worker, not the plugin zip, provides the Kafka Connect API used by the pipeline.
    URL connectApi =
        org.apache.kafka.connect.errors.ConnectException.class
            .getProtectionDomain().getCodeSource().getLocation();
    URL kafkaClients =
        org.apache.kafka.common.KafkaException.class
            .getProtectionDomain().getCodeSource().getLocation();
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    List<String> received = new java.util.concurrent.CopyOnWriteArrayList<>();
    List<Boolean> checksum = new java.util.concurrent.CopyOnWriteArrayList<>();
    java.util.concurrent.atomic.AtomicInteger requests =
        new java.util.concurrent.atomic.AtomicInteger();
    AtomicReference<String> requestLine = new AtomicReference<>();
    server.createContext(
        "/",
        exchange -> {
          requests.incrementAndGet();
          // record only the request line and header names; never header values (Authorization)
          requestLine.set(
              exchange.getRequestMethod()
                  + " "
                  + exchange.getRequestURI()
                  + " headers="
                  + new java.util.TreeSet<>(exchange.getRequestHeaders().keySet()));
          received.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          checksum.add(
              exchange.getRequestHeaders().keySet().stream()
                  .anyMatch(key -> key.toLowerCase(java.util.Locale.ROOT).startsWith("x-amz-checksum-")));
          byte[] response = "{\"acceptedRows\":1}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, response.length);
          try (java.io.OutputStream body = exchange.getResponseBody()) {
            body.write(response);
          }
        });
    server.start();
    // The SDK reads the service-specific override from "aws.endpointUrlS3Tables" (env
    // AWS_ENDPOINT_URL_S3TABLES); "aws.endpointUrl.s3tables" is ignored and would send the probe
    // to the real regional endpoint. Clear a session token so only synthetic keys are used.
    String[] properties = {
      "aws.endpointUrlS3Tables", "aws.accessKeyId", "aws.secretAccessKey", "aws.sessionToken"
    };
    String[] oldValues = new String[properties.length];
    for (int i = 0; i < properties.length; i++) {
      oldValues[i] = System.getProperty(properties[i]);
    }
    String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
    System.setProperty(properties[0], endpoint);
    System.setProperty(properties[1], "test-access-key");
    System.setProperty(properties[2], "test-secret-key");
    System.clearProperty(properties[3]);
    try (URLClassLoader workerLoader =
            new URLClassLoader(
                "worker",
                new URL[] {workerBundle, connectApi, kafkaClients},
                ClassLoader.getPlatformClassLoader());
        URLClassLoader pluginLoader =
            new URLClassLoader("plugin", urls, workerLoader) {
              @Override
              protected Class<?> loadClass(String name, boolean resolve)
                  throws ClassNotFoundException {
                if (name.startsWith("software.amazon.awssdk.")
                    || name.equals("io.tabular.iceberg.connect.data.S3TablesClientFactory")) {
                  synchronized (getClassLoadingLock(name)) {
                    Class<?> found = findLoadedClass(name);
                    if (found == null) {
                      try {
                        found = findClass(name);
                      } catch (ClassNotFoundException ignored) {
                        found = super.loadClass(name, false);
                      }
                    }
                    if (resolve) {
                      resolveClass(found);
                    }
                    return found;
                  }
                }
                return super.loadClass(name, resolve);
              }
            };
        ProbeLoader probeLoader = new ProbeLoader(pluginLoader)) {
      Class<?> probeClass =
          probeLoader.loadClass(DistributionS3TablesClassloaderProbe.class.getName());
      ClassLoader previous = Thread.currentThread().getContextClassLoader();
      Thread.currentThread().setContextClassLoader(workerLoader);
      try {
        // Throwables from here may be defined by pluginLoader; render them before it closes so
        // a failure cannot be masked (Gradle renders failures after the loader is closed).
        try {
          assertThatThrownBy(() -> probeClass.getMethod("defaultClient").invoke(null))
              .isInstanceOf(InvocationTargetException.class)
              .hasCauseInstanceOf(java.util.ServiceConfigurationError.class);
          @SuppressWarnings("unchecked")
          Callable<String> probe =
              (Callable<String>)
                  probeClass.getConstructor(String.class).newInstance(endpoint);
          // direct SDK request, then one request sent by the S3TablesPipeline executor thread
          assertThat(probe.call())
              .isEqualTo(
                  "1 flushed=true requests=1 failed=0 acceptedRows=1 acceptedBytes=9");
          assertThat(requests.get()).as("PutRows requests received by local stub").isEqualTo(2);
          assertThat(received).containsExactly("{\"id\":1}\n", "{\"id\":2}\n");
          assertThat(checksum).containsExactly(true, true);
        } catch (Throwable t) {
          throw new AssertionError(
              "S3Tables worker classloader probe failed; local stub received "
                  + requests.get()
                  + " request(s)"
                  + (requestLine.get() == null ? "" : " (last: " + requestLine.get() + ")")
                  + "\n"
                  + describe(t));
        }
      } finally {
        Thread.currentThread().setContextClassLoader(previous);
      }
    } finally {
      server.stop(0);
      for (int i = 0; i < properties.length; i++) {
        if (oldValues[i] == null) {
          System.clearProperty(properties[i]);
        } else {
          System.setProperty(properties[i], oldValues[i]);
        }
      }
    }
  }

  @Test
  public void testDistributionReadsStagedParquetFiles() throws Exception {
    Path work = Files.createDirectories(tempDir.resolve("files"));
    try (ProbeLoader probeLoader = new ProbeLoader(distLoader)) {
      Class<?> probeClass = probeLoader.loadClass(DistributionParquetProbe.class.getName());
      assertThat(probeClass.getClassLoader()).isSameAs(probeLoader);
      // Iceberg classes used by the probe come from the distribution, not the test class path
      assertThat(
              Class.forName("org.apache.iceberg.formats.FormatModelRegistry", false, probeLoader)
                  .getClassLoader())
          .isSameAs(distLoader);

      @SuppressWarnings("unchecked")
      Callable<List<String>> probe =
          (Callable<List<String>>)
              probeClass.getConstructor(String.class).newInstance(work.toString());

      ClassLoader previous = Thread.currentThread().getContextClassLoader();
      Thread.currentThread().setContextClassLoader(probeLoader);
      List<String> result;
      try {
        result = probe.call();
      } finally {
        Thread.currentThread().setContextClassLoader(previous);
      }

      assertThat(result)
          .containsExactly(
              "data id=1 pos=0", "data id=2 pos=1", "data id=3 pos=2", "delete id=2");
    }
  }

  private static List<Path> extractLibJars(File zip, Path target) throws IOException {
    try (ZipFile zipFile = new ZipFile(zip)) {
      Enumeration<? extends ZipEntry> entries = zipFile.entries();
      while (entries.hasMoreElements()) {
        ZipEntry entry = entries.nextElement();
        String name = entry.getName();
        if (entry.isDirectory() || !name.contains("/lib/") || !name.endsWith(".jar")) {
          continue;
        }
        Path out = target.resolve(name.substring(name.lastIndexOf('/') + 1));
        try (InputStream in = zipFile.getInputStream(entry)) {
          Files.createDirectories(out.getParent());
          Files.copy(in, out, StandardCopyOption.REPLACE_EXISTING);
        }
      }
    }
    try (Stream<Path> files = Files.list(target)) {
      return files.sorted().collect(Collectors.toList());
    }
  }

  /**
   * Renders a throwable chain, including AWS status/error code/message read reflectively, while
   * the loader that defined its classes is still open. The result holds no reference to them.
   */
  private static String describe(Throwable t) {
    StringBuilder out = new StringBuilder();
    java.util.Set<Throwable> seen =
        java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
    for (Throwable c = t; c != null && seen.add(c); c = c.getCause()) {
      out.append(seen.size() == 1 ? "" : "Caused by: ").append(c.getClass().getName());
      ClassLoader loader = c.getClass().getClassLoader();
      out.append(" [loader=").append(loader == null ? "bootstrap" : loader.getName()).append(']');
      out.append(": ").append(safeMessage(c)).append('\n');
      Object status = invoke(c, "statusCode");
      if (status != null) {
        out.append("  AWS statusCode=").append(status);
        Object details = invoke(c, "awsErrorDetails");
        if (details != null) {
          out.append(" errorCode=").append(invoke(details, "errorCode"));
          out.append(" errorMessage=").append(invoke(details, "errorMessage"));
          out.append(" serviceName=").append(invoke(details, "serviceName"));
        }
        out.append(" requestId=").append(invoke(c, "requestId")).append('\n');
      }
      for (StackTraceElement e : c.getStackTrace()) {
        out.append("    at ").append(e).append('\n');
      }
    }
    return out.toString();
  }

  private static String safeMessage(Throwable t) {
    try {
      return String.valueOf(t.getMessage());
    } catch (Throwable e) {
      return "<getMessage failed: " + e + ">";
    }
  }

  private static Object invoke(Object target, String method) {
    try {
      java.lang.reflect.Method m = target.getClass().getMethod(method);
      m.setAccessible(true);
      return m.invoke(target);
    } catch (Throwable e) {
      return null;
    }
  }

  private static URL toUrl(Path path) {
    try {
      return path.toUri().toURL();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  /** Defines only the probe class, delegating everything else to the distribution loader. */
  private static class ProbeLoader extends ClassLoader implements AutoCloseable {
    ProbeLoader(ClassLoader parent) {
      super("dist-probe", parent);
    }

    @Override
    protected Class<?> findClass(String name) throws ClassNotFoundException {
      if (!name.equals(DistributionParquetProbe.class.getName())
          && !name.equals(DistributionS3TablesProbe.class.getName())
          && !name.equals(DistributionS3TablesClassloaderProbe.class.getName())
          && !name.startsWith(DistributionS3TablesProbe.class.getName() + "$")) {
        throw new ClassNotFoundException(name);
      }
      String resource = name.replace('.', '/') + ".class";
      try (InputStream in =
          DistributionClasspathTest.class.getClassLoader().getResourceAsStream(resource)) {
        if (in == null) {
          throw new ClassNotFoundException(name);
        }
        byte[] bytes = in.readAllBytes();
        return defineClass(name, bytes, 0, bytes.length);
      } catch (IOException e) {
        throw new ClassNotFoundException(name, e);
      }
    }

    @Override
    public void close() {}
  }
}
