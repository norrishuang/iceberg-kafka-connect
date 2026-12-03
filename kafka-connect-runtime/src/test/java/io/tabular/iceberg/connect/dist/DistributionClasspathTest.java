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

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Enumeration;
import java.util.List;
import java.util.concurrent.Callable;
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
      if (!name.equals(DistributionParquetProbe.class.getName())) {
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
