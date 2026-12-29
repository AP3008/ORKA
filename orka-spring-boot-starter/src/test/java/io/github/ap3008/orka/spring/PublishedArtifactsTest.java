package io.github.ap3008.orka.spring;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.xpath.XPathConstants;
import javax.xml.xpath.XPathExpressionException;
import javax.xml.xpath.XPathFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.w3c.dom.Document;
import org.w3c.dom.NodeList;

/** Reads the POM and Gradle metadata that Gradle generates for every module it would publish. */
class PublishedArtifactsTest {

  private static final Path ROOT = Path.of("..");
  private static final String PUBLICATION = "build/publications/maven/";

  @Test
  void onlyTheThreeLibraryModulesArePublished() throws IOException {
    try (Stream<Path> modules = Files.list(ROOT)) {
      assertEquals(
          Set.of("orka-core", "orka-store-postgres", "orka-spring-boot-starter"),
          modules
              .filter(module -> Files.exists(pomOf(module)))
              .map(module -> module.getFileName().toString())
              .collect(Collectors.toSet()));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"orka-core", "orka-store-postgres", "orka-spring-boot-starter"})
  void pomHasEveryFieldMavenCentralRequires(String module) throws Exception {
    var pom = readPom(module);

    assertAll(
        () -> assertEquals("io.github.ap3008", text(pom, "/project/groupId")),
        () -> assertEquals(module, text(pom, "/project/artifactId")),
        () -> assertPresent(pom, "/project/version"),
        () -> assertPresent(pom, "/project/name"),
        () -> assertPresent(pom, "/project/description"),
        () -> assertEquals("https://github.com/AP3008/ORKA", text(pom, "/project/url")),
        () -> assertEquals("Apache-2.0", text(pom, "/project/licenses/license/name")),
        () ->
            assertEquals(
                "https://www.apache.org/licenses/LICENSE-2.0.txt",
                text(pom, "/project/licenses/license/url")),
        () -> assertEquals("AP3008", text(pom, "/project/developers/developer/id")),
        () -> assertPresent(pom, "/project/developers/developer/name"),
        () -> assertPresent(pom, "/project/scm/url"),
        () -> assertPresent(pom, "/project/scm/connection"),
        () -> assertPresent(pom, "/project/scm/developerConnection"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"orka-core", "orka-store-postgres", "orka-spring-boot-starter"})
  void pomHasOnlyVersionedDependenciesAndNoneForTestsOrTheDemo(String module) throws Exception {
    var dependencies = nodes(readPom(module), "/project/dependencies/dependency");

    assertTrue(dependencies.getLength() > 0);
    IntStream.range(0, dependencies.getLength())
        .mapToObj(dependencies::item)
        .forEach(dependency -> {
          var artifact = text(dependency, "artifactId");
          assertFalse(text(dependency, "version").isBlank(), artifact + " has no version");
          assertFalse(
              Pattern.compile("test|junit|demo|benchmarks")
                  .matcher(text(dependency, "groupId") + ":" + artifact)
                  .find(),
              artifact + " must not reach users");
          assertFalse(text(dependency, "scope").equals("test"), artifact + " is a test scope");
        });
  }

  @ParameterizedTest
  @ValueSource(strings = {"orka-core", "orka-store-postgres", "orka-spring-boot-starter"})
  void metadataListsMainSourcesAndJavadocJarsAndNoTestFixtures(String module) throws Exception {
    var prefix = module + "-" + text(readPom(module), "/project/version");
    var metadata = Files.readString(ROOT.resolve(module).resolve(PUBLICATION + "module.json"));

    assertEquals(
        Set.of(prefix + ".jar", prefix + "-sources.jar", prefix + "-javadoc.jar"),
        Pattern.compile("\"url\": \"([^\"]+\\.jar)\"")
            .matcher(metadata)
            .results()
            .map(url -> url.group(1))
            .collect(Collectors.toSet()));
    assertFalse(metadata.contains("test-fixtures"), "the test fixtures are published");
  }

  private static Path pomOf(Path module) {
    return module.resolve(PUBLICATION + "pom-default.xml");
  }

  private static Document readPom(String module) throws Exception {
    return DocumentBuilderFactory.newInstance()
        .newDocumentBuilder()
        .parse(pomOf(ROOT.resolve(module)).toFile());
  }

  private static void assertPresent(Document pom, String field) {
    assertFalse(text(pom, field).isBlank(), field + " is missing");
  }

  private static String text(Object from, String path) {
    try {
      return XPathFactory.newInstance().newXPath().evaluate(path, from);
    } catch (XPathExpressionException e) {
      throw new IllegalArgumentException(path, e);
    }
  }

  private static NodeList nodes(Document pom, String path) throws XPathExpressionException {
    return (NodeList)
        XPathFactory.newInstance().newXPath().evaluate(path, pom, XPathConstants.NODESET);
  }
}
