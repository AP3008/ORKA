package io.github.ap3008.orka.spring;

import static com.tngtech.archunit.base.DescribedPredicate.not;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.belongToAnyOf;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static org.assertj.core.api.Assertions.assertThat;

import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.Test;

class PublicApiTest {

  private static final Class<?>[] PUBLIC_API = {
    HeldKey.class,
    OrderedRetry.class,
    OrkaDataSource.class,
    OrkaOperations.class,
    OrkaRefusedException.class
  };

  /** Users may depend on every other public type, and then ORKA could never change it. */
  @Test
  void everyOtherPublicTypeIsInAnInternalPackage() {
    var published =
        new ClassFileImporter()
            .withImportOption(new ImportOption.DoNotIncludeTests())
            .withImportOption(new ImportOption.DoNotIncludeGradleTestFixtures())
            .importPackages("io.github.ap3008.orka");
    assertThat(published.stream().map(type -> type.getPackageName()))
        .as("the packages of all three modules")
        .contains(
            "io.github.ap3008.orka.core.internal",
            "io.github.ap3008.orka.store.postgres.internal",
            "io.github.ap3008.orka.spring.internal");

    classes()
        .that()
        .arePublic()
        .and(not(belongToAnyOf(PUBLIC_API)))
        .should()
        .resideInAPackage("..internal..")
        .check(published);
  }
}
