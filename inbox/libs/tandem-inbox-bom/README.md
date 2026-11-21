# tandem-inbox-bom

The bill of materials of Tandem Inbox: one version for every published module, so an application declares
the modules it uses without a version.

- **Artifact:** `com.codingful:tandem-inbox-bom`, a Gradle `java-platform` published as a Maven BOM. No code
  and no dependencies.
- **Inside:** a constraint on every library module of `libs/` (the examples and the benchmark are not
  published and not listed). A new published module is added here in the same change; `checkBomModules`
  fails otherwise.
- **Use:** import it as a platform (`platform("com.codingful:tandem-inbox-bom:<version>")` in Gradle, the
  `import` scope of `dependencyManagement` in Maven) and declare the modules bare. The walkthrough is in
  [the guide](../../guide/getting-started.md); what the project is and its prerequisites are in the
  [root README](../../README.md).
- **Tests:** `./gradlew :tandem-inbox-bom:build` runs `checkBomModules`; the release gates it belongs to
  are described in [LLD-release](../../docs/LLD-release.md).
