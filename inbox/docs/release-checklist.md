# Tandem Inbox: release checklist

The steps a person runs for a release, in order. The design behind them is in
[LLD-release](LLD-release.md); the gates are described in [HLD-api-stability](HLD-api-stability.md).
`<version>` is the release without the `v`, for example `1.0.0-rc.1`; `<baseline>` is the value of
`tandemInboxBaseline` in `gradle.properties` (empty before the first release).

## Before the tag

1. **`check` is green on CI** for the commit to tag: the `build`, `java-latest`, `postgres`, `kafka-latest`
   and `guide` jobs. `./gradlew check` locally is not a substitute for the matrix.
2. **The benchmark** is run on the reference host (`./gradlew :tandem-inbox-benchmark:loadTest`, see the
   benchmark's README), its raw archive is committed, and the numbers of the guide's `performance.md`
   quote that archive. A number from another host says so on the page.
3. **The reference file diff is read.** With a baseline, run
   `git diff v<baseline> -- '*/reference/*'`: a changed or removed line of `meters.txt` or `spans.txt` is a
   break (declare it in step 4); an added line is a minor change and goes in the release notes. Without a
   baseline (the first release), read both files once as the contract being frozen.
4. **`gradle/accepted-breaks.txt` becomes the release notes.** Each entry's last field is a line under
   Breaking; copy them into the tag message (step 6). An entry that matches no break fails its gate: remove
   it. For a first release the file holds no entry.
5. **The versions of the skill are set.** `plugins/tandem-inbox/.claude-plugin/plugin.json` carries
   `<version>`, and the first lines of the adoption skill name the version it targets. The release workflow
   fails when the manifest differs from the tag. Regenerate the references
   (`./gradlew generateSkillReferences`) and commit them.
6. **The annotated tag**: `git tag -a v<version>`. The first line of the message is the release title, the
   rest the release notes (Breaking, Added, Fixed). A lightweight tag gives the GitHub release neither.
   Push the tag: `git push origin v<version>`.

## After the tag

7. **The staged deployment is inspected.** The `Release` workflow uploads every module to the Central
   Portal and stops. Open <https://central.sonatype.com/publishing>, check the modules (the libraries and
   the BOM, nothing from `examples/` or `tools/`), the signatures, the POMs, the sources and javadoc jars,
   then publish. A released version can never be deleted or overwritten.
8. **The baseline is moved**, in a commit of its own, once the release is on Maven Central: set
   `tandemInboxBaseline=<version>` in `gradle.properties`, empty `gradle/accepted-breaks.txt` and put the
   line `baseline <version>` in it. Run `./gradlew checkCompatibility`: every gate now compares with the
   release.
9. **Read the Docs is built for the tag** (`https://tandem-inbox.readthedocs.io`, versioned by tag, `latest`
   following `main`); open the version and the troubleshooting and compatibility pages.
