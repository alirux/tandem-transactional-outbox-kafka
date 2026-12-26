# Tandem Inbox: release checklist

The steps a person runs for a release, in order. The design behind them is in
[LLD-release](LLD-release.md); the gates are described in [HLD-api-stability](HLD-api-stability.md).
`<version>` is the release without the `v`, for example `0.1.0`; `<baseline>` is the value of
`tandemInboxBaseline` in `gradle.properties` (empty before the first release).

## Before the tag

1. **`check` is green on CI** for the commit to tag: the `build`, `java-latest`, `postgres`, `kafka-latest`
   and `guide` jobs. `./gradlew check` locally is not a substitute for the matrix.
2. **The benchmark** is run on the reference host (`./gradlew :tandem-inbox-benchmark:loadTest`, see the
   benchmark's README), its raw archive is committed, and the numbers of the guide's `performance.md`
   quote that archive. A number from another host says so on the page.
3. **The reference file diff is read.** With a baseline, run
   `git diff inbox-v<baseline> -- '*/reference/*'`: a changed or removed line of `meters.txt` or `spans.txt` is a
   break (declare it in step 4); an added line is a minor change and goes in the release notes. Without a
   baseline (the first release), read both files once as the contract being frozen.
4. **`gradle/accepted-breaks.txt` becomes the release notes.** Each entry's last field is a line under
   Breaking; copy them into the tag message (step 7). An entry that matches no break fails its gate: remove
   it. For a first release the file holds no entry.
5. **The versions of the skill are set.** `plugins/tandem-inbox/.claude-plugin/plugin.json` carries
   `<version>`, and the first lines of the adoption skill name the version it targets. The release workflow
   fails when the manifest differs from the tag. Regenerate the references
   (`./gradlew generateSkillReferences`) and commit them.
6. **The adoption skill is tried by hand** on the two examples, each with its inbox code removed: the skill asks
   for the choices only the user can make, and what it writes compiles and passes the test it adds. A wrong
   answer is fixed in the skill or in the guide page it copies, then step 5 is repeated.
7. **The annotated tag**: `git tag -a inbox-v<version>`. The first line of the message is the release title, the
   rest the release notes (Breaking, Added, Fixed). A lightweight tag gives the GitHub release neither.
   Push the tag: `git push origin inbox-v<version>`.

## After the tag

8. **The staged deployment is inspected.** The `Release` workflow uploads every module to the Central
   Portal and stops. Open <https://central.sonatype.com/publishing>, check the modules (the libraries and
   the BOM, nothing from `examples/` or `tools/`), the signatures, the POMs, the sources and javadoc jars,
   then publish. A released version can never be deleted or overwritten.
9. **The baseline is moved**, in a commit of its own, once the release is on Maven Central: set
   `tandemInboxBaseline=<version>` in `gradle.properties`, empty `gradle/accepted-breaks.txt` and put the
   line `baseline <version>` in it. Run `./gradlew checkCompatibility`: every gate now compares with the
   release.
10. **The Admin API server is checked.** The `Release` workflow pushes `ghcr.io/alirux/tandem-inbox-admin-server:<version>`
   (and `latest` for a final release) and attaches its jar to the GitHub release. Pull the image and start it
   on a database with the schema: the readiness probe on 8081 answers `UP`. Make the package public on GHCR
   the first time.
11. **Read the Docs is built for the tag** (`https://tandem-inbox.readthedocs.io`, versioned by tag, `latest`
   following `main`); open the version and the troubleshooting and compatibility pages.

## The command line, on its own cadence

`tandem-inbox-cli` is released apart from the library ([LLD-cli §9](LLD-cli.md#9-distribution-and-versioning)):

1. The `go` directive of `go.mod` and `tools/go.mod` names the current patch of a supported Go version, so the
   binaries carry the fixes of its standard library.
2. The `cli` and `cli-e2e` jobs of CI are green on the commit to tag.
3. `git tag -a inbox-cli-v<semver>`: the first line of the message is the title, the rest the notes. Push it.
4. The `Inbox CLI Release` workflow attaches the binaries and `checksums.txt` to a release that is never "Latest".
   Download one, run `--version`: it prints the version and the Admin API major version it speaks.
