// The references of the adoption skill (docs/LLD-release.md §6): the guide pages the skill needs, copied
// into the plugin with their relative links rewritten to absolute ones on Read the Docs, since the skill
// runs in another repository. The copies are committed, because a plugin is installed from the
// repository's files; checkSkillReferences, part of `check`, fails when they differ from a fresh
// generation. Applied at the end of the root build.gradle.kts.

val skillGuidePages = listOf(
    "getting-started", "getting-started-spring", "mysql", "prerequisites", "handler-contract", "errors",
    "testing", "configuration", "troubleshooting", "recovery",
)
val guideBaseUrl = "https://tandem-inbox.readthedocs.io/en/latest/"
val guideDirectory = layout.projectDirectory.dir("guide").asFile
val committedReferences = layout.projectDirectory
    .dir("plugins/tandem-inbox/skills/tandem-inbox-adoption/references").asFile
val freshReferences = layout.buildDirectory.dir("skill-references").get().asFile

// `](x.md)` and `](x.md#anchor)` become `](https://.../x/)` and `](https://.../x/#anchor)`; the index is
// the root of the site.
val relativeGuideLink = Regex("""\]\(([a-z0-9-]+)\.md(#[^)\s]*)?\)""")

fun skillReference(page: String, text: String): String {
    val rewritten = relativeGuideLink.replace(text) { match ->
        val target = match.groupValues[1]
        val anchor = match.groupValues[2]
        val path = if (target == "index") "" else "$target/"
        "](" + guideBaseUrl + path + anchor + ")"
    }
    return "<!-- Generated from guide/$page.md by `./gradlew generateSkillReferences`. Do not edit. -->\n\n$rewritten"
}

fun writeReferences(into: File) {
    into.mkdirs()
    into.listFiles { file -> file.extension == "md" }?.forEach { it.delete() }
    for (page in skillGuidePages) {
        File(into, "$page.md").writeText(skillReference(page, File(guideDirectory, "$page.md").readText()))
    }
}

val guideSources = skillGuidePages.map { File(guideDirectory, "$it.md") }

val generateSkillReferences = tasks.register("generateSkillReferences") {
    group = "documentation"
    description = "Copies the guide pages the adoption skill needs into its references, with absolute links."
    inputs.files(guideSources)
    outputs.dir(committedReferences)
    doLast { writeReferences(committedReferences) }
}

val checkSkillReferences = tasks.register("checkSkillReferences") {
    group = "verification"
    description = "Fails when the committed references of the adoption skill differ from a fresh generation."
    inputs.files(guideSources)
    inputs.dir(committedReferences)
    outputs.dir(freshReferences)
    // The committed references are the output of the generation: when both run, generate first.
    mustRunAfter(generateSkillReferences)
    doLast {
        writeReferences(freshReferences)
        val expected = freshReferences.listFiles { file -> file.extension == "md" }!!.associate { it.name to it.readText() }
        val committed = (committedReferences.listFiles { file -> file.extension == "md" } ?: emptyArray<File>())
            .associate { it.name to it.readText() }
        val stale = (expected.keys + committed.keys).filter { expected[it] != committed[it] }.sorted()
        if (stale.isNotEmpty()) {
            throw GradleException(
                "The references of the adoption skill are stale: $stale. Run ./gradlew generateSkillReferences and commit them.")
        }
    }
}

tasks.named("check") { dependsOn(checkSkillReferences) }
