# Tandem: the Inbox in This Repository

**Version:** 0.1  
**Status:** Accepted.  
**Companion to:** [HLD.md](HLD.md) §1; [HLD-release-lines.md](HLD-release-lines.md);
[HLD-api-stability.md](HLD-api-stability.md); [AGENTS.md](../AGENTS.md)

This note decides where Tandem Inbox, the consumer side of Tandem, lives in this repository, how its
history enters it, and how the two sides keep separate builds, versions, documentation and releases.

---

## 1. Summary

- The inbox lives in **`inbox/`, as a complete Gradle build of its own**: settings, wrapper, `buildSrc`,
  version catalog, `docs/`, `guide/`, `schema/`, `plugins/`. Nothing of the outbox moves.
- Its history is **replayed as linear commits on `main`**, each one already under `inbox/`, with the
  original author and author date, and a subject that follows this repository's commit rules.
- It is two more release groups: `inbox-v*` (libraries, BOM and Admin API server) and `inbox-cli-v*`.
- The only contract between the two sides is the published message. The inbox is tested against
  **released** outbox artifacts; a separate job tries the working tree as an early warning.

## 2. Constraints

- No published name changes: group id, artifact ids, packages, property keys, headers, problem type URLs,
  meters. The outbox's quickstart, footprint and defaults are untouched.
- Independent builds and versions. No runtime module shared by the two sides that holds logic.
- The maintenance branch `1.0.x` and the compatibility gates of the outbox keep working as they are.
- The history of the inbox is preserved. Its former repository is archived with a pointer, not deleted.

## 3. Layout

```
/                     the outbox, unchanged: libs/ apps/ examples/ tools/ docs/ guide/ schema/ site/
├── .github/          workflows of both sides (GitHub reads no other directory)
├── .claude-plugin/   the plugin marketplace of the repository
└── inbox/            a complete build: run ./gradlew from here
    ├── settings.gradle.kts, build.gradle.kts, gradle.properties, gradlew, gradle/, buildSrc/
    ├── libs/ apps/ examples/ tools/
    ├── docs/ guide/ schema/ plugins/ site-section/
    └── AGENTS.md, README.md, mkdocs.yml, .readthedocs.yaml
```

| | `inbox/`, separate build (**chosen**) | `inbox/` as an included build | Modules merged into `libs/`, `apps/`, ... | `outbox/` and `inbox/` |
|---|---|---|---|---|
| Files of the outbox that move | 0 | 0 (root settings change) | 0, but 44 paths of the inbox collide with it | 1,072 |
| Build isolation | Full | The outbox build must configure the inbox's: a broken inbox build stops an outbox release | None: one `VERSION`, one catalog, one `buildSrc` | Full |
| Released outbox in the inbox's tests | Yes, by default | Yes, by default | **No**: the root build replaces every `com.codingful:tandem-*` coordinate with the sibling project, so each configuration would need an exemption | Yes |
| Cherry-pick of an outbox fix to `1.0.x` | Clean | Clean | Clean | Edits apply; every **new** file stops with a location conflict, unless `merge.directoryRenames=true` |
| Release workflows | New files beside the old | The same | `release.yml` publishes all modules: one exclusion per inbox module | All rewritten |
| Links | Unchanged | Unchanged | Unchanged | Links to `blob/main/docs/...` and the paths of Read the Docs, Pages and Codecov break |
| CI time | Only the side that changed | Configures both | One build of 34 modules for any change | Only the side that changed |

Reasons for the choice:

- A separate build makes the boundary between the two sides physical. Inside one build, the released
  artifacts that the inbox must be tested with would be one missing exemption away from being replaced by the
  working tree, and nothing would fail.
- The included build adds no capability: the early warning of §7 needs only a command line flag.
- The symmetric layout reads better, but costs the links that published guides, POMs and release notes
  already carry, for no functional gain. It stays possible later, since no published name depends on a path.

**Cost accepted:** build conventions, catalog and compatibility gates exist twice. They are build code, not
a contract. They may be extracted into a shared included build once both have stopped changing.

## 4. The history

The commits of the inbox (50, linear, no tags) are replayed on the tip of `main`:

| Aspect | Rule |
|---|---|
| Paths | Every commit writes under `inbox/`, so `git log --follow`, `git blame` and `git log -- inbox/` work back to the first commit. |
| Author, author date | Kept. |
| Committer date | The time of the import. With the original dates, `git log --since` would stop at the imported commits and hide everything older on `main`. |
| Subject | Scope added (`feat: x` becomes `feat(inbox): x`; `site` becomes `docs`, `chore` becomes `build`). Five descriptions that start with a capitalized word are reworded. |
| Trailer | `Imported-from: alirux/tandem-inbox@<sha>`, so a reference to an original commit still resolves. |
| Content | Cleaned as in §5. |

`main` has no merge commit, and stays so. The pull request is merged by **rebase, never squash** (GitHub's
rebase limit is 100 commits), or pushed as a fast forward.

Rejected:

- **`git subtree add`**: the old commits keep their original paths, so the history of a file under `inbox/`
  starts at the import, and it adds a merge commit.
- **Merging the rewritten history as unrelated**: keeps the history of each file, but adds a merge and 50
  commits whose trees do not contain the outbox, which breaks `git bisect` on `main`.
- **An exception in the commit message check**: a permanent hole for one push. The commits are rewritten
  anyway, so their subjects can follow the rules.

## 5. What becomes public

The former repository is private and this one is public, so importing the history publishes it for good. The
history holds no secret, token, key, or large binary (the largest file is a 608 KB vendored
script). What it holds that need not be published:

| Content | Where | Treatment |
|---|---|---|
| Absolute local paths | Benchmark archives (`loadtest.log`, `host-state.txt`) | Rewritten in every commit |
| Process lists of the machine that ran the benchmark | `host-state.txt` of the durable runs | Process lines removed in every commit |
| Phrases that say who asked for a change | Past versions of `LLD-cli.md` and `LLD-admin.md`; four commit messages | Rewritten in every commit |
| Names of other products and of a private comparison project | `AGENTS.md`, `LLD-benchmark.md`, the benchmark's `AGENTS.md`, two commit messages | Rewritten in every commit as "an earlier benchmark comparison" and "a CDC connector" |

The author's e-mail address is the one this repository's history already carries.

## 6. Versions and releases

Two rows join the table of [HLD-release-lines.md](HLD-release-lines.md) §1:

| Group | Tag | Maintenance branch |
|---|---|---|
| Inbox (the modules of `tandem-inbox-bom`, and the `tandem-inbox-admin-server` image) | `inbox-v1.0.0` | `inbox-1.0.x` |
| `tandem-inbox-cli` | `inbox-cli-v1.0.0` | `inbox-cli-1.0.x` |

- None of the existing triggers (`v*`, `cli-v*`, `rabbitmq-v*`, `relay-v*`) matches these tags, nor the
  reverse. Both branch names already match the pattern of the maintenance branches in CI.
- A release of the inbox never takes the "Latest" badge, which belongs to the outbox library.
- **Every place that builds a tag name from a version changes with the prefix.** The inbox's OpenAPI gate reads
  the contract at `refs/tags/v<baseline>:docs/admin-api.openapi.yaml`. Here that name resolves, without an
  error, to the **outbox's** contract. It must read `refs/tags/inbox-v<baseline>:./docs/admin-api.openapi.yaml`.
- Being in this repository does not tie the inbox to the library's 1.1: `v1.1.0` publishes nothing of it.

## 7. Continuous integration

- `inbox-ci.yml` runs on changes under `inbox/**`, and `ci.yml` ignores them, so a change to one side does not
  pay for the other. `main` has no required status check, so a skipped workflow blocks nothing; should one be
  added, path filters must move inside the jobs.
- The inbox resolves the outbox from Maven Central at the version in its catalog (`tandem`).
- **Early warning**: `inbox-early-warning.yml` runs `./gradlew --include-build .. test` in `inbox/` on changes of
  the outbox's libraries, schema and build. Gradle then replaces the released coordinates with the working tree.
  A red run says that a change of the outbox would break the inbox, not that the change is wrong, so it never
  becomes a required check.
- Jobs that start containers run the Docker Hub mirror action first, as everywhere in this repository.
- No new secret or variable: publishing uses the existing Maven Central and signing secrets.

## 8. Documentation and site

- **Design documents** stay in `inbox/docs/`: ten of their file names exist in `docs/` too. Citations across the
  two sides name the side ("inbox LLD-cli §9").
- **User guide**: a Read the Docs project of its own on this same repository, with its configuration path set to
  `inbox/.readthedocs.yaml`. Paths inside that file start from the root of the repository. Both projects see
  all tags and branches, so each activates only its own, and `stable` stays off in the inbox's.
- **Site**: one site for one product. The home tells the whole chain, from the outbox to the inbox; each side has
  a page of its own (`/outbox/`, `/inbox/`); "How it works" and "Performance" are one page each and cover both.
  The inbox's page, its problem pages and the animated panels stay in `inbox/site-section/`, next to the contract
  whose problem pages they hold, and `site/build.sh` copies them, as it does for the images of `docs/`. The site
  takes this shape with the inbox's first release; the problem pages may go first.
- **Positioning**: Tandem is one solution in two steps. The outbox is complete on its own: any Kafka consumer can
  read its messages. The inbox builds on it: it relies on the ids the producer's outbox writes, while the
  consuming service needs no outbox of its own. The repository is not renamed. README, site, HLD §1 and the
  repository description change when the inbox can be installed, not at the import.
- **Adoption skill**: the marketplace file moves to the root, where the tool looks for it, and points to
  `./inbox/plugins/tandem-inbox`.

## 9. Instructions for contributors and agents

- The root `AGENTS.md` keeps the rules common to both sides (writing style, commits, testing, Javadoc,
  compatibility) and gains a short section on `inbox/`: a separate build, depends on the outbox only as
  released, no change to both sides of the message in one commit that assumes they deploy together.
- `inbox/AGENTS.md` keeps what is specific to the inbox. It drops the statement that Tandem's repository is
  frozen, and `../tandem` becomes `..`.
- Commit scopes: `inbox` for the whole, and the module names without `tandem-` (`inbox-core`, `inbox-jdbc`,
  `inbox-cli`, ...), so `git log --grep '(inbox'` finds every commit of that side.

## 10. Changes, in order

**A. Import** (one pull request, merged by rebase)

1. `commitlint.config.mjs`, `AGENTS.md` and `.github/CONTRIBUTING.md`: the new scopes. First, since they must be
   on the branch before the replayed commits are checked.
2. The replayed history.
3. Workflows, from `inbox/.github/workflows/` to `.github/workflows/`. All three collide by name:

| From | To | Changes |
|---|---|---|
| `ci.yml` | `inbox-ci.yml` | Name, path and branch filters, `working-directory: inbox`, the `go-version-file` and cache paths, the Docker Hub mirror |
| `release.yml` | `inbox-release.yml` | Tag `inbox-v*` and its prefix removal, `make_latest: false`, pre-release read from the version (the tag name always contains a hyphen), `inbox/` before the release body and the jar, no generated notes |
| `cli-release.yml` | `inbox-cli-release.yml` | Tag `inbox-cli-v*` and its prefix removal, paths, the pre-release flag the outbox's has |

4. `ci.yml`: `paths-ignore: [ 'inbox/**' ]`.
5. `CheckOpenApi.java`: the tag of §6.
6. Go module path to `github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli`: 40
   lines in 25 files, `go.mod`, `tools/go.mod` and `.goreleaser.yaml` included.
7. `inbox/build.gradle.kts`: project URL and the three SCM values of the POM.
8. `.claude-plugin/marketplace.json`: to the root, source path, name (§11.4).
9. `inbox/.readthedocs.yaml`: paths from the root of the repository.
10. The remaining links to the former repository (§12).
11. `inbox/AGENTS.md`, `inbox/apps/tandem-inbox-cli/AGENTS.md`, and the 31 mentions of `../tandem` in 22 files.
12. `inbox/docs/LLD-release.md`, `LLD-cli.md` and `release-checklist.md`: tag names, `git diff inbox-v<baseline>`.
13. `docs/HLD-release-lines.md` §1, `README.md` (one line), `.github/CONTRIBUTING.md` (layout, how to build),
    `.github/SECURITY.md` and the issue templates (modules in scope).
14. `docs/HLD-causal-ordering.md` §7 and `docs/LLD-base.md` §3 reserve the table name `tandem_inbox` for a
    future component: point them to the inbox, whose tables are `tandem_inbox_mark`, `_meta` and `_operation`.

`LICENSE`, `.gitattributes`, the Gradle wrapper and `gradle/oasdiff-severity-levels.txt` need no change. The
copies under `inbox/` stay, because that build must stand alone.

**B. Before the inbox's first release**

15. `THIRD-PARTY-NOTICES.md`: the inbox has none, and its server image and CLI binary bundle their libraries.
    A file of its own under `inbox/`.
16. Dependency graph: a submission from `inbox-ci.yml` with `build-root-directory: inbox`, runtime classpaths
    only, examples and benchmark excluded, the server included because its image is distributed.
17. Coverage: `inbox-ci.yml` uploads the inbox's with Codecov flags of its own, `inbox-java` and `inbox-cli`
    (inbox LLD-release §4).
18. `LICENSE-docs` applies to `inbox/guide/`: say so in it.
19. Read the Docs: create the project and set the configuration path, the active versions and `stable`.
20. `tools/javadoc-io-sync.sh`: the inbox's modules.
21. The GHCR package of the server: made public after its first push.

**C. At the inbox's first release**

22. `site/build.sh`, the filter of `pages.yml` (`inbox/site-section/**`), the link in the site's top bar.
23. Positioning (§8): README, HLD §1, site texts, `mkdocs.yml`, repository description and topics.
24. The former repository: a pointer in its README, then archived.

## 11. Decisions

1. **History**: every commit is kept and cleaned as §5 says. Importing it as it is would publish what §5 lists for
   good, since cleaning is impossible after the push; one initial commit would lose the history this design
   preserves. `background.md` §17 compares products with their sources, as `docs/comparison.md` does here, and
   stays as it is.
2. **When**: before `v1.1.0`. The import touches no file of the outbox build, so it cannot delay that release, and
   fewer changes accumulate in two places. The positioning waits for the inbox's own first release.
3. **Command line**: `tandem-inbox-cli` stays a binary of its own. The two command lines speak to different APIs
   with separate versions, and one binary would tie `tandem-cli` 1.0 to a younger contract.
4. **Plugin marketplace**: one for the repository, named `tandem`, listing the inbox's skill and later the
   outbox's. The name is part of the command users type, and the repository holds one marketplace file.
5. **User guide**: a Read the Docs project of its own. One guide would have to follow two version numbers, and each
   release line would freeze the other's pages.

## 12. Links to the former repository

`alirux/tandem-inbox` appears on 105 lines in 45 files, the 40 lines of the Go module path included. The rest:

| Where | Files |
|---|---|
| `site-section/` (45 lines) | `inbox/index.html`, `inbox/how-it-works/index.html`, the problem index and the eight problem pages |
| `guide/` (8) | `admin-api.md`, `adoption.md`, `cli.md`, `performance.md` |
| `docs/` (7) | `LLD-cli.md`, `decisions.md`, `tandem-proposals.md` |
| Build and packaging | `build.gradle.kts` (4), `apps/tandem-inbox-admin-server/Dockerfile` (image source label), `plugins/tandem-inbox/.claude-plugin/plugin.json` |
| `README.md` | The marketplace command |

Links to files need `inbox/` in the path as well as the new repository. The address
`tandem-inbox.readthedocs.io` (121 lines in 17 files, all but 18 of them under `plugins/`) stays valid with a
project of that name. The image name `ghcr.io/alirux/tandem-inbox-admin-server` does not change.
`tandem-proposals.md` stays as a historical record, marked as such: each proposal still wanted becomes a change here.
