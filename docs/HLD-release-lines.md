# Tandem: Release Lines and Branches

**Version:** 0.1  
**Status:** Accepted  
**Companion to:** [HLD.md](HLD.md) §1.4; [HLD-api-stability.md](HLD-api-stability.md);
[AGENTS.md](../AGENTS.md#releases) (how each group is released)

This note decides how the components of this repository are versioned, what `main` is, when a
maintenance branch exists, and how the user guide and the site follow the versions.

---

## 1. Model

Trunk-based development with release branches, and versions that are independent per release group.

A **release group** is a set of modules that share one version and one tag prefix. Groups are
independent of each other.

| Group | Tag | Maintenance branch |
|---|---|---|
| Library (the modules of `tandem-bom`) | `v1.1.0` | `1.1.x` |
| `tandem-rabbitmq` | `rabbitmq-v1.0.0` | `rabbitmq-1.0.x` |
| `tandem-relay` | `relay-v0.2.0` | `relay-0.2.x` |
| `tandem-cli` | `cli-v1.0.0` | `cli-1.0.x` |
| Go write-side SDK (`sdks/go/`) | `sdks/go/v0.1.0` | `sdk-go-0.1.x` |
| Inbox (the modules of `tandem-inbox-bom`, and the `tandem-inbox-admin-server` image) | `inbox-v1.0.0` | `inbox-1.0.x` |
| `tandem-inbox-cli` | `inbox-cli-v1.0.0` | `inbox-cli-1.0.x` |

One version for the whole repository would release everything for a fix to one component; one version
per module would leave users to find which versions of `tandem-core` and `tandem-jdbc` work together.

## 2. `main`

- `main` is the development line of every group: it holds the next release of each, so also code not
  released yet, and is always green. Unfinished work stays on a short-lived branch.
- A group uses another group only as released, by published version (`tandemFloor` of
  `tandem-rabbitmq`, `tandemPin` of `tandem-relay`). Any group can therefore be released from `main`
  while another is halfway through its next version.

## 3. Tags and maintenance branches

- Minors and majors are tagged on `main`.
- Patches are tagged on the maintenance branch of their line, or on `main` while it holds nothing of
  that group beyond the fix.
- The library's maintenance branch is created at each minor, because it also carries that line's guide
  (§5). Another group's is created only when a patch needs it.
- A release candidate and its final are tagged on the same commit, with no branch.
- "Latest" on GitHub is the highest final version of the library, whatever was tagged last.

## 4. Fixes to a released line

- A fix lands on `main` first, then goes to the maintenance branch with `git cherry-pick -x`.
- Only the latest minor gets fixes ([SECURITY.md](../.github/SECURITY.md)).
- A patch never changes the database schema: a changeset on a maintenance branch would collide with
  those on `main`.

## 5. The user guide

The guide has one version per library minor, like the Javadoc. Read the Docs serves each maintenance
branch under its name (`/1.0.x/`) and `main` as `/latest/`. The default is the last released minor, and
one redirect sends the page URLs without a version to it, so a link without a version always opens the
guide of the current release.

- On `main`, what a minor adds is marked **Since 1.1** in the guide and in the READMEs, and `@since 1.1`
  in the Javadoc of a new public type or member. A changed default or behaviour states the new one and
  since when; the old one stays in the older guide.
- The guide of a maintenance branch is frozen. It takes corrections for its line and, while that line is
  the latest, what a release of another group changes for its users (`relay-image.md`, `rabbitmq.md`,
  `cli.md`).

## 6. The site

`tandem.codingful.com` has no versions: it always describes the last released minor and links to the
guide for the rest. It is deployed from `main`, so a correction goes online as soon as it is merged.

- What a minor adds to the site waits in a pull request of its own, merged once that minor is on Maven
  Central. The site carries no **Since 1.1** marks.
- The same holds for the images the site copies from `docs/` (`site/build.sh`): a chart redrawn with the
  results of the next minor is part of that pull request, because changing it on `main` publishes it.
- A problem-type page is the exception: it goes online with the contract change that adds the type, so
  its URL already resolves when the minor is released.
- So are the pages under `sdks/`, and the `go-import` tag of the home page: `go get` resolves a module through
  them, so they go online before its first tag
  ([LLD-go-sdk](write-side-sdks/LLD-go-sdk.md) §2.2).
- The quickstart's `git clone` and the link to the README name the maintenance branch of the last
  released minor, since `main` holds code not released yet.

Deploying from the maintenance branch was rejected: every correction and every problem-type page would
need a cherry-pick, and the branch to deploy from would change at each minor.

## 7. After a library minor is tagged

1. Create the maintenance branch from the tag. On it, point the guide's links to the repository at the
   branch (`/blob/main/` and `/tree/main/` in `guide/` and `mkdocs.yml`, and `edit_uri`), name the line
   in `site_name`, and replace the notice at the top of `guide/index.md`. Push it.
2. On Read the Docs, activate the branch and wait for its build. Then make it the default version and
   point the redirect (`/*` to `/1.0.x/:splat`, type Exact) at it.
3. On `main`, move `site_name` and the notices of `README.md` and `guide/index.md` to the next minor.
4. Once the release is on Maven Central, update the site (§6): point the quickstart's `git clone` and the
   README link of `site/index.html` at the new maintenance branch, and merge what was waiting for the
   minor.

## 8. Adding a release group

A new group has its own tag prefix, version variable, release workflow and compatibility baseline, and
depends on the others only as released. Its tags must not match another group's workflow trigger, and no
other workflow may publish its modules. A group with a guide of its own versions it separately.
