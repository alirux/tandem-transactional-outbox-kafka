# site/ — tandem.codingful.com

The project's site, one product from the outbox to the inbox, and the dereferenceable **problem-type
pages** of the two Admin APIs.

Hand-written HTML and one stylesheet: no framework, no generator, no build dependency beyond
`bash` and `cp`. That is deliberate — the page is a shop window, not a documentation portal, and a
toolchain here would be a second thing to maintain for no reader benefit.

## Layout

| Path | What it is |
|---|---|
| `index.html` | The landing page: the whole chain, the outbox as step 1, the inbox as step 2. |
| `outbox/index.html` | The outbox's page: the problem, what you get, operating it, install. |
| `performance/index.html` | The measured results of both sides, in short: the detail stays in the two guides and in the raw runs. |
| `how-it-works/index.html` | The whole chain animated in 3D or 2D (`<tandem-inbox-flow-views>`, from `inbox/site-section/`), then each side in detail: `<tandem-message-flow>` for the outbox, a static diagram for the inbox. |
| `problems/index.html` | Index of every RFC 9457 problem type the outbox's Admin API returns. |
| `problems/<slug>/index.html` | One page per problem type — the `type` URI resolves here. |
| `sdks/go/index.html`, `sdks/go/tandem/index.html` | The Go SDK's module and package. `go get` reads the `go-import` tag of these two pages and of `index.html`, which must be the same in all three (`tools/check-go-import.sh`, run by CI). |
| `privacy/index.html` | Privacy notice — linked from every page's footer. |
| `404.html` | Served by GitHub Pages for unknown paths. |
| `assets/style.css` | The whole stylesheet. Palette taken from the brand SVGs in `docs/`. |
| `assets/message-flow.js` | `<tandem-message-flow>` — the animated "how a message moves" panel, as a self-contained custom element. Shadow DOM, so it carries its own markup/CSS/behaviour; drop the tag in and include the script, nothing else. Reads the page's palette through the same custom properties `style.css` sets on `:root` (falls back to hardcoded values if a host page doesn't define them). |
| `assets/copy.js` | The "Copy" button on the code examples marked `<pre class="copy">`. |
| `assets/architecture-vertical.svg` | The architecture drawn from top to bottom, for a phone; a wide screen shows `docs/tandem-architecture.svg`. A change to one goes into the other. |
| `CNAME` | The custom domain. Removing it moves the site to `alirux.github.io/tandem`. |
| `build.sh` | Assembles `site/_build` (gitignored) — copies this directory, the images, then the inbox's pages. |

**The images are not in here.** `build.sh` copies them from `docs/`, where the README already
references them, so a redrawn diagram updates both places at once instead of drifting. Two come from the
inbox (`inbox/docs/tandem-flow.svg`, `inbox/guide/assets/benchmark/overhead.svg`), recoloured for the dark
page at copy time. The logo of the Go SDK comes from `sdks/go/docs/`.

**Nor are the inbox's pages.** `/inbox/`, its problem pages and the animated panels live in
[`inbox/site-section/`](../inbox/site-section/README.md), next to the contract they document.

**Every page has the same top bar and the same footer**, the problem pages and the 404 included: a change to
one is a change to all of them, here and in `inbox/site-section/`. In the bar, `aria-current="page"` marks the
page itself and `aria-current="true"` the part of the site it belongs to.

## Preview locally

```bash
./site/build.sh && python3 -m http.server -d site/_build 8000
```

Then open <http://localhost:8000>. Serving `_build` (rather than opening `index.html` from disk) is
what makes the clean URLs — `/problems/not-found/` — resolve the way GitHub Pages resolves them.

## Deploy

`.github/workflows/pages.yml` runs `build.sh` and deploys to GitHub Pages on every push to `main`
that touches `site/**`, `inbox/site-section/**` or one of the copied images, and on manual dispatch.

## Which version it describes

The site has no versions: it describes the last released minor, although it is deployed from `main`,
which holds the next one. Content about the next minor, redrawn images included, waits for its release;
a problem-type page and the pages under `sdks/` do not. The rule and the steps at each minor are in
[docs/HLD-release-lines.md](../docs/HLD-release-lines.md) §6 and §7.

## The rule that keeps this from rotting

**The site cites, it does not re-document.** Feature prose, the module list, usage guides and the
design documents live in `README.md` and `docs/`; the page links to them. The one thing it owns
outright is the problem-type pages, because those URLs are part of the published API contract
(`docs/admin-api.openapi.yaml`) and have nowhere else to live.

Adding a problem type to the contract therefore means adding a page here, in the same change: a
`type` URL that 404s is a broken contract, not a missing nicety. The pages under `sdks/` stay reachable for
the same reason: without them `go get` cannot resolve a version the module proxy does not hold yet.
