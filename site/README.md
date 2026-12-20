# site/ — tandem.codingful.com

The project's landing page and the dereferenceable **problem-type pages** for the Admin API.

Hand-written HTML and one stylesheet: no framework, no generator, no build dependency beyond
`bash` and `cp`. That is deliberate — the page is a shop window, not a documentation portal, and a
toolchain here would be a second thing to maintain for no reader benefit.

## Layout

| Path | What it is |
|---|---|
| `index.html` | The landing page. |
| `how-it-works/index.html` | Standalone page for `<tandem-message-flow>` — the animated diagram plus the "what the picture is hiding" explanation, linked from the topbar and the landing page. |
| `problems/index.html` | Index of every RFC 9457 problem type the Admin API returns. |
| `problems/<slug>/index.html` | One page per problem type — the `type` URI resolves here. |
| `privacy/index.html` | Privacy notice — linked from every page's footer. |
| `404.html` | Served by GitHub Pages for unknown paths. |
| `assets/style.css` | The whole stylesheet. Palette taken from the brand SVGs in `docs/`. |
| `assets/message-flow.js` | `<tandem-message-flow>` — the animated "how a message moves" panel, as a self-contained custom element. Shadow DOM, so it carries its own markup/CSS/behaviour; drop the tag in and include the script, nothing else. Reads the page's palette through the same custom properties `style.css` sets on `:root` (falls back to hardcoded values if a host page doesn't define them). |
| `CNAME` | The custom domain. Removing it moves the site to `alirux.github.io/tandem`. |
| `build.sh` | Assembles `site/_build` (gitignored) — copies this directory, then the images. |

**The images are not in here.** `build.sh` copies them from `docs/`, where the README already
references them, so a redrawn diagram updates both places at once instead of drifting.

## Preview locally

```bash
./site/build.sh && python3 -m http.server -d site/_build 8000
```

Then open <http://localhost:8000>. Serving `_build` (rather than opening `index.html` from disk) is
what makes the clean URLs — `/problems/not-found/` — resolve the way GitHub Pages resolves them.

## Deploy

`.github/workflows/pages.yml` runs `build.sh` and deploys to GitHub Pages on every push to `main`
that touches `site/**` or one of the copied images, and on manual dispatch.

## Which version it describes

The site has no versions: it describes the last released minor, although it is deployed from `main`,
which holds the next one. Content about the next minor, redrawn images included, waits for its release;
a problem-type page does not. The rule and the steps at each minor are in
[docs/HLD-release-lines.md](../docs/HLD-release-lines.md) §6 and §7.

## The rule that keeps this from rotting

**The site cites, it does not re-document.** Feature prose, the module list, usage guides and the
design documents live in `README.md` and `docs/`; the page links to them. The one thing it owns
outright is the problem-type pages, because those URLs are part of the published API contract
(`docs/admin-api.openapi.yaml`) and have nowhere else to live.

Adding a problem type to the contract therefore means adding a page here, in the same change: a
`type` URL that 404s is a broken contract, not a missing nicety.
