# site-section

The inbox's part of Tandem's site (`tandem.codingful.com`): its page under `/inbox/`, its problem pages and the
animated panels of the site's "How it works". It lives here, next to the Admin API contract whose problem pages it
holds, and `site/build.sh`, at the root of the repository, copies it into the site
([HLD-monorepo §8](../../docs/HLD-monorepo.md#8-documentation-and-site)).

The files follow the format of Tandem's `site/`: hand written static HTML on its `assets/style.css`, its top
bar and its footer, no framework. The scripts are the animated panels, self-contained custom elements
like Tandem's `assets/message-flow.js`: the 2D one with no library, the 3D one on a copy of Three.js served
from the site (no third party resource, so the privacy statement holds). The section cites, it does not re-document: every
explanation is a link to the user guide on Read the Docs, to the README or to the design.

## Layout

Each file keeps its path on the site.

| File | What it is |
|---|---|
| `inbox/index.html` | The shop window: the problem, one number per aggregate, the price, operating it, what you get, the install snippet, links to the README, the guide and the performance page. |
| `inbox/problems/` | One page for each problem type of the Admin API contract, where its `type` URL leads. |
| `assets/inbox-flow.js` | `<tandem-inbox-flow>`: the animated panel, producer to consumer, with the failures a reader can trigger (a duplicate, transient and permanent errors in the relay, a poison event in the consumer) and the operator's answers. Shadow DOM, its own markup, styles and behaviour; reads the site's palette through the custom properties of `style.css`, with fallbacks. |
| `assets/inbox-flow-3d.js` | `<tandem-inbox-flow-3d>`: the same chain in three dimensions. Past the inbox each partition is a track numbered with `ce_id`s and the mark is a flag on it; the same failures and answers as the 2D panel, plus a test message the handler accepts, with an id the producer never wrote. Loads Three.js from `assets/vendor/three/` the first time it is visible. |
| `assets/inbox-flow-views.js` | `<tandem-inbox-flow-views>`: the 2D / 3D switch over the two panels, 3D first, 2D on a phone and where WebGL is missing; `#flow-2d` and `#flow-3d` choose the view. |
| `assets/vendor/three/` | Three.js r147, unmodified: `three.min.js`, `OrbitControls.js` (from `examples/js`) and its MIT `LICENSE`. A new release replaces the three files together; r147 is the last with the non module `OrbitControls.js`. |
| `assets/chain-vertical.svg` | The chain of the home drawn from top to bottom, for a phone; on a wide screen the home shows `docs/tandem-flow.svg`. A change to one goes into the other. |
| `assets/inbox-cli-marks-watch.png` | The dashboard of `tandem-inbox-cli marks summary --watch`, from the Spring example's live mode (`run.sh --live`) a minute after `poison`. |
| `assets/inbox-flow.svg` | The diagram: record in, conditional write on the mark, handler, commit, offset commit; the duplicate branch skips the handler. Drawn on the dark palette of the site. |
| `assets/inbox-social-preview.png` | Open Graph social preview card (`1280×640`), rendered from `docs/tandem-inbox-social-preview.svg`. |

The pages use root relative links (`/assets/style.css`, `/assets/logo.png`, `/assets/inbox-flow.svg`,
`/assets/inbox-flow.js` and its siblings), so
they only render from the root of the site. Their top bar is the site's. The 3D panel finds Three.js next to its own
script, so `assets/` is copied whole.

To preview the section, from the root of the repository:

```bash
./site/build.sh
python3 -m http.server -d site/_build 8000   # then open http://localhost:8000/inbox/
```

## Keeping it current

- The version in the install snippet of `inbox/index.html` is the release it describes; change it with
  each release, in the same step as the version of the skill ([docs/release-checklist.md](../docs/release-checklist.md)).
- The site's performance page (`site/performance/index.html`) carries the inbox's figures too: a new campaign
  updates the guide's page first, then that one ([docs/HLD-benchmark.md §4](../docs/HLD-benchmark.md#4-targets-and-results)).
- No dash as sentence punctuation in the copy, as everywhere in this repository.
