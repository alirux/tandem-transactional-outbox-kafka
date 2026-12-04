# site-section

The Tandem Inbox section of Tandem's site (`tandem.codingful.com`), prepared here and not built or
deployed from here. Tandem's repository is in its release candidate and is not modified from this one
([docs/HLD-documentation.md §3](../docs/HLD-documentation.md#3-site)); the section is copied into Tandem's
`site/` once it leaves the release candidate, as proposed in
[docs/tandem-proposals.md §4](../docs/tandem-proposals.md#4-a-tandem-inbox-section-on-the-site).

The files follow the format of Tandem's `site/`: hand written static HTML on its `assets/style.css`, its top
bar and its footer, no framework. The scripts are the animated panels, self-contained custom elements
like Tandem's `assets/message-flow.js`: the 2D one with no library, the 3D one on a copy of Three.js served
from the site (no third party resource, so the privacy statement holds). The section cites, it does not re-document: every
explanation is a link to the user guide on Read the Docs, to the README or to the design.

## Layout and where each file goes

| Here | In Tandem's `site/` | What it is |
|---|---|---|
| `inbox/index.html` | `inbox/index.html` | The shop window: the problem, one number per aggregate, the price, what you get, the install snippet, links to the README, the guide and the performance page. |
| `inbox/how-it-works/index.html` | `inbox/how-it-works/index.html` | The whole chain animated, the consumer side of it on one static diagram, and what the diagram hides. |
| `assets/inbox-flow.js` | `assets/inbox-flow.js` | `<tandem-inbox-flow>`: the animated panel, producer to consumer, with the failures a reader can trigger (a duplicate, transient and permanent errors in the relay, a poison event in the consumer) and the operator's answers. Shadow DOM, its own markup, styles and behaviour; reads the site's palette through the custom properties of `style.css`, with fallbacks. |
| `assets/inbox-flow-3d.js` | `assets/inbox-flow-3d.js` | `<tandem-inbox-flow-3d>`: the same chain in three dimensions. Past the inbox each partition is a track numbered with `ce_id`s and the mark is a flag on it; the same failures and answers as the 2D panel, plus a skip to an id the producer never wrote. Loads Three.js from `assets/vendor/three/` the first time it is visible. |
| `assets/inbox-flow-views.js` | `assets/inbox-flow-views.js` | `<tandem-inbox-flow-views>`: the 2D / 3D switch over the two panels, 2D first; `#flow-3d` opens the 3D view. |
| `assets/vendor/three/` | `assets/vendor/three/` | Three.js r147, unmodified: `three.min.js`, `OrbitControls.js` (from `examples/js`) and its MIT `LICENSE`. A new release replaces the three files together; r147 is the last with the non module `OrbitControls.js`. |
| `assets/inbox-flow.svg` | `assets/inbox-flow.svg` | The diagram: record in, conditional write on the mark, handler, commit, offset commit; the duplicate branch skips the handler. Drawn on the dark palette of the site. |
| `assets/inbox-social-preview.png` | `assets/inbox-social-preview.png` | Open Graph social preview card (`1280×640`), rendered from `docs/tandem-inbox-social-preview.svg`. |

The pages use root relative links (`/assets/style.css`, `/assets/logo.png`, `/assets/inbox-flow.svg`,
`/assets/inbox-flow.js` and its siblings), so
they only render from the root of Tandem's site, which is where they are meant to go. Their top bar is
Tandem's with one extra link, *Inbox*; the same link goes into the top bar of Tandem's own pages (see the
proposal). To preview them before the copy, put the files in a copy of Tandem's `site/` and serve it
as `site/README.md` there describes. Copy `assets/` whole: the 3D panel finds Three.js next to its own script.

## Keeping it current

- The version in the install snippet of `inbox/index.html` is the release it describes; change it with
  each release, in the same step as the version of the skill ([docs/release-checklist.md](../docs/release-checklist.md)).
- The performance link points at the guide's page; when the results exist, Tandem's performance page can
  carry the two projects together ([docs/HLD-benchmark.md §4](../docs/HLD-benchmark.md#4-targets-and-results)).
- No dash as sentence punctuation in the copy, as everywhere in this repository.
