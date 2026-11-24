# site-section

The Tandem Inbox section of Tandem's site (`tandem.codingful.com`), prepared here and not built or
deployed from here. Tandem's repository is in its release candidate and is not modified from this one
([docs/HLD-documentation.md §3](../docs/HLD-documentation.md#3-site)); the section is copied into Tandem's
`site/` once it leaves the release candidate, as proposed in
[docs/tandem-proposals.md §4](../docs/tandem-proposals.md#4-a-tandem-inbox-section-on-the-site).

The files follow the format of Tandem's `site/`: hand written static HTML on its `assets/style.css`, its top
bar and its footer, no framework. The one script is the animated panel, a self-contained custom element
like Tandem's `assets/message-flow.js`. The section cites, it does not re-document: every
explanation is a link to the user guide on Read the Docs, to the README or to the design.

## Layout and where each file goes

| Here | In Tandem's `site/` | What it is |
|---|---|---|
| `inbox/index.html` | `inbox/index.html` | The shop window: the problem, one number per aggregate, the price, what you get, the install snippet, links to the README, the guide and the performance page. |
| `inbox/how-it-works/index.html` | `inbox/how-it-works/index.html` | The whole chain animated, the consumer side of it on one static diagram, and what the diagram hides. |
| `assets/inbox-flow.js` | `assets/inbox-flow.js` | `<tandem-inbox-flow>`: the animated panel, producer to consumer, with the failures a reader can trigger (a duplicate, transient and permanent errors in the relay, a poison event in the consumer) and the operator's answers. Shadow DOM, its own markup, styles and behaviour; reads the site's palette through the custom properties of `style.css`, with fallbacks. |
| `assets/inbox-flow.svg` | `assets/inbox-flow.svg` | The diagram: record in, conditional write on the mark, handler, commit, offset commit; the duplicate branch skips the handler. Drawn on the dark palette of the site. |

The pages use root relative links (`/assets/style.css`, `/assets/logo.png`, `/assets/inbox-flow.svg`,
`/assets/inbox-flow.js`), so
they only render from the root of Tandem's site, which is where they are meant to go. Their top bar is
Tandem's with one extra link, *Inbox*; the same link goes into the top bar of Tandem's own pages (see the
proposal). To preview them before the copy, put the four files in a copy of Tandem's `site/` and serve it
as `site/README.md` there describes.

## Keeping it current

- The version in the install snippet of `inbox/index.html` is the release it describes; change it with
  each release, in the same step as the version of the skill ([docs/release-checklist.md](../docs/release-checklist.md)).
- The performance link points at the guide's page; when the results exist, Tandem's performance page can
  carry the two projects together ([docs/HLD-benchmark.md §4](../docs/HLD-benchmark.md#4-targets-and-results)).
- No dash as sentence punctuation in the copy, as everywhere in this repository.
