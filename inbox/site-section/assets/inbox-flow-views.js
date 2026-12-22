/*
 * <tandem-inbox-flow-views>: a 2D / 3D switch over the two animated panels of the chain.
 *
 * It shows one of its two slotted children at a time, 3D first, 2D on a phone. Where the 3D view cannot
 * start (no WebGL, or Three.js not loaded) it opens the 2D one by itself. The fragments #flow-2d and #flow-3d
 * in the page's address choose the view. Three.js is downloaded only when the 3D view is shown.
 *
 * The switch sits on the row of the panel's own controls: each panel offers a slot named "switch" there,
 * and the switch moves into the panel being shown.
 *
 * Usage:
 *   <script src="/assets/inbox-flow.js" defer></script>
 *   <script src="/assets/inbox-flow-3d.js" defer></script>
 *   <script src="/assets/inbox-flow-views.js" defer></script>
 *   ...
 *   <tandem-inbox-flow-views>
 *     <tandem-inbox-flow slot="2d"></tandem-inbox-flow>
 *     <tandem-inbox-flow-3d slot="3d"></tandem-inbox-flow-3d>
 *   </tandem-inbox-flow-views>
 */
(function () {
  const CSS = `[hidden] { display: none !important; }`;
  const SWITCH_CSS = `
:host {
  display: inline-block;
  --v-rail: #82a8ff; --v-bg: var(--panel, #0d1119); --v-ink: var(--text, #ffffff);
  --v-font: var(--sans, "Helvetica Neue", Helvetica, Arial, system-ui, sans-serif);
}
.tabs { display: inline-flex; gap: 0; padding: 0; border: 1.5px solid var(--v-rail); border-radius: 999px; }
button { font: 500 .9rem var(--v-font); color: var(--v-ink); background: transparent; border: 0; border-radius: 999px;
  padding: 6px 16px; cursor: pointer; }
button[aria-selected="true"] { background: var(--v-rail); color: var(--v-bg); }
button:focus-visible { outline: 3px solid #4fd1c1; outline-offset: 2px; }
/* the tabs answer the pointer: a tint on hover, pressed in on click */
button { transition: background-color .12s, transform .08s; }
button[aria-selected="false"]:hover { background: color-mix(in srgb, var(--v-rail) 22%, transparent); }
button[aria-selected="true"]:hover { background: #a9c2ff; }
button:active { transform: scale(.94); background: var(--v-rail); color: var(--v-bg); transition: none; }
@media (prefers-reduced-motion: reduce) { button { transition: none; } button:active { transform: none; } }
`;
  const SWITCH_HTML = `<div class="tabs" role="tablist" aria-label="View of the chain">
  <button id="t2d" role="tab" type="button" aria-selected="true">2D</button>
  <button id="t3d" role="tab" type="button" aria-selected="false" tabindex="-1">3D</button>
</div>`;
  const HTML = `<div id="p2d" role="tabpanel" aria-label="2D view"><slot name="2d"></slot></div>
<div id="p3d" role="tabpanel" aria-label="3D view" hidden><slot name="3d"></slot></div>`;

  class TandemInboxFlowViews extends HTMLElement {
    connectedCallback() {
      if (this.shadowRoot) return;
      const root = this.attachShadow({ mode: 'open' });
      root.innerHTML = '<style>' + CSS + '</style>' + HTML;
      const sw = document.createElement('span'); sw.slot = 'switch';
      const bar = sw.attachShadow({ mode: 'open' });
      bar.innerHTML = '<style>' + SWITCH_CSS + '</style>' + SWITCH_HTML;
      const tabs = { '2d': bar.getElementById('t2d'), '3d': bar.getElementById('t3d') };
      const panels = { '2d': root.getElementById('p2d'), '3d': root.getElementById('p3d') };
      const show = (key, focus) => {
        for (const k of Object.keys(tabs)) {
          const on = k === key;
          tabs[k].setAttribute('aria-selected', String(on)); tabs[k].tabIndex = on ? 0 : -1; panels[k].hidden = !on;
        }
        this.querySelector(`:scope > [slot="${key}"]`).append(sw);
        if (focus) tabs[key].focus(); // moving the switch dropped the focus
      };
      let chosen = false; // by the reader, who then sees why the 3D view did not start
      tabs['2d'].addEventListener('click', () => { chosen = true; show('2d', true); });
      tabs['3d'].addEventListener('click', () => { chosen = true; show('3d', true); });
      bar.querySelector('.tabs').addEventListener('keydown', e => {
        if (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight') return;
        e.preventDefault(); chosen = true; show(tabs['2d'].getAttribute('aria-selected') === 'true' ? '3d' : '2d', true);
      });
      this.querySelector(':scope > [slot="3d"]').addEventListener('unavailable', () => { if (!chosen) show('2d'); });
      // on a phone the 3D scene is too small to read, so 2D opens there
      const narrow = matchMedia('(max-width: 720px)').matches;
      show(location.hash === '#flow-3d' ? '3d' : location.hash === '#flow-2d' || narrow ? '2d' : '3d');
    }
  }

  if (!customElements.get('tandem-inbox-flow-views')) customElements.define('tandem-inbox-flow-views', TandemInboxFlowViews);
})();
