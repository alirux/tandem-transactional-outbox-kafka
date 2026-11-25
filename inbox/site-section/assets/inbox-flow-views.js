/*
 * <tandem-inbox-flow-views>: a 2D / 3D switch over the two animated panels of the chain.
 *
 * It shows one of its two slotted children at a time, 2D first. The 3D panel loads Three.js only when it
 * is first shown, so a reader who stays on 2D downloads nothing more. The fragment #flow-3d in the page's
 * address opens the 3D view directly.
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
  const CSS = `
:host {
  display: block;
  --v-rail: #82a8ff; --v-bg: var(--panel, #0d1119); --v-ink: var(--text, #ffffff); --v-muted: var(--muted, #7e8ca8);
  --v-font: var(--sans, "Helvetica Neue", Helvetica, Arial, system-ui, sans-serif);
  font-family: var(--v-font);
}
[hidden] { display: none !important; }
.bar { display: flex; flex-wrap: wrap; align-items: center; gap: 10px 16px; margin-bottom: 14px; }
.tabs { display: inline-flex; gap: 2px; padding: 3px; border: 1.5px solid var(--v-rail); border-radius: 999px; }
button { font: 600 .9rem var(--v-font); color: var(--v-ink); background: transparent; border: 0; border-radius: 999px;
  padding: 5px 20px; cursor: pointer; }
button[aria-selected="true"] { background: var(--v-rail); color: var(--v-bg); }
button:focus-visible { outline: 3px solid #4fd1c1; outline-offset: 2px; }
/* the tabs answer the pointer: a tint on hover, pressed in on click */
button { transition: background-color .12s, transform .08s; }
button[aria-selected="false"]:hover { background: color-mix(in srgb, var(--v-rail) 22%, transparent); }
button[aria-selected="true"]:hover { background: #a9c2ff; }
button:active { transform: scale(.94); background: var(--v-rail); color: var(--v-bg); transition: none; }
@media (prefers-reduced-motion: reduce) { button { transition: none; } button:active { transform: none; } }
`;
  const HTML = `<div class="bar">
  <div class="tabs" role="tablist" aria-label="View of the chain">
    <button id="t2d" role="tab" type="button" aria-selected="true" aria-controls="p2d">2D</button>
    <button id="t3d" role="tab" type="button" aria-selected="false" aria-controls="p3d" tabindex="-1">3D</button>
  </div>
</div>
<div id="p2d" role="tabpanel" aria-labelledby="t2d"><slot name="2d"></slot></div>
<div id="p3d" role="tabpanel" aria-labelledby="t3d" hidden><slot name="3d"></slot></div>`;

  class TandemInboxFlowViews extends HTMLElement {
    connectedCallback() {
      if (this.shadowRoot) return;
      const root = this.attachShadow({ mode: 'open' });
      root.innerHTML = '<style>' + CSS + '</style>' + HTML;
      const tabs = { '2d': root.getElementById('t2d'), '3d': root.getElementById('t3d') };
      const panels = { '2d': root.getElementById('p2d'), '3d': root.getElementById('p3d') };
      const show = (key, focus) => {
        for (const k of Object.keys(tabs)) {
          const on = k === key;
          tabs[k].setAttribute('aria-selected', String(on)); tabs[k].tabIndex = on ? 0 : -1; panels[k].hidden = !on;
        }
        if (focus) tabs[key].focus();
      };
      tabs['2d'].addEventListener('click', () => show('2d'));
      tabs['3d'].addEventListener('click', () => show('3d'));
      root.querySelector('.tabs').addEventListener('keydown', e => {
        if (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight') return;
        e.preventDefault(); show(tabs['2d'].getAttribute('aria-selected') === 'true' ? '3d' : '2d', true);
      });
      if (location.hash === '#flow-3d') show('3d');
    }
  }

  if (!customElements.get('tandem-inbox-flow-views')) customElements.define('tandem-inbox-flow-views', TandemInboxFlowViews);
})();
