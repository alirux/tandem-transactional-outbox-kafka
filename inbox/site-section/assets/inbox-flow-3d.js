/*
 * <tandem-inbox-flow-3d>: Tandem's whole chain in three dimensions, the companion of <tandem-inbox-flow>.
 *
 * Same chain, same failures and same operator's answers as the 2D panel: a duplicate published again by
 * the relay, transient errors and a permanent one in the relay, a poison event in the consumer, replay,
 * discard and marks skip; plus a human error, a test message the handler accepts, with an id the producer
 * never wrote. Past Tandem Inbox each partition becomes a track numbered with ce_ids and the flag on it is
 * the mark of its aggregate: an
 * event that lands past the flag is applied and moves it, one that lands at or behind it is a duplicate.
 *
 * Self-contained custom element: markup, styles and behaviour live in a shadow root, and it reads the
 * site's palette through the custom properties of assets/style.css, with fallbacks. Three.js comes from
 * the site itself (assets/vendor/three/, next to this file) and is loaded only when the element is first
 * visible, so a page that keeps it in a hidden tab pays nothing for it.
 *
 * Usage:
 *   <script src="/assets/inbox-flow-3d.js" defer></script>
 *   ...
 *   <tandem-inbox-flow-3d></tandem-inbox-flow-3d>
 */
(function () {
  const SELF = document.currentScript && document.currentScript.src;
  const VENDOR = new URL('vendor/three/', SELF || new URL('/assets/', location.href));
  let threeReady = null;
  function loadThree() {
    if (threeReady) return threeReady;
    const load = src => new Promise((resolve, reject) => {
      const s = document.createElement('script');
      s.src = String(src); s.onload = resolve; s.onerror = () => reject(new Error('cannot load ' + src));
      document.head.appendChild(s);
    });
    threeReady = (window.THREE ? Promise.resolve() : load(new URL('three.min.js', VENDOR)))
      .then(() => window.THREE.OrbitControls ? null : load(new URL('OrbitControls.js', VENDOR)));
    threeReady.catch(() => { threeReady = null; });
    return threeReady;
  }

  const CSS = `
:host {
  display: block;
  --f-bg: var(--panel, #0d1119); --f-petal: #1b2540; --f-petal-2: var(--panel-raised, #161c28);
  --f-rail: #82a8ff; --f-ink: var(--text, #ffffff); --f-muted: var(--muted, #7e8ca8); --f-line: var(--border, #212b3b);
  --f-a1: #a590ff; --f-a2: #4fd1c1; --f-a3: #f2a65a; --f-ok: #5fd39a; --f-bad: #ff8a80; --f-hold: #f2d15a;
  --f-app-fill: #252b22; --f-app-stroke: #a7b694;
  --f-font-display: var(--sans, "Helvetica Neue", Helvetica, Arial, system-ui, sans-serif);
  --f-font-body: var(--sans, "Helvetica Neue", Helvetica, Arial, system-ui, sans-serif);
  --f-font-mono: var(--mono, Menlo, "DejaVu Sans Mono", "SF Mono", Consolas, monospace);
  color: var(--f-ink); font-family: var(--f-font-body); font-size: 16px; line-height: 1.5; color-scheme: dark;
}
* { box-sizing: border-box; }
[hidden] { display: none !important; }
.wrap { display: flex; flex-direction: column; gap: 22px; padding: 22px; background: var(--f-bg);
  border: 1px solid var(--f-line); border-radius: 14px; }
@media (max-width: 560px) { .wrap { padding: 14px; } }
code { font-family: var(--f-font-mono); font-size: .9em; color: var(--f-ink); }
.note { margin: 0; font-size: .75rem; color: var(--f-muted); }
.note b { color: var(--f-ink); }
.controls { display: flex; flex-direction: column; gap: 14px; }
.view { display: flex; flex-direction: column; gap: 10px; }
.simbar { display: flex; flex-wrap: wrap; gap: 14px; align-items: center; }
.simbar .sep { flex: 1 1 auto; }
.simbar ::slotted(*) { margin-left: auto; }
.controls { container-type: inline-size; }
.cards { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 14px; }
@container (max-width: 820px) { .cards { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
@container (max-width: 480px) { .cards { grid-template-columns: minmax(0, 1fr); } }
.card { display: flex; flex-direction: column; gap: 8px; padding: 12px; border: 1px solid var(--f-line); border-radius: 12px; background: var(--f-petal-2); min-width: 0; }
.card h3 { margin: 0; font-family: var(--f-font-display); font-size: .98rem; color: var(--f-rail); }
.card .hint { margin: 0; font-size: .82rem; color: var(--f-muted); line-height: 1.4; }
.card .acts, .card .ops { display: flex; flex-wrap: wrap; gap: 6px; }
.card .ops { margin-top: auto; padding-top: 8px; border-top: 1px dashed var(--f-line); }
.card .ops-l { width: 100%; font-size: .72rem; font-weight: 600; text-transform: uppercase; letter-spacing: .06em; color: var(--f-muted); }
.card button { flex: 1 1 auto; padding: 5px 10px; font-size: .82rem; }
.card select { width: 100%; padding: 5px 10px; font-size: .82rem; }
.card .field { width: 100%; display: flex; flex-direction: column; align-items: stretch; gap: 4px; font-size: .8rem; color: var(--f-muted); }
button, select { font: 500 .9rem var(--f-font-body); color: var(--f-ink); background: var(--f-petal-2); border: 1.5px solid var(--f-rail);
  border-radius: 999px; padding: 6px 16px; cursor: pointer; }
button.primary, button[aria-pressed="true"] { background: var(--f-rail); color: var(--f-bg); }
button.op { background: transparent; border-style: dashed; }
button:disabled { opacity: .45; cursor: not-allowed; }
button:focus-visible, select:focus-visible { outline: 3px solid var(--f-a2); outline-offset: 2px; }
.simbar label { display: flex; gap: 8px; align-items: center; color: var(--f-muted); font-size: .9rem; }
.stage { position: relative; aspect-ratio: 12 / 5; border-top: 2px solid var(--f-rail); border-bottom: 2px solid var(--f-rail); overflow: hidden; }
@media (max-width: 720px) { .stage { aspect-ratio: 1 / 1; } }
.stage canvas { display: block; width: 100%; height: 100%; touch-action: pan-y; }
.stage canvas.fresh { animation: fresh .6s ease-out; }
@keyframes fresh { from { opacity: 0; } }
@media (prefers-reduced-motion: reduce) { .stage canvas.fresh { animation: none; } }
.stage .msg { position: absolute; inset: 0; margin: 0; display: grid; place-items: center; padding: 24px; color: var(--f-muted); text-align: center; font-size: .9rem; }
.stage .camhint { position: absolute; left: 10px; bottom: 10px; margin: 0; padding: 6px 10px; border-radius: 8px; max-width: calc(100% - 20px);
  background: rgba(8, 10, 15, .82); color: var(--f-muted); font-size: .8rem; pointer-events: none; }
.legend { display: flex; flex-wrap: wrap; gap: 18px; font-size: .85rem; color: var(--f-muted); }
.legend span { display: inline-flex; align-items: center; gap: 6px; }
.ring { width: 12px; height: 12px; border-radius: 50%; border: 1.5px dotted var(--f-a2); background: color-mix(in srgb, var(--f-a2) 25%, transparent); display: inline-block; }
.dot { width: 12px; height: 12px; border-radius: 50%; background: var(--f-muted); display: inline-block; }
.legend .ico { width: 16px; height: 16px; flex: none; }
.legend .ico + .ico { margin-left: -4px; }
.gem { width: 11px; height: 11px; background: var(--f-a1); border: 1.5px solid var(--f-bad); transform: rotate(45deg); display: inline-block; margin: 0 2px; }
.flag { width: 12px; height: 15px; border-left: 2px solid var(--f-ink); position: relative; display: inline-block; }
.flag::after { content: ""; position: absolute; left: 0; top: 0; border-left: 10px solid var(--f-a2); border-top: 4px solid transparent; border-bottom: 4px solid transparent; }
.sq { width: 14px; height: 12px; border-radius: 3px; display: inline-block; border: 1.5px solid; }
.sq.app { background: var(--f-app-fill); border-color: var(--f-app-stroke); border-style: dashed; }
.sq.tandem { background: var(--f-petal); border-color: var(--f-rail); }
.sq.held { background: color-mix(in srgb, var(--f-hold) 35%, transparent); border-color: var(--f-hold); }
.sq.down { background: color-mix(in srgb, var(--f-bad) 35%, transparent); border-color: var(--f-bad); }
.panels { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 1fr); gap: 28px; }
@media (max-width: 760px) { .panels { grid-template-columns: minmax(0, 1fr); } }
.panel h2 { font-family: var(--f-font-display); font-size: 1.05rem; margin: 0 0 10px; color: var(--f-rail);
  text-transform: uppercase; letter-spacing: .06em; }
.stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(105px, 1fr)); gap: 12px; margin-bottom: 20px; }
.stat { border-left: 3px solid var(--f-rail); padding-left: 10px; }
.stat b { display: block; font-family: var(--f-font-display); font-size: 1.6rem; font-variant-numeric: tabular-nums; }
.stat span { font-size: .8rem; color: var(--f-muted); }
.tablewrap { overflow-x: auto; }
table { width: 100%; border-collapse: collapse; font-size: .9rem; font-variant-numeric: tabular-nums; }
th { text-align: left; font-weight: 600; color: var(--f-muted); font-size: .78rem; text-transform: uppercase; letter-spacing: .05em;
  border-bottom: 1.5px solid var(--f-rail); padding: 6px 8px 6px 0; }
td { border-bottom: 1px solid var(--f-line); padding: 7px 8px 7px 0; }
td.mark { font-family: var(--f-font-mono); font-weight: 600; }
td.mark.wrong { color: var(--f-bad); }
.sw { display: inline-block; width: 10px; height: 10px; border-radius: 50%; margin-right: 6px; vertical-align: 0; }
.log { list-style: none; margin: 0; padding: 0; font-size: .86rem; display: flex; flex-direction: column; }
.log li { padding: 6px 0; border-bottom: 1px solid var(--f-line); display: grid; grid-template-columns: 4.2em minmax(0, 1fr); gap: 8px; }
.log .k { font-family: var(--f-font-mono); font-weight: 600; }
.log .ok { color: var(--f-ok); } .log .bad { color: var(--f-bad); } .log .n { color: var(--f-muted); }
.n { color: var(--f-muted); } .ok { color: var(--f-ok); } .bad { color: var(--f-bad); }
/* every button answers the pointer: a tint on hover, pressed in on click */
button, select { transition: background-color .12s, border-color .12s, transform .08s; }
button:not(:disabled):hover, select:hover { background-color: color-mix(in srgb, var(--f-rail) 22%, var(--f-petal-2)); border-color: #a9c2ff; }
button.primary:not(:disabled):hover, button[aria-pressed="true"]:not(:disabled):hover { background-color: #a9c2ff; }
button:not(:disabled):active { transform: scale(.94); background-color: var(--f-rail); color: var(--f-bg); transition: none; }
button.primary:not(:disabled):active, button[aria-pressed="true"]:not(:disabled):active { background-color: #e3ebff; }
/* a click lights the button up and sends a ring out, long enough to be seen after a quick click */
button.hit { animation: hit .5s ease-out; }
button.primary.hit, button[aria-pressed="true"].hit { animation-name: hit-full; }
@keyframes hit { 0%, 30% { background-color: var(--f-rail); color: var(--f-bg); box-shadow: 0 0 0 0 color-mix(in srgb, var(--f-rail) 70%, transparent); }
  100% { box-shadow: 0 0 0 12px transparent; } }
@keyframes hit-full { 0%, 30% { background-color: #e3ebff; box-shadow: 0 0 0 0 color-mix(in srgb, var(--f-rail) 70%, transparent); }
  100% { box-shadow: 0 0 0 12px transparent; } }
@media (prefers-reduced-motion: reduce) { button, select { transition: none; } button:not(:disabled):active { transform: none; }
  @keyframes hit { 0%, 60% { background-color: var(--f-rail); color: var(--f-bg); } }
  @keyframes hit-full { 0%, 60% { background-color: #e3ebff; } } }
`;

  const HTML = `<div class="wrap">
  <div class="view">
    <div class="simbar">
      <button id="play" class="primary" type="button">Pause</button>
      <label for="speed">Speed
        <select id="speed">
          <option value="0.5">Slow</option>
          <option value="1" selected>Normal</option>
          <option value="2">Fast</option>
        </select>
      </label>
      <button id="restart" class="op" type="button">Restart</button>
      <span class="sep"></span>
      <button id="resetView" type="button" hidden>Reset the view</button>
      <button id="cam" type="button" aria-pressed="false">Orbit, pan and zoom</button>
      <slot name="switch"></slot>
    </div>
    <div class="stage" id="stage">
      <p class="msg" id="msg">Loading the 3D view</p>
      <p class="camhint" id="camHint" hidden>Drag to orbit · right drag, Shift and drag or the arrow keys to pan · scroll to zoom · on a phone, two fingers pan and pinch</p>
    </div>
  </div>

  <div class="controls">
    <div class="cards">
      <section class="card">
        <h3>Duplicate, foreign message</h3>
        <p class="hint">The relay sends an event twice. Worse, a test message with a wrong id raises the mark.</p>
        <div class="acts"><button id="dup" type="button">Publish an event again</button></div>
        <div class="ops">
          <span class="ops-l">Someone, by mistake</span>
          <button id="mistake" class="op" type="button" title="A message for order-7 with an id the producer never wrote, which the handler accepts: every later event of order-7 falls below the mark">Send a test message, id 9000</button>
        </div>
      </section>
      <section class="card">
        <h3>Relay: Kafka out of reach</h3>
        <p class="hint">A new leader only delays the event. A long cut uses up 10 attempts: then FAILED, until a Replay.</p>
        <div class="acts">
          <button id="leader" type="button">Change a leader</button>
          <button id="net" type="button">Cut the network</button>
        </div>
      </section>
      <section class="card">
        <h3>Relay: poison row</h3>
        <p class="hint">It cannot be encoded: FAILED at once.</p>
        <div class="acts"><button id="rpoison" type="button">Send a poison row</button></div>
        <div class="ops">
          <span class="ops-l">Operator</span>
          <button id="rreplay" class="op" type="button" disabled>Replay</button>
          <button id="rdiscard" class="op" type="button" disabled>Discard</button>
        </div>
      </section>
      <section class="card">
        <h3>Consumer: poison event</h3>
        <p class="hint">The handler can never apply it.</p>
        <div class="acts">
          <button id="poison" type="button">Send a poison event</button>
          <label class="field" for="policy">After an error
            <select id="policy">
              <option value="retry" selected>retry without limit</option>
              <option value="recoverer">skip after 3 attempts</option>
            </select>
          </label>
        </div>
        <div class="ops">
          <span class="ops-l">Operator</span>
          <button id="skip" class="op" type="button" disabled>Marks skip</button>
        </div>
      </section>
    </div>
  </div>

  <div class="legend">
    <span><span class="sq app"></span>your application</span>
    <span><span class="sq tandem"></span>Tandem</span>
    <span><span class="dot" style="background:var(--f-a1)"></span>order-12 (P0)</span>
    <span><span class="dot" style="background:var(--f-a2)"></span>order-7 (P1)</span>
    <span><span class="dot" style="background:var(--f-a3)"></span>order-131 (P2)</span>
    <span><span class="ring"></span>event published again by the relay (see through)</span>
    <span><span class="gem"></span>event the encoder cannot encode</span>
    <span><svg class="ico" viewBox="0 0 20 20" aria-hidden="true"><g stroke="var(--f-bad)" stroke-width="2" stroke-linecap="round"><path d="M10 1.5v3M10 15.5v3M1.5 10h3M15.5 10h3M4 4l2.1 2.1M13.9 13.9L16 16M16 4l-2.1 2.1M6.1 13.9L4 16"/></g><circle cx="10" cy="10" r="5.2" fill="#16181f" stroke="var(--f-bad)" stroke-width="1.5"/></svg><svg class="ico" viewBox="0 0 20 20" aria-hidden="true"><path fill="var(--f-bad)" fill-rule="evenodd" d="M10 2a7 7 0 0 0-7 7c0 2.3 1.1 4 2.8 5V17a1 1 0 0 0 1 1h6.4a1 1 0 0 0 1-1v-3c1.7-1 2.8-2.7 2.8-5a7 7 0 0 0-7-7zM7 7.4a1.9 2.1 0 1 0 0 4.2 1.9 2.1 0 0 0 0-4.2zm6 0a1.9 2.1 0 1 0 0 4.2 1.9 2.1 0 0 0 0-4.2zM10 11.6l-1.2 2h2.4z"/></svg>poison pill in the consumer, a mine with a skull (×N = attempts)</span>
    <span><span class="flag"></span>mark of the aggregate</span>
    <span><span class="sq held"></span>partition held by a failed event</span>
    <span><span class="sq down"></span>partition without a leader, or out of the relay's reach</span>
  </div>

  <div class="panels">
    <section class="panel">
      <h2>State</h2>
      <div class="stats">
        <div class="stat"><b id="sOut">0</b><span>outbox rows</span></div>
        <div class="stat"><b id="sPub">0</b><span>records on Kafka</span></div>
        <div class="stat"><b id="sApp">0</b><span>applied</span></div>
        <div class="stat"><b id="sDup">0</b><span>dropped duplicates</span></div>
        <div class="stat"><b id="sViol">0</b><span>ordering violations</span></div>
        <div class="stat"><b id="sRetry">0</b><span>failed sends retried</span></div>
        <div class="stat"><b id="sFail">0</b><span>FAILED rows in the relay</span></div>
        <div class="stat"><b id="sSkip">0</b><span>events skipped by the inbox</span></div>
        <div class="stat"><b id="sInv">0</b><span>invoices</span></div>
      </div>
      <div class="tablewrap">
        <table>
          <thead><tr><th>Aggregate</th><th>Partition</th><th>Mark (last ce_id)</th><th>Last outcome</th></tr></thead>
          <tbody id="marks"></tbody>
        </table>
      </div>
    </section>
    <section class="panel">
      <h2>Inbox log</h2>
      <ul id="log" class="log"></ul>
    </section>
  </div>
  <p class="note">A simplified simulation: times are shortened.</p>
</div>`;

  function start(root, host) {
    const THREE = window.THREE, V = THREE.Vector3;
    const $ = id => root.getElementById(id);
    const stageEl = $('stage');

    // ---------- palette: the custom properties of the host, as the 2D panel ----------
    const cs = getComputedStyle(host);
    const tok = (name, fb) => (cs.getPropertyValue(name) || '').trim() || fb;
    const P = {
      bg: tok('--f-bg', '#0d1119'), petal: tok('--f-petal', '#1b2540'), rail: tok('--f-rail', '#82a8ff'),
      ink: tok('--f-ink', '#ffffff'), muted: tok('--f-muted', '#7e8ca8'), line: tok('--f-line', '#212b3b'),
      a: [tok('--f-a1', '#a590ff'), tok('--f-a2', '#4fd1c1'), tok('--f-a3', '#f2a65a')],
      ok: tok('--f-ok', '#5fd39a'), bad: tok('--f-bad', '#ff8a80'), hold: tok('--f-hold', '#f2d15a'),
      appFill: tok('--f-app-fill', '#252b22'), app: tok('--f-app-stroke', '#a7b694'),
      sans: tok('--f-font-body', 'Helvetica, Arial, sans-serif'), mono: tok('--f-font-mono', 'Menlo, monospace'),
    };
    const col = s => { try { return new THREE.Color(s); } catch (e) { return new THREE.Color('#888888'); } };
    const C = {
      bg: col(P.bg), floor: col(P.bg).lerp(col(P.petal), 0.18), grid: col(P.line), grid2: col(P.bg).lerp(col(P.line), 0.5),
      petal: col(P.petal), rail: col(P.rail), ok: col(P.ok), bad: col(P.bad), hold: col(P.hold), appFill: col(P.appFill),
      app: col(P.app), grey: col(P.muted).multiplyScalar(0.6), steel: col(P.rail).multiplyScalar(0.55),
      ahead: col(P.petal).lerp(col(P.rail), 0.28), done: col(P.bg).lerp(col(P.petal), 0.8), a: P.a.map(col), ink: col(P.ink),
    };

    // ---------- layout of the scene ----------
    const X = { prod: -13, outb: -9.4, relay: -6, t0: -3.4, t1: 3.2, gate: 5 };
    const S = 1.1, TLEN = 26, NSLEEP = 26, Z0 = 4.6, FAR_Z = Z0 - TLEN, VISIBLE_Q = 8, LANE_V = 2.6, HEAD = X.t1 - 0.1;
    const BILL = new V(19.5, 0.8, 0), TRAY = new V(6.6, 0.06, -8.2), DLT = new V(6.6, 0.06, -12.4);
    const PARK = p => new V(X.relay - 1.0 + p * 1.0, 0.35, 2.6), DUP_WAIT = new V(X.relay + 0.4, 2.6, -1.4);
    const MAX_TRIES = 10;
    const reduceMotion = window.matchMedia && matchMedia('(prefers-reduced-motion: reduce)').matches;
    const lanes = [
      { p: 0, tx: 9, name: 'order-12', z: -3.6, mark0: 1038 },
      { p: 1, tx: 12.1, name: 'order-7', z: 0, mark0: 1040 },
      { p: 2, tx: 15.2, name: 'order-131', z: 3.6, mark0: 1039 },
    ];
    lanes.forEach(L => { L.css = P.a[L.p]; L.color = C.a[L.p]; });

    // ---------- renderer ----------
    let renderer;
    try { renderer = new THREE.WebGLRenderer({ antialias: true }); }
    catch (e) { $('msg').textContent = 'The 3D view needs WebGL, which this browser does not offer. The 2D view shows the same chain.'; host.dispatchEvent(new Event('unavailable')); return; }
    $('msg').hidden = true;
    renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
    const canvas = renderer.domElement;
    canvas.setAttribute('role', 'img');
    canvas.setAttribute('aria-label', 'Animated flow in three dimensions: the order service writes events to its outbox, Tandem relay publishes them to three Kafka partitions, and past Tandem Inbox each partition becomes a track numbered with ce_ids. A flag on each track is the mark of its aggregate: an event landing past the flag is applied and moves it, one landing at or behind it is dropped as a duplicate. The state table and the inbox log below carry the same information as text.');
    stageEl.insertBefore(canvas, stageEl.firstChild);

    const scene = new THREE.Scene();
    scene.background = C.bg.clone();
    scene.fog = new THREE.Fog(C.bg.clone(), 40, 90);
    const camera = new THREE.PerspectiveCamera(36, 2, 0.1, 400);
    scene.add(new THREE.HemisphereLight(0xc8d6ff, 0x0b1020, 0.85));
    const sun = new THREE.DirectionalLight(0xffffff, 0.75); sun.position.set(6, 14, 10); scene.add(sun);
    const floor = new THREE.Mesh(new THREE.PlaneGeometry(400, 300), new THREE.MeshStandardMaterial({ color: C.floor, roughness: 1 }));
    floor.rotation.x = -Math.PI / 2; floor.position.z = -60; scene.add(floor);
    const grid = new THREE.GridHelper(160, 160, C.grid, C.grid2); grid.position.set(0, 0.002, -20); scene.add(grid);

    // ---------- helpers ----------
    const std = (color, extra) => new THREE.MeshStandardMaterial(Object.assign({ color, roughness: 0.7, metalness: 0.05 }, extra || {}));
    function outline(mesh, color, dashed, thr) {
      const g = new THREE.EdgesGeometry(mesh.geometry, thr || 1);
      const m = dashed ? new THREE.LineDashedMaterial({ color, dashSize: 0.22, gapSize: 0.14 }) : new THREE.LineBasicMaterial({ color });
      const l = new THREE.LineSegments(g, m); if (dashed) l.computeLineDistances(); mesh.add(l); return l;
    }
    const LFONT = { mono: `600 44px ${P.mono}`, sans: `700 46px ${P.sans}`, sub: `400 38px ${P.sans}` };
    function rr(ctx, x, y, w, h, r) {
      ctx.beginPath(); ctx.moveTo(x + r, y); ctx.lineTo(x + w - r, y); ctx.quadraticCurveTo(x + w, y, x + w, y + r);
      ctx.lineTo(x + w, y + h - r); ctx.quadraticCurveTo(x + w, y + h, x + w - r, y + h); ctx.lineTo(x + r, y + h);
      ctx.quadraticCurveTo(x, y + h, x, y + h - r); ctx.lineTo(x, y + r); ctx.quadraticCurveTo(x, y, x + r, y); ctx.closePath();
    }
    const norm = l => (Array.isArray(l) ? l : [l]).map(x => typeof x === 'string' ? { t: x } : x);
    function label(lines, o) {
      o = Object.assign({ h: 0.4, bg: false }, o || {});
      const cv = document.createElement('canvas');
      const mat = new THREE.SpriteMaterial({ transparent: true, depthTest: false, depthWrite: false, fog: false });
      const s = new THREE.Sprite(mat); s.renderOrder = 20;
      s.userData = { cv, o, mat, set: l => drawLabel(s, l) };
      drawLabel(s, lines); return s;
    }
    function drawLabel(s, lines) {
      const { cv, o, mat } = s.userData; const L = norm(lines); const ctx = cv.getContext('2d');
      const lh = 58, pad = o.bg ? 20 : 6; let w = 0;
      L.forEach(l => { ctx.font = LFONT[l.f || 'mono']; w = Math.max(w, ctx.measureText(l.t).width); });
      const W = Math.ceil(w + pad * 2), Hh = Math.ceil(lh * L.length + pad * 2);
      const resized = cv.width !== W || cv.height !== Hh; cv.width = W; cv.height = Hh;
      if (o.bg) {
        ctx.fillStyle = 'rgba(8,10,15,.84)'; rr(ctx, 0, 0, W, Hh, 18); ctx.fill();
        if (o.border) { ctx.strokeStyle = o.border; ctx.lineWidth = 3; rr(ctx, 1.5, 1.5, W - 3, Hh - 3, 17); ctx.stroke(); }
      }
      ctx.textBaseline = 'middle'; ctx.textAlign = 'center';
      L.forEach((l, i) => { ctx.font = LFONT[l.f || 'mono']; ctx.fillStyle = l.c || P.ink; ctx.fillText(l.t, W / 2, pad + lh * i + lh / 2); });
      if (!mat.map || resized) {
        if (mat.map) mat.map.dispose();
        mat.map = new THREE.CanvasTexture(cv); mat.map.minFilter = THREE.LinearFilter; mat.map.generateMipmaps = false; mat.needsUpdate = true;
      } else mat.map.needsUpdate = true;
      const u = o.h / lh; s.scale.set(W * u, Hh * u, 1);
    }
    function place(obj, x, y, z) { obj.position.set(x, y, z); scene.add(obj); return obj; }
    // numbers painted on the ground beside the sleepers, one texture per id, cached
    const numCache = new Map();
    function numTex(id) {
      let t = numCache.get(id); if (t) return t;
      const cv = document.createElement('canvas'); cv.width = 192; cv.height = 72;
      const ctx = cv.getContext('2d'); ctx.font = `600 50px ${P.mono}`;
      ctx.fillStyle = '#ffffff'; ctx.textAlign = 'center'; ctx.textBaseline = 'middle'; ctx.fillText(String(id), 96, 38);
      t = new THREE.CanvasTexture(cv); t.anisotropy = 4; numCache.set(id, t);
      if (numCache.size > 400) { const k = numCache.keys().next().value; numCache.get(k).dispose(); numCache.delete(k); }
      return t;
    }

    // ---------- the producer's side ----------
    const prod = new THREE.Mesh(new THREE.BoxGeometry(2.4, 1.6, 2.4), std(C.appFill, { roughness: 0.85 }));
    outline(prod, C.app, true); place(prod, X.prod, 0.8, 0);
    place(label([{ t: 'Order service', f: 'sans' }, { t: 'producer, @Transactional', f: 'sub', c: P.muted }]), X.prod, 2.35, 0);
    const db = new THREE.Mesh(new THREE.CylinderGeometry(1.1, 1.1, 0.5, 40), std(C.appFill, { roughness: 0.85 }));
    outline(db, C.app, true, 30); place(db, X.outb, 0.25, 0);
    place(label([{ t: 'Producer DB', f: 'sans' }, { t: 'one transaction: orders row + tandem_outbox row', f: 'sub', c: P.muted }], { h: 0.32 }), X.outb, 0.45, 2.2);
    const relay = new THREE.Mesh(new THREE.TorusGeometry(0.95, 0.09, 12, 48), std(C.rail, { emissive: C.rail, emissiveIntensity: 0.35 }));
    relay.rotation.y = Math.PI / 2; place(relay, X.relay, 1.2, 0);
    place(new THREE.Mesh(new THREE.CylinderGeometry(0.05, 0.05, 0.25, 8), std(C.rail)), X.relay, 0.125, 0);
    place(label([{ t: 'Tandem relay', f: 'sans' }, { t: 'reads the outbox, sends CloudEvents', f: 'sub', c: P.muted }]), X.relay, 2.7, 0);
    place(label([{ t: 'rows waiting for a retry, or FAILED', f: 'sub', c: P.muted }], { h: 0.3 }), X.relay, 0.25, 3.5);
    const relayText = place(label(' ', { h: 0.3, bg: true }), X.relay, 3.55, 0); relayText.visible = false;
    let relayFlash = 0, relayBad = false;

    const tubeLen = X.t1 - X.t0 + 1.0, tubeX = (X.t0 + X.t1) / 2 + 0.1;
    place(label([{ t: 'Kafka, topic orders', f: 'sans' }, { t: 'key = ce_subject (aggregate)', f: 'sub', c: P.muted }]), tubeX, 3.0, -3.6);
    place(label([{ t: 'at-least-once delivery: the same event can arrive twice', f: 'sub', c: P.muted }], { h: 0.36 }), tubeX, 0.3, 5.4);
    const gateFrame = new THREE.Mesh(new THREE.BoxGeometry(0.14, 2.3, 10.4), std(C.rail, { transparent: true, opacity: 0.07, depthWrite: false }));
    outline(gateFrame, C.rail); place(gateFrame, X.gate, 1.15, 0);
    place(label([{ t: 'Tandem Inbox', f: 'sans' }, { t: 'ce_id > mark ?', c: P.rail }], { h: 0.42 }), X.gate, 2.7, -5.9);

    // ---------- the consumer's side ----------
    place(label([{ t: 'tandem_inbox_mark', c: P.rail }, { t: 'one transaction: effect + mark', f: 'sub', c: P.muted }], { h: 0.36 }), 12.1, 3.6, -9);
    const bill = new THREE.Mesh(new THREE.BoxGeometry(2.4, 1.6, 2.4), std(C.appFill, { roughness: 0.85, emissive: C.ok, emissiveIntensity: 0 }));
    outline(bill, C.app, true); place(bill, BILL.x, BILL.y, BILL.z);
    const billLabel = place(label(' ', { h: 0.4 }), BILL.x, 2.4, BILL.z);
    let billFlash = 0;
    function bin(at, title, sub) {
      const m = new THREE.Mesh(new THREE.BoxGeometry(3.9, 0.12, 1.3), std(C.petal));
      outline(m, C.bad, true); place(m, at.x, at.y, at.z);
      place(label(sub ? [{ t: title, f: 'sub', c: P.bad }, { t: sub, f: 'sub', c: P.muted }] : [{ t: title, f: 'sub', c: P.bad }], { h: 0.34 }), at.x, 0.5, at.z - 1.2);
      return { at, items: [] };
    }
    const tray = bin(TRAY, 'dropped by the inbox'), dlt = bin(DLT, 'orders.DLT', 'only with InboxSkipRecoverer');

    const SLEEPER = new THREE.BoxGeometry(1.5, 0.06, 0.24), NUMG = new THREE.PlaneGeometry(0.95, 0.36);
    const RAILG = new THREE.BoxGeometry(0.07, 0.07, TLEN / 6);
    const POLE = new THREE.CylinderGeometry(0.045, 0.045, 2.1, 8);
    const CLOTH = (() => { const s = new THREE.Shape(); s.moveTo(0, 0); s.lineTo(0.95, -0.3); s.lineTo(0, -0.6); s.lineTo(0, 0); return new THREE.ShapeGeometry(s); })();

    const PLATE_X = X.t0 + 0.7;
    lanes.forEach(L => {
      const tubeMat = std(C.rail, { transparent: true, opacity: 0.14, side: THREE.DoubleSide, depthWrite: false, emissive: C.rail, emissiveIntensity: 0.15 });
      const tube = new THREE.Mesh(new THREE.CylinderGeometry(0.46, 0.46, tubeLen, 28, 1, true), tubeMat);
      tube.rotation.z = Math.PI / 2; place(tube, tubeX, 1, L.z);
      [tubeX - tubeLen / 2, tubeX + tubeLen / 2].forEach(x => {
        const rim = new THREE.Mesh(new THREE.TorusGeometry(0.46, 0.035, 8, 40), std(C.rail)); rim.rotation.y = Math.PI / 2; place(rim, x, 1, L.z);
      });
      L.tubeMat = tubeMat;
      // the partition's name plate, hung under the tube: the events' numbers are above, so it never reads as one
      L.laneLabel = place(label(' ', { h: 0.31, bg: true, border: L.css }), PLATE_X, 0.1, L.z);
      place(new THREE.Mesh(new THREE.CylinderGeometry(0.03, 0.03, 0.4, 6), std(L.color)), PLATE_X, 0.45, L.z);
      L.lagLabel = place(label(' ', { h: 0.3, bg: true, border: P.hold }), X.t0 - 0.6, 1.75, L.z + 0.3); L.lagLabel.visible = false;

      const ring = new THREE.Mesh(new THREE.TorusGeometry(0.52, 0.06, 10, 40), std(C.rail, { emissive: C.rail, emissiveIntensity: 0.3 }));
      ring.rotation.y = Math.PI / 2; place(ring, X.gate, 1, L.z); L.ring = ring;
      L.sayLabel = place(label(' ', { h: 0.3, bg: true }), X.gate, 1.9, L.z + 0.5); L.sayLabel.visible = false;

      // the track: rails that fade out, a pool of sleepers that slides under the numbers
      for (let j = 0; j < 6; j++) [-0.55, 0.55].forEach(dx => place(new THREE.Mesh(RAILG, std(C.steel, { metalness: 0.4, roughness: 0.4, transparent: true, opacity: Math.min(1, 1.6 - j / 3.6), depthWrite: false })), L.tx + dx, 0.1, Z0 - TLEN / 12 - j * TLEN / 6));
      L.sleepers = []; L.nums = [];
      for (let k = 0; k < NSLEEP; k++) {
        L.sleepers.push(place(new THREE.Mesh(SLEEPER, std(C.ahead, { transparent: true, emissive: C.rail, emissiveIntensity: 0.12 })), L.tx, 0.03, 0));
        const m = new THREE.Mesh(NUMG, new THREE.MeshBasicMaterial({ transparent: true, depthWrite: false, color: 0xffffff }));
        m.rotation.x = -Math.PI / 2; m.renderOrder = 1; L.nums.push(place(m, L.tx + 1.3, 0.012, 0));
      }
      // the flag: the mark of the aggregate
      const flag = new THREE.Group();
      const pole = new THREE.Mesh(POLE, std(C.ink)); pole.position.y = 1.05; flag.add(pole);
      const cloth = new THREE.Mesh(CLOTH, std(L.color, { emissive: L.color, emissiveIntensity: 0.45, side: THREE.DoubleSide }));
      cloth.position.set(0, 2.08, 0); flag.add(cloth);
      L.flagLabel = label(' ', { h: 0.3, bg: true, border: L.css }); L.flagLabel.position.set(0, 2.75, 0); flag.add(L.flagLabel);
      L.flag = place(flag, L.tx - 0.95, 0, Z0);
      L.farLabel = place(label(' ', { h: 0.5, bg: true, border: P.bad }), L.tx, 1.6, FAR_Z - 1.5); L.farLabel.visible = false;
    });

    // ---------- state ----------
    let sim, seq, nOut, nPub, nApp, nDup, nViol, nRetry, nFailed, nSkip, nDlt, invoices, warm = true;
    let nextSpawn, relayFreeAt, lastSpawn, mistakeDone, netDown = false;
    let speed = 1, running = !reduceMotion;
    const tokens = new Set(), outbox = [], relayQueue = [], asked = [], published = [];
    const rblocked = [null, null, null], downUntil = [0, 0, 0], lastDown = [false, false, false];
    // the outbox shows as many rows as fit under the top of the stage; the rest are counted
    const STACK = 5, outLabel = place(label(' ', { h: 0.34, bg: true, border: P.hold }), X.outb, 0.95 + STACK * 0.62 + 0.35, 0); outLabel.visible = false;
    let outMore = 0;
    const SPHERE = new THREE.SphereGeometry(0.3, 24, 16), GEM = new THREE.OctahedronGeometry(0.36, 0);
    const SPIKE = new THREE.ConeGeometry(0.07, 0.22, 6), UP = new V(0, 1, 0), MINE = 1.15;
    const SPIKE_DIRS = (() => {
      const a = new THREE.IcosahedronGeometry(1, 0).attributes.position, m = new Map();
      for (let i = 0; i < a.count; i++) { const v = new V(a.getX(i), a.getY(i), a.getZ(i)).normalize(); m.set(v.toArray().map(x => x.toFixed(3)).join(), v); }
      return [...m.values()];
    })();
    const SKULL = (() => {
      const cv = document.createElement('canvas'); cv.width = cv.height = 128; const c = cv.getContext('2d');
      c.fillStyle = P.bad; c.beginPath(); c.arc(64, 52, 38, 0, Math.PI * 2); c.fill(); rr(c, 40, 66, 48, 36, 8); c.fill();
      c.globalCompositeOperation = 'destination-out';
      [[48, 54], [80, 54]].forEach(([x, y]) => { c.beginPath(); c.ellipse(x, y, 11, 13, 0, 0, Math.PI * 2); c.fill(); });
      c.beginPath(); c.moveTo(64, 68); c.lineTo(57, 81); c.lineTo(71, 81); c.closePath(); c.fill();
      [50, 61, 72].forEach(x => c.fillRect(x, 89, 5, 14));
      const t = new THREE.CanvasTexture(cv); t.minFilter = THREE.LinearFilter; return t;
    })();
    const FOREIGN_ID = 9000;   // the id of the test message, which the producer never wrote
    const isDown = p => netDown || sim < downUntil[p];
    const recoverer = () => $('policy').value === 'recoverer';
    const set = (id, v) => { $(id).textContent = v; };

    const trackZ = (L, id) => Z0 - 0.6 - (id - L.origin) * S;
    const landing = (L, id) => new V(L.tx, 0.36, Math.max(FAR_Z - 1.5, Math.min(Z0 - 0.3, trackZ(L, id))));
    // L.mark is the row in tandem_inbox_mark, written with the decision; L.shown is the flag, which waits for the landing
    function setMark(L, m, later) { L.mark = m; if (!later) L.shown = m; flagText(L); renderMarks(); }
    function flagText(L) {
      L.flagLabel.userData.set([{ t: 'mark ' + L.shown, c: L.shown >= FOREIGN_ID ? P.bad : P.ink }]);
      L.farLabel.userData.set([{ t: `${L.name}: mark ${L.shown}`, c: P.bad }, { t: 'far beyond the end of the track', f: 'sub', c: P.muted }]);
    }
    function laneStatus(L) {
      const held = L.held && !L.held.done, down = isDown(L.p);
      const second = down ? { t: netDown ? 'unreachable' : 'no leader', c: P.bad }
        : held ? { t: `held by ${L.held.id}`, c: P.hold }
        : { t: `log end ${L.logEnd}` + (L.committed != null ? `, commit ${L.committed}` : ''), c: P.muted };
      L.laneLabel.userData.set([{ t: `Partition P${L.p}: ${L.name}`, f: 'sans', c: P.ink }, second]);
      const c = down ? C.bad : held ? C.hold : C.rail;
      L.tubeMat.color.copy(c); L.tubeMat.emissive.copy(c); L.tubeMat.opacity = down || held ? 0.3 : 0.14;
    }
    function say(L, text, color) { L.sayLabel.userData.set([{ t: text, c: color }]); L.sayUntil = sim + 1.9; L.sayLabel.visible = true; L.sayLabel.material.opacity = 1; }
    function relaySay(text, bad) { relayText.userData.set([{ t: text, c: bad ? P.bad : P.ink }]); relayText.visible = true; relayText.userData.until = sim + 2.2; relayText.material.opacity = 1; }
    function pulse(L, color) { L.ringFlash = 1; L.ringColor = color; }
    function hit(L, id, ok) { L.hit = { id, ok, until: sim + 0.6 }; }

    function log(k, cls, html) {
      if (warm) return;
      const li = document.createElement('li');
      li.innerHTML = `<span class="k">${k}</span><span class="${cls}">${html}</span>`;
      const ul = $('log'); ul.prepend(li);
      while (ul.children.length > 10) ul.lastChild.remove();
    }
    function renderMarks() {
      $('marks').innerHTML = lanes.map(L => `<tr><td><span class="sw" style="background:${L.css}"></span><code>${L.name}</code></td><td>P${L.p}</td>` +
        `<td class="mark${L.mark >= FOREIGN_ID ? ' wrong' : ''}">${L.mark}</td><td>${L.last || '<span class="n">none</span>'}</td></tr>`).join('');
    }
    function stats() {
      set('sOut', nOut); set('sPub', nPub); set('sApp', nApp); set('sDup', nDup); set('sViol', nViol); set('sRetry', nRetry);
      set('sFail', nFailed); set('sSkip', nSkip); set('sInv', invoices);
      billLabel.userData.set([{ t: 'Billing consumer', f: 'sans' }, { t: 'invoices ' + invoices, c: P.ok }]);
    }
    function updateButtons() {
      const failed = rblocked.some(t => t && t.state === 'failed');
      $('rreplay').disabled = !failed; $('rdiscard').disabled = !failed;
      $('skip').disabled = !lanes.some(L => L.held && !L.held.skipped && !L.held.done);
      $('dup').disabled = !published.length || netDown; $('leader').disabled = netDown; $('mistake').disabled = mistakeDone;
      $('net').textContent = netDown ? 'Restore the network' : 'Cut the network';
    }

    // ---------- tokens ----------
    function makeToken(L, id, kind) {
      const g = new THREE.Group();
      const dup = kind === 'dup', poison = kind === 'inbox', gem = kind === 'relay';
      const mat = poison ? std(0x16181f, { emissive: C.bad, emissiveIntensity: 0.55, metalness: 0.6, roughness: 0.3 })
        : gem ? std(L.color, { emissive: C.bad, emissiveIntensity: 0.25, roughness: 0.4, flatShading: true })
        : std(L.color, { emissive: L.color, emissiveIntensity: 0.25, roughness: 0.35, transparent: dup, opacity: dup ? 0.28 : 1 });
      const body = new THREE.Mesh(gem ? GEM : SPHERE, mat); g.add(body);
      const t = { L, id, g, body, steps: [], i: 0, mode: 'steps', attempts: 0, tries: 0, dup, poison, relayPoison: gem, target: new V(), mats: [mat] };
      if (dup) { const w = new THREE.Mesh(SPHERE, new THREE.MeshBasicMaterial({ color: L.color, wireframe: true })); g.add(w); t.mats.push(w.material); }
      if (gem) { const w = new THREE.Mesh(GEM, new THREE.MeshBasicMaterial({ color: C.bad, wireframe: true })); w.scale.setScalar(1.04); g.add(w); t.mats.push(w.material); t.gemWire = w; }
      if (poison) {   // a sea mine: dark, spiked, glowing red, with a skull over it
        const spikes = new THREE.Group(), sm = std(0x3a2426, { metalness: 0.7, roughness: 0.3, emissive: C.bad, emissiveIntensity: 0.55 });
        SPIKE_DIRS.forEach(d => { const c = new THREE.Mesh(SPIKE, sm); c.position.copy(d).multiplyScalar(0.36); c.quaternion.setFromUnitVectors(UP, d); spikes.add(c); });
        g.add(spikes); t.spikes = spikes; t.spikeMat = sm; t.mats.push(sm);
        body.scale.setScalar(MINE); spikes.scale.setScalar(MINE);   // larger than an event, to be seen from the whole chain's distance
        t.skull = new THREE.Sprite(new THREE.SpriteMaterial({ map: SKULL, transparent: true, depthTest: false, depthWrite: false, fog: false }));
        t.skull.scale.set(0.8, 0.8, 1); t.skull.position.y = 1.55; t.skull.renderOrder = 21; g.add(t.skull); t.mats.push(t.skull.material);
      }
      t.lab = label([{ t: String(id), c: poison || gem ? P.bad : L.css }], { h: 0.4 }); t.lab.position.y = poison ? 0.85 : 0.66; g.add(t.lab);
      scene.add(g); tokens.add(t); return t;
    }
    function relabel(t, text, bad) { t.lab.userData.set([{ t: text, c: bad ? P.bad : t.L.css }]); }
    function dispose(t) {
      scene.remove(t.g); tokens.delete(t);
      if (t.lab) { t.lab.material.map && t.lab.material.map.dispose(); t.lab.material.dispose(); }
      t.mats.forEach(m => m.dispose());
    }
    const ease = k => k < 0.5 ? 2 * k * k : 1 - Math.pow(-2 * k + 2, 2) / 2;
    function run(t, steps) { t.mode = 'steps'; t.steps = steps; t.i = 0; }
    function more(t, ...steps) { if (t.mode !== 'steps') run(t, steps); else t.steps.push(...steps); }

    function stepTok(t, dt) {
      const pos = t.g.position;
      if (t.spikes) { t.spikes.rotation.y += dt * 0.8; t.body.material.emissiveIntensity = 0.55 + 0.4 * Math.sin(sim * 6); }
      if (t.gemWire) t.g.rotation.y += dt * 0.9;
      if (t.mode === 'park') { pos.lerp(t.target, 1 - Math.exp(-dt * 6)); return; }
      if (t.mode === 'lane') { pos.x = Math.min(t.target.x, pos.x + dt * LANE_V); pos.y = 1; pos.z = t.L.z; return; }
      if (t.mode !== 'steps') return;
      const s = t.steps[t.i]; if (!s) { t.mode = 'idle'; return; }
      if (s.t0 === undefined) {
        if (s.until && !s.until(t)) return;
        s.t0 = sim; s.from = pos.clone(); s.s0 = t.g.scale.x;
        if (s.start) s.start(t);
        if (s.to && !s.live) s._to = typeof s.to === 'function' ? s.to(t) : s.to.clone();
        if (s.curve) s._c = s.curve(t);
      }
      if (s.live) s._to = s.to(t);
      const k = s.dur ? Math.min(1, (sim - s.t0) / s.dur) : 1, e = ease(k);
      if (s._to) { pos.lerpVectors(s.from, s._to, e); if (s.arc) pos.y += s.arc * 4 * e * (1 - e); }
      else if (s._c) pos.copy(s._c.getPoint(s.upto ? e * s.upto : e));
      if (s.back && s._c) pos.copy(s._c.getPoint(s.upto * (1 - e)));
      if (s.scale != null) t.g.scale.setScalar(s.s0 + (s.scale - s.s0) * e);
      if (s.fade) t.mats.forEach(m => { m.transparent = true; m.opacity = Math.min(m.opacity, 1 - e); });
      if (k >= 1) { t.i++; if (s.end) s.end(t); }
    }

    // ---------- producer and outbox ----------
    function spawn(L, kind) {
      L = L || lanes[Math.floor(Math.random() * lanes.length)];
      if (outbox.length > 200) return;
      const id = ++seq; const t = makeToken(L, id, kind);
      t.g.position.set(X.prod, 1.9, 0); t.g.scale.setScalar(0.01);
      outbox.push(t);
      run(t, [
        { dur: 0.3, scale: 1 },
        { dur: 0.8, to: tk => new V(X.outb, 0.95 + Math.min(STACK - 1, outbox.indexOf(tk)) * 0.62, 0), arc: 1.6, end: tk => { tk.mode = 'park'; tk.ready = true; nOut++; stats(); } },
      ]);
      if (kind === 'inbox') log(id, 'bad', `<code>${L.name}</code> writes an event the consumer's handler will not be able to apply`);
      if (kind === 'relay') log(id, 'bad', `<code>${L.name}</code> writes an event the relay's encoder will not be able to encode`);
    }

    // ---------- relay ----------
    // one row at a time; a row waiting for a retry, a replay or a duplicate goes before the outbox,
    // and the rows of an aggregate the relay holds (FAILED or retrying) stay in the outbox
    function relayTick() {
      if (sim < relayFreeAt) return;
      let t = relayQueue.find(x => x.wantRelay && !(x.dup && isDown(x.L.p)));
      if (t) relayQueue.splice(relayQueue.indexOf(t), 1);
      else {
        t = outbox.find(x => x.ready && !rblocked[x.L.p]);
        if (!t) return;
        outbox.splice(outbox.indexOf(t), 1);
        rblocked[t.L.p] = t;   // the head of its aggregate until it is published
      }
      t.wantRelay = false; relayFreeAt = sim + 1.0;
      run(t, [{ dur: 0.45, to: new V(X.relay, 1.2, 0) }, { dur: 0, end: attempt }]);
    }
    const laneCurve = L => t => new THREE.CatmullRomCurve3([t.g.position.clone(), new V(X.relay + 1.4, 1.1, L.z * 0.6), new V(X.t0, 1, L.z)]);
    function attempt(t) {
      const L = t.L, p = L.p;
      if (t.relayPoison) {
        relaySay(`${t.id} encoding`); relayFlash = 1; relayBad = true;
        more(t, { dur: 0.7 }, { dur: 0, end: () => markFailed(t, `the encoder cannot build the message of ${t.id} of <code>${L.name}</code>, so it never reaches Kafka. Encoding the same row again would fail the same way, so the error is permanent and the row becomes FAILED at once`) });
      } else if (isDown(p) && t.dup) {   // back to where it waits, until the partition can be written
        more(t, { dur: 0.35, to: DUP_WAIT }, { dur: 0, end: () => { t.wantRelay = true; relayQueue.push(t); } });
      } else if (netDown) {
        relaySay(`${t.id} sending`);
        more(t, { dur: 0.5, curve: laneCurve(L), upto: 0.6 }, { dur: 1.2, start: () => { L.tubeFlash = 1; } },
          { dur: 0.45, curve: () => t.steps[t.i - 2]._c, upto: 0.6, back: true }, { dur: 0, end: () => transientFail(t) });
      } else if (isDown(p)) {
        // no leader: the producer keeps the send open and tries again by itself, so the relay sees no failure
        t.state = 'sending'; relaySay(`${t.id} sending`); relabel(t, `${t.id} waiting`);
        more(t, { dur: 0.5, curve: laneCurve(L), upto: 0.6 },
          { dur: 0, until: () => netDown || !isDown(p), end: () => netDown ? transientFail(t) : publish(t, true) });
      } else publish(t);
    }
    // late: it waited for a new leader at the entrance of its partition, and goes on from there
    function publish(t, late) {
      const L = t.L, p = L.p;
      t.off = ++L.logEnd; nPub++; L.entering++;
      if (rblocked[p] === t) rblocked[p] = null;
      relaySay(`ce_id ${t.id}` + (t.dup ? ' again' : '')); relayFlash = 1; relayBad = false;
      if (late) log(t.id, 'ok', `relay: ${t.id} of <code>${L.name}</code> published as soon as P${p} has its new leader. It was late, not failed: still the first attempt`);
      else if (t.replayed || t.tries) log(t.id, 'ok', `relay: ${t.id} of <code>${L.name}</code> published ${t.replayed ? 'after the replay' : `at attempt ${t.tries + 1}`}, the events waiting in the outbox follow it in order`);
      t.tries = 0; t.replayed = false; t.state = null; relabel(t, String(t.id), t.poison);
      if (!t.dup && !t.poison) { published.push({ L, id: t.id }); if (published.length > 8) published.shift(); }
      laneStatus(L); stats(); updateButtons();
      more(t, late ? { dur: 0.45, to: new V(X.t0, 1, L.z) } : { dur: 0.9, curve: laneCurve(L) }, { dur: 0, end: tk => { L.entering--; tk.mode = 'lane'; L.queue.push(tk); } });
    }
    function transientFail(t) {
      const L = t.L, n = ++t.tries;
      if (n >= MAX_TRIES) { markFailed(t, `the send of ${t.id} of <code>${L.name}</code> timed out at attempt ${n} too. The attempts have run out and the row becomes FAILED`); return; }
      nRetry++; stats();
      t.state = 'retrying'; rblocked[L.p] = t;
      relabel(t, `${t.id} ×${n}`, true); relaySay(`${t.id} retry`, true);
      if (n === 1) log(t.id, 'bad', `relay: sending ${t.id} of <code>${L.name}</code> ended in a timeout, attempt 1 of ${MAX_TRIES}. The row goes back to PENDING and is sent again after a pause that grows. The later events of <code>${L.name}</code> wait behind it, in order`);
      const wait = Math.random() * Math.min(4, 0.25 * Math.pow(2, n));
      more(t, { dur: 0.35, to: PARK(L.p) }, { dur: wait, end: () => { t.wantRelay = true; relayQueue.push(t); } });
    }
    function markFailed(t, why) {
      const L = t.L;
      rblocked[L.p] = t; t.state = 'failed'; nFailed++; stats();
      relabel(t, `${t.id} FAILED`, true); relaySay(`${t.id} FAILED`, true);
      log(t.id, 'bad', `relay: ${why}: <code>${L.name}</code> stops in the outbox, ${netDown ? 'and stays there when the network is back, until a Replay' : 'the other aggregates go on'}`);
      updateButtons();
      more(t, { dur: 0.4, to: PARK(L.p) });
    }
    function relayReplay() {
      const failed = rblocked.filter(t => t && t.state === 'failed');
      if (!failed.length) return;
      const enc = failed.some(t => t.relayPoison);
      for (const t of failed) { t.state = 'pending'; t.tries = 0; t.relayPoison = false; t.replayed = true; relabel(t, String(t.id)); t.wantRelay = true; relayQueue.push(t); }
      const cmd = failed.length > 1 ? 'tandem-cli outbox replay-bulk --status FAILED --yes' : `tandem-cli outbox replay ${failed[0].id}`;
      const fix = enc ? 'releases the relay with the fixed encoder, then' : netDown ? 'with Kafka still out of reach,' : 'with the cause removed,';
      log(failed[0].id, 'n', `operator: ${fix} <code>${cmd}</code>. ${failed.length > 1 ? `The ${failed.length} rows go back` : 'The row goes back'} to PENDING with a new budget of attempts`);
      updateButtons();
    }
    function relayDiscard() {
      const t = rblocked.find(x => x && x.state === 'failed');
      if (!t) return;
      t.state = 'discarded'; rblocked[t.L.p] = null; relaySay(`${t.id} DISCARDED`, true);
      log(t.id, 'bad', `operator: <code>tandem-cli outbox discard ${t.id} --reason "obsolete event"</code>. <code>${t.L.name}</code> moves on, but consumers will never receive ${t.id}; the inbox does not notice, because ids have gaps anyway`);
      run(t, [{ dur: 0.7, fade: true, end: () => dispose(t) }]);
      updateButtons();
    }
    function leaderChange() {
      // a partition whose events flow, and an event for it, so the wait is there to see
      const free = lanes.filter(L => !isDown(L.p) && !(rblocked[L.p] && rblocked[L.p].state));
      const L = (free.length ? free : lanes)[Math.floor(Math.random() * (free.length || lanes.length))], p = L.p;
      downUntil[p] = sim + 6.5; asked.unshift([L]);
      log('', 'n', `Kafka: partition P${p} is choosing a new leader and takes no writes for a few seconds. The Kafka producer inside the relay waits and sends again by itself: no attempt is used, nobody has to act`);
    }
    function toggleNet() {
      netDown = !netDown; updateButtons();
      log('', netDown ? 'bad' : 'ok', netDown ? 'The relay can no longer reach Kafka: every send ends in a timeout. Ten attempts last about ten minutes with the defaults, a few seconds each here. New events wait in the outbox, and the consumer keeps reading what is already in the topic' : 'The relay reaches Kafka again.' + (rblocked.some(t => t && t.state === 'retrying') ? ' The rows still retrying go out by themselves.' : '') + (rblocked.some(t => t && t.state === 'failed') ? ' The FAILED rows have no attempts left: they wait for the operator\'s Replay.' : ''));
    }
    function republish() {
      if (!published.length) return;
      const ev = published[Math.floor(Math.random() * published.length)];
      const t = makeToken(ev.L, ev.id, 'dup');
      t.g.position.copy(DUP_WAIT); t.g.scale.setScalar(0.01);
      run(t, [{ dur: 0.3, scale: 1, end: () => { t.wantRelay = true; relayQueue.push(t); } }]);
      log(ev.id, 'n', `the relay publishes <code>${ev.L.name}</code> ${ev.id} again (it did not record the first publication)`);
    }

    // ---------- Kafka partitions and the inbox ----------
    function laneTick(L) {
      L.queue.forEach((t, i) => { const shown = i < VISIBLE_Q; t.target.set(shown ? HEAD - i * 0.8 : X.t0, 1, L.z); t.g.visible = shown; });
      // what does not fit in the tube waits in Kafka's log: the partition's lag
      const lag = Math.max(0, L.queue.length - VISIBLE_Q);
      if (lag !== L.lagN) { L.lagN = lag; L.lagLabel.visible = lag > 0; if (lag > 0) L.lagLabel.userData.set([{ t: `+${lag} more in Kafka`, c: P.hold }]); }
      const h = L.queue[0];
      if (h && !L.busy && h.g.position.x >= HEAD - 0.02) {
        L.queue.shift(); L.busy = h;
        run(h, [{ dur: 0.45, to: new V(X.gate, 1, L.z) }, { dur: 0, end: decide }]);
      }
    }
    // the offset is committed only after the transaction
    function commit(L, off) {
      L.committed = Math.max(L.committed == null ? 0 : L.committed, off); laneStatus(L);
    }

    function decide(t) {
      const L = t.L, m = L.mark;
      if (!t.foreign) L.focus = Math.max(L.focus, t.id);
      const skipped = L.skipped.has(t.id);
      if (t.id > m && !skipped) {
        if (t.poison) return fail(t);
        // the decision and the mark are one transaction: the mark is written here, at the gate
        setMark(L, t.id, true); L.applied.add(t.id);
        say(L, `${t.id} > ${m}  apply`, P.ok); pulse(L, C.ok);
        more(t,
          { dur: 0.85, live: true, to: () => landing(L, t.id), arc: 1.8, end: () => {
              L.shown = Math.max(L.shown, t.id); flagText(L); nApp++; L.busy = null; hit(L, t.id, true);
              if (L.held === t) { t.done = true; L.held = null; laneStatus(L); updateButtons(); }
              L.last = `<span class="ok">applied ${t.id}</span>`; renderMarks(); stats();
              log(t.id, t.foreign ? 'bad' : 'ok', `<code>${L.name}</code> P${L.p}@${t.off}: applied, mark ${m} → ${t.id}` + (t.foreign ? `. The handler accepted an id the producer never wrote: every later event of <code>${L.name}</code> falls below the mark until an operator resets it` : ''));
              commit(L, t.off);
            } },
          { dur: 0.35, live: true, to: () => landing(L, t.id) },
          { dur: 1.0, to: () => new V(BILL.x, 1.9, BILL.z), arc: 1.8, scale: 0.4, end: () => {
              invoices++; billFlash = 1; stats(); dispose(t);
            } });
        return;
      }
      // below the mark and never applied: not a duplicate, an ordering violation (the discard policy drops it)
      const violation = !skipped && !L.applied.has(t.id);
      say(L, skipped ? `${t.id} skipped  drop` : `${t.id} ≤ ${m}  drop`, P.bad); pulse(L, C.bad);
      const wasPoison = t.poison && L.held === t;
      more(t,
        { dur: 0.85, live: true, to: () => landing(L, t.id), arc: 1.8, end: () => {
            L.busy = null; hit(L, t.id, false);
            if (wasPoison) {
              t.done = true; L.held = null; laneStatus(L); updateButtons();
              log(t.id, 'n', `<code>${L.name}</code> P${L.p}@${t.off}: new attempt, ${t.id} is among the skipped ids, so it is refused as a duplicate. The mark stays at ${m} and P${L.p} moves on`);
            } else if (violation) {
              nViol++; L.last = `<span class="bad">violation, discarded ${t.id}</span>`;
              log(t.id, 'bad', `<code>${L.name}</code> P${L.p}@${t.off}: ${t.id} ≤ mark ${m} and never applied, ordering violation: counted, logged at ERROR and discarded`);
            } else {
              nDup++; L.last = `<span class="bad">dropped ${t.id}</span>`;
              log(t.id, 'bad', `<code>${L.name}</code> P${L.p}@${t.off}: ${t.id} ≤ mark ${m}, duplicate dropped` + (t.dup ? ' (published again by the relay)' : ''));
            }
            renderMarks(); stats(); commit(L, t.off);
          } },
        { dur: 1.0, to: () => slot(tray), arc: 2.6, scale: 0.65, end: () => settle(tray, t) });
    }

    function fail(t) {
      const L = t.L, n = ++t.attempts;
      if (n === 1) { L.held = t; laneStatus(L); updateButtons(); }
      relabel(t, `${t.id} ×${n}`, true);
      say(L, `${t.id} handler, attempt ${n}`, P.bad); pulse(L, C.bad);
      more(t, { dur: 0.8, live: true, to: () => landing(L, t.id), arc: 1.8, end: () => {
        hit(L, t.id, false); L.last = `<span class="bad">failing, attempt ${n}</span>`; renderMarks();
        log(t.id, 'bad', `<code>${L.name}</code> P${L.p}@${t.off}: the handler throws an exception (attempt ${n}), rollback: no effect and no mark`);
      } });
      if (recoverer() && n >= 3) {
        more(t, { dur: 1.1, to: () => slot(dlt), arc: 2.6, scale: 0.65, start: () => say(L, `${t.id} gives up, recoverer`, P.bad), end: () => {
          L.skipped.add(t.id); nSkip++; nDlt++; L.busy = null; t.done = true; L.held = null; laneStatus(L); updateButtons();
          L.last = `<span class="bad">skipped ${t.id}, in orders.DLT</span>`; renderMarks(); stats();
          log(t.id, 'bad', `<code>${L.name}</code>: InboxSkipRecoverer publishes to orders.DLT and records the skip of ${t.id}, the mark stays at ${L.mark}. P${L.p} moves on`);
          commit(L, t.off); settle(dlt, t);
        } });
        return;
      }
      const wait = Math.min(6.4, 0.8 * Math.pow(2, n - 1));
      const w = { dur: wait, start: () => say(L, `${t.id} retry in ${wait.toFixed(1)} s`, P.bad) };
      t.waitStep = w;
      more(t, { dur: 0.7, to: new V(X.gate, 1, L.z), arc: 1.4 }, w, { dur: 0, end: decide });
    }
    function operatorSkip() {
      const L = lanes.find(l => l.held && !l.held.skipped && !l.held.done); if (!L) return;
      const t = L.held; t.skipped = true;
      L.skipped.add(t.id); nSkip++;
      L.last = `<span class="bad">skipped ${t.id} by the operator</span>`; renderMarks(); stats(); updateButtons();
      log(t.id, 'n', `operator: <code>tandem-inbox-cli marks skip</code> of ${t.id} on <code>${L.name}</code>, recorded with reason and author. The mark stays at ${L.mark}`);
      const s = t.steps[t.i];
      if (s === t.waitStep && s.t0 !== undefined) s.dur = Math.max(0, sim - s.t0) + 0.3;
    }
    // written by hand on the topic: it passes neither the outbox nor the relay
    function humanError() {
      const L = lanes[1]; mistakeDone = true;
      const t = makeToken(L, FOREIGN_ID); t.foreign = true; relabel(t, String(FOREIGN_ID), true);
      t.g.position.set(X.t0 - 1.2, 3.4, L.z); t.g.scale.setScalar(0.01);
      log(FOREIGN_ID, 'bad', `someone sends a test message for <code>${L.name}</code> to the production topic by hand, with ${FOREIGN_ID} as its <code>ce_id</code>`);
      run(t, [{ dur: 0.5, scale: 1 },
        { dur: 0.8, to: new V(X.t0, 1, L.z) },
        // its offset is taken as it enters, behind the events the relay has already published
        { until: () => sim >= downUntil[L.p] && !L.entering, dur: 0, end: tk => {
          tk.off = ++L.logEnd; nPub++; laneStatus(L); stats(); tk.mode = 'lane'; L.queue.push(tk);
        } }]);
      updateButtons();
    }
    function slot(b) { return new V(b.at.x - 1.55 + (b.items.length % 8) * 0.44, 0.33, b.at.z); }
    function settle(b, t) {
      t.mode = 'idle'; t.mats.forEach(m => { if (m.color) m.color.copy(C.grey); if (m.emissive) m.emissiveIntensity = 0; });
      relabel(t, String(t.id)); t.lab.userData.set([{ t: String(t.id), c: P.muted }]); t.lab.scale.multiplyScalar(0.8);
      if (t.spikes) { t.skull.visible = false; t.spikes = null; }
      if (t.gemWire) { t.gemWire = null; }
      b.items.push(t);
      if (b.items.length > 8) { dispose(b.items.shift()); b.items.forEach((x, i) => x.g.position.set(b.at.x - 1.55 + i * 0.44, 0.33, b.at.z)); }
    }

    // ---------- the track under the flag ----------
    function trackTick(L, dt) {
      // the near end of the track follows the producer's ids that reach the lane, not the mark
      L.origin += (L.focus - 4 - L.origin) * (1 - Math.exp(-dt * 1.2));
      const base = Math.floor(L.origin) - 1;
      for (let k = 0; k < NSLEEP; k++) {
        const id = base + k, z = trackZ(L, id), sl = L.sleepers[k], n = L.nums[k];
        const fade = Math.max(0, Math.min(1, (z - FAR_Z) / (TLEN * 0.45)));
        sl.visible = n.visible = z <= Z0 && fade > 0; sl.position.z = n.position.z = z;
        const flash = L.hit && L.hit.id === id && sim < L.hit.until ? (L.hit.ok ? C.ok : C.bad) : null;
        const m = sl.material;
        m.color.copy(flash || (id <= L.shown ? C.done : C.ahead)); m.emissive.copy(flash || C.rail);
        m.emissiveIntensity = flash ? 0.9 : id <= L.shown ? 0 : 0.12; m.opacity = fade;
        if (n.userData.id !== id) { n.material.map = numTex(id); n.material.needsUpdate = true; n.userData.id = id; }
        n.material.color.copy(id === L.shown ? L.color : id < L.shown ? C.grey : C.ink); n.material.opacity = fade;
      }
      L.flagId += (L.shown - L.flagId) * (1 - Math.exp(-dt * 3));
      if (Math.abs(L.shown - L.flagId) < 0.01) L.flagId = L.shown;
      const fz = trackZ(L, L.flagId);
      L.flag.position.z = Math.min(Z0 - 0.2, fz);
      const far = fz < FAR_Z;
      L.farLabel.visible = far; L.flagLabel.visible = !far;
    }

    // ---------- simulation tick ----------
    function tick(dt) {
      sim += dt;
      for (const L of lanes) { const d = isDown(L.p); if (d !== lastDown[L.p]) { lastDown[L.p] = d; laneStatus(L); } }
      // an event asked for by a button leaves the producer as soon as the previous one has moved on
      if (asked.length && sim >= lastSpawn + 1.2) { spawn(...asked.shift()); lastSpawn = sim; nextSpawn = Math.max(nextSpawn, sim + 1.6); }
      if (sim >= nextSpawn) {
        spawn(); lastSpawn = sim;
        if (Math.random() < 0.14 && !netDown) republish();
        nextSpawn = sim + 1.6 + Math.random() * 1.0;
      }
      outbox.forEach((t, i) => { if (t.ready) { t.target.set(X.outb, 0.95 + Math.min(i, STACK - 1) * 0.62, 0); t.g.visible = i < STACK; } });
      const more = Math.max(0, outbox.length - STACK);
      if (more !== outMore) { outMore = more; outLabel.visible = more > 0; if (more > 0) outLabel.userData.set([{ t: `+${more} more waiting`, c: P.hold }]); }
      relayTick();
      lanes.forEach(laneTick);
      lanes.forEach(L => trackTick(L, dt));
      tokens.forEach(t => stepTok(t, dt));
      relay.rotation.x += dt * (0.6 + relayFlash * 4); relayFlash = Math.max(0, relayFlash - dt * 1.5);
      relay.material.emissive.copy(relayBad && relayFlash > 0 ? C.bad : C.rail); relay.material.emissiveIntensity = 0.35 + relayFlash * 0.8;
      if (relayText.visible && sim > relayText.userData.until) { relayText.material.opacity -= dt * 2; if (relayText.material.opacity <= 0) relayText.visible = false; }
      billFlash = Math.max(0, billFlash - dt * 1.5); bill.material.emissiveIntensity = billFlash * 0.45;
      lanes.forEach(L => {
        L.ringFlash = Math.max(0, L.ringFlash - dt * 1.2);
        L.ring.material.emissive.copy(L.ringFlash > 0 ? L.ringColor : C.rail); L.ring.material.emissiveIntensity = 0.3 + L.ringFlash * 1.2;
        L.tubeFlash = Math.max(0, (L.tubeFlash || 0) - dt * 2);
        if (L.tubeFlash > 0) { L.tubeMat.emissive.copy(C.bad); L.tubeMat.emissiveIntensity = 0.15 + L.tubeFlash; }
        else if (L.tubeMat.emissiveIntensity !== 0.15) { L.tubeMat.emissiveIntensity = 0.15; laneStatus(L); }
        if (L.sayLabel.visible && sim > L.sayUntil && !(L.held && !L.held.done)) {
          L.sayLabel.material.opacity = Math.max(0, L.sayLabel.material.opacity - dt * 2);
          if (L.sayLabel.material.opacity <= 0) L.sayLabel.visible = false;
        }
      });
    }

    // the first start warms up so the first frame already shows events in flight; a Restart by the reader starts
    // from an empty chain and fades the scene in, so the reset is visible
    function restart(warmUp) {
      [...tokens].forEach(dispose); tokens.clear();
      outbox.length = 0; relayQueue.length = 0; asked.length = 0; published.length = 0; tray.items.length = 0; dlt.items.length = 0;
      rblocked.fill(null); downUntil.fill(0); lastDown.fill(false); netDown = false;
      sim = 0; seq = 1040; nOut = nPub = nApp = nDup = nViol = nRetry = nFailed = nSkip = nDlt = invoices = 0;
      nextSpawn = 0.3; relayFreeAt = 0; lastSpawn = -1e9; mistakeDone = false;
      lanes.forEach(L => {
        L.queue = []; L.busy = null; L.held = null; L.skipped = new Set(); L.applied = new Set(); L.mark = L.shown = L.flagId = L.mark0; L.focus = L.mark0 + 1; L.origin = L.focus - 4;
        L.logEnd = 0; L.entering = 0; L.committed = null; L.last = ''; L.sayUntil = 0; L.sayLabel.visible = false; L.hit = null;
        L.lagN = 0; L.lagLabel.visible = false; L.ringFlash = 0; L.ringColor = C.rail; L.tubeFlash = 0;
        flagText(L); laneStatus(L);
      });
      $('log').innerHTML = '';
      if (warmUp) { warm = true; for (let i = 0; i < 300; i++) tick(1 / 30); warm = false; }
      else { canvas.classList.remove('fresh'); void canvas.offsetWidth; canvas.classList.add('fresh'); }
      log('', 'n', 'Simulation started: three aggregates, one partition each.');
      renderMarks(); stats(); updateButtons();
    }

    // ---------- camera: from the front right, so the tracks run away from the viewer ----------
    const TGT0 = new V(2, 0.5, -1), view = { az: 0.45, pol: 1.08, R: 30, tgt: TGT0.clone() };
    const BOX = [[X.outb, 5, 0], [-14.3, 0, -1.3], [-14.3, 0, 1.3], [-14.3, 2.8, 0], [BILL.x + 1.3, 0, BILL.z + 1.3], [BILL.x + 1.3, 1.6, BILL.z - 1.3],
      [BILL.x + 1.6, 2.8, BILL.z], [DLT.x, 0, DLT.z - 1.4], [X.gate, 3.1, -5.9], [tubeX, 0, 5.6], [X.relay, 0, 3.7], [9, 0, Z0], [15.2, 0, Z0],
      [9, 0, FAR_Z], [15.2, 0, FAR_Z], [12.1, 3.9, -9], [12.1, 2.4, FAR_Z - 1.5]].map(a => new V(...a));
    function placeCamera(R, az) {
      const { pol, tgt } = view;
      camera.position.set(tgt.x + R * Math.sin(pol) * Math.sin(az), tgt.y + R * Math.cos(pol), tgt.z + R * Math.sin(pol) * Math.cos(az));
      camera.lookAt(tgt); camera.updateMatrixWorld();
    }
    function fits(R) {
      placeCamera(R, view.az); const p = new V();
      return BOX.every(c => { p.copy(c).project(camera); return p.z < 1 && Math.abs(p.x) < 0.97 && Math.abs(p.y) < 0.95; });
    }
    // free: the reader drives the camera; moved: the reader has moved it, so it stays where they left it
    let free = false, moved = false;
    function fit() {
      const w = stageEl.clientWidth, h = stageEl.clientHeight; if (!w || !h) return;
      renderer.setSize(w, h, false); camera.aspect = w / h; camera.updateProjectionMatrix();
      const narrow = w / h < 1.2; view.az = narrow ? 0.95 : 0.45; view.pol = narrow ? 1.02 : 1.08;
      // the closest distance that fits the whole chain, then the aim moved to the middle of what is drawn,
      // a few times over, so the scene sits in the centre of the stage instead of where the aim point falls
      view.tgt.copy(TGT0);
      const p = new V(), right = new V(), up = new V();
      for (let k = 0; k < 4; k++) {
        let lo = 8, hi = 160; for (let i = 0; i < 30; i++) { const mid = (lo + hi) / 2; if (fits(mid)) hi = mid; else lo = mid; }
        view.R = hi; placeCamera(hi, view.az);
        let x0 = 1, x1 = -1, y0 = 1, y1 = -1;
        BOX.forEach(c => { p.copy(c).project(camera); x0 = Math.min(x0, p.x); x1 = Math.max(x1, p.x); y0 = Math.min(y0, p.y); y1 = Math.max(y1, p.y); });
        const halfH = hi * Math.tan(camera.fov * Math.PI / 360), halfW = halfH * camera.aspect;
        right.setFromMatrixColumn(camera.matrixWorld, 0); up.setFromMatrixColumn(camera.matrixWorld, 1);
        view.tgt.addScaledVector(right, (x0 + x1) / 2 * halfW).addScaledVector(up, (y0 + y1) / 2 * halfH);
      }
      { let lo = 8, hi = 160; for (let i = 0; i < 30; i++) { const mid = (lo + hi) / 2; if (fits(mid)) hi = mid; else lo = mid; } view.R = hi; }
      if (controls && !moved) controls.target.copy(view.tgt); scene.fog.near = view.R * 1.4; scene.fog.far = view.R * 3.4;
      if (!free && !moved) placeCamera(view.R, view.az);
    }
    const controls = THREE.OrbitControls ? new THREE.OrbitControls(camera, canvas) : null;
    if (controls) {
      controls.enableDamping = false; controls.enabled = false;   // the scene moves only while the reader drags it
      controls.maxPolarAngle = 1.45;
      controls.minDistance = 6; controls.maxDistance = 140; controls.target.copy(view.tgt);
      controls.enablePan = true; controls.screenSpacePanning = true; controls.keyPanSpeed = 14;
      controls.listenToKeyEvents(window);   // the arrow keys pan, only while the camera is free
      controls.addEventListener('start', () => { moved = true; $('resetView').hidden = false; });
    } else $('cam').disabled = true;
    canvas.style.touchAction = 'pan-y';
    new ResizeObserver(fit).observe(stageEl);

    // ---------- controls ----------
    const playBtn = $('play');
    function setPlaying(v) { running = v; playBtn.textContent = v ? 'Pause' : 'Play'; }
    playBtn.addEventListener('click', () => setPlaying(!running));
    $('speed').addEventListener('change', e => { speed = parseFloat(e.target.value) || 1; });
    $('dup').addEventListener('click', republish);
    $('leader').addEventListener('click', leaderChange);
    $('net').addEventListener('click', toggleNet);
    $('rpoison').addEventListener('click', () => {
      const free = lanes.filter(L => !rblocked[L.p] || !rblocked[L.p].state);
      const pool = free.length ? free : lanes; asked.push([pool[Math.floor(Math.random() * pool.length)], 'relay']);
    });
    $('rreplay').addEventListener('click', relayReplay);
    $('rdiscard').addEventListener('click', relayDiscard);
    $('poison').addEventListener('click', () => {
      const free = lanes.filter(L => !L.held);
      const pool = free.length ? free : lanes; asked.push([pool[Math.floor(Math.random() * pool.length)], 'inbox']);
    });
    $('skip').addEventListener('click', operatorSkip);
    $('mistake').addEventListener('click', humanError);
    $('restart').addEventListener('click', () => restart(false));
    // back to the fitted view; the camera stays free if it was
    $('resetView').addEventListener('click', () => {
      moved = false; $('resetView').hidden = true; $('cam').focus();
      controls.target.copy(view.tgt); placeCamera(view.R, view.az); controls.update();
    });
    $('cam').addEventListener('click', () => {
      free = !free; $('cam').setAttribute('aria-pressed', String(free));
      controls.enabled = free; canvas.style.touchAction = free ? 'none' : 'pan-y'; $('camHint').hidden = !free;
    });

    // ---------- loop: it runs only while the stage is on screen ----------
    // the pace of the whole simulation, at every speed setting: slow enough to follow one event
    const PACE = 0.65;
    let visible = true, last = performance.now();
    new IntersectionObserver(es => { visible = es[0].isIntersecting; }).observe(stageEl);
    function frame(now) {
      requestAnimationFrame(frame);
      const dt = Math.min(0.1, (now - last) / 1000); last = now;
      if (!visible || document.hidden) return;
      if (running) tick(dt * speed * PACE);
      if (free && controls) controls.update();
      renderer.render(scene, camera);
    }
    restart(true); setPlaying(running); fit(); renderer.render(scene, camera);
    requestAnimationFrame(frame);
  }

  class TandemInboxFlow3D extends HTMLElement {
    connectedCallback() {
      if (this.shadowRoot) return;
      const root = this.attachShadow({ mode: 'open' });
      // a click on any button replays its flash (see button.hit in the styles)
      root.addEventListener('click', e => {
        const b = e.target.closest && e.target.closest('button');
        if (!b || b.disabled) return;
        b.classList.remove('hit'); void b.offsetWidth; b.classList.add('hit');
      });
      root.innerHTML = '<style>' + CSS + '</style>' + HTML;
      // Three.js and the scene start the first time the element is on screen
      const io = new IntersectionObserver(es => {
        if (!es.some(e => e.isIntersecting)) return;
        io.disconnect();
        loadThree().then(() => start(root, this)).catch(() => {
          root.getElementById('msg').textContent = 'The 3D view could not be loaded. The 2D view shows the same chain.';
          this.dispatchEvent(new Event('unavailable'));
        });
      });
      io.observe(this);
    }
  }

  if (!customElements.get('tandem-inbox-flow-3d')) customElements.define('tandem-inbox-flow-3d', TandemInboxFlow3D);
})();
