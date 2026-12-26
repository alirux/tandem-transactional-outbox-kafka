/*
 * <tandem-inbox-flow>: Tandem's whole chain animated, event by event, from the producer's transaction
 * through the outbox, the relay and Kafka to Tandem Inbox and the consumer.
 *
 * The reader can trigger the failures the chain survives: a duplicate published again by the relay,
 * transient errors and a permanent one (an event that cannot be encoded) in the relay, a poison event
 * in the consumer; and the operator's answers (replay, discard, marks skip); a test message with an id the producer never wrote. Times are shortened.
 *
 * Self-contained custom element on the model of Tandem's <tandem-message-flow>: markup, styles and
 * behaviour live in a shadow root, no library, no build step. It reads the page's palette through the
 * custom properties of assets/style.css (--panel, --text, --muted, --border, --sans, --mono), with
 * fallbacks for a page that defines none.
 *
 * Usage:
 *   <script src="/assets/inbox-flow.js" defer></script>
 *   ...
 *   <tandem-inbox-flow></tandem-inbox-flow>
 */
(function () {
  const CSS = `
:host {
  display: block;
  --f-bg: var(--panel, #0d1119); --f-petal: #1b2540; --f-petal-2: var(--panel-raised, #161c28);
  --f-rail: #82a8ff; --f-ink: var(--text, #ffffff); --f-muted: var(--muted, #7e8ca8); --f-line: var(--border, #212b3b);
  --f-a1: #a590ff; --f-a2: #4fd1c1; --f-a3: #f2a65a; --f-ok: #5fd39a; --f-bad: #ff8a80;
  --f-app-fill: #252b22; --f-app-stroke: #a7b694;
  --f-font-display: var(--sans, "Helvetica Neue", Helvetica, Arial, system-ui, sans-serif);
  --f-font-body: var(--sans, "Helvetica Neue", Helvetica, Arial, system-ui, sans-serif);
  --f-font-mono: var(--mono, Menlo, "DejaVu Sans Mono", "SF Mono", Consolas, monospace);
  color: var(--f-ink); font-family: var(--f-font-body); font-size: 16px; line-height: 1.5; color-scheme: dark;
}
* { box-sizing: border-box; }
.wrap { display: flex; flex-direction: column; gap: 22px; padding: 22px; background: var(--f-bg);
  border: 1px solid var(--f-line); border-radius: 14px; }
@media (max-width: 560px) { .wrap { padding: 14px; } }
td code, .log code { font-family: var(--f-font-mono); font-size: .9em; color: var(--f-ink); }
.note { margin: 0; font-size: .75rem; color: var(--f-muted); }
.note b { color: var(--f-ink); }
.controls { display: flex; flex-direction: column; gap: 14px; }
.view { display: flex; flex-direction: column; gap: 10px; }
.simbar { display: flex; flex-wrap: wrap; gap: 14px; align-items: center; }
.simbar .sep { flex: 1 1 auto; }
.simbar ::slotted(*) { margin-left: auto; }
.simbar button.op { background: transparent; border-style: dashed; }
.controls { container-type: inline-size; }
.cards { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 12px; }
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
.card button.op { background: transparent; border-style: dashed; }
.card .field { width: 100%; display: flex; flex-direction: column; align-items: stretch; gap: 4px; font-size: .8rem; color: var(--f-muted); }
button, select { font: 500 .9rem var(--f-font-body); color: var(--f-ink); background: var(--f-petal-2); border: 1.5px solid var(--f-rail);
  border-radius: 999px; padding: 6px 16px; cursor: pointer; }
button.primary { background: var(--f-rail); color: var(--f-bg); }
button:focus-visible, select:focus-visible { outline: 3px solid var(--f-a2); outline-offset: 2px; }
.simbar label, .controls label { display: flex; gap: 8px; align-items: center; color: var(--f-muted); font-size: .9rem; }
.stage { overflow-x: auto; margin-inline: -22px; border-top: 2px solid var(--f-rail); border-bottom: 2px solid var(--f-rail); padding-block: 6px; }
.stage svg { display: block; width: 100%; height: auto; }
.scroll-hint { display: none; margin: 0; font-size: .82rem; color: var(--f-muted); }
@media (max-width: 760px) { .stage svg { min-width: 880px; } .scroll-hint { display: block; } }
@media (max-width: 560px) { .stage { margin-inline: -14px; } }
.stage svg.fresh { animation: fresh .6s ease-out; }
@keyframes fresh { from { opacity: 0; } }
@media (prefers-reduced-motion: reduce) { .stage svg.fresh { animation: none; } }
svg text { font-family: var(--f-font-body); fill: var(--f-ink); }
.box { fill: var(--f-petal); stroke: var(--f-rail); stroke-width: 1.5; }
.box.app { fill: var(--f-app-fill); stroke: var(--f-app-stroke); stroke-dasharray: 6 4; }
.inner { fill: var(--f-petal-2); stroke: var(--f-line); stroke-width: 1; }
.rail { fill: none; stroke: var(--f-rail); stroke-width: 3; stroke-linecap: round; }
.rail.thin { stroke-width: 1.5; stroke-dasharray: 5 6; }
.node { fill: var(--f-rail); }
.arrow { fill: var(--f-rail); }
#pA, #pB, #pC0, #pC1, #pC2, #pE0, #pE1, #pE2, #pX, #pD { marker-end: url(#arrowHead); }
button:disabled { opacity: .45; cursor: not-allowed; }
.tok.poison circle { stroke: var(--f-bad); stroke-width: 4; }
.tok.poison text { fill: var(--f-bad); }
.pulse-bad { animation: pulsebad .9s ease-out; }
@keyframes pulsebad { 0% { stroke: var(--f-bad); stroke-width: 5; } }
#pO { marker-end: url(#arrowSmall); }
.t-title { font-family: var(--f-font-display); font-weight: 700; font-size: 18px; }
.t-sub { font-size: 12px; fill: var(--f-muted); }
.t-mono { font-family: var(--f-font-mono); font-size: 12px; }
.t-lane { font-family: var(--f-font-mono); font-size: 11px; fill: var(--f-muted); }
.t-lane.lane0 { fill: var(--f-a1); } .t-lane.lane1 { fill: var(--f-a2); } .t-lane.lane2 { fill: var(--f-a3); }
.t-lane.lane0, .t-lane.lane1, .t-lane.lane2, .t-lane.t-bad { font-weight: 600; }
.t-bracket { font-size: 13px; font-weight: 600; fill: var(--f-rail); }
.t-ok { fill: var(--f-ok); font-weight: 600; }
.t-a1 { fill: var(--f-a1); font-weight: 600; } .t-a2 { fill: var(--f-a2); font-weight: 600; } .t-a3 { fill: var(--f-a3); font-weight: 600; }
.t-bad { fill: var(--f-bad); font-weight: 600; }
.t-row { font-size: 11px; }
.tok circle { stroke: var(--f-bg); stroke-width: 2.5; }
/* the outline keeps an id readable while it crosses a border or a label */
.tok text { paint-order: stroke; stroke: var(--f-bg); stroke-width: 4px; stroke-linejoin: round; font-family: var(--f-font-mono); font-size: 11px; font-weight: 600; text-anchor: middle; }
.tok.a1 circle { fill: var(--f-a1); } .tok.a1 text { fill: var(--f-a1); }
.tok.a2 circle { fill: var(--f-a2); } .tok.a2 text { fill: var(--f-a2); }
.tok.a3 circle { fill: var(--f-a3); } .tok.a3 text { fill: var(--f-a3); }
.tok.dup circle { fill: var(--f-bg); stroke-width: 3; stroke-dasharray: 3 2.5; }
.tok.a1.dup circle { stroke: var(--f-a1); } .tok.a2.dup circle { stroke: var(--f-a2); } .tok.a3.dup circle { stroke: var(--f-a3); }
.tok.off circle { fill: var(--f-rail); stroke: none; }
.tok.off text { font-size: 10px; }
.lit-trail { fill: none; stroke: var(--f-rail); stroke-width: 3.5; stroke-linecap: round; opacity: 0; transition: opacity .5s; filter: drop-shadow(0 0 4px var(--f-rail)); }
.lit-trail.on { opacity: 1; transition: none; }
.pulse { transform-box: fill-box; transform-origin: center; animation: pulse .6s ease-out; }
@keyframes pulse { 0% { stroke-width: 5; } }
.panels { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 1fr); gap: 28px; }
@media (max-width: 760px) { .panels { grid-template-columns: minmax(0, 1fr); } }
.panel h2 { font-family: var(--f-font-display); font-size: 1.05rem; margin: 0 0 10px; color: var(--f-rail);
  text-transform: uppercase; letter-spacing: .06em; }
.stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(105px, 1fr)); gap: 12px; margin-bottom: 20px; }
.stat { border-left: 3px solid var(--f-rail); padding-left: 10px; }
.stat b { display: block; font-family: var(--f-font-display); font-size: 1.6rem; font-variant-numeric: tabular-nums; }
.stat span { font-size: .8rem; color: var(--f-muted); }
table { width: 100%; border-collapse: collapse; font-size: .9rem; font-variant-numeric: tabular-nums; }
th { text-align: left; font-weight: 600; color: var(--f-muted); font-size: .78rem; text-transform: uppercase; letter-spacing: .05em;
  border-bottom: 1.5px solid var(--f-rail); padding: 6px 8px 6px 0; }
td { border-bottom: 1px solid var(--f-line); padding: 7px 8px 7px 0; }
td.mark { font-family: var(--f-font-mono); font-weight: 600; transition: background .6s; }
td.mark.wrong { color: var(--f-bad); }
td.mark.flash { background: var(--f-petal); }
.sw { display: inline-block; width: 10px; height: 10px; border-radius: 50%; margin-right: 6px; vertical-align: 0; }
.log { list-style: none; margin: 0; padding: 0; font-size: .86rem; display: flex; flex-direction: column; }
.log li { padding: 6px 0; border-bottom: 1px solid var(--f-line); display: grid; grid-template-columns: 4.2em minmax(0, 1fr); gap: 8px; }
.log .k { font-family: var(--f-font-mono); font-weight: 600; }
.log .ok { color: var(--f-ok); } .log .bad { color: var(--f-bad); } .log .n { color: var(--f-muted); }
.legend { display: flex; flex-wrap: wrap; gap: 18px; font-size: .85rem; color: var(--f-muted); }
.legend span { display: inline-flex; align-items: center; gap: 6px; }
.ring { width: 12px; height: 12px; border-radius: 50%; border: 2px dashed var(--f-muted); display: inline-block; }
.dot { width: 12px; height: 12px; border-radius: 50%; background: var(--f-muted); display: inline-block; }
.sq { width: 14px; height: 12px; border-radius: 3px; display: inline-block; border: 1.5px solid; }
.sq.app { background: var(--f-app-fill); border-color: var(--f-app-stroke); border-style: dashed; }
.sq.tandem { background: var(--f-petal); border-color: var(--f-rail); }
.small { width: 7px; height: 7px; border-radius: 50%; background: var(--f-rail); display: inline-block; }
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
      <slot name="switch"></slot>
    </div>
    <p class="scroll-hint">Scroll sideways to follow the event &rarr;</p>
    <div class="stage">
      <svg viewBox="22 82 1406 514" role="img" aria-label="Animated flow: producer, producer database with tandem_outbox, Tandem relay, Kafka topic with three partitions, Tandem Inbox, consumer with its database">
        <defs>
          <marker id="arrowHead" viewBox="0 0 10 10" refX="8.5" refY="5" markerUnits="userSpaceOnUse" markerWidth="14" markerHeight="14" orient="auto">
            <path class="arrow" d="M0 0 L10 5 L0 10 Z"/>
          </marker>
          <marker id="arrowSmall" viewBox="0 0 10 10" refX="8.5" refY="5" markerUnits="userSpaceOnUse" markerWidth="10" markerHeight="10" orient="auto">
            <path class="arrow" d="M0 0 L10 5 L0 10 Z"/>
          </marker>
        </defs>
        <!-- transaction brackets -->
        <path class="rail" d="M40 140 L40 118 L470 118 L470 140"/>
        <text class="t-bracket" x="255" y="104" text-anchor="middle">one transaction: orders row + tandem_outbox row</text>
        <path class="rail thin" d="M530 140 L530 118 L950 118 L950 140"/>
        <text class="t-bracket" x="740" y="104" text-anchor="middle">at-least-once delivery: the same event can arrive twice</text>
        <path class="rail" d="M1010 140 L1010 118 L1410 118 L1410 140"/>
        <text class="t-bracket" x="1210" y="104" text-anchor="middle">one transaction: effect + mark</text>
        <circle class="node" cx="40" cy="118" r="5"/><circle class="node" cx="470" cy="118" r="5"/><circle class="node" cx="255" cy="118" r="5"/>
        <circle class="node" cx="530" cy="118" r="5"/><circle class="node" cx="950" cy="118" r="5"/>
        <circle class="node" cx="1010" cy="118" r="5"/><circle class="node" cx="1410" cy="118" r="5"/><circle class="node" cx="1210" cy="118" r="5"/>

        <!-- rails -->
        <path id="pA" class="rail" d="M210 260 L270 260"/>
        <path id="pB" class="rail" d="M470 260 L530 260"/>
        <path id="pC0" class="rail" d="M680 260 C715 260 725 205 760 205 L1010 205"/>
        <path id="pC1" class="rail" d="M680 260 L1010 260"/>
        <path id="pC2" class="rail" d="M680 260 C715 260 725 315 760 315 L1010 315"/>
        <path id="pE0" class="rail" d="M1170 205 L1230 205"/>
        <path id="pE1" class="rail" d="M1170 260 L1230 260"/>
        <path id="pE2" class="rail" d="M1170 315 L1230 315"/>
        <path id="pX" class="rail" d="M1150 370 L1150 455"/>
        <path id="pD" class="rail" d="M1150 370 L1150 400 Q1150 415 1165 415 L1315 415 Q1330 415 1330 430 L1330 455"/>
        <path id="pO" class="rail thin" d="M1030 370 L1030 545 Q1030 560 1015 560 L860 560 Q845 560 845 545 L845 370"/>
        <path id="pOlit" class="lit-trail" d="M1030 370 L1030 545 Q1030 560 1015 560 L860 560 Q845 560 845 545 L845 370"/>
        <text class="t-sub" x="937" y="585" text-anchor="middle">offset commit to Kafka, always after the transaction</text>

        <!-- producer app -->
        <rect class="box app" x="40" y="195" width="170" height="130" rx="18"/>
        <text class="t-title" x="58" y="226">Order service</text>
        <text class="t-sub" x="58" y="246">producer, @Transactional</text>
        <text id="appTxt" class="t-mono" x="58" y="290">waiting</text>

        <!-- producer db -->
        <rect class="box app" x="270" y="175" width="200" height="170" rx="18"/>
        <text class="t-title" x="288" y="206">Producer DB</text>
        <rect class="inner" x="286" y="220" width="168" height="46" rx="8"/>
        <text class="t-sub" x="296" y="238">orders</text>
        <text id="ordTxt" class="t-mono" x="296" y="256">order-12 v41</text>
        <rect class="inner" x="286" y="274" width="168" height="54" rx="8"/>
        <text class="t-sub" x="296" y="292">tandem_outbox</text>
        <text id="obTxt" class="t-mono" x="296" y="312">last id 1040</text>

        <!-- relay -->
        <rect id="relayBox" class="box" x="530" y="180" width="150" height="160" rx="18"/>
        <text class="t-title" x="548" y="208">Tandem relay</text>
        <text class="t-sub" x="548" y="226">reads the outbox</text>
        <text class="t-sub" x="548" y="294">sends CloudEvents</text>
        <text id="relTxt" class="t-mono" x="548" y="316">ce_id –</text>

        <!-- kafka -->
        <rect id="kafkaBox" class="box" x="740" y="150" width="210" height="220" rx="18" style="fill: var(--f-petal-2)"/>
        <text class="t-title" x="758" y="178">Kafka, topic orders</text>
        <text id="l0" class="t-lane lane0" x="762" y="196">P0  log end 0</text>
        <text id="l1" class="t-lane lane1" x="762" y="251">P1  log end 0</text>
        <text id="l2" class="t-lane lane2" x="762" y="306">P2  log end 0</text>
        <text id="c0" class="t-lane" x="940" y="226" text-anchor="end"></text>
        <text id="c1" class="t-lane" x="940" y="281" text-anchor="end"></text>
        <text id="c2" class="t-lane" x="940" y="336" text-anchor="end"></text>
        <text class="t-sub" x="758" y="356">key = ce_subject (aggregate)</text>

        <!-- inbox -->
        <rect id="inboxBox" class="box" x="1010" y="150" width="160" height="220" rx="18"/>
        <text class="t-title" x="1028" y="176">Tandem Inbox</text>
        <text id="in0" class="t-mono t-row" x="1020" y="226"></text>
        <text id="in1" class="t-mono t-row" x="1020" y="281"></text>
        <text id="in2" class="t-mono t-row" x="1020" y="336"></text>
        <text class="t-sub" x="1046" y="360">ce_id &gt; mark ?</text>

        <!-- discard -->
        <rect class="box" x="1075" y="455" width="150" height="58" rx="14" style="fill: var(--f-petal-2)"/>
        <text class="t-sub" x="1150" y="478" text-anchor="middle">dropped by the inbox</text>
        <text id="binTxt" class="t-mono t-bad" x="1150" y="499" text-anchor="middle">0</text>

        <!-- dead letter topic -->
        <rect class="box" x="1250" y="455" width="160" height="58" rx="14" style="fill: var(--f-petal-2)"/>
        <text class="t-sub" x="1330" y="478" text-anchor="middle">orders.DLT</text>
        <text id="dltTxt" class="t-mono t-bad" x="1330" y="499" text-anchor="middle">0</text>
        <text class="t-sub" x="1330" y="532" text-anchor="middle">only with InboxSkipRecoverer</text>

        <!-- consumer -->
        <rect id="consBox" class="box app" x="1230" y="150" width="180" height="220" rx="18"/>
        <text class="t-title" x="1248" y="178">Billing consumer</text>
        <rect class="inner" x="1258" y="222" width="140" height="46" rx="8"/>
        <text class="t-sub" x="1268" y="240">invoices</text>
        <text id="invTxt" class="t-mono" x="1268" y="258">0 rows</text>
        <rect class="inner" x="1258" y="290" width="140" height="54" rx="8"/>
        <text class="t-sub" x="1268" y="308">tandem_inbox_mark</text>
        <text id="mkTxt" class="t-mono" x="1268" y="328">–</text>

        <circle class="node" cx="210" cy="260" r="5"/>
        <circle class="node" cx="470" cy="260" r="5"/>
        <circle class="node" cx="680" cy="260" r="5"/>
        <circle class="node" cx="1170" cy="205" r="5"/><circle class="node" cx="1170" cy="260" r="5"/><circle class="node" cx="1170" cy="315" r="5"/>
        <circle class="node" cx="1030" cy="370" r="5"/><circle class="node" cx="1150" cy="370" r="5"/>

        <g id="layer"></g>
      </svg>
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
    <span><span class="ring"></span>event published again by the relay</span>
    <span><span class="dot" style="background:var(--f-a2); box-shadow: 0 0 0 3px var(--f-bad)"></span>poison pill (×N = attempts) or foreign message</span>
    <span><span class="small"></span>offset commit</span>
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
      </div>
      <table>
        <thead><tr><th>Aggregate</th><th>Partition</th><th>Mark (last ce_id)</th><th>Last outcome</th></tr></thead>
        <tbody id="marks"></tbody>
      </table>
    </section>
    <section class="panel">
      <h2>Inbox log</h2>
      <ul id="log" class="log"></ul>
    </section>
  </div>
  <p class="note">A simplified simulation: times are shortened.</p>
</div>`;

  // opts: the state a Restart keeps (playing, speed, policy) and whether to warm up; returns a function
  // that stops the animation loop, so a Restart can draw the panel again and start a fresh simulation
  function start(root, opts) {
  opts = opts || {};
  const NS = 'http://www.w3.org/2000/svg';
  const $ = id => root.getElementById(id);
  const paths = {}, lens = {};
  for (const k of ['A', 'B', 'C0', 'C1', 'C2', 'E0', 'E1', 'E2', 'X', 'O', 'D']) { paths[k] = $('p' + k); lens[k] = paths[k].getTotalLength(); }
  const layer = $('layer');
  const AGGS = [
    { name: 'order-12', p: 0, cls: 'a1', ver: 41 },
    { name: 'order-7', p: 1, cls: 'a2', ver: 18 },
    { name: 'order-131', p: 2, cls: 'a3', ver: 7 },
  ];
  // the ids skipped beside each mark: a skip refuses one id and leaves the mark where it is
  const skippedIds = { 'order-12': new Set(), 'order-7': new Set(), 'order-131': new Set() };
  // the ids each aggregate applied: an event below the mark that is not here is an ordering violation
  const applied = { 'order-12': new Set(), 'order-7': new Set(), 'order-131': new Set() };
  const FOREIGN_ID = 9000;   // the id of the test message, which the producer never wrote
  const marks = { 'order-12': 1038, 'order-7': 1040, 'order-131': 1039 };
  const lastOutcome = { 'order-12': '', 'order-7': '', 'order-131': '' };
  const logEnd = [0, 0, 0], committed = [null, null, null];
  const queue = [[], [], []], busy = [null, null, null], poisoned = [null, null, null];
  const rq = [[], [], []], rblocked = [null, null, null], rfree = [0, 0, 0];
  let nFailed = 0, nRetry = 0, netDown = false;
  const downUntil = [0, 0, 0], lastDown = [false, false, false];
  const published = [];
  const SLOT = 24;
  // the inbox has one row per partition: partitions are processed in parallel, each one in order
  const ROW = [205, 260, 315];
  const SLOT_IN = p => ({ x: 1040, y: ROW[p] }), OUT_E = p => ({ x: 1170, y: ROW[p] });
  const CHAN = p => ({ x: 1150, y: ROW[p] }), DOWN = { x: 1150, y: 370 }, CONS_IN = p => ({ x: 1244, y: ROW[p] });
  const downDur = p => 150 + (370 - ROW[p]) * 3;
  // the way down to the dropped duplicates and the dead letter topic crosses the rows below: one event
  // at a time holds it, and it is never taken while an event is leaving a row below
  let chan = null;
  const crossing = p => current.some(o => o.exiting && o.agg && o.agg.p > p);
  const takeChan = p => ({ hold: tk => { if (chan || crossing(p)) return false; chan = tk; return true; } });
  const freeChan = tk => ({ dur: 1, on: () => { if (chan === tk) chan = null; } });
  const exitRow = (p, to, dur) => [
    { hold: () => !(chan && chan.pos.y < ROW[p] + 14) },
    { to, dur, on: tk => { tk.exiting = true; } },
    { dur: 1, on: tk => { tk.exiting = false; } }];
  let pubSeq = 0, litOwner = null, rslot = null, current = [];
  const RELAY_IN = { x: 605, y: 260 }, RELAY_OUT = { x: 680, y: 260 }, DUP_WAIT = { x: 700, y: 196 };
  // an aggregate held by the relay (a row FAILED or waiting for a retry): its next rows wait in the outbox,
  // shown under the producer's database, so they never hold up the single line of the other aggregates
  const isHeld = p => !!(rblocked[p] && rblocked[p].state);
  const inLine = o => o.steps[o.i] && o.steps[o.i].rgate && o.steps[o.i].started && !isHeld(o.agg.p);
  const lineAhead = tk => current.filter(o => o !== tk && o.agg && inLine(o) && o.id < tk.id).length;
  function glide(tk, to) {
    const dx = to.x - tk.pos.x, dy = to.y - tk.pos.y, d = Math.hypot(dx, dy);
    tk.pos = d <= 3 ? { x: to.x, y: to.y } : { x: tk.pos.x + dx / d * 3, y: tk.pos.y + dy / d * 3 };
  }
  // where each lane's queue stops: the end of its straight part, before the three lanes converge
  const STOP = [0, 1, 2].map(p => {
    const k = 'C' + p; let lo = 0, hi = lens[k];
    for (let i = 0; i < 30; i++) { const m = (lo + hi) / 2; if (paths[k].getPointAtLength(m).x < 996) lo = m; else hi = m; }
    return lo;
  });
  // a lane shows as many waiting events as it can hold; the rest are in Kafka's log, not drawn
  const CAP = STOP.map(L => Math.floor(L / SLOT) - 2);
  // a row's status belongs to the event that wrote it, and goes when that event is done
  const rowOwner = [null, null, null];
  function clearRow(tk, p) { if (rowOwner[p] === tk) { rowOwner[p] = null; $('in' + p).textContent = ''; } }
  function rowText(tk, p, a, b, cls) {
    rowOwner[p] = tk;
    const t = $('in' + p); t.textContent = '';
    const s1 = document.createElementNS(NS, 'tspan'); s1.textContent = a; t.appendChild(s1);
    if (b) { const s2 = document.createElementNS(NS, 'tspan'); s2.setAttribute('dx', '6'); s2.setAttribute('class', cls || ''); s2.textContent = b; t.appendChild(s2); }
  }
  let seq = 1040, nOut = 0, nPub = 0, nApp = 0, nDup = 0, nViol = 0, nSkip = 0, nDlt = 0, invoices = 0;
  let sim = 0, speed = 1, playing = true, nextSpawn = 0, tokens = [], warm = true, lastSpawn = -1e9;
  const asked = [];

  const ease = p => p < .5 ? 4 * p * p * p : 1 - Math.pow(-2 * p + 2, 3) / 2;
  const set = (id, s) => { $(id).textContent = s; };
  const restart = (el, cls) => { el.classList.remove(cls); void el.getBBox(); el.classList.add(cls); };
  const secs = ms => (ms / 1000).toLocaleString('en-US', { maximumFractionDigits: 1 }) + ' s';
  const recoverer = () => $('policy').value === 'recoverer';

  function renderMarks() {
    $('marks').innerHTML = AGGS.map(a =>
      `<tr><td><span class="sw" style="background:var(--f-${a.cls})"></span><code>${a.name}</code></td><td>P${a.p}</td>` +
      `<td class="mark${marks[a.name] >= FOREIGN_ID ? ' wrong' : ''}" id="m-${a.name}">${marks[a.name]}</td><td>${lastOutcome[a.name] || '<span class="n">none</span>'}</td></tr>`).join('');
  }
  function flash(a) {
    const td = $('m-' + a);
    if (td) { td.classList.add('flash'); setTimeout(() => td.classList.remove('flash'), 700); }
  }
  function stats() {
    set('sOut', nOut); set('sPub', nPub); set('sApp', nApp); set('sDup', nDup); set('sViol', nViol); set('sSkip', nSkip); set('sFail', nFailed); set('sRetry', nRetry);
    set('binTxt', nDup + nViol); set('dltTxt', nDlt); set('invTxt', invoices + ' rows');
  }
  function log(k, cls, html) {
    if (warm) return;
    const li = document.createElement('li');
    li.innerHTML = `<span class="k">${k}</span><span class="${cls}">${html}</span>`;
    const ul = $('log'); ul.prepend(li);
    while (ul.children.length > 10) ul.lastChild.remove();
  }
  function laneStatus(p) {
    const c = $('c' + p);
    if (poisoned[p]) { c.textContent = `stuck on ${poisoned[p].id}`; c.setAttribute('class', 't-lane t-bad'); }
    else { c.textContent = committed[p] != null ? `commit ${committed[p]}` : ''; c.setAttribute('class', 't-lane'); }
  }
  function updateSkipBtn() { $('skip').disabled = !poisoned.some(t => t && !t.skipped); }

  function token(agg, id, cls) {
    const g = document.createElementNS(NS, 'g');
    g.setAttribute('class', 'tok ' + cls);
    const c = document.createElementNS(NS, 'circle'); c.setAttribute('r', cls.includes('off') ? 5 : 9); g.appendChild(c);
    const tk = { g, agg, id, steps: [], i: 0, pos: { x: 0, y: 0 } };
    if (id != null) { const t = document.createElementNS(NS, 'text'); t.setAttribute('y', -15); t.textContent = id; g.appendChild(t); tk.label = t; }
    layer.appendChild(g);
    tokens.push(tk); return tk;
  }

  // late: it waited for a new leader at the entrance of its partition, and goes on from there
  function relaySteps(tk, late) {
    const from = late ? lens['C' + tk.agg.p] * .2 : 0;
    return [
      { dur: late ? 1 : 350, on: () => {
          const off = ++logEnd[tk.agg.p]; tk.off = off; nPub++; tk.laneLen = from; tk.pubSeq = ++pubSeq;
          if (rblocked[tk.agg.p] === tk) { rblocked[tk.agg.p] = null; updateRelayBtns(); }
          laneHead(tk.agg.p);
          set('relTxt', `ce_id ${tk.id}` + (tk.dup ? ' again' : '')); $('relTxt').setAttribute('class', 't-mono');
          if (late) log(tk.id, 'ok', `relay: ${tk.id} of <code>${tk.agg.name}</code> published as soon as P${tk.agg.p} has its new leader. It was late, not failed: still the first attempt`);
          else if (tk.replayed || tk.tries) log(tk.id, 'ok', `relay: ${tk.id} of <code>${tk.agg.name}</code> published ${tk.replayed ? 'after the replay' : `at attempt ${tk.tries + 1}`}, the events waiting in the outbox follow it in order`);
          tk.tries = 0; tk.replayed = false; tk.state = null; tk.label.textContent = tk.id;
          if (!tk.dup && !tk.poison) { published.push({ agg: tk.agg, id: tk.id }); if (published.length > 8) published.shift(); }
          stats();
        } },
      ...(late ? [] : [{ to: RELAY_OUT, dur: 150, on: () => { if (rslot === tk) rslot = null; } }]),
      ...laneSteps(tk, from),
    ];
  }

  // from its partition on Kafka to the inbox
  function laneSteps(tk, from) {
    return [
      { path: 'C' + tk.agg.p, dur: 1800, lane: true, L0: from },
      { gate: true },
      { path: 'C' + tk.agg.p, fromLane: true, dur: 300 },
      { to: SLOT_IN(tk.agg.p), dur: 250, on: () => { tk.onLane = false; } },
      { dur: 550, on: () => inboxDecide(tk) },
    ];
  }

  function inboxDecide(tk) {
    const p = tk.agg.p, a = tk.agg.name, m = marks[a];
    restart($('inboxBox'), 'pulse');
    const skipped = skippedIds[a].has(tk.id);
    if (tk.id > m && !skipped) {
      if (tk.poison) return fail(tk);
      rowText(tk, p, `${tk.id} > ${m}`, 'apply', 't-' + tk.agg.cls);
      tk.steps.push(...exitRow(p, OUT_E(p), 400), { path: 'E' + p, dur: 450 }, { dur: 450, on: () => {
        marks[a] = tk.id; applied[a].add(tk.id);
        invoices++; nApp++; busy[p] = null; clearRow(tk, p);
        lastOutcome[a] = `<span class="ok">applied ${tk.id}</span>`;
        set('mkTxt', `${a} = ${marks[a]}`); renderMarks(); flash(a); stats();
        log(tk.id, tk.foreign ? 'bad' : 'ok', `<code>${a}</code> P${p}@${tk.off}: applied, mark ${m} → ${tk.id}` + (tk.foreign ? `. The handler accepted an id the producer never wrote: every later event of <code>${a}</code> falls below the mark until an operator resets it` : ''));
      } }, { to: CONS_IN(p), dur: 600, on: () => commit(tk), fade: true });
      return;
    }
    // below the mark and never applied: not a duplicate, an ordering violation (the discard policy drops it)
    const violation = !skipped && !applied[a].has(tk.id);
    rowText(tk, p, skipped ? `${tk.id} skipped` : `${tk.id} ≤ ${m}`, violation ? 'violation' : 'duplicate', 't-bad');
    const wasPoison = tk.poison && poisoned[p] === tk;
    if (wasPoison) { poisoned[p] = null; laneStatus(p); updateSkipBtn(); }
    tk.steps.push(takeChan(p), { to: CHAN(p), dur: 350 }, { dur: 1, on: () => { if (busy[p] === tk) busy[p] = null; } }, { to: DOWN, dur: downDur(p) }, { path: 'X', dur: 700, on: () => {
      if (wasPoison) {
        log(tk.id, 'n', `<code>${a}</code> P${p}@${tk.off}: new attempt, ${tk.id} is among the skipped ids, so it is refused as a duplicate. The mark stays at ${m} and P${p} moves on`);
      } else if (violation) {
        nViol++; lastOutcome[a] = `<span class="bad">violation, discarded ${tk.id}</span>`; renderMarks();
        log(tk.id, 'bad', `<code>${a}</code> P${p}@${tk.off}: ${tk.id} ≤ mark ${m} and never applied, ordering violation: counted, logged at ERROR and discarded`);
      } else {
        nDup++; lastOutcome[a] = `<span class="bad">dropped ${tk.id}</span>`; renderMarks();
        log(tk.id, 'bad', `<code>${a}</code> P${p}@${tk.off}: ${tk.id} ≤ mark ${m}, duplicate dropped` + (tk.dup ? ' (published again by the relay)' : ''));
      }
      stats(); commit(tk); clearRow(tk, p);
    } }, { dur: 500, fade: true }, freeChan(tk));
  }

  function fail(tk) {
    const p = tk.agg.p, a = tk.agg.name;
    const n = tk.attempts = (tk.attempts || 0) + 1;
    rowText(tk, p, `${tk.id} handler`, `attempt ${n}`, 't-bad');
    if (n === 1) { poisoned[p] = tk; laneStatus(p); updateSkipBtn(); }
    tk.label.textContent = `${tk.id} ×${n}`;
    tk.steps.push(
      ...exitRow(p, OUT_E(p), 400),
      { path: 'E' + p, dur: 450 },
      { dur: 450, on: () => {
          restart($('consBox'), 'pulse-bad'); set('mkTxt', 'rollback');
          lastOutcome[a] = `<span class="bad">failing, attempt ${n}</span>`; renderMarks();
          log(tk.id, 'bad', `<code>${a}</code> P${p}@${tk.off}: the handler throws an exception (attempt ${n}), rollback: no effect and no mark`);
        } },
      { path: 'E' + p, rev: true, dur: 450 });
    if (recoverer() && n >= 3) {
      tk.steps.push(
        takeChan(p),
        { to: CHAN(p), dur: 150 },
        { dur: 400, on: () => rowText(tk, p, `${tk.id} gives up`, 'recoverer', 't-bad') },
        { to: DOWN, dur: downDur(p) },
        { path: 'D', dur: 900, on: () => {
            skippedIds[a].add(tk.id); nSkip++; nDlt++; busy[p] = null; poisoned[p] = null; laneStatus(p); updateSkipBtn(); clearRow(tk, p);
            lastOutcome[a] = `<span class="bad">skipped ${tk.id}, in orders.DLT</span>`;
            renderMarks(); stats();
            log(tk.id, 'bad', `<code>${a}</code>: InboxSkipRecoverer publishes to orders.DLT and records the skip of ${tk.id}, the mark stays at ${marks[a]}. P${p} moves on`);
            commit(tk);
          } },
        { dur: 400, fade: true }, freeChan(tk));
    } else {
      const wait = Math.min(6400, 800 * Math.pow(2, n - 1));
      const w = { dur: wait, on: () => rowText(tk, p, `${tk.id} retry in`, secs(wait), 't-bad') };
      tk.wait = w;
      tk.steps.push(...exitRow(p, SLOT_IN(p), 400), w, { dur: 650, on: () => inboxDecide(tk) });
    }
  }

  function operatorSkip() {
    const tk = poisoned.find(t => t && !t.skipped);
    if (!tk) return;
    const a = tk.agg.name;
    tk.skipped = true; updateSkipBtn();
    skippedIds[a].add(tk.id); nSkip++;
    lastOutcome[a] = `<span class="bad">skipped ${tk.id} by the operator</span>`;
    renderMarks(); stats();
    log(tk.id, 'n', `operator: <code>marks skip</code> of ${tk.id} on <code>${a}</code>, recorded with reason and author. The mark stays at ${marks[a]}`);
    if (tk.wait && tk.steps[tk.i] === tk.wait) tk.wait.dur = Math.max(0, sim - tk.wait.t0) + 300;
  }

  // written by hand on the topic: it passes neither the outbox nor the relay
  function humanError() {
    const agg = AGGS[1], p = agg.p, from = lens['C' + p] * .2;
    $('mistake').disabled = true;
    const tk = token(agg, FOREIGN_ID, agg.cls + ' poison');
    const entry = paths['C' + p].getPointAtLength(from);
    tk.foreign = true; tk.pos = { x: entry.x, y: 128 };
    log(FOREIGN_ID, 'bad', `someone sends a test message for <code>${agg.name}</code> to the production topic by hand, with ${FOREIGN_ID} as its <code>ce_id</code>`);
    tk.steps.push(
      { dur: 500 },
      { hold: () => !isDown(p) },
      { to: { x: entry.x, y: entry.y }, dur: 700 },
      { dur: 1, on: () => { tk.off = ++logEnd[p]; nPub++; tk.laneLen = from; tk.pubSeq = ++pubSeq; laneHead(p); stats(); } },
      ...laneSteps(tk, from));
  }

  // the offset is committed only after the transaction: the trail lights up behind the commit as it travels
  function commit(tk) {
    const p = tk.agg.p;
    const o = token(null, `P${p}@${tk.off}`, 'off ' + tk.agg.cls);
    o.lit = true;
    o.steps.push({ path: 'O', dur: 1300 }, { dur: 1, on: () => {
      committed[p] = Math.max(committed[p] || 0, tk.off); laneStatus(p);
      if (litOwner === o) { $('pOlit').classList.remove('on'); litOwner = null; }
    } });
  }

  function spawn(agg, kind) {
    agg = agg || AGGS[Math.floor(Math.random() * AGGS.length)];
    const id = ++seq;
    const tk = token(agg, id, agg.cls + (kind ? ' poison' : ''));
    tk.poison = kind === 'inbox'; tk.relayPoison = kind === 'relay';
    tk.pos = paths.A.getPointAtLength(0);
    tk.steps.push(
      { dur: 300, on: () => { agg.ver++; set('appTxt', `${agg.name} v${agg.ver}`); } },
      { path: 'A', dur: 550 },
      { dur: 500, on: () => { nOut++; set('ordTxt', `${agg.name} v${agg.ver}`); set('obTxt', `last id ${id}`); stats(); } },
      { path: 'B', dur: 550, rlane: true },
      { rgate: true },
      { to: RELAY_IN, dur: 250 },
      { dur: 1, on: () => { tk.onB = false; attempt(tk); } });
    if (kind === 'inbox') log(id, 'bad', `<code>${agg.name}</code> writes an event the consumer's handler will not be able to apply`);
    if (kind === 'relay') log(id, 'bad', `<code>${agg.name}</code> writes an event the relay's encoder will not be able to encode`);
  }

  const MAX_TRIES = 10;
  const isDown = p => netDown || sim < downUntil[p];
  const parkPos = p => ({ x: 530 + 75 * p, y: 364 });

  function laneHead(p) {
    const el = $('l' + p);
    if (isDown(p)) { el.textContent = `P${p}  ${netDown ? 'unreachable' : 'no leader'}`; el.setAttribute('class', 't-lane t-bad'); }
    else { el.textContent = `P${p}  log end ${logEnd[p]}`; el.setAttribute('class', 't-lane lane' + p); }
  }

  function attempt(tk) {
    const p = tk.agg.p;
    if (tk.relayPoison) tk.steps.push(...relayAttempt(tk));
    else if (isDown(p) && tk.dup)   // back to where it waits, until the partition can be written
      tk.steps.push({ to: DUP_WAIT, dur: 350 }, { dur: 1, on: () => { if (rslot === tk) rslot = null; } }, { rsgate: true }, { to: RELAY_IN, dur: 250 }, { dur: 1, on: () => attempt(tk) });
    else if (netDown) tk.steps.push(...transientSteps(tk));
    else if (isDown(p)) tk.steps.push(...leaderSteps(tk));
    else tk.steps.push(...relaySteps(tk));
  }

  function relayAttempt(tk) {
    return [
      { dur: 450, on: () => { set('relTxt', `${tk.id} encoding`); $('relTxt').setAttribute('class', 't-mono'); } },
      { dur: 700, on: () => restart($('relayBox'), 'pulse-bad') },
      { dur: 1, on: () => markFailed(tk, `the encoder cannot build the message of ${tk.id} of <code>${tk.agg.name}</code>, so it never reaches Kafka. Encoding the same row again would fail the same way, so the error is permanent and the row becomes FAILED at once`) },
    ];
  }

  // a send leaves the relay free for the other aggregates, whose rows pass the ones waiting behind this event
  const sending = tk => [
    { dur: 350, on: () => { set('relTxt', `${tk.id} sending`); $('relTxt').setAttribute('class', 't-mono'); } },
    { to: RELAY_OUT, dur: 150, on: () => { tk.state = 'sending'; if (rslot === tk) rslot = null; } },
    { path: 'C' + tk.agg.p, upto: .2, dur: 450 },
  ];

  // no leader: the producer keeps the send open and tries again by itself, so the relay sees no failure
  function leaderSteps(tk) {
    const p = tk.agg.p;
    return [
      ...sending(tk),
      { dur: 1, on: () => { tk.label.textContent = `${tk.id} waiting`; } },
      { hold: () => netDown || !isDown(p) },
      { dur: 1, on: () => { if (netDown) transientFail(tk); else tk.steps.push(...relaySteps(tk, true)); } },
    ];
  }

  function transientSteps(tk) {
    return [
      ...sending(tk),
      { dur: 1000, on: () => restart($('kafkaBox'), 'pulse-bad') },
      { dur: 1, on: () => transientFail(tk) },
    ];
  }

  function transientFail(tk) {
    const p = tk.agg.p, a = tk.agg.name;
    const n = tk.tries = (tk.tries || 0) + 1;
    if (n >= MAX_TRIES) {
      markFailed(tk, `the send of ${tk.id} of <code>${a}</code> timed out at attempt ${n} too. The attempts have run out and the row becomes FAILED`);
      return;
    }
    nRetry++; stats();
    tk.state = 'retrying';
    const wait = Math.random() * Math.min(4000, 250 * Math.pow(2, n));
    tk.label.textContent = `${tk.id} ×${n}`;
    set('relTxt', `${tk.id} retry`); $('relTxt').setAttribute('class', 't-mono t-bad');
    if (n === 1) log(tk.id, 'bad', `relay: sending ${tk.id} of <code>${a}</code> ended in a timeout, attempt 1 of ${MAX_TRIES}. The row goes back to PENDING and is sent again after a pause that grows. The later events of <code>${a}</code> wait behind it, in order`);
    tk.steps.push({ to: parkPos(p), dur: 450 }, { dur: wait }, { rsgate: true }, { to: RELAY_IN, dur: 250 }, { dur: 1, on: () => attempt(tk) });
  }

  function markFailed(tk, why) {
    const p = tk.agg.p, a = tk.agg.name;
    rblocked[p] = tk; tk.state = 'failed'; nFailed++; stats();
    tk.label.textContent = `${tk.id} FAILED`;
    set('relTxt', `${tk.id} FAILED`); $('relTxt').setAttribute('class', 't-mono t-bad');
    log(tk.id, 'bad', `relay: ${why}: <code>${a}</code> stops in the outbox, ${netDown ? 'and stays there when the network is back, until a Replay' : 'the other aggregates go on'}`);
    updateRelayBtns();
    tk.steps.push({ to: parkPos(p), dur: 300 }, { dur: 1, on: () => { if (rslot === tk) rslot = null; } }, { park: true }, { dur: 1, on: () => {
      if (tk.resolved === 'replay') {
        tk.resolved = null; tk.tries = 0; tk.relayPoison = false; tk.replayed = true;
        tk.label.textContent = tk.id;
        tk.steps.push({ rsgate: true }, { to: RELAY_IN, dur: 250 }, { dur: 1, on: () => attempt(tk) });
      } else tk.steps.push({ dur: 700, fade: true });
    } });
  }

  function updateRelayBtns() {
    const none = !rblocked.some(t => t && t.state === 'failed');
    $('rreplay').disabled = none; $('rdiscard').disabled = none;
  }

  function relayReplay() {
    const failed = rblocked.filter(t => t && t.state === 'failed');
    if (!failed.length) return;
    for (const tk of failed) { tk.state = 'pending'; tk.resolved = 'replay'; }
    updateRelayBtns();
    set('relTxt', failed.length > 1 ? `${failed.length} rows PENDING` : `${failed[0].id} PENDING`); $('relTxt').setAttribute('class', 't-mono');
    const enc = failed.some(t => t.relayPoison);
    const cmd = failed.length > 1 ? 'tandem-cli outbox replay-bulk --status FAILED --yes' : `tandem-cli outbox replay ${failed[0].id}`;
    const fix = enc ? 'releases the relay with the fixed encoder, then' : netDown ? 'with Kafka still out of reach,' : 'with the cause removed,';
    log(failed[0].id, 'n', `operator: ${fix} <code>${cmd}</code>. ${failed.length > 1 ? `The ${failed.length} rows go back` : 'The row goes back'} to PENDING with a new budget of attempts`);
  }

  function relayDiscard() {
    const tk = rblocked.find(t => t && t.state === 'failed');
    if (!tk) return;
    const a = tk.agg.name;
    tk.state = 'discarded'; tk.resolved = 'discard'; rblocked[tk.agg.p] = null; updateRelayBtns();
    set('relTxt', `${tk.id} DISCARDED`);
    log(tk.id, 'bad', `operator: <code>tandem-cli outbox discard ${tk.id} --reason "obsolete event"</code>. <code>${a}</code> moves on, but consumers will never receive ${tk.id}; the inbox does not notice, because ids have gaps anyway`);
  }

  function leaderChange() {
    // a partition whose events flow, and an event for it, so the wait is there to see
    const free = AGGS.filter(a => !isDown(a.p) && !isHeld(a.p));
    const agg = (free.length ? free : AGGS)[Math.floor(Math.random() * (free.length || AGGS.length))], p = agg.p;
    downUntil[p] = sim + 6500; asked.unshift([agg]);
    log('', 'n', `Kafka: partition P${p} is choosing a new leader and takes no writes for a few seconds. The Kafka producer inside the relay waits and sends again by itself: no attempt is used, nobody has to act`);
  }

  function toggleNet() {
    netDown = !netDown;
    $('net').textContent = netDown ? 'Restore the network' : 'Cut the network';
    $('leader').disabled = $('dup').disabled = netDown;
    for (let p = 0; p < 3; p++) { lastDown[p] = isDown(p); laneHead(p); }
    log('', netDown ? 'bad' : 'ok', netDown ? 'The relay can no longer reach Kafka: every send ends in a timeout. Ten attempts last about ten minutes with the defaults, a few seconds each here. New events wait in the outbox, and the consumer keeps reading what is already in the topic' : 'The relay reaches Kafka again.' + (rblocked.some(t => t && t.state === 'retrying') ? ' The rows still retrying go out by themselves.' : '') + (rblocked.some(t => t && t.state === 'failed') ? ' The FAILED rows have no attempts left: they wait for the operator\'s Replay.' : ''));
  }

  function sendRelayPoison() {
    const free = AGGS.filter(a => !(rblocked[a.p] && rblocked[a.p].state));
    const pool = free.length ? free : AGGS;
    asked.push([pool[Math.floor(Math.random() * pool.length)], 'relay']);
  }

  function sendPoison() {
    const free = AGGS.filter(a => !poisoned[a.p]);
    const pool = free.length ? free : AGGS;
    asked.push([pool[Math.floor(Math.random() * pool.length)], 'inbox']);
  }

  function republish() {
    if (!published.length) return;
    const ev = published[Math.floor(Math.random() * published.length)];
    const tk = token(ev.agg, ev.id, ev.agg.cls + ' dup');
    const waiting = tokens.filter(t => t !== tk && t.dup && t.steps[t.i] && t.steps[t.i].rsgate).length;
    tk.dup = true; tk.pos = { x: DUP_WAIT.x, y: DUP_WAIT.y - 22 * (waiting % 3) };
    tk.steps.push({ rsgate: true }, { to: RELAY_IN, dur: 250 }, { dur: 1, on: () => attempt(tk) });
    log(ev.id, 'n', `the relay publishes <code>${ev.agg.name}</code> ${ev.id} again (it did not record the first publication)`);
  }

  function place(tk, op) {
    tk.g.setAttribute('transform', `translate(${tk.pos.x.toFixed(1)} ${tk.pos.y.toFixed(1)})`);
    tk.g.style.opacity = String(tk.hidden ? 0 : op);
  }
  function next(tk, t0) {
    tk.i++;
    const n = tk.steps[tk.i];
    if (n && !n.gate && !n.rgate && !n.park && !n.sgate && !n.rsgate && !n.hold) { n.t0 = t0; n.started = true; if (n.on && !n.path) n.on(tk); }
  }

  function advance(tk) {
    for (;;) {
      const s = tk.steps[tk.i];
      if (!s) { tk.g.remove(); return false; }
      if (s.rgate) {
        const p = tk.agg.p, q = rq[p];
        if (!s.started) { s.started = true; q.push(tk); }
        const held = isHeld(p), ahead = held ? 0 : lineAhead(tk);
        if (q[0] === tk && !rblocked[p] && !rslot && ahead === 0 && tk.pos.y === 260) {
          q.shift(); rblocked[p] = tk; rslot = tk; tk.hidden = false;
          next(tk, sim); continue;
        }
        // as many waiting rows as the drawing holds; the others are in the outbox, not drawn
        tk.hidden = held ? q.indexOf(tk) >= 7 : ahead >= 10;
        glide(tk, held ? { x: Math.max(290, 450 - SLOT * q.indexOf(tk)), y: 370 } : { x: Math.max(290, 506 - SLOT * ahead), y: 260 });
        if (!tk.hidden) tk.hidden = current.some(o => o !== tk && o.agg && !o.hidden && o.steps[o.i] && o.steps[o.i].rgate && o.id < tk.id && Math.hypot(o.pos.x - tk.pos.x, o.pos.y - tk.pos.y) < 14);
        place(tk, 1); return true;
      }
      if (s.hold) {
        if (s.hold(tk)) { next(tk, sim); continue; }
        place(tk, 1); return true;
      }
      if (s.park) {
        if (tk.resolved) { next(tk, sim); continue; }
        tk.pos = parkPos(tk.agg.p); place(tk, 1); return true;
      }
      if (s.rsgate) {
        if (!rslot && !(tk.dup && isDown(tk.agg.p))) { rslot = tk; next(tk, sim); continue; }
        place(tk, 1); return true;
      }
      if (s.gate) {
        const p = tk.agg.p, q = queue[p], key = 'C' + p;
        if (!s.started) {
          s.started = true;
          if (tk.reserved) { tk.reserved = false; tk.label.style.display = ''; next(tk, sim); continue; }
          q.push(tk);
        }
        if (q[0] === tk && !busy[p]) {
          q.shift(); busy[p] = tk; tk.hidden = false; tk.label.style.display = '';
          next(tk, sim); continue;
        }
        // a crowded lane packs its queue tighter instead of stacking events on top of each other
        const sp = SLOT, idx = q.indexOf(tk);
        tk.hidden = idx >= CAP[p];
        // in a queue only the head shows its id: the others would write over each other
        tk.label.style.display = idx === 0 ? '' : 'none';
        let target = Math.max(0, STOP[p] - sp * (Math.min(idx, CAP[p]) + 1));
        for (const o of current) if (o !== tk && o.onLane && o.agg === tk.agg && o.pubSeq < tk.pubSeq) target = Math.min(target, Math.max(0, o.laneLen - sp));
        const cur = tk.laneLen == null ? target : tk.laneLen;
        tk.laneLen = cur + Math.sign(target - cur) * Math.min(Math.abs(target - cur), 2);
        tk.pos = paths[key].getPointAtLength(tk.laneLen);
        place(tk, 1); return true;
      }
      if (!s.started) { s.started = true; s.t0 = sim; if (s.on && !s.path) s.on(tk); }
      const p = Math.min(1, (sim - s.t0) / s.dur);
      if (s.path) {
        const L0 = s.fromLane ? (s.L0 ??= (tk.laneLen || 0)) : (s.L0 || 0), L1 = lens[s.path] * (s.upto || 1);
        let len = L0 + (L1 - L0) * (s.rev ? 1 - ease(p) : ease(p));
        if (s.fromLane) tk.laneLen = len;
        if (tk.lit) {
          const trail = $('pOlit');
          if (litOwner !== tk) { litOwner = tk; trail.style.strokeDasharray = `${lens.O} ${lens.O}`; trail.classList.add('on'); }
          trail.style.strokeDashoffset = String(lens.O - len);
        }
        if (s.lane && !tk.reserved) {
          // an event goes past the end of its lane only once it holds the inbox
          const lp = tk.agg.p, free = !queue[lp].length && !busy[lp];
          if (len > STOP[lp] && free) { tk.reserved = true; busy[lp] = tk; }
          else if (!free || len > STOP[lp]) len = Math.min(len, Math.max(0, STOP[lp] - SLOT * (queue[lp].length + 1)));
        }
        if (s.lane) {
          // never closer than one slot to the event ahead on the same lane
          for (const o of current) if (o !== tk && o.onLane && o.agg === tk.agg && o.pubSeq < tk.pubSeq) len = Math.min(len, o.laneLen - SLOT);
          if (len < (tk.laneLen || 0)) len = Math.max(len, tk.laneLen - 2);
          tk.laneLen = len; tk.onLane = true;
        }
        const pt = paths[s.path].getPointAtLength(len);
        tk.pos = { x: pt.x, y: pt.y };
        if (s.lane) tk.hidden = (queue[tk.agg.p].length >= CAP[tk.agg.p] && len < SLOT) ||
          current.some(o => o !== tk && o.onLane && !o.hidden && o.agg === tk.agg && o.pubSeq < tk.pubSeq && Math.hypot(o.pos.x - pt.x, o.pos.y - pt.y) < 16);
        if (s.rlane) {
          const rp = tk.agg.p;
          tk.onB = true;
          for (const o of current) if (o !== tk && o.onB && o.agg && !isHeld(o.agg.p) && o.pos.y === 260 && o.id < tk.id) tk.pos.x = Math.min(tk.pos.x, o.pos.x - SLOT);
          if (rslot || rblocked[rp]) tk.pos.x = Math.min(tk.pos.x, 506);
          tk.hidden = tk.pos.x < 290;
        }
      }
      if (s.at) tk.pos = { x: s.at.x, y: s.at.y };
      if (s.to) {
        if (!s.from) s.from = { x: tk.pos.x, y: tk.pos.y };
        const e = ease(p);
        tk.pos = { x: s.from.x + (s.to.x - s.from.x) * e, y: s.from.y + (s.to.y - s.from.y) * e };
      }
      place(tk, s.fade ? 1 - p : 1);
      if (p < 1) return true;
      if (s.path && s.on) s.on(tk);
      next(tk, s.t0 + s.dur);
    }
  }

  function tick(dt) {
    sim += dt;
    for (let p = 0; p < 3; p++) { const d = isDown(p); if (d !== lastDown[p]) { lastDown[p] = d; laneHead(p); } }
    // an event asked for by a button leaves the producer as soon as the previous one has moved on
    if (asked.length && sim >= lastSpawn + 1600) {
      spawn(...asked.shift()); lastSpawn = sim;
      nextSpawn = Math.max(nextSpawn, sim + 1600 + Math.random() * 1000);
    }
    if (sim >= nextSpawn) {
      spawn(); lastSpawn = sim;
      if (Math.random() < .14 && !netDown) republish();
      nextSpawn = sim + 1600 + Math.random() * 1000;
    }
    const list = tokens; tokens = []; current = list;
    const alive = list.filter(advance);
    tokens = alive.concat(tokens);
  }

  // the first start warms up so the first frame already shows events in flight; a Restart by the reader
  // starts from an empty chain and fades the diagram in, so the reset is visible
  renderMarks(); stats();
  if (opts.warmUp !== false) for (let i = 0; i < 380; i++) tick(16);
  else root.querySelector('.stage svg').classList.add('fresh');
  warm = false;
  log('', 'n', 'Simulation started: three aggregates, one partition each.');

  // the pace of the whole simulation, at every speed setting: slow enough to follow one event
  const PACE = 0.36;
  let last = performance.now(), stopped = false;
  function frame(now) {
    if (stopped) return;
    const dt = Math.min(100, now - last); last = now;
    if (playing) tick(dt * speed * PACE);
    requestAnimationFrame(frame);
  }
  requestAnimationFrame(frame);

  const playBtn = $('play');
  function setPlaying(v) { playing = v; playBtn.textContent = v ? 'Pause' : 'Play'; }
  if (opts.playing != null) setPlaying(opts.playing);
  else if (window.matchMedia && matchMedia('(prefers-reduced-motion: reduce)').matches) setPlaying(false);
  if (opts.speed) { speed = opts.speed; $('speed').value = String(opts.speed); }
  if (opts.policy) $('policy').value = opts.policy;
  playBtn.addEventListener('click', () => setPlaying(!playing));
  $('dup').addEventListener('click', republish);
  $('poison').addEventListener('click', sendPoison);
  $('rpoison').addEventListener('click', sendRelayPoison);
  $('rreplay').addEventListener('click', relayReplay);
  $('rdiscard').addEventListener('click', relayDiscard);
  $('leader').addEventListener('click', leaderChange);
  $('net').addEventListener('click', toggleNet);
  $('skip').addEventListener('click', operatorSkip);
  $('mistake').addEventListener('click', humanError);
  $('speed').addEventListener('change', e => { speed = parseFloat(e.target.value) || 1; });
  $('restart').addEventListener('click', () => {
    stopped = true;
    if (opts.onRestart) opts.onRestart({ playing, speed, policy: $('policy').value });
  });
  return () => { stopped = true; };
  }

  class TandemInboxFlow extends HTMLElement {
    connectedCallback() {
      if (this.shadowRoot) return;
      const root = this.attachShadow({ mode: 'open' });
      // a click on any button replays its flash (see button.hit in the styles)
      root.addEventListener('click', e => {
        const b = e.target.closest && e.target.closest('button');
        if (!b || b.disabled) return;
        b.classList.remove('hit'); void b.offsetWidth; b.classList.add('hit');
      });
      const draw = opts => {
        root.innerHTML = '<style>' + CSS + '</style>' + HTML;
        start(root, Object.assign({}, opts, { onRestart: state => {
          draw(Object.assign(state, { warmUp: false }));
          const b = root.getElementById('restart'); b.focus(); b.classList.add('hit');
        } }));
      };
      draw({});
    }
  }

  if (!customElements.get('tandem-inbox-flow')) customElements.define('tandem-inbox-flow', TandemInboxFlow);
})();
