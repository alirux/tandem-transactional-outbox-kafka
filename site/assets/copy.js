/*
 * A "Copy" button on every code example marked <pre class="copy">: the ones a reader runs or pastes into a
 * build. It copies the text of the example and nothing else. Without a clipboard (an old browser, a page not
 * served over HTTPS) no button is added.
 *
 * Usage: <script src="/assets/copy.js" defer></script>
 */
(function () {
  if (!navigator.clipboard) return;
  document.querySelectorAll('pre.copy').forEach(function (pre) {
    var box = document.createElement('div');
    box.className = 'copybox';
    pre.replaceWith(box);
    box.append(pre);
    var button = document.createElement('button');
    button.type = 'button';
    button.className = 'copybtn';
    button.textContent = 'Copy';
    // read aloud when the label changes
    button.setAttribute('aria-live', 'polite');
    var timer;
    button.addEventListener('click', function () {
      navigator.clipboard.writeText(pre.textContent.trim()).then(
        function () { button.textContent = 'Copied'; },
        function () { button.textContent = 'Not copied'; }
      ).then(function () {
        clearTimeout(timer);
        timer = setTimeout(function () { button.textContent = 'Copy'; }, 1600);
      });
    });
    box.append(button);
  });
})();
