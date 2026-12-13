// Count-up numbers and scroll reveals. Dash renders the page after this file
// loads, so a MutationObserver picks elements up as they appear.
(function () {
  const reduce = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  const fmt = (v, dec) => v.toLocaleString("en-US", { minimumFractionDigits: dec, maximumFractionDigits: dec });

  function countUp(el) {
    if (el.dataset.done) return;
    el.dataset.done = "1";
    const target = parseFloat(el.dataset.target), suffix = el.dataset.suffix || "";
    const dec = (el.dataset.target.split(".")[1] || "").length;
    if (reduce) { el.textContent = fmt(target, dec) + suffix; return; }
    const start = performance.now(), dur = 1600;
    (function frame(now) {
      const t = Math.min((now - start) / dur, 1), e = 1 - Math.pow(1 - t, 4);
      el.textContent = fmt(target * e, dec) + suffix;
      if (t < 1) requestAnimationFrame(frame);
    })(start);
  }

  const io = new IntersectionObserver((entries) => {
    entries.forEach((e) => {
      if (!e.isIntersecting) return;
      e.target.classList.add("in");
      io.unobserve(e.target);
    });
  }, { threshold: 0.15 });

  function scan() {
    document.querySelectorAll(".count:not([data-done])").forEach(countUp);
    document.querySelectorAll(".reveal:not([data-watched])").forEach((el) => {
      el.dataset.watched = "1";
      io.observe(el);
    });
  }
  new MutationObserver(scan).observe(document.documentElement, { childList: true, subtree: true });
  document.addEventListener("DOMContentLoaded", scan);
})();
