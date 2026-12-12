"use strict";
/* Gravity API demo — SIMULATION.
   Re-implements the SPEC.md scheduler decision in the browser against
   simulated random-walk data. Not connected to a live Gravity server.
   No external resources. */

(function () {
  var TICK_S = 0.25;          // simulated data tick interval (seconds)
  var POLL_INTERVAL_S = 1.0;  // polling baseline: 1 request/s/topic

  // Deterministic PRNG (mulberry32) so the simulation is reproducible.
  var seed = 20261212;
  function rand() {
    seed |= 0; seed = (seed + 0x6d2b79f5) | 0;
    var t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  }

  var topics = [
    { name: "price:AAPL",    unit: "",   value: 187.0, volatility: 0.0016, color: "#f2b04a", cx: 0.20, cy: 0.50 },
    { name: "sensor:temp-3", unit: "°C", value: 21.5,  volatility: 0.0007, color: "#6fd3e7", cx: 0.52, cy: 0.38 },
    { name: "load:cpu",      unit: "%",  value: 42.0,  volatility: 0.0060, color: "#b49ae0", cx: 0.82, cy: 0.55 }
  ];

  // One intent per topic, so gravity vs polling vs naive push compare
  // the same number of interested clients.
  topics.forEach(function (topic, i) {
    topic.intent = {
      id: "i" + (i + 1),
      angle: rand() * Math.PI * 2,
      lastValue: null,     // last value sent to the client
      lastSentAt: null,    // simulated time of last send
      dueSince: null,      // when it became due but budget-blocked
      flash: 0,            // 0..1 visual flash after a send
      lastReason: "—"
    };
  });

  var budget = { maxRatePerMin: 30, minChangePct: 0.5, maxStalenessS: 10 };
  var counts = { gravity: 0, polling: 0, push: 0,
                 initial: 0, change: 0, staleness: 0, budget: 0 };
  var simTime = 0;
  var tickAccumulator = 0;
  var pollAccumulator = 0;
  var burst = 0;           // decaying volatility multiplier from "Inject a burst"
  var paused = false;
  var pulses = [];         // {topic, t} inward pulse animations

  var reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)");

  var canvas, ctx, els = {};
  function $(id) { return document.getElementById(id); }

  /* ---- scheduler: mirrors SPEC.md section 5 ---- */
  function evaluateIntent(topic, now) {
    var intent = topic.intent;
    if (intent.lastValue === null) {
      send(topic, now, "initial");
      return;
    }
    var changePct = Math.abs(topic.value - intent.lastValue) /
      Math.max(Math.abs(intent.lastValue), 1e-9) * 100;
    var age = now - intent.lastSentAt;
    // gravity score (priority = 1): >= 1 means a threshold is crossed.
    var changeTerm = budget.minChangePct === 0
      ? (changePct > 0 ? Infinity : 0)
      : changePct / budget.minChangePct;
    var gravity = Math.max(changeTerm, age / budget.maxStalenessS);
    intent.gravity = gravity;

    var dueChange = budget.minChangePct === 0
      ? changePct > 0
      : changePct >= budget.minChangePct;
    var dueStaleness = age >= budget.maxStalenessS;

    if (!dueChange && !dueStaleness && intent.dueSince === null) return;
    if ((dueChange || dueStaleness) && intent.dueSince === null) {
      intent.dueSince = now;
    }
    var minInterval = 60 / budget.maxRatePerMin;
    if (age < minInterval) return; // budget-blocked: coalesce, keep latest

    var delayed = intent.dueSince !== null && intent.dueSince < now;
    var reason = delayed ? "budget" : (dueChange ? "change" : "staleness");
    send(topic, now, reason);
  }

  function send(topic, now, reason) {
    var intent = topic.intent;
    intent.lastValue = topic.value;
    intent.lastSentAt = now;
    intent.dueSince = null;
    intent.lastReason = reason;
    intent.flash = 1;
    counts.gravity += 1;
    counts[reason] += 1;
    if (!reducedMotion.matches) pulses.push({ topic: topic, t: 0 });
  }

  /* ---- simulation step ---- */
  function tick() {
    simTime += TICK_S;
    burst *= 0.92;
    topics.forEach(function (topic) {
      // Random walk; burst temporarily multiplies volatility.
      var step = (rand() * 2 - 1) * topic.volatility * (1 + burst * 14);
      topic.value = Math.max(0.01, topic.value * (1 + step));
      counts.push += 1; // naive push sends every tick
      evaluateIntent(topic, simTime);
    });
    pollAccumulator += TICK_S;
    while (pollAccumulator >= POLL_INTERVAL_S) {
      pollAccumulator -= POLL_INTERVAL_S;
      counts.polling += topics.length; // one request per topic
    }
  }

  /* ---- orbit geometry reflects the budget ----
     Tighter budget (higher rate, smaller min change, shorter staleness)
     -> closer, faster orbit. Looser -> farther, slower. */
  function orbitRadius() {
    var tightness = tightnessScore(); // 0 loose .. 1 tight
    return 122 - tightness * 62;      // 122px .. 60px
  }
  function orbitSpeed() {
    return 0.25 + tightnessScore() * 1.35; // rad/s
  }
  function tightnessScore() {
    var rate = Math.log(budget.maxRatePerMin / 2) / Math.log(240 / 2);
    var change = 1 - budget.minChangePct / 5;
    var stale = 1 - (budget.maxStalenessS - 1) / 29;
    return Math.min(1, Math.max(0, (rate + change + stale) / 3));
  }

  /* ---- drawing ---- */
  function draw(dt) {
    var w = canvas.width, h = canvas.height;
    ctx.clearRect(0, 0, w, h);

    // starfield (fixed pseudo-random points)
    ctx.fillStyle = "rgba(232,236,248,0.35)";
    for (var s = 0; s < 90; s++) {
      var sx = ((s * 197.3) % w), sy = ((s * 131.7) % h);
      ctx.fillRect(sx, sy, 1.4, 1.4);
    }

    var radius = orbitRadius();
    topics.forEach(function (topic) {
      var cx = topic.cx * w, cy = topic.cy * h;
      var intent = topic.intent;
      if (!paused && !reducedMotion.matches) {
        intent.angle += orbitSpeed() * dt;
      }
      intent.flash = Math.max(0, intent.flash - dt * 1.6);
      var ix = cx + Math.cos(intent.angle) * radius;
      var iy = cy + Math.sin(intent.angle) * radius * 0.62;

      // orbit path
      ctx.beginPath();
      ctx.ellipse(cx, cy, radius, radius * 0.62, 0, 0, Math.PI * 2);
      ctx.strokeStyle = "rgba(167,176,204,0.35)";
      ctx.lineWidth = 1;
      ctx.stroke();

      // tether, brighter right after a send
      ctx.beginPath();
      ctx.moveTo(cx, cy); ctx.lineTo(ix, iy);
      ctx.strokeStyle = "rgba(242,176,74," + (0.12 + intent.flash * 0.7) + ")";
      ctx.stroke();

      // topic centre
      var glow = 16 + intent.flash * 14;
      var grad = ctx.createRadialGradient(cx, cy, 0, cx, cy, glow * 2.2);
      grad.addColorStop(0, topic.color);
      grad.addColorStop(1, "rgba(0,0,0,0)");
      ctx.fillStyle = grad;
      ctx.beginPath(); ctx.arc(cx, cy, glow * 2.2, 0, Math.PI * 2); ctx.fill();
      ctx.fillStyle = topic.color;
      ctx.beginPath(); ctx.arc(cx, cy, 9, 0, Math.PI * 2); ctx.fill();

      // intent dot; ring when due but budget-blocked (coalescing)
      ctx.fillStyle = "#e8ecf8";
      ctx.beginPath(); ctx.arc(ix, iy, 5.5, 0, Math.PI * 2); ctx.fill();
      if (intent.dueSince !== null) {
        ctx.beginPath(); ctx.arc(ix, iy, 10, 0, Math.PI * 2);
        ctx.strokeStyle = "#f2b04a"; ctx.lineWidth = 2; ctx.stroke();
      }

      // labels
      ctx.fillStyle = "#e8ecf8";
      ctx.font = "600 15px system-ui, sans-serif";
      ctx.textAlign = "center";
      ctx.fillText(topic.name, cx, cy - 26);
      ctx.fillStyle = "#a7b0cc";
      ctx.font = "13px system-ui, sans-serif";
      ctx.fillText(topic.value.toFixed(2) + topic.unit, cx, cy + 34);
      ctx.fillText("intent " + intent.id, ix, iy - 14);
    });

    // inward pulses for sent updates
    pulses = pulses.filter(function (p) { return p.t < 1; });
    pulses.forEach(function (p) {
      p.t += dt * 1.8;
      var topic = p.topic, intent = topic.intent;
      var cx = topic.cx * w, cy = topic.cy * h;
      var ix = cx + Math.cos(intent.angle) * radius;
      var iy = cy + Math.sin(intent.angle) * radius * 0.62;
      var x = ix + (cx - ix) * p.t, y = iy + (cy - iy) * p.t;
      ctx.fillStyle = topic.color;
      ctx.beginPath(); ctx.arc(x, y, 3.5, 0, Math.PI * 2); ctx.fill();
    });
  }

  /* ---- DOM counters / topic list ---- */
  function fmt(n, digits) { return n.toFixed(digits); }
  function renderStats() {
    els.elapsed.textContent = fmt(simTime, 1);
    els.countGravity.textContent = counts.gravity;
    els.countPolling.textContent = counts.polling;
    els.countPush.textContent = counts.push;
    els.countInitial.textContent = counts.initial;
    els.countChange.textContent = counts.change;
    els.countStaleness.textContent = counts.staleness;
    els.countBudget.textContent = counts.budget;
    if (counts.push > 0) {
      var saved = Math.round((1 - counts.gravity / counts.push) * 100);
      els.savings.textContent = "Gravity sent " + saved +
        "% fewer messages than naive push so far (simulation).";
    }
    els.topicList.innerHTML = topics.map(function (topic) {
      var intent = topic.intent;
      var clientValue = intent.lastValue === null ? "—" : fmt(intent.lastValue, 2);
      var err = intent.lastValue === null ? "—"
        : fmt(Math.abs(topic.value - intent.lastValue) /
              Math.max(Math.abs(topic.value), 1e-9) * 100, 2) + "%";
      var state = intent.dueSince !== null ? "due, coalescing (rate budget)"
        : "in orbit";
      return "<li><span class=\"topic-name\">" + topic.name + "</span><br>" +
        "true value " + fmt(topic.value, 2) + topic.unit +
        " · client copy " + clientValue + topic.unit +
        " · error " + err + "<br>" +
        "<span class=\"topic-meta\">last reason: " + intent.lastReason +
        " · " + state + "</span></li>";
    }).join("");
  }

  /* ---- controls ---- */
  function readBudget() {
    budget.maxRatePerMin = Number(els.maxRate.value);
    budget.minChangePct = Number(els.minChange.value);
    budget.maxStalenessS = Number(els.maxStaleness.value);
    els.maxRateValue.textContent = budget.maxRatePerMin;
    els.minChangeValue.textContent = fmt(budget.minChangePct, 2);
    els.maxStalenessValue.textContent = budget.maxStalenessS;
  }

  function setPaused(next) {
    paused = next;
    els.pauseButton.setAttribute("aria-pressed", String(paused));
    els.pauseButton.textContent = paused ? "Resume simulation" : "Pause simulation";
  }

  function reset() {
    counts = { gravity: 0, polling: 0, push: 0,
               initial: 0, change: 0, staleness: 0, budget: 0 };
    simTime = 0; tickAccumulator = 0; pollAccumulator = 0; burst = 0;
    pulses = [];
    topics.forEach(function (topic) {
      topic.intent.lastValue = null;
      topic.intent.lastSentAt = null;
      topic.intent.dueSince = null;
      topic.intent.lastReason = "—";
    });
    renderStats();
  }

  /* ---- main loop ---- */
  var lastFrame = null;
  function frame(timestamp) {
    if (lastFrame === null) lastFrame = timestamp;
    var dt = Math.min(0.1, (timestamp - lastFrame) / 1000);
    lastFrame = timestamp;
    if (!paused) {
      tickAccumulator += dt;
      while (tickAccumulator >= TICK_S) {
        tickAccumulator -= TICK_S;
        tick();
      }
      renderStats();
    }
    draw(paused ? 0 : dt);
    window.requestAnimationFrame(frame);
  }

  function init() {
    canvas = $("stage");
    ctx = canvas.getContext("2d");
    els = {
      loading: $("loading"), stageWrap: $("stage-wrap"),
      maxRate: $("max-rate"), minChange: $("min-change"),
      maxStaleness: $("max-staleness"),
      maxRateValue: $("max-rate-value"), minChangeValue: $("min-change-value"),
      maxStalenessValue: $("max-staleness-value"),
      pauseButton: $("pause-button"), resetButton: $("reset-button"),
      burstButton: $("burst-button"),
      elapsed: $("elapsed"), countGravity: $("count-gravity"),
      countPolling: $("count-polling"), countPush: $("count-push"),
      countInitial: $("count-initial"), countChange: $("count-change"),
      countStaleness: $("count-staleness"), countBudget: $("count-budget"),
      savings: $("savings"), topicList: $("topic-list")
    };

    [els.maxRate, els.minChange, els.maxStaleness].forEach(function (input) {
      input.addEventListener("input", readBudget);
    });
    els.pauseButton.addEventListener("click", function () { setPaused(!paused); });
    els.resetButton.addEventListener("click", reset);
    els.burstButton.addEventListener("click", function () { burst = 1; });
    // Keyboard: Space on the stage toggles pause (sliders/buttons are
    // natively keyboard accessible).
    canvas.addEventListener("keydown", function (event) {
      if (event.key === " " || event.key === "Spacebar") {
        event.preventDefault();
        setPaused(!paused);
      }
    });

    readBudget();
    renderStats();
    // Loading state -> stage, once the first frame is ready.
    window.requestAnimationFrame(function () {
      els.loading.hidden = true;
      els.stageWrap.hidden = false;
      window.requestAnimationFrame(frame);
    });
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
