(function () {
  const MAX_POINTS = 60;
  const latHistory = [];
  const rpsHistory = [];

  const latCanvas = document.getElementById("latencyCanvas");
  const rpsCanvas = document.getElementById("rpsCanvas");
  const latCtx = latCanvas.getContext("2d");
  const rpsCtx = rpsCanvas.getContext("2d");

  async function refreshOverviewAndTables() {
    try {
      const [ov, alertsRes] = await Promise.all([
        fetch("/api/overview").then((r) => r.json()),
        fetch("/api/anomalies?limit=25").then((r) => r.json()),
      ]);

      document.getElementById("kpi-events").textContent = ov.pipeline.total_cleaned;
      document.getElementById("kpi-dedup").textContent =
        `${ov.pipeline.duplicates_dropped} duplicates · ${ov.pipeline.dead_letter_count} DLQ`;
      document.getElementById("kpi-anomalies").textContent = ov.detector.total_anomalies;
      document.getElementById("kpi-unack").textContent =
        `${ov.storage.unacknowledged_alerts} unacknowledged`;
      document.getElementById("kpi-broker").textContent =
        `${ov.broker.total_published} published`;

      const svcMap = ov.detector.services || {};
      const readyCount = Object.values(svcMap).filter((s) => s.ml_model_ready).length;
      document.getElementById("kpi-ml").textContent =
        readyCount > 0 ? `${readyCount}/${Object.keys(svcMap).length} READY` : "WARMING UP";

      renderWindows(ov.rollups || []);
      renderAlerts(alertsRes.anomalies || []);
    } catch (err) {
      console.warn("Overview refresh error:", err);
    }
  }

  function renderWindows(rollups) {
    const tbody = document.getElementById("windows-tbody");
    tbody.innerHTML = "";
    rollups.forEach((w) => {
      const tr = document.createElement("tr");
      const errColor = w.avg_error_rate > 0.05 ? "color:#9E3B24;font-weight:700" : "color:#6C6E36";
      tr.innerHTML = `
        <td><strong>${escapeHtml(w.service)}</strong></td>
        <td>${w.event_count}</td>
        <td>${w.avg_latency_ms} ms</td>
        <td>${w.p95_latency_ms} ms</td>
        <td>${w.avg_rps}</td>
        <td style="${errColor}">${(w.avg_error_rate * 100).toFixed(2)}%</td>
        <td>${w.avg_cpu_pct}%</td>
      `;
      tbody.appendChild(tr);
    });
  }

  function renderAlerts(alerts) {
    const feed = document.getElementById("alerts-feed");
    feed.innerHTML = "";
    if (alerts.length === 0) {
      feed.innerHTML = `<p class="muted">No anomalies detected yet. Inject a fault above to test live alerting.</p>`;
      return;
    }
    alerts.forEach((a) => {
      const item = document.createElement("div");
      item.className = `alert-item ${a.acknowledged ? "ack" : ""}`;
      item.innerHTML = `
        <div class="alert-top">
          <span><strong>${escapeHtml(a.service)}</strong> (${escapeHtml(a.region)}) · <span class="sev-badge sev-${a.severity}">${a.severity}</span></span>
          ${a.acknowledged ? `<span class="muted">Acked</span>` : `<button class="btn-ack" data-id="${a.id}">Ack</button>`}
        </div>
        <div class="muted">
          Driver: <strong>${escapeHtml(a.top_feature)}</strong> | Z=${a.max_z_score} | IsoScore=${a.isolation_score} | Detectors: ${(a.detectors || []).join(", ")}
        </div>
      `;
      const ackBtn = item.querySelector(".btn-ack");
      if (ackBtn) {
        ackBtn.addEventListener("click", async () => {
          await fetch(`/api/anomalies/${a.id}/ack`, { method: "POST" });
          refreshOverviewAndTables();
        });
      }
      feed.appendChild(item);
    });
  }

  function drawLineChart(ctx, canvas, series, color, fillColor, labelFormatter) {
    const w = canvas.width;
    const h = canvas.height;
    ctx.clearRect(0, 0, w, h);

    // Subtle warm grid
    ctx.strokeStyle = "rgba(103, 86, 71, 0.14)";
    ctx.lineWidth = 1;
    for (let i = 1; i < 4; i++) {
      const y = (h / 4) * i;
      ctx.beginPath();
      ctx.moveTo(0, y);
      ctx.lineTo(w, y);
      ctx.stroke();
    }

    if (series.length < 2) return;
    const maxVal = Math.max(10, ...series.map((p) => p.val)) * 1.15;
    const stepX = (w - 24) / (MAX_POINTS - 1);

    // Soft area fill under line
    ctx.fillStyle = fillColor;
    ctx.beginPath();
    series.forEach((pt, idx) => {
      const x = 12 + idx * stepX;
      const y = h - 16 - (pt.val / maxVal) * (h - 32);
      if (idx === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    const lastX = 12 + (series.length - 1) * stepX;
    ctx.lineTo(lastX, h - 16);
    ctx.lineTo(12, h - 16);
    ctx.closePath();
    ctx.fill();

    // Primary stroke
    ctx.strokeStyle = color;
    ctx.lineWidth = 2.2;
    ctx.beginPath();
    series.forEach((pt, idx) => {
      const x = 12 + idx * stepX;
      const y = h - 16 - (pt.val / maxVal) * (h - 32);
      if (idx === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.stroke();

    // Anomaly points in warm rust
    series.forEach((pt, idx) => {
      if (pt.anomaly) {
        const x = 12 + idx * stepX;
        const y = h - 16 - (pt.val / maxVal) * (h - 32);
        ctx.fillStyle = "#9E3B24";
        ctx.beginPath();
        ctx.arc(x, y, 5, 0, Math.PI * 2);
        ctx.fill();
        ctx.strokeStyle = "#FAF7F1";
        ctx.lineWidth = 1.5;
        ctx.stroke();
      }
    });

    ctx.fillStyle = "#675647";
    ctx.font = "600 11px monospace";
    ctx.fillText(`Peak: ${labelFormatter(maxVal / 1.15)}`, 10, 16);
  }

  function pushSample(evt, scoring) {
    latHistory.push({ val: evt.latency_ms, anomaly: scoring.is_anomaly });
    if (latHistory.length > MAX_POINTS) latHistory.shift();

    rpsHistory.push({ val: evt.requests_per_sec, anomaly: scoring.is_anomaly });
    if (rpsHistory.length > MAX_POINTS) rpsHistory.shift();

    document.getElementById("latest-latency").textContent = `${evt.latency_ms} ms (${evt.service})`;
    document.getElementById("latest-rps").textContent =
      `${evt.requests_per_sec} rps · err ${(evt.error_rate * 100).toFixed(1)}%`;

    drawLineChart(
      latCtx,
      latCanvas,
      latHistory,
      "#675647",
      "rgba(227, 189, 144, 0.28)",
      (v) => `${v.toFixed(0)} ms`
    );
    drawLineChart(
      rpsCtx,
      rpsCanvas,
      rpsHistory,
      "#6C6E36",
      "rgba(223, 211, 181, 0.35)",
      (v) => `${v.toFixed(0)} rps`
    );
  }

  function connectStream() {
    const badge = document.getElementById("stream-badge");
    const source = new EventSource("/api/stream");
    source.onopen = () => {
      badge.textContent = "STREAM: LIVE (SSE)";
    };
    source.onmessage = (e) => {
      const msg = JSON.parse(e.data);
      if (msg.type === "telemetry_tick") {
        pushSample(msg.event, msg.scoring);
      }
    };
    source.onerror = () => {
      badge.textContent = "STREAM: RECONNECTING...";
    };
  }

  document.querySelectorAll(".btn-inject").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const service = document.getElementById("inject-service").value;
      const anomaly_type = btn.dataset.type;
      await fetch("/api/inject", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ anomaly_type, service, duration_events: 6 }),
      });
      setTimeout(refreshOverviewAndTables, 500);
    });
  });

  document.getElementById("btn-retrain").addEventListener("click", async () => {
    const res = await fetch("/api/pipeline/retrain", { method: "POST" }).then((r) => r.json());
    alert("Retrained IsolationForest models: " + JSON.stringify(res.retrained_services));
    refreshOverviewAndTables();
  });

  function escapeHtml(s) {
    return String(s || "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  }

  // Hydrate initial history then connect live SSE
  fetch("/api/events?limit=50")
    .then((r) => r.json())
    .then((d) => {
      (d.events || []).forEach((ev) => pushSample(ev, { is_anomaly: !!ev.is_anomaly }));
    });
  refreshOverviewAndTables();
  setInterval(refreshOverviewAndTables, 2000);
  connectStream();
})();
