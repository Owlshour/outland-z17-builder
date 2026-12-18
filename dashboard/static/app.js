/* Outland Maps Final-5 Ultra-HD (z17) Real-Time Download Tracker Client
   Connects via SSE (/api/stream) with automatic reconnect & live DOM updates. */
(() => {
  "use strict";

  const state = {
    snapshot: null,
    runnerTab: "active",
    completed10Open: false,
    drawerStateCode: null,
    lastSnapshotReceivedMs: 0,
    sse: null,
  };

  function escHtml(val) {
    return String(val ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function safeHttpsUrl(val) {
    if (typeof val !== "string") return null;
    const trimmed = val.trim();
    if (!/^https:\/\//i.test(trimmed)) return null;
    try {
      const parsed = new URL(trimmed);
      if (parsed.protocol !== "https:") return null;
      return parsed.href;
    } catch {
      return null;
    }
  }

  function fmtBytes(bytes) {
    const b = Number(bytes || 0);
    if (b <= 0) return "0 B";
    if (b < 1024) return `${b} B`;
    if (b < 1024 ** 2) return `${(b / 1024).toFixed(1)} KiB`;
    if (b < 1024 ** 3) return `${(b / (1024 ** 2)).toFixed(1)} MiB`;
    if (b < 1024 ** 4) return `${(b / (1024 ** 3)).toFixed(2)} GiB`;
    return `${(b / (1024 ** 4)).toFixed(2)} TiB`;
  }

  function fmtDuration(totalSec) {
    const s = Math.max(0, Math.floor(Number(totalSec || 0)));
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    const rem = s % 60;
    if (h > 0) return `${h}h ${String(m).padStart(2, "0")}m`;
    if (m > 0) return `${m}m ${String(rem).padStart(2, "0")}s`;
    return `${rem}s`;
  }

  function fmtAge(sec) {
    const s = Math.max(0, Math.floor(Number(sec || 0)));
    if (s < 60) return `${s}s ago`;
    if (s < 3600) return `${Math.floor(s / 60)}m ago`;
    if (s < 86400) return `${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m ago`;
    return `${Math.floor(s / 86400)}d ago`;
  }

  function fmtEta(hours) {
    if (hours === 0) return "DONE ✓";
    if (hours === null || hours === undefined || !Number.isFinite(hours) || hours < 0) return "Measuring…";
    if (hours < 1) return `${Math.max(1, Math.round(hours * 60))}m`;
    if (hours < 48) {
      const h = Math.floor(hours);
      const m = Math.round((hours - h) * 60);
      return `${h}h ${String(m).padStart(2, "0")}m`;
    }
    return `${(hours / 24).toFixed(1)} days`;
  }

  function fmtUtcTime(iso) {
    if (!iso) return "—";
    try {
      const d = new Date(iso);
      return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
    } catch {
      return iso;
    }
  }

  function setSseStatus(mode, label) {
    const badge = document.getElementById("sse-badge");
    const lbl = document.getElementById("sse-label");
    if (!badge || !lbl) return;
    badge.className = `sse-badge ${mode}`;
    lbl.textContent = label;
  }

  function renderSparkline(history) {
    const svg = document.getElementById("sparkline-svg");
    if (!svg) return;
    const pts = (history || []).slice(-30);
    const w = 180;
    const h = 46;
    if (pts.length === 0) {
      svg.innerHTML = `<line x1="0" y1="${h - 4}" x2="${w}" y2="${h - 4}" stroke="rgba(148,163,184,0.25)" stroke-width="1.5"/>`;
      return;
    }
    const vals = pts.map((p) => Math.max(0, Number(p.mb_s || 0)));
    const maxV = Math.max(1.0, ...vals);
    const stepX = pts.length > 1 ? w / (pts.length - 1) : w;
    const coords = vals.map((v, i) => {
      const x = pts.length > 1 ? i * stepX : w;
      const y = h - 4 - (v / maxV) * (h - 10);
      return [Number(x.toFixed(1)), Number(y.toFixed(1))];
    });
    const lineD = coords.map((c, i) => `${i === 0 ? "M" : "L"}${c[0]},${c[1]}`).join(" ");
    const areaD = `${lineD} L${coords[coords.length - 1][0]},${h} L${coords[0][0]},${h} Z`;
    const last = coords[coords.length - 1];

    svg.innerHTML = `
      <defs>
        <linearGradient id="sparkGrad" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stop-color="#a855f7" stop-opacity="0.48"/>
          <stop offset="100%" stop-color="#22d3ee" stop-opacity="0.02"/>
        </linearGradient>
      </defs>
      <path d="${areaD}" fill="url(#sparkGrad)"/>
      <path d="${lineD}" fill="none" stroke="#22d3ee" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>
      <circle cx="${last[0]}" cy="${last[1]}" r="3" fill="#c084fc"/>
    `;
  }

  function renderHero(snap) {
    const hero = snap.hero || {};
    const fleet = snap.fleet || {};
    const health = snap.collector_health || {};
    const iso = (snap.runners && snap.runners.isolation) || {};

    const setPill = (id, cls, title) => {
      const el = document.getElementById(id);
      if (!el) return;
      el.className = `src-pill ${cls}`;
      if (title) el.title = title;
    };
    setPill("pill-r2", health.r2_ok ? "ok" : "err", health.r2_error || `Last R2 poll ${health.r2_age_sec ?? 0}s ago`);
    setPill("pill-gh", health.gh_ok ? "ok" : "warn", health.gh_error || `Last GH poll ${health.gh_age_sec ?? 0}s ago`);
    document.getElementById("pill-fleet-text").textContent = `${fleet.states_done ?? 10}/15 Done`;

    document.getElementById("last-sync-text").textContent =
      `Updated ${fmtUtcTime(snap.generated_at_utc)} • seq #${snap.seq || 0}`;

    // Card 1: Final 5 overall
    const pct = Number(hero.parts_pct || 0);
    document.getElementById("hero-parts-badge").textContent = `${pct.toFixed(1)}% parts`;
    document.getElementById("hero-live-gib").innerHTML = `${Number(hero.live_gib || 0).toFixed(2)} <span class="unit">GiB</span>`;
    document.getElementById("hero-est-gib").innerHTML =
      `/ ~${Number(hero.est_gib || 0).toFixed(1)} GiB est (<span id="hero-parts-frac">${hero.parts_done || 0}/${hero.parts_planned || 159} parts</span>)`;

    const barEl = document.getElementById("hero-progress-bar");
    barEl.style.width = `${Math.min(100, Math.max(pct, hero.parts_done > 0 ? 1.5 : 0))}%`;
    barEl.classList.toggle("active-sheen", (hero.active_runners || 0) > 0 && pct < 100);

    document.getElementById("hero-delta-15m").textContent =
      `Last 15m: +${Number(hero.bytes_last_15m_gib || 0).toFixed(2)} GiB (${hero.parts_last_15m || 0} parts)`;
    document.getElementById("hero-delta-60m").textContent =
      `Last 1h: +${Number(hero.bytes_last_60m_gib || 0).toFixed(2)} GiB`;

    // Card 2: Speed + Sparkline
    document.getElementById("hero-mb-s").innerHTML = `${Number(hero.live_mb_s || 0).toFixed(2)} <span class="unit">MB/s</span>`;
    document.getElementById("hero-gib-hr").textContent = `${Number(hero.live_gib_hr || 0).toFixed(2)} GiB/hr`;
    document.getElementById("hero-speed-sub").textContent =
      `${Number(hero.parts_per_hr || 0).toFixed(1)} parts/hr • ${hero.parts_last_60m || 0} parts in last 1h`;
    renderSparkline(snap.throughput_history || []);

    // Card 3: Verified Parts
    document.getElementById("hero-parts-count").innerHTML =
      `${hero.parts_done || 0} <span class="unit">/ ${hero.parts_planned || 159}</span>`;
    document.getElementById("hero-parts-15m").textContent = `+${hero.parts_last_15m || 0} (15m)`;
    document.getElementById("hero-parts-sub").textContent =
      `Remaining: ${hero.parts_remaining ?? 0} parts • ${hero.regions_done || 0}/${hero.regions_planned || 17} regions 100%`;

    // Card 4: Live ETA
    document.getElementById("hero-eta").textContent = fmtEta(hero.eta_hours);
    document.getElementById("hero-eta-basis").textContent = hero.eta_basis || "measuring";
    document.getElementById("hero-eta-sub").textContent =
      `${hero.active_runners || 0} active z17 runners (${hero.queued_runners || 0} queued) • threads=8`;

    // Card 5: 20-Slot Runner Headroom
    const cap = Number(iso.account_slot_cap || 20);
    const sz17 = Math.min(cap, Number(iso.z17_running || 0));
    const s35 = Math.min(cap - sz17, Number(iso.pipeline_35_running || 0) + Number(iso.other_running || 0));
    const sFree = Math.max(0, cap - sz17 - s35);
    const zQueued = Number(iso.z17_queued || 0);

    let cells = "";
    for (let i = 0; i < cap; i++) {
      let cls = "sfree";
      let tip = "Free headroom slot";
      if (i < sz17) {
        cls = "sz17";
        tip = "Final-5 Ultra-HD (z17) Active Runner";
      } else if (i < sz17 + s35) {
        cls = "s35";
        tip = "35-State Pipeline / Other Repo Runner";
      }
      cells += `<div class="slot-cell ${cls}" title="${tip}"></div>`;
    }
    document.getElementById("slot-meter").innerHTML = cells;
    document.getElementById("slots-z17").textContent = String(sz17);
    document.getElementById("slots-35").textContent = String(s35);
    document.getElementById("slots-free").textContent = String(sFree);

    const isoPill = document.getElementById("isolation-pill");
    if (zQueued === 0) {
      isoPill.className = "pill-isolated";
      isoPill.textContent = `QUEUED=0 ✓`;
    } else {
      isoPill.className = "pill-isolated warn";
      isoPill.textContent = `QUEUED=${zQueued}`;
    }

    // Card 6: 15-State Fleet Rollup
    const fleetPct = Number(fleet.fleet_pct || 66.7);
    document.getElementById("fleet-states-pill").textContent = `${fleet.states_done ?? 10}/15 DONE`;
    document.getElementById("fleet-gib").textContent = `${Number(fleet.live_gib || 0).toFixed(1)} GiB`;
    document.getElementById("fleet-pct").textContent = `${fleetPct.toFixed(1)}%`;
    document.getElementById("fleet-bar").style.width = `${Math.min(100, fleetPct)}%`;
    document.getElementById("fleet-sub").textContent =
      `10 done (${Number(fleet.completed_10_gib || 0).toFixed(0)} GiB) + final 5 (~${Number(fleet.est_gib || 0).toFixed(0)} GiB total)`;
  }

  function renderFiveStates(snap) {
    const states = snap.states || [];
    const grid = document.getElementById("five-states-grid");

    grid.innerHTML = states.map((s) => {
      const pct = Number(s.pct || 0);
      const isComplete = s.status === "complete";
      const isActive = s.is_active;
      const masterFill = isComplete ? "fill-emerald" : "fill-violet";
      const statusChip = isComplete
        ? `<span class="done-chip">100% LIVE</span>`
        : (isActive ? `<span class="live-chip">${s.active_runners} LIVE</span>` : "");

      const regsHtml = (s.regions || []).map((rg) => {
        const rPct = Number(rg.pct || 0);
        const rDone = rg.status === "complete";
        const rAct = rg.status === "active";
        const rFill = rDone ? "fill-emerald" : (rAct ? "fill-cyan active-sheen" : "fill-violet");
        const valText = rDone ? `${rg.parts_done}/${rg.parts_planned} ✓` : `${rg.parts_done}/${rg.parts_planned}p`;
        return `
          <div class="reg-track-row" title="${escHtml(rg.title)} — ${rg.parts_done}/${rg.parts_planned} parts (${rg.gib} GiB)">
            <span class="reg-lbl"><i class="reg-dot ${escHtml(rg.status)}"></i>${escHtml(rg.id.toUpperCase())}</span>
            <div class="progress-track xs">
              <div class="progress-fill ${rFill}" style="width: ${rPct > 0 ? Math.max(rPct, 3) : 0}%;"></div>
            </div>
            <span class="reg-val ${rDone ? "ok" : ""}">${escHtml(valText)}</span>
          </div>
        `;
      }).join("");

      return `
        <article class="state-hero-card status-${escHtml(s.status)}" data-state="${escHtml(s.code)}" role="button" tabindex="0">
          <div>
            <div class="state-card-head">
              <div class="state-card-id">
                <span class="state-badge st-${escHtml(s.code)}">${escHtml(s.postal)}</span>
                <span class="state-name" title="${escHtml(s.name)}">${escHtml(s.name)}</span>
              </div>
              <span class="state-pct-big">${pct.toFixed(1)}%</span>
            </div>

            <div class="state-sub-row mono" style="margin-top:6px;">
              <span>${s.parts_done}/${s.parts_planned} parts${s.parts_remaining > 0 ? ` • ${s.parts_remaining} left` : ""}</span>
              ${statusChip || `<span>${s.regions_done}/${s.regions_planned} reg</span>`}
            </div>

            <div class="progress-track md" style="margin: 8px 0 10px;">
              <div class="progress-fill ${masterFill} ${isActive && !isComplete ? "active-sheen" : ""}" style="width: ${pct > 0 ? Math.max(pct, 2) : 0}%;"></div>
            </div>

            <div class="region-bars">${regsHtml}</div>
          </div>

          <div class="state-card-foot mono">
            <span>${Number(s.live_gib || 0).toFixed(2)} / ~${Number(s.est_gib || 0).toFixed(1)} GiB</span>
            <span class="${s.has_manifest ? "pill-ok" : "muted"}">${s.has_manifest ? "manifest ✓" : "no manifest"}</span>
          </div>
        </article>
      `;
    }).join("");

    // Collapsible 10 Completed States Drawer
    const comp10 = (snap.fleet && snap.fleet.completed_10) || [];
    document.getElementById("completed10-summary").textContent =
      `${comp10.length} states • ${Number((snap.fleet && snap.fleet.completed_10_gib) || 0).toFixed(2)} GiB verified on R2`;
    document.getElementById("completed-10-grid").innerHTML = comp10.map((c) => `
      <div class="done-state-tile">
        <div class="done-state-top">
          <span><strong>${escHtml(c.postal)}</strong> ${escHtml(c.name)}</span>
          <span class="pill-ok mono">100%</span>
        </div>
        <div class="progress-track xs">
          <div class="progress-fill fill-emerald" style="width: 100%;"></div>
        </div>
        <div class="muted small mono" style="margin-top:5px;">
          ${Number(c.z17_gib || 0).toFixed(2)} GiB${c.z17_files ? ` • ${c.z17_files} files` : ""}
        </div>
      </div>
    `).join("");
  }

  function renderRunners(snap) {
    const runners = snap.runners || {};
    const active = runners.active_jobs || [];
    const recent = runners.recent_jobs || [];
    const regions = snap.regions || [];

    const countEl = document.getElementById("active-runners-count");
    countEl.textContent = `${active.length} active`;
    countEl.className = `count-pill ${active.length > 0 ? "live" : ""}`;

    const renderJobRow = (j, isLive) => {
      const stCode = j.state || "";
      const stBadge = stCode
        ? `<span class="state-badge st-${escHtml(stCode)}">${escHtml(stCode.toUpperCase())}</span>`
        : `<span class="state-badge">Z17</span>`;
      const regBadge = j.region
        ? `<span class="track-badge tb-reg">${escHtml(j.region.toUpperCase())}</span>`
        : `<span class="track-badge tb-${escHtml(j.kind || "z17")}">${escHtml(j.kind || "z17")}</span>`;
      const isRunning = j.status === "in_progress";
      const pct = isLive ? Number(j.display_pct ?? 12) : 100;
      const statusText = isLive
        ? (isRunning ? "RUNNING" : "QUEUED")
        : String(j.conclusion || j.status || "done").toUpperCase();
      const statusPillCls = isLive
        ? (isRunning ? "pill-ok" : "pill-warn")
        : (j.conclusion === "success" ? "pill-ok" : (j.conclusion === "cancelled" ? "pill-warn" : "pill-err"));
      const elapsedAttr = isLive && isRunning ? `data-elapsed-base="${j.elapsed_sec}"` : "";
      const partsNote = (j.parts_planned !== undefined)
        ? `${j.parts_done}/${j.parts_planned} parts live in R2 (${Number(j.region_gib || 0).toFixed(2)} GiB) • ${escHtml(j.current_step)}`
        : `Step ${j.steps_done}/${j.steps_total}: ${escHtml(j.current_step)}`;
      const fillCls = j.conclusion === "failure"
        ? "fill-rose"
        : (j.kind === "manifest" ? "fill-emerald" : "fill-violet");
      const jobUrl = safeHttpsUrl(j.html_url);

      return `
        <div class="runner-row ${isRunning ? "running" : ""}">
          <div class="runner-row-top">
            <div class="runner-id-group">
              ${stBadge}
              ${regBadge}
              <span class="runner-shard">${escHtml(j.shard_label || j.name)}</span>
            </div>
            <div class="runner-right mono">
              <span class="${statusPillCls}">${escHtml(statusText)}</span>
              <span class="live-elapsed" ${elapsedAttr}>${fmtDuration(j.elapsed_sec)}</span>
              ${jobUrl ? `<a class="gh-link" href="${escHtml(jobUrl)}" target="_blank" rel="noopener noreferrer">GHA ↗</a>` : ""}
            </div>
          </div>
          <div class="progress-track sm">
            <div class="progress-fill ${fillCls} ${isRunning ? "active-sheen" : ""}" style="width: ${Math.min(100, Math.max(pct, 3))}%;"></div>
          </div>
          <div class="runner-step-meta mono">
            <span>${partsNote}</span>
            <span>${pct.toFixed(0)}%</span>
          </div>
        </div>
      `;
    };

    const activeEl = document.getElementById("runners-tab-active");
    activeEl.innerHTML = active.length > 0
      ? active.map((j) => renderJobRow(j, true)).join("")
      : `<div class="empty-state">No z17 runners currently in flight. Waiting for next wave dispatch or all 5 states complete!</div>`;

    const recentEl = document.getElementById("runners-tab-recent");
    recentEl.innerHTML = recent.length > 0
      ? recent.map((j) => renderJobRow(j, false)).join("")
      : `<div class="empty-state">No recent completed z17 jobs yet.</div>`;

    // Region Matrix (17 regions)
    const matrixEl = document.getElementById("runners-tab-matrix");
    matrixEl.innerHTML = `
      <table class="files-table">
        <thead>
          <tr>
            <th>State / Reg</th>
            <th>Region Coverage</th>
            <th>Parts</th>
            <th>Progress</th>
            <th>Live GiB</th>
            <th>Status</th>
          </tr>
        </thead>
        <tbody>
          ${regions.map((r) => {
            const stCls = r.status === "complete" ? "pill-ok" : (r.status === "active" ? "badge-accent" : "pill-warn");
            const stTxt = r.status === "complete" ? "100% DONE" : (r.status === "active" ? "RUNNING" : r.status.toUpperCase());
            const runnerUrl = safeHttpsUrl(r.runner_url);
            return `
              <tr style="cursor:pointer;" data-open-state="${escHtml(r.state)}">
                <td class="mono" style="white-space:nowrap;">
                  <span class="state-badge st-${escHtml(r.state)}">${escHtml(r.postal)}</span>
                  <strong style="margin-left:5px;">${escHtml(r.id.toUpperCase())}</strong>
                </td>
                <td>${escHtml(r.short_title)}</td>
                <td class="mono" style="white-space:nowrap;">${r.parts_done}/${r.parts_planned}</td>
                <td style="min-width:90px;">
                  <div class="progress-track xs">
                    <div class="progress-fill ${r.status === "complete" ? "fill-emerald" : (r.status === "active" ? "fill-cyan active-sheen" : "fill-violet")}" style="width:${r.pct}%;"></div>
                  </div>
                </td>
                <td class="mono" style="white-space:nowrap;">${Number(r.gib || 0).toFixed(2)} GiB</td>
                <td class="mono" style="white-space:nowrap;">
                  <span class="${stCls}">${stTxt}</span>
                  ${runnerUrl ? ` <a class="gh-link" href="${escHtml(runnerUrl)}" target="_blank" rel="noopener noreferrer" onclick="event.stopPropagation()">↗</a>` : ""}
                </td>
              </tr>
            `;
          }).join("")}
        </tbody>
      </table>
    `;
  }

  function renderArrivals(snap) {
    const list = snap.recent_arrivals || [];
    document.getElementById("arrivals-count").textContent = `${list.length} latest`;
    const el = document.getElementById("arrivals-list");
    if (list.length === 0) {
      el.innerHTML = `<div class="empty-state">Waiting for R2 z17 part arrivals...</div>`;
      return;
    }
    el.innerHTML = list.map((a) => `
      <div class="arrival-row" data-open-state="${escHtml(a.state)}" title="r2://outland-${escHtml(a.state)}-packs/${escHtml(a.name)}">
        <div class="arrival-left">
          <span class="state-badge st-${escHtml(a.state)}">${escHtml(a.postal)}</span>
          <span class="arrival-name">${escHtml(a.name)}</span>
        </div>
        <div class="arrival-right">
          <span>${fmtBytes(a.size_bytes)}</span>
          <span class="muted">${fmtAge(a.age_sec)}</span>
        </div>
      </div>
    `).join("");
  }

  async function openStateDrawer(stCode) {
    state.drawerStateCode = stCode;
    document.getElementById("drawer-backdrop").classList.remove("hidden");
    document.getElementById("state-drawer").classList.remove("hidden");
    const badge = document.getElementById("drawer-postal");
    badge.textContent = stCode.toUpperCase();
    badge.className = `state-badge lg st-${stCode}`;
    document.getElementById("drawer-body").innerHTML = `<div class="empty-state">Loading live R2 parts for ${escHtml(stCode.toUpperCase())}...</div>`;

    try {
      const resp = await fetch(`/api/state/${encodeURIComponent(stCode)}`, { cache: "no-store" });
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
      const d = await resp.json();
      if (state.drawerStateCode !== stCode) return;
      renderDrawerContent(d);
    } catch (err) {
      document.getElementById("drawer-body").innerHTML = `<div class="empty-state">Failed to load state details: ${escHtml(err.message)}</div>`;
    }
  }

  function renderDrawerContent(d) {
    const badge = document.getElementById("drawer-postal");
    badge.textContent = d.postal;
    badge.className = `state-badge lg st-${d.code}`;
    document.getElementById("drawer-name").textContent = d.name;
    document.getElementById("drawer-bucket").textContent = `r2://${d.bucket}`;
    document.getElementById("drawer-subtitle").textContent =
      `${d.parts_done}/${d.parts_planned} z17 parts (${d.pct}%) • ${Number(d.live_gib || 0).toFixed(2)} GiB / ~${Number(d.est_gib || 0).toFixed(1)} GiB est • avg ${Number(d.avg_part_gib || 0).toFixed(2)} GiB/part • ${Number(d.tiles_planned || 0).toLocaleString()} tiles`;

    const regsHtml = (d.regions || []).map((rg) => {
      const isDone = rg.status === "complete";
      const isAct = rg.status === "active";
      const boxCls = isDone ? "is-complete" : (isAct ? "is-active" : "");
      const fillCls = isDone ? "fill-emerald" : (isAct ? "fill-cyan active-sheen" : "fill-violet");
      const chipsHtml = (rg.parts || []).map((p) => {
        const tip = p.done
          ? `${p.filename} — ${fmtBytes(p.size_bytes)} (${p.last_modified || "live"})`
          : `${p.filename} — pending`;
        return `<span class="part-chip ${p.done ? "done" : ""}" title="${escHtml(tip)}">${escHtml(p.label)}</span>`;
      }).join("");

      const rgRunnerUrl = safeHttpsUrl(rg.runner_url);

      return `
        <div class="drawer-reg-box ${boxCls}">
          <div class="card-head" style="margin-bottom:4px;">
            <div>
              <strong>${escHtml(rg.title)}</strong>
              <div class="muted small">${escHtml(rg.subtitle)}</div>
            </div>
            <div class="mono" style="text-align:right;">
              <strong>${rg.parts_done}/${rg.parts_planned}</strong> (${rg.pct}%)
              <div class="muted small">${Number(rg.gib || 0).toFixed(2)} GiB${rgRunnerUrl ? ` • <a class="gh-link" href="${escHtml(rgRunnerUrl)}" target="_blank" rel="noopener noreferrer">GHA ↗</a>` : ""}</div>
            </div>
          </div>
          <div class="progress-track sm">
            <div class="progress-fill ${fillCls}" style="width:${rg.pct}%;"></div>
          </div>
          <div class="part-chips">${chipsHtml}</div>
        </div>
      `;
    }).join("");

    const files = d.files || [];
    const filesHtml = files.length > 0
      ? `<table class="files-table">
          <thead><tr><th>PMTiles File</th><th>Reg</th><th>Size</th><th>Uploaded (UTC)</th></tr></thead>
          <tbody>
            ${files.map((f) => `
              <tr>
                <td class="file-key-cell">${escHtml(f.name)}</td>
                <td><span class="track-badge tb-reg">${escHtml((f.region || "").toUpperCase())}</span></td>
                <td class="mono" style="white-space:nowrap;">${fmtBytes(f.size_bytes)}</td>
                <td class="mono muted" style="white-space:nowrap;">${escHtml((f.last_modified || "—").replace("T", " ").replace("Z", ""))}</td>
              </tr>
            `).join("")}
          </tbody>
        </table>`
      : `<div class="empty-state">No z17 PMTiles uploaded yet for ${escHtml(d.name)}.</div>`;

    document.getElementById("drawer-body").innerHTML = `
      <div>
        <div class="eyebrow" style="margin-bottom:8px;">Region-by-Region Part Matrix (Green = Verified Live in R2)</div>
        <div class="drawer-reg-list">${regsHtml}</div>
      </div>

      <div>
        <div class="eyebrow" style="margin-bottom:8px;">Live R2 Ultra-HD (z17) Files (${files.length})</div>
        ${filesHtml}
      </div>
    `;
  }

  function closeStateDrawer() {
    state.drawerStateCode = null;
    document.getElementById("drawer-backdrop").classList.add("hidden");
    document.getElementById("state-drawer").classList.add("hidden");
  }

  function applySnapshot(snap) {
    if (!snap || typeof snap !== "object") return;
    state.snapshot = snap;
    state.lastSnapshotReceivedMs = Date.now();
    renderHero(snap);
    renderFiveStates(snap);
    renderRunners(snap);
    renderArrivals(snap);
    if (state.drawerStateCode) {
      fetch(`/api/state/${encodeURIComponent(state.drawerStateCode)}`, { cache: "no-store" })
        .then((r) => (r.ok ? r.json() : null))
        .then((d) => { if (d && state.drawerStateCode === d.code) renderDrawerContent(d); })
        .catch(() => {});
    }
  }

  function connectStream() {
    if (state.sse) {
      try { state.sse.close(); } catch {}
    }
    setSseStatus("connecting", "CONNECTING");
    const es = new EventSource("/api/stream");
    state.sse = es;

    es.addEventListener("open", () => setSseStatus("live", "LIVE STREAM"));
    es.addEventListener("snapshot", (ev) => {
      setSseStatus("live", "LIVE STREAM");
      try {
        applySnapshot(JSON.parse(ev.data));
      } catch (err) {
        console.error("Failed parsing SSE snapshot:", err);
      }
    });
    es.onerror = () => setSseStatus("connecting", "RECONNECTING...");
  }

  async function fetchInitial() {
    try {
      const resp = await fetch("/api/live", { cache: "no-store" });
      if (resp.ok) applySnapshot(await resp.json());
    } catch {}
  }

  // Smooth 1-second local elapsed timer tick for live runners
  setInterval(() => {
    if (!state.lastSnapshotReceivedMs) return;
    const delta = Math.floor((Date.now() - state.lastSnapshotReceivedMs) / 1000);
    if (delta <= 0) return;
    document.querySelectorAll(".live-elapsed[data-elapsed-base]").forEach((el) => {
      const base = Number(el.getAttribute("data-elapsed-base") || 0);
      el.textContent = fmtDuration(base + delta);
    });
  }, 1000);

  // UI Bindings
  document.getElementById("btn-refresh").addEventListener("click", async () => {
    const btn = document.getElementById("btn-refresh");
    btn.textContent = "↻ Polling...";
    try {
      await fetch("/api/refresh", { method: "POST" });
      setTimeout(fetchInitial, 1200);
    } finally {
      setTimeout(() => { btn.textContent = "↻ Refresh"; }, 1400);
    }
  });

  document.getElementById("btn-toggle-completed10").addEventListener("click", () => {
    state.completed10Open = !state.completed10Open;
    document.getElementById("completed-drawer").classList.toggle("hidden", !state.completed10Open);
    document.getElementById("btn-toggle-completed10").textContent =
      state.completed10Open ? "Hide 10 Completed States ✓ ▴" : "Show 10 Completed States ✓ ▾";
  });

  document.querySelectorAll("[data-runner-tab]").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.runnerTab = btn.getAttribute("data-runner-tab");
      document.querySelectorAll("[data-runner-tab]").forEach((b) => b.classList.toggle("active", b === btn));
      ["active", "recent", "matrix"].forEach((t) => {
        document.getElementById(`runners-tab-${t}`).classList.toggle("hidden", t !== state.runnerTab);
      });
    });
  });

  document.getElementById("five-states-grid").addEventListener("click", (ev) => {
    const card = ev.target.closest(".state-hero-card");
    if (card) openStateDrawer(card.getAttribute("data-state"));
  });

  document.getElementById("five-states-grid").addEventListener("keydown", (ev) => {
    if (ev.key === "Enter" || ev.key === " ") {
      const card = ev.target.closest(".state-hero-card");
      if (card) {
        ev.preventDefault();
        openStateDrawer(card.getAttribute("data-state"));
      }
    }
  });

  document.addEventListener("click", (ev) => {
    const trigger = ev.target.closest("[data-open-state]");
    if (trigger) openStateDrawer(trigger.getAttribute("data-open-state"));
  });

  document.getElementById("btn-close-drawer").addEventListener("click", closeStateDrawer);
  document.getElementById("drawer-backdrop").addEventListener("click", closeStateDrawer);
  document.addEventListener("keydown", (ev) => {
    if (ev.key === "Escape" && state.drawerStateCode) closeStateDrawer();
  });

  fetchInitial();
  connectStream();
})();
