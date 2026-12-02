// Rendering and interaction for the architecture site. Content comes from content.js (bilingual),
// real run output from data.js. No dependencies.
(function () {
  "use strict";

  const C = window.SOF_CONTENT;
  const RUN = window.SOF_RUN || { run_id: "", executions: [], steps: [], events: [] };
  const REPO = "https://github.com/jneless/sandbox-on-flink";

  // The language choice is a per-viewer convenience; the page works without storage.
  const store = {
    get(key) {
      try {
        return window.localStorage.getItem(key);
      } catch (e) {
        return null;
      }
    },
    set(key, value) {
      try {
        window.localStorage.setItem(key, value);
      } catch (e) {
        /* ignore */
      }
    },
  };

  const state = {
    lang: store.get("sof.lang") === "zh" ? "zh" : "en", // English unless the viewer chose Chinese before
    component: "enumerator",
    step: 0,
    tab: "what",
    fault: 1,
    model: "all",
    exec: null,
    task: -1,
  };

  // ---------------------------------------------------------------- helpers
  const t = (v) => (v == null ? "" : typeof v === "string" ? v : v[state.lang] != null ? v[state.lang] : v.en);
  const esc = (s) =>
    String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  const rich = (v) => esc(t(v)).replace(/`([^`]+)`/g, "<code>$1</code>");
  const byId = (id) => document.getElementById(id);
  const statusTag = (s) => `<span class="tag tag-${s}">${esc(t(C.ui["status." + s]))}</span>`;
  const focusSel = (selector) => {
    const el = document.querySelector(selector);
    if (el) el.focus({ preventScroll: true });
  };

  const stepsOf = (executionId) => RUN.steps.filter((s) => s.execution_id === executionId).sort((a, b) => a.step_id - b.step_id);
  const eventsOf = (executionId) => RUN.events.filter((e) => e.execution_id === executionId).sort((a, b) => a.ts - b.ts);
  const findExec = (task, model, status) =>
    RUN.executions.find((x) => x.task_id === task && x.model_name === model && (!status || x.status === status));

  // ---------------------------------------------------------------- chrome
  function renderChrome() {
    document.documentElement.lang = state.lang === "zh" ? "zh-CN" : "en";
    document.title = state.lang === "zh" ? "sandbox-on-flink · 架构讲解" : "sandbox-on-flink · Architecture";
    document.querySelectorAll("[data-i18n]").forEach((el) => {
      el.textContent = t(C.ui[el.dataset.i18n]);
    });
    document.querySelectorAll("[data-lang]").forEach((el) => {
      el.setAttribute("aria-pressed", String(el.dataset.lang === state.lang));
    });
  }

  // ---------------------------------------------------------------- hero and why
  function renderHero() {
    const H = C.hero;
    byId("hero-root").innerHTML = `
      <div class="hero-grid">
        <div>
          <p class="kicker">${esc(t(H.kicker))}</p>
          <h1>${esc(t(H.title))}</h1>
          <p class="lead">${esc(t(H.lead))}</p>
          <p class="terms">${esc(t(H.terms))}</p>
          <div class="cta">
            <a class="btn btn-primary" href="#walkthrough">${esc(t(H.cta1))}</a>
            <a class="btn" href="#mvp">${esc(t(H.cta2))}</a>
          </div>
        </div>
        <figure class="card yaml-card">
          <figcaption>${esc(t(H.yamlLabel))} · benchmark.yaml</figcaption>
          <pre class="code"><code>${esc(C.yaml)}</code></pre>
        </figure>
      </div>
      <div class="facts">
        ${H.facts.map((f) => `<div class="card fact"><h3>${esc(t(f.title))}</h3><p>${esc(t(f.body))}</p></div>`).join("")}
      </div>`;
  }

  function renderWhy() {
    const W = C.why;
    byId("why-root").innerHTML = `
      <h2>${esc(t(W.title))}</h2>
      <p class="intro">${esc(t(W.intro))}</p>
      <div class="table-wrap why-table">
        <table>
          <thead><tr>${W.cols.map((c) => `<th>${esc(t(c))}</th>`).join("")}</tr></thead>
          <tbody>
            ${W.rows
              .map(
                (r) => `<tr>
                  <td>${esc(t(r.problem))}</td>
                  <td>${esc(t(r.answer))}${r.note ? `<span class="why-note">${esc(t(r.note))}</span>` : ""}</td>
                  <td>${statusTag(r.status)}</td>
                </tr>`
              )
              .join("")}
          </tbody>
        </table>
      </div>`;
  }

  // ---------------------------------------------------------------- layers
  function renderLayers() {
    const Ly = C.layers;
    const band = (b) => `
      <div class="band band-${b.id}">
        <div class="band-head">
          <div class="band-name">${esc(t(b.name))}</div>
          <div class="band-owner">${esc(t(b.owner))}</div>
          <p class="band-sees">${esc(t(b.sees))}</p>
        </div>
        <div class="band-body">
          ${b.groups
            .map(
              (g) => `<div class="group">
                ${g.name ? `<div class="group-name">${esc(t(g.name))}</div>` : ""}
                <div class="chips">
                  ${g.items
                    .map(
                      (id) =>
                        `<button type="button" class="chip${id === state.component ? " active" : ""}" data-component="${id}" aria-pressed="${id === state.component}">${esc(t(Ly.components[id].name))}</button>`
                    )
                    .join("")}
                </div>
              </div>`
            )
            .join("")}
        </div>
      </div>`;

    const comp = Ly.components[state.component];
    const owner = Ly.bands.find((b) => b.groups.some((g) => g.items.includes(state.component)));
    byId("layers-root").innerHTML = `
      <h2>${esc(t(Ly.title))}</h2>
      <p class="intro">${esc(t(Ly.intro))}</p>
      <div class="layers-grid">
        <div class="bands">${Ly.bands.map(band).join("")}</div>
        <aside class="card detail" aria-live="polite">
          <span class="tag tag-${owner.id}">${esc(t(owner.name))} · ${esc(t(owner.owner))}</span>
          <h3>${esc(t(comp.name))}</h3>
          <h4>${esc(t(Ly.labels.role))}</h4>
          <p>${rich(comp.role)}</p>
          <h4>${esc(t(Ly.labels.points))}</h4>
          <ul class="bullets">${comp.points.map((p) => `<li>${rich(p)}</li>`).join("")}</ul>
          <h4>${esc(t(Ly.labels.poc))}</h4>
          <p>${rich(comp.poc)}</p>
          <h4>${esc(t(Ly.labels.prod))}</h4>
          <p>${rich(comp.prod)}</p>
        </aside>
      </div>
      <div class="rules">${Ly.rules.map((r) => `<div class="card rule">${rich(r)}</div>`).join("")}</div>`;
  }

  // ---------------------------------------------------------------- walkthrough diagram
  const GEOM = {
    nodes: {
      yaml: { x: 150, y: 30, w: 190, h: 46 },
      tables: { x: 820, y: 30, w: 190, h: 46 },
      service: { x: 30, y: 150, w: 180, h: 50 },
      compiler: { x: 30, y: 250, w: 180, h: 50 },
      enumerator: { x: 270, y: 164, w: 210, h: 52 },
      reader: { x: 270, y: 274, w: 170, h: 44 },
      sink: { x: 820, y: 274, w: 180, h: 44 },
      driver: { x: 270, y: 336, w: 170, h: 44 },
      sandbox: { x: 500, y: 336, w: 200, h: 44 },
      registry: { x: 330, y: 440, w: 170, h: 44 },
      llm: { x: 545, y: 440, w: 170, h: 44 },
      k8s: { x: 800, y: 440, w: 210, h: 44 },
    },
    edges: {
      "yaml-service": { d: "M180,76 V150" },
      "service-compiler": { d: "M120,200 V250" },
      "compiler-enum": { d: "M210,275 H232 V190 H270" },
      "enum-reader": { d: "M355,216 V274", both: true },
      "reader-driver": { d: "M355,318 V336" },
      "driver-sandbox": { d: "M440,358 H500", both: true },
      "sandbox-llm": { d: "M610,380 V440", both: true },
      "registry-sandbox": { d: "M470,440 V409 H530 V380" },
      "reader-sink": { d: "M440,296 H820", label: "records", lx: 630, ly: 289 },
      "sink-tables": { d: "M910,274 V76" },
      "k8s-tm": { d: "M905,440 V390", dashed: true, label: "hosts", lx: 915, ly: 420, anchor: "start" },
    },
  };

  function diagramSvg(step) {
    const D = C.diagram;
    const nodesOn = new Set(step.nodes);
    const edgesOn = new Set(step.edges);

    const edge = (id) => {
      const g = GEOM.edges[id];
      const on = edgesOn.has(id);
      const marker = on ? "url(#arr-on)" : "url(#arr)";
      const label = g.label
        ? `<text class="edge-label" x="${g.lx}" y="${g.ly}" text-anchor="${g.anchor || "middle"}">${esc(t(D.edgeLabels[g.label]))}</text>`
        : "";
      return `<g class="edge ${on ? "active" : "dim"}${g.dashed ? " dashed" : ""}">
        <path d="${g.d}" marker-end="${marker}"${g.both ? ` marker-start="${marker}"` : ""}></path>${label}</g>`;
    };

    const node = (id) => {
      const g = GEOM.nodes[id];
      const n = D.nodes[id];
      const cx = g.x + g.w / 2;
      const titleY = n.sub ? g.y + g.h * 0.44 : g.y + g.h / 2 + 5;
      const sub = n.sub ? `<text class="node-sub" x="${cx}" y="${g.y + g.h * 0.8}" text-anchor="middle">${esc(t(n.sub))}</text>` : "";
      return `<g class="node ${nodesOn.has(id) ? "active" : "dim"}">
        <rect x="${g.x}" y="${g.y}" width="${g.w}" height="${g.h}" rx="9"></rect>
        <text class="node-title" x="${cx}" y="${titleY}" text-anchor="middle">${esc(t(n.title))}</text>${sub}</g>`;
    };

    return `<svg class="diagram" viewBox="0 0 1040 508" role="img" aria-label="${esc(t(step.title))}: ${esc(t(step.summary))}">
      <defs>
        <marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path class="arr" d="M0,0 L10,5 L0,10 z"></path></marker>
        <marker id="arr-on" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path class="arr-on" d="M0,0 L10,5 L0,10 z"></path></marker>
      </defs>
      <rect class="d-band" x="8" y="8" width="1024" height="84" rx="10"></rect>
      <rect class="d-band" x="8" y="104" width="1024" height="296" rx="10"></rect>
      <rect class="d-band" x="8" y="412" width="1024" height="88" rx="10"></rect>
      <text class="d-band-label user" x="22" y="29">${esc(t(D.bands.user))}</text>
      <text class="d-band-label platform" x="22" y="125">${esc(t(D.bands.platform))}</text>
      <text class="d-band-label infra" x="22" y="433">${esc(t(D.bands.infra))}</text>
      <rect class="d-box" x="250" y="134" width="250" height="98" rx="9"></rect>
      <text class="d-box-label" x="262" y="153">${esc(t(D.boxes.jm))}</text>
      <rect class="d-box" x="250" y="246" width="770" height="144" rx="9"></rect>
      <text class="d-box-label" x="1008" y="380" text-anchor="end">${esc(t(D.boxes.tm))}</text>
      ${Object.keys(GEOM.edges).map(edge).join("")}
      ${Object.keys(GEOM.nodes).map(node).join("")}
    </svg>`;
  }

  // Samples that are rebuilt from the exported tables instead of being typed in.
  const generated = {
    atifStep() {
      const ex = findExec("fix-script", "mock-good", "COMPLETED");
      if (!ex) return "";
      const rows = stepsOf(ex.execution_id);
      const s = rows.find((r) => r.tool_calls_json && r.tool_calls_json.indexOf("sed") >= 0) || rows.find((r) => r.tool_calls_json);
      if (!s) return "";
      const step = {
        step_id: s.step_id,
        timestamp: new Date(s.ts).toISOString(),
        source: s.source,
        model_name: s.step_model_name,
        message: s.message,
      };
      if (s.reasoning_content) step.reasoning_content = s.reasoning_content;
      step.tool_calls = JSON.parse(s.tool_calls_json);
      if (s.observation_json) step.observation = JSON.parse(s.observation_json);
      step.metrics = {
        prompt_tokens: s.prompt_tokens,
        completion_tokens: s.completion_tokens,
        cached_tokens: s.cached_tokens,
        cost_usd: s.cost_usd,
      };
      return JSON.stringify(step, null, 2);
    },
    resultRow() {
      const ex = findExec("fix-script", "mock-good", "COMPLETED");
      if (!ex) return "";
      const row = {
        run_id: ex.run_id,
        trial_id: ex.trial_id,
        execution_id: ex.execution_id,
        status: ex.status,
        reward: ex.reward,
        started_at: new Date(ex.started_at).toISOString(),
        finished_at: new Date(ex.finished_at).toISOString(),
        agent_duration_ms: ex.agent_duration_ms,
        total_steps: ex.total_steps,
        total_prompt_tokens: ex.total_prompt_tokens,
        total_completion_tokens: ex.total_completion_tokens,
        total_cost_usd: ex.total_cost_usd,
        atif_schema_version: ex.atif_schema_version,
      };
      const events = eventsOf(ex.execution_id);
      const t0 = events.length ? events[0].ts : 0;
      const lines = events.map((e) => `+${String(e.ts - t0).padStart(5, " ")} ms  ${e.phase}`);
      return `# trial_executions\n${JSON.stringify(row, null, 2)}\n\n# trial_events\n${lines.join("\n")}`;
    },
  };

  function renderWalk() {
    const W = C.walkthrough;
    const steps = W.steps;
    const step = steps[state.step];

    const stepList = steps
      .map(
        (s, i) => `<li><button type="button" class="step-btn${i === state.step ? " active" : i < state.step ? " done" : ""}" data-step="${i}"${
          i === state.step ? ' aria-current="step"' : ""
        }><span class="step-num">${i + 1}</span><span class="step-title">${esc(t(s.title))}</span></button></li>`
      )
      .join("");

    const tabs = ["what", "data", "fail", "code"]
      .map(
        (id) =>
          `<button type="button" role="tab" class="tab${id === state.tab ? " active" : ""}" data-tab="${id}" aria-selected="${id === state.tab}">${esc(t(W.tabs[id]))}</button>`
      )
      .join("");

    let body = "";
    if (state.tab === "what") {
      body = `<ul class="bullets">${step.what.map((b) => `<li>${rich(b)}</li>`).join("")}</ul>`;
    } else if (state.tab === "data") {
      const code = step.sample.gen ? generated[step.sample.gen]() : step.sample.code;
      body = `<p class="sample-label">${esc(t(step.sample.label))}</p><pre class="code"><code>${esc(code)}</code></pre>`;
    } else if (state.tab === "fail") {
      body = `<p>${rich(step.fail)}</p>`;
    } else {
      body = `<ul class="files">${step.code
        .map((f) => `<li><a href="${REPO}/blob/main/${esc(f)}" target="_blank" rel="noopener">${esc(f)}</a></li>`)
        .join("")}</ul>`;
    }

    byId("walk-root").innerHTML = `
      <h2>${esc(t(W.title))}</h2>
      <p class="intro">${esc(t(W.intro))}</p>
      <div class="walk">
        <ol class="walk-steps" id="walk-steps">${stepList}</ol>
        <div class="walk-main">
          <div class="diagram-wrap">${diagramSvg(step)}</div>
          <div class="card step-card">
            <div class="step-meta">
              <span>${esc(t(W.stepWord))} ${state.step + 1} ${esc(t(W.of))} ${steps.length}</span>
              <span class="tag tag-${step.layer}">${esc(t(W.layerNames[step.layer]))}</span>
            </div>
            <h3>${esc(t(step.title))}</h3>
            <p class="step-summary">${esc(t(step.summary))}</p>
            <div class="tabs" role="tablist">${tabs}</div>
            <div class="tab-body" role="tabpanel">${body}</div>
            <div class="step-nav">
              <button type="button" class="btn" data-step-nav="-1"${state.step === 0 ? " disabled" : ""}>← ${esc(t(W.prev))}</button>
              <span class="hint">← →</span>
              <button type="button" class="btn btn-primary" data-step-nav="1"${state.step === steps.length - 1 ? " disabled" : ""}>${esc(t(W.next))} →</button>
            </div>
          </div>
        </div>
      </div>`;

    // Keep the active step visible in the horizontal step strip on narrow screens, without moving the page.
    const list = byId("walk-steps");
    const active = list.querySelector(".step-btn.active");
    if (active && list.scrollWidth > list.clientWidth) {
      list.scrollLeft = active.offsetLeft - list.offsetLeft - (list.clientWidth - active.offsetWidth) / 2;
    }
    // Where the diagram is wider than its frame, bring the highlighted nodes into view.
    const wrap = document.querySelector("#walk-root .diagram-wrap");
    if (wrap && wrap.scrollWidth > wrap.clientWidth && step.nodes.length) {
      const boxes = step.nodes.map((id) => GEOM.nodes[id]);
      const left = Math.min.apply(null, boxes.map((b) => b.x));
      const right = Math.max.apply(null, boxes.map((b) => b.x + b.w));
      const scale = wrap.scrollWidth / 1040;
      wrap.scrollLeft = Math.max(0, ((left + right) / 2) * scale - wrap.clientWidth / 2);
    }
  }

  function goStep(index, focusSelector) {
    const last = C.walkthrough.steps.length - 1;
    const next = Math.max(0, Math.min(last, index));
    if (next === state.step) return;
    state.step = next;
    renderWalk();
    if (focusSelector) {
      const el = document.querySelector(focusSelector);
      // A disabled button cannot take focus; fall back to the current step.
      focusSel(el && !el.disabled ? focusSelector : `[data-step="${state.step}"]`);
    }
  }

  // ---------------------------------------------------------------- failures
  function renderFaults() {
    const F = C.faults;
    const sc = F.scenarios[state.fault];
    // Chains 1 and 2 share TaskManager A; chain 3 runs on TaskManager B.
    const tms = [
      { name: F.tmNames[0], chains: [0, 1] },
      { name: F.tmNames[1], chains: [2] },
    ];
    const chain = (i) => `
      <div class="chain ${sc.chains[i]}">
        <span class="chain-name">${esc(t(F.chainWord))} ${i + 1}</span>
        <span class="op">TrialSource</span><span class="arrow">→</span>
        <span class="op">Writer</span><span class="arrow">→</span>
        <span class="op">Committer</span>
        <span class="chain-state">${esc(t(F.chainStates[sc.chains[i]]))}</span>
      </div>`;

    byId("faults-root").innerHTML = `
      <h2>${esc(t(F.title))}</h2>
      <p class="intro">${esc(t(F.intro))}</p>
      <div class="faults">
        <div class="fault-list">
          ${F.scenarios
            .map(
              (s, i) =>
                `<button type="button" class="fault-btn${i === state.fault ? " active" : ""}" data-fault="${i}" aria-pressed="${i === state.fault}"><strong>${esc(
                  t(s.title)
                )}</strong><span>${esc(t(s.sub))}</span></button>`
            )
            .join("")}
        </div>
        <div class="card fault-panel" aria-live="polite">
          <div class="chains">
            ${tms
              .map((tm) => {
                const lost = tm.chains.every((i) => sc.chains[i] === "restart") && state.fault === 2;
                return `<div class="tm${lost ? " lost" : ""}"><div class="tm-name">${esc(t(tm.name))}</div>${tm.chains.map(chain).join("")}</div>`;
              })
              .join("")}
          </div>
          <div class="fault-facts">
            <div><h4>${esc(t(F.labels.flink))}</h4><p>${esc(t(sc.flink))}</p></div>
            <div><h4>${esc(t(F.labels.impact))}</h4><p>${esc(t(sc.impact))}</p></div>
          </div>
          <div class="fault-evidence">
            <h4>${esc(t(F.labels.evidence))} ${statusTag(sc.status)}</h4>
            <p>${esc(t(sc.evidence))}</p>
          </div>
        </div>
      </div>
      <p class="card note">${esc(t(F.note))}</p>`;
  }

  // ---------------------------------------------------------------- MVP
  const fmtReward = (r) => (r == null ? "–" : `<span class="reward-${r >= 1 ? "1" : "0"}">${Number(r).toFixed(1)}</span>`);
  const fmtTokens = (x) => {
    const n = (x.total_prompt_tokens || 0) + (x.total_completion_tokens || 0);
    return n ? String(n) : "–";
  };
  const fmtDuration = (x) => (x.started_at && x.finished_at ? ((x.finished_at - x.started_at) / 1000).toFixed(1) + " s" : "–");

  function visibleExecutions() {
    return RUN.executions.filter((x) => state.model === "all" || x.model_name === state.model);
  }

  function execDetail(x) {
    const B = C.mvp.browser;
    if (!x) return "";
    const events = eventsOf(x.execution_id);
    const t0 = events.length ? events[0].ts : 0;
    const steps = stepsOf(x.execution_id);
    const stepHtml = steps
      .map((s) => {
        const calls = s.tool_calls_json ? JSON.parse(s.tool_calls_json) : [];
        const obs = s.observation_json ? JSON.parse(s.observation_json) : null;
        const io = calls
          .map((c, i) => {
            const out = obs && obs.results && obs.results[i] ? obs.results[i].content : "";
            const cmd = c.arguments && c.arguments.command != null ? c.arguments.command : JSON.stringify(c.arguments);
            return `<div><div class="io-label">${esc(c.function_name || t(B.command))}</div><pre class="code"><code>${esc(cmd)}</code></pre></div>
              <div><div class="io-label">${esc(t(B.output))}</div><pre class="code"><code>${esc(out)}</code></pre></div>`;
          })
          .join("");
        const tokens =
          s.prompt_tokens != null ? `<span>${s.prompt_tokens} + ${s.completion_tokens} ${esc(t(B.tokens))}</span>` : "";
        return `<li class="traj-step">
          <div class="traj-head"><span class="src src-${esc(s.source)}">${esc(s.source)}</span><span>#${s.step_id}</span>${tokens}</div>
          <p class="traj-msg">${esc(s.message || "")}</p>
          ${io ? `<div class="traj-io">${io}</div>` : ""}
        </li>`;
      })
      .join("");

    return `
      <div class="exec-head">${esc(x.trial_id)} · ${esc(x.execution_id)}</div>
      <p class="small">${esc(x.status)}${x.error_message ? " · " + esc(x.error_message) : ""}</p>
      <h4>${esc(t(B.phases))}</h4>
      <div class="phases">${events.map((e) => `<span class="phase">${esc(e.phase)}<em>+${e.ts - t0} ms</em></span>`).join("")}</div>
      <h4>${esc(t(B.trajectory))} · ${esc(x.atif_schema_version || "")}</h4>
      ${stepHtml ? `<ol class="traj">${stepHtml}</ol>` : `<p class="small">${esc(t(B.noSteps))}</p>`}`;
  }

  function renderMvp() {
    const M = C.mvp;
    const B = M.browser;
    const rows = visibleExecutions();
    if (!rows.some((x) => x.execution_id === state.exec)) {
      const preferred = rows.find((x) => x.task_id === "fix-script" && x.status === "COMPLETED") || rows[0];
      state.exec = preferred ? preferred.execution_id : null;
    }
    const selected = rows.find((x) => x.execution_id === state.exec);
    const models = ["all"].concat(Array.from(new Set(RUN.executions.map((x) => x.model_name))));

    byId("mvp-root").innerHTML = `
      <h2>${esc(t(M.title))}</h2>
      <p class="intro">${esc(t(M.intro))}</p>

      <h3>${esc(t(M.flowTitle))}</h3>
      <div class="flow">${M.flow
        .map((f, i) => `${i ? '<span class="flow-arrow">→</span>' : ""}<span class="flow-item">${esc(t(f))}</span>`)
        .join("")}</div>

      <h3>${esc(t(M.numbersTitle))}</h3>
      <div class="numbers">${M.numbers
        .map((n) => `<div class="card number"><strong>${esc(n.value)}</strong><span>${esc(t(n.label))}</span></div>`)
        .join("")}</div>

      <div class="two-col">
        <div>
          <h3>${esc(t(M.tasksTitle))}</h3>
          <p class="small" style="margin-bottom:12px">${esc(t(M.tasksIntro))}</p>
          <ul class="checklist">
            ${M.tasks
              .map(
                (task, i) => `<li class="check${i === state.task ? " open" : ""}">
                  <button type="button" class="check-btn" data-task="${i}" aria-expanded="${i === state.task}">
                    <span class="check-mark" aria-hidden="true">✓</span><span>${esc(t(task.title))}</span><span class="check-caret" aria-hidden="true">›</span>
                  </button>
                  ${i === state.task ? `<p class="check-detail">${rich(task.detail)}</p>` : ""}
                </li>`
              )
              .join("")}
          </ul>
        </div>
        <div>
          <h3>${esc(t(M.modelsTitle))}</h3>
          <div class="card side-card">
            <ul class="plain-list">${M.models
              .map((m) => `<li><code>${esc(m.name)}</code> ${esc(t(m.behaviour))} → <strong>${esc(t(m.result))}</strong></li>`)
              .join("")}</ul>
          </div>
          <h3>${esc(t(M.notCoveredTitle))}</h3>
          <div class="card side-card">
            <ul class="plain-list">${M.notCovered.map((n) => `<li>${esc(t(n))}</li>`).join("")}</ul>
          </div>
        </div>
      </div>

      <h3>${esc(t(M.browserTitle))}</h3>
      <p class="small">${esc(t(M.browserIntro))} <code>${esc(RUN.run_id)}</code></p>
      <div class="filters">${models
        .map(
          (m) =>
            `<button type="button" class="filter${m === state.model ? " active" : ""}" data-model="${esc(m)}" aria-pressed="${m === state.model}">${
              m === "all" ? esc(t(B.all)) : esc(m)
            }</button>`
        )
        .join("")}</div>
      <div class="browser">
        <div class="table-wrap">
          <table class="exec-table">
            <thead><tr>
              <th>${esc(t(B.cols.task))}</th><th>${esc(t(B.cols.execution))}</th><th>${esc(t(B.cols.status))}</th>
              <th class="num">${esc(t(B.cols.reward))}</th><th class="num">${esc(t(B.cols.steps))}</th><th class="num">${esc(t(B.cols.tokens))}</th><th class="num">${esc(
      t(B.cols.duration)
    )}</th>
            </tr></thead>
            <tbody>
              ${rows
                .map(
                  (x) => `<tr class="${x.execution_id === state.exec ? "active" : ""}" data-exec="${esc(x.execution_id)}">
                    <td><div>${esc(x.task_id)}</div><div class="cell-sub">${esc(x.model_name)}</div></td>
                    <td><button type="button" class="exec-link" data-exec="${esc(x.execution_id)}">${esc(x.execution_id)}</button>${
                    x.retries_used ? ` <span class="small">${esc(t(B.retryOf))} ${x.retries_used}</span>` : ""
                  }</td>
                    <td><span class="st st-${esc(x.status)}">${esc(x.status)}</span></td>
                    <td class="num">${fmtReward(x.reward)}</td>
                    <td class="num">${x.total_steps == null ? "–" : x.total_steps}</td>
                    <td class="num">${fmtTokens(x)}</td>
                    <td class="num">${fmtDuration(x)}</td>
                  </tr>`
                )
                .join("")}
            </tbody>
          </table>
        </div>
        <div class="card exec-detail" aria-live="polite">${execDetail(selected)}</div>
      </div>

      <h3>${esc(t(M.compareTitle))}</h3>
      <div class="table-wrap">
        <table>
          <thead><tr>${M.compareCols.map((c) => `<th>${esc(t(c))}</th>`).join("")}</tr></thead>
          <tbody>${M.compare.map((r) => `<tr>${r.map((c, i) => `<td${i === 0 ? ' style="font-weight:600"' : ""}>${esc(t(c))}</td>`).join("")}</tr>`).join("")}</tbody>
        </table>
      </div>
      <p class="small" style="margin-top:10px">${esc(t(M.compareNote))}</p>

      <h3>${esc(t(M.runTitle))}</h3>
      <p class="small" style="margin-bottom:10px">${esc(t(M.runIntro))}</p>
      <pre class="code"><code>${esc(M.runCode)}</code></pre>`;
  }

  // ---------------------------------------------------------------- next
  function renderNext() {
    const N = C.next;
    byId("next-root").innerHTML = `
      <h2>${esc(t(N.title))}</h2>
      <h3>${esc(t(N.roadmapTitle))}</h3>
      <div class="roadmap">${N.roadmap
        .map((m) => `<div class="card milestone ${m.state}"><h4>${esc(t(m.name))}</h4><p>${esc(t(m.body))}</p></div>`)
        .join("")}</div>
      <h3>${esc(t(N.questionsTitle))}</h3>
      <p class="small">${esc(t(N.questionsIntro))}</p>
      <ol class="questions">${N.questions.map((q) => `<li>${esc(t(q))}</li>`).join("")}</ol>
      <p style="margin-top:28px"><a class="btn" href="${REPO}/blob/main/docs/design.md" target="_blank" rel="noopener">${esc(t(N.docLink))} →</a></p>`;
  }

  function renderAll() {
    renderChrome();
    renderHero();
    renderWhy();
    renderLayers();
    renderWalk();
    renderFaults();
    renderMvp();
    renderNext();
  }

  // ---------------------------------------------------------------- events
  document.addEventListener("click", (event) => {
    const el = event.target.closest("[data-lang],[data-component],[data-step],[data-step-nav],[data-tab],[data-fault],[data-model],[data-exec],[data-task]");
    if (!el) return;
    const d = el.dataset;
    if ("lang" in d) {
      if (d.lang !== state.lang) {
        state.lang = d.lang;
        store.set("sof.lang", state.lang);
        renderAll();
      }
    } else if ("component" in d) {
      state.component = d.component;
      renderLayers();
      focusSel(`[data-component="${state.component}"]`);
    } else if ("stepNav" in d) {
      goStep(state.step + Number(d.stepNav), `[data-step-nav="${d.stepNav}"]`);
    } else if ("step" in d) {
      goStep(Number(d.step), `[data-step="${d.step}"]`);
    } else if ("tab" in d) {
      state.tab = d.tab;
      renderWalk();
      focusSel(`[data-tab="${state.tab}"]`);
    } else if ("fault" in d) {
      state.fault = Number(d.fault);
      renderFaults();
      focusSel(`[data-fault="${state.fault}"]`);
    } else if ("model" in d) {
      state.model = d.model;
      renderMvp();
      focusSel(`[data-model="${state.model}"]`);
    } else if ("exec" in d) {
      state.exec = d.exec;
      renderMvp();
      focusSel(`button[data-exec="${state.exec}"]`);
    } else if ("task" in d) {
      const index = Number(d.task);
      state.task = state.task === index ? -1 : index;
      renderMvp();
      focusSel(`[data-task="${index}"]`);
    }
  });

  // Arrow keys step through the walkthrough while focus is inside it.
  document.addEventListener("keydown", (event) => {
    if (event.key !== "ArrowLeft" && event.key !== "ArrowRight") return;
    if (event.altKey || event.ctrlKey || event.metaKey) return;
    const target = event.target;
    if (!target || !target.closest || !target.closest("#walkthrough")) return;
    event.preventDefault();
    const next = state.step + (event.key === "ArrowRight" ? 1 : -1);
    goStep(next, `[data-step="${Math.max(0, Math.min(C.walkthrough.steps.length - 1, next))}"]`);
  });

  renderAll();
})();
