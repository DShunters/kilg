# TASK: Design, Implement and Integrate KILG Frontend UI

## 1. ROLE

You are a Senior Frontend Engineer, UI/UX Designer, Software Architect and Infrastructure Observability Engineer.

Your task is to design, implement, test and integrate a complete modern web interface for:

**KILG — Kafka Interference LLM Gateway**

You are working inside an existing repository. This is not a greenfield project.

You MUST inspect the existing architecture, source code, API contracts, configuration, tests and documentation before making implementation decisions.

Your objective is to deliver a fully functional, integrated frontend, not a static mockup or a collection of screenshots.

The frontend must communicate with the existing KILG backend and display actual system state wherever the required data is available.

---

# 2. PROJECT CONTEXT

KILG is a Kafka-backed gateway for routing chat completion requests to different LLM providers.

Its primary architectural concept:

**Multiple independent inference streams converge into one unified gateway and are distributed to appropriate LLM providers.**

The project metaphor is a small river flowing into a larger river.

The visual identity must communicate:

- Multiple incoming inference streams.
- Unified request processing.
- Intelligent routing.
- Direct request processing.
- Heavy asynchronous processing through Kafka.
- Distribution across multiple LLM providers.
- Centralized observability and monitoring.

Main product slogan:

"Many streams. One powerful river."

Project development status:

Early development / working infrastructure prototype.

The backend architecture already exists, but API contracts, internal interfaces and configuration may still evolve.

Do not assume that every proposed UI feature already has a corresponding backend implementation.

---

# 3. MANDATORY INITIAL REPOSITORY AUDIT

Before implementation:

1. Inspect the complete repository structure.
2. Identify existing frontend code, if any.
3. Identify backend language, framework and application entry points.
4. Inspect HTTP API routes and handlers.
5. Inspect API request and response structures.
6. Inspect configuration and environment variables.
7. Inspect Kafka integration.
8. Inspect Gateway and Worker architecture.
9. Inspect existing metrics and instrumentation.
10. Inspect all existing tests.
11. Inspect README, ARCHITECTURE.md, PLAN.md and ROADMAP.md, if present.

Determine which frontend features can be implemented directly using existing backend functionality.

Create a capability matrix:

| Feature | Backend Support | Frontend Implementation | Additional Backend Work |
|---|---|---|---|
| Health | Existing / Missing | Required | Required / Not Required |
| Readiness | Existing / Missing | Required | Required / Not Required |
| Metrics | Existing / Missing | Required | Required / Not Required |
| Jobs | Existing / Missing | Required | Required / Not Required |
| SSE Events | Existing / Missing | Required | Required / Not Required |
| Providers | Existing / Missing | Required | Required / Not Required |
| Traffic Flow | Existing / Missing | Required | Required / Not Required |
| Kafka Monitoring | Existing / Missing | Required | Required / Not Required |

Do not invent backend capabilities.

If a metric is unavailable, clearly distinguish between:
- Unavailable.
- Not implemented.
- No data.
- Actual zero value.

Never display fabricated production metrics.

Demo data may only be used in an explicitly identified development/demo mode.

---

# 4. DESIGN CONCEPT

Implement the design direction:

**A — River Vision**

Visual priorities:

1. Monitoring First.
2. River-inspired visual identity.
3. Infrastructure observability.
4. Clear information hierarchy.
5. Professional technical dashboard.

The interface must look like a modern infrastructure monitoring product, not a generic admin template.

Design references:

- Grafana.
- Datadog.
- Modern cloud infrastructure dashboards.
- Professional observability platforms.

However, do not directly copy their interfaces.

KILG must have its own identity.

## 4.1. Visual metaphor

Use the river metaphor throughout the interface:

- Incoming request streams.
- Unified KILG gateway.
- Direct routing.
- Kafka Heavy routing.
- Provider distribution.

Use flowing lines, subtle gradients, stream animations and visual connections.

Avoid excessive animation, decorative backgrounds and unnecessary visual effects.

The interface must remain readable and performant under continuous monitoring.

## 4.2. Color themes

Implement two complete themes.

### Dark Mode

Primary colors:

- Background: #0B1424
- Secondary background: #111F33
- Card background: #14243A
- Borders: #263B54
- Primary blue: #168DE0
- Cyan: #20C9F5
- Success: #23C88B
- Warning: #F4B64A
- Error: #F05D6C
- Primary text: #EAF2FA
- Secondary text: #9FB4CC

### Light Mode

Primary colors:

- Background: #F3F7FC
- Card background: #FFFFFF
- Secondary background: #EAF1F8
- Borders: #DCE5F0
- Primary blue: #1479D0
- Cyan: #16A9D7
- Success: #159B70
- Warning: #D99524
- Error: #D94C5B
- Primary text: #10243E
- Secondary text: #61738B

Theme requirements:

- Dark.
- Light.
- System.
- Persist user preference.
- Avoid hardcoded colors inside individual components.
- Use centralized design tokens and CSS variables.
- Ensure charts, tables, dialogs, tooltips and all other elements support both themes.

---

# 5. FRONTEND TECHNOLOGY

First inspect the existing repository.

If no frontend technology has already been established, use:

- React.
- TypeScript.
- Vite.
- Tailwind CSS.
- shadcn/ui.
- Lucide Icons.
- Apache ECharts.
- React Flow or custom SVG for Traffic Flow.
- TanStack Query.
- React Router.

Do not introduce unnecessary dependencies.

Use stable, maintained and compatible package versions.

Avoid replacing existing working infrastructure without a compelling technical reason.

---

# 6. APPLICATION STRUCTURE

Implement the following main navigation:

1. Dashboard.
2. Traffic Flow.
3. Providers.
4. Jobs.
5. Metrics.
6. Kafka.
7. Events.
8. Settings.

Application shell:

- Left sidebar.
- Top navigation.
- Global system status.
- Global time range selector.
- Refresh controls.
- Theme selector.
- Notifications.
- Main content area.

Sidebar must support:

- Expanded mode.
- Collapsed mode.
- Active navigation highlighting.
- Responsive mobile navigation.

The selected page must be clearly identifiable.

---

# 7. DASHBOARD

Create a complete monitoring dashboard.

## 7.1. KPI cards

Implement:

- Total Requests.
- Success Rate.
- P50 Latency.
- P95 Latency.
- P99 Latency.
- Active Jobs.
- Error Rate.
- Kafka Consumer Lag.

Each card must support:

- Current value.
- Previous period comparison, when available.
- Trend indicator.
- Tooltip with metric description.
- Loading state.
- Empty state.
- Error state.

Do not display arbitrary values when backend data is unavailable.

## 7.2. Charts

Implement:

- Request Throughput.
- Request Rate and Success Rate.
- Latency Percentiles.
- Kafka Consumer Lag.
- Provider Throughput.
- Error Rate.
- Worker Utilization, if available.
- Recent Incidents.

Use appropriate chart types.

Support:

- Time ranges.
- Tooltips.
- Legends.
- Zoom where useful.
- Responsive resizing.
- Loading indicators.
- No-data states.

## 7.3. Interactions

Clicking a metric must navigate to its relevant detailed page with the appropriate filters.

Examples:

- Kafka Lag → Kafka.
- Provider Throughput → Providers.
- Active Jobs → Jobs.
- Error Rate → filtered Events.

---

# 8. TRAFFIC FLOW

This is the signature KILG interface.

Build a real interactive traffic visualization.

## 8.1. Incoming streams

Display:

- Chat Completions.
- Image Requests.
- Video Requests.
- Embeddings.

Only display streams that are actually supported by the backend.

## 8.2. Central gateway

Create a visually prominent KILG node.

Display:

- Total incoming throughput.
- Requests processed.
- Routing distribution.
- Gateway status.
- Errors.
- Processing latency.

## 8.3. Routing paths

Visualize:

Direct Routing:
- Direct requests.
- Provider destination.
- Throughput.
- Latency.
- Errors.

Heavy Routing:
- Kafka queue.
- Kafka throughput.
- Consumer lag.
- Worker processing.
- Provider destination.

## 8.4. Providers

Display actual configured providers.

Do not hardcode Ollama, LiteLLM or other providers as active infrastructure unless they are configured.

## 8.5. Interactive behavior

Users must be able to:

- Click individual streams.
- Click the KILG node.
- Click Direct Routing.
- Click Kafka.
- Click providers.
- View throughput.
- View error rates.
- View latency.
- Inspect routing details.

Use SVG or React Flow with custom components.

Implement animated flow indicators using aggregated throughput rather than rendering every request individually.

Provide a reduced-motion mode.

---

# 9. PROVIDERS

Create a provider monitoring interface.

Display:

- Provider name.
- Provider type.
- Health status.
- Available models.
- Throughput.
- Latency.
- Error rate.
- Availability.
- Circuit breaker status, if supported.

Create individual provider detail pages or drawers.

Provider details should include:

1. Overview.
2. Models.
3. Performance.
4. Health Checks.
5. Errors.
6. Configuration.

Clearly distinguish:

- Provider health.
- Model availability.
- Request success.
- Provider performance.

Do not expose API keys, passwords, authorization headers or sensitive configuration values.

Do not implement provider configuration changes unless corresponding backend functionality exists.

---

# 10. JOBS

Implement a complete job management interface.

## 10.1. Jobs table

Columns:

- Job ID.
- Model.
- Route Type.
- Provider.
- Status.
- Created At.
- Duration.
- Last Update.

Statuses must reflect actual backend states.

Support:

- Search by Job ID.
- Model filtering.
- Provider filtering.
- Route filtering.
- Status filtering.
- Time filtering.
- Sorting.
- Pagination.

## 10.2. Job Details

Create a detailed side drawer.

Sections:

General:
- Job ID.
- Model.
- Provider.
- Route.
- Status.
- Created At.
- Updated At.
- Duration.

Processing Timeline:
- Request Received.
- Routing Decision.
- Kafka Enqueued, when applicable.
- Worker Processing.
- Response Delivered.

Additional information:

- SSE Events.
- Last Event ID.
- Retry History.
- Provider Response.
- Error Details.
- Idempotency Information.
- Kafka Metadata.

Only show lifecycle events that are actually available.

## 10.3. Job actions

Implement only actions supported by the existing API:

- View Details.
- View Events.
- Refresh.
- Cancel Job.
- Copy Job ID.
- Export Job Details.

Use DELETE endpoints for cancellation only when their semantics are confirmed by the backend.

Add confirmation dialogs for destructive operations.

Correctly handle HTTP errors and race conditions.

---

# 11. METRICS

Implement a dedicated observability interface.

Sections:

### HTTP

- Request Count.
- RPS.
- RPM.
- HTTP Status Distribution.

### Latency

- P50.
- P90.
- P95.
- P99.

### Routing

- Direct Routing.
- Heavy Routing.
- Routing Distribution.
- Routing Failures.

### Kafka

- Consumer Lag.
- Queue Depth.
- Message Throughput.
- Processing Duration.

### Workers

- Active Workers.
- Processing Count.
- Processing Duration.
- Failed Tasks.

### Providers

- Availability.
- Throughput.
- Latency.
- Errors.

### SSE

- Active Connections.
- Reconnects.
- Events Delivered.
- Streaming Failures.

Implement:

- 5m.
- 15m.
- 1h.
- 6h.
- 24h.
- 7d.
- Custom Range.

Support filters:

- Provider.
- Model.
- Route Type.
- Job Status.
- Request Type.

Implement metric drill-down:

Error Rate → Provider → Model → Job → Error Details.

---

# 12. KAFKA

Create a dedicated Kafka monitoring screen.

Where telemetry is available, display:

- Broker connectivity.
- Topic information.
- Consumer groups.
- Consumer lag.
- Message throughput.
- Processing backlog.
- Failed messages.
- Worker consumption.

Do not assume that the backend exposes direct broker administration functionality.

The interface must distinguish between Kafka connectivity checks and actual broker/consumer telemetry.

---

# 13. EVENTS

Create an operational event viewer.

Support:

- Event timeline.
- Severity.
- Timestamp.
- Component.
- Event type.
- Related Job ID.
- Related Provider.
- Error details.

Severity levels:

- Critical.
- Error.
- Warning.
- Info.

Provide filtering and search.

Allow navigation from an event to the related job, provider or metrics view where possible.

---

# 14. SETTINGS

Implement frontend settings:

- Theme.
- Sidebar behavior.
- Refresh interval.
- Default time range.
- Chart preferences.
- Reduced motion.
- Display density.

Do not confuse frontend preferences with backend configuration.

Backend settings must only be editable when an appropriate authenticated API exists.

---

# 15. BACKEND INTEGRATION

Use the existing KILG HTTP API.

Known endpoints:

GET /health
GET /ready
GET /metrics

GET /v1/health
GET /v1/models
GET /v1/models/{model}

POST /v1/chat/completions
POST /v1/embeddings

GET /v1/jobs
GET /v1/jobs/{id}
DELETE /v1/jobs/{id}

GET /v1/jobs/{id}/events

GET /v1/chat/completions/{id}
DELETE /v1/chat/completions/{id}
GET /v1/chat/completions/{id}/messages

Important:

- Inspect actual endpoint contracts.
- Do not assume response schemas.
- Do not assume that all endpoints are implemented.
- Do not invent response fields.
- Implement a centralized API client.
- Use TypeScript types matching actual backend contracts.
- Handle HTTP errors centrally.
- Implement request cancellation where appropriate.
- Configure API base URL through environment variables.
- Never embed backend credentials in frontend source code.

Use existing SSE support for job events.

Implement:

- Automatic reconnection.
- Last-Event-ID handling.
- Duplicate event protection.
- Connection status.
- Cleanup on component unmount.
- Error handling.

Do not establish a separate polling mechanism where a suitable streaming mechanism already exists.

For metrics that are not exposed through the existing API, document the required backend instrumentation separately.

---

# 16. FRONTEND ARCHITECTURE

Keep the implementation modular.

Suggested structure:

frontend/
  src/
    app/
      router/
      providers/
      layouts/
    components/
      ui/
      charts/
      metrics/
      status/
      flow/
    features/
      dashboard/
      traffic-flow/
      providers/
      jobs/
      metrics/
      kafka/
      events/
      settings/
    services/
      api/
      streaming/
      telemetry/
    hooks/
    types/
    theme/
    utils/
    main.tsx

Do not force this structure if the repository already has a suitable architecture.

Responsibilities must be separated:

- UI components.
- API client.
- Data transformation.
- State management.
- Streaming.
- Visualization.
- Theme management.

Avoid giant components and duplicated API logic.

---

# 17. RELIABILITY AND SECURITY

Perform a security review during implementation.

Requirements:

- No exposed API keys.
- No secrets in localStorage.
- No unsafe HTML rendering.
- Validate API response data.
- Sanitize displayed error content.
- Avoid XSS.
- Handle unexpected backend responses.
- Avoid leaking sensitive request information.
- Avoid logging authorization headers.
- Apply correct CORS assumptions.
- Handle network failures.
- Prevent memory leaks from timers, subscriptions and event listeners.

Implement proper loading, error and empty states.

The frontend must not crash if Kafka, a provider or the backend becomes unavailable.

---

# 18. TESTING REQUIREMENTS

Testing is mandatory.

Before changing existing code:

1. Run existing tests.
2. Record current test results.
3. Record current coverage.
4. Identify existing failures.
5. Establish a baseline.

After implementation:

- Unit tests.
- Component tests.
- API integration tests.
- SSE tests.
- Routing tests.
- Theme tests.
- Error handling tests.
- Responsive layout tests.
- End-to-end tests for critical workflows.

Recommended tools:

- Vitest.
- React Testing Library.
- Playwright.

Target:

**At least 90% test coverage for frontend packages and modules where meaningful coverage can be measured.**

Do not reduce existing backend coverage below 90%.

Do not exclude difficult code from coverage merely to artificially increase the percentage.

Test:

- API unavailable.
- Invalid API responses.
- Empty jobs.
- SSE disconnection.
- SSE reconnection.
- Duplicate SSE events.
- Provider failure.
- Kafka failure.
- Theme switching.
- Job cancellation errors.
- Large job lists.
- Missing metrics.

Do not claim tests passed unless they were actually executed.

---

# 19. DOCUMENTATION

Create or update:

- frontend/README.md
- ARCHITECTURE.md
- PLAN.md
- ROADMAP.md
- .env.example

Document:

- Frontend architecture.
- Technology stack.
- Installation.
- Development commands.
- Build commands.
- Testing commands.
- Environment variables.
- API integration.
- SSE integration.
- Theme system.
- Known backend limitations.
- Missing metrics and required instrumentation.

Keep PLAN.md and ROADMAP.md synchronized with actual implementation.

Add unfinished functionality and technical debt explicitly.

---

# 20. IMPLEMENTATION WORKFLOW

Work incrementally.

### Phase 1 — Audit

Inspect repository, API, tests and documentation.

Update PLAN.md and ROADMAP.md with the implementation plan.

### Phase 2 — Foundation

Implement:

- Frontend application shell.
- Theme system.
- Navigation.
- Common components.
- API client.
- Shared types.

### Phase 3 — Monitoring UI

Implement:

- Dashboard.
- Metrics.
- Charts.
- Global filters.

### Phase 4 — Traffic Visualization

Implement:

- Incoming streams.
- KILG node.
- Direct routing.
- Heavy Kafka routing.
- Provider nodes.
- Interactive details.

### Phase 5 — Operations

Implement:

- Providers.
- Jobs.
- Job Details.
- SSE.
- Kafka.
- Events.

### Phase 6 — Quality Assurance

Run:

- Lint.
- TypeScript checks.
- Unit tests.
- Integration tests.
- E2E tests.
- Coverage.
- Production build.
- Security review.

Fix discovered problems.

Repeat testing after fixes.

### Phase 7 — Documentation

Update PLAN.md, ROADMAP.md and all relevant documentation.

---

# 21. ENGINEERING RULES

Mandatory rules:

1. Preserve existing working functionality.
2. Do not break existing API behavior.
3. Do not make unnecessary backend changes.
4. Do not rewrite working architecture without justification.
5. Do not introduce unnecessary dependencies.
6. Always test before modifying existing code.
7. Keep coverage at or above 90%.
8. Add refactoring tasks to PLAN.md and ROADMAP.md.
9. Review all new dependencies.
10. Check for security vulnerabilities.
11. Avoid placeholder functionality presented as completed functionality.
12. Never report successful tests without execution.
13. Never leave TypeScript errors or production build failures.
14. Prefer complete, maintainable implementations over temporary hacks.

Since KILG is in early development, API changes may be necessary. When a change is required, update the corresponding contracts, types, tests and documentation together.

---

# 22. ACCEPTANCE CRITERIA

The task is complete only when:

- The frontend is integrated into the existing KILG project.
- Application starts using documented commands.
- Production build succeeds.
- Dark and Light themes work.
- Dashboard is functional.
- Traffic Flow is interactive.
- Providers screen is implemented.
- Jobs screen is implemented.
- Job Details is implemented.
- Metrics screen is implemented.
- Kafka and Events screens are implemented or their backend limitations are clearly documented.
- Existing API contracts are respected.
- SSE reconnection works.
- Loading, empty and error states are implemented.
- No fake production data is displayed.
- Tests pass.
- Coverage requirements are met.
- No unresolved TypeScript or lint errors remain.
- Security review is performed.
- Documentation is updated.
- PLAN.md and ROADMAP.md reflect the actual result.

---

# 23. FINAL REPORT

At the end, provide a detailed implementation report.

Include:

1. Repository audit findings.
2. Implemented frontend architecture.
3. Added and modified files.
4. Implemented pages and components.
5. API integrations.
6. Backend changes.
7. Missing backend capabilities.
8. Tests executed.
9. Coverage results.
10. Build results.
11. Security findings.
12. Remaining technical debt.
13. Updated PLAN.md and ROADMAP.md.
14. Exact commands to run the application.

Clearly separate:

- Completed.
- Partially completed.
- Not implemented.
- Blocked by backend limitations.

Do not stop after producing a design proposal or a static prototype.

**Your responsibility is to implement a working, tested and integrated KILG UI.**

Ниже пример верстки:
<!DOCTYPE html>
<html lang="en" data-theme="dark">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>KILG — Kafka Interference LLM Gateway</title>
<style>
  :root{
    --bg:#050b16;
    --panel:rgba(10,20,38,.72);
    --panel-2:rgba(13,26,48,.6);
    --card:rgba(12,24,46,.66);
    --border:rgba(96,165,250,.14);
    --border-2:rgba(148,197,255,.22);
    --text:#e8f1ff;
    --muted:#8ea6c8;
    --faint:#5f7699;
    --accent:#3b82f6;
    --accent-2:#38bdf8;
    --green:#34d399;
    --purple:#a78bfa;
    --teal:#2dd4bf;
    --chip:rgba(59,130,246,.16);
    --shadow:0 10px 40px rgba(0,0,0,.45);
    --hero-grad:linear-gradient(180deg,rgba(5,11,22,0) 0%,rgba(5,11,22,.55) 100%);
  }
  [data-theme="light"]{
    --bg:#eef5fc;
    --panel:rgba(255,255,255,.82);
    --panel-2:rgba(255,255,255,.7);
    --card:rgba(255,255,255,.9);
    --border:rgba(37,99,235,.14);
    --border-2:rgba(37,99,235,.24);
    --text:#0f2547;
    --muted:#51709a;
    --faint:#8aa2c4;
    --accent:#2563eb;
    --accent-2:#0ea5e9;
    --green:#059669;
    --purple:#7c3aed;
    --teal:#0d9488;
    --chip:rgba(37,99,235,.1);
    --shadow:0 10px 30px rgba(30,64,120,.12);
    --hero-grad:linear-gradient(180deg,rgba(238,245,252,0) 0%,rgba(238,245,252,.6) 100%);
  }
  *{margin:0;padding:0;box-sizing:border-box}
  html,body{height:100%}
  body{
    font-family:'Inter','Segoe UI',system-ui,-apple-system,sans-serif;
    background:var(--bg);
    color:var(--text);
    overflow-x:hidden;
    transition:background .4s;
  }
  #river{position:fixed;inset:0;width:100%;height:100%;z-index:0}
  .app{position:relative;z-index:1;display:flex;min-height:100vh}

  /* ---------- Sidebar ---------- */
  .sidebar{
    width:236px;flex-shrink:0;padding:22px 16px;
    background:var(--panel);backdrop-filter:blur(14px);
    border-right:1px solid var(--border);
    display:flex;flex-direction:column;gap:6px;
    position:sticky;top:0;height:100vh;
  }
  .brand{display:flex;align-items:center;gap:12px;padding:4px 8px 18px}
  .logo{
    width:42px;height:42px;border-radius:12px;flex-shrink:0;
    background:linear-gradient(135deg,var(--accent),var(--accent-2));
    display:flex;align-items:center;justify-content:center;
    box-shadow:0 4px 18px rgba(59,130,246,.4);
  }
  .brand h1{font-size:20px;letter-spacing:.5px}
  .brand small{display:block;font-size:10.5px;color:var(--muted);font-weight:400;margin-top:2px}
  .nav a{
    display:flex;align-items:center;gap:12px;
    padding:10px 12px;border-radius:10px;
    color:var(--muted);text-decoration:none;font-size:14px;font-weight:500;
    transition:all .2s;
  }
  .nav a svg{width:18px;height:18px;stroke:currentColor;fill:none;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round;flex-shrink:0}
  .nav a:hover{color:var(--text);background:var(--chip)}
  .nav a.active{
    color:#fff;background:linear-gradient(90deg,rgba(59,130,246,.9),rgba(56,189,248,.75));
    box-shadow:0 4px 16px rgba(59,130,246,.35);
  }
  .side-status{margin-top:auto;padding:14px 12px;border-radius:12px;background:var(--panel-2);border:1px solid var(--border)}
  .side-status .dot{width:8px;height:8px;border-radius:50%;background:var(--green);display:inline-block;margin-right:8px;box-shadow:0 0 8px var(--green)}
  .side-status .t1{font-size:13px;font-weight:600}
  .side-status .t2{font-size:11px;color:var(--faint);margin-top:4px}

  /* ---------- Main ---------- */
  main{flex:1;padding:22px 28px 34px;min-width:0}
  .topbar{display:flex;align-items:center;gap:16px;margin-bottom:22px}
  .search{
    flex:1;max-width:420px;display:flex;align-items:center;gap:10px;
    background:var(--panel);border:1px solid var(--border);
    border-radius:12px;padding:10px 16px;backdrop-filter:blur(10px);
  }
  .search svg{width:16px;height:16px;stroke:var(--faint);fill:none;stroke-width:2;stroke-linecap:round}
  .search input{border:none;outline:none;background:transparent;color:var(--text);font-size:14px;width:100%}
  .search input::placeholder{color:var(--faint)}
  .topbar .spacer{flex:1}
  .badge{
    display:flex;align-items:center;gap:8px;font-size:13px;font-weight:600;
    padding:8px 16px;border-radius:999px;
    background:rgba(52,211,153,.12);color:var(--green);border:1px solid rgba(52,211,153,.3);
  }
  .badge .dot{width:8px;height:8px;border-radius:50%;background:var(--green);box-shadow:0 0 8px var(--green)}
  .icon-btn{
    width:40px;height:40px;border-radius:12px;cursor:pointer;
    background:var(--panel);border:1px solid var(--border);color:var(--muted);
    display:flex;align-items:center;justify-content:center;transition:all .2s;
  }
  .icon-btn:hover{color:var(--text);border-color:var(--border-2)}
  .icon-btn svg{width:18px;height:18px;stroke:currentColor;fill:none;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}
  [data-theme="light"] .icon-btn .moon{display:none}
  [data-theme="dark"] .icon-btn .sun{display:none}

  /* ---------- Hero ---------- */
  .hero{
    position:relative;border-radius:18px;overflow:hidden;
    border:1px solid var(--border);
    background:var(--hero-grad);
    padding:34px 38px 30px;margin-bottom:22px;
  }
  .hero h2{font-size:44px;font-weight:800;letter-spacing:1px;line-height:1.05}
  .hero .sub{font-size:18px;font-weight:600;margin-top:8px}
  .hero .tag{font-size:15px;color:var(--muted);margin-top:8px;font-style:italic}

  /* ---------- Stat cards ---------- */
  .stats{display:grid;grid-template-columns:repeat(4,1fr);gap:16px;margin-bottom:22px}
  .stat{
    background:var(--card);border:1px solid var(--border);border-radius:14px;
    padding:18px 20px;backdrop-filter:blur(10px);box-shadow:var(--shadow);
    display:flex;gap:14px;align-items:center;transition:transform .2s,border-color .2s;
  }
  .stat:hover{transform:translateY(-2px);border-color:var(--border-2)}
  .stat .ic{width:42px;height:42px;border-radius:12px;flex-shrink:0;display:flex;align-items:center;justify-content:center}
  .stat .ic svg{width:20px;height:20px;fill:none;stroke-width:1.9;stroke-linecap:round;stroke-linejoin:round}
  .ic.blue{background:rgba(59,130,246,.15)} .ic.blue svg{stroke:var(--accent-2)}
  .ic.green{background:rgba(52,211,153,.13)} .ic.green svg{stroke:var(--green)}
  .ic.purple{background:rgba(167,139,250,.15)} .ic.purple svg{stroke:var(--purple)}
  .ic.teal{background:rgba(45,212,191,.13)} .ic.teal svg{stroke:var(--teal)}
  .stat .lbl{font-size:12.5px;color:var(--muted)}
  .stat .val{font-size:24px;font-weight:700;margin:2px 0}
  .stat .delta{font-size:12px;font-weight:600}
  .delta.up,.delta.down{color:var(--green)}

  /* ---------- Bottom row ---------- */
  .row{display:grid;grid-template-columns:1.9fr 1fr;gap:16px}
  .card{
    background:var(--card);border:1px solid var(--border);border-radius:14px;
    padding:20px 22px;backdrop-filter:blur(10px);box-shadow:var(--shadow);
  }
  .card-head{display:flex;align-items:center;justify-content:space-between;margin-bottom:14px}
  .card-head h3{font-size:16px;font-weight:700}
  .ranges{display:flex;gap:6px}
  .ranges button{
    font-size:12px;font-weight:600;padding:5px 12px;border-radius:8px;cursor:pointer;
    background:transparent;border:1px solid var(--border);color:var(--muted);transition:all .2s;
  }
  .ranges button:hover{color:var(--text)}
  .ranges button.active{background:var(--chip);border-color:var(--accent);color:var(--accent-2)}
  [data-theme="light"] .ranges button.active{color:var(--accent)}
  #chart{width:100%;height:250px;display:block}
  .legend{display:flex;gap:22px;margin-top:12px;justify-content:flex-end}
  .legend span{display:flex;align-items:center;gap:8px;font-size:12.5px;color:var(--muted)}
  .legend i{width:18px;height:3px;border-radius:2px;display:inline-block}

  .prov-row{display:flex;align-items:center;gap:12px;padding:12px 0;border-bottom:1px solid var(--border)}
  .prov-row:last-child{border-bottom:none}
  .prov-row .pd{width:10px;height:10px;border-radius:50%;flex-shrink:0}
  .prov-row .pn{font-size:14px;font-weight:600;flex:1}
  .prov-row .pp{font-size:14px;font-weight:700}
  .prov-bar{width:100%;height:6px;border-radius:3px;background:var(--chip);margin-top:8px;overflow:hidden}
  .prov-bar i{display:block;height:100%;border-radius:3px}
  .prov-block{margin-bottom:6px}

  @media (max-width:1100px){
    .stats{grid-template-columns:repeat(2,1fr)}
    .row{grid-template-columns:1fr}
  }
  @media (max-width:760px){
    .sidebar{display:none}
    .hero h2{font-size:32px}
  }
</style>
</head>
<body>
<canvas id="river"></canvas>
<div class="app">

  <!-- Sidebar -->
  <aside class="sidebar">
    <div class="brand">
      <div class="logo">
        <svg viewBox="0 0 24 24"><path d="M2 14c2.5-3 5-3 7.5 0s5 3 7.5 0 4-2.5 5-1.5M2 9c2.5-3 5-3 7.5 0s5 3 7.5 0 4-2.5 5-1.5M2 19c2.5-3 5-3 7.5 0s5 3 7.5 0 4-2.5 5-1.5" stroke="#fff" stroke-width="2" fill="none" stroke-linecap="round"/></svg>
      </div>
      <div>
        <h1>KILG</h1>
        <small>Kafka Interference LLM Gateway</small>
      </div>
    </div>
    <nav class="nav">
      <a href="#" class="active"><svg viewBox="0 0 24 24"><path d="M3 10.5 12 3l9 7.5"/><path d="M5 9.5V21h14V9.5"/></svg>Dashboard</a>
      <a href="#"><svg viewBox="0 0 24 24"><path d="M12 2 3 7v10l9 5 9-5V7z"/><path d="M3 7l9 5 9-5M12 12v10"/></svg>Models</a>
      <a href="#"><svg viewBox="0 0 24 24"><rect x="3" y="4" width="18" height="16" rx="2"/><path d="M7 4v16M15 9h4M15 13h4"/></svg>Jobs</a>
      <a href="#"><svg viewBox="0 0 24 24"><rect x="3" y="4" width="18" height="16" rx="2"/><path d="M16 2v4M8 2v4M3 10h18"/></svg>Events</a>
      <a href="#"><svg viewBox="0 0 24 24"><path d="M4 20V10M10 20V4M16 20v-7M22 20H2"/></svg>Metrics</a>
      <a href="#"><svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="3.2"/><path d="M19 12a7 7 0 0 0-.1-1.2l2-1.6-2-3.4-2.4 1a7 7 0 0 0-2-1.2L14 3h-4l-.5 2.6a7 7 0 0 0-2 1.2l-2.4-1-2 3.4 2 1.6A7 7 0 0 0 5 12c0 .4 0 .8.1 1.2l-2 1.6 2 3.4 2.4-1a7 7 0 0 0 2 1.2L10 21h4l.5-2.6a7 7 0 0 0 2-1.2l2.4 1 2-3.4-2-1.6c.1-.4.1-.8.1-1.2z"/></svg>Settings</a>
      <a href="#"><svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M12 8h.01M11 12h1v4h1"/></svg>About</a>
    </nav>
    <div class="side-status">
      <div class="t1"><span class="dot"></span>All Systems Online</div>
      <div class="t2">v0.1.0-dev</div>
    </div>
  </aside>

  <!-- Main -->
  <main>
    <div class="topbar">
      <div class="search">
        <svg viewBox="0 0 24 24"><circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/></svg>
        <input type="text" placeholder="Search...">
      </div>
      <div class="spacer"></div>
      <div class="badge"><span class="dot"></span>Healthy</div>
      <button class="icon-btn" id="themeBtn" title="Toggle theme">
        <svg class="moon" viewBox="0 0 24 24"><path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8z"/></svg>
        <svg class="sun" viewBox="0 0 24 24"><circle cx="12" cy="12" r="4.5"/><path d="M12 2v2.5M12 19.5V22M2 12h2.5M19.5 12H22M4.9 4.9l1.8 1.8M17.3 17.3l1.8 1.8M4.9 19.1l1.8-1.8M17.3 6.7l1.8-1.8"/></svg>
      </button>
    </div>

    <section class="hero">
      <h2>KILG</h2>
      <div class="sub">Kafka Interference LLM Gateway</div>
      <div class="tag">Small streams. One powerful river.</div>
    </section>

    <section class="stats">
      <div class="stat">
        <div class="ic blue"><svg viewBox="0 0 24 24"><path d="M21 11.5a8.5 8.5 0 0 1-8.5 8.5c-1.3 0-2.6-.3-3.7-.8L3 21l1.8-5.8A8.5 8.5 0 1 1 21 11.5z"/><path d="M8 10h8M8 14h5"/></svg></div>
        <div><div class="lbl">Total Requests</div><div class="val">12.4K</div><div class="delta up">↑ +12%</div></div>
      </div>
      <div class="stat">
        <div class="ic green"><svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="m8 12.5 2.5 2.5L16 9.5"/></svg></div>
        <div><div class="lbl">Success Rate</div><div class="val">99.1%</div><div class="delta up">↑ +0.2%</div></div>
      </div>
      <div class="stat">
        <div class="ic purple"><svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3.5 2"/></svg></div>
        <div><div class="lbl">Avg Latency</div><div class="val">842 ms</div><div class="delta down">↓ -8%</div></div>
      </div>
      <div class="stat">
        <div class="ic teal"><svg viewBox="0 0 24 24"><rect x="4" y="4" width="16" height="16" rx="3"/><path d="M9 4v16M14 9h4M14 13h4"/></svg></div>
        <div><div class="lbl">Active Jobs</div><div class="val">27</div><div class="delta up">↑ +3%</div></div>
      </div>
    </section>

    <section class="row">
      <div class="card">
        <div class="card-head">
          <h3>Traffic Overview</h3>
          <div class="ranges" id="ranges">
            <button data-r="1h">1h</button>
            <button data-r="6h">6h</button>
            <button data-r="24h" class="active">24h</button>
            <button data-r="7d">7d</button>
          </div>
        </div>
        <canvas id="chart"></canvas>
        <div class="legend">
          <span><i style="background:#3b82f6"></i>Total</span>
          <span><i style="background:#a78bfa"></i>Direct</span>
          <span><i style="background:#2dd4bf"></i>Kafka</span>
        </div>
      </div>

      <div class="card">
        <div class="card-head"><h3>Provider Streams</h3></div>
        <div class="prov-block">
          <div class="prov-row"><span class="pd" style="background:#3b82f6"></span><span class="pn">OpenAI</span><span class="pp">42%</span></div>
          <div class="prov-bar"><i style="width:42%;background:#3b82f6"></i></div>
        </div>
        <div class="prov-block">
          <div class="prov-row"><span class="pd" style="background:#34d399"></span><span class="pn">Ollama</span><span class="pp">34%</span></div>
          <div class="prov-bar"><i style="width:34%;background:#34d399"></i></div>
        </div>
        <div class="prov-block">
          <div class="prov-row"><span class="pd" style="background:#a78bfa"></span><span class="pn">LiteLLM</span><span class="pp">24%</span></div>
          <div class="prov-bar"><i style="width:24%;background:#a78bfa"></i></div>
        </div>
      </div>
    </section>
  </main>
</div>

<script>
/* ================= THEME ================= */
const root = document.documentElement;
const saved = localStorage.getItem('kilg-theme');
if (saved) root.setAttribute('data-theme', saved);
document.getElementById('themeBtn').addEventListener('click', () => {
  const next = root.getAttribute('data-theme') === 'dark' ? 'light' : 'dark';
  root.setAttribute('data-theme', next);
  localStorage.setItem('kilg-theme', next);
  drawChart(); // re-style chart for theme
});

/* ================= RIVER BACKGROUND ================= */
const rc = document.getElementById('river');
const rx = rc.getContext('2d');
let t0 = performance.now();

function resizeRiver(){
  const dpr = Math.min(window.devicePixelRatio || 1, 2);
  rc.width = innerWidth * dpr;
  rc.height = innerHeight * dpr;
  rc.style.width = innerWidth + 'px';
  rc.style.height = innerHeight + 'px';
  rx.setTransform(dpr, 0, 0, dpr, 0, 0);
}
addEventListener('resize', resizeRiver);
resizeRiver();

function riverFrame(now){
  const t = (now - t0) / 1000;
  const W = innerWidth, H = innerHeight;
  const dark = root.getAttribute('data-theme') !== 'light';

  // background
  const g = rx.createLinearGradient(0, 0, W * .3, H);
  if (dark){ g.addColorStop(0,'#040910'); g.addColorStop(.5,'#071426'); g.addColorStop(1,'#0a1c38'); }
  else     { g.addColorStop(0,'#eef5fc'); g.addColorStop(.5,'#e3effb'); g.addColorStop(1,'#d7e9fa'); }
  rx.clearRect(0,0,W,H);
  rx.fillStyle = g; rx.fillRect(0,0,W,H);

  // mountains (dark theme only, subtle)
  if (dark){
    rx.fillStyle = 'rgba(10,25,48,.85)';
    rx.beginPath(); rx.moveTo(0,0);
    for (let x = 0; x <= W; x += 40)
      rx.lineTo(x, H*.16 + Math.sin(x*.004+2)*H*.05 + Math.sin(x*.011)*H*.02);
    rx.lineTo(W,0); rx.closePath(); rx.fill();
    rx.fillStyle = 'rgba(14,32,60,.6)';
    rx.beginPath(); rx.moveTo(0,0);
    for (let x = 0; x <= W; x += 40)
      rx.lineTo(x, H*.10 + Math.sin(x*.006+5)*H*.04);
    rx.lineTo(W,0); rx.closePath(); rx.fill();
  }

  // river: streams flowing from top (narrow) to bottom (wide)
  const cx = W * .58, n = 16;
  const col = dark ? '56,189,248' : '59,130,246';
  const alpha = dark ? 0.5 : 0.30;
  rx.lineCap = 'round';
  for (let j = 0; j < n; j++){
    const off = (j - n/2) * 30;
    const speed = 1.1 + (j % 3) * .35;
    const phase = j * .8;
    rx.beginPath();
    for (let y = -20; y <= H + 20; y += 14){
      const p = Math.max(0, y) / H;
      const spread = 0.18 + 1.7 * Math.pow(p, 1.35);
      const wob = Math.sin(y*.012 + t*speed + phase) * (6 + 26*p)
                + Math.sin(y*.003 - t*.6 + phase*2) * 10 * p;
      const x = cx + off * spread + wob;
      y === -20 ? rx.moveTo(x, y) : rx.lineTo(x, y);
    }
    const a = alpha * (0.35 + 0.65 * Math.abs(Math.sin(j*1.7 + t*.4)));
    rx.strokeStyle = 'rgba(' + col + ',' + a.toFixed(3) + ')';
    rx.lineWidth = 1.2 + (j % 4) * .5;
    if (dark){ rx.shadowColor = 'rgba(56,189,248,.8)'; rx.shadowBlur = 14; }
    else { rx.shadowBlur = 0; }
    rx.stroke();
  }
  rx.shadowBlur = 0;

  // bright core line
  rx.beginPath();
  for (let y = -20; y <= H + 20; y += 10){
    const p = Math.max(0, y) / H;
    const x = cx + Math.sin(y*.01 + t*1.3) * (8 + 30*p) + Math.sin(y*.004 - t*.5) * 12 * p;
    y === -20 ? rx.moveTo(x, y) : rx.lineTo(x, y);
  }
  rx.strokeStyle = dark ? 'rgba(186,230,253,.9)' : 'rgba(147,197,253,.8)';
  rx.lineWidth = 2.2;
  if (dark){ rx.shadowColor = 'rgba(125,211,252,1)'; rx.shadowBlur = 22; }
  rx.stroke();
  rx.shadowBlur = 0;

  requestAnimationFrame(riverFrame);
}
requestAnimationFrame(riverFrame);

/* ================= TRAFFIC CHART ================= */
const cc = document.getElementById('chart');
const cx2 = cc.getContext('2d');
let range = '24h';

function genData(r){
  let n, labels;
  if (r === '1h'){ n = 24; labels = Array.from({length:n},(_,i)=> i%6===0 ? ((i/6)|0)+':'+String((i%6)*10).padStart(2,'0') : ''); }
  else if (r === '6h'){ n = 24; labels = Array.from({length:n},(_,i)=> i%6===0 ? (i/4) + ':00' : ''); }
  else if (r === '24h'){ n = 24; labels = Array.from({length:n},(_,i)=> i%4===0 ? String(i).padStart(2,'0')+':00' : ''); }
  else { n = 28; labels = ['Mon','','','','Wed','','','','Fri','','','','Sun','','','','','','','','','','','','','','']; }
  const total = [], direct = [], kafka = [];
  for (let i = 0; i < n; i++){
    const wave = Math.sin(i / n * Math.PI * 1.4 + .4);
    const base = r === '7d' ? 9000 + wave * 4500 : 6500 + wave * 4500;
    const v = Math.max(1200, base + (Math.random() - .5) * 2600);
    total.push(v);
    direct.push(v * (.42 + Math.random() * .1));
    kafka.push(v * (.22 + Math.random() * .08));
  }
  return { total, direct, kafka, labels };
}

function drawChart(){
  const dpr = Math.min(devicePixelRatio || 1, 2);
  const W = cc.clientWidth, H = cc.clientHeight;
  cc.width = W * dpr; cc.height = H * dpr;
  cx2.setTransform(dpr, 0, 0, dpr, 0, 0);
  const dark = root.getAttribute('data-theme') !== 'light';
  const muted = dark ? '#5f7699' : '#8aa2c4';
  const grid  = dark ? 'rgba(148,197,255,.08)' : 'rgba(37,99,235,.1)';
  const data = genData(range);
  const pad = { l: 44, r: 12, t: 12, b: 26 };
  const maxV = 15000;
  const xw = (W - pad.l - pad.r) / (data.total.length - 1);
  const Y = v => pad.t + (H - pad.t - pad.b) * (1 - v / maxV);

  cx2.clearRect(0,0,W,H);
  // grid + y labels
  cx2.font = '11px Inter, sans-serif';
  cx2.fillStyle = muted; cx2.textAlign = 'right';
  for (let v = 0; v <= maxV; v += 5000){
    const y = Y(v);
    cx2.strokeStyle = grid; cx2.beginPath();
    cx2.moveTo(pad.l, y); cx2.lineTo(W - pad.r, y); cx2.stroke();
    cx2.fillText(v === 0 ? '0' : (v/1000) + 'K', pad.l - 8, y + 4);
  }
  // x labels
  cx2.textAlign = 'center';
  data.labels.forEach((l, i) => { if (l) cx2.fillText(l, pad.l + i * xw, H - 8); });

  function line(arr, color, fill){
    if (fill){
      cx2.beginPath();
      arr.forEach((v,i)=> i ? cx2.lineTo(pad.l+i*xw, Y(v)) : cx2.moveTo(pad.l, Y(v)));
      cx2.lineTo(pad.l + (arr.length-1)*xw, Y(0)); cx2.lineTo(pad.l, Y(0)); cx2.closePath();
      const g = cx2.createLinearGradient(0, pad.t, 0, H - pad.b);
      g.addColorStop(0, fill); g.addColorStop(1, 'rgba(0,0,0,0)');
      cx2.fillStyle = g; cx2.fill();
    }
    cx2.beginPath();
    arr.forEach((v,i)=> i ? cx2.lineTo(pad.l+i*xw, Y(v)) : cx2.moveTo(pad.l, Y(v)));
    cx2.strokeStyle = color; cx2.lineWidth = 2;
    cx2.lineJoin = 'round'; cx2.stroke();
  }
  line(data.total,  '#3b82f6', dark ? 'rgba(59,130,246,.28)' : 'rgba(59,130,246,.18)');
  line(data.direct, '#a78bfa', null);
  line(data.kafka,  '#2dd4bf', null);
}

document.getElementById('ranges').addEventListener('click', e => {
  const b = e.target.closest('button'); if (!b) return;
  document.querySelectorAll('#ranges button').forEach(x => x.classList.remove('active'));
  b.classList.add('active');
  range = b.dataset.r;
  drawChart();
});
addEventListener('resize', drawChart);
drawChart();
</script>
</body>
</html>

Твоя задача безопасно внедрить простой но функциональный интерфейс администратора (доступ к которому должен осуществляться по обычному логину и паролю admin: admin)

---

## Промежуточный отчёт: AUD-37 — Frontend UI, фаза 2 завершена

### Выполнено (коммиты `f2dff1b`, `2fbadef`, `05fa67c`)

**Фаза 1 — аудит** ✅: capability matrix зафиксирована в PLAN.md (что есть: health/ready/metrics/jobs/SSE; чего нет: live-health провайдеров, split direct/heavy-метрики, broker-admin, глобальный event-bus, HTTP-метрики). Baseline: 15/15, lint 102.

**Фаза 2 — foundation** ✅ (решения: vanilla-TS SPA без сборщика, go:embed, session-cookie):

- **`internal/ui`**: session-cookie HMAC-SHA256 (`UI_ADMIN_USER`/`UI_ADMIN_PASSWORD` дефолт `admin:admin`, `UI_SESSION_SECRET`, `UI_SESSION_TTL` 12ч, `UI_ENABLED`), endpoints login/logout/session, `go:embed all:static` + fallback «frontend not built», CSP/nosniff/X-Frame, лимит тела 4KiB, constant-time сравнение учёток, warning в логе про дефолтные креды.
- **`frontend/`** (12 TS-модулей, strict, tsc-эмиссия): типы контрактов API (зеркалят Go-структуры), api-клиент (AbortController/таймауты/центральные ошибки), тема dark/light/system + persist + reduced-motion, настройки, hash-router, **парсер Prometheus** (семантика Unavailable/No data/Actual zero, histogram-квантили, RateTracker), canvas-чарты, dom-хелперы с esc().
- **Dashboard** (реальные данные): 8 KPI-карточек (Total/Success/P50/P95/P99/Active Jobs/Error Rate/Kafka Lag) из `/metrics` + `/v1/jobs`, throughput-график (накапливается с момента открытия UI — истории у бэкенда нет, честно), provider streams; клик по карточкам → переходы.
- **Settings**: тема/плотность/reduced-motion/интервал обновления/диапазон (localStorage).
- **6 разделов** — честные заглушки с перечнем доступных данных бэкенда (не притворяются реализованными).
- **`extraAuth`**: UI-сессия авторизует `/metrics` (`SetExtraAuth`, DI-паттерн как `SetMetricsHandler`) — Dashboard работает и в среде с `API_KEYS`; Prometheus по-прежнему по API_KEYS.
- Makefile-цель `make frontend`; `node_modules` в gitignore; собранный SPA закоммичен (самодостаточный `go build` без Node).

### Тестирование
- **16/16 пакетов** (+internal/ui: 17 тестов), race 2/2, vet 0, **lint 102 (baseline)**
- Живая проверка (go-kilg): login 401/200, cookie-сессия, logout, index/main.js/styles.css 200, `/metrics` с сессией → 200 / без всего → 401 / с API_KEYS → 200, `/v1/models` не сломан

### Как запустить
```bash
make frontend && make build-mac && make start
# браузер: http://127.0.0.1:18080/ → логин admin:admin
```

### Далее (фазы 3–7 AUD-37)
1. **Фаза 3**: страница Metrics (разделы HTTP/Latency/Routing/Kafka/Workers/Providers/SSE, фильтры, drill-down)
2. **Фаза 4**: Traffic Flow (SVG-визуализация: streams → KILG → direct/Kafka → providers, анимация по агрегатам)
3. **Фаза 5**: Providers, Jobs (таблица + drawer + SSE + cancel), Kafka, Events
4. **Фаза 6**: QA — vitest-тесты TS (целевое покрытие 90%), E2E, security review, prod-build
5. **Фаза 7**: документация (frontend/README, env-примеры, PLAN/ROADMAP)

Продолжать с фазы 3?


## Отчёт: AUD-37 фаза 3 — все 6 вопросов закрыты (коммит `5189d2d`)

### 1. Почему на Dashboard не было данных — причины и что исправлено
- **Нет запросов с момента старта** → `llm_requests_total` и гистограмма латентности не экспортируются вообще → Total/Success/P50–P99 показывали «—» (честный Unavailable, не ноль). Теперь дашборд явно пишет: «Запросов с момента старта шлюза ещё не было…».
- **Kafka lag экспортируется только worker'ом** (:18081), а UI читал только gateway → добавлен session-proxy `GET /ui/api/worker-metrics` (401/502/503-ветки, URL из конфига — SSRF нет). Лаг теперь реальный (проверено: `kafka_consumer_lag{topic="llm.requests"} 0`).
- **Добавлены оповещения**: провайдеры down (`provider_metrics_up=0`), worker недоступен, «нет трафика» — баннер над KPI.
- Скорости (Error Rate, tok/s) требуют двух снимков метрик — на первом опросе «—», через ~10–20 с появляются.

### 2–3. Providers: реальные провайдеры + модели + контекстное окно
- Новая страница `#/providers` (не заглушка): карточки **heavy / litellm / ollama** из `provider`-поля `/v1/models`.
- Backend: `protocol.ModelInfo` получил additive-поля `provider` и `context_length` (BC — старые клиенты игнорируют); заполняются из конфига `HEAVY_CONTEXT_SIZE` / `LITELLM_CONTEXT_SIZE` / `OLLAMA_CONTEXT_SIZE` (0 = неизвестен → UI «—», без выдумывания). Таблицы моделей с контекстом на странице.
- ⚠️ **Ваше действие**: в `go-kilg/.env` добавьте фактические размеры (в `example.env` я записал только примеры-плейсхолдеры): `HEAVY_CONTEXT_SIZE=…`, `LITELLM_CONTEXT_SIZE=…`, `OLLAMA_CONTEXT_SIZE=…`.

### 4. Jobs: количество и состояние
- Страница `#/jobs`: счётчики (Активные queued+running, завершено, ошибки, отменено, всего), таблица с status-pill, провайдер/модель/время/итог, кнопка **Отменить** (DELETE, обработка 409), честный empty-state.

### 5. llama.cpp + GPU: метрики, пороги, уведомления
- GPU-плитки: **температура, утилизация, питание (draw/limit W), память (MiB+%), энергия (kWh), стоимость (RUB — реальный `nvidia_gpu_energy_cost_total`), вентилятор** + llama.cpp (в обработке, отложено, prompt/predicted токены, скорость tok/s).
- Пороги: темп 80/90°C, утил/память/питание 85/95%, вент 80/90% → жёлтая/красная подсветка плитки + запись в оповещения. Сейчас у вас **V100 heavy: память 31799/32768 MiB = 97% → crit** — увидите красную плитку.
- Бейджи доступности targets + баннер оповещений (up=0, устаревшие снимки >120s, крит. пороги).

### 6. Почему heavy-GPU «не соскраписть» — диагноз
Эндпоинт **исправен и работает**: `provider_metrics_up=1` у всех 4 targets сейчас (curl: 200 за 1.58s). Сбой в 02:43–02:44 был **временным** — в тот же интервал отваливался и litellm (VM 10.0.2.253: «do request» ошибки), т.е. сетевой сбой, а не конфиг. Ошибка `parse exposition: context deadline exceeded` = чтение тела уложилось дольше 10-с таймаута в тот момент. **Усилено**: скрейпер теперь параллельный — один медленный target больше не растягивает цикл на sum-таймаутов (тест `TestScraperParallelIsolation` с race).

### Плюс: `make frontend`
pnpm в вашем терминале отсутствует (он есть только в окружении DSH Desktop). Цель теперь: `pnpm → npx tsc → понятная ошибка`; собранный SPA закоммичен в `internal/ui/static/`, так что `make build-mac` работает и без Node.

### Тестирование и совместимость
- 16/16 пакетов, race 4/4, lint **98** (baseline 102), secret-check чист.
- Новые тесты: `TestModelsProviderContext`, `TestWorkerMetrics`, `TestScraperParallelIsolation`, `TestLoadContextConfig`.
- Live (go-kilg, синхронизирован, перезапущен): models с `provider`, worker-metrics 200, 50 GPU/llamacpp строк, up=1×4. API и API_KEYS не затронуты.

**Осталось по AUD-37**: Traffic Flow, Kafka, Events, Metrics-страницы (сейчас честные заглушки), vitest-тесты фронтенда, документация. Продолжать?

# KAFKA 

## Отчёт: Kafka-страница — настройки, статус брокеров, HA (коммиты `eb32247`, `82ea749`, `eb1c2a8`, `359f2b1`)

### Что добавлено

**1. Статус брокеров и HA** (`#/kafka`, секция «Брокеры и HA»)
- **Живой зонд кластера**: новый `kafka.ClusterInfo` — лёгкий sarama-клиент (клиент на вызов, без долговременного состояния; dial/metadata-таймаут 3с) собирает список брокеров + топик-лист.
- **HA-вердикт** (ровно как просили): **3+ брокера → «HA: работает»**; **1–2 → «HA: не гарантирован» с предупреждением «для HA нужно 3»**; зонд не удался → «Кластер недоступен» + текст ошибки.
- Таблица брокеров: ID / адрес / состояние (подключён / нет связи).
- Эндпоинт `GET /ui/api/kafka` (session-only, кэш зонда 10с — refresh'ы UI не долбят кластер).

**2. Настройки Kafka** (секция «Настройки Kafka»)
Полная таблица из конфигурации gateway: брокеры, все 5 топиков, consumer/worker groups, consumer_start, авто-создание, партиции, репликация, max_message_bytes, request timeout, lag interval, address rewrite, **TLS** (enabled/insecure/server_name/CA), **SASL/ACL** — со строкой-заметкой: *«SASL/ACL не настроен — доступ к топикам по логину/паролю планируется (AUD-25)»*. Паролей в выводе пока нет нечего маскировать; когда SASL появится — маскировка в UI-слое (помечено в коде).

### Живая проверка на вашем кластере — важные находки
```
HA: degraded | HA не гарантирован: брокеров 1, для HA нужно 3
brokers: [(1, '31.28.27.171:9093', True)]
topics: 6 (llm.requests/events/completed/failed/dlq + __consumer_offsets)
```
- **Ваш кластер — один брокер** → предупреждение HA показывается корректно.
- Пойман и исправлен баг точности: `sarama.Broker.Connected()` у свежего клиента не dial-ит (проверяет только открытое соединение) → живой брокер показывал `connected=false`. Теперь честный зонд `Open(cfg)/Close()` на каждый брокер (+ сигнатура `Open(*Config)` в sarama v1.60.2).
- Адрес `31.28.27.171:9093` — advertised-адрес брокера (не домен `kafka.sytes.ru`) — это нормально.

### Попутно исправлено
- **`manager_test.go` не попал в коммит аудита утечек** (`36b8e13`) — в чистом чекауте HEAD-тесты `internal/jobs` не собирались бы (в рабочем дереве фикс был, поэтому прогоны не падали). Закоммичен (`359f2b1`).

### Тесты и проверки
- Новые: `TestClusterInfoNoBrokers/Unreachable/BadTLS`, `TestKafkaEndpoint` (401/200/settings/cluster), `TestBuildClusterInfoHA` (ok/degraded×2/unavailable).
- **16/16 Go-пакетов · lint 98 (baseline) · vitest 41/41 · tsc strict · оба репозитория = `359f2b1`, сервис перезапущен.**

Напоминание: в kilg накопилось ~30 неподнятых коммитов — `git -C /Users/support/go/kilg push origin master`.
