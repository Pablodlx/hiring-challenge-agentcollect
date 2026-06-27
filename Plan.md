# AgentCollect — Automated UX Bug Detection via PostHog Session Replay Analysis

**Status:** Architecture Plan (Greenfield)  
**Author:** Senior Staff Engineer  
**Date:** 2026-06-27  
**Surfaces in scope:** Debtor pages (payment, dispute) · Client dashboards (case management)

---

## Context

AgentCollect operates in the debt collection domain — one of the highest-stakes UX environments possible. Debtors on payment and dispute flows are already in a stressful situation; a confusing UI at the wrong moment causes abandonment, regulatory risk, and lost resolution rates. Client dashboards carry case management data that drives operational decisions. UX regressions in either surface often go unreported because debtors don't submit support tickets — they just leave.

The goal is a proactive system that ingests PostHog session replay event traces, sanitizes all sensitive data before any processing, computes behavioral signals, compares them against statistical baselines, and surfaces friction anomalies to engineering without waiting for user complaints.

---

## 1. Privacy-First Architecture

### The Non-Negotiable Constraint

**No raw session data, no selector-mapped PII, and no debtor-identifiable information ever reaches an LLM or leaves the sanitization boundary.** This is enforced architecturally, not by convention.

### Dual-Surface Trust Model

| Surface | Sensitivity | Sanitization Strategy |
|---|---|---|
| Debtor pages (payment, dispute) | Critical — PII, financial data | Strip-by-default; only behavioral metadata survives |
| Client dashboards (case management) | High — business data | Strip PII fields; preserve structural signals |

### Layer 0: PostHog SDK Configuration (Collection Time)

Before any event leaves the browser, the PostHog SDK must be configured to prevent PII collection at the source. This is the first defense layer.

```javascript
// posthog.init() — Debtor surface (maximum restriction)
posthog.init(POSTHOG_KEY, {
  session_recording: {
    maskAllInputs: true,          // masks all form inputs at DOM level
    maskInputFn: (text) => '*'.repeat(text.length), // length-preserving mask
    blockClass: 'ph-no-capture',  // block elements explicitly
    maskTextSelector: '[data-sensitive]', // declarative PII tagging
  },
  sanitize_properties: (properties, event) => {
    // Strip any value that looks like a financial identifier or personal data
    return sanitizeAtSource(properties);
  },
  person_profiles: 'never',     // no person profiles on debtor surface
})
```

For the debtor surface, session replays capture **interaction geometry only**: click coordinates, scroll depth/velocity, element bounding boxes, timing, and navigation events. Text content is never captured.

For the client dashboard surface, `maskAllInputs` is still `true`; case IDs are hashed server-side before storage.

### Layer 1: Ingestion Sanitization Pipeline

PostHog events flow into a sanitization worker **before** they touch any persistent store or downstream system.

```
PostHog Webhook → Sanitization Worker → Clean Event Store → Detector
                        ↑
                  runs in-VPC, no egress
```

**Sanitization Worker responsibilities:**

1. **PII field stripping** — Remove or hash: `$current_url` path segments containing IDs, `$referrer`, any `properties.$set` object, `distinct_id` → replaced with a session-scoped pseudonym derived from HMAC-SHA256(debtor_id, daily_rotation_key).

2. **URL normalization** — `/debtors/12345/payment` → `/debtors/{id}/payment`. Use a regex pattern library, not a selector list. Preserve the route template; discard the parameter values.

3. **Coordinate bucketing** — Click (x, y) → bucketed to 20px grid to prevent fingerprinting via interaction pattern (e.g., "always clicks at exactly 312,189 which is where John Doe's name appears").

4. **Behavioral-only output schema** — The sanitized event is a strongly typed struct:

```typescript
interface SanitizedEvent {
  session_id: string;          // HMAC pseudonym, rotates daily
  surface: 'debtor' | 'client';
  route_template: string;      // e.g. /payment/{id}/confirm
  event_type: EventType;       // CLICK | SCROLL | INPUT_FOCUS | NAV | RAGE_CLICK | ...
  timestamp_offset_ms: number; // relative to session start, NOT wall clock
  element_role: string;        // ARIA role or tag name only, NOT id/class/text
  element_depth: number;       // DOM depth — structural, not semantic
  viewport: { w: number; h: number }; // bucketed to device class
  scroll_y_pct: number;        // 0–100, not absolute px
  had_network_error: boolean;
}
```

This schema is the **contract**. Nothing outside it reaches the detector or LLM.

### Layer 2: Data Residency and Retention

- Sanitized events: retained 90 days in ClickHouse (self-hosted or BigQuery if already in stack).
- Raw PostHog replay data: never exported; stays in PostHog's EU region under their DPA.
- Baseline statistics: retained indefinitely (they're aggregate, not individual).
- LLM prompt content: sanitized event sequences only. No replay URLs, no identifiers. Logged for 7 days for debugging, then purged.

---

## 2. Heuristic-Based Signal Detection (No Hardcoded Selectors)

### Design Principle

Selectors rot. ARIA roles and behavioral geometry are stable. The detector operates on **what the user did** (timing, pattern, outcome), not **which specific button they clicked**.

### Signal Taxonomy

Signals are computed from the sanitized event stream in a streaming fashion (per session, in near real-time).

#### Tier 1 — High-Confidence Frustration Signals

| Signal | Definition | Parameters |
|---|---|---|
| **Rage Click** | ≥ N clicks within T ms in a radius R around the same element role | N=3, T=1000ms, R=40px |
| **Dead Click** | Click followed by no DOM mutation, no navigation, no network request within T ms | T=300ms |
| **Form Abandonment** | User focused ≥ 1 input, spent ≥ D seconds, never submitted | D=30s |
| **Error Loop** | Same error-type event (network 4xx/5xx, validation) fired ≥ N times in session | N=2 |
| **Thrash Navigation** | User navigates A→B→A→B within T seconds | T=30s |
| **Input Wipe** | Input focused, value entered (keydown events), value cleared, focus lost without submit | — |

#### Tier 2 — Contextual Friction Signals (need baseline to interpret)

| Signal | Definition | Baseline required |
|---|---|---|
| **Excessive Dwell** | Time on route_template > 2σ above cohort median | Yes — per route, per device class |
| **Scroll Reversal Density** | >3 up-reversal events in a single viewport height traversal | Yes — varies by content length |
| **Funnel Step Timeout** | Time between expected sequential steps > 3σ baseline | Yes — per funnel, per step |
| **Premature Exit** | Session ends before reaching terminal event for the route | Yes — expected completion rate |

#### Tier 3 — Emerging Signals (LLM-assisted labeling)

These are sequences that don't fit the above but look anomalous in embedding space — see Section 4 on extensibility.

### Signal Computation Architecture

Signals are computed by a **Streaming Signal Processor** that maintains a per-session state machine:

```
Sanitized Event Stream (Kafka topic: posthog.sanitized)
        │
        ▼
Session Aggregator (stateful, keyed by session_id)
        │ emits SessionWindow every 30s or on session_end
        ▼
Signal Extractor (stateless, pure functions per signal)
        │ emits SignalVector
        ▼
Baseline Comparator
        │ emits AnomalyScore
        ▼
Alert Router
```

Each signal extractor is a **pure function** `(SessionWindow) → Signal | null`. Adding a new signal = adding a new function, no schema changes.

---

## 3. Reasoning and Ground Truth: Statistical Baselines

### The Core Problem

Dwell time of 4 minutes on `/payment/{id}/review` is:
- **Normal** if the user is reading a complex payment breakdown with 15 line items
- **Broken** if the page is a simple confirmation with a single CTA

A hardcoded threshold for "too long" will generate noise for the first case and miss bugs in the second. The baseline must be **learned per route × device-class × content-complexity-bucket**.

### Baseline Construction

**Cohort definition:**
- `route_template` — the normalized URL pattern
- `device_class` — Mobile S / Mobile L / Tablet / Desktop (bucketed from viewport)
- `scroll_depth_bucket` — 0–25% / 25–75% / 75–100% (proxy for content length encountered)
- `returning_session` — boolean (returning users are faster; new users read more)

For each cohort, maintain rolling statistics over the last 28 days of **successful sessions** (sessions that reached the terminal event for their funnel):

- Median and 90th/95th/99th percentile for: dwell time, scroll velocity, time-between-steps
- Expected completion rate per funnel step
- Baseline rage-click rate (some users are heavy clickers; normalize)

**Implementation:** ClickHouse materialized views computing percentiles per cohort bucket, refreshed hourly. Store in a fast-read cache (Redis) for the comparator to use at detection time.

### Differentiating Reading from Stuck

The key discriminator is **scroll velocity and continuity**:

| Pattern | Scroll velocity | Reversals | Input activity | Classification |
|---|---|---|---|---|
| Reading | Slow, continuous downward | 0–1 (re-read) | None or low | Reading |
| Stuck / confused | Zero or oscillating | >3 in small range | Repeated focus/blur on same field | Stuck |
| Skimming | Fast downward | 0 | None | Power user |
| Searching | Irregular, many reversals | >5, large range | None | Looking for element |

The signal processor computes a **Reading Confidence Score** (0–1) based on scroll velocity smoothness. If Reading Confidence > 0.7, the weight of Excessive Dwell in the AnomalyScore is discounted by 60%. This prevents false positives for content-heavy pages.

### AnomalyScore Composition

```
AnomalyScore = Σ (signal_weight[i] × z_score[i] × context_discount[i])
```

- `signal_weight`: learned from labeled historical bugs (initially hand-tuned, trained over time)
- `z_score`: how many standard deviations above the cohort baseline
- `context_discount`: Reading Confidence modifier, time-of-day modifier (late-night sessions show different patterns), device modifier

An alert fires when `AnomalyScore > threshold_per_route`. Thresholds start at 2.5σ and are auto-calibrated weekly using precision/recall against confirmed bug reports.

### Ground Truth Feedback Loop

- Every Jira/Linear bug filed that contains a PostHog session URL → auto-tagged as `confirmed_ux_bug` via webhook.
- The session's signals are retroactively labeled as true positives.
- Weekly: retrain signal weights using logistic regression on labeled signal vectors.
- This creates a ground-truth dataset that grows over time without manual curation.

Note: We cannot trust a single long dwell time to define a UX bug. Temporal hysteresis(crrelating time spent +scroll) is absolutely mandatory here to prevent false positives
---

## 4. Extensibility: Detecting Unforeseen Patterns

### The Problem with Rule-Only Systems

New UI components, new flows, new devices create friction patterns that no pre-written heuristic covers. A system that only runs named rules misses the unknown unknowns.

### Two-Track Architecture

**Track A: Rule-based (fast, explainable, low cost)**  
— The Tier 1 and Tier 2 signals above. Always runs. O(n) per event. Results are deterministic.

**Track B: Embedding-based anomaly detection (catches unknown patterns)**  

Session windows are encoded as fixed-length behavioral embedding vectors:

```python
# Session → 128-dim vector
features = [
  rage_click_rate,
  dead_click_rate,
  scroll_reversal_density,
  avg_inter_event_gap_ms,
  funnel_completion_rate,
  input_wipe_count,
  error_event_count,
  nav_thrash_score,
  reading_confidence_score,
  # ... 20 more behavioral features
]
embedding = StandardScaler().fit_transform(features)  # normalized to baseline
```

An **Isolation Forest** model runs over a 7-day sliding window of session embeddings. Sessions in the bottom 2nd percentile of the anomaly score are flagged for Track B review.

Track B detections are **held in a review queue** and passed to Claude Sonnet with a strict prompt:

```
You are analyzing sanitized user session signals — no PII is present.

Session signals: {embedding_features as named key-value pairs}
Route: {route_template}
Cohort baseline: {median and std for each feature}

This session scored in the 98th percentile for anomaly in this cohort.
Identify which combination of signals, taken together, suggest UX friction.
Do not speculate about user identity or intent beyond the signals provided.
Output: a structured friction hypothesis with confidence (low/medium/high) and
the specific signal combination driving it.
```

Claude's output is a **hypothesis**, not a definitive alert. It goes into the review queue for a human to confirm or dismiss. Confirmed patterns are then codified into Track A rules.

**This is the extensibility loop:**

```
Unknown anomaly (Track B) → LLM hypothesis → Human confirms
        → New Track A rule written → Promoted to production
        → Signal added to embedding feature set
```

### Plugin Architecture for New Signal Rules

Track A signals are registered via a simple decorator pattern:

```python
@signal_registry.register(
    surface=['debtor', 'client'],
    tier=SignalTier.ONE,
    weight=0.8
)
def detect_input_wipe(session: SessionWindow) -> Signal | None:
    ...
```

Adding a new signal requires:
1. Write the pure function
2. Register with the decorator (surface, tier, weight)
3. Write a unit test with a synthetic session fixture
4. Deploy — no schema changes, no config file edits

---

## 5. Operational Reliability

### Pipeline SLOs

| Component | SLO | Failure mode |
|---|---|---|
| Sanitization Worker | 99.9% uptime, < 5s lag | Drop events, log to dead-letter queue, alert |
| Signal Processor | p99 < 10s session close to signal emit | Backpressure on Kafka, page on lag > 60s |
| Baseline Comparator | Stale baseline (>2h old) → degrade to Tier 1 only | Log staleness metric, suppress Tier 2 alerts |
| Alert Router | Dedup window 24h per session_id × signal_type | Prevent alert storms during incidents |

### Observability

- **Metric:** `uxbug.signals.emitted` — counter per signal_type, surface, tier
- **Metric:** `uxbug.anomalies.alerted` — counter per route_template
- **Metric:** `uxbug.sanitization.pii_strip_count` — validates sanitizer is active
- **Alert:** `uxbug.sanitization.pii_strip_count == 0 for 10min` → sanitizer is broken
- **Dashboard:** Baseline staleness, Track B queue depth, confirmed bug rate

### Alert Routing

```
AnomalyScore > 2.5σ on Debtor surface  → PagerDuty P2 + Slack #ux-bugs
AnomalyScore > 2.5σ on Client surface  → Slack #ux-bugs only
Track B hypothesis (unconfirmed)       → Linear ticket with "needs-review" label
Confirmed bug (ground truth loop)      → Jira auto-tagged, signals retrained
```

---

## 6. Phased Rollout

### Phase 1 — Foundation (Weeks 1–4)
- PostHog SDK hardening: `maskAllInputs`, `person_profiles: never`, URL normalization
- Sanitization Worker: ingestion webhook → clean event schema → ClickHouse
- Baseline data collection: 4 weeks of sanitized sessions to establish baselines
- No detection yet — only collection and baseline building

### Phase 2 — Tier 1 Signals (Weeks 5–7)
- Implement rage click, dead click, form abandonment, error loop detectors (pure functions)
- Alert routing to Slack (no paging yet)
- Manual review of every alert — tune signal weights

### Phase 3 — Statistical Baselines + Tier 2 (Weeks 8–10)
- Cohort baseline computation in ClickHouse materialized views
- Tier 2 signals: Excessive Dwell, Scroll Reversal Density, Funnel Step Timeout
- Reading Confidence Score to suppress false positives
- Begin PagerDuty routing for debtor surface anomalies

### Phase 4 — Track B + Extensibility Loop (Weeks 11–14)
- Session embedding computation
- Isolation Forest anomaly detection
- LLM hypothesis generation for Track B
- Human review queue (Linear integration)
- Ground truth feedback loop: confirmed bugs → retrain weights

### Phase 5 — Continuous Calibration (Ongoing)
- Weekly threshold auto-calibration
- Monthly signal weight retraining
- Quarterly review of Track A rule coverage vs Track B discovery rate

---

## 7. Technology Decisions

| Concern | Choice | Rationale |
|---|---|---|
| Event streaming | Kafka (or Pub/Sub if GCP) | Durable, replayable, supports backpressure |
| Event store | ClickHouse | Column-oriented, fast aggregation for baselines |
| Baseline cache | Redis | Sub-millisecond reads in comparator hot path |
| Sanitization worker | Python (FastAPI + async) | Regex PII stripping, easy to audit |
| Signal computation | Python (pure functions) | Testable, portable, no framework lock-in |
| Anomaly detection | scikit-learn IsolationForest | Interpretable, no GPU, fits on small instance |
| LLM reasoning | Claude Sonnet (claude-sonnet-4-6) | Best reasoning-to-cost ratio; strict system prompt for PII guardrails |
| Alert routing | PagerDuty + Slack | Standard; Slack for low-urgency, PD for debtor-surface P2s |

Note: Kafka+ClickHouse is the ideal end to end streaming anomaly detection, if this creates too much overhead it can be built on Redis + PostgreSQL.


---

### 8. Startegic Unknowns and Clarifying questions

Do we have already an OLAP store(CLickhouse/bigquery) in our stack?
Are we consuming Posthog data via real-time webhooks, or polling the API?
How do we currently differentiate a debtor rage quitting versus a debtor just refusing to pay?
## Verification Checklist

- [ ] Sanitizer unit tests: inject synthetic PII, assert it never appears in output
- [ ] Signal tests: replay synthetic session fixtures, assert correct signals emitted
- [ ] Baseline staleness test: stale baseline → Tier 2 alerts suppressed
- [ ] LLM prompt audit: review prompt for PII leakage surface (pentest mindset)
- [ ] False positive rate < 5% after 4 weeks of Phase 2 tuning
- [ ] Track B → Track A promotion rate reviewed monthly
- [ ] Data retention verified: raw PostHog data never exported outside PostHog
