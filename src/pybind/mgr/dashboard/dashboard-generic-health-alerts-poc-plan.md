# Ceph Dashboard & Prometheus Generic Health Detail Alerts POC Plan

## Top-Level Overview

Currently, Ceph health check messages from `ceph health detail` (e.g. `OSD_DOWN`, `POOL_FULL`, `MON_CLOCK_SKEW`) are not dynamically exposed to Prometheus and the Ceph Dashboard alerts UI for most health checks. Only a small hardcoded set of checks (`CEPHADM_CERT_ERROR`, `CEPHADM_CERT_WARNING`, `BLUESTORE_FREE_FRAGMENTATION`) have custom message extraction in the Prometheus mgr module. For all other health checks, the `message` label in the `ceph_health_detail` metric is left blank, forcing Prometheus alert rules to use static descriptions and preventing the Dashboard from displaying specific detail messages (such as which OSD is down or which pool is full).

This POC designs and implements a generic framework across the Prometheus exporter and Prometheus alert rules so that:
1. All existing health checks automatically expose their summary and itemized detail messages.
2. Any newly introduced health check in Ceph is automatically ingested, converted to a Prometheus metric with message labels, and alerted on via a generic fallback rule without requiring explicit hardcoded handling.
3. The Ceph Dashboard UI displays these alerts with detailed messages and groups multiple sub-alerts (e.g. multiple OSDs down under `CephOSDDown`) in its existing grouped alert list and notification panel.

---

## Edge Cases & Safeguards

| Category | Edge Case / Scenario | Design Safeguard & Handling |
|---|---|---|
| **Health Payload Schema** | `summary` is missing, `None`, empty dict `{}`, or plain string instead of dict | Safe extraction helper with type checks (`isinstance(summary, dict)` vs `str`), falling back to empty string or detail message. |
| **Health Payload Schema** | `detail` list contains whitespace-only strings or empty dicts (`{'message': ''}`) | Strip entries and filter out blank/empty messages before registering metric series. |
| **Health Payload Schema** | Check has neither summary nor details | Fallback to emitting a metric with `message=''` to preserve active state detection without crashing. |
| **Metric Cardinality & Scale** | A health check has an unusually large detail list (e.g., hundreds of PGs degraded) | Apply a configurable cap (e.g., matching Ceph's `mon_health_max_detail`, default 50 items) to prevent metric cardinality explosion. |
| **Dynamic Label Lifecycle** | A message changes dynamically while check is active (e.g., `osd.1 down` -> `osd.1, osd.2 down`) | Track previously active `(name, severity, message)` label tuples per check; when message changes or check clears, set previous series value to `0` / clear stale series so old messages don't persist as active. |
| **Muted Checks** | Check is muted via `ceph health mute` (`muted: True` or in `mutes: [...]`) | Inspect `check_data.get('muted')` and propagate muted status or filter according to Prometheus module mute configuration. |
| **Alert Rule Deduplication** | A specific rule (e.g., `CephOSDDown`) and the generic fallback rule fire simultaneously | Define the generic fallback rule to exclude checks handled by specific alert rules (e.g. `ceph_health_detail{name!~"OSD_DOWN|POOL_FULL|..."} > 0`) or configure Alertmanager inhibition rules. |
| **UI Formatting** | Alert messages containing special characters, quotes, or newlines | Sanitize multiline strings in `PrometheusAlertFormatter` and verify Carbon table/key-value card rendering. |
| **UI Grouping** | Transition between 1 sub-alert (`alert_count: 1`) and multiple sub-alerts (`alert_count > 1`) | Ensure `ActiveAlertListComponent` correctly renders key-value details for single alerts and nested sub-tables for multi-item alert groups. |

---

## Sub-Tasks

### Sub-Task 1: Generic Health Check Message Extraction in `mgr/prometheus`

- **Intent:**
  Eliminate the hardcoded whitelist (`HEALTH_CHECKS_WITH_MESSAGE`) in `src/pybind/mgr/prometheus/module.py` and implement a generic extraction mechanism that populates the `message` label of `ceph_health_detail` for all active health checks while safely handling metric lifecycle and edge cases.

- **Expected Outcomes:**
  - When a health check has multiple `detail` entries (e.g. multiple down OSDs or expired certificates), a `ceph_health_detail` metric is emitted for each individual detail item up to the safety limit.
  - When a health check has only a `summary` message without itemized details, a `ceph_health_detail` metric is emitted with the summary message.
  - Metric label changes (e.g. dynamic message updates) and check resolution properly set obsolete metric series to 0 / clear them.
  - All schema variations (dict summary, string summary, empty summary, empty detail list, muted checks) are handled safely without exceptions.
  - Unit tests in `src/pybind/mgr/prometheus/test_module.py` cover all edge cases and pass.

- **Todo List:**
  - [x] Implement `_extract_health_check_messages(health_check, health_data)` in `src/pybind/mgr/prometheus/module.py` to replace `_process_health_checks_with_message` and remove `HEALTH_CHECKS_WITH_MESSAGE`.
  - [x] Support both per-detail emission (when `detail` list is populated) and summary fallback.
  - [x] Implement active label tracking in `HealthHistory` / metric updater to clear/zero out previous metric series when messages change or checks resolve.
  - [x] Add unit test cases in `src/pybind/mgr/prometheus/test_module.py` for:
    - Multi-detail check (e.g., `OSD_DOWN` with multiple OSDs)
    - Summary-only check (e.g., `MON_CLOCK_SKEW`)
    - String vs dict summary schemas
    - Empty or missing summary and detail fields
    - Dynamic message transitions and check recovery/clearing
    - Muted health checks

- **Relevant Context:**
  - `src/pybind/mgr/prometheus/module.py` (`_extract_health_check_messages`, `get_health`, `HEALTH_DETAIL_MAX_MESSAGES`, `HEALTHCHECK_DETAIL`, `HealthHistory`)
  - `src/pybind/mgr/prometheus/test_module.py` (test cases for health metrics)

- **Status:** `[x] done`

---

### Sub-Task 2: Dynamic Alert Descriptions and Generic Fallback Rule in `ceph-mixin`

- **Intent:**
  Update Prometheus alert rules in `monitoring/ceph-mixin` so that alert annotations dynamically display `{{ $labels.message }}` and add a generic catch-all alert rule for any active health check that does not have a dedicated rule without causing duplicate alert storms.

- **Expected Outcomes:**
  - Specific health check alert rules (e.g. `CephOSDDown`, `CephMonDiskspaceLow`, `CephPoolFull`) include `{{ $labels.message }}` in their `description` or `summary` annotations.
  - A fallback generic alert rule (e.g. `CephHealthCheckGeneric`) fires for any new or unmapped health check code.
  - Specific alert checks are filtered from the fallback rule (or suppressed) to prevent duplicate alerts for the same event.
  - Generated Prometheus alert rule files and test suites in `monitoring/ceph-mixin/` validate cleanly.

- **Todo List:**
  - [x] Update health check alert definitions in `monitoring/ceph-mixin/prometheus_alerts.libsonnet` to incorporate `{{ $labels.message }}`.
  - [x] Add the generic fallback alert rule `CephHealthCheckGeneric` with dynamic summary and description annotations, excluding explicitly mapped checks.
  - [x] Regenerate `monitoring/ceph-mixin/prometheus_alerts.yml`.
  - [x] Update alert test fixtures in `monitoring/ceph-mixin/tests_alerts/test_alerts.yml` to verify that alerts fire with the expected message labels, dynamic descriptions, and no duplicate firings.

- **Implementation Notes:**
  - 38 dedicated `ceph_health_detail`-based rules now prefix their `description` with `{{ if $labels.message }}{{ $labels.message }}. {{ end }}`, so the message is rendered only when the label is non-empty (keeps old behaviour when the exporter emits an empty message). `CephMonDownQuorumAtRisk` and `CephObjectMissing` were left unchanged because their expressions are multiplied by other series (labels are not preserved reliably). `CephCertificateError/Warning` and `CephOSDFreeSpaceFragmentation` already used the message.
  - `CephHealthCheckGeneric` (`group: generic`, severity `warning`, `for: 1m`) matches `ceph_health_detail{name!~"<dedicatedHealthChecks>"} > 0`. The exclusion list is the `dedicatedHealthChecks` array at the top of `prometheus_alerts.libsonnet` and must be extended whenever a new dedicated rule is added.
  - `prometheus_alerts.yml` was updated by applying only the delta between jsonnet output before/after this change, because the committed file already drifted from the committed libsonnet (e.g. `CephPGImbalance`); that unrelated drift was intentionally not touched.
  - `promtool test rules tests_alerts/test_alerts.yml` still reports the same 12 pre-existing failures lines (NVMeoF CPU, node bonding, RBD mirror) as before; all new tests pass. `promtool check rules` and `tests_alerts/validate_rules.py` report no problems.

- **Relevant Context:**
  - `monitoring/ceph-mixin/prometheus_alerts.libsonnet` (Alert definitions for cluster health, certmgr, osd, mon, pool, etc.)
  - `monitoring/ceph-mixin/prometheus_alerts.yml` (Compiled alert rules)
  - `monitoring/ceph-mixin/tests_alerts/test_alerts.yml` (Prometheus alert rule test suites)

- **Status:** `[x] done`

---

### Sub-Task 3: Dashboard UI Verification and Message Formatting

- **Intent:**
  Verify and ensure that Ceph Dashboard's Prometheus alert pipeline correctly formats, displays, and groups the detailed health check messages in both the Active Alert List and Notification Panel.

- **Expected Outcomes:**
  - Single alerts show the detailed message in their description column and expanded details view.
  - Grouped alerts with multiple instances (e.g., multiple OSD down alerts under `CephOSDDown`) display the sub-alert count badge and expand to show each itemized message (e.g., `osd.0 is down`, `osd.1 is down`).
  - Notification panel toasts and notification entries display the alert name, state, and specific detail message with proper text formatting.

- **Todo List:**
  - [x] Verify `PrometheusAlertFormatter` in `src/pybind/mgr/dashboard/frontend/src/app/shared/services/prometheus-alert-formatter.ts` handles multi-line, long strings, and special characters cleanly.
  - [x] Verify `ActiveAlertListComponent` template and model handling for single-item expanded key-value view and multi-item sub-table view.
  - [x] Add/update frontend unit tests in `prometheus-alert-formatter.spec.ts` and `active-alert-list.component.spec.ts` for grouped and single health check alerts with detail messages.

- **Implementation Notes:**
  - `PrometheusAlertFormatter`: Safe access for `alert.annotations?.description`, safe `appendSourceLink` fallback when `url` is absent or message is empty/undefined, and full metadata mapping for dynamic descriptions.
  - `PrometheusAlertLabels`: Extended model in `prometheus-alerts.ts` to support dynamic metric labels (e.g., `message`, `name`, and index signature) while keeping strict type compliance.
  - `ActiveAlertListComponent`: Isolated test harness declarations (`ActiveAlertListComponent`, `PrometheusTabsComponent`) and verified single-item detail rendering (`cd-table-key-value` with `showMultiLineText: true` and `multilineTextKeys: ['description', ...]`) and multi-item sub-alert table rendering with `innerColumns` (`annotations.description`).
  - Unit tests: Added comprehensive test cases in `prometheus-alert-formatter.spec.ts` (11 tests passing) and `active-alert-list.component.spec.ts` (9 tests passing), validating dynamic messages, multiline strings, sub-alert grouping, source links, and filtering.

- **Relevant Context:**
  - `src/pybind/mgr/dashboard/frontend/src/app/shared/services/prometheus-alert-formatter.ts`
  - `src/pybind/mgr/dashboard/frontend/src/app/shared/services/prometheus-alert.service.ts`
  - `src/pybind/mgr/dashboard/frontend/src/app/shared/models/prometheus-alerts.ts`
  - `src/pybind/mgr/dashboard/frontend/src/app/ceph/cluster/prometheus/active-alert-list/active-alert-list.component.html`
  - `src/pybind/mgr/dashboard/frontend/src/app/ceph/cluster/prometheus/active-alert-list/active-alert-list.component.ts`

- **Status:** `[x] done`
