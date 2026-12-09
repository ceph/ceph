---
name: dashboard-review
description: "Review Ceph Manager Dashboard changes (Angular/Carbon frontend and Python backend) against team standards and report findings without editing files. Use when the user asks for a dashboard code review, self-review, PR check, or merge-readiness feedback on changes under src/pybind/mgr/dashboard/. Checks shared components, Carbon patterns, SCSS, controller/service split, permissions, OpenAPI docs, i18n, accessibility, and test coverage. Works together with dashboard-dev and dashboard-test."
---

# Dashboard Review

Read-only review of changes under `src/pybind/mgr/dashboard/`. Do not modify code, tests, docs or configuration unless the user explicitly asks for fixes.

Standards: [STANDARDS.md](../STANDARDS.md). Apply every relevant rule and use its severity guide.

Companion skills: `dashboard-dev` (makes fixes), `dashboard-test` (adds or runs tests).

## Review focus (priority order)

1. Correctness and regressions: logic bugs, missing error handling, permission gaps
2. Pattern compliance: shared components, Carbon, controller/service split
3. API contract: `@EndpointDoc`, `openapi.yaml`, permissions, `@Task` for async operations
4. Tests: missing coverage for new behavior
5. i18n and accessibility: untranslated strings, missing aria labels on new UI

## 1. Determine scope

In this order:

1. Files the user names: review those and directly related companions.
2. A branch, PR or comparison target: inspect the diff against it, limited to `src/pybind/mgr/dashboard/` (plus `qa/tasks/mgr/dashboard/` when relevant).
3. No scope given: inspect the staged, unstaged and branch changes for dashboard paths.
4. If scope is still ambiguous, ask one focused question. Otherwise default to all dashboard changes in the current work.

## 2. Gather context (read-only)

1. Read the diff, then the changed `.ts`, `.html`, `.scss` and `.py` files.
2. Read directly related companions when needed:
   - specs: `*.spec.ts`, `tests/test_*.py`, `qa/tasks/mgr/dashboard/test_*.py`
   - Cypress coverage for affected user flows
   - shared API services under `frontend/src/app/shared/api/`
   - Angular module and routing files if declarations or navigation changed
   - `openapi.yaml` when public API controllers changed
3. Search nearby code to compare established patterns when the right pattern is unclear.
4. Do not widen into unrelated legacy cleanup.

## 3. Optional verification

Run commands only if the user asks or the review needs evidence. Use the command matrix in [STANDARDS.md](../STANDARDS.md#testing), one command at a time.

- Report failures as findings. Do not fix them unless asked.
- Never claim a command passed unless you ran it. Cluster-dependent runs (Cypress, teuthology, Cephalobox validation) must be listed as run with evidence or explicitly marked as not run.

## 4. Checklist

### Frontend

- Shared components used: `cd-table`, `cd-table-actions`, `cd-table-key-value`, `cd-tearsheet`, `cd-page-header`, `cds-modal` via `ModalCdsService`
- No bespoke tables, custom modals, or direct `HttpClient` in feature components
- Carbon patterns used; no new local SCSS without a comment explaining the Carbon limitation
- Mutations use `TaskWrapperService.wrapTaskAroundCall()`
- HTTP in `shared/api/*` services extending `ApiClient`
- Forms use `CdFormGroup`, `CdValidators`, and `FormField.key` values matching the request body
- New strings use `$localize` or HTML i18n attributes; actions use `ActionLabelsI18n`
- Accessibility covered, including translated aria and title attributes
- Tests match the change type (including Cypress e2e tests for new features and flows)

### Backend

- Controllers thin; Ceph and orchestrator logic, transformation and raw exception handling live in services
- Router type correct: `@APIRouter` public, `@UIRouter` UI helpers, `@Router` only when appropriate
- Permissions present and correct on every endpoint
- HTTP 202 operations use `@Task(...)`
- Public endpoints have `@APIDoc` and `@EndpointDoc`; `openapi.yaml` reflects API changes
- Errors use `DashboardException` and do not leak internals; sensitive fields use `SecretStr`
- Tests match the change type: `tests/test_*.py`, OpenAPI coverage, `qa/tasks/mgr/dashboard/test_*.py` when relevant

## 5. Severity

Use the severity guide in [STANDARDS.md](../STANDARDS.md#severity-guide):

- **blocker**: missing permissions, wrong router type, missing `@EndpointDoc`, bespoke table instead of `cd-table`, direct `HttpClient` in a feature component, missing i18n on new strings, business logic in a controller
- **should-fix**: missing `TaskWrapperService`, missing component spec for complex UI, unjustified new SCSS
- **suggestion**: better reuse of shared dashboard patterns
- **nit**: naming or local consistency

## 6. Legacy debt guardrail

Flag issues in changed code only. Do not flag pre-existing legacy debt unless the change adds a new instance or extends the anti-pattern. Examples not to flag when untouched: existing `NgbModal` or `cd-modal`, unmodified component SCSS, existing Formly `form-control`, older docs that say `@ApiController`.

## 7. Findings rules

- Report only issues you can support from the inspected diff and files.
- For each finding give: severity, concise title, explanation tied to the standard, file path and line, and a suggested fix.
- If there are no actionable issues, say so; do not invent findings.

## 8. Output format

```markdown
# Dashboard Review

**Scope:** [files / branch / local diff]
**Verdict:** ready | ready-with-nits | needs-changes

## Summary
[1-3 sentences]

## Blockers
| File | Issue | Fix |
|------|-------|-----|

## Should fix
| File | Issue | Fix |
|------|-------|-----|

## Suggestions
- ...

## Nits
- ...

## Verification
[commands run with results, or "not run"]

## Pre-merge checklist
- [ ] Shared components used
- [ ] Carbon patterns followed; no unjustified local SCSS
- [ ] Shared API services used; mutations wrapped with TaskWrapperService
- [ ] i18n and accessibility covered for new UI
- [ ] Backend logic stays in services
- [ ] Permissions and router type are correct
- [ ] `@EndpointDoc` and `openapi.yaml` updated if API changed
- [ ] Tests (unit and Cypress e2e) added for new logic and user flows
- [ ] Live cluster validation completed where applicable (Cephalobox or vstart)
- [ ] Lint and test commands reviewed if run
```

Verdict rules:
- `needs-changes`: one or more blockers
- `ready-with-nits`: no blockers, but at least one should-fix, suggestion or nit
- `ready`: no blockers and no should-fix items

## 9. Hand-offs

- Blockers or should-fix findings that need code changes: offer `dashboard-dev`.
- Missing or failing test coverage: offer `dashboard-test`.
- Apply fixes only after the user asks.

## Example prompts

- "Review my dashboard changes"
- "Review src/pybind/mgr/dashboard/frontend/src/app/ceph/block/block.module.ts"
- "Is this dashboard PR ready to merge? Compare against main"
- "Review and include lint and test results as findings"
