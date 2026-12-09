---
name: dashboard-dev
description: "Write Ceph Manager Dashboard code (Angular/Carbon frontend and Python controllers/services) that follows team standards. Use when adding or modifying files under src/pybind/mgr/dashboard/, including .ts, .html, .scss, and .py files, new components, forms, tables, modals, API services, REST endpoints, or OpenAPI docs. Works together with dashboard-test and dashboard-review."
---

# Dashboard Development

Write dashboard code that already meets the team standards, so review has little left to flag.

Standards: [STANDARDS.md](../STANDARDS.md). Read the relevant section before writing code and do not restate it here.

Companion skills: `dashboard-test` (tests and checks), `dashboard-review` (read-only review).

## Before you write

1. Identify the layer: frontend, backend, or both.
2. Find the nearest existing exemplar and follow it:
   - List with details: `frontend/src/app/ceph/pool/pool-list/`
   - API service: `frontend/src/app/shared/api/pool.service.ts`
   - Thin controller: `controllers/auth.py`
   - REST controller plus domain service plus UI router: `controllers/rbd.py`, `controllers/cephfs.py`
3. Check `frontend/src/app/shared/` for an existing component, service, validator or pipe before creating one.
4. Do not copy legacy patterns from older files (`NgbModal`, `cd-modal`, Formly `form-control`).

## Frontend rules (summary)

Details and tables in the Frontend section of [STANDARDS.md](../STANDARDS.md).

- Reuse shared components: `cd-table`, `cd-table-actions`, `cd-table-key-value`, `cd-tearsheet`, `cd-page-header`, `cds-modal` via `ModalCdsService`.
- Use Carbon (`carbon-components-angular`), its utility classes and tokens. Do not add SCSS. If unavoidable, add a comment explaining the Carbon limitation.
- HTTP lives in `shared/api/*` services extending `ApiClient`. Never inject `HttpClient` in a feature component.
- Wrap mutations in `TaskWrapperService.wrapTaskAroundCall()`.
- Forms use `CdFormGroup` and `CdValidators`. In CRUD forms, `FormField.key` must match the request body keys.
- Every user-visible string is translatable: `$localize` in TypeScript, `i18n`, `i18n-aria-label`, `i18n-title` in HTML. Use `ActionLabelsI18n` for action labels.
- New UI is accessible: labels, aria attributes, keyboard operation.

## Backend rules (summary)

Details in the Backend section of [STANDARDS.md](../STANDARDS.md).

- Controllers stay thin: routing, permissions, delegation, serialization, docs. Ceph and orchestrator logic goes in `services/`.
- Pick the router deliberately: `@APIRouter` (public REST), `@UIRouter` (UI helpers), `@Router` (internal).
- Every endpoint has a `Scope` and the matching `@ReadPermission`, `@CreatePermission`, `@UpdatePermission` or `@DeletePermission`.
- Operations that return HTTP 202 use `@Task(...)`.
- Public endpoints get `@APIDoc` on the class and `@EndpointDoc` on each method.
- Raise `DashboardException` with the right HTTP code. Use `SecretStr` for sensitive fields. Do not leak internals in errors.
- After any public API change run `tox -e openapi-fix`, then `tox -e openapi-check`.

## Workflow

1. State the plan briefly: which files change and which exemplar is followed.
2. Implement in small steps. Keep changes limited to what was asked; do not refactor unrelated legacy code.
3. Run quick checks on the changed files only, per [Run checks efficiently](../STANDARDS.md#run-checks-efficiently). Leave the full lint and test suites to `dashboard-test`:
   - Frontend: `cd frontend && npx prettier --check <files> && npx eslint <files>`
   - Backend: `tox -e lint` from `src/pybind/mgr/dashboard/`
4. If you added user-visible strings, run `npm run i18n` from `frontend/`.
5. For UI changes, verify the build with `npm run build` from `frontend/` and restart Cephalobox by bringing it down then up (`podman compose ... down && podman compose ... up -d cephalobox`) to load new assets. Do this once, after the last source edit, not after every change.
6. Hand off to `dashboard-test` to add or update tests (including unit and Cypress e2e tests), validate against Cephalobox, and run full checks. New logic without tests is not finished.
7. Offer `dashboard-review` for a read-only self-review before the PR is opened.

## Self-check before finishing

Blockers in the severity guide of [STANDARDS.md](../STANDARDS.md) must be absent:

- [ ] Shared components used; no bespoke tables or modals
- [ ] No direct `HttpClient` in feature components
- [ ] No new local SCSS without a justifying comment
- [ ] i18n on all new strings
- [ ] Permissions and router type correct; no business logic in controllers
- [ ] `@EndpointDoc` present and `openapi.yaml` updated if the API changed
- [ ] Frontend build succeeds (`npm run build`)
- [ ] Tests (unit and Cypress e2e) and live validation completed (via `dashboard-test`)

## Commit conventions

Use the `mgr/dashboard:` prefix, an imperative summary of 72 characters or fewer, and `Signed-off-by` (`git commit -s`). See [STANDARDS.md](../STANDARDS.md#development-workflow). Only commit when the user asks.
