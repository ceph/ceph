# Ceph Dashboard Standards

Shared by the `dashboard-dev`, `dashboard-test` and `dashboard-review` skills.

Base path: `src/pybind/mgr/dashboard/` (paths below are relative to it, except
`qa/...`, which is relative to the repository root)

---

## Frontend

### Reuse shared components

| Need | Use | Path |
|------|-----|------|
| Data list | `cd-table` + `cd-table-actions` | `shared/datatable/table/` |
| Key/value details | `cd-table-key-value` | `shared/datatable/table-key-value/` |
| Multi-step wizard | `cd-tearsheet` + `cd-tearsheet-step` | `shared/components/tearsheet/` |
| Page header | `cd-page-header` | `shared/components/page-header/` |
| Modals | `cds-modal` via `ModalCdsService` | `shared/services/modal-cds.service.ts` |
| Delete/confirm | `DeleteConfirmationModalComponent`, `ConfirmationModalComponent` | `shared/components/*-modal/` |
| Form footer | `cd-form-button-panel`, `cd-submit-button`, `cd-back-button` | `shared/components/` |
| Icons | `cd-icon` + `Icons` enum | `shared/components/icon/`, `shared/enum/icons.enum.ts` |
| Help | `cd-helper`, `cd-doc` | `shared/components/helper/`, `doc/` |

**Block:** bespoke data `<table>`, custom modals, direct `HttpClient` in feature components, hand-rolled multi-step forms.

### Carbon Design System (CDS) first

- Use `carbon-components-angular`: `cds-modal`, `cds-text-label`, `cds-select`, `cds-checkbox`, `cds-combo-box`, `cds-tabs`, `cds-loading`, `cds-grid`
- Use utility classes: `cds--type-heading-03`, `cds-mt-3`, `cds-mb-3`
- Use tokens: `var(--cds-border-subtle-01)`, `var(--cds-text-secondary)`
- New modals extend `BaseModal`; open via `ModalCdsService`

**Block:** new `NgbModal` / legacy `cd-modal`, Bootstrap grid for new UI, inline `style=""`, Font Awesome instead of `cd-icon`.

### CSS / SCSS

**Default:** no new `.scss` rules.

Priority: (1) Carbon APIs/utilities → (2) global `frontend/src/styles/vendor/_variables.scss` / `_style-overrides.scss` → (3) component SCSS only with a **comment explaining the Carbon limitation**.

**Block:** SCSS for margins/padding/fonts Carbon already provides; hard-coded colors; duplicate shared-component styles.

### API & state

- HTTP in `shared/api/*` extending `ApiClient`
- `@cdEncode` on services; `toStringEncoded()` for path params
- `getVersionHeaderValue()` for versioned endpoints
- Mutations: `TaskWrapperService.wrapTaskAroundCall()`
- Lists: `ListWithDetails`, `CdTableColumn[]`, `CdTableAction[]`, permission-gated actions

### Forms

- `CdFormGroup`, `CdValidators` (not ad-hoc `Validators.pattern`)
- `cd-form-button-panel` for footers
- CRUD: `FormField.key` must match POST/PUT body keys

### i18n

- TS: `$localize\`...\``
- HTML: `i18n`, `i18n-aria-label`, `i18n-title`
- Action labels: `ActionLabelsI18n` from `shared/constants/app.constants.ts`
- One translatable unit per `i18n` block

### Frontend tests

| Change | Test |
|--------|------|
| Utils, pipes, validators, services | Jest `*.spec.ts` |
| Forms, wizards, conditional UI | Component spec |
| Features, user flows, tables & filtering | Always write Cypress e2e (`*.e2e-spec.ts` + `*.po.ts`) |
| Bug fix | Regression test |

---

## Backend

### Controller vs service

**Controllers** (`controllers/`): routing, permissions, delegate to services, serialize, document.

**Services** (`services/`): code that talks to Ceph or external daemons and
returns dashboard-ready data. Includes:
- Cluster commands (`CephService.send_command`, mgr maps)
- Domain logic per feature (`rbd.py`, `cephfs.py`, `orchestrator.py`, …)
- External API clients (`rgw_client.py`, `nvmeof_client.py`, …)
- Error wrapping (`DashboardException`, `handle_*_error` context managers)
Controllers call services; they do not contain multi-step Ceph logic,
data transformation, or raw rados/rbd exception handling.

**Block:** substantial Ceph/orchestrator logic in controllers.

References:
- `controllers/auth.py` — thin REST controller; delegates to `services/auth.py`; `@EndpointDoc` + OpenAPI schemas
- `controllers/rbd.py` — REST + `RbdService`; `handle_*_error` decorators; `@UIRouter` UI companion (`RbdStatus`)
- `controllers/cephfs.py` — REST + `services/cephfs.py`; `@EndpointDoc` schemas; `@UIRouter` UI helpers

### Routing & permissions

| Decorator | URL | Use |
|-----------|-----|-----|
| `@APIRouter('/path', Scope.X)` | `/api/...` | Public REST |
| `@UIRouter('/path', Scope.X)` | `/ui-api/...` | UI-only helpers |
| `@Router('/path')` | root | Internal |

**Require:** `Scope`, `@ReadPermission` / `@CreatePermission` / `@UpdatePermission` / `@DeletePermission`, `@Task(...)` for HTTP 202 ops.

### OpenAPI

On `@APIRouter` endpoints:

- `@APIDoc("Description", "Tag")` on class
- `@EndpointDoc("Summary", parameters={...}, responses={...})` on methods

```python
"pool_name": (str, "pool name"),
"options": ({"k": (int, "chunks")}, "options dict"),
```

**Block:** new/changed public endpoints without docs; API change without `openapi.yaml` update (`tox -e openapi-fix` then `openapi-check`).

### Errors

- `DashboardException` with correct HTTP codes
- `SecretStr` for sensitive CRUD fields
- No bare exceptions leaking internals

### Backend tests

| Change | Test |
|--------|------|
| Logic | `tests/test_*.py` (`tox -e py3`) |
| Public endpoint | Unit test + OpenAPI |
| Cluster integration | `qa/tasks/mgr/dashboard/test_*.py` |

---

## Development workflow

1. Find the nearest exemplar before writing new code (see Key paths).
2. Implement following the Frontend and Backend rules above.
3. Run the checks in the command matrix below.
4. API changed: `tox -e openapi-fix`, then `tox -e openapi-check`.
5. User-visible strings changed: `npm run i18n` from `frontend/`.
6. Commit with the `mgr/dashboard:` prefix, imperative summary of 72 characters
   or fewer, and `Signed-off-by` (`git commit -s`). See `SubmittingPatches.rst`.

Do not copy legacy patterns into new code (`NgbModal`, `cd-modal`, Formly
`form-control`, `@ApiController` in older docs).

---

## Testing

### Command matrix

Run from `src/pybind/mgr/dashboard/` unless noted.

| Goal | Command |
|------|---------|
| Frontend lint | `cd frontend && npm run lint` |
| Frontend auto-fix | `cd frontend && npm run fix` |
| Frontend unit tests (CI mode) | `cd frontend && npm run test:ci` |
| Frontend e2e (Cypress) | `./run-frontend-e2e-tests.sh` or `cd frontend && npm run e2e:ci` |
| Backend lint | `tox -e lint` |
| Backend unit tests | `tox -e py3` |
| OpenAPI spec | `tox -e openapi-fix`, then `tox -e openapi-check` |
| Backend API integration | `./run-backend-api-tests.sh` (teuthology `vstart_runner`) |
| PR CI triggers | `jenkins test dashboard`, `jenkins test api` (one per comment) |

### Run checks efficiently

Every check costs time and tokens. Across `dashboard-dev`, `dashboard-test`, `dashboard-review` and `dashboard-pr`:

- Run a check once per state of the code. Do not repeat a passing check unless files changed afterwards; reuse and cite the earlier result.
- Narrow first: one spec (`npx jest <spec>`), related specs (`npx jest --findRelatedTests <files>`), `npx prettier --check <files>`, `npx eslint <files>`.
- Run the full suite (`npm run test:ci`, `tox -e py3`) and the full `npm run lint` once, at the end, only when the change is broad. CI runs them again on the PR.
- Do not rebuild the UI or restart Cephalobox unless frontend sources changed since the last build. Use `dashboard-pr/scripts/record-demo.sh`, which skips unchanged steps.
- Keep output short: do not paste long logs. Report pass/fail and the first failing lines.

### Test patterns and exemplars

| Layer | Pattern | Exemplar |
|-------|---------|----------|
| Jest component | `configureTestBed()` from `testing/unit-test-helper`, `HttpClientTestingModule`, `RouterTestingModule`, `SharedModule`, `spyOn(...).and.returnValue(of(...))` | `frontend/src/app/ceph/pool/pool-list/pool-list.component.spec.ts` |
| Jest service | `HttpTestingController`, assert URL, verb and body | `frontend/src/app/shared/api/pool.service.spec.ts` |
| Cypress | Page object extending `PageHelper` (`*.po.ts`) plus `*.e2e-spec.ts`, `cy.login()`, `[data-testid]` selectors | `frontend/cypress/e2e/pools/` |
| Backend unit | `ControllerTestCase`, `setup_controllers`, `_get`/`_post`/`_task_post`, `patch_orch`, `KVStoreMockMixin` | `tests/test_pool.py`, helpers in `tests/__init__.py` |
| Backend integration | `DashboardTestCase`, `JObj`/`JList` schema checks | `qa/tasks/mgr/dashboard/test_pool.py`, helpers in `qa/tasks/mgr/dashboard/helper.py` |

Rules:
- Always write Cypress e2e tests for new features and make sure those cover most of the test cases written in the plan and conor cases as well.
- Every bug fix gets a regression test.
- Mock the Ceph cluster in unit tests; use `qa/tasks/mgr/dashboard/` for real-cluster behavior.
- Validate new and changed features against a running cluster (Cephalobox or vstart) before considering them complete.
- Report failing tests; do not weaken or delete assertions to get green.

### Test cluster (Cephalobox)

Cephalobox (from the `ceph-dev` repository) runs a containerized Ceph cluster with the Manager Dashboard enabled, exposing ports `8443` (Dashboard) and `3000` (Grafana).

**Locating `ceph-dev`:**
The path to `ceph-dev` varies by environment:
1. Check the `$CEPH_DEV_DIR` environment variable if set.
2. Check the sibling directory `../ceph-dev` relative to the Ceph repository root.
3. If neither exists, prompt the user for their local `ceph-dev` path.

**Workflow and Commands:**

| Action | Command |
|--------|---------|
| Build UI assets | `cd frontend && npm ci && npm run build` |
| Restart Cephalobox after build | `podman compose -f <ceph-dev-path>/docker-compose.yml --project-directory <ceph-dev-path> down && podman compose -f <ceph-dev-path>/docker-compose.yml --project-directory <ceph-dev-path> up -d cephalobox` |
| Start Cephalobox | `podman compose -f <ceph-dev-path>/docker-compose.yml --project-directory <ceph-dev-path> up -d cephalobox` |
| Stop Cephalobox | `podman compose -f <ceph-dev-path>/docker-compose.yml --project-directory <ceph-dev-path> down` |
| View cluster logs | `podman logs -f cephalobox` |
| Live UI proxy dev server | `cd frontend && npm start` (with `proxy.conf.json` targeting `https://localhost:8443`) |

**Feature Validation Requirement:**
When writing or modifying dashboard features, build UI assets (`npm run build`), restart Cephalobox by bringing it down then up to load new assets, and validate the behavior against the live Cephalobox instance (`https://localhost:8443`) with Cypress E2E tests and browser checks.

---

## Severity guide

| Level | Examples |
|-------|----------|
| **blocker** | Missing permissions, wrong router, no `@EndpointDoc`, bespoke table vs `cd-table`, direct `HttpClient`, missing i18n, logic in controller |
| **should-fix** | No `TaskWrapperService`, no component test for complex form, SCSS without justification |
| **suggestion** | Could use `cd-table-key-value`, extract to shared component |
| **nit** | Naming, consistency with nearby legacy code |

---

## Key paths

```
frontend/src/app/shared/components/   # reusable UI
frontend/src/app/shared/datatable/    # cd-table, crud-table
frontend/src/app/shared/forms/        # CdValidators, crud-form
frontend/src/app/shared/api/          # HTTP services
controllers/                          # HTTP layer
controllers/auth.py                   # thin controller + service delegation
controllers/rbd.py                    # REST + domain service + UI router
controllers/cephfs.py                 # REST + cephfs service + UI helpers
controllers/rgw.py                    # external clients + CRUD endpoints
services/                             # business logic
tests/                                # Python unit tests
qa/tasks/mgr/dashboard/               # API integration tests (repo root: qa/tasks/mgr/dashboard/)
openapi.yaml                          # generated API spec
```

---

## Skill hand-offs

The three skills share this file, one severity vocabulary and one command matrix.

| From | To | When |
|------|----|------|
| `dashboard-dev` | `dashboard-test` | Code written; tests needed or checks must run |
| `dashboard-test` | `dashboard-review` | Tests and lint pass; ready for self-review |
| `dashboard-review` | `dashboard-dev` | Blockers or should-fix findings need code changes |
| `dashboard-review` | `dashboard-test` | Missing or failing test coverage |

Roles: `dashboard-dev` and `dashboard-test` may edit files. `dashboard-review`
is read-only unless the user explicitly asks for fixes.
