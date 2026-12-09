---
name: dashboard-test
description: "Write, run, and fix tests for the Ceph Manager Dashboard: Jest specs (*.spec.ts), Cypress e2e (*.e2e-spec.ts, page objects), backend unit tests (src/pybind/mgr/dashboard/tests/test_*.py via tox), and teuthology integration tests (qa/tasks/mgr/dashboard/test_*.py). Use when adding or changing tests, when new dashboard logic needs coverage, when fixing a bug that needs a regression test, or when running lint and test commands for dashboard changes. Works together with dashboard-dev and dashboard-review."
---

# Dashboard Testing

Choose the right kind of test, write it the way the dashboard already does, and run the matching checks.

Standards and command matrix: [STANDARDS.md](../STANDARDS.md#testing). Do not restate the tables here.

Companion skills: `dashboard-dev` (writes the code under test), `dashboard-review` (read-only review).

## 1. Pick the test type

| Change | Test | Where |
|--------|------|-------|
| Util, pipe, validator, API service | Jest spec | next to the source as `*.spec.ts` |
| Form, wizard, conditional UI, list/table actions | Jest component spec | next to the component |
| Feature, user flow, table filtering & navigation | Cypress e2e | `frontend/cypress/e2e/<area>/` |
| Controller or service logic | Python unit test | `tests/test_*.py` |
| Behavior that needs a real cluster | teuthology integration test | `qa/tasks/mgr/dashboard/test_*.py` (repo root) |
| Bug fix | Regression test in the layer where the bug lived | as above |

Add the smallest test that proves the behavior. Prefer the lowest layer that can catch it.

## 2. Follow the exemplar

Open the exemplar for the layer first and copy its structure.

### Jest (frontend)

- Component: `frontend/src/app/ceph/pool/pool-list/pool-list.component.spec.ts`
- Service: `frontend/src/app/shared/api/pool.service.spec.ts`
- Use `configureTestBed({...})` from `~/testing/unit-test-helper`, not a raw `TestBed.configureTestingModule`.
- Services: `HttpClientTestingModule` and `HttpTestingController`; assert URL, verb and body with `expectOne(...)`; call `httpTesting.verify()` in `afterEach`.
- Components: `HttpClientTestingModule`, `RouterTestingModule`, `SharedModule`; stub service calls with `spyOn(service, 'method').and.returnValue(of(data))`.
- Reuse the helpers in `unit-test-helper.ts` (`PermissionHelper`, `FormHelper`, `TableActionHelper`, `FixtureHelper`, `Mocks`) before writing your own.
- Cover i18n-sensitive output and permission-gated actions when the change touches them.

### Cypress (frontend e2e)

- Exemplar: `frontend/cypress/e2e/pools/pools.e2e-spec.ts` with page object `pools.po.ts`.
- Always write Cypress e2e tests for new features, user workflows, table filtering, and navigation.
- Put selectors and actions in a page object that extends `PageHelper`; keep the spec readable.
- Log in with `cy.login()` in `beforeEach`; prefer `[data-testid]` selectors.
- Gherkin features are linted by `npm run lint:gherkin`.

### Backend unit (`tests/`)

- Exemplar: `tests/test_pool.py`; helpers in `tests/__init__.py`.
- Extend `ControllerTestCase`; mount controllers in `setup_server` with `cls.setup_controllers([...])`.
- Use `_get`, `_post`, `_put`, `_delete`; for `@Task` endpoints use `_task_post`, `_task_put`, `_task_delete` and assert status with `assertStatus(...)`. Read responses with `json_body()`.
- Mock the cluster boundary (for example `CephService.send_command`), and use `patch_orch(...)` for orchestrator behavior and `KVStoreMockMixin` for config-key storage.
- New public endpoints need a unit test, and `openapi.yaml` must still match (`tox -e openapi-check`).

### Backend integration (`qa/tasks/mgr/dashboard/`)

- Exemplar: `qa/tasks/mgr/dashboard/test_pool.py`; base class `DashboardTestCase` in `helper.py`.
- Validate response shapes with `assertSchemaBody(...)` and `JObj`, `JList`, `JAny`, `JUnion` schemas.
- Use these tests for behavior that cannot be mocked faithfully. They run through teuthology (`run-backend-api-tests.sh`) and are not part of `tox -e py3`.

## 3. Run the checks

Use the command matrix in [STANDARDS.md](../STANDARDS.md#testing). Follow [Run checks efficiently](../STANDARDS.md#run-checks-efficiently): run the narrowest command first, run each check once per state of the code, and run a wide command only once at the end when the change is broad.

- One frontend spec: `cd frontend && npx jest path/to/file.spec.ts`
- Specs touched by changed sources: `cd frontend && npx jest --findRelatedTests <changed .ts files>`
- Full frontend suite and lint (once, at the end, only for broad changes): `cd frontend && npm run test:ci` and `npm run lint`
- One backend test: `tox -e py3 -- tests/test_pool.py`
- Backend suite and lint: `tox -e py3` and `tox -e lint` from `src/pybind/mgr/dashboard/`
- API changed: `tox -e openapi-fix`, then `tox -e openapi-check`
- Integration and Cypress runs need a cluster (see Cephalobox below).

Never claim a command passed unless you ran it and saw the result.

### Running with Cephalobox (Cluster testing & validation)

For Cypress e2e tests, API integration tests, or validating that new/modified features work against a live Ceph cluster, use Cephalobox from `ceph-dev`.

1. **Locate `ceph-dev`:** Check `$CEPH_DEV_DIR`, check `../ceph-dev`, or ask the user for their path.
2. **Build frontend assets:** `cd frontend && npm run build` (run `npm ci` only when `node_modules` is missing or `package-lock.json` changed). Skip the build and restart when no frontend source changed since the last build.
3. **Restart Cephalobox (bring down then up):**
   ```bash
   podman compose -f <ceph-dev-path>/docker-compose.yml --project-directory <ceph-dev-path> down && \
   podman compose -f <ceph-dev-path>/docker-compose.yml --project-directory <ceph-dev-path> up -d cephalobox
   ```
4. **Validate the feature:**
   - Run Cypress: `cd frontend && npm run e2e:ci` (or `npm run e2e` with CYPRESS_BASE_URL set to `https://localhost:8443`).
   - Or test endpoints directly: curl/browser against `https://localhost:8443`.
   - Verify the feature functions end-to-end against the cluster before considering testing complete.

## 4. When tests fail

1. Read the failure and decide whether the code or the test is wrong.
2. Fix the real cause. Do not weaken, skip, or delete assertions to get green.
3. If a failure is unrelated to the change, report it and leave it alone.
4. If the fix needs production code changes, hand back to `dashboard-dev`.

## 5. Finish

- Report which tests were added, which commands ran, and their results.
- Report cluster validation status (Cephalobox live test results, or instructions if unrun).
- Ensure newly written features have been verified against a running cluster or mock suite.
- When tests, lint, and validation are green, offer `dashboard-review` for a read-only review.
