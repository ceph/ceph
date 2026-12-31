<p align="center">
  <img src="frontend/src/assets/Ceph_Logo.svg" alt="Ceph logo" width="72">
</p>

<h1 align="center">Ceph Dashboard</h1>

<p align="center">
  Monitor and manage your Ceph cluster in a web browser.
</p>

<p align="center">
  <a href="https://docs.ceph.com/en/latest/mgr/dashboard/"><img src="https://img.shields.io/readthedocs/ceph?label=docs" alt="Documentation"></a>
  <a href="https://ceph.io/en/community/connect/"><img src="https://img.shields.io/badge/Slack-%23ceph--dashboard-4a154b" alt="Slack channel"></a>
  <a href="https://angular.dev/"><img src="https://img.shields.io/github/package-json/dependency-version/ceph/ceph/@angular/core?filename=src%2Fpybind%2Fmgr%2Fdashboard%2Ffrontend%2Fpackage.json&amp;label=Angular&amp;color=c3002f&amp;logo=angular" alt="Angular version"></a>
  <a href="https://github.com/carbon-design-system/carbon-components-angular"><img src="https://img.shields.io/github/package-json/dependency-version/ceph/ceph/carbon-components-angular?filename=src%2Fpybind%2Fmgr%2Fdashboard%2Ffrontend%2Fpackage.json&amp;label=Carbon%20Angular&amp;color=0f62fe" alt="Carbon Components Angular version"></a>
  <a href="https://www.typescriptlang.org/"><img src="https://img.shields.io/github/package-json/dependency-version/ceph/ceph/dev/typescript?filename=src%2Fpybind%2Fmgr%2Fdashboard%2Ffrontend%2Fpackage.json&amp;label=TypeScript&amp;color=3178c6&amp;logo=typescript&amp;logoColor=white" alt="TypeScript version"></a>
  <a href="https://nodejs.org/"><img src="https://img.shields.io/badge/dynamic/regex?url=https%3A%2F%2Fraw.githubusercontent.com%2Fceph%2Fceph%2Fmain%2Fsrc%2Fpybind%2Fmgr%2Fdashboard%2Ffrontend%2F.nvmrc&amp;search=v(.*)&amp;replace=%241&amp;label=Node.js&amp;color=417e38&amp;logo=nodedotjs&amp;logoColor=white" alt="Node.js version"></a>
</p>

![The Ceph Dashboard Overview page on a healthy cluster](../../../../doc/images/dashboard/ceph-dashboard-overview.png)

The Dashboard is part of Ceph and runs as a Ceph Manager module.

**Want to use it?** Read the [user documentation](https://docs.ceph.com/en/latest/mgr/dashboard/).
**Want to work on it?** Start here.

## Quick start

Set up [ceph-dev](https://github.com/rhcs-dashboard/ceph-dev#quick-install),
which runs Ceph and the Dashboard in containers.

Then open https://localhost:4200 and change a file in `frontend/src`. The page
reloads when you save it.

## Deploy a cephadm cluster with KCLI

Some features, such as hosts, services and upgrades, need a real cluster that
cephadm manages. [KCLI](https://kcli.readthedocs.io/en/latest/) creates one on
your computer: each host is a virtual machine with its own disks, and the
Dashboard runs from your source code.

Follow the [KCLI guide](https://docs.ceph.com/en/latest/dev/developer_guide/dash-devel/#cephadm-cluster-with-kcli)
to set it up.

## Project layout

| Path | Content |
| --- | --- |
| `controllers/` | REST API endpoints |
| `services/` | Backend logic |
| `tests/` | Backend unit tests |
| `openapi.yaml` | REST API specification |
| `frontend/src/app/ceph/` | Pages, by area |
| `frontend/src/app/shared/` | Shared components and services |
| `frontend/cypress/` | End-to-end tests |

## Turn on the pre-commit hook

The hook formats and checks your frontend files each time you commit. Turn it on
once, in `src/pybind/mgr/dashboard/frontend`:

```sh
npm ci
npm run prepare-husky
```

## Test your change

You need [Node.js](https://nodejs.org/) for the frontend and
[tox](https://tox.wiki/) for the backend.

Frontend, in `src/pybind/mgr/dashboard/frontend`:

```sh
npm run lint                  # check the code
npx jest src/app/ceph/pool    # test one area
npm run test:ci               # run all unit tests
```

Backend, in `src/pybind/mgr/dashboard`:

```sh
tox -e lint                      # check the code
tox -e py3 tests/test_pool.py    # test one file
tox -e py3                       # run all unit tests
tox -e openapi-fix               # update openapi.yaml after an API change
```

## Contribute

1. Pick an issue in the [tracker](https://tracker.ceph.com/projects/dashboard/issues),
   or report a new one.
2. Commit your change, with one commit for each logical change:

   - Start the title with `mgr/dashboard:`.
   - Link the issue in a `Fixes:` line.
   - Use `git commit -s` to add your `Signed-off-by` line.

   ```text
   mgr/dashboard: fix the sorting of the pools table

   The table sorted the usage as text. Sort it as a number.

   Fixes: https://tracker.ceph.com/issues/12345
   Signed-off-by: Your Name <you@example.com>
   ```

3. Open a pull request against `main`.

[Submitting Patches](https://github.com/ceph/ceph/blob/main/SubmittingPatches.rst)
has all the rules. If you use an AI tool, also follow the
[AI policy](https://docs.ceph.com/en/latest/dev/developer_guide/ai-coding-assistants/):
review the code yourself and add an `Assisted-by` line.

Stuck? Ask in `#ceph-dashboard` on [Slack](https://ceph.io/en/community/connect/),
or read the [developer guide](https://docs.ceph.com/en/latest/dev/developer_guide/dash-devel/).
