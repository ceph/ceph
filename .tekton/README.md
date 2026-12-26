# Tekton pipeline for Ceph builds

Builds Ceph packages and the Ceph container image on
[Konflux](https://konflux-ci.dev) or plain Tekton. Same stages as the
`ceph-dev-pipeline` Jenkins job. Every task is a pod.

Two pipelines, because Konflux tracks one output per run:

- `ceph-build`: the packages for one distro.
- `ceph-container`: the Ceph image, from the packages of the same commit.

`ceph-build`:

| Task | What it does |
|---|---|
| `clone-repository` | Clones Ceph with full history. |
| `builder-image` | Names the build image and looks for it in the registry. |
| `builder-container` | Builds the build image from `Dockerfile.build`. Skipped when it is already there. |
| `source-distribution` | Runs `make-dist`. |
| `build` | Runs `build-with-container.py --no-container -e rpm` or `-e debs`. Pushes the packages and an SBOM as one OCI artifact. |
| `upload-packages` | Optional. Publishes the packages as a repository. Supplied by the site. |

`ceph-container`:

| Task | What it does |
|---|---|
| `clone-repository` | Clones Ceph. |
| `wait-packages` | Waits until that commit's packages are signed and published. |
| `container` | Builds `container/Containerfile` from that repository. |
| `scan-container` | Lists known flaws in that image that have a fix (trivy). Never fails the run. |

Tekton Chains signs and attests the packages, the build image and the
container image.

No registry, cache or cluster is named in here. A site passes them as
parameters; `pipelines/ceph-build.yaml` lists them.

## The build image

One build image is kept per distro, per week, per set of inputs: the base
image, the build arguments and the files `Dockerfile.build` copies in
(`_CONTAINER_SOURCES` in `build-with-container.py`). Its tag is
`builder-<distro>-<week>-<hash>`. Runs with the same inputs share it.

## Running it

```yaml
apiVersion: tekton.dev/v1
kind: PipelineRun
metadata:
  generateName: ceph-rocky10-
spec:
  pipelineRef:
    resolver: git
    params:
      - {name: url, value: https://github.com/ceph/ceph.git}
      - {name: revision, value: main}
      - {name: pathInRepo, value: .tekton/pipelines/ceph-build.yaml}
  params:
    - {name: git-url, value: https://github.com/ceph/ceph.git}
    - {name: revision, value: <commit>}
    - {name: distro, value: rocky10}
    - {name: package-type, value: rpm}
    - {name: base-image, value: <rocky 10 image>}
    - {name: bwc-args, value: "-R--with=tcmalloc -R--without=dwz"}
    - {name: ociStorage, value: <registry>/<repository>:<commit>.rocky10}
  taskRunTemplate:
    serviceAccountName: <account that can push to the registry>
  taskRunSpecs:
    - pipelineTaskName: build
      stepSpecs:
        - name: build
          computeResources:
            requests: {cpu: "16", memory: 64Gi}
```

`tasks-url` and `tasks-revision` say where the pipeline reads its own tasks
from. Set them when running from a fork or a branch.

The commit being built needs `build-with-container.py --no-container`.
Release branches need that backported first.

## The upload task

Where packages get published differs per site. `upload-packages` runs a Task
the site installs in its cluster and names with `upload-task` and
`upload-task-namespace`. It gets `packages-url`, `packages-digest`,
`package-type`, `distro`, `branch`, `sha1`, `version` and `force`. It sets
`REPO_URL` and `REPO_FILE_URL` (a `.repo` file).

A commit that is already published should be left alone unless `force` is
`"true"`: jobs may be installing from it.

## The container image

Start a `ceph-container` run together with the `ceph-build` run of the same
commit. Give it the same `ociStorage`, and the `.repo` file the upload task
publishes as `repo-file-url`. It waits for the packages, 12 hours unless
`wait-minutes` says otherwise, then builds.

```yaml
  pipelineRef:
    resolver: git
    params:
      - {name: url, value: https://github.com/ceph/ceph.git}
      - {name: revision, value: main}
      - {name: pathInRepo, value: .tekton/pipelines/ceph-container.yaml}
  params:
    - {name: git-url, value: https://github.com/ceph/ceph.git}
    - {name: revision, value: <commit>}
    - {name: base-image, value: <rocky 10 image>}
    - {name: ociStorage, value: <registry>/<repository>:<commit>.rocky10}
    - {name: repo-file-url, value: <repository URL>/config.repo}
    - {name: packages-public-key, value: <cosign key the packages are signed with>}
```

## Compiler cache

`sccache=true` compiles through an S3 bucket. The packages then contain
objects from earlier builds, which this build's provenance does not cover.
Development builds only.
