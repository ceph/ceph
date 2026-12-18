# Tekton pipeline for Ceph builds

A [Konflux](https://konflux-ci.dev) / Tekton pipeline that builds Ceph
packages and the Ceph container image. Its tasks follow the stages of the
`ceph-dev-pipeline` Jenkins job, and every task runs as a pod:

| Task | What it does |
|---|---|
| `clone-repository` | Clones Ceph with full history (Konflux `git-clone-oci-ta`). |
| `builder-container` | Builds the build image from `Dockerfile.build` (Konflux `buildah-oci-ta`). |
| `source-distribution` | Runs `make-dist` in the build image (`tasks/ceph-source-dist.yaml`). |
| `build` | Runs `build-with-container.py --no-container -e rpm` or `-e debs` in the build image and pushes the packages and an SBOM as one OCI artifact (`tasks/ceph-build-packages.yaml`). |
| `upload-packages` | Optional. Publishes the packages as a repository. Supplied by the site. |
| `container` | Optional. Builds `container/Containerfile` from that repository. |

Tekton Chains signs and attests the package artifact, the build image and
the container image (the `*IMAGE_URL` / `*IMAGE_DIGEST` results).

Nothing in here names a registry, a cache or a cluster. A site passes them
as parameters; see `pipelines/ceph-build.yaml` for the list.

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
    - {name: base-image, value: <rocky 10 image, by digest>}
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

`tasks-url` and `tasks-revision` say where the pipeline reads its two own
tasks from; set them when running from a fork or a branch.

`build` needs `build-with-container.py --no-container` in the commit it
builds, so a release branch can be built this way once that option is
backported to it.

## The upload task

Where packages get published differs per site, so `upload-packages` runs a
Task the site installs in its cluster and names with the `upload-task` and
`upload-task-namespace` parameters. The Task receives `packages-url`,
`packages-digest`, `package-type`, `distro`, `branch`, `sha1` and `version`,
and sets two results: `REPO_URL`, and `REPO_FILE_URL` (a `.repo` file, which
the `container` task passes to the Containerfile as `CUSTOM_CEPH_REPO_URL`).

## Compiler cache

`sccache=true` compiles through an S3 bucket. The packages then contain
objects from earlier builds, which the provenance of this build does not
cover. Use it for development builds only.
