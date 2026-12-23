<!--
---
linkTitle: "Artifacts"
weight: 201
---
-->

# Artifacts

- [Overview](#overview)
- [Artifact Storage Configuration Hierarchy](#artifact-storage-configuration-hierarchy)
  - [Level 4: Cluster ConfigMap (lowest priority)](#level-4-cluster-configmap-lowest-priority)
  - [Level 3: Namespace ConfigMap](#level-3-namespace-configmap)
  - [Level 2: Pipeline Annotations](#level-2-pipeline-annotations)
  - [Level 1: PipelineRun Annotations (highest priority)](#level-1-pipelinerun-annotations-highest-priority)
  - [Annotation Reference](#annotation-reference)
  - [Validation](#validation)
- [Artifact Registry Credentials](#artifact-registry-credentials)
  - [Method 1: Dedicated Secret (recommended)](#method-1-dedicated-secret-recommended)
  - [Method 2: ServiceAccount ImagePullSecrets (fallback)](#method-2-serviceaccount-imagepullsecrets-fallback)
- [Artifact Transport Architecture](#artifact-transport-architecture)
  - [How It Works](#how-it-works)
  - [Init Container Injection](#init-container-injection)
  - [Per-TaskRun, Not Per-Step](#per-taskrun-not-per-step)
- [Declaring and Using Artifacts](#declaring-and-using-artifacts)
  - [Artifact Types](#artifact-types)
  - [Producing Output Artifacts](#producing-output-artifacts)
  - [Reference Artifacts](#reference-artifacts)
  - [Consuming Input Artifacts](#consuming-input-artifacts)
  - [Step and StepAction Artifacts](#step-and-stepaction-artifacts)
  - [Passing Artifacts between Tasks](#passing-artifacts-between-tasks)
  - [Pipeline-Level Artifacts](#pipeline-level-artifacts)
  - [Artifact Status](#artifact-status)
  - [Output Artifacts in SLSA Provenance](#output-artifacts-in-slsa-provenance)



## Overview
> :seedling: **`Artifacts` is an [alpha](additional-configs.md#alpha-features) feature.**
> The `enable-artifacts` feature flag must be set to `"true"` to read or write artifacts in a step.

Artifacts provide a way to track the origin of data produced and consumed within your Tekton Tasks.

## Artifact Storage Configuration Hierarchy

Artifact storage is configured through a 4-level hierarchy. Each level inherits unset fields from the level below it, so you only need to specify the fields you want to override.

Content artifacts uploaded to OCI use the repository layout
`<oci-repository>/<TaskRun namespace>/<artifact name>`. For example, an artifact
named `sbom` from namespace `team-a` with base repository
`registry.example.com/tekton-artifacts` is stored under
`registry.example.com/tekton-artifacts/team-a/sbom`. Registry permissions must
separately enforce tenant access; namespace-prefixed paths alone do not provide
access isolation. Reference artifact URIs are unchanged.

Each uploaded OCI manifest receives a retention tag of the form
`sha256-<full manifest digest hex>`. TaskRun status continues to use the immutable
`@sha256:<manifest digest>` reference. Separate manifest tags prevent subsequent
uploads from leaving earlier manifests untagged. They protect against
untagged-manifest cleanup, but administrators must still configure registry
retention policies to preserve artifacts for the required lifetime; tags do not
prevent deletion by other retention rules.

| Priority | Source | Scope |
|----------|--------|-------|
| 1 (highest) | PipelineRun annotations | Per-PipelineRun |
| 2 | Pipeline annotations | Per-Pipeline |
| 3 | Namespace ConfigMap `config-artifact-storage` | Per-namespace |
| 4 (lowest) | Cluster ConfigMap `config-artifact-storage` in `tekton-pipelines` | Cluster-wide |

### Level 4: Cluster ConfigMap (lowest priority)

The cluster-wide default. Install a `config-artifact-storage` ConfigMap in the `tekton-pipelines` namespace:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: config-artifact-storage
  namespace: tekton-pipelines
data:
  enabled: "true"
  backend: "oci"
  oci-repository: "registry.example.com/tekton-artifacts"
  inline-threshold: "512"
  insecure: "false"
  oci.attachReferrers: "true"
  oci.tagPattern: "{{namespace}}.{{taskrun}}.{{artifact}}"
  oci.groupByPipelineRun: "false"
```

### Level 3: Namespace ConfigMap

Override cluster defaults for all TaskRuns/PipelineRuns in a specific namespace. Create a `config-artifact-storage` ConfigMap in the target namespace with only the fields you want to override:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: config-artifact-storage
  namespace: team-a
data:
  oci-repository: "registry.example.com/team-a/artifacts"
  insecure: "true"
```

In this example, `team-a` gets its own OCI repository with insecure access, but inherits `enabled`, `backend`, `inline-threshold`, and all other fields from the cluster ConfigMap.

### Level 2: Pipeline Annotations

Override storage config for all runs of a specific Pipeline. Only `oci-repository` and `inline-threshold` can be set at this level; all other settings (backend, insecure, credentials, etc.) are configured at the cluster or namespace level via ConfigMaps.

```yaml
apiVersion: tekton.dev/v1
kind: Pipeline
metadata:
  name: release-pipeline
  annotations:
    tekton.dev/artifact-storage-oci-repository: "registry.example.com/releases"
spec:
  tasks:
    - name: build
      taskSpec:
        # ...
```

### Level 1: PipelineRun Annotations (highest priority)

Override oci storage config for a single PipelineRun. These annotations take the highest priority:

```yaml
apiVersion: tekton.dev/v1
kind: PipelineRun
metadata:
  generateName: release-
  annotations:
    tekton.dev/artifact-storage-oci-repository: "registry.example.com/staging"
    tekton.dev/artifact-storage-inline-threshold: "256"
spec:
  pipelineRef:
    name: release-pipeline
```

The same annotations work on TaskRuns:

```yaml
apiVersion: tekton.dev/v1
kind: TaskRun
metadata:
  generateName: build-
  annotations:
    tekton.dev/artifact-storage-oci-repository: "registry.example.com/dev"
spec:
  taskRef:
    name: build-task
```

### Annotation Reference

Only the following annotations are supported at the Pipeline/PipelineRun level. All other artifact storage settings must be configured via cluster or namespace ConfigMaps.

| Annotation | Type | Description |
|------------|------|-------------|
| `tekton.dev/artifact-storage-oci-repository` | string | Base OCI repository URL (must not be empty) |
| `tekton.dev/artifact-storage-inline-threshold` | integer (0-1024) | Max bytes for inline storage in status |

The inline threshold (up to 1024 bytes) applies to each artifact's base64-encoded
content. Kubernetes separately limits each container's entire termination message
to 4096 bytes. That message includes all inline artifacts, Task and Step results,
Task and Step provenance, and JSON serialization overhead. When a backend is
configured, an artifact is uploaded there if it exceeds the inline threshold or
if inlining it would push the combined termination message above 4096 bytes.
The entrypoint checks all collected outputs together and can move an earlier
inline artifact to the backend when a later output makes the message too large.

### Validation

Invalid configurations are rejected at admission time (when you create the resource), not at runtime. For example:

- Setting `oci-repository` without `enabled: true` is rejected
- Invalid boolean or integer annotation values are rejected
- The error message includes the full field path (e.g. `spec.pipelineSpec.tasks[0].taskSpec.artifacts`)

## Artifact Registry Credentials

When artifact storage is enabled with the `oci` backend, the controller needs credentials to push and pull artifacts from the OCI registry. Credentials are resolved using a two-method fallback chain:

### Method 1: Dedicated Secret (recommended)

Create a Kubernetes Secret named `tekton-artifact-registry-credentials` in the Tekton Pipelines installation namespace (typically `tekton-pipelines`). This secret is used exclusively for artifact operations and is independent of any user-level credentials.

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: tekton-artifact-registry-credentials
  namespace: tekton-pipelines
type: kubernetes.io/dockerconfigjson
data:
  .dockerconfigjson: <base64-encoded docker config JSON>
```

The secret name `tekton-artifact-registry-credentials` is hardcoded and cannot be changed. Only a cluster administrator with access to the Tekton installation namespace can create or modify this secret.

When this secret exists, its credentials are mounted into task pods at `/tekton/artifacts/.docker/config.json` and used by artifact transport to authenticate with the artifact registry. If the mounted config has no credentials for a registry, artifact transport falls back to the default credentials available in its container: `$DOCKER_CONFIG/config.json`, or `$HOME/.docker/config.json` when `DOCKER_CONFIG` is unset. If that Docker config is absent, it checks `REGISTRY_AUTH_FILE`, then `XDG_RUNTIME_DIR/containers/auth.json`, then `XDG_CONFIG_HOME/containers/auth.json` (or `$HOME/.config/containers/auth.json`).

Configured Docker credential helpers must be available in the container that performs the operation. Uploads run in the producing step container; input downloads run in the separate artifact-fetch init container, which may have different environment variables and credentials. A malformed or unreadable config needed for authentication causes the operation to fail rather than silently using anonymous access.

For resolved inputs, the `prepare` init container extracts inline content locally. Registry-backed inputs use an `artifact-fetch` init container; if a content output may also need uploading, it copies the transport binary for steps. Otherwise, a possible upload uses an `artifact-transport` copy init container. Reference-only inputs and inline-only inputs do not require a transport-image container. If inputs are unresolved, Tekton retains the existing conservative transport selection.

### Method 2: ServiceAccount ImagePullSecrets (fallback)

If the `tekton-artifact-registry-credentials` secret does not exist, the controller falls back to resolving credentials from the ServiceAccount's `imagePullSecrets` associated with the PipelineRun or TaskRun. This method requires no additional configuration beyond the standard Kubernetes ServiceAccount setup.

## Artifact Transport Architecture

Artifact operations (pushing to and pulling from OCI registries) are handled by a
separate `artifact-transport` binary rather than the main `entrypoint` binary.
This keeps the entrypoint lightweight by isolating OCI registry libraries
(`oras-go/v2`, TLS, HTTP) in a dedicated binary that is only injected into pods
that need it.

### How It Works

The `artifact-transport` binary supports several subcommands:

| Subcommand | Purpose |
|------------|---------|
| `cp` | Copy the binary to a target path |
| `fetch` | Download an artifact from an OCI registry |
| `store` | Upload an artifact to an OCI registry |
| `fetch-one` | Fetch a single artifact by reference |

Steps that produce or consume content artifacts invoke `artifact-transport`
through the entrypoint, which `exec`s the binary at `/tekton/bin/artifact-transport`.

### Init Container Injection

Tekton conditionally injects init containers based on whether a TaskRun requires
remote artifact operations. Init containers are **not** added when:

- The Task has no artifact declarations
- Artifact declarations are empty (no inputs or outputs)
- Inputs are reference-only (provenance metadata, no content to fetch)
- Inputs are inline-only (content is embedded in the resolved specification)

When remote operations are needed, Tekton adds init containers
depending on whether inputs need fetching:

#### Producer TaskRun (outputs only)

A TaskRun that only produces artifacts (no content inputs) gets a single init
container that copies the `artifact-transport` binary:

```
Init Containers:
  1. prepare              — standard Tekton init
  2. place-scripts        — standard Tekton init (if scripts are used)
  3. artifact-transport   — copies /ko-app/artifact-transport → /tekton/bin/artifact-transport

Step Containers:
  1. step-produce         — runs user script, then entrypoint exec's
                            /tekton/bin/artifact-transport store to upload outputs
```

The `artifact-transport` init container runs the `artifact-transport` image
and executes `cp --copy-to /tekton/bin/artifact-transport` to place the binary
where step containers can find it.

#### Consumer TaskRun (inputs and outputs)

A TaskRun that consumes content artifacts from a registry uses an `artifact-fetch`
init container. When the task also has content outputs, the fetch init piggybacks
the binary copy to avoid a separate init container:

```
Init Containers:
  1. prepare              — standard Tekton init
  2. place-scripts        — standard Tekton init (if scripts are used)
  3. artifact-fetch       — fetches input artifacts from registry AND copies
                            the binary via --copy-to /tekton/bin/artifact-transport

Step Containers:
  1. step-consume         — reads fetched inputs, runs user script, then
                            entrypoint exec's /tekton/bin/artifact-transport store
                            to upload outputs
```

The `artifact-fetch` init container runs `artifact-transport` with `--copy-to` to
both download content inputs and copy itself for step use in a single container.
This piggyback optimization avoids adding a separate `artifact-transport`
init container when both fetch and copy are needed.

#### Consumer TaskRun (inputs only, no content outputs)

When a TaskRun only consumes content inputs and has no content outputs that
require uploading, only the `artifact-fetch` init is needed without the
`--copy-to` flag:

```
Init Containers:
  1. prepare              — standard Tekton init
  2. place-scripts        — standard Tekton init (if scripts are used)
  3. artifact-fetch       — fetches input artifacts from registry

Step Containers:
  1. step-consume         — reads fetched inputs and runs user script
```

### Per-TaskRun, Not Per-Step

Transport init containers are injected once per TaskRun, not per step. Even if
multiple steps declare artifact inputs or outputs, only one `artifact-fetch`
and/or one `artifact-transport` init container is added. Each step invokes
the shared `/tekton/bin/artifact-transport` binary independently during its
execution.

## Declaring and Using Artifacts

Artifacts fall into two categories:

- **Inputs**: artifacts downloaded by the `Task` and consumed by its steps.
- **Outputs**: artifacts produced by the `Task`'s steps, uploaded and recorded by Tekton.

With the typed artifacts API, a `Task` declares what it consumes and produces under `spec.artifacts`, and steps read and write artifacts through path substitutions. Tekton takes care of the rest: it uploads output artifacts, downloads input artifacts before the task starts, verifies digests, and records URIs and digests in the run status.

> [!WARNING]
> The pre-typed-API way of handling artifacts — writing a `provenance.json` manifest to `$(artifacts.path)` or `$(step.artifacts.path)` and consuming it with plain `$(steps.<step-name>.inputs/outputs.<name>)` or `$(tasks.<task-name>.inputs/outputs.<name>)` substitutions — is **deprecated** and will be removed in a future release. Using it triggers a warning at admission time. See [Migrating from the deprecated artifacts API](artifacts-migration.md) for the mapping to the typed API.

### Artifact Types

Each declared artifact has a `type` that tells Tekton how to handle it:

| Type | Behavior |
|------|----------|
| `content` (default) | The step writes data to a path; Tekton uploads, downloads and verifies the content across Tasks. |
| `reference` | The step has already stored the content elsewhere (e.g. pushed an image); Tekton only records the digest-pinned URI. |

### Producing Output Artifacts

Declare output artifacts in the `Task` spec and write the content into `$(outputs.<artifact-name>.path)` in a step. The path is a directory that already exists; create subdirectories as needed:

```yaml
apiVersion: tekton.dev/v1
kind: Task
metadata:
  name: produce-artifact
spec:
  artifacts:
    outputs:
      - name: greeting
        type: content
  steps:
    - name: produce
      image: bash:latest
      script: |
        printf 'hello' > $(outputs.greeting.path)/greeting.txt
```

When the `TaskRun` finishes, Tekton uploads the artifact to the configured storage backend (see [Artifact Storage Configuration Hierarchy](#artifact-storage-configuration-hierarchy)) and records its URI and digest in `status.artifacts.outputs`. Small artifacts may be inlined in the status instead, depending on the `inline-threshold` configuration.

The optional `mediaType` field hints at the artifact's format for consumers and UIs:

```yaml
  artifacts:
    outputs:
      - name: coverage
        type: content
        mediaType: application/vnd.tekton.artifact.junit.v1+xml
```

### Reference Artifacts

For artifacts stored outside Tekton — container images pushed to a registry, binaries uploaded to a bucket — declare `type: reference`. The step writes the digest-pinned URI to `$(outputs.<artifact-name>.uri)` and Tekton records it without uploading anything:

```yaml
apiVersion: tekton.dev/v1
kind: Task
metadata:
  name: build-and-push
spec:
  artifacts:
    outputs:
      - name: image
        type: reference
  steps:
    - name: build
      image: bash:latest
      script: |
        # push the image, then record where it lives:
        echo -n "registry.example.com/myapp@sha256:df85b9e3983f..." > $(outputs.image.uri)
```

It is recommended to use [purl format](https://github.com/package-url/purl-spec/blob/master/PATTERN-SPECIFICATION.rst) for artifact URIs when applicable.

### Consuming Input Artifacts

Declare input artifacts in the `Task` spec and read the content from `$(inputs.<artifact-name>.path)`. Tekton downloads and verifies the artifact before the task's steps start:

```yaml
apiVersion: tekton.dev/v1
kind: Task
metadata:
  name: consume-artifact
spec:
  artifacts:
    inputs:
      - name: greeting
  results:
    - name: greeting
  steps:
    - name: consume
      image: bash:latest
      script: |
        cat $(inputs.greeting.path)/greeting.txt | tee $(results.greeting.path)
```

### Step and StepAction Artifacts

A `Step` (or a `StepAction` it references) can declare its own artifact outputs under `artifacts.outputs` at step scope. Only outputs are declared at step scope — inputs are fetched at Task scope. A task-level artifact output can then surface a step artifact by value, using `$(steps.<step-name>.artifacts.<artifact-name>)`:

```yaml
apiVersion: tekton.dev/v1
kind: Task
metadata:
  name: build-app
spec:
  artifacts:
    outputs:
      - name: image
        value: $(steps.build.artifacts.image)
  steps:
    - name: build
      image: bash:latest
      artifacts:
        outputs:
          - name: image
            type: reference
      script: |
        echo -n "registry.example.com/myapp@sha256:df85b9e3983f..." > $(outputs.image.uri)
```

When `value` is set, the task-level artifact inherits the `type` and `mediaType` of the referenced step artifact.

### Passing Artifacts between Tasks

In a `Pipeline`, bind a task's artifact input to another task's output using `artifacts.inputs[].from`:

```yaml
apiVersion: tekton.dev/v1
kind: Pipeline
metadata:
  name: consume-artifacts
spec:
  tasks:
    - name: produce
      taskRef:
        name: produce-artifact
    - name: consume
      runAfter:
        - produce
      taskRef:
        name: consume-artifact
      artifacts:
        inputs:
          - name: greeting
            from: tasks.produce.outputs.greeting
```

The consumer task then reads the artifact from `$(inputs.greeting.path)` as usual — Tekton handles the cross-task transport.

You can also reference a task's artifact values directly in pipeline parameters using the typed substitutions, which resolve to the artifact's URI or digest:

```yaml
    - name: consume
      params:
        - name: image-uri
          value: $(tasks.build-app.outputs.image.uri)
        - name: image-digest
          value: $(tasks.build-app.outputs.image.digest)
```

### Pipeline-Level Artifacts

A `Pipeline` can declare artifacts at its own boundary, exposing task outputs as pipeline outputs:

```yaml
apiVersion: tekton.dev/v1
kind: Pipeline
metadata:
  name: release
spec:
  artifacts:
    outputs:
      - name: image
        from: tasks.build-app.outputs.image
  tasks:
    # ...
```

Pipeline artifact inputs are provided by the `PipelineRun`:

```yaml
apiVersion: tekton.dev/v1
kind: PipelineRun
metadata:
  generateName: release-
spec:
  pipelineRef:
    name: release
  artifacts:
    inputs:
      - name: source
        values:
          - uri: pkg:github/org/repo@244fd47e07d1
            digest:
              sha256: b35cacccfdb1e24dc497d15d553891345fd155713ffe647c281c583269eaaae0
```

Each input name must match an input declared in the Pipeline. When the `PipelineRun` completes, resolved pipeline outputs are available in `status.artifacts.outputs`.

### Artifact Status

Upon execution, artifacts are recorded in the run status under `artifacts`:

```json
{
  "artifacts": {
    "outputs": [
      {
        "name": "greeting",
        "values": [
          {
            "uri": "registry.example.com/tekton-artifacts/default/greeting@sha256:df85b9e3983f...",
            "digest": {
              "sha256": "df85b9e3983fe2ce20ef76ad675ecf435cc99fc9350adc54fa230bae8c32ce48"
            }
          }
        ]
      }
    ]
  }
}
```

Each artifact value carries:

- `uri`: where the artifact can be retrieved — an OCI reference for `content` artifacts, or the digest-pinned location the step recorded for `reference` artifacts.
- `digest`: algorithm-specific digests for verifying the content.
- `ref`: backend-specific storage reference, present only for content artifacts stored externally.
- `size`: content size in bytes, so consumers and UIs know the artifact size before fetching.
- `inline`: small content artifacts may be embedded directly in the status (base64-encoded), depending on the `inline-threshold` configuration (see [Annotation Reference](#annotation-reference)).

The same structure appears on `TaskRun` and `PipelineRun` status.

### Output Artifacts in SLSA Provenance

Artifacts are classified as either:

- **Build Outputs** — packages, images, etc. that are being published by the build.
- **Build Byproducts** — logs, caches, etc. that are incidental artifacts produced by the build.

To mark an artifact as the [subject](https://slsa.dev/spec/v1.0/provenance#schema) of the build, set `subject: true` on its declaration:

```yaml
  artifacts:
    outputs:
      - name: image
        type: reference
        subject: true
```

The subject flag is propagated to `status.artifacts.outputs`, and multiple artifacts can be subjects.

> [!TIP]
> When authoring a `StepAction` or a `Task`, you can parametrize this field to allow users to indicate their desire depending on what they are uploading — this can be useful for actions that may produce either a build output or a byproduct depending on the context!

> [!NOTE]
> The deprecated API marked build outputs with a `buildOutput: true` field in the `provenance.json` manifest consumed by Tekton Chains. See [Migrating from the deprecated artifacts API](artifacts-migration.md#slsa-build-outputs) for the mapping.
