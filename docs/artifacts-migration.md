<!--
---
linkTitle: "Artifacts Migration"
weight: 202
---
-->

# Migrating from the deprecated artifacts API

The original (pre-typed) artifacts API is **deprecated** and will be removed in a future release. It still works, but using it triggers a warning when the resource is admitted. This guide shows how to migrate to the typed artifacts API.

For a full introduction to the typed API, see [Artifacts](artifacts.md#declaring-and-using-artifacts).

## What is deprecated

| Deprecated form | Where it appears | Replacement |
|---|---|---|
| `$(artifacts.path)` | Step script/command/args/env | `spec.artifacts.outputs` declarations + `$(outputs.<name>.path)` or `$(outputs.<name>.uri)` |
| `$(step.artifacts.path)` | Step script/command/args/env | Same as above |
| `$(steps.<step-name>.inputs/outputs.<name>)` | Step script/command/args/env | Step-scoped `artifacts.outputs` declarations surfaced with `$(steps.<step-name>.artifacts.<name>)` |
| `$(tasks.<task-name>.inputs/outputs.<name>)` without a `.uri` or `.digest` suffix | Pipeline param values | `artifacts.inputs[].from` bindings, or `$(tasks.<task-name>.outputs/<name>.uri)` / `.digest` substitutions |
| `buildOutput: true` in the `provenance.json` manifest | Artifact provenance data | `subject: true` on the artifact declaration |

The `provenance.json` manifest file itself — the JSON structure steps used to write to `$(artifacts.path)`/`$(step.artifacts.path)` — is part of the deprecated API. In the typed API, artifacts are **declared** in the spec, and the run status is populated by the platform; steps never assemble the manifest by hand.

## Producing an artifact

**Before (deprecated):** the step writes a `provenance.json` manifest:

```yaml
spec:
  steps:
    - name: produce-artifacts
      image: bash:latest
      script: |
        cat > $(artifacts.path) << EOF
        {
          "outputs":[
            {
              "name":"image",
              "values":[
                {
                  "uri":"pkg:oci/nginx:stable-alpine3.17-slim?repository_url=docker.io/library",
                  "digest":{
                    "sha256":"df85b9e3983fe2ce20ef76ad675ecf435cc99fc9350adc54fa230bae8c32ce48"
                  }
                }
              ]
            }
          ]
        }
        EOF
```

**After (typed API):** the artifact is declared in the spec, and the step writes to a substitution-provided path. For content Tekton manages:

```yaml
spec:
  artifacts:
    outputs:
      - name: report
        type: content
  steps:
    - name: produce
      image: bash:latest
      script: |
        printf 'report body' > $(outputs.report.path)/report.txt
```

For content the step has already stored elsewhere, declare `type: reference` and write the digest-pinned URI:

```yaml
spec:
  artifacts:
    outputs:
      - name: image
        type: reference
  steps:
    - name: produce
      image: bash:latest
      script: |
        echo -n "registry.example.com/myapp@sha256:df85b9e3983f..." > $(outputs.image.uri)
```

In both cases the URI and digest land in `status.artifacts.outputs` — there is no hand-written manifest, and nothing to keep in sync.

## Passing artifacts between steps

**Before (deprecated):**

```yaml
spec:
  steps:
    - name: producer
      image: bash:latest
      script: |
        cat > $(step.artifacts.path) << EOF
        { "outputs":[ { "name":"image", "values":[ ... ] } ] }
        EOF
    - name: consumer
      image: bash:latest
      script: |
        echo $(steps.producer.outputs.image)
```

**After (typed API):** the producer step declares its artifact output, and the task surfaces it with a `value` reference:

```yaml
spec:
  artifacts:
    outputs:
      - name: image
        value: $(steps.producer.artifacts.image)
  steps:
    - name: producer
      image: bash:latest
      artifacts:
        outputs:
          - name: image
            type: reference
      script: |
        echo -n "registry.example.com/myapp@sha256:df85b9e3983f..." > $(outputs.image.uri)
    - name: consumer
      image: bash:latest
      script: |
        echo $(results.image-uri.path)
      results:
        - name: image-uri
```

## Passing artifacts between tasks

**Before (deprecated):** the producer writes the manifest and the consumer parses the substituted JSON:

```yaml
spec:
  tasks:
    - name: produce-artifacts-task
      taskSpec:
        steps:
          - name: produce-artifacts
            image: bash:latest
            script: |
              cat > $(artifacts.path) << EOF
              { "outputs":[ { "name":"image", "values":[ ... ] } ] }
              EOF
    - name: consume-artifacts
      runAfter: [produce-artifacts-task]
      taskSpec:
        steps:
          - name: consumer
            image: python:latest
            script: |
              #!/usr/bin/env python3
              import json
              data = json.loads('$(tasks.produce-artifacts-task.outputs.image)')
              print(data[0]['uri'])
```

**After (typed API):** bind the input to the producer's output — no JSON parsing, and the transport is verified by digest:

```yaml
spec:
  tasks:
    - name: produce-artifacts-task
      taskRef:
        name: produce-artifact
    - name: consume-artifacts
      runAfter: [produce-artifacts-task]
      taskRef:
        name: consume-artifact
      artifacts:
        inputs:
          - name: image
            from: tasks.produce-artifacts-task.outputs.image
```

The consumer task reads the content from `$(inputs.image.path)`. To reference the artifact's URI or digest directly — for example to pass them to a tool as parameters — use the typed substitutions:

```yaml
      params:
        - name: image-uri
          value: $(tasks.produce-artifacts-task.outputs.image.uri)
        - name: image-digest
          value: $(tasks.produce-artifacts-task.outputs.image.digest)
```

## SLSA build outputs

**Before (deprecated):** `buildOutput: true` inside the `provenance.json` manifest told Tekton Chains to treat an artifact as the SLSA provenance subject rather than a byproduct.

**After (typed API):** set `subject: true` on the artifact declaration:

```yaml
  artifacts:
    outputs:
      - name: image
        type: reference
        subject: true
```

The flag is propagated to `status.artifacts.outputs` for attestation tooling. Multiple artifacts can be subjects. See [Output Artifacts in SLSA Provenance](artifacts.md#output-artifacts-in-slsa-provenance).

## Status changes

In the deprecated API, artifact values appeared under `status.artifacts` and `status.steps[].inputs/outputs` as parsed from the step's manifest. In the typed API, only declared artifacts appear, under `status.artifacts.inputs/outputs`, with values carrying `uri`, `digest`, an optional backend `ref`, `size`, and — for small content artifacts — base64-encoded `inline` content. See [Artifact Status](artifacts.md#artifact-status).
