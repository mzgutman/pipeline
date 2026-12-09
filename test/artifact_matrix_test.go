//go:build e2e

/*
Copyright 2026 The Tekton Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// This file covers the matrix semantics of the TEP-0192 artifacts API: a
// matrixed producer emits one artifact value per combination, and a consumer
// binding that artifact must receive ALL values — each fetched into its own
// numbered subdirectory of the input path — rather than only the first.
package test

import (
	"context"
	"fmt"
	"testing"

	"github.com/tektoncd/pipeline/test/parse"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	knativetest "knative.dev/pkg/test"
	"knative.dev/pkg/test/helpers"
)

// matrixTaskRunResult returns the value of a task result recorded on the
// TaskRun created for a pipeline task.
func matrixTaskRunResult(ctx context.Context, t *testing.T, c *clients, prName, pipelineTask, result string) string {
	t.Helper()
	trs, err := c.V1TaskRunClient.List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("tekton.dev/pipelineRun=%s,tekton.dev/pipelineTask=%s", prName, pipelineTask),
	})
	if err != nil {
		t.Fatalf("Failed to list %s TaskRuns: %v", pipelineTask, err)
	}
	if len(trs.Items) != 1 {
		t.Fatalf("expected exactly one %s TaskRun, got %d", pipelineTask, len(trs.Items))
	}
	for _, r := range trs.Items[0].Status.Results {
		if r.Name == result {
			return r.Value.StringVal
		}
	}
	t.Fatalf("expected result %q on the %s TaskRun, got %+v", result, pipelineTask, trs.Items[0].Status.Results)
	return ""
}

// TestMatrixArtifactValues verifies that a consumer binding an artifact from
// a matrixed producer receives every matrix value: each value is fetched
// into a numbered subdirectory of $(inputs.<name>.path), so content from all
// combinations is available in the consumer's pod.
//
// @test:execution=serial
// @test:reason=modifies config-artifact-storage and feature-flags ConfigMaps
func TestMatrixArtifactValues(t *testing.T) {
	ctx := t.Context()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	c, namespace := setup(ctx, t)
	knativetest.CleanupOnInterrupt(func() { tearDown(ctx, t, c, namespace) }, t.Logf)
	defer tearDown(ctx, t, c, namespace)

	restore := withArtifactStorage(ctx, t, c, namespace)
	defer restore()

	checkFlagsEnabled := requireAllGates(requireEnableArtifactsGate)
	checkFlagsEnabled(ctx, t, c, namespace)

	pipelineName := helpers.ObjectNameForTest(t)
	pipeline := parse.MustParseV1Pipeline(t, fmt.Sprintf(`
metadata:
  name: %s
  namespace: %s
spec:
  tasks:
    - name: produce
      matrix:
        params:
          - name: WORD
            value: ["alpha", "beta"]
      taskSpec:
        params:
          - name: WORD
            type: string
        results:
          - name: word
        artifacts:
          outputs:
            - name: bundle
              type: content
        steps:
          - name: write
            image: %s
            script: |
              #!/bin/sh
              set -e
              printf '%%s\n' "$(params.WORD)" > $(outputs.bundle.path)/file.txt
              printf '%%s' "$(params.WORD)" > $(results.word.path)
    - name: consume
      taskSpec:
        results:
          - name: files
        artifacts:
          inputs:
            - name: bundle
        steps:
          - name: read
            image: %s
            script: |
              #!/bin/sh
              set -e
              # every matrix value is materialized in its own numbered
              # subdirectory of the input path
              ls $(inputs.bundle.path)
              cat $(inputs.bundle.path)/*/file.txt | sort | tr '\n' ' ' > $(results.files.path)
      artifacts:
        inputs:
          - name: bundle
            from: tasks.produce.outputs.bundle
`, pipelineName, namespace, getTestImage(busyboxImage), getTestImage(busyboxImage)))
	if _, err := c.V1PipelineClient.Create(ctx, pipeline, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Failed to create Pipeline: %v", err)
	}

	prName := helpers.ObjectNameForTest(t)
	pr := parse.MustParseV1PipelineRun(t, fmt.Sprintf(`
metadata:
  name: %s
  namespace: %s
spec:
  pipelineRef:
    name: %s
`, prName, namespace, pipelineName))
	if _, err := c.V1PipelineRunClient.Create(ctx, pr, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Failed to create PipelineRun: %v", err)
	}

	if err := WaitForPipelineRunState(ctx, c, prName, timeout, PipelineRunSucceed(prName), "PipelineRunSucceeded", v1Version); err != nil {
		t.Fatalf("Error waiting for PipelineRun to succeed: %v", err)
	}

	// the producer fanned out into one TaskRun per matrix combination
	produceTRs, err := c.V1TaskRunClient.List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("tekton.dev/pipelineRun=%s,tekton.dev/pipelineTask=%s", prName, "produce"),
	})
	if err != nil {
		t.Fatalf("Failed to list producer TaskRuns: %v", err)
	}
	if len(produceTRs.Items) != 2 {
		t.Fatalf("expected 2 producer TaskRuns from the matrix fan-out, got %d", len(produceTRs.Items))
	}

	// the consumer received the content of BOTH matrix values: each is
	// fetched into its own numbered subdirectory of the input path
	got := matrixTaskRunResult(ctx, t, c, prName, "consume", "files")
	if want := "alpha beta "; got != want {
		t.Errorf("expected the consumer to see all matrix values %q, got %q", want, got)
	}
}
