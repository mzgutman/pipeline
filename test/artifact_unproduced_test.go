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

// This file covers the unproduced-from: semantics of TEP-0192: what happens
// when a consumer task binds an artifact input (from: tasks.<t>.outputs.<a>)
// but the producing task never emitted that artifact. By default the
// PipelineRun fails runtime validation and the consumer TaskRun is not
// created; the consumer is instead skipped, with reason "Artifacts were
// missing", when it opts into leniency (onError: continue), when it is a
// final task, or when the producer was itself skipped (e.g. by when
// expressions). See PR #446 in the artifacts fork for the reconciler side.
package test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	v1 "github.com/tektoncd/pipeline/pkg/apis/pipeline/v1"
	"github.com/tektoncd/pipeline/test/parse"

	"knative.dev/pkg/apis"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	knativetest "knative.dev/pkg/test"
	"knative.dev/pkg/test/helpers"
)

// taskRunsForPipelineTask lists the TaskRuns created for a pipeline task,
// unlike taskRunForPipelineTask (in artifact_declarations_test.go) it does
// not require exactly one to exist.
func taskRunsForPipelineTask(ctx context.Context, t *testing.T, c *clients, prName, pipelineTask string) []v1.TaskRun {
	t.Helper()
	trs, err := c.V1TaskRunClient.List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("tekton.dev/pipelineRun=%s,tekton.dev/pipelineTask=%s", prName, pipelineTask),
	})
	if err != nil {
		t.Fatalf("Failed to list %s TaskRuns: %v", pipelineTask, err)
	}
	return trs.Items
}

// skipReason returns the skipping reason recorded for a pipeline task, and
// whether the task appears in the PipelineRun's skippedTasks at all.
func skipReason(t *testing.T, pr *v1.PipelineRun, task string) (v1.SkippingReason, bool) {
	t.Helper()
	for _, st := range pr.Status.SkippedTasks {
		if st.Name == task {
			return st.Reason, true
		}
	}
	return "", false
}

// TestUnproducedArtifactFailsConsumer verifies the default unproduced-from:
// semantics: a producer task completes successfully but does not emit its
// declared reference output, and a consumer task binds that output. The
// consumer must not run: it fails runtime validation, the PipelineRun fails
// with reason PipelineValidationFailed and a message naming the missing
// artifact, and no consumer TaskRun is created.
//
// @test:execution=serial
// @test:reason=modifies config-artifact-storage and feature-flags ConfigMaps
func TestUnproducedArtifactFailsConsumer(t *testing.T) {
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
      taskSpec:
        artifacts:
          outputs:
            - name: image
              type: reference
        steps:
          - name: push
            image: %s
            script: |
              #!/bin/sh
              set -e
              # the declared reference output is intentionally not produced
              exit 0
    - name: consume
      taskSpec:
        artifacts:
          inputs:
            - name: image
        steps:
          - name: use
            image: %s
            script: |
              #!/bin/sh
              set -e
              cat $(inputs.image.uri)
      artifacts:
        inputs:
          - name: image
            from: tasks.produce.outputs.image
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

	if err := WaitForPipelineRunState(ctx, c, prName, timeout, FailedWithReason(string(v1.PipelineRunReasonFailedValidation), prName), "PipelineValidationFailed", v1Version); err != nil {
		t.Fatalf("Error waiting for PipelineRun to fail validation: %v", err)
	}

	fpr, err := c.V1PipelineRunClient.Get(ctx, prName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Couldn't get PipelineRun %s: %v", prName, err)
	}
	cond := fpr.Status.GetCondition(apis.ConditionSucceeded)
	if cond == nil {
		t.Fatalf("PipelineRun %s has no succeeded condition", prName)
	}
	if !strings.Contains(cond.Message, `did not emit the artifact "image"`) {
		t.Errorf("expected the failure message to name the missing artifact, got: %s", cond.Message)
	}

	// the producer completed successfully: the run failed on validation, not
	// on the producer itself
	produceTR := taskRunForPipelineTask(ctx, t, c, prName, "produce")
	if pc := produceTR.Status.GetCondition(apis.ConditionSucceeded); pc == nil || !pc.IsTrue() {
		t.Errorf("expected the producer TaskRun to succeed, got condition %+v", pc)
	}

	// the consumer must never run
	if trs := taskRunsForPipelineTask(ctx, t, c, prName, "consume"); len(trs) != 0 {
		t.Errorf("expected no consumer TaskRun to be created, got %d", len(trs))
	}
}

// TestUnproducedArtifactSkipsOnErrorContinue verifies the lenient variant of
// the unproduced-from: semantics: when the consumer pipeline task opts in
// with onError: continue, a missing upstream artifact skips the consumer
// (reason "Artifacts were missing") instead of failing the PipelineRun.
//
// @test:execution=serial
// @test:reason=modifies config-artifact-storage and feature-flags ConfigMaps
func TestUnproducedArtifactSkipsOnErrorContinue(t *testing.T) {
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
      taskSpec:
        artifacts:
          outputs:
            - name: image
              type: reference
        steps:
          - name: push
            image: %s
            script: |
              #!/bin/sh
              set -e
              exit 0
    - name: consume
      onError: continue
      taskSpec:
        artifacts:
          inputs:
            - name: image
        steps:
          - name: use
            image: %s
            script: |
              #!/bin/sh
              set -e
              cat $(inputs.image.uri)
      artifacts:
        inputs:
          - name: image
            from: tasks.produce.outputs.image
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

	fpr, err := c.V1PipelineRunClient.Get(ctx, prName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Couldn't get PipelineRun %s: %v", prName, err)
	}
	reason, found := skipReason(t, fpr, "consume")
	if !found {
		t.Fatalf("expected the consumer to be recorded in skippedTasks, got %+v", fpr.Status.SkippedTasks)
	}
	if reason != v1.MissingArtifactsSkip {
		t.Errorf("expected skip reason %q, got %q", v1.MissingArtifactsSkip, reason)
	}

	if trs := taskRunsForPipelineTask(ctx, t, c, prName, "consume"); len(trs) != 0 {
		t.Errorf("expected no consumer TaskRun to be created, got %d", len(trs))
	}
}

// TestUnproducedArtifactSkipsFinallyTask verifies that a final task binding
// a missing artifact is skipped with reason "Artifacts were missing" and the
// PipelineRun still succeeds.
//
// @test:execution=serial
// @test:reason=modifies config-artifact-storage and feature-flags ConfigMaps
func TestUnproducedArtifactSkipsFinallyTask(t *testing.T) {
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
      taskSpec:
        artifacts:
          outputs:
            - name: image
              type: reference
        steps:
          - name: push
            image: %s
            script: |
              #!/bin/sh
              set -e
              exit 0
  finally:
    - name: verify
      taskSpec:
        artifacts:
          inputs:
            - name: image
        steps:
          - name: use
            image: %s
            script: |
              #!/bin/sh
              set -e
              cat $(inputs.image.uri)
      artifacts:
        inputs:
          - name: image
            from: tasks.produce.outputs.image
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

	fpr, err := c.V1PipelineRunClient.Get(ctx, prName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Couldn't get PipelineRun %s: %v", prName, err)
	}
	reason, found := skipReason(t, fpr, "verify")
	if !found {
		t.Fatalf("expected the final task to be recorded in skippedTasks, got %+v", fpr.Status.SkippedTasks)
	}
	if reason != v1.MissingArtifactsSkip {
		t.Errorf("expected skip reason %q, got %q", v1.MissingArtifactsSkip, reason)
	}

	if trs := taskRunsForPipelineTask(ctx, t, c, prName, "verify"); len(trs) != 0 {
		t.Errorf("expected no final-task TaskRun to be created, got %d", len(trs))
	}
}

// TestWhenSkippedProducerSkipsArtifactConsumer verifies that a consumer
// binding an artifact from a producer that was skipped by when expressions
// is itself skipped with reason "Artifacts were missing", and the
// PipelineRun succeeds.
//
// @test:execution=serial
// @test:reason=modifies config-artifact-storage and feature-flags ConfigMaps
func TestWhenSkippedProducerSkipsArtifactConsumer(t *testing.T) {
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
      when:
        - input: "false"
          operator: in
          values: ["true"]
      taskSpec:
        artifacts:
          outputs:
            - name: image
              type: reference
        steps:
          - name: push
            image: %s
            script: |
              #!/bin/sh
              set -e
              exit 0
    - name: consume
      taskSpec:
        artifacts:
          inputs:
            - name: image
        steps:
          - name: use
            image: %s
            script: |
              #!/bin/sh
              set -e
              cat $(inputs.image.uri)
      artifacts:
        inputs:
          - name: image
            from: tasks.produce.outputs.image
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

	fpr, err := c.V1PipelineRunClient.Get(ctx, prName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Couldn't get PipelineRun %s: %v", prName, err)
	}
	// the producer is skipped by its when expression...
	produceReason, found := skipReason(t, fpr, "produce")
	if !found {
		t.Fatalf("expected the producer to be recorded in skippedTasks, got %+v", fpr.Status.SkippedTasks)
	}
	if produceReason != v1.WhenExpressionsSkip {
		t.Errorf("expected producer skip reason %q, got %q", v1.WhenExpressionsSkip, produceReason)
	}
	// ...and the consumer is skipped for the missing artifact
	consumeReason, found := skipReason(t, fpr, "consume")
	if !found {
		t.Fatalf("expected the consumer to be recorded in skippedTasks, got %+v", fpr.Status.SkippedTasks)
	}
	if consumeReason != v1.MissingArtifactsSkip {
		t.Errorf("expected consumer skip reason %q, got %q", v1.MissingArtifactsSkip, consumeReason)
	}

	if trs := taskRunsForPipelineTask(ctx, t, c, prName, "consume"); len(trs) != 0 {
		t.Errorf("expected no consumer TaskRun to be created, got %d", len(trs))
	}
}
