//go:build e2e

// /*
// Copyright 2024 The Tekton Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// */
package test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/tektoncd/pipeline/pkg/apis/config"
	v1 "github.com/tektoncd/pipeline/pkg/apis/pipeline/v1"
	"github.com/tektoncd/pipeline/test/parse"

	"github.com/google/go-cmp/cmp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"knative.dev/pkg/system"
	knativetest "knative.dev/pkg/test"
	"knative.dev/pkg/test/helpers"
)

var (
	requireEnableStepArtifactsGate = map[string]string{
		"enable-artifacts": "true",
	}
)

// This file pins the deprecated pre-typed-API artifacts flow (provenance
// manifests at $(artifacts.path) / $(step.artifacts.path), plain
// $(steps.<name>.inputs/outputs.<name>) references). The tests marked
// DEPRECATED-API CANARY are the only end-to-end proof that the deprecated
// path keeps working; delete them together with the machinery in the
// removal story. New coverage belongs in artifact_declarations_test.go.
// DEPRECATED-API CANARY: pins the pre-typed-API artifact flow — the step
// writes a provenance.json manifest at $(step.artifacts.path) and the
// platform surfaces it into the TaskRun step status through BOTH results
// extraction methods (termination message and sidecar logs). The
// substitution is deprecated (admission warning) but must keep working
// until it is removed; delete this test together with the machinery in
// the removal story.
//
// @test:execution=serial
// @test:reason=modifies results-from field in feature-flags ConfigMap
func TestSurfaceArtifacts(t *testing.T) {
	tests := []struct {
		desc                   string
		resultExtractionMethod string
	}{
		{
			desc:                   "surface artifacts through termination message",
			resultExtractionMethod: config.ResultExtractionMethodTerminationMessage},
		{
			desc:                   "surface artifacts through sidecar logs",
			resultExtractionMethod: config.ResultExtractionMethodSidecarLogs},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			featureFlags := getFeatureFlagsBaseOnAPIFlag(t)
			checkFlagsEnabled := requireAllGates(requireEnableStepArtifactsGate)

			ctx := t.Context()
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			c, namespace := setup(ctx, t)
			checkFlagsEnabled(ctx, t, c, "")
			previous := featureFlags.ResultExtractionMethod
			updateConfigMap(ctx, c.KubeClient, system.Namespace(), config.GetFeatureFlagsConfigName(), map[string]string{
				"results-from": tc.resultExtractionMethod,
			})

			knativetest.CleanupOnInterrupt(func() {
				updateConfigMap(ctx, c.KubeClient, system.Namespace(), config.GetFeatureFlagsConfigName(), map[string]string{
					"results-from": previous,
				})
				tearDown(ctx, t, c, namespace)
			}, t.Logf)
			defer func() {
				updateConfigMap(ctx, c.KubeClient, system.Namespace(), config.GetFeatureFlagsConfigName(), map[string]string{
					"results-from": previous,
				})
				tearDown(ctx, t, c, namespace)
			}()

			taskRunName := helpers.ObjectNameForTest(t)

			fqImageName := getTestImage(busyboxImage)

			t.Logf("Creating Task and TaskRun in namespace %s", namespace)
			task := simpleArtifactProducerTask(t, namespace, fqImageName)
			if _, err := c.V1TaskClient.Create(ctx, task, metav1.CreateOptions{}); err != nil {
				t.Fatalf("Failed to create Task: %s", err)
			}
			taskRun := parse.MustParseV1TaskRun(t, fmt.Sprintf(`
metadata:
  name: %s
  namespace: %s
spec:
  taskRef:
    name: %s
`, taskRunName, namespace, task.Name))
			if _, err := c.V1TaskRunClient.Create(ctx, taskRun, metav1.CreateOptions{}); err != nil {
				t.Fatalf("Failed to create TaskRun: %s", err)
			}

			if err := WaitForTaskRunState(ctx, c, taskRunName, TaskRunSucceed(taskRunName), "TaskRunSucceed", v1Version); err != nil {
				t.Errorf("Error waiting for TaskRun to finish: %s", err)
			}

			taskrun, err := c.V1TaskRunClient.Get(ctx, taskRunName, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("Couldn't get expected TaskRun %s: %s", taskRunName, err)
			}
			if d := cmp.Diff([]v1.TaskRunStepArtifact{{Name: "source",
				Values: []v1.ArtifactValue{{Digest: map[v1.Algorithm]string{"sha256": "b35cacccfdb1e24dc497d15d553891345fd155713ffe647c281c583269eaaae0"},
					Uri: "git:jjjsss",
				}},
			}}, taskrun.Status.Steps[0].Inputs); d != "" {
				t.Fatalf(`The expected stepState Inputs does not match created taskrun stepState Inputs. Here is the diff: %v`, d)
			}
			if d := cmp.Diff([]v1.TaskRunStepArtifact{{Name: "image", Subject: true,
				Values: []v1.ArtifactValue{{Digest: map[v1.Algorithm]string{"sha1": "95588b8f34c31eb7d62c92aaa4e6506639b06ef2", "sha256": "df85b9e3983fe2ce20ef76ad675ecf435cc99fc9350adc54fa230bae8c32ce48"},
					Uri: "pkg:balba",
				}},
			}}, taskrun.Status.Steps[0].Outputs); d != "" {
				t.Fatalf(`The expected stepState Outputs does not match created taskrun stepState Outputs. Here is the diff: %v`, d)
			}
		})
	}
}

// DEPRECATED-API CANARY: pins the pre-typed-API consumption form
// $(steps.<name>.inputs/outputs.<name>) — resolved from the producer
// step's provenance manifest by the entrypoint, under both results
// extraction methods. Delete together with the machinery in the removal
// story.
//
// @test:execution=serial
// @test:reason=modifies results-from field in feature-flags ConfigMap
func TestConsumeArtifacts(t *testing.T) {
	tests := []struct {
		desc                   string
		resultExtractionMethod string
	}{
		{
			desc:                   "surface artifacts through termination message",
			resultExtractionMethod: config.ResultExtractionMethodTerminationMessage},
		{
			desc:                   "surface artifacts through sidecar logs",
			resultExtractionMethod: config.ResultExtractionMethodSidecarLogs},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			featureFlags := getFeatureFlagsBaseOnAPIFlag(t)
			checkFlagsEnabled := requireAllGates(map[string]string{
				"enable-artifacts": "true",
			})

			ctx := t.Context()
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			c, namespace := setup(ctx, t)
			checkFlagsEnabled(ctx, t, c, "")
			previous := featureFlags.ResultExtractionMethod
			updateConfigMap(ctx, c.KubeClient, system.Namespace(), config.GetFeatureFlagsConfigName(), map[string]string{
				"results-from": tc.resultExtractionMethod,
			})

			knativetest.CleanupOnInterrupt(func() {
				updateConfigMap(ctx, c.KubeClient, system.Namespace(), config.GetFeatureFlagsConfigName(), map[string]string{
					"results-from": previous,
				})
				tearDown(ctx, t, c, namespace)
			}, t.Logf)

			defer func() {
				updateConfigMap(ctx, c.KubeClient, system.Namespace(), config.GetFeatureFlagsConfigName(), map[string]string{
					"results-from": previous,
				})
				tearDown(ctx, t, c, namespace)
			}()
			taskRunName := helpers.ObjectNameForTest(t)

			fqImageName := getTestImage(busyboxImage)

			t.Logf("Creating Task and TaskRun in namespace %s", namespace)
			task := simpleArtifactProducerTask(t, namespace, fqImageName)
			task.Spec.Steps = append(task.Spec.Steps,
				v1.Step{Name: "consume-outputs", Image: fqImageName,
					Command: []string{"sh", "-c", "echo -n $(steps.hello.outputs.image) >> $(step.results.result1.path)"},
					Results: []v1.StepResult{{Name: "result1", Type: v1.ResultsTypeString}}},
				v1.Step{Name: "consume-inputs", Image: fqImageName,
					Command: []string{"sh", "-c", "echo -n $(steps.hello.inputs.source) >> $(step.results.result2.path)"},
					Results: []v1.StepResult{{Name: "result2", Type: v1.ResultsTypeString}}},
			)
			if _, err := c.V1TaskClient.Create(ctx, task, metav1.CreateOptions{}); err != nil {
				t.Fatalf("Failed to create Task: %s", err)
			}
			taskRun := parse.MustParseV1TaskRun(t, fmt.Sprintf(`
metadata:
  name: %s
  namespace: %s
spec:
  taskRef:
    name: %s
`, taskRunName, namespace, task.Name))
			if _, err := c.V1TaskRunClient.Create(ctx, taskRun, metav1.CreateOptions{}); err != nil {
				t.Fatalf("Failed to create TaskRun: %s", err)
			}

			if err := WaitForTaskRunState(ctx, c, taskRunName, TaskRunSucceed(taskRunName), "TaskRunSucceed", v1Version); err != nil {
				t.Errorf("Error waiting for TaskRun to finish: %s", err)
			}

			taskrun, err := c.V1TaskRunClient.Get(ctx, taskRunName, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("Couldn't get expected TaskRun %s: %s", taskRunName, err)
			}
			wantOut := `[{digest:{sha1:95588b8f34c31eb7d62c92aaa4e6506639b06ef2,sha256:df85b9e3983fe2ce20ef76ad675ecf435cc99fc9350adc54fa230bae8c32ce48},uri:pkg:balba}]`
			gotOut := taskrun.Status.Steps[1].Results[0].Value.StringVal
			if d := cmp.Diff(wantOut, gotOut); d != "" {
				t.Fatalf(`The expected artifact outputs consumption result doesnot match expected. Here is the diff: %v`, d)
			}
			wantIn := `[{digest:{sha256:b35cacccfdb1e24dc497d15d553891345fd155713ffe647c281c583269eaaae0},uri:git:jjjsss}]`
			gotIn := taskrun.Status.Steps[2].Results[0].Value.StringVal
			if d := cmp.Diff(wantIn, gotIn); d != "" {
				t.Fatalf(`The expected artifact Inputs consumption result doesnot match expected. Here is the diff: %v`, d)
			}
		})
	}
}

// TestStepProduceResultsAndArtifacts verifies that a single step can
// produce a typed artifact output and a step result side by side: the
// content artifact is uploaded to the configured backend and recorded in
// the TaskRun status, while the result surfaces through the configured
// extraction method. The typed-API successor of the old
// provenance-manifest test of the same name.
//
// @test:execution=serial
// @test:reason=modifies config-artifact-storage and feature-flags ConfigMaps
func TestStepProduceResultsAndArtifacts(t *testing.T) {
	tests := []struct {
		desc                   string
		resultExtractionMethod string
	}{
		{
			desc:                   "surface results through termination message",
			resultExtractionMethod: config.ResultExtractionMethodTerminationMessage},
		{
			desc:                   "surface results through sidecar logs",
			resultExtractionMethod: config.ResultExtractionMethodSidecarLogs},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			ctx := t.Context()
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			c, namespace := setup(ctx, t)
			restore := withArtifactStorage(ctx, t, c, namespace)
			defer restore()

			featureFlags := getFeatureFlagsBaseOnAPIFlag(t)
			previous := featureFlags.ResultExtractionMethod
			updateConfigMap(ctx, c.KubeClient, system.Namespace(), config.GetFeatureFlagsConfigName(), map[string]string{
				"results-from": tc.resultExtractionMethod,
			})
			knativetest.CleanupOnInterrupt(func() {
				updateConfigMap(ctx, c.KubeClient, system.Namespace(), config.GetFeatureFlagsConfigName(), map[string]string{
					"results-from": previous,
				})
			}, t.Logf)
			defer func() {
				updateConfigMap(ctx, c.KubeClient, system.Namespace(), config.GetFeatureFlagsConfigName(), map[string]string{
					"results-from": previous,
				})
			}()

			taskRunName := helpers.ObjectNameForTest(t)
			fqImageName := getTestImage(busyboxImage)

			t.Logf("Creating Task and TaskRun in namespace %s", namespace)
			task := typedResultsAndArtifactsTask(t, namespace, fqImageName)
			if _, err := c.V1TaskClient.Create(ctx, task, metav1.CreateOptions{}); err != nil {
				t.Fatalf("Failed to create Task: %v", err)
			}
			taskRun := parse.MustParseV1TaskRun(t, fmt.Sprintf(`
metadata:
  name: %s
  namespace: %s
spec:
  taskRef:
    name: %s
`, taskRunName, namespace, task.Name))
			if _, err := c.V1TaskRunClient.Create(ctx, taskRun, metav1.CreateOptions{}); err != nil {
				t.Fatalf("Failed to create TaskRun: %v", err)
			}

			if err := WaitForTaskRunState(ctx, c, taskRunName, TaskRunSucceed(taskRunName), "TaskRunSucceed", v1Version); err != nil {
				t.Errorf("Error waiting for TaskRun to finish: %s", err)
			}

			taskrun, err := c.V1TaskRunClient.Get(ctx, taskRunName, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("Couldn't get expected TaskRun %s: %s", taskRunName, err)
			}

			// The typed content artifact is uploaded (the storage helper's
			// inline-threshold of 5 sends everything to the registry) and
			// recorded with a digest-addressed reference in the status.
			if taskrun.Status.Artifacts == nil || len(taskrun.Status.Artifacts.Outputs) == 0 {
				t.Fatalf("expected the TaskRun to record an output artifact, got %+v", taskrun.Status.Artifacts)
			}
			out := taskrun.Status.Artifacts.Outputs[0]
			if d := cmp.Diff("source", out.Name); d != "" {
				t.Errorf("unexpected artifact name; diff (-want +got): %s", d)
			}
			if len(out.Values) == 0 || !strings.Contains(out.Values[0].Uri, "@sha256:") {
				t.Errorf("expected a digest-addressed artifact URI, got %+v", out.Values)
			}

			wantResult := "result1Value"
			gotResult := taskrun.Status.Steps[0].Results[0].Value.StringVal
			if d := cmp.Diff(wantResult, gotResult); d != "" {
				t.Fatalf(`The expected step result does not match; diff (-want +got): %v`, d)
			}
		})
	}
}

func simpleArtifactProducerTask(t *testing.T, namespace string, fqImageName string) *v1.Task {
	t.Helper()
	task := parse.MustParseV1Task(t, fmt.Sprintf(`
metadata:
  name: %s
  namespace: %s
spec:
  steps:
  - name: hello
    image: %s
    command: ['/bin/sh']
    args: 
      - "-c"
      - |
        cat > $(step.artifacts.path) << EOF
          {
            "inputs":[
              {
                "name":"source",
                "values":[
                  {
                    "uri":"git:jjjsss",
                    "digest":{
                      "sha256":"b35cacccfdb1e24dc497d15d553891345fd155713ffe647c281c583269eaaae0"
                    }
                  }
                ]
              }
            ],
            "outputs":[
              {
                "name":"image",
                "subject":true,
                "values":[
                  {
                    "uri":"pkg:balba",
                    "digest":{
                      "sha256":"df85b9e3983fe2ce20ef76ad675ecf435cc99fc9350adc54fa230bae8c32ce48",
                      "sha1":"95588b8f34c31eb7d62c92aaa4e6506639b06ef2"
                    }
                  }
                ]
              }
            ]
          }
        EOF
`, helpers.ObjectNameForTest(t), namespace, fqImageName))
	return task
}

func typedResultsAndArtifactsTask(t *testing.T, namespace string, fqImageName string) *v1.Task {
	t.Helper()
	task := parse.MustParseV1Task(t, fmt.Sprintf(`
metadata:
  name: %s
  namespace: %s
spec:
  artifacts:
    outputs:
      - name: source
        type: content
  steps:
  - name: hello
    image: %s
    script: |
      echo -n artifact-body > $(outputs.source.path)/message.txt
      echo -n result1Value >> $(step.results.result1.path)
    results:
      - name: result1
`, helpers.ObjectNameForTest(t), namespace, fqImageName))
	return task
}
