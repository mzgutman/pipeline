/*
Copyright 2024 The Tekton Authors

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

package entrypoint

import (
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	pipelinev1 "github.com/tektoncd/pipeline/pkg/apis/pipeline/v1/types"
	"github.com/tektoncd/pipeline/pkg/artifactstorage"
	ocibackend "github.com/tektoncd/pipeline/pkg/artifactstorage/oci"
)

func TestEntrypointer_ArtifactOutputUpload(t *testing.T) {
	reg := registry.New()
	srv := httptest.NewServer(reg)
	defer srv.Close()
	registryHost := strings.TrimPrefix(srv.URL, "http://")

	provider := ocibackend.NewOCIProvider("",
		ocibackend.WithInsecure(true),
		ocibackend.WithRemoteOptions(remote.WithTransport(srv.Client().Transport)),
	)

	tmpDir := t.TempDir()
	stepMetadataDir := filepath.Join(tmpDir, "step-metadata")
	if err := os.MkdirAll(filepath.Join(stepMetadataDir, "artifacts"), 0o755); err != nil {
		t.Fatal(err)
	}

	outputDir := filepath.Join(tmpDir, "output-artifacts")
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		t.Fatal(err)
	}

	e := Entrypointer{
		Command:  []string{"echo", "hello"},
		PostFile: filepath.Join(tmpDir, "postfile"),
		Waiter:   &fakeWaiter{waitCancelDuration: time.Minute},
		Runner: &writeFileRunner{
			path:    filepath.Join(outputDir, "sbom.json"),
			content: []byte(`{"components":[]}`),
		},
		PostWriter:      &fakePostWriter{},
		TerminationPath: filepath.Join(tmpDir, "termination"),
		StepMetadataDir: stepMetadataDir,
		ArtifactOutputs: []ArtifactOutput{
			{
				Name:       "sbom",
				Path:       outputDir,
				Repository: registryHost + "/artifacts/sbom",
				MediaType:  "application/vnd.cyclonedx+json",
			},
		},
		ArtifactProvider: provider,
	}

	if err := e.Go(); err != nil {
		t.Fatalf("Entrypointer.Go() error = %v", err)
	}

	termContent, err := os.ReadFile(filepath.Join(tmpDir, "termination"))
	if err != nil {
		t.Fatalf("failed to read termination file: %v", err)
	}
	termStr := string(termContent)
	if !strings.Contains(termStr, "artifact-sbom") {
		t.Errorf("termination message should contain artifact-sbom, got: %s", termStr)
	}
	if !strings.Contains(termStr, "artifacts/sbom@sha256:") {
		t.Errorf("termination message should contain artifact URI, got: %s", termStr)
	}
}

// writeFileRunner writes path during Run to simulate a step producing an artifact.
type writeFileRunner struct {
	path    string
	content []byte
}

func (r *writeFileRunner) Run(ctx context.Context, args ...string) error {
	return os.WriteFile(r.path, r.content, 0o644)
}

func TestEntrypointer_UploadRespectsStepTimeout(t *testing.T) {
	tmpDir := t.TempDir()
	stepMetadataDir := filepath.Join(tmpDir, "step-metadata")
	if err := os.MkdirAll(filepath.Join(stepMetadataDir, "artifacts"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(stepMetadataDir, "results"), 0o755); err != nil {
		t.Fatal(err)
	}

	outputDir := filepath.Join(tmpDir, "output-artifacts")
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		t.Fatal(err)
	}

	postFile := filepath.Join(tmpDir, "postfile")
	fpw := &fakePostWriter{}
	provider := &stallingProvider{stallDuration: 10 * time.Second}
	timeout := 200 * time.Millisecond

	e := Entrypointer{
		Command:  []string{"echo", "hello"},
		PostFile: postFile,
		Waiter:   &fakeWaiter{waitCancelDuration: time.Minute},
		Runner: &writeFileRunner{
			path:    filepath.Join(outputDir, "data.txt"),
			content: []byte("artifact content"),
		},
		PostWriter:      fpw,
		TerminationPath: filepath.Join(tmpDir, "termination"),
		StepMetadataDir: stepMetadataDir,
		Timeout:         &timeout,
		ArtifactOutputs: []ArtifactOutput{
			{
				Name:       "data",
				Path:       outputDir,
				Repository: "registry.example.com/artifacts/data",
				Type:       "content",
			},
		},
		ArtifactProvider: provider,
	}

	err := e.Go()
	if err == nil {
		t.Fatal("expected step to fail when upload exceeds step timeout, but it succeeded")
	}
	if !IsContextDeadlineError(err) {
		t.Errorf("expected ErrContextDeadlineExceeded, got: %v", err)
	}
	if fpw.wrote == nil || *fpw.wrote != postFile+".err" {
		t.Errorf("expected PostFile %s.err to be written on timeout, got: %v", postFile, fpw.wrote)
	}

	// Verify the termination message contains "TimeoutExceeded" reason.
	termContent, termErr := os.ReadFile(filepath.Join(tmpDir, "termination"))
	if termErr != nil {
		t.Fatalf("failed to read termination file: %v", termErr)
	}
	if !strings.Contains(string(termContent), "TimeoutExceeded") {
		t.Errorf("termination message should contain TimeoutExceeded reason, got: %s", termContent)
	}
}

func TestEntrypointer_UploadRespectsStepCancellation(t *testing.T) {
	tmpDir := t.TempDir()
	stepMetadataDir := filepath.Join(tmpDir, "step-metadata")
	if err := os.MkdirAll(filepath.Join(stepMetadataDir, "artifacts"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(stepMetadataDir, "results"), 0o755); err != nil {
		t.Fatal(err)
	}

	outputDir := filepath.Join(tmpDir, "output-artifacts")
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		t.Fatal(err)
	}

	postFile := filepath.Join(tmpDir, "postfile")
	fpw := &fakePostWriter{}
	provider := &stallingProvider{stallDuration: 10 * time.Second}

	e := Entrypointer{
		Command:  []string{"echo", "hello"},
		PostFile: postFile,
		Waiter:   &fakeWaiter{waitCancelDuration: 200 * time.Millisecond},
		Runner: &writeFileRunner{
			path:    filepath.Join(outputDir, "data.txt"),
			content: []byte("artifact content"),
		},
		PostWriter:      fpw,
		TerminationPath: filepath.Join(tmpDir, "termination"),
		StepMetadataDir: stepMetadataDir,
		ArtifactOutputs: []ArtifactOutput{
			{
				Name:       "data",
				Path:       outputDir,
				Repository: "registry.example.com/artifacts/data",
				Type:       "content",
			},
		},
		ArtifactProvider: provider,
	}

	err := e.Go()
	if err == nil {
		t.Fatal("expected step to fail when upload is cancelled, but it succeeded")
	}
	if !IsContextCanceledError(err) {
		t.Errorf("expected ErrContextCanceled, got: %v", err)
	}
	if fpw.wrote == nil || *fpw.wrote != postFile+".err" {
		t.Errorf("expected PostFile %s.err to be written on cancellation, got: %v", postFile, fpw.wrote)
	}

	termContent, termErr := os.ReadFile(filepath.Join(tmpDir, "termination"))
	if termErr != nil {
		t.Fatalf("failed to read termination file: %v", termErr)
	}
	if !strings.Contains(string(termContent), "Cancelled") {
		t.Errorf("termination message should contain Cancelled reason, got: %s", termContent)
	}
}

// stallingProvider is a fake artifact storage provider whose Store blocks
// until the context is cancelled, simulating a stalled registry push.
type stallingProvider struct {
	stallDuration time.Duration
}

var errStallingProviderFetchUnsupported = errors.New("stalling provider does not support Fetch")

func (p *stallingProvider) Name() string { return "stalling" }
func (p *stallingProvider) Store(ctx context.Context, opts artifactstorage.StoreOptions, content io.Reader) (*pipelinev1.ArtifactStorageRef, error) {
	select {
	case <-time.After(p.stallDuration):
		return &pipelinev1.ArtifactStorageRef{}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (p *stallingProvider) Fetch(ctx context.Context, ref *pipelinev1.ArtifactStorageRef) (io.ReadCloser, error) {
	return nil, errStallingProviderFetchUnsupported
}
func (p *stallingProvider) Delete(ctx context.Context, ref *pipelinev1.ArtifactStorageRef) error {
	return nil
}
func (p *stallingProvider) Exists(ctx context.Context, ref *pipelinev1.ArtifactStorageRef) (bool, error) {
	return false, nil
}
