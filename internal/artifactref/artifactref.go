package artifactref

import "regexp"

// case 1: steps.<step-name>.inputs.<artifact-category-name>
// case 2: steps.<step-name>.outputs.<artifact-category-name>
const stepArtifactUsagePattern = `\$\(steps\.([^.]+)\.(?:inputs|outputs)\.([^.)]+)\)`

// case 1: tasks.<task-name>.inputs.<artifact-category-name>
// case 2: tasks.<task-name>.outputs.<artifact-category-name>
// case 3: tasks.<task-name>.outputs.<artifact-category-name>.uri
// case 4: tasks.<task-name>.outputs.<artifact-category-name>.digest
const taskArtifactUsagePattern = `\$\(tasks\.([^.]+)\.(?:inputs|outputs)\.([^.)]+)(?:\.(uri|digest))?\)`

// stepArtifactValuePattern matches $(steps.<step-name>.artifacts.<artifact-name>)
// used in Task artifact output value: fields to reference step-scoped artifacts.
const stepArtifactValuePattern = `\$\(steps\.([^.]+)\.artifacts\.([^.)]+)\)`

// taskArtifactPlainUsagePattern matches the deprecated, suffix-free task
// artifact reference: $(tasks.<task-name>.inputs/outputs.<name>) without a
// .uri or .digest suffix. The suffixed forms are part of the typed
// artifacts API; the plain form is resolved from the runtime
// provenance.json manifests and is deprecated.
const taskArtifactPlainUsagePattern = `\$\(tasks\.([^.]+)\.(?:inputs|outputs)\.([^.)]+)\)`

const StepArtifactPathPattern = `step.artifacts.path`

const TaskArtifactPathPattern = `artifacts.path`

var StepArtifactRegex = regexp.MustCompile(stepArtifactUsagePattern)
var TaskArtifactRegex = regexp.MustCompile(taskArtifactUsagePattern)

// TaskArtifactPlainRegex matches only the deprecated, suffix-free task
// artifact reference form; TaskArtifactRegex matches both the deprecated
// plain form and the typed .uri/.digest forms.
var TaskArtifactPlainRegex = regexp.MustCompile(taskArtifactPlainUsagePattern)

var StepArtifactValueRegex = regexp.MustCompile(stepArtifactValuePattern)
