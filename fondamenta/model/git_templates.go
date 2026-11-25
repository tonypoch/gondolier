package model

// ExpectedArtifact defines an artifact requirement bound at pipeline execution start.
type ExpectedArtifact struct {
	ID                 string    `json:"id"`
	DisplayName        string    `json:"displayName,omitempty"`
	MatchArtifact      Artifact  `json:"matchArtifact"`
	UseDefaultArtifact bool      `json:"useDefaultArtifact,omitempty"`
	DefaultArtifact    *Artifact `json:"defaultArtifact,omitempty"`
	UsePriorArtifact   bool      `json:"usePriorArtifact,omitempty"`
	Required           bool      `json:"required,omitempty"`
}

// TemplateVariable defines a typed input variable for a PipelineTemplate.
type TemplateVariable struct {
	Name         string `json:"name"`
	Type         string `json:"type"` // string, int, bool, list, object
	DefaultValue any    `json:"defaultValue,omitempty"`
	Required     bool   `json:"required,omitempty"`
	Description  string `json:"description,omitempty"`
}

// PipelineTemplate defines a versioned reusable pipeline blueprint stored in Archivio.
type PipelineTemplate struct {
	ID                string             `json:"id"`
	Version           string             `json:"version"`
	Name              string             `json:"name,omitempty"`
	Description       string             `json:"description,omitempty"`
	Variables         []TemplateVariable `json:"variables,omitempty"`
	Stages            []StageConfig      `json:"stages"`
	Triggers          []Trigger          `json:"triggers,omitempty"`
	Notifications     []Notification     `json:"notifications,omitempty"`
	ExpectedArtifacts []ExpectedArtifact `json:"expectedArtifacts,omitempty"`
	ParameterConfig   []ParameterConfig  `json:"parameterConfig,omitempty"`
	UpdateTs          int64              `json:"updateTs,omitempty"`
	LastModifiedBy    string             `json:"lastModifiedBy,omitempty"`
}

// TemplateRef points a templatedPipeline to a specific PipelineTemplate ID and version.
type TemplateRef struct {
	ID      string `json:"id"`
	Version string `json:"version,omitempty"`
}

// StageOverride modifies a rendered template stage by refId.
type StageOverride struct {
	RefID  string       `json:"refId"`
	Action string       `json:"action"` // replace, injectBefore, injectAfter, remove
	Stage  *StageConfig `json:"stage,omitempty"`
}

// TemplatePlanResult is returned by POST /pipelineTemplates/plan.
type TemplatePlanResult struct {
	Pipeline        Pipeline `json:"pipeline"`
	Errors          []string `json:"errors,omitempty"`
	Valid           bool     `json:"valid"`
	TemplateVersion string   `json:"templateVersion,omitempty"`
}

// PipelineRepository configures pipeline-as-code synchronization from a Git repository.
type PipelineRepository struct {
	ID            string `json:"id"`
	Application   string `json:"application"`
	Provider      string `json:"provider"` // github, gitlab, bitbucket
	RepoURL       string `json:"repoUrl,omitempty"`
	Slug          string `json:"slug"`
	Branch        string `json:"branch,omitempty"`     // default "main"
	Path          string `json:"path,omitempty"`       // default ".gondolier/pipelines/"
	TokenRef      string `json:"tokenRef,omitempty"`   // env var name holding API token
	APIBaseURL    string `json:"apiBaseUrl,omitempty"` // optional override for self-hosted/tests
	Enabled       bool   `json:"enabled"`
	LastSyncedAt  int64  `json:"lastSyncedAt,omitempty"`
	LastCommit    string `json:"lastCommit,omitempty"`
	LastSyncError string `json:"lastSyncError,omitempty"`
	SyncedCount   int    `json:"syncedCount,omitempty"`
	UpdateTs      int64  `json:"updateTs,omitempty"`
}
