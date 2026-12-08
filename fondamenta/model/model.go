package model

import (
	"encoding/json"
	"time"
)

// ExecutionStatus is the state machine of a pipeline execution.
type ExecutionStatus string

const (
	StatusNotStarted     ExecutionStatus = "NOT_STARTED"
	StatusRunning        ExecutionStatus = "RUNNING"
	StatusPaused         ExecutionStatus = "PAUSED"
	StatusSuspended      ExecutionStatus = "SUSPENDED"
	StatusSucceeded      ExecutionStatus = "SUCCEEDED"
	StatusFailedContinue ExecutionStatus = "FAILED_CONTINUE"
	StatusTerminal       ExecutionStatus = "TERMINAL"
	StatusCanceled       ExecutionStatus = "CANCELED"
	StatusRedirect       ExecutionStatus = "REDIRECT"
	StatusStopped        ExecutionStatus = "STOPPED"
	StatusSkipped        ExecutionStatus = "SKIPPED"
	StatusBuffered       ExecutionStatus = "BUFFERED"
)

// IsComplete returns true when the status represents a final state.
func (s ExecutionStatus) IsComplete() bool {
	switch s {
	case StatusSucceeded, StatusFailedContinue, StatusTerminal, StatusCanceled, StatusStopped, StatusSkipped:
		return true
	default:
		return false
	}
}

// IsHalt returns true when execution must stop proceeding downstream.
func (s ExecutionStatus) IsHalt() bool {
	return s == StatusTerminal || s == StatusCanceled || s == StatusStopped
}

// Authorization lists Consiglio permission levels.
type Authorization string

const (
	AuthRead    Authorization = "READ"
	AuthWrite   Authorization = "WRITE"
	AuthExecute Authorization = "EXECUTE"
	AuthCreate  Authorization = "CREATE"
)

// Permissions maps authorization verbs to lists of role names.
type Permissions map[Authorization][]string

// Application represents a Gondolier application in Archivio.
type Application struct {
	Name           string         `json:"name"`
	Description    string         `json:"description,omitempty"`
	Email          string         `json:"email,omitempty"`
	User           string         `json:"user,omitempty"`
	CloudProviders string         `json:"cloudProviders,omitempty"`
	InstancePort   int            `json:"instancePort,omitempty"`
	Permissions    Permissions    `json:"permissions,omitempty"`
	Attributes     map[string]any `json:"attributes,omitempty"`
	CreateTs       int64          `json:"createTs"`
	UpdateTs       int64          `json:"updateTs"`
	LastModifiedBy string         `json:"lastModifiedBy,omitempty"`
}

// ParameterConfig defines a pipeline runtime parameter.
type ParameterConfig struct {
	Name        string   `json:"name"`
	Description string   `json:"description,omitempty"`
	Default     string   `json:"default,omitempty"`
	Required    bool     `json:"required,omitempty"`
	HasOptions  bool     `json:"hasOptions,omitempty"`
	Options     []Option `json:"options,omitempty"`
}

// Option is a selectable value for a pipeline parameter.
type Option struct {
	Value string `json:"value"`
}

// Trigger defines an event that can automatically launch a pipeline.
type Trigger struct {
	ID                 string            `json:"id,omitempty"`
	Type               string            `json:"type"` // cron, webhook, jenkins, git, docker, pipeline, manual
	Enabled            bool              `json:"enabled"`
	CronExpression     string            `json:"cronExpression,omitempty"`
	Source             string            `json:"source,omitempty"`
	Master             string            `json:"master,omitempty"`
	Job                string            `json:"job,omitempty"`
	Project            string            `json:"project,omitempty"`
	Slug               string            `json:"slug,omitempty"`
	Branch             string            `json:"branch,omitempty"`
	Events             []string          `json:"events,omitempty"`
	SecretRef          string            `json:"secretRef,omitempty"`
	Hash               string            `json:"hash,omitempty"`
	Author             string            `json:"author,omitempty"`
	EventType          string            `json:"eventType,omitempty"`
	Account            string            `json:"account,omitempty"`
	Repository         string            `json:"repository,omitempty"`
	Tag                string            `json:"tag,omitempty"`
	Application        string            `json:"application,omitempty"`
	Pipeline           string            `json:"pipeline,omitempty"`
	Status             []string          `json:"status,omitempty"`
	PayloadConstraints map[string]string `json:"payloadConstraints,omitempty"`
	RunAsUser          string            `json:"runAsUser,omitempty"`
	User               string            `json:"user,omitempty"`
	Parameters         map[string]any    `json:"parameters,omitempty"`
	Artifacts          []Artifact        `json:"artifacts,omitempty"`
	BuildInfo          map[string]any    `json:"buildInfo,omitempty"`
	Payload            map[string]any    `json:"payload,omitempty"`
}

// NotificationMessage holds a custom message template for a notification event.
// It unmarshals from either a plain JSON string or an object {"text": "..."}.
type NotificationMessage struct {
	Text string `json:"text"`
}

// UnmarshalJSON accepts either a JSON string or an object with a "text" field.
func (m *NotificationMessage) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err == nil {
		m.Text = s
		return nil
	}
	var obj struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(data, &obj); err != nil {
		return err
	}
	m.Text = obj.Text
	return nil
}

// Notification defines a notification channel attached to an application or pipeline.
type Notification struct {
	ID            string                         `json:"id,omitempty"`
	Address       string                         `json:"address,omitempty"`
	ChatID        string                         `json:"chatId,omitempty"`
	WebhookURL    string                         `json:"webhookUrl,omitempty"`
	WebhookURLRef string                         `json:"webhookUrlRef,omitempty"`
	Level         string                         `json:"level,omitempty"` // application, pipeline, stage
	Type          string                         `json:"type"`            // slack, email, webhook, telegram, teams
	When          []string                       `json:"when"`            // pipeline.starting, pipeline.complete, pipeline.failed, stage.starting, stage.complete, stage.failed, manualJudgment
	Message       map[string]NotificationMessage `json:"message,omitempty"`
}

// StageConfig defines a stage in a pipeline configuration.
type StageConfig struct {
	RefID                 string         `json:"refId"`
	RequisiteStageRefIds  []string       `json:"requisiteStageRefIds"`
	Type                  string         `json:"type"`
	Name                  string         `json:"name"`
	FailPipeline          *bool          `json:"failPipeline,omitempty"`
	ContinuePipeline      bool           `json:"continuePipeline,omitempty"`
	CompleteOtherBranches bool           `json:"completeOtherBranchesThenFail,omitempty"`
	StageEnabled          *StageEnabled  `json:"stageEnabled,omitempty"`
	StageTimeoutMs        int64          `json:"stageTimeoutMs,omitempty"`
	Config                map[string]any `json:"config,omitempty"`
	// Flatten extra stage fields into Config during JSON handling or access helpers.
	Extra map[string]any `json:"extra,omitempty"`
}

// StageEnabled controls conditional stage execution via pipeline expressions.
type StageEnabled struct {
	Type       string `json:"type"` // expression
	Expression string `json:"expression"`
}

// Pipeline represents a pipeline definition stored in Archivio.
type Pipeline struct {
	ID                   string             `json:"id"`
	Name                 string             `json:"name"`
	Application          string             `json:"application"`
	Description          string             `json:"description,omitempty"`
	Index                int                `json:"index,omitempty"`
	Disabled             bool               `json:"disabled,omitempty"`
	KeepWaitingPipelines bool               `json:"keepWaitingPipelines,omitempty"`
	LimitConcurrent      bool               `json:"limitConcurrent,omitempty"`
	MaxConcurrent        int                `json:"maxConcurrentExecutions,omitempty"`
	ParameterConfig      []ParameterConfig  `json:"parameterConfig,omitempty"`
	Triggers             []Trigger          `json:"triggers,omitempty"`
	Notifications        []Notification     `json:"notifications,omitempty"`
	ExpectedArtifacts    []ExpectedArtifact `json:"expectedArtifacts,omitempty"`
	RollbackOnFailure    bool               `json:"rollbackOnFailure,omitempty"`
	Stages               []StageConfig      `json:"stages"`
	Type                 string             `json:"type,omitempty"`
	Template             *TemplateRef       `json:"template,omitempty"`
	Variables            map[string]any     `json:"variables,omitempty"`
	StageOverrides       []StageOverride    `json:"stageOverrides,omitempty"`
	ManagedBy            string             `json:"managedBy,omitempty"`
	SourceCommit         string             `json:"sourceCommit,omitempty"`
	SourceRepoID         string             `json:"sourceRepoId,omitempty"`
	SourcePath           string             `json:"sourcePath,omitempty"`
	UpdateTs             int64              `json:"updateTs"`
	LastModifiedBy       string             `json:"lastModifiedBy,omitempty"`
	Version              int                `json:"version,omitempty"`
}

// Project groups multiple applications and pipelines in Archivio.
type Project struct {
	ID       string        `json:"id"`
	Name     string        `json:"name"`
	Email    string        `json:"email,omitempty"`
	Config   ProjectConfig `json:"config"`
	CreateTs int64         `json:"createTs"`
	UpdateTs int64         `json:"updateTs"`
}

// ProjectConfig specifies applications and cluster views for a project.
type ProjectConfig struct {
	Applications    []string             `json:"applications"`
	PipelineConfigs []ProjectPipelineRef `json:"pipelineConfigs,omitempty"`
	Clusters        []map[string]any     `json:"clusters,omitempty"`
}

// ProjectPipelineRef points to a pipeline belonging to a project.
type ProjectPipelineRef struct {
	Application      string `json:"application"`
	PipelineConfigID string `json:"pipelineConfigId"`
}

// ServiceAccount represents a Consiglio/Archivio service account.
type ServiceAccount struct {
	Name     string   `json:"name"`
	MemberOf []string `json:"memberOf"`
}

// Artifact represents a deployable software artifact (Docker image, Helm chart, K8s manifest, AMI, etc.).
type Artifact struct {
	Type            string         `json:"type"`
	Name            string         `json:"name"`
	Version         string         `json:"version,omitempty"`
	Location        string         `json:"location,omitempty"`
	Reference       string         `json:"reference,omitempty"`
	ArtifactAccount string         `json:"artifactAccount,omitempty"`
	Metadata        map[string]any `json:"metadata,omitempty"`
}

// Execution represents a running or completed Doge pipeline or ad-hoc orchestration.
type Execution struct {
	ID                        string              `json:"id"`
	Type                      string              `json:"type"` // PIPELINE or ORCHESTRATION
	Application               string              `json:"application"`
	Name                      string              `json:"name"`
	PipelineConfigID          string              `json:"pipelineConfigId,omitempty"`
	Status                    ExecutionStatus     `json:"status"`
	BuildTime                 int64               `json:"buildTime"`
	StartTime                 int64               `json:"startTime,omitempty"`
	EndTime                   int64               `json:"endTime,omitempty"`
	Canceled                  bool                `json:"canceled,omitempty"`
	CanceledBy                string              `json:"canceledBy,omitempty"`
	CancellationReason        string              `json:"cancellationReason,omitempty"`
	RolledBack                bool                `json:"rolledBack,omitempty"`
	RollbackReason            string              `json:"rollbackReason,omitempty"`
	Paused                    *PausedDetails      `json:"paused,omitempty"`
	Trigger                   Trigger             `json:"trigger"`
	Notifications             []Notification      `json:"notifications,omitempty"`
	Stages                    []StageExecution    `json:"stages"`
	Context                   map[string]any      `json:"context,omitempty"`
	Error                     string              `json:"error,omitempty"`
	ResolvedExpectedArtifacts map[string]Artifact `json:"resolvedExpectedArtifacts,omitempty"`
	TemplateVariables         map[string]any      `json:"templateVariables,omitempty"`
	Authentication            *AuthContext        `json:"authentication,omitempty"`
}

// PausedDetails tracks pause metadata on an execution.
type PausedDetails struct {
	PausedBy   string `json:"pausedBy,omitempty"`
	ResumedBy  string `json:"resumedBy,omitempty"`
	PauseTime  int64  `json:"pauseTime,omitempty"`
	ResumeTime int64  `json:"resumeTime,omitempty"`
	PausedMs   int64  `json:"pausedMs,omitempty"`
}

// AuthContext records the triggering identity.
type AuthContext struct {
	User            string   `json:"user"`
	AllowedAccounts []string `json:"allowedAccounts,omitempty"`
}

// StageLog records a timestamped log line emitted during stage execution.
type StageLog struct {
	Timestamp int64  `json:"timestamp"`
	Level     string `json:"level"` // INFO, WARN, ERROR, DEBUG
	Message   string `json:"message"`
	TaskID    string `json:"taskId,omitempty"`
}

// StageExecution represents a runtime stage within a Doge Execution.
type StageExecution struct {
	ID                   string          `json:"id"`
	RefID                string          `json:"refId"`
	RequisiteStageRefIds []string        `json:"requisiteStageRefIds"`
	Type                 string          `json:"type"`
	Name                 string          `json:"name"`
	Status               ExecutionStatus `json:"status"`
	SyntheticStageOwner  string          `json:"syntheticStageOwner,omitempty"`
	ParentStageID        string          `json:"parentStageId,omitempty"`
	StartTime            int64           `json:"startTime,omitempty"`
	EndTime              int64           `json:"endTime,omitempty"`
	Context              map[string]any  `json:"context"`
	Outputs              map[string]any  `json:"outputs,omitempty"`
	Tasks                []TaskExecution `json:"tasks,omitempty"`
	Logs                 []StageLog      `json:"logs,omitempty"`
	Error                string          `json:"error,omitempty"`
}

// TaskExecution represents a discrete step inside a StageExecution.
type TaskExecution struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Status    ExecutionStatus `json:"status"`
	StartTime int64           `json:"startTime,omitempty"`
	EndTime   int64           `json:"endTime,omitempty"`
	Message   string          `json:"message,omitempty"`
}

// Account represents a Cloud Provider account registered in Vaporetto.
type Account struct {
	Name               string            `json:"name"`
	Type               string            `json:"type"` // kubernetes, local, docker, aws, gcp
	CloudProvider      string            `json:"cloudProvider"`
	Environment        string            `json:"environment,omitempty"`
	AccountType        string            `json:"accountType,omitempty"`
	PrimaryAccount     bool              `json:"primaryAccount,omitempty"`
	Regions            []string          `json:"regions,omitempty"`
	Namespaces         []string          `json:"namespaces,omitempty"`
	AllowedNamespaces  []string          `json:"allowedNamespaces,omitempty"`
	Permissions        Permissions       `json:"permissions,omitempty"`
	ProviderVersion    string            `json:"providerVersion,omitempty"`
	Kubeconfig         string            `json:"kubeconfig,omitempty"`
	Context            string            `json:"context,omitempty"`
	LiveKubectl        bool              `json:"liveKubectl,omitempty"`
	LiveKubernetes     bool              `json:"liveKubernetes,omitempty"`
	APIServerURL       string            `json:"apiServerUrl,omitempty"`
	BearerToken        string            `json:"bearerToken,omitempty"`
	CAFile             string            `json:"caFile,omitempty"`
	InsecureSkipVerify bool              `json:"insecureSkipVerify,omitempty"`
	Metadata           map[string]string `json:"metadata,omitempty"`
}

// Cluster groups server groups belonging to an application.
type Cluster struct {
	Name          string         `json:"name"`
	AccountName   string         `json:"accountName"`
	Application   string         `json:"application"`
	CloudProvider string         `json:"cloudProvider"`
	ServerGroups  []ServerGroup  `json:"serverGroups"`
	LoadBalancers []LoadBalancer `json:"loadBalancers,omitempty"`
}

// ServerGroup represents a versioned deployment unit (e.g., myapp-prod-v001, ReplicaSet/Deployment).
type ServerGroup struct {
	Name           string            `json:"name"`
	Cluster        string            `json:"cluster"`
	Application    string            `json:"application"`
	Account        string            `json:"account"`
	Region         string            `json:"region"`
	CloudProvider  string            `json:"cloudProvider"`
	Type           string            `json:"type"`
	Sequence       int               `json:"sequence"`
	Disabled       bool              `json:"disabled"`
	CreatedTime    int64             `json:"createdTime"`
	Image          string            `json:"image,omitempty"`
	Capacity       Capacity          `json:"capacity"`
	InstanceCounts InstanceCounts    `json:"instanceCounts"`
	Instances      []Instance        `json:"instances"`
	LoadBalancers  []string          `json:"loadBalancers,omitempty"`
	SecurityGroups []string          `json:"securityGroups,omitempty"`
	Labels         map[string]string `json:"labels,omitempty"`
	Manifest       map[string]any    `json:"manifest,omitempty"`
}

// Capacity defines min/desired/max replica counts.
type Capacity struct {
	Min     int `json:"min"`
	Max     int `json:"max"`
	Desired int `json:"desired"`
}

// InstanceCounts summarizes health across instances in a server group.
type InstanceCounts struct {
	Total        int `json:"total"`
	Up           int `json:"up"`
	Down         int `json:"down"`
	OutOfService int `json:"outOfService"`
	Starting     int `json:"starting"`
	Unknown      int `json:"unknown"`
}

// Instance represents a running pod, container, or VM inside a ServerGroup.
type Instance struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	HealthState string            `json:"healthState"` // Up, Down, OutOfService, Starting, Unknown
	Zone        string            `json:"zone,omitempty"`
	LaunchTime  int64             `json:"launchTime"`
	PrivateIP   string            `json:"privateIp,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// LoadBalancer represents a load balancer or K8s Service.
type LoadBalancer struct {
	Name          string            `json:"name"`
	Account       string            `json:"account"`
	Region        string            `json:"region"`
	CloudProvider string            `json:"cloudProvider"`
	Type          string            `json:"type"`
	DNSName       string            `json:"dnsName,omitempty"`
	ServerGroups  []string          `json:"serverGroups,omitempty"`
	Ports         []int             `json:"ports,omitempty"`
	Metadata      map[string]string `json:"metadata,omitempty"`
}

// SecurityGroup represents a firewall / network policy resource.
type SecurityGroup struct {
	ID            string   `json:"id"`
	Name          string   `json:"name"`
	Account       string   `json:"account"`
	Region        string   `json:"region"`
	CloudProvider string   `json:"cloudProvider"`
	Description   string   `json:"description,omitempty"`
	InboundRules  []string `json:"inboundRules,omitempty"`
}

// VaporettoTask tracks an asynchronous cloud mutation operation.
type VaporettoTask struct {
	ID            string             `json:"id"`
	Status        VaporettoStatus    `json:"status"`
	History       []TaskHistoryEntry `json:"history"`
	ResultObjects []map[string]any   `json:"resultObjects,omitempty"`
	StartTime     int64              `json:"startTime"`
	EndTime       int64              `json:"endTime,omitempty"`
}

// VaporettoStatus describes task completion state.
type VaporettoStatus struct {
	Completed bool   `json:"completed"`
	Failed    bool   `json:"failed"`
	Status    string `json:"status"`
	Phase     string `json:"phase"`
}

// TaskHistoryEntry is a timestamped status log in a VaporettoTask.
type TaskHistoryEntry struct {
	Phase  string `json:"phase"`
	Status string `json:"status"`
	Time   int64  `json:"time"`
}

// BakeRequest requests Murano to bake an image or manifest.
type BakeRequest struct {
	User          string            `json:"user,omitempty"`
	Package       string            `json:"package,omitempty"`
	CloudProvider string            `json:"cloud_provider_type,omitempty"`
	BaseOS        string            `json:"base_os,omitempty"`
	BaseLabel     string            `json:"base_label,omitempty"`
	Region        string            `json:"region,omitempty"`
	VMType        string            `json:"vm_type,omitempty"`
	StoreType     string            `json:"store_type,omitempty"`
	TemplateFile  string            `json:"template_file_name,omitempty"`
	ExtendedAttrs map[string]string `json:"extended_attributes,omitempty"`
	AMINAme       string            `json:"ami_name,omitempty"`
}

// BakeStatus reports progress & output of a Murano bake.
type BakeStatus struct {
	ID         string    `json:"id"`
	ResourceID string    `json:"resource_id,omitempty"`
	State      string    `json:"state"`  // PENDING, RUNNING, COMPLETED, CANCELED
	Result     string    `json:"result"` // SUCCESS, FAILURE
	ImageName  string    `json:"image_name,omitempty"`
	AMI        string    `json:"ami,omitempty"`
	Artifact   *Artifact `json:"artifact,omitempty"`
	Logs       string    `json:"logs,omitempty"`
	CreatedAt  int64     `json:"created_at"`
	UpdatedAt  int64     `json:"updated_at"`
}

// ManifestBakeRequest requests Murano to render Helm/Kustomize/Template manifests.
type ManifestBakeRequest struct {
	TemplateRenderer string            `json:"templateRenderer"` // HELM3, KUSTOMIZE, TEMPLATE
	OutputName       string            `json:"outputName"`
	Namespace        string            `json:"namespace,omitempty"`
	Overrides        map[string]any    `json:"overrides,omitempty"`
	InputArtifacts   []Artifact        `json:"inputArtifacts,omitempty"`
	RawTemplate      string            `json:"rawTemplate,omitempty"`
	ChartPath        string            `json:"chartPath,omitempty"`
	ChartName        string            `json:"chartName,omitempty"`
	ChartVersion     string            `json:"chartVersion,omitempty"`
	RepoURL          string            `json:"repoUrl,omitempty"`
	ValuesYAML       string            `json:"valuesYaml,omitempty"`
	Files            map[string]string `json:"files,omitempty"`
}

// CanaryConfig configures Vedetta Automated Canary Analysis.
type CanaryConfig struct {
	ID           string                 `json:"id"`
	Name         string                 `json:"name"`
	Description  string                 `json:"description,omitempty"`
	Applications []string               `json:"applications,omitempty"`
	Metrics      []CanaryMetricConfig   `json:"metrics"`
	Classifier   CanaryClassifierConfig `json:"classifier"`
	Judge        CanaryJudgeConfig      `json:"judge"`
	CreatedTs    int64                  `json:"createdTimestamp"`
	UpdatedTs    int64                  `json:"updatedTimestamp"`
}

// CanaryMetricConfig defines a single metric compared between baseline and canary.
type CanaryMetricConfig struct {
	Name           string         `json:"name"`
	Groups         []string       `json:"groups"`
	Query          map[string]any `json:"query"`
	AnalysisConfig map[string]any `json:"analysisConfigurations,omitempty"`
	ScopeName      string         `json:"scopeName,omitempty"`
}

// CanaryClassifierConfig defines group weights for canary scoring.
type CanaryClassifierConfig struct {
	GroupWeights map[string]float64 `json:"groupWeights"`
}

// CanaryJudgeConfig selects the statistical judge implementation.
type CanaryJudgeConfig struct {
	Name        string         `json:"name"` // MannWhitneyJudge-v1.0
	JudgeConfig map[string]any `json:"judgeConfigurations,omitempty"`
}

// CanaryExecutionRequest starts an automated canary analysis run.
type CanaryExecutionRequest struct {
	CanaryConfigID string                     `json:"canaryConfigId,omitempty"`
	CanaryConfig   *CanaryConfig              `json:"canaryConfig,omitempty"`
	Application    string                     `json:"application,omitempty"`
	MetricsAccount string                     `json:"metricsAccountName,omitempty"`
	Scopes         map[string]CanaryScopePair `json:"scopes"`
	Thresholds     CanaryThresholds           `json:"thresholds"`
	InlineMetrics  map[string]MetricPairData  `json:"inlineMetrics,omitempty"`
}

// CanaryScopePair defines control (baseline) and experiment (canary) scopes.
type CanaryScopePair struct {
	ControlScope    CanaryScope `json:"controlScope"`
	ExperimentScope CanaryScope `json:"experimentScope"`
}

// CanaryScope identifies a metric series window and scope.
type CanaryScope struct {
	Scope    string            `json:"scope"`
	Location string            `json:"location,omitempty"`
	Start    string            `json:"start,omitempty"`
	End      string            `json:"end,omitempty"`
	Step     int               `json:"step,omitempty"`
	Extended map[string]string `json:"extendedScopeParams,omitempty"`
}

// CanaryThresholds defines pass and marginal score cutoffs (0..100).
type CanaryThresholds struct {
	Pass     float64 `json:"pass"`
	Marginal float64 `json:"marginal"`
}

// MetricPairData supplies explicit control & experiment samples for inline/synthetic judging.
type MetricPairData struct {
	Control    []float64 `json:"control"`
	Experiment []float64 `json:"experiment"`
}

// CanaryExecutionResponse holds the result of a Vedetta canary run.
type CanaryExecutionResponse struct {
	PipelineID     string        `json:"pipelineId"`
	Application    string        `json:"application,omitempty"`
	CanaryConfigID string        `json:"canaryConfigId,omitempty"`
	Complete       bool          `json:"complete"`
	Status         string        `json:"status"` // SUCCEEDED, TERMINAL, RUNNING
	Result         *CanaryResult `json:"result,omitempty"`
	BuildTimeIso   string        `json:"buildTimeIso"`
	StartTimeIso   string        `json:"startTimeIso"`
	EndTimeIso     string        `json:"endTimeIso,omitempty"`
}

// CanaryResult holds judge results and classification.
type CanaryResult struct {
	JudgeResult          CanaryJudgeResult `json:"judgeResult"`
	CanaryDuration       string            `json:"canaryDuration,omitempty"`
	Classification       string            `json:"classification"` // Pass, Marginal, Fail
	ClassificationReason string            `json:"classificationReason,omitempty"`
}

// CanaryJudgeResult holds the statistical verdict across all metrics and groups.
type CanaryJudgeResult struct {
	JudgeName   string               `json:"judgeName"`
	Results     []CanaryMetricResult `json:"results"`
	GroupScores []CanaryGroupScore   `json:"groupScores"`
	Score       CanaryOverallScore   `json:"score"`
}

// CanaryMetricResult holds the statistical comparison for one metric.
type CanaryMetricResult struct {
	Name                 string   `json:"name"`
	Groups               []string `json:"groups"`
	Classification       string   `json:"classification"` // Pass, High, Low, Nodata
	ClassificationReason string   `json:"classificationReason,omitempty"`
	ControlMean          float64  `json:"controlMean"`
	ExperimentMean       float64  `json:"experimentMean"`
	PValue               float64  `json:"pValue"`
	UStatistic           float64  `json:"uStatistic"`
	Ratio                float64  `json:"ratio"`
	Critical             bool     `json:"critical,omitempty"`
	DataSource           string   `json:"dataSource,omitempty"` // prometheus, inline, synthetic
}

// CanaryGroupScore summarizes one metric group.
type CanaryGroupScore struct {
	Name                 string  `json:"name"`
	Score                float64 `json:"score"`
	Classification       string  `json:"classification"`
	ClassificationReason string  `json:"classificationReason,omitempty"`
}

// CanaryOverallScore is the final weighted score (0..100).
type CanaryOverallScore struct {
	Score                float64 `json:"score"`
	Classification       string  `json:"classification"`
	ClassificationReason string  `json:"classificationReason,omitempty"`
}

// DeliveryConfig defines an Ancora Managed Delivery GitOps specification.
type DeliveryConfig struct {
	Name           string                `json:"name"`
	Application    string                `json:"application"`
	ServiceAccount string                `json:"serviceAccount,omitempty"`
	Artifacts      []DeliveryArtifact    `json:"artifacts,omitempty"`
	Environments   []DeliveryEnvironment `json:"environments"`
	UpdatedAt      int64                 `json:"updatedAt"`
}

// DeliveryArtifact defines an artifact tracked by Ancora.
type DeliveryArtifact struct {
	Name               string `json:"name"`
	Type               string `json:"type"` // docker, deb, npm
	Reference          string `json:"reference"`
	TagVersionStrategy string `json:"tagVersionStrategy,omitempty"`
	LatestVersion      string `json:"latestVersion,omitempty"`
}

// DeliveryEnvironment defines a declarative target environment (e.g. test, staging, prod).
type DeliveryEnvironment struct {
	Name        string            `json:"name"`
	Constraints []map[string]any  `json:"constraints,omitempty"`
	Resources   []ManagedResource `json:"resources"`
}

// ManagedResource defines a desired cloud resource managed by Ancora.
type ManagedResource struct {
	Kind     string         `json:"kind"` // ec2/cluster@v1.1, k8s/deployment@v1, local/cluster@v1
	Metadata map[string]any `json:"metadata"`
	Spec     map[string]any `json:"spec"`
}

// ResourceEvent records an Ancora reconciliation event.
type ResourceEvent struct {
	ResourceID string `json:"resourceId"`
	Type       string `json:"type"` // ResourceCreated, ResourceDeltaDetected, ResourceActuationLaunched, ResourceValid
	Message    string `json:"message"`
	Timestamp  int64  `json:"timestamp"`
}

// Event represents a Campanile event bus payload.
type Event struct {
	ID      string         `json:"id,omitempty"`
	Details EventDetails   `json:"details"`
	Content map[string]any `json:"content"`
}

// EventDetails holds routing metadata for Campanile events.
type EventDetails struct {
	Source      string `json:"source"`
	Type        string `json:"type"`
	Created     int64  `json:"created"`
	Application string `json:"application,omitempty"`
}

// BuildMaster represents a CI system integrated in Arsenale.
type BuildMaster struct {
	Name    string `json:"name"`
	Type    string `json:"type"` // jenkins, github-actions, gitlab, local
	Address string `json:"address,omitempty"`
	Enabled bool   `json:"enabled"`
}

// DockerRegistryAccount represents an OCI / Docker Registry v2 endpoint polled by Arsenale.
type DockerRegistryAccount struct {
	Name          string   `json:"name"`
	Address       string   `json:"address"`                 // HTTP(S) endpoint for /v2/_catalog, e.g. http://k3d-registry.localhost:5000
	ClientAddress string   `json:"clientAddress,omitempty"` // Optional image pull host, e.g. k3d-registry.localhost:5111
	Repositories  []string `json:"repositories,omitempty"`  // Optional explicit list; empty means discover via /v2/_catalog
	Username      string   `json:"username,omitempty"`
	Password      string   `json:"password,omitempty"`
	Insecure      bool     `json:"insecure,omitempty"`
	Enabled       bool     `json:"enabled"`
}

// DockerTagRecord tracks a discovered OCI/Docker image tag and digest in Arsenale.
type DockerTagRecord struct {
	Account    string `json:"account"`
	Repository string `json:"repository"`
	Tag        string `json:"tag"`
	Digest     string `json:"digest,omitempty"`
	Reference  string `json:"reference"`
	FirstSeen  int64  `json:"firstSeen"`
}

// Build represents a CI job build tracked by Arsenale.
type Build struct {
	Master    string         `json:"master"`
	Job       string         `json:"job"`
	Number    int            `json:"number"`
	Building  bool           `json:"building"`
	Result    string         `json:"result"` // SUCCESS, FAILURE, UNSTABLE, BUILDING
	Timestamp int64          `json:"timestamp"`
	Duration  int64          `json:"duration"`
	URL       string         `json:"url,omitempty"`
	Artifacts []Artifact     `json:"artifacts,omitempty"`
	SCM       []SCMCommit    `json:"scm,omitempty"`
	Params    map[string]any `json:"parameters,omitempty"`
}

// SCMCommit captures git commit metadata from a CI build.
type SCMCommit struct {
	Name    string `json:"name,omitempty"`
	Branch  string `json:"branch"`
	SHA1    string `json:"sha1"`
	Message string `json:"message,omitempty"`
}

// UserPermission represents a Consiglio resolved authorization view for a user.
type UserPermission struct {
	Name            string            `json:"name"`
	Admin           bool              `json:"admin"`
	Roles           []Role            `json:"roles"`
	Accounts        []AccountPerm     `json:"accounts"`
	Applications    []ApplicationPerm `json:"applications"`
	ServiceAccounts []string          `json:"serviceAccounts,omitempty"`
}

// Role represents a Consiglio RBAC role.
type Role struct {
	Name   string `json:"name"`
	Source string `json:"source,omitempty"`
}

// AccountPerm represents a user's access to a cloud account.
type AccountPerm struct {
	Name           string          `json:"name"`
	Authorizations []Authorization `json:"authorizations"`
}

// ApplicationPerm represents a user's access to an application.
type ApplicationPerm struct {
	Name           string          `json:"name"`
	Authorizations []Authorization `json:"authorizations"`
}

// NowMillis returns current Unix timestamp in milliseconds.
func NowMillis() int64 {
	return time.Now().UnixMilli()
}
