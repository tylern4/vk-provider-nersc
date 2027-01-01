package iri

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	// DefaultEndpoint is the base URL for the NERSC IRI Facility API v2.
	DefaultEndpoint = "https://api.iri.nersc.gov/api/v2"

	// MaxInlineTransferBytes is the maximum file size (5 MiB) supported by
	// IRI v2 filesystem upload, download, and view endpoints.
	MaxInlineTransferBytes int64 = 5 * 1024 * 1024

	// DefaultHTTPTimeout bounds a single HTTP request to the IRI API.
	DefaultHTTPTimeout = 30 * time.Second

	// DefaultResourceCacheTTL is the default time-to-live for cached resource discovery results.
	DefaultResourceCacheTTL = 15 * time.Minute

	// DefaultTaskWaitTimeout bounds how long WaitForTask polls an async IRI task
	// when the caller's context carries no shorter deadline.
	DefaultTaskWaitTimeout = 5 * time.Minute

	defaultTaskPollInitial = 200 * time.Millisecond
	defaultTaskPollMax     = 1500 * time.Millisecond

	defaultRetryInitial = 200 * time.Millisecond
	defaultRetryMax     = 1500 * time.Millisecond
	defaultRetryMaxTry  = 3
)

// BoolPtr returns a pointer to v, useful for explicit boolean fields in OpenAPI
// schemas whose server-side default is true (such as ResourceSpec.ExclusiveNodeUse).
func BoolPtr(v bool) *bool {
	return &v
}

// Facility represents the facility metadata returned by GET /facility.
type Facility struct {
	ID               string         `json:"id"`
	Name             string         `json:"name,omitempty"`
	ShortName        string         `json:"short_name,omitempty"`
	Description      string         `json:"description,omitempty"`
	OrganizationName string         `json:"organization_name,omitempty"`
	SupportURI       string         `json:"support_uri,omitempty"`
	LastModified     string         `json:"last_modified,omitempty"`
	SelfURI          string         `json:"self_uri,omitempty"`
	SiteURIs         []string       `json:"site_uris,omitempty"`
	Attributes       map[string]any `json:"attributes,omitempty"`
}

// Resource represents a compute, storage, or service resource in IRI v2.
type Resource struct {
	ID                 string         `json:"id"`
	Name               string         `json:"name,omitempty"`
	Description        string         `json:"description,omitempty"`
	LastModified       string         `json:"last_modified,omitempty"`
	Group              string         `json:"group,omitempty"`
	CurrentStatus      string         `json:"current_status,omitempty"`
	ResourceType       string         `json:"resource_type,omitempty"`
	SupportedEndpoints []string       `json:"supported_endpoints,omitempty"`
	SelfURI            string         `json:"self_uri,omitempty"`
	SiteURI            string         `json:"site_uri,omitempty"`
	CapabilityURIs     []string       `json:"capability_uris,omitempty"`
	Attributes         map[string]any `json:"attributes,omitempty"`
}

// WhoAmI represents the response from GET /account/whoami.
type WhoAmI struct {
	Username   string         `json:"username"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

// AccessPermissions describes POSIX-style access semantics for a StorageInstance.
type AccessPermissions struct {
	Read    bool `json:"read"`
	Write   bool `json:"write"`
	Execute bool `json:"execute"`
}

// StorageInstance represents a resolved storage path from GET /storage/locations/{resource_id}.
type StorageInstance struct {
	LogicalName     string            `json:"logical_name"`
	Path            string            `json:"path"`
	Filesystem      string            `json:"filesystem,omitempty"`
	PerformanceTier string            `json:"performance_tier,omitempty"`
	PurgePolicyDays *int              `json:"purge_policy_days,omitempty"`
	Shared          bool              `json:"shared"`
	Access          AccessPermissions `json:"access"`
}

// VolumeMount represents a container bind mount in a PSIJ JobSpec.
// NOTE: ReadOnly intentionally omits "omitempty" because the IRI v2 OpenAPI
// schema defaults read_only to true when omitted.
type VolumeMount struct {
	Source     string         `json:"source"`
	Target     string         `json:"target"`
	ReadOnly   bool           `json:"read_only"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

// ContainerSpec represents a container execution specification in a PSIJ JobSpec.
type ContainerSpec struct {
	Image        string         `json:"image"`
	VolumeMounts []VolumeMount  `json:"volume_mounts,omitempty"`
	Attributes   map[string]any `json:"attributes,omitempty"`
}

// ResourceSpec specifies compute resource requirements for a PSIJ JobSpec.
type ResourceSpec struct {
	NodeCount          int            `json:"node_count,omitempty"`
	ProcessCount       int            `json:"process_count,omitempty"`
	ProcessesPerNode   int            `json:"processes_per_node,omitempty"`
	CPUCoresPerProcess int            `json:"cpu_cores_per_process,omitempty"`
	GPUCoresPerProcess int            `json:"gpu_cores_per_process,omitempty"`
	ExclusiveNodeUse   *bool          `json:"exclusive_node_use,omitempty"`
	Memory             int64          `json:"memory,omitempty"`
	Attributes         map[string]any `json:"attributes,omitempty"`
}

// JobAttributes specifies scheduling parameters for a PSIJ JobSpec.
type JobAttributes struct {
	Duration         int64             `json:"duration,omitempty"`
	QueueName        string            `json:"queue_name,omitempty"`
	Account          string            `json:"account,omitempty"`
	ReservationID    string            `json:"reservation_id,omitempty"`
	CustomAttributes map[string]string `json:"custom_attributes,omitempty"`
	Attributes       map[string]any    `json:"attributes,omitempty"`
}

// JobSpec is the PSIJ job specification accepted by POST /compute/job/{resource_id}.
// In IRI v2 OpenAPI, JobSpec enforces additionalProperties: false and minLength: 1
// on optional string fields, so only canonical schema fields may be serialized and
// all optional strings use omitempty.
type JobSpec struct {
	Attributes         *JobAttributes    `json:"attributes,omitempty"`
	Executable         string            `json:"executable,omitempty"`
	Container          *ContainerSpec    `json:"container,omitempty"`
	Arguments          []string          `json:"arguments,omitempty"`
	Directory          string            `json:"directory,omitempty"`
	Name               string            `json:"name,omitempty"`
	InheritEnvironment *bool             `json:"inherit_environment,omitempty"`
	Environment        map[string]string `json:"environment,omitempty"`
	StdinPath          string            `json:"stdin_path,omitempty"`
	StdoutPath         string            `json:"stdout_path,omitempty"`
	StderrPath         string            `json:"stderr_path,omitempty"`
	Resources          *ResourceSpec     `json:"resources,omitempty"`
	PreLaunch          string            `json:"pre_launch,omitempty"`
	PostLaunch         string            `json:"post_launch,omitempty"`
	Launcher           string            `json:"launcher,omitempty"`
}

// JobState is the PSIJ job lifecycle state returned by IRI v2.
type JobState string

const (
	JobStateNew       JobState = "new"
	JobStateQueued    JobState = "queued"
	JobStateHeld      JobState = "held"
	JobStateActive    JobState = "active"
	JobStateCompleted JobState = "completed"
	JobStateFailed    JobState = "failed"
	JobStateCanceled  JobState = "canceled"
)

// IsTerminalJobState reports whether state is a terminal IRI/PSIJ job state.
func IsTerminalJobState(state JobState) bool {
	switch strings.ToLower(strings.TrimSpace(string(state))) {
	case string(JobStateCompleted), string(JobStateFailed), string(JobStateCanceled), "cancelled":
		return true
	default:
		return false
	}
}

// JobStatus represents the current status of a compute job in IRI v2.
type JobStatus struct {
	State      JobState       `json:"state"`
	Time       *float64       `json:"time,omitempty"`
	Message    string         `json:"message,omitempty"`
	ExitCode   *int           `json:"exit_code,omitempty"`
	MetaData   map[string]any `json:"meta_data,omitempty"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

// Job represents a compute job resource returned by IRI v2.
type Job struct {
	ID         string         `json:"id"`
	Status     *JobStatus     `json:"status,omitempty"`
	JobSpec    *JobSpec       `json:"job_spec,omitempty"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

// JobStatusInfo provides a normalized view of an IRI Job's status for Virtual Kubelet.
type JobStatusInfo struct {
	State      string
	RawState   string
	ExitCode   *int
	Message    string
	StdoutPath string
}

// IsTerminal reports whether the normalized State ("completed" or "failed") is terminal.
func (s JobStatusInfo) IsTerminal() bool {
	switch strings.ToLower(strings.TrimSpace(s.State)) {
	case "completed", "failed":
		return true
	default:
		return false
	}
}

// TaskStatus represents the lifecycle state of an async IRI task.
type TaskStatus string

const (
	TaskStatusPending   TaskStatus = "pending"
	TaskStatusActive    TaskStatus = "active"
	TaskStatusCompleted TaskStatus = "completed"
	TaskStatusFailed    TaskStatus = "failed"
	TaskStatusCanceled  TaskStatus = "canceled"
)

// TaskSubmitResponse is returned by async filesystem operations.
type TaskSubmitResponse struct {
	TaskID  string `json:"task_id"`
	TaskURI string `json:"task_uri,omitempty"`
}

// TaskCommand describes the router operation associated with an async Task.
type TaskCommand struct {
	Router  string         `json:"router"`
	Command string         `json:"command"`
	Args    map[string]any `json:"args,omitempty"`
}

// Task represents an async operation polled via GET /task/{task_id}.
type Task struct {
	ID      string         `json:"id"`
	Status  TaskStatus     `json:"status"`
	Result  map[string]any `json:"result,omitempty"`
	Command *TaskCommand   `json:"command,omitempty"`
}

// FileStat contains normalized file metadata returned by POST /filesystem/stat/{resource_id}.
type FileStat struct {
	Path       string         `json:"path,omitempty"`
	Size       int64          `json:"size"`
	Mode       string         `json:"mode,omitempty"`
	UID        int            `json:"uid,omitempty"`
	GID        int            `json:"gid,omitempty"`
	Owner      string         `json:"owner,omitempty"`
	Group      string         `json:"group,omitempty"`
	ModTime    float64        `json:"mtime,omitempty"`
	AccessTime float64        `json:"atime,omitempty"`
	ChangeTime float64        `json:"ctime,omitempty"`
	Type       string         `json:"type,omitempty"`
	IsDir      bool           `json:"is_dir,omitempty"`
	Raw        map[string]any `json:"raw,omitempty"`
}

// Problem represents an RFC 9457 Problem Details object returned by IRI v2 on error.
type Problem struct {
	Type     string `json:"type,omitempty"`
	Status   int    `json:"status,omitempty"`
	Title    string `json:"title,omitempty"`
	Detail   string `json:"detail,omitempty"`
	Instance string `json:"instance,omitempty"`
}

// APIError represents a non-2xx HTTP response from the IRI API.
type APIError struct {
	Method     string
	URL        string
	StatusCode int
	Status     string
	Problem    *Problem
	Body       string
}

func (e *APIError) Error() string {
	if e == nil {
		return ""
	}
	statusCode := e.StatusCode
	if e.Problem != nil {
		if e.Problem.Status > 0 && statusCode == 0 {
			statusCode = e.Problem.Status
		}
		title := strings.TrimSpace(e.Problem.Title)
		detail := strings.TrimSpace(e.Problem.Detail)
		switch {
		case title != "" && detail != "" && !strings.EqualFold(title, detail):
			return fmt.Sprintf("IRI API %s %s returned %d (%s): %s", e.Method, e.URL, statusCode, title, detail)
		case detail != "":
			return fmt.Sprintf("IRI API %s %s returned %d: %s", e.Method, e.URL, statusCode, detail)
		case title != "":
			return fmt.Sprintf("IRI API %s %s returned %d: %s", e.Method, e.URL, statusCode, title)
		}
	}
	statusText := strings.TrimSpace(e.Status)
	if statusText == "" && statusCode > 0 {
		statusText = fmt.Sprintf("%d", statusCode)
	}
	if body := strings.TrimSpace(e.Body); body != "" {
		return fmt.Sprintf("IRI API %s %s returned %s: %s", e.Method, e.URL, statusText, body)
	}
	return fmt.Sprintf("IRI API %s %s returned %s", e.Method, e.URL, statusText)
}

// IsStatus reports whether err is an *APIError matching any of the given HTTP status codes.
func IsStatus(err error, codes ...int) bool {
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr == nil {
		return false
	}
	for _, code := range codes {
		if apiErr.StatusCode == code {
			return true
		}
	}
	return false
}
