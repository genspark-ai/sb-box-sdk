package sbbox

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"
)

// Regions is the answer of GET /regions.
type Regions struct {
	Regions []string `json:"regions"`
	Default string   `json:"default"`
}

// Limits is the answer of GET /limits.
type Limits struct {
	Plan         string `json:"plan"`
	PlanRequired bool   `json:"planRequired"`
	Limits       struct {
		MaxConcurrentSandboxes int `json:"maxConcurrentSandboxes"`
		MaxCPU                 int `json:"maxCpu"`
		MaxMemoryMB            int `json:"maxMemoryMB"`
		MaxDiskGB              int `json:"maxDiskGB"`
		MaxConcurrentBuilds    int `json:"maxConcurrentBuilds"`
	} `json:"limits"`
	Usage struct {
		RunningSandboxes  int `json:"runningSandboxes"`
		BuildingTemplates int `json:"buildingTemplates"`
	} `json:"usage"`
}

// UsageTotals is one bucket of usage counters.
type UsageTotals struct {
	RunSec     float64 `json:"runSec"`
	CPUCoreSec float64 `json:"cpuCoreSec"`
	MemGBSec   float64 `json:"memGBSec"`
	DiskGBSec  float64 `json:"diskGBSec"`
	Credits    float64 `json:"credits"`
}

// usageDaily uses snake_case on the wire.
type usageDailyTotals struct {
	RunSec     float64 `json:"run_sec"`
	CPUCoreSec float64 `json:"cpu_core_sec"`
	MemGBSec   float64 `json:"mem_gb_sec"`
	DiskGBSec  float64 `json:"disk_gb_sec"`
	Credits    float64 `json:"credits"`
}

// UsageDay is one day's usage (Day is YYYYMMDD).
type UsageDay struct {
	Day    string
	Direct UsageTotals
}

func (d *UsageDay) UnmarshalJSON(b []byte) error {
	var w struct {
		Day    string           `json:"day"`
		Direct usageDailyTotals `json:"direct"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	d.Day = w.Day
	d.Direct = UsageTotals(w.Direct)
	return nil
}

// Usage is the answer of GET /usage. Raw keeps the full body for fields the
// SDK does not model (rate card details, extra buckets).
type Usage struct {
	Days     int             `json:"days"`
	From     string          `json:"from"`
	To       string          `json:"to"`
	RateCard json.RawMessage `json:"rateCard"`
	Direct   UsageTotals     `json:"direct"`
	Daily    []UsageDay      `json:"daily"`
	Raw      json.RawMessage `json:"-"`
}

// Template is a template record.
type Template struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Namespace   string `json:"namespace"`
	BaseImage   string `json:"base_image"`
	Status      string `json:"status"`
	BuildError  string `json:"buildError,omitempty"`
	Region      string `json:"region"`
	IsOwner     bool   `json:"is_owner"`
	CanCreate   bool   `json:"can_create"`
	CPUCount    int    `json:"cpuCount,omitempty"`
	MemoryMB    int    `json:"memoryMB,omitempty"`
	DiskSizeGB  int    `json:"diskSizeGB,omitempty"`
	StartCmd    string `json:"startCmd,omitempty"`
	ReadyCmd    string `json:"readyCmd,omitempty"`
	CreatedAt   string `json:"created_at"`
	UpdatedAt   string `json:"updated_at"`
}

// TemplateBuildRequest is the body of POST /templates/build.
type TemplateBuildRequest struct {
	Name        string   `json:"name,omitempty"`
	Image       string   `json:"image,omitempty"`
	Dockerfile  string   `json:"dockerfile,omitempty"`
	CPUCount    int      `json:"cpuCount,omitempty"`
	MemoryMB    int      `json:"memoryMB,omitempty"`
	DiskSizeGB  int      `json:"diskSizeGB,omitempty"`
	StartCmd    string   `json:"startCmd,omitempty"`
	ReadyCmd    string   `json:"readyCmd,omitempty"`
	Region      string   `json:"region,omitempty"`
	LogPaths    []string `json:"logPaths,omitempty"`
	Description string   `json:"description,omitempty"`
}

// TemplateBuild is the answer of POST /templates/build.
type TemplateBuild struct {
	TemplateID string `json:"templateId"`
	Status     string `json:"status"`
	Region     string `json:"region"`
	Owner      string `json:"owner"`
}

// Grant is a template / sandbox access grant.
type Grant struct {
	TemplateID string `json:"template_id,omitempty"`
	SandboxID  string `json:"sandbox_id,omitempty"`
	GranteeID  string `json:"grantee_id"`
	Permission string `json:"permission"`
	GrantedAt  string `json:"granted_at"`
	ExpiresAt  string `json:"expires_at,omitempty"`
}

// GrantOptions are the optional fields of a grant.
type GrantOptions struct {
	Perm      string // "read" (default) or "write"
	ExpiresAt string
	Reason    string
}

// Network is the create-time network policy.
type Network struct {
	AllowInternetAccess *bool    `json:"allowInternetAccess,omitempty"`
	AllowOut            []string `json:"allowOut,omitempty"`
	DenyOut             []string `json:"denyOut,omitempty"`
	AllowPublicTraffic  *bool    `json:"allowPublicTraffic,omitempty"`
	MaskRequestHost     *bool    `json:"maskRequestHost,omitempty"`
}

// CreateOptions are the inputs of POST /sandboxes. Template is a template
// name ("base" = the newest public base); TemplateID wins when both are set.
type CreateOptions struct {
	Template   string
	TemplateID string
	// Region is where a template name is looked up ("" = the default region).
	Region string
	// Timeout in seconds; 0 = no deadline. For a lifetime with a fraction
	// pass the WithLifetime option to Create.
	Timeout int
	// OnTimeout is "freeze" (default) or "kill".
	OnTimeout string
	Metadata  map[string]string
	EnvVars   map[string]string
	Network   *Network
	// RequestTimeout is how long the create call itself may take
	// (0 = 120 s). The context deadline applies as well. A WithRequestTimeout
	// option of the call wins over it.
	RequestTimeout time.Duration
}

// CallOption tunes one call. The calls that take them accept all of them; an
// option that has no meaning for a call (WithLifetime on Exec, WithWaitOnBusy
// on Resume) is ignored there.
//
//   - WithRequestTimeout — how long each request of the call may take.
//   - WithWaitOnBusy(false) — Clone / Reset / Migrate: no wait on 503.
//   - WithExtraBody / WithExtraQuery — fields and parameters the SDK does not
//     model yet.
//   - WithLifetime — a lifetime with a fraction, on SetTimeout / Resume /
//     Rollback / Create.
type CallOption func(*callConfig)

type callConfig struct {
	requestTimeout time.Duration
	noWaitOnBusy   bool
	extraBody      map[string]any
	extraQuery     map[string]any
	lifetime       *float64
}

// WithRequestTimeout sets how long each request of the call may take, in
// place of the call's default: 120 s for Create, Freeze (the request, not the
// wait for "frozen"), Resume, Rollback, Clone, Reset, Migrate, GrowDisk,
// Commands.Start, Pty.Open and Templates.Build; the command's Timeout + 30 s for Exec, ExecStream and
// RunCode; the client's WithTimeout for the others. It is never sent to the
// server: a command's own Timeout is unchanged, and a request budget shorter
// than it simply ends the request first (for Exec / ExecStream / RunCode, a
// *ResultUnknownError). The context deadline applies as well, and connecting
// keeps its own bound (WithConnectTimeout). d <= 0 keeps the default.
func WithRequestTimeout(d time.Duration) CallOption {
	return func(c *callConfig) { c.requestTimeout = d }
}

// WithWaitOnBusy(false) turns off the wait of Clone, Reset and Migrate on a
// 503 + Retry-After: the first 503 is returned at once as a *ServerError with
// RetryAfter set, after exactly one request. The default (true) repeats the
// request until it is answered or the context ends.
func WithWaitOnBusy(wait bool) CallOption {
	return func(c *callConfig) { c.noWaitOnBusy = !wait }
}

// WithExtraBody adds top-level fields to the JSON body of the call, for what
// the SDK does not model yet. The merge is shallow and the caller's key wins
// over one the SDK sets (the whole value: nested objects are replaced, not
// merged); nothing is validated or renamed, and a nil value is sent as JSON
// null. A call that sends no body (Freeze, Reset) still sends none when fields
// is empty. Several WithExtraBody add up; the later one wins on a shared key.
func WithExtraBody(fields map[string]any) CallOption {
	return func(c *callConfig) {
		for k, v := range fields {
			if c.extraBody == nil {
				c.extraBody = map[string]any{}
			}
			c.extraBody[k] = v
		}
	}
}

// WithExtraQuery adds query parameters to the call. Values are scalars
// rendered as text (booleans as true / false); a nil value leaves the
// parameter out. The caller's key wins over one the SDK sets (such as "state"
// on a listing).
func WithExtraQuery(params map[string]any) CallOption {
	return func(c *callConfig) {
		for k, v := range params {
			if c.extraQuery == nil {
				c.extraQuery = map[string]any{}
			}
			c.extraQuery[k] = v
		}
	}
}

// WithLifetime sets the sandbox lifetime of SetTimeout, Resume, Rollback and
// Create in seconds, in place of their int argument (CreateOptions.Timeout),
// and is sent as given, fraction included: WithLifetime(1.5) sends 1.5,
// WithLifetime(300) sends 300, WithLifetime(0) sends 0. NaN and infinities
// are refused before anything is sent.
func WithLifetime(seconds float64) CallOption {
	return func(c *callConfig) { c.lifetime = &seconds }
}

const bootTimeout = 120 * time.Second

func bootTimeoutFor(d time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return bootTimeout
}

func newCallConfig(opts []CallOption) *callConfig {
	cfg := &callConfig{}
	for _, o := range opts {
		if o != nil {
			o(cfg)
		}
	}
	return cfg
}

// apply puts the options of the call on its request: the budget, the extra
// body fields and query parameters, and whether a 503 is waited out.
func (cfg *callConfig) apply(spec *requestSpec) error {
	if cfg.requestTimeout > 0 {
		spec.timeout = cfg.requestTimeout
	}
	body, err := mergeBody(spec.json, cfg.extraBody)
	if err != nil {
		return err
	}
	spec.json = body
	spec.query = mergeQuery(spec.query, cfg.extraQuery)
	if cfg.noWaitOnBusy {
		spec.honourRetryAfter = false
	}
	return nil
}

// setLifetime writes the "timeout" (a sandbox lifetime, seconds) of a body:
// the WithLifetime value when there is one, else n — when it is positive, or
// whatever it is with always.
func (cfg *callConfig) setLifetime(body map[string]any, n int, always bool) error {
	if cfg.lifetime != nil {
		f := *cfg.lifetime
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return errors.New("sbbox: WithLifetime: a lifetime must be a finite number of seconds")
		}
		body["timeout"] = f
		return nil
	}
	if always || n > 0 {
		body["timeout"] = n
	}
	return nil
}

// Page is a listing with its envelope: the rows, HasMore (the answer's
// "hasMore"; false when the answer has none) and Raw, the answer exactly as
// received — the whole object, or the array when the server answers a bare
// one.
type Page[T any] struct {
	Items   []T
	HasMore bool
	Raw     json.RawMessage
}

// decodePage reads a listing answer: an object holding the rows under key
// (and maybe "hasMore"), or a bare array of rows.
func decodePage[T any](raw json.RawMessage, key string) (*Page[T], error) {
	page := &Page[T]{Raw: append(json.RawMessage(nil), raw...)}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return page, nil
	}
	if trimmed[0] == '[' {
		return page, decode(trimmed, &page.Items)
	}
	var env map[string]json.RawMessage
	if err := decode(trimmed, &env); err != nil {
		return nil, err
	}
	if rows, ok := env[key]; ok {
		if err := decode(rows, &page.Items); err != nil {
			return nil, err
		}
	}
	if more, ok := env["hasMore"]; ok {
		_ = json.Unmarshal(more, &page.HasMore)
	}
	return page, nil
}

// GrowDiskOptions are the optional inputs of GrowDisk.
type GrowDiskOptions struct {
	// Apply is "now" (default) or "later": "later" only records the size, it
	// takes effect on the next resume or reset.
	Apply string
}

// ResourceUpdate is the answer of GrowDisk. Applied says what took effect
// ("diskSizeGB": "host+guest", "host" or "recorded"), Pending what is still
// to come ("guest-resize" or "next-resume"; empty when done). Sandbox is the
// updated record.
type ResourceUpdate struct {
	Applied map[string]any
	Pending map[string]any
	Sandbox *SandboxInfo
	Raw     json.RawMessage
}

// Done reports whether nothing is pending.
func (r *ResourceUpdate) Done() bool { return len(r.Pending) == 0 }

// MigrateOptions name the target of Migrate: exactly one of TemplateID and
// Template (a template name).
type MigrateOptions struct {
	TemplateID string
	Template   string
	// RequestTimeout is how long each request of the call may take
	// (0 = 120 s). The context deadline applies as well. A WithRequestTimeout
	// option of the call wins over it.
	RequestTimeout time.Duration
}

// Migration is the answer of Migrate: the templates involved and Changed, the
// list of what differed between them. An empty list means nothing differed
// and the sandbox was not restarted. Sandbox is the updated record.
type Migration struct {
	FromTemplateID string
	ToTemplateID   string
	Changed        []string
	Sandbox        *SandboxInfo
	Raw            json.RawMessage
}

// SandboxVersion is one save point of a sandbox.
type SandboxVersion struct {
	Version  int    `json:"version"`
	FrozenAt string `json:"frozenAt"`
	Label    string `json:"label"`
}

// SandboxInfo is a sandbox record.
type SandboxInfo struct {
	ID                 string            `json:"id"`
	TemplateID         string            `json:"templateId"`
	State              string            `json:"state"`
	Region             string            `json:"region"`
	PortURL            string            `json:"portUrl"`
	Domain             string            `json:"domain"`
	CreatedAt          string            `json:"createdAt"`
	StartedAt          string            `json:"startedAt"`
	FrozenAt           string            `json:"frozenAt,omitempty"`
	TimeoutAt          string            `json:"timeoutAt,omitempty"`
	CPUCount           int               `json:"cpuCount"`
	MemoryMB           int               `json:"memoryMB"`
	DiskSizeGB         int               `json:"diskSizeGB"`
	IdleTimeout        int               `json:"idleTimeout"`
	Versions           []SandboxVersion  `json:"versions,omitempty"`
	Metadata           map[string]string `json:"metadata,omitempty"`
	TrafficAccessToken string            `json:"trafficAccessToken,omitempty"`
	IsOwner            bool              `json:"is_owner,omitempty"`
	HasWrite           bool              `json:"has_write,omitempty"`
}

func (s *SandboxInfo) UnmarshalJSON(b []byte) error {
	type alias SandboxInfo
	var a alias
	if err := json.Unmarshal(b, &a); err != nil {
		// Metadata values may be non-strings on legacy records; retry loosely.
		var loose struct {
			alias
			Metadata map[string]any `json:"metadata"`
		}
		if err2 := json.Unmarshal(b, &loose); err2 != nil {
			return err
		}
		a = loose.alias
		a.Metadata = map[string]string{}
		for k, v := range loose.Metadata {
			if str, ok := v.(string); ok {
				a.Metadata[k] = str
			} else {
				raw, _ := json.Marshal(v)
				a.Metadata[k] = string(raw)
			}
		}
	}
	// Legacy snake_case aliases on shared / compact rows.
	var alt struct {
		TemplateID string `json:"template_id"`
		CreatedAt  string `json:"created_at"`
	}
	_ = json.Unmarshal(b, &alt)
	if a.TemplateID == "" {
		a.TemplateID = alt.TemplateID
	}
	if a.CreatedAt == "" {
		a.CreatedAt = alt.CreatedAt
	}
	*s = SandboxInfo(a)
	return nil
}

// PortURLFor substitutes the literal {port} placeholder of PortURL.
func (s *SandboxInfo) PortURLFor(port int) string {
	return strings.ReplaceAll(s.PortURL, "{port}", strconv.Itoa(port))
}

// SandboxSummary is a compact row of GET /sandboxes.
type SandboxSummary struct {
	ID         string `json:"id"`
	TemplateID string `json:"template_id"`
	State      string `json:"state"`
	Region     string `json:"region"`
	PortURL    string `json:"portUrl"`
	Domain     string `json:"domain"`
	CreatedAt  string `json:"created_at"`
	UpdatedAt  string `json:"updated_at"`
}

// PortURLFor substitutes the literal {port} placeholder of PortURL.
func (s *SandboxSummary) PortURLFor(port int) string {
	return strings.ReplaceAll(s.PortURL, "{port}", strconv.Itoa(port))
}

// Metric is one sample of GET /sandboxes/{id}/metrics.
type Metric struct {
	Timestamp     string  `json:"timestamp"`
	TimestampUnix int64   `json:"timestampUnix"`
	CPUCount      int     `json:"cpuCount"`
	CPUUsedPct    float64 `json:"cpuUsedPct"`
	MemUsed       int64   `json:"memUsed"`
	MemTotal      int64   `json:"memTotal"`
	MemCache      int64   `json:"memCache"`
	DiskUsed      int64   `json:"diskUsed"`
	DiskTotal     int64   `json:"diskTotal"`
}

// ExecOptions are the inputs of exec / sse/exec.
type ExecOptions struct {
	Cwd     string
	Env     map[string]string
	User    string
	Timeout int // seconds, default 60, max 600
	// OnStdout / OnStderr, when either is set, make Exec stream the output:
	// each is called with the chunks as they arrive (from the calling
	// goroutine) and the returned CommandResult still carries the whole
	// output. ExecStream ignores them.
	OnStdout func(string)
	OnStderr func(string)
}

// ResultOptions are the optional inputs of BackgroundCommand.Result.
type ResultOptions struct {
	// OnStdout / OnStderr are called with each chunk as it arrives.
	OnStdout func(string)
	OnStderr func(string)
	// FromSeq re-attaches after this sequence id. 0 sends no position (the
	// server's default); set FromStart to ask for the first event on.
	FromSeq int64
	// FromStart asks for the stream from its first event (from_seq=0). It is
	// what FromSeq cannot say, its zero value meaning "no position"; FromSeq
	// wins when it is positive.
	FromStart bool
}

// WriteOptions are the optional inputs of Files.WriteStream.
type WriteOptions struct {
	// User owns the file ("" = the sandbox default user).
	User string
	// Size is the number of bytes the reader will yield. 0 = detect it
	// (*os.File, *bytes.Reader, *bytes.Buffer, *strings.Reader and anything
	// else with Len() int); when it stays unknown the body is sent with
	// chunked transfer encoding and the stored count is not checked.
	Size int64
	// Timeout bounds the transfer (0 = 10 minutes).
	Timeout time.Duration
}

// ReadOptions are the optional inputs of Files.ReadStream and Files.Download.
type ReadOptions struct {
	// User reads as this user ("" = the sandbox default user).
	User string
	// Timeout bounds the transfer (0 = 10 minutes).
	Timeout time.Duration
}

// FileWrite is one file of Files.WriteMany. Data is a []byte, a string or an
// io.Reader; Size and User are as in WriteOptions (User "" = the batch's).
type FileWrite struct {
	Path string
	Data any
	Size int64
	User string
}

// WriteManyOptions are the optional inputs of Files.WriteMany.
type WriteManyOptions struct {
	// User owns the files that name none.
	User string
	// Concurrency is the number of writes in flight at once (default 4).
	Concurrency int
}

// CommandResult is the answer of exec. A non-zero ExitCode is data, not an error.
type CommandResult struct {
	Stdout   string `json:"stdout"`
	Stderr   string `json:"stderr"`
	ExitCode int    `json:"exitCode"`
}

// ExecEvent is one event of a streamed command.
//
// ExecStream yields "stdout" / "stderr" then "exit" (or "error"). A background
// command's Connect yields "stdout" / "stderr" (with Seq), "gap" when the server
// evicted unread output (Data says so), "error", and ends with "done" instead
// of "exit".
type ExecEvent struct {
	// Kind is "stdout", "stderr", "exit", "error", "gap" or "done".
	Kind     string
	Data     string
	ExitCode int
	ExecID   string
	Stage    string
	// Seq is the server sequence id of an output chunk (Connect only); pass it
	// to ConnectFrom to re-attach without replay.
	Seq int64
}

// RunCodeOptions are the inputs of run-code.
type RunCodeOptions struct {
	Language  string // default "python"
	ContextID string
	Env       map[string]string
	Timeout   int    // seconds, default 60, max 540
	Images    string // "base64" (default) or "omit"
}

// CodeError is the interpreter-level error of a run-code call.
type CodeError struct {
	Name      string `json:"name"`
	Value     string `json:"value"`
	Traceback string `json:"traceback"`
}

// CodeResult is the answer of run-code. Results holds the raw MIME bundles.
type CodeResult struct {
	Stdout         string            `json:"stdout"`
	Stderr         string            `json:"stderr"`
	ExecutionCount int               `json:"executionCount"`
	Complete       bool              `json:"complete"`
	Error          *CodeError        `json:"error"`
	Results        []json.RawMessage `json:"results"`
}

// StartOptions are the inputs of commands/start and pty.
type StartOptions struct {
	Cwd  string
	Env  map[string]string
	User string
}

// ProcessInfo is one row of GET /sandboxes/{id}/commands.
type ProcessInfo struct {
	ExecID    string `json:"execId"`
	PID       int    `json:"pid"`
	SandboxID string `json:"sandboxId"`
}

// FileEntry is one row of files/list.
type FileEntry struct {
	Name  string `json:"name"`
	Path  string `json:"path"`
	IsDir bool   `json:"isDir"`
	Size  int64  `json:"size"`
}

// PtyOptions are the inputs of POST /sandboxes/{id}/pty.
type PtyOptions struct {
	Command []string // default ["/bin/bash"]
	Rows    int      // default 24
	Cols    int      // default 80
	Cwd     string
	Env     map[string]string
}

// PtyEvent is one event of a connected PTY: Data, or Exit with ExitCode.
type PtyEvent struct {
	Data     string
	Exit     bool
	ExitCode int
	Reason   string
	Error    string
}
