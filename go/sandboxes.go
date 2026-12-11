package sbbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// SandboxesService covers /sandboxes.
type SandboxesService struct{ c *Client }

func sbPath(id string, rest ...string) string {
	return "/sandboxes/" + url.PathEscape(id) + strings.Join(rest, "")
}

func (s *SandboxesService) handle(info *SandboxInfo) *Sandbox {
	sb := &Sandbox{c: s.c, SandboxInfo: *info}
	sb.Commands = &Commands{sb: sb}
	sb.Files = &Files{sb: sb}
	sb.Pty = &Pty{sb: sb}
	return sb
}

// Ref returns a handle for the sandbox id without sending a request: the
// handle Get returns, with only its ID. Every other field of the record is
// its zero value (State is "", PortURL(port) returns "") until Refresh or a
// lifecycle call whose answer is the record (Freeze, Resume, Rollback, Reset,
// GrowDisk, Migrate) fills it in; nothing else fetches it. The whole
// per-sandbox surface works on it at once: Exec, ExecStream, RunCode, Files,
// Commands, Pty, the lifecycle calls, Metrics, Kill.
//
// The id is not checked: an unknown or killed sandbox shows as a
// *NotFoundError on the first call that reaches the API. An empty id is
// refused client-side: every call on such a handle fails before anything is
// sent.
func (s *SandboxesService) Ref(id string) *Sandbox {
	return s.handle(&SandboxInfo{ID: id})
}

// Create starts a sandbox and returns a handle bound to this client.
func (s *SandboxesService) Create(ctx context.Context, opts CreateOptions, callOpts ...CallOption) (*Sandbox, error) {
	if err := validateMetadata(opts.Metadata); err != nil {
		return nil, err
	}
	cfg := newCallConfig(callOpts)
	body := map[string]any{}
	switch {
	case opts.TemplateID != "":
		body["templateId"] = opts.TemplateID
	case opts.Template != "":
		body["templateName"] = opts.Template
	default:
		body["templateName"] = "base"
	}
	if opts.Region != "" {
		body["region"] = opts.Region
	}
	if err := cfg.setLifetime(body, opts.Timeout, false); err != nil {
		return nil, err
	}
	if opts.OnTimeout != "" {
		body["lifecycle"] = map[string]string{"onTimeout": opts.OnTimeout}
	}
	if len(opts.Metadata) > 0 {
		body["metadata"] = opts.Metadata
	}
	if len(opts.EnvVars) > 0 {
		body["envVars"] = opts.EnvVars
	}
	if opts.Network != nil {
		body["network"] = opts.Network
	}
	var info SandboxInfo
	if err := s.c.call(ctx, &requestSpec{method: http.MethodPost, path: "/sandboxes", json: body, timeout: bootTimeoutFor(opts.RequestTimeout)}, cfg, &info); err != nil {
		return nil, err
	}
	return s.handle(&info), nil
}

// List returns compact rows, optionally filtered by state(s)
// (starting, running, freezing, frozen, exited, failed, unknown, all).
func (s *SandboxesService) List(ctx context.Context, states ...string) ([]SandboxSummary, error) {
	q := url.Values{}
	if len(states) > 0 {
		q.Set("state", strings.Join(states, ","))
	}
	var out struct {
		Sandboxes []SandboxSummary `json:"sandboxes"`
	}
	err := s.c.doJSON(ctx, &requestSpec{method: http.MethodGet, path: "/sandboxes", query: q, retry: true}, &out)
	return out.Sandboxes, err
}

// ListPage is List with the envelope of the answer: Items are the rows,
// HasMore the answer's "hasMore", Raw the answer as received. states may be
// nil. WithExtraQuery adds query parameters (a key of the caller's wins over
// "state").
func (s *SandboxesService) ListPage(ctx context.Context, states []string, opts ...CallOption) (*Page[SandboxSummary], error) {
	q := url.Values{}
	if len(states) > 0 {
		q.Set("state", strings.Join(states, ","))
	}
	var raw json.RawMessage
	if err := s.c.call(ctx, &requestSpec{method: http.MethodGet, path: "/sandboxes", query: q, retry: true}, newCallConfig(opts), &raw); err != nil {
		return nil, err
	}
	return decodePage[SandboxSummary](raw, "sandboxes")
}

// Shared returns sandboxes shared with the caller.
func (s *SandboxesService) Shared(ctx context.Context) ([]SandboxInfo, error) {
	var out []SandboxInfo
	err := s.c.doJSON(ctx, &requestSpec{method: http.MethodGet, path: "/sandboxes/shared", retry: true}, &out)
	return out, err
}

// Get returns a handle for an existing sandbox.
func (s *SandboxesService) Get(ctx context.Context, id string) (*Sandbox, error) {
	var info SandboxInfo
	if err := s.c.doJSON(ctx, &requestSpec{method: http.MethodGet, path: sbPath(id), retry: true}, &info); err != nil {
		return nil, err
	}
	return s.handle(&info), nil
}

// Connect is an alias of Get.
func (s *SandboxesService) Connect(ctx context.Context, id string) (*Sandbox, error) {
	return s.Get(ctx, id)
}

// Kill deletes a sandbox. Later calls on the id answer not found.
func (s *SandboxesService) Kill(ctx context.Context, id string) error {
	return s.c.doJSON(ctx, &requestSpec{method: http.MethodDelete, path: sbPath(id), retry: true}, nil)
}

// Freeze snapshots a sandbox. With wait, a 202 "freezing" answer is polled
// until the sandbox is frozen (2 s interval, 90 s cap). An "already frozen"
// answer, which is not the record, is followed by one read of it.
// WithRequestTimeout bounds the freeze request itself (default 120 s), not
// the wait.
func (s *SandboxesService) Freeze(ctx context.Context, id string, wait bool, opts ...CallOption) (*SandboxInfo, error) {
	info, _, err := s.freeze(ctx, id, wait, opts)
	return info, err
}

// freeze is Freeze; whole reports whether the returned info is the sandbox's
// record (as opposed to an id and a state).
func (s *SandboxesService) freeze(ctx context.Context, id string, wait bool, opts []CallOption) (info *SandboxInfo, whole bool, err error) {
	spec := &requestSpec{method: http.MethodPost, path: sbPath(id, "/freeze"), retry: true, timeout: bootTimeout}
	if err := newCallConfig(opts).apply(spec); err != nil {
		return nil, false, err
	}
	resp, err := s.c.do(ctx, spec)
	if err != nil {
		return nil, false, err
	}
	var got SandboxInfo
	if err := readJSON(resp, &got); err != nil {
		return nil, false, err
	}
	if resp.StatusCode != http.StatusAccepted {
		if got.ID != "" {
			return &got, true, nil
		}
		if got.State == "frozen" {
			// "already frozen": the answer is not the record.
			cur, err := s.Get(ctx, id)
			if err != nil {
				return nil, false, err
			}
			return &cur.SandboxInfo, true, nil
		}
	}
	if resp.StatusCode != http.StatusAccepted || !wait {
		if got.ID == "" {
			got.ID = id
		}
		return &got, false, nil
	}
	deadline := time.Now().Add(freezeWaitCap)
	for {
		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-time.After(freezePollInterval):
		}
		cur, err := s.Get(ctx, id)
		if err != nil {
			return nil, false, err
		}
		switch cur.State {
		case "frozen":
			return &cur.SandboxInfo, true, nil
		case "freezing", "running":
			// running can still show up right after a 202: the freeze is
			// queued or the read lags the write.
		default:
			return nil, false, &ConflictError{&APIError{Status: 409, Message: fmt.Sprintf("freeze of %s ended in state %q", id, cur.State), Fields: map[string]any{"state": cur.State}}}
		}
		if time.Now().After(deadline) {
			return nil, false, fmt.Errorf("sbbox: freeze of %s still in progress after %s", id, freezeWaitCap)
		}
	}
}

// Freeze wait pacing; variables so tests can shorten them.
var (
	freezePollInterval = 2 * time.Second
	freezeWaitCap      = 90 * time.Second
)

// Resume brings a frozen sandbox back. timeout (seconds) 0 = unchanged; it is
// the sandbox's new lifetime (WithLifetime for one with a fraction),
// WithRequestTimeout is how long the call may take.
func (s *SandboxesService) Resume(ctx context.Context, id string, timeout int, opts ...CallOption) (*SandboxInfo, error) {
	cfg := newCallConfig(opts)
	body := map[string]any{}
	var info SandboxInfo
	if err := cfg.setLifetime(body, timeout, false); err != nil {
		return &info, err
	}
	err := s.c.call(ctx, &requestSpec{method: http.MethodPost, path: sbPath(id, "/resume"), json: body, retry: true, timeout: bootTimeout}, cfg, &info)
	return &info, err
}

// Rollback restores a save point (version 0 = newest). timeout (seconds) is
// the sandbox's new lifetime, 0 = unchanged (WithLifetime for one with a
// fraction).
func (s *SandboxesService) Rollback(ctx context.Context, id string, version, timeout int, opts ...CallOption) (*SandboxInfo, error) {
	cfg := newCallConfig(opts)
	body := map[string]any{"version": version}
	var info SandboxInfo
	if version < 0 {
		return &info, fmt.Errorf("sbbox: Rollback: version must be 0 (the newest save point) or the number of an earlier one, got %d", version)
	}
	if err := cfg.setLifetime(body, timeout, false); err != nil {
		return &info, err
	}
	err := s.c.call(ctx, &requestSpec{method: http.MethodPost, path: sbPath(id, "/rollback"), json: body, timeout: bootTimeout}, cfg, &info)
	return &info, err
}

// Clone creates a new sandbox from a save point; 503 + Retry-After while the
// clone is still starting is retried until ctx ends, unless the call says
// WithWaitOnBusy(false) or the client was built with WithRetries(0).
func (s *SandboxesService) Clone(ctx context.Context, id string, version int, metadata map[string]string, opts ...CallOption) (*Sandbox, error) {
	if err := validateMetadata(metadata); err != nil {
		return nil, err
	}
	body := map[string]any{"version": version}
	if len(metadata) > 0 {
		body["metadata"] = metadata
	}
	var info SandboxInfo
	if err := s.c.call(ctx, &requestSpec{method: http.MethodPost, path: sbPath(id, "/clone"), json: body, honourRetryAfter: true, timeout: bootTimeout}, newCallConfig(opts), &info); err != nil {
		return nil, err
	}
	return s.handle(&info), nil
}

// SetTimeout sets the lifetime deadline in seconds from now (0 clears it).
// WithLifetime gives a lifetime with a fraction in place of seconds.
func (s *SandboxesService) SetTimeout(ctx context.Context, id string, seconds int, opts ...CallOption) error {
	cfg := newCallConfig(opts)
	body := map[string]any{}
	if err := cfg.setLifetime(body, seconds, true); err != nil {
		return err
	}
	return s.c.call(ctx, &requestSpec{method: http.MethodPost, path: sbPath(id, "/timeout"), json: body, retry: true}, cfg, nil)
}

// Reset reboots the sandbox from its disk. 503 + Retry-After (storage busy)
// is retried until ctx ends, unless the call says WithWaitOnBusy(false) or the
// client was built with WithRetries(0).
func (s *SandboxesService) Reset(ctx context.Context, id string, opts ...CallOption) (*SandboxInfo, error) {
	var info SandboxInfo
	err := s.c.call(ctx, &requestSpec{method: http.MethodPost, path: sbPath(id, "/reset"), honourRetryAfter: true, timeout: bootTimeout}, newCallConfig(opts), &info)
	return &info, err
}

// GrowDisk grows the disk to diskSizeGB (grow only; online on a running
// sandbox). The answer says how far it got: Applied / Pending.
func (s *SandboxesService) GrowDisk(ctx context.Context, id string, diskSizeGB int, opts *GrowDiskOptions, callOpts ...CallOption) (*ResourceUpdate, error) {
	if diskSizeGB <= 0 {
		return nil, fmt.Errorf("sbbox: GrowDisk: diskSizeGB must be a positive number of GB, got %d", diskSizeGB)
	}
	body := map[string]any{"diskSizeGB": diskSizeGB}
	if opts != nil && opts.Apply != "" {
		if opts.Apply != "now" && opts.Apply != "later" {
			return nil, fmt.Errorf("sbbox: GrowDisk: Apply must be \"now\" or \"later\", got %q", opts.Apply)
		}
		body["apply"] = opts.Apply
	}
	var raw json.RawMessage
	if err := s.c.call(ctx, &requestSpec{method: http.MethodPatch, path: sbPath(id, "/resources"), json: body, timeout: bootTimeout}, newCallConfig(callOpts), &raw); err != nil {
		return nil, err
	}
	var w struct {
		Sandbox *SandboxInfo   `json:"sandbox"`
		Applied map[string]any `json:"applied"`
		Pending map[string]any `json:"pending"`
	}
	if err := decode(raw, &w); err != nil {
		return nil, err
	}
	out := &ResourceUpdate{Applied: w.Applied, Pending: w.Pending, Sandbox: w.Sandbox, Raw: append([]byte(nil), raw...)}
	if out.Applied == nil {
		out.Applied = map[string]any{}
	}
	if out.Pending == nil {
		out.Pending = map[string]any{}
	}
	return out, nil
}

// Migrate moves the sandbox onto another template, keeping its disk. It is a
// cold boot, like Reset: processes are killed and memory is discarded. 503 +
// Retry-After (the sandbox is busy) is retried until ctx ends, unless the call
// says WithWaitOnBusy(false) or the client was built with WithRetries(0).
// Migration lists what changed; an empty list means nothing differed and
// nothing was restarted.
func (s *SandboxesService) Migrate(ctx context.Context, id string, opts MigrateOptions, callOpts ...CallOption) (*Migration, error) {
	if (opts.TemplateID == "") == (opts.Template == "") {
		return nil, errors.New("sbbox: Migrate: set exactly one of MigrateOptions.TemplateID and MigrateOptions.Template (a name)")
	}
	body := map[string]string{}
	if opts.TemplateID != "" {
		body["templateId"] = opts.TemplateID
	} else {
		body["templateName"] = opts.Template
	}
	var raw json.RawMessage
	if err := s.c.call(ctx, &requestSpec{method: http.MethodPost, path: sbPath(id, "/migrate"), json: body, honourRetryAfter: true, timeout: bootTimeoutFor(opts.RequestTimeout)}, newCallConfig(callOpts), &raw); err != nil {
		return nil, err
	}
	var w struct {
		Sandbox   *SandboxInfo `json:"sandbox"`
		Migration struct {
			From    string   `json:"fromTemplateId"`
			To      string   `json:"toTemplateId"`
			Changed []string `json:"changed"`
		} `json:"migration"`
	}
	if err := decode(raw, &w); err != nil {
		return nil, err
	}
	return &Migration{FromTemplateID: w.Migration.From, ToTemplateID: w.Migration.To, Changed: w.Migration.Changed, Sandbox: w.Sandbox, Raw: append([]byte(nil), raw...)}, nil
}

// Metrics returns samples between start and end (unix seconds; 0 = server default).
func (s *SandboxesService) Metrics(ctx context.Context, id string, start, end int64) ([]Metric, error) {
	q := url.Values{}
	if start > 0 {
		q.Set("start", strconv.FormatInt(start, 10))
	}
	if end > 0 {
		q.Set("end", strconv.FormatInt(end, 10))
	}
	var out []Metric
	err := s.c.doJSON(ctx, &requestSpec{method: http.MethodGet, path: sbPath(id, "/metrics"), query: q, retry: true}, &out)
	return out, err
}

// MetricsPage is Metrics with the answer as received: Items are the samples,
// Raw the array the server sent (HasMore is always false).
func (s *SandboxesService) MetricsPage(ctx context.Context, id string, start, end int64) (*Page[Metric], error) {
	q := url.Values{}
	if start > 0 {
		q.Set("start", strconv.FormatInt(start, 10))
	}
	if end > 0 {
		q.Set("end", strconv.FormatInt(end, 10))
	}
	var raw json.RawMessage
	if err := s.c.doJSON(ctx, &requestSpec{method: http.MethodGet, path: sbPath(id, "/metrics"), query: q, retry: true}, &raw); err != nil {
		return nil, err
	}
	return decodePage[Metric](raw, "metrics")
}

// Grant shares a sandbox with a user (opts nil = read).
func (s *SandboxesService) Grant(ctx context.Context, id, userID string, opts *GrantOptions, callOpts ...CallOption) (*Grant, error) {
	return s.c.putGrant(ctx, sbPath(id), userID, opts, callOpts)
}

// Grants lists a sandbox's grants.
func (s *SandboxesService) Grants(ctx context.Context, id string) ([]Grant, error) {
	return s.c.listGrants(ctx, sbPath(id))
}

// Revoke removes a user's grant.
func (s *SandboxesService) Revoke(ctx context.Context, id, userID string) error {
	return s.c.deleteGrant(ctx, sbPath(id), userID)
}
