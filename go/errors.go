package sbbox

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var keyPattern = regexp.MustCompile(`gsk-[A-Za-z0-9._-]+`)

// Redact replaces any API key that may appear in s.
func Redact(s string) string { return keyPattern.ReplaceAllString(s, keyMask) }

// secret is a credential the client itself sent — its API key, the OIDC token
// of a keyless exchange — and what stands for it in an error.
type secret struct{ value, mask string }

const (
	// keyMask stands for an API key of the "gsk-…" form; otherMask for any
	// other credential a request carried (an API key in another form, the
	// OIDC token of a keyless exchange).
	keyMask   = "gsk-REDACTED"
	otherMask = "[redacted]"
	// minSecretLength: a shorter credential is not looked for as a literal —
	// it would rewrite ordinary text.
	minSecretLength = 8
)

// apiKeySecret is the API key a request carried: one of the "gsk-…" form
// reads gsk-REDACTED (the pattern catches it anyway), one in any other form
// reads [redacted].
func apiKeySecret(key string) secret {
	if key != "" && keyPattern.FindString(key) == key {
		return secret{key, keyMask}
	}
	return secret{key, otherMask}
}

// tokenSecret is the OIDC token a keyless exchange carried.
func tokenSecret(token string) secret { return secret{token, otherMask} }

// redactText is Redact, with the credentials the request carried replaced as
// well, wherever they appear (a key need not look like "gsk-…"); one shorter
// than minSecretLength is not looked for. Text without a credential comes
// back unchanged.
func redactText(s string, secrets []secret) string {
	for _, sec := range secrets {
		if len(sec.value) >= minSecretLength {
			s = strings.ReplaceAll(s, sec.value, sec.mask)
		}
	}
	return Redact(s)
}

// redactValue redacts the strings anywhere inside a decoded JSON value: map
// values and slice items, recursively. Keys are left alone.
func redactValue(v any, secrets []secret) any {
	switch t := v.(type) {
	case string:
		return redactText(t, secrets)
	case map[string]any:
		for k, item := range t {
			t[k] = redactValue(item, secrets)
		}
	case []any:
		for i, item := range t {
			t[i] = redactValue(item, secrets)
		}
	}
	return v
}

// redactHeader is a copy of h with every value redacted.
func redactHeader(h http.Header, secrets []secret) http.Header {
	out := make(http.Header, len(h))
	for k, vals := range h {
		cp := make([]string, len(vals))
		for i, v := range vals {
			cp[i] = redactText(v, secrets)
		}
		out[k] = cp
	}
	return out
}

// APIError is the base error for every non-2xx response (and, with Status 0,
// for a failure a command stream reports in an "error" event). Typed errors
// (*LimitError, *PlanRequiredError, …) embed it; use errors.As or the Is*
// helpers to classify. A 3xx (the SDK does not follow redirects) and a 4xx
// without a type of its own are a plain *APIError.
type APIError struct {
	Status     int
	Code       string
	Message    string
	Detail     json.RawMessage
	RetryAfter time.Duration
	RequestID  string
	// Header is the header of the response the error was returned for (Get
	// ignores case), and Body its body as text — JSON or not, "" when there
	// was none; at most the first 1 MiB is kept. Both are empty for an error
	// that is not an HTTP response (an "error" event of a stream, a check
	// made by the SDK). Neither is part of Error().
	//
	// Everything an error carries of the response — Message, Detail, Body,
	// the values of Header, Fields, Code, RequestID — is redacted when the
	// error is built: an API key ("gsk-…") reads "gsk-REDACTED", and any
	// other credential the request carried (an API key in another form, the
	// OIDC token of a keyless exchange) reads "[redacted]" wherever the
	// response echoes it — looked for only when it is 8 characters or
	// longer. A response that echoes no credential is carried byte for byte.
	Header http.Header
	Body   string
	// Fields carries any extra keys of a structured detail / error body
	// (plan, limit, current, requested, balance, upgrade, region, reason,
	// recovery, stage, killed, suggestion, sandbox_id, state, errors …).
	Fields map[string]any
}

func (e *APIError) Error() string {
	msg := Redact(e.Message)
	if e.Status == 0 {
		// Reported inside a stream (an SSE "error" event), not as a response.
		return "sbbox: " + msg
	}
	if e.Code != "" {
		return fmt.Sprintf("sbbox: %d %s: %s", e.Status, e.Code, msg)
	}
	return fmt.Sprintf("sbbox: %d: %s", e.Status, msg)
}

func (e *APIError) str(k string) string {
	if v, ok := e.Fields[k].(string); ok {
		return v
	}
	return ""
}

func (e *APIError) num(k string) float64 {
	if v, ok := e.Fields[k].(float64); ok {
		return v
	}
	return 0
}

// ValidationError — 400 / 422.
type ValidationError struct{ *APIError }

// AuthenticationError — 401.
type AuthenticationError struct{ *APIError }

// InsufficientCreditsError — 402 (sb_box_insufficient_credits).
type InsufficientCreditsError struct{ *APIError }

// Balance is the account's credit balance reported by the server.
func (e *InsufficientCreditsError) Balance() float64 { return e.num("balance") }

// PlanRequiredError — 403 with code sb_box_plan_required.
type PlanRequiredError struct{ *APIError }

// Plan returns the plan the feature needs; Upgrade the upgrade URL.
func (e *PlanRequiredError) Plan() string    { return e.str("plan") }
func (e *PlanRequiredError) Upgrade() string { return e.str("upgrade") }

// ForbiddenError — any other 403.
type ForbiddenError struct{ *APIError }

// NotFoundError — 404 (also every call on a killed sandbox).
type NotFoundError struct{ *APIError }

// RegionRetiredError — 404 with code sb_box_region_retired.
type RegionRetiredError struct{ *NotFoundError }

// Region returns the retired region.
func (e *RegionRetiredError) Region() string { return e.str("region") }

// CommandTimeoutError — 408 from exec / run-code.
type CommandTimeoutError struct{ *APIError }

// Killed reports whether the server killed the command on timeout.
func (e *CommandTimeoutError) Killed() bool { v, _ := e.Fields["killed"].(bool); return v }

// LimitError — 409 with a *_limit code.
type LimitError struct{ *APIError }

func (e *LimitError) Plan() string       { return e.str("plan") }
func (e *LimitError) Limit() float64     { return e.num("limit") }
func (e *LimitError) Current() float64   { return e.num("current") }
func (e *LimitError) Requested() float64 { return e.num("requested") }

// InterpreterUnavailableError — 409 sb_box_interpreter_unavailable.
type InterpreterUnavailableError struct{ *APIError }

// ConflictError — any other 409.
type ConflictError struct{ *APIError }

// DiskLostError — 410; Recovery lists the accepted next steps ("rollback"
// when the sandbox has save points), otherwise create a new sandbox.
type DiskLostError struct{ *APIError }

func (e *DiskLostError) Recovery() []string { return stringList(e.Fields["recovery"]) }

// Resumable reports the body's "resumable" flag (nil when absent).
func (e *DiskLostError) Resumable() *bool {
	b, ok := e.Fields["resumable"].(bool)
	if !ok {
		return nil
	}
	return &b
}

// MemoryExpiredError — 428; Recovery lists the accepted next steps.
type MemoryExpiredError struct{ *APIError }

func (e *MemoryExpiredError) Recovery() []string { return stringList(e.Fields["recovery"]) }

func stringList(v any) []string {
	raw, _ := v.([]any)
	out := make([]string, 0, len(raw))
	for _, r := range raw {
		if s, ok := r.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// ClientDisconnectedError — 499.
type ClientDisconnectedError struct{ *APIError }

// InterpreterStartFailedError — 502 sb_box_interpreter_start_failed.
type InterpreterStartFailedError struct{ *APIError }

// ServerError — any other 5xx.
type ServerError struct{ *APIError }

// TemplateBuildError is returned by Templates.WaitReady when the build ends
// in status "error".
type TemplateBuildError struct {
	TemplateID string
	BuildError string
}

func (e *TemplateBuildError) Error() string {
	return fmt.Sprintf("sbbox: template %s build failed: %s", e.TemplateID, Redact(e.BuildError))
}

// unwrap returns the embedded *Error for classification.
func unwrap(err error) *APIError {
	var e *APIError
	if errors.As(err, &e) {
		return e
	}
	return nil
}

func IsNotFound(err error) bool { var e *NotFoundError; return errors.As(err, &e) }
func IsRegionRetired(err error) bool {
	var e *RegionRetiredError
	return errors.As(err, &e)
}
func IsPlanRequired(err error) bool { var e *PlanRequiredError; return errors.As(err, &e) }
func IsInsufficientCredits(err error) bool {
	var e *InsufficientCreditsError
	return errors.As(err, &e)
}
func IsLimit(err error) bool          { var e *LimitError; return errors.As(err, &e) }
func IsMemoryExpired(err error) bool  { var e *MemoryExpiredError; return errors.As(err, &e) }
func IsDiskLost(err error) bool       { var e *DiskLostError; return errors.As(err, &e) }
func IsCommandTimeout(err error) bool { var e *CommandTimeoutError; return errors.As(err, &e) }
func IsAuthentication(err error) bool {
	var e *AuthenticationError
	return errors.As(err, &e)
}
func IsValidation(err error) bool { var e *ValidationError; return errors.As(err, &e) }
func IsConflict(err error) bool   { var e *ConflictError; return errors.As(err, &e) }
func IsServerError(err error) bool {
	var e *ServerError
	return errors.As(err, &e)
}

// Status returns the HTTP status of an SDK error, or 0.
func Status(err error) int {
	if e := unwrap(err); e != nil {
		return e.Status
	}
	return 0
}

// parseError builds the typed error for a non-2xx response. Whatever it keeps
// of the response is redacted first: API keys, and the credentials the client
// sent with the request (secrets).
func parseError(resp *http.Response, body []byte, secrets ...secret) error {
	// The text is redacted before it is parsed, so Body, Detail and what is
	// decoded from them agree; a key cannot hold a character JSON escapes, so
	// the text stays the JSON it was.
	body = []byte(redactText(string(body), secrets))
	header := redactHeader(resp.Header, secrets)
	base := &APIError{Status: resp.StatusCode, Detail: json.RawMessage(body), RequestID: header.Get("x-request-id"), Fields: map[string]any{},
		Header: header, Body: string(body)}
	if ra := resp.Header.Get("Retry-After"); ra != "" {
		if secs, err := strconv.Atoi(strings.TrimSpace(ra)); err == nil {
			base.RetryAfter = time.Duration(secs) * time.Second
		}
	}
	var top map[string]any
	if json.Unmarshal(body, &top) == nil && top != nil {
		// A credential written with JSON escapes shows only once decoded.
		redactValue(top, secrets)
		switch d := top["detail"].(type) {
		case string:
			base.Message = d
		case map[string]any:
			for k, v := range d {
				base.Fields[k] = v
			}
		}
		for k, v := range top {
			if k == "detail" {
				continue
			}
			base.Fields[k] = v
		}
		if base.Message == "" {
			for _, k := range []string{"message", "error", "msg"} {
				if s, ok := base.Fields[k].(string); ok && s != "" {
					base.Message = s
					break
				}
			}
		}
		if c, ok := base.Fields["code"].(string); ok {
			base.Code = c
		}
		if base.Message == "" {
			if r, ok := base.Fields["reason"].(string); ok {
				base.Message = r
			}
		}
	}
	if base.Message == "" {
		base.Message = strings.TrimSpace(string(body))
		if base.Message == "" {
			base.Message = http.StatusText(resp.StatusCode)
		}
	}
	if resp.StatusCode == 428 && base.Code == "" {
		base.Code, _ = base.Fields["reason"].(string)
	}
	return classify(base)
}

func classify(e *APIError) error {
	switch e.Status {
	case 400, 422:
		return &ValidationError{e}
	case 401:
		return &AuthenticationError{e}
	case 402:
		return &InsufficientCreditsError{e}
	case 403:
		if e.Code == "sb_box_plan_required" {
			return &PlanRequiredError{e}
		}
		return &ForbiddenError{e}
	case 404:
		nf := &NotFoundError{e}
		if e.Code == "sb_box_region_retired" {
			return &RegionRetiredError{nf}
		}
		return nf
	case 408:
		return &CommandTimeoutError{e}
	case 409:
		if strings.HasSuffix(e.Code, "_limit") {
			return &LimitError{e}
		}
		if e.Code == "sb_box_interpreter_unavailable" {
			return &InterpreterUnavailableError{e}
		}
		return &ConflictError{e}
	case 410:
		return &DiskLostError{e}
	case 428:
		return &MemoryExpiredError{e}
	case 499:
		return &ClientDisconnectedError{e}
	case 502:
		if e.Code == "sb_box_interpreter_start_failed" {
			return &InterpreterStartFailedError{e}
		}
		return &ServerError{e}
	}
	if e.Status >= 500 {
		return &ServerError{e}
	}
	// Any other 4xx, and a 3xx: the general API error.
	return e
}

// Unwrap exposes the embedded *APIError so errors.As(err, &apiErr) works on
// every typed error.
func (e *ValidationError) Unwrap() error             { return e.APIError }
func (e *AuthenticationError) Unwrap() error         { return e.APIError }
func (e *InsufficientCreditsError) Unwrap() error    { return e.APIError }
func (e *PlanRequiredError) Unwrap() error           { return e.APIError }
func (e *ForbiddenError) Unwrap() error              { return e.APIError }
func (e *NotFoundError) Unwrap() error               { return e.APIError }
func (e *RegionRetiredError) Unwrap() error          { return e.NotFoundError }
func (e *CommandTimeoutError) Unwrap() error         { return e.APIError }
func (e *LimitError) Unwrap() error                  { return e.APIError }
func (e *InterpreterUnavailableError) Unwrap() error { return e.APIError }
func (e *ConflictError) Unwrap() error               { return e.APIError }
func (e *DiskLostError) Unwrap() error               { return e.APIError }
func (e *MemoryExpiredError) Unwrap() error          { return e.APIError }
func (e *ClientDisconnectedError) Unwrap() error     { return e.APIError }
func (e *InterpreterStartFailedError) Unwrap() error { return e.APIError }
func (e *ServerError) Unwrap() error                 { return e.APIError }
