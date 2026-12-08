package sbbox

import (
	"bufio"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"sync/atomic"
)

// sseEvent is one parsed text/event-stream event.
type sseEvent struct {
	Event string
	Data  string
	ID    string
}

type sseReader struct {
	r  *bufio.Reader
	rc io.Closer
}

func newSSEReader(rc io.ReadCloser) *sseReader {
	return &sseReader{r: bufio.NewReaderSize(rc, 64*1024), rc: rc}
}

// next returns the next event, or io.EOF.
func (s *sseReader) next() (sseEvent, error) {
	var ev sseEvent
	var data []string
	got := false
	for {
		line, err := s.r.ReadString('\n')
		if err != nil {
			if err == io.EOF && got {
				ev.Data = strings.Join(data, "\n")
				return ev, nil
			}
			return ev, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if got {
				ev.Data = strings.Join(data, "\n")
				return ev, nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		got = true
		switch field {
		case "event":
			ev.Event = value
		case "data":
			data = append(data, value)
		case "id":
			ev.ID = value
		}
	}
}

func (s *sseReader) close() error { return s.rc.Close() }

// ExecStream iterates the events of a streamed command (Sandbox.ExecStream,
// BackgroundCommand.Connect / ConnectFrom).
//
// The stream owns one HTTP response, and with it a connection of the pool
// for long-running calls. It is released when the stream reaches its end
// (Next returns false), when Close is called, and when the context the stream
// was opened with is done — so defer Close, or cancel the context, on every
// path that may stop reading early:
//
//	st, err := sb.ExecStream(ctx, argv, nil)
//	if err != nil { … }
//	defer st.Close()
//
// Close may be called more than once and from another goroutine than the one
// in Next; after it Next returns false and Err returns nil.
type ExecStream struct {
	sse  *sseReader
	err  error
	done bool
	// closed: the consumer called Close.
	closed atomic.Bool
	// sent: the stream belongs to a command the SDK started (sse/exec); a
	// broken stream then means the command's outcome is unknown.
	sent bool
}

// Next returns the next event; false when the stream ended (check Err).
func (s *ExecStream) Next() (ExecEvent, bool) {
	if s.done || s.closed.Load() {
		return ExecEvent{}, false
	}
	for {
		raw, err := s.sse.next()
		if err != nil {
			if err != io.EOF && !s.closed.Load() {
				s.err = err
				if s.sent {
					s.err = transportError(err, true)
				}
			}
			s.done = true
			_ = s.sse.close()
			return ExecEvent{}, false
		}
		var body map[string]any
		_ = json.Unmarshal([]byte(raw.Data), &body)
		ev := ExecEvent{Kind: raw.Event}
		if raw.ID != "" {
			ev.Seq, _ = strconv.ParseInt(raw.ID, 10, 64)
		}
		switch raw.Event {
		case "execId":
			ev.ExecID, _ = body["execId"].(string)
		case "stdout", "stderr", "data":
			ev.Data, _ = body["data"].(string)
			if raw.Event == "data" {
				ev.Kind = "stdout"
			}
		case "exit":
			if c, ok := body["exitCode"].(float64); ok {
				ev.ExitCode = int(c)
			}
			s.done = true
			_ = s.sse.close()
		case "gap":
			ev.Data, _ = body["error"].(string)
		case "done":
			ev.Data, _ = body["status"].(string)
			s.done = true
			_ = s.sse.close()
		case "error":
			ev.Data, _ = body["error"].(string)
			ev.Stage, _ = body["stage"].(string)
			s.done = true
			_ = s.sse.close()
		default:
			continue
		}
		return ev, true
	}
}

// Err returns the transport error that ended the stream, if any. For
// Sandbox.ExecStream it is a *ResultUnknownError: the stream broke before the
// command reported its exit.
func (s *ExecStream) Err() error { return s.err }

// Close ends the stream and gives its connection back at once. It never kills
// the command. Calling it again, or after the stream has ended, does nothing.
func (s *ExecStream) Close() error { s.closed.Store(true); return s.sse.close() }

// PtyStream iterates the events of a connected PTY (SSE). Like ExecStream it
// owns one HTTP response: it is released at the end of the stream, by Close
// (idempotent; defer it) and when the context it was opened with is done.
// After Close, Next returns false and Err returns nil.
type PtyStream struct {
	sse    *sseReader
	err    error
	done   bool
	closed atomic.Bool
}

// Next returns the next event; false when the stream ended (check Err).
func (p *PtyStream) Next() (PtyEvent, bool) {
	if p.done || p.closed.Load() {
		return PtyEvent{}, false
	}
	for {
		raw, err := p.sse.next()
		if err != nil {
			if err != io.EOF && !p.closed.Load() {
				p.err = err
			}
			p.done = true
			_ = p.sse.close()
			return PtyEvent{}, false
		}
		var body map[string]any
		_ = json.Unmarshal([]byte(raw.Data), &body)
		switch raw.Event {
		case "data", "stdout":
			d, _ := body["data"].(string)
			return PtyEvent{Data: d}, true
		case "exit":
			ev := PtyEvent{Exit: true}
			ev.Reason, _ = body["reason"].(string)
			if c, ok := body["exitCode"].(float64); ok {
				ev.ExitCode = int(c)
			}
			p.done = true
			_ = p.sse.close()
			return ev, true
		case "error":
			ev := PtyEvent{Exit: true}
			ev.Error, _ = body["error"].(string)
			p.done = true
			_ = p.sse.close()
			return ev, true
		}
	}
}

// Err returns the transport error that ended the stream, if any.
func (p *PtyStream) Err() error { return p.err }

// Close ends the stream and gives its connection back at once; the terminal
// keeps running. Calling it again does nothing.
func (p *PtyStream) Close() error { p.closed.Store(true); return p.sse.close() }
