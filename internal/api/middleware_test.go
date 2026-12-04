package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

func okStore() fakeStore {
	return fakeStore{memEndpoints: newMemEndpoints(), memEvents: newMemEvents(), memDeliveries: newMemDeliveries()}
}

func newLogged(level slog.Level, st Store) (http.Handler, *bytes.Buffer) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: level}))
	return NewHandler(st, Options{Logger: logger}), &buf
}

// logLines parses the JSON log output into one map per line.
func logLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("log line is not JSON: %q: %v", line, err)
		}
		out = append(out, m)
	}
	return out
}

func requestLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, m := range logLines(t, buf) {
		if m["msg"] == "request" {
			out = append(out, m)
		}
	}
	return out
}

func TestAccessLogFields(t *testing.T) {
	h, buf := newLogged(slog.LevelInfo, okStore())
	rec := do(t, h, http.MethodGet, "/v1/endpoints", keyA, "")

	lines := requestLines(t, buf)
	if len(lines) != 1 {
		t.Fatalf("got %d request log lines, want 1:\n%s", len(lines), buf.String())
	}
	l := lines[0]

	id := rec.Header().Get("X-Request-Id")
	if len(id) != 16 || l["request_id"] != id {
		t.Errorf("request id: header %q, log %v", id, l["request_id"])
	}
	for k, want := range map[string]any{
		"method": "GET", "route": "GET /v1/endpoints", "path": "/v1/endpoints",
		"level": "INFO", "status": float64(200),
	} {
		if l[k] != want {
			t.Errorf("%s = %v, want %v", k, l[k], want)
		}
	}
	if b, _ := l["bytes"].(float64); b <= 0 {
		t.Errorf("bytes = %v, want > 0", l["bytes"])
	}
	if _, ok := l["duration_ms"].(float64); !ok {
		t.Errorf("duration_ms missing or not a number: %v", l["duration_ms"])
	}
}

func TestAccessLogStatusesAndRoutes(t *testing.T) {
	failingAuth := okStore()
	failingAuth.lookupErr = errors.New("boom")

	tests := []struct {
		name   string
		st     Store
		path   string
		key    string
		status float64
		level  string
		route  string
	}{
		{"ok", okStore(), "/v1/endpoints", keyA, 200, "INFO", "GET /v1/endpoints"},
		{"unauthorized", okStore(), "/v1/endpoints", "", 401, "INFO", "GET /v1/endpoints"},
		{"resource not found", okStore(), "/v1/endpoints/nope", keyA, 404, "INFO", "GET /v1/endpoints/{id}"},
		{"unmatched route", okStore(), "/nope", keyA, 404, "INFO", "unmatched"},
		{"internal error", failingAuth, "/v1/endpoints", keyA, 500, "ERROR", "GET /v1/endpoints"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, buf := newLogged(slog.LevelInfo, tc.st)
			do(t, h, http.MethodGet, tc.path, tc.key, "")

			lines := requestLines(t, buf)
			if len(lines) != 1 {
				t.Fatalf("got %d request log lines, want 1:\n%s", len(lines), buf.String())
			}
			l := lines[0]
			if l["status"] != tc.status || l["level"] != tc.level || l["route"] != tc.route {
				t.Errorf("status=%v level=%v route=%v, want %v %v %q",
					l["status"], l["level"], l["route"], tc.status, tc.level, tc.route)
			}
		})
	}
}

func TestAccessLogHealthEndpoints(t *testing.T) {
	t.Run("hidden at info level, shown at debug", func(t *testing.T) {
		h, buf := newLogged(slog.LevelInfo, okStore())
		do(t, h, http.MethodGet, "/healthz", "", "")
		do(t, h, http.MethodGet, "/readyz", "", "")
		if n := len(requestLines(t, buf)); n != 0 {
			t.Errorf("%d health request lines at info level, want 0:\n%s", n, buf.String())
		}

		h, buf = newLogged(slog.LevelDebug, okStore())
		do(t, h, http.MethodGet, "/healthz", "", "")
		lines := requestLines(t, buf)
		if len(lines) != 1 || lines[0]["level"] != "DEBUG" || lines[0]["route"] != "GET /healthz" {
			t.Errorf("lines = %v, want one debug line for GET /healthz", lines)
		}
	})

	t.Run("a failing readiness probe is a warning", func(t *testing.T) {
		st := okStore()
		st.pingErr = errors.New("db down")
		h, buf := newLogged(slog.LevelInfo, st)
		do(t, h, http.MethodGet, "/readyz", "", "")

		lines := requestLines(t, buf)
		if len(lines) != 1 || lines[0]["level"] != "WARN" || lines[0]["status"] != float64(503) {
			t.Errorf("lines = %v, want one warn line with status 503", lines)
		}
	})
}

func TestRequestIDsAreUnique(t *testing.T) {
	h, _ := newLogged(slog.LevelInfo, okStore())
	seen := map[string]bool{}
	for i := 0; i < 50; i++ {
		id := do(t, h, http.MethodGet, "/healthz", "", "").Header().Get("X-Request-Id")
		if id == "" || seen[id] {
			t.Fatalf("request %d: id %q is empty or repeated", i, id)
		}
		seen[id] = true
	}
}

func TestAccessLogDoesNotLeakSecrets(t *testing.T) {
	h, buf := newLogged(slog.LevelDebug, okStore())
	do(t, h, http.MethodGet, "/v1/deliveries?state=pending", keyA, "")

	out := buf.String()
	for _, secret := range []string{keyA, "Bearer", "state=pending"} {
		if strings.Contains(out, secret) {
			t.Errorf("log output contains %q:\n%s", secret, out)
		}
	}
	lines := requestLines(t, buf)
	if len(lines) != 1 || lines[0]["route"] != "GET /v1/deliveries" || lines[0]["path"] != "/v1/deliveries" {
		t.Errorf("lines = %v", lines)
	}
}

// failingList is a store whose ListEndpoints always fails.
type failingList struct{ fakeStore }

func (failingList) ListEndpoints(context.Context, string) ([]store.Endpoint, error) {
	return nil, errors.New("db exploded")
}

func TestInternalErrorLogSharesTheRequestID(t *testing.T) {
	h, buf := newLogged(slog.LevelInfo, failingList{okStore()})
	rec := do(t, h, http.MethodGet, "/v1/endpoints", keyA, "")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "db exploded") {
		t.Errorf("the internal error text leaked to the client: %s", rec.Body.String())
	}
	id := rec.Header().Get("X-Request-Id")

	var failed map[string]any
	for _, m := range logLines(t, buf) {
		if m["msg"] == "request failed" {
			failed = m
		}
	}
	if failed == nil || failed["request_id"] != id {
		t.Fatalf("error log = %v, want request_id %q\n%s", failed, id, buf.String())
	}
	reqs := requestLines(t, buf)
	if len(reqs) != 1 || reqs[0]["request_id"] != id || reqs[0]["status"] != float64(500) {
		t.Errorf("request lines = %v, want one line with id %q and status 500", reqs, id)
	}
}

func TestStatusRecorder(t *testing.T) {
	run := func(t *testing.T, h http.HandlerFunc) map[string]any {
		t.Helper()
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))
		accessLog(logger, h).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))
		lines := requestLines(t, &buf)
		if len(lines) != 1 {
			t.Fatalf("got %d request lines, want 1", len(lines))
		}
		return lines[0]
	}

	t.Run("body without an explicit status is 200", func(t *testing.T) {
		l := run(t, func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("hi")) })
		if l["status"] != float64(200) || l["bytes"] != float64(2) {
			t.Errorf("line = %v, want status 200 and 2 bytes", l)
		}
	})
	t.Run("no output at all is 200 with 0 bytes", func(t *testing.T) {
		l := run(t, func(w http.ResponseWriter, r *http.Request) {})
		if l["status"] != float64(200) || l["bytes"] != float64(0) {
			t.Errorf("line = %v", l)
		}
	})
	t.Run("explicit status then body", func(t *testing.T) {
		l := run(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte("abc"))
		})
		if l["status"] != float64(201) || l["bytes"] != float64(3) {
			t.Errorf("line = %v", l)
		}
	})
	t.Run("the first status wins", func(t *testing.T) {
		l := run(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
			w.WriteHeader(http.StatusInternalServerError)
		})
		if l["status"] != float64(404) {
			t.Errorf("status = %v, want 404", l["status"])
		}
	})
	t.Run("ResponseController can still flush through the wrapper", func(t *testing.T) {
		run(t, func(w http.ResponseWriter, r *http.Request) {
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Errorf("flush through the wrapper: %v", err)
			}
		})
	})
}

func TestLevelFor(t *testing.T) {
	tests := []struct {
		route  string
		status int
		want   slog.Level
	}{
		{"GET /v1/endpoints", 200, slog.LevelInfo},
		{"GET /v1/endpoints", 404, slog.LevelInfo},
		{"GET /v1/endpoints", 500, slog.LevelError},
		{"unmatched", 404, slog.LevelInfo},
		{"GET /healthz", 200, slog.LevelDebug},
		{"GET /readyz", 200, slog.LevelDebug},
		{"GET /readyz", 503, slog.LevelWarn},
	}
	for _, tc := range tests {
		if got := levelFor(tc.route, tc.status); got != tc.want {
			t.Errorf("levelFor(%q, %d) = %v, want %v", tc.route, tc.status, got, tc.want)
		}
	}
}
