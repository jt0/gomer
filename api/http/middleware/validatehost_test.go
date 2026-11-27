package middleware_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	api "github.com/jt0/gomer/api/http"
	"github.com/jt0/gomer/api/http/middleware"
)

func TestValidateHost(t *testing.T) {
	const ok, bad = true, false

	tests := []struct {
		name   string
		addr   string
		host   string
		accept bool
	}{
		{"localhost bind accepts localhost:5333", "localhost:5333", "localhost:5333", ok},
		{"localhost bind accepts localhost", "localhost:5333", "localhost", ok},
		{"localhost bind accepts 127.0.0.1:5333", "localhost:5333", "127.0.0.1:5333", ok},
		{"localhost bind accepts 127.0.0.1", "localhost:5333", "127.0.0.1", ok},
		{"localhost bind accepts [::1]:5333", "localhost:5333", "[::1]:5333", ok},
		{"localhost bind accepts [::1]", "localhost:5333", "[::1]", ok},
		{"localhost bind accepts LOCALHOST:5333", "localhost:5333", "LOCALHOST:5333", ok},
		{"localhost bind rejects example.com", "localhost:5333", "example.com", bad},
		{"localhost bind rejects localhost.evil.example", "localhost:5333", "localhost.evil.example", bad},
		{"localhost bind rejects 10.0.0.5:5333", "localhost:5333", "10.0.0.5:5333", bad},
		{"localhost bind rejects empty host", "localhost:5333", "", bad},
		{"localhost bind rejects unclosed [::1", "localhost:5333", "[::1", bad},
		{"localhost bind rejects unopened ::1]", "localhost:5333", "::1]", bad},

		{"star bind accepts localhost", "*:5333", "localhost:5333", ok},
		{"star bind accepts 127.0.0.1", "*:5333", "127.0.0.1:5333", ok},
		{"star bind accepts [::1]:5333", "*:5333", "[::1]:5333", ok},
		{"star bind accepts [::1]", "*:5333", "[::1]", ok},
		{"star bind rejects example.com", "*:5333", "example.com", bad},

		{"empty-host bind accepts localhost", ":5333", "localhost:5333", ok},
		{"empty-host bind accepts 127.0.0.1", ":5333", "127.0.0.1:5333", ok},
		{"empty-host bind accepts [::1]:5333", ":5333", "[::1]:5333", ok},
		{"empty-host bind accepts [::1]", ":5333", "[::1]", ok},
		{"empty-host bind rejects example.com", ":5333", "example.com", bad},
		{"empty-host bind rejects empty host", ":5333", "", bad},

		{"127.0.0.1 bind accepts localhost", "127.0.0.1:5333", "localhost", ok},
		{"127.0.0.1 bind accepts 127.0.0.1", "127.0.0.1:5333", "127.0.0.1", ok},
		{"127.0.0.1 bind accepts [::1]", "127.0.0.1:5333", "[::1]", ok},
		{"127.0.0.1 bind rejects example.com", "127.0.0.1:5333", "example.com", bad},

		{"[::1] bind accepts localhost", "[::1]:5333", "localhost", ok},
		{"[::1] bind accepts [::1]:5333", "[::1]:5333", "[::1]:5333", ok},

		{"127.0.0.2 bind accepts 127.0.0.2", "127.0.0.2:5333", "127.0.0.2", ok},
		{"127.0.0.2 bind accepts localhost", "127.0.0.2:5333", "localhost", ok},
		{"127.0.0.2 bind rejects example.com", "127.0.0.2:5333", "example.com", bad},

		{"named bind accepts fogd", "fogd:5333", "fogd", ok},
		{"named bind accepts FOGD:5333", "fogd:5333", "FOGD:5333", ok},
		{"named bind rejects localhost", "fogd:5333", "localhost", bad},
		{"named bind rejects 127.0.0.1", "fogd:5333", "127.0.0.1", bad},

		{"no bind accepts example.com", "", "example.com", ok},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			called := false
			next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true })
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Host = tt.host
			w := http.ResponseWriter(httptest.NewRecorder())
			rw, _ := api.AsResponseWriter(&w)

			middleware.ValidateHost(tt.addr)(next).ServeHTTP(rw, req)

			if tt.accept {
				if !called || rw.Error() != nil {
					t.Errorf("ValidateHost(%q) with Host %q: next called = %v, error = %v; want called, nil error", tt.addr, tt.host, called, rw.Error())
				}
				return
			}

			if called {
				t.Errorf("ValidateHost(%q) with Host %q: next called; want rejection", tt.addr, tt.host)
			}
			if unknownHost, ok := errors.AsType[*api.UnknownHostError](rw.Error()); !ok {
				t.Errorf("ValidateHost(%q) with Host %q: error = %v, want *api.UnknownHostError", tt.addr, tt.host, rw.Error())
			} else if unknownHost.Host != tt.host {
				t.Errorf("ValidateHost(%q) with Host %q: UnknownHostError.Host = %q, want %q", tt.addr, tt.host, unknownHost.Host, tt.host)
			}
		})
	}
}

// Without an outer error renderer, a rejected host reaches gomer's default renderer,
// which answers 500 rather than 400.
func TestValidateHost_unrenderedRejectionIs500(t *testing.T) {
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("next called; want rejection") })
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Host = "example.com"
	rec := httptest.NewRecorder()

	middleware.ValidateHost("localhost:5333")(next).ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("ValidateHost(%q) with Host %q on a plain writer = %d, want %d", "localhost:5333", req.Host, rec.Code, http.StatusInternalServerError)
	}
}
