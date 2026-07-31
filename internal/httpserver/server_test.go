package httpserver

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPingContract(t *testing.T) {
	server := New(":8080")
	request := httptest.NewRequest(http.MethodGet, "/ping", nil)
	response := httptest.NewRecorder()

	server.server.Handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", response.Code)
	}
	if got := response.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	if got := response.Body.String(); got != "{\"msg\":\"Pong\"}\n" {
		t.Fatalf("body = %q, want current ping JSON", got)
	}
}
