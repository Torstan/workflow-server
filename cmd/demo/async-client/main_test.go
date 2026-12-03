package main_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	demopb "workflowmvp/gen/demo"
)

func TestDefaultResultTimeout(t *testing.T) {
	help, err := exec.Command("go", "run", ".", "-h").CombinedOutput()
	if err != nil {
		t.Fatalf("client -h: %v\n%s", err, help)
	}
	defaultDuration := regexp.MustCompile(`(?m)^\s*-timeout\s+duration\s+[^\n]*\(default ([^ )]+)\)`).FindSubmatch(help)
	if defaultDuration == nil {
		t.Fatalf("missing -timeout default in client help:\n%s", help)
	}
	if got, err := time.ParseDuration(string(defaultDuration[1])); err != nil || got != 75*time.Second {
		t.Errorf("default -timeout = %s, want 75s", defaultDuration[1])
	}
}

func TestSubmitUsesProtobufEnvelope(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Stop the client after submission so this test can inspect the request alone.
		w.WriteHeader(http.StatusBadRequest)
		var submitted struct {
			RequestID json.RawMessage `json:"request_id"`
			Type      string          `json:"type"`
			TypeURL   string          `json:"type_url"`
			Payload   []byte          `json:"payload"`
		}
		if err := json.NewDecoder(r.Body).Decode(&submitted); err != nil {
			t.Errorf("decode submission: %v", err)
			return
		}
		if submitted.RequestID != nil {
			t.Error("demo submission included request_id")
		}
		if submitted.Type != "demo.async" || submitted.TypeURL != "type.googleapis.com/demo.EnrichInput" {
			t.Errorf("submission type=%q type_url=%q", submitted.Type, submitted.TypeURL)
		}
		var input demopb.EnrichInput
		if err := proto.Unmarshal(submitted.Payload, &input); err != nil || input.GetText() != "hello" || input.GetSuffix() != "-async" {
			t.Errorf("submission input=%v, err=%v", &input, err)
		}
	}))
	t.Cleanup(backend.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "go", "run", ".", "-backend", backend.URL).CombinedOutput()
	if err == nil || !strings.Contains(string(out), "submit status=400") {
		t.Fatalf("expected the client to report the test backend response, got %v: %s", err, out)
	}
}
