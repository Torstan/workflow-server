package resolver

import (
	"encoding/json"
	"testing"
)

func TestResolveDynamicInput(t *testing.T) {
	tmpl := json.RawMessage(`{"source":"${tasks.download.output.file}","bucket":"${workflow.input.bucket}","meta":{"size":"${tasks.download.output.size}"},"label":"file-${workflow.input.name}"}`)
	got, err := Resolve(tmpl, Context{WorkflowInput: map[string]any{"bucket": "prod", "name": "a"}, TaskOutputs: map[string]any{"download": map[string]any{"file": "/tmp/a.mp4", "size": float64(42)}}})
	if err != nil {
		t.Fatal(err)
	}
	var v map[string]any
	if err = json.Unmarshal(got, &v); err != nil {
		t.Fatal(err)
	}
	if v["source"] != "/tmp/a.mp4" || v["bucket"] != "prod" || v["label"] != "file-a" {
		t.Fatalf("unexpected: %s", got)
	}
	if v["meta"].(map[string]any)["size"] != float64(42) {
		t.Fatalf("type was not preserved: %s", got)
	}
}
