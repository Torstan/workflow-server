package condition

import (
	"testing"
	"workflowmvp/workflow/internal/resolver"
)

func TestEvaluate(t *testing.T) {
	ctx := resolver.Context{WorkflowInput: map[string]any{"enabled": true, "min": float64(10)}, TaskOutputs: map[string]any{"detect": map[string]any{"lang": "zh", "score": float64(0.9)}}}
	cases := []struct {
		e    string
		want bool
	}{{`${workflow.input.enabled}`, true}, {`${tasks.detect.output.lang} == "zh"`, true}, {`${tasks.detect.output.score} >= 0.8 && ${workflow.input.min} == 10`, true}, {`!${workflow.input.enabled}`, false}}
	for _, c := range cases {
		expr, err := Tokenize(c.e)
		if err != nil {
			t.Fatal(err)
		}
		got, err := expr.Evaluate(ctx)
		if err != nil || got != c.want {
			t.Fatalf("%s got=%v err=%v", c.e, got, err)
		}
	}
}
