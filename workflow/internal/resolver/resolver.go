package resolver

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

var expr = regexp.MustCompile(`\$\{([^}]+)\}`)

type Context struct {
	WorkflowInput any
	TaskOutputs   map[string]any
}

func Resolve(raw json.RawMessage, ctx Context) (json.RawMessage, error) {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, fmt.Errorf("decode input template: %w", err)
	}
	out, err := resolveValue(v, ctx)
	if err != nil {
		return nil, err
	}
	return json.Marshal(out)
}

func resolveValue(v any, ctx Context) (any, error) {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			r, err := resolveValue(val, ctx)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", k, err)
			}
			out[k] = r
		}
		return out, nil
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			r, err := resolveValue(val, ctx)
			if err != nil {
				return nil, fmt.Errorf("[%d]: %w", i, err)
			}
			out[i] = r
		}
		return out, nil
	case string:
		matches := expr.FindAllStringSubmatchIndex(x, -1)
		if len(matches) == 0 {
			return x, nil
		}
		if len(matches) == 1 && matches[0][0] == 0 && matches[0][1] == len(x) {
			return lookup(x[matches[0][2]:matches[0][3]], ctx)
		}
		var b strings.Builder
		last := 0
		for _, m := range matches {
			b.WriteString(x[last:m[0]])
			val, err := lookup(x[m[2]:m[3]], ctx)
			if err != nil {
				return nil, err
			}
			switch s := val.(type) {
			case string:
				b.WriteString(s)
			case float64, bool, json.Number:
				b.WriteString(fmt.Sprint(s))
			default:
				return nil, fmt.Errorf("expression %q resolves to non-scalar value", x[m[2]:m[3]])
			}
			last = m[1]
		}
		b.WriteString(x[last:])
		return b.String(), nil
	default:
		return v, nil
	}
}

func lookup(path string, ctx Context) (any, error) {
	parts := strings.Split(path, ".")
	var cur any
	switch {
	case len(parts) >= 3 && parts[0] == "workflow" && parts[1] == "input":
		cur = ctx.WorkflowInput
		parts = parts[2:]
	case len(parts) >= 4 && parts[0] == "tasks" && parts[2] == "output":
		var ok bool
		cur, ok = ctx.TaskOutputs[parts[1]]
		if !ok {
			return nil, fmt.Errorf("task output %q not found", parts[1])
		}
		parts = parts[3:]
	default:
		return nil, fmt.Errorf("unsupported expression %q", path)
	}
	for _, p := range parts {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%q is not an object while resolving %q", p, path)
		}
		var exists bool
		cur, exists = m[p]
		if !exists {
			return nil, fmt.Errorf("field %q not found while resolving %q", p, path)
		}
	}
	return cur, nil
}
