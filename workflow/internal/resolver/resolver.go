package resolver

import (
	"fmt"
	"strings"
)

type Context struct {
	WorkflowInput any
	TaskOutputs   map[string]any
}

// SplitPath returns an empty task key for a workflow input path.
func SplitPath(path string) (taskKey, fields string, ok bool) {
	if fields, ok := strings.CutPrefix(path, "workflow.input."); ok {
		return "", fields, true
	}
	parts := strings.SplitN(path, ".", 4)
	if len(parts) == 4 && parts[0] == "tasks" && parts[1] != "" && parts[2] == "output" {
		return parts[1], parts[3], true
	}
	return "", "", false
}

func Lookup(path string, ctx Context) (any, error) {
	taskKey, fields, ok := SplitPath(path)
	if !ok {
		return nil, fmt.Errorf("unsupported expression %q", path)
	}
	cur := ctx.WorkflowInput
	if taskKey != "" {
		cur, ok = ctx.TaskOutputs[taskKey]
		if !ok {
			return nil, fmt.Errorf("task output %q not found", taskKey)
		}
	}
	for _, p := range strings.Split(fields, ".") {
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
