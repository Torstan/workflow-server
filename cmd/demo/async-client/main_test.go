package main_test

import (
	"os/exec"
	"regexp"
	"testing"
	"time"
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
