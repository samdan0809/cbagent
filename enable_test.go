package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSetAgentsWebSetting(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "settings.json")

	// 1. no file -> create
	if err := setAgentsWebSetting(path, true); err != nil {
		t.Fatalf("create: %v", err)
	}
	if !agentsWebSettingEnabled(path) {
		t.Fatalf("expected enabled after create")
	}

	// 2. existing false -> flip true (with other keys preserved)
	os.WriteFile(path, []byte("{\n    \"git.autofetch\": true,\n    \"codebuddy.agentsWeb.enabled\": false\n}\n"), 0o600)
	if err := setAgentsWebSetting(path, true); err != nil {
		t.Fatalf("flip false->true: %v", err)
	}
	b, _ := os.ReadFile(path)
	s := string(b)
	if !strings.Contains(s, `"git.autofetch": true`) {
		t.Fatalf("other keys lost:\n%s", s)
	}
	if !strings.Contains(s, `"codebuddy.agentsWeb.enabled": true`) {
		t.Fatalf("not flipped:\n%s", s)
	}
	if !agentsWebSettingEnabled(path) {
		t.Fatalf("agentsWebSettingEnabled should be true")
	}

	// 3. backup file was written
	matches, _ := filepath.Glob(path + ".cbagents-backup-*")
	if len(matches) == 0 {
		t.Fatalf("backup not created")
	}

	// 4. key absent among others -> inserted as first entry, valid JSON
	os.WriteFile(path, []byte("{\n    \"git.autofetch\": true\n}\n"), 0o600)
	if err := setAgentsWebSetting(path, true); err != nil {
		t.Fatalf("insert: %v", err)
	}
	b, _ = os.ReadFile(path)
	s = string(b)
	if !strings.Contains(s, `"codebuddy.agentsWeb.enabled": true`) || !strings.Contains(s, `"git.autofetch": true`) {
		t.Fatalf("bad insert:\n%s", s)
	}

	// 5. empty object
	os.WriteFile(path, []byte("{}"), 0o600)
	if err := setAgentsWebSetting(path, true); err != nil {
		t.Fatalf("empty obj: %v", err)
	}
	b, _ = os.ReadFile(path)
	s = string(b)
	if !strings.Contains(s, `"codebuddy.agentsWeb.enabled": true`) {
		t.Fatalf("empty obj insert failed:\n%s", s)
	}

	// 6. tolerate UTF-8 BOM
	os.WriteFile(path, append([]byte("\xef\xbb\xbf"), []byte("{\n    \"codebuddy.agentsWeb.enabled\": false\n}\n")...), 0o600)
	if err := setAgentsWebSetting(path, true); err != nil {
		t.Fatalf("bom flip: %v", err)
	}
	if !agentsWebSettingEnabled(path) {
		t.Fatalf("bom flip not enabled")
	}
}
