//go:build windows

package cpa_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Mag1cFall/Gemini-Web2API/internal/cpa"
)

func TestDynamicLibraryWindowsABI(t *testing.T) {
	dllPath, err := filepath.Abs(filepath.Join("..", "..", "dist", "plugins", "windows", "amd64", "gemini-web2api-plus.dll"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dllPath); err != nil {
		t.Skipf("Windows DLL not built at %s: %v", dllPath, err)
	}

	tmpDir := filepath.ToSlash(t.TempDir())
	regPayload, err := json.Marshal(map[string]any{
		"schema_version": 10,
		"config_yaml":    "data_dir: " + tmpDir + "\nauto_start: false\nguest_enabled: false\nrouting_strategy: least-used\n",
	})
	if err != nil {
		t.Fatal(err)
	}

	got, err := cpa.CallSharedLibraryABISequence(dllPath, []struct {
		Method  string
		Payload string
	}{
		{Method: "plugin.register", Payload: string(regPayload)},
		{Method: "model.static", Payload: `{}`},
	})
	if err != nil {
		t.Fatalf("CallSharedLibraryABISequence failed: %v", err)
	}
	if !strings.Contains(got, `"ok":true`) || !strings.Contains(got, `"gemini-gif"`) || !strings.Contains(got, `"gemini-video-gif"`) || !strings.Contains(got, `"gemini-web2api-plus"`) {
		t.Fatalf("unexpected Windows DLL C ABI response from model.static: %s", got)
	}
	t.Logf("Windows DLL C ABI model.static verified cleanly (%d bytes)", len(got))
}
