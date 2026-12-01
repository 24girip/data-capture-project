package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/joho/godotenv"
)

func TestLoadEnvFallbackFromExplicitDir(t *testing.T) {
	tmpDir := t.TempDir()
	envPath := filepath.Join(tmpDir, ".env")
	if err := os.WriteFile(envPath, []byte("STOCKBIT_TEST_FALLBACK_KEY=from_exe_dir\n"), 0o600); err != nil {
		t.Fatalf("write temp .env: %v", err)
	}
	t.Setenv("STOCKBIT_TEST_FALLBACK_KEY", "")
	_ = os.Unsetenv("STOCKBIT_TEST_FALLBACK_KEY")

	if err := godotenv.Load(envPath); err != nil {
		t.Fatalf("godotenv.Load(%q): %v", envPath, err)
	}
	if got := os.Getenv("STOCKBIT_TEST_FALLBACK_KEY"); got != "from_exe_dir" {
		t.Fatalf("STOCKBIT_TEST_FALLBACK_KEY = %q, want %q", got, "from_exe_dir")
	}
}
