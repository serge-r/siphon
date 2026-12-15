package collector

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeExampleConfigWithPassword(t *testing.T, password string) string {
	t.Helper()
	example, err := os.ReadFile(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatalf("read example config: %v", err)
	}
	data := strings.Replace(string(example), "password: pass", "password: "+password, 1)
	if data == string(example) {
		t.Fatal("example config has no `password: pass` to replace")
	}
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func kafkaPassword(t *testing.T, cfg Config) string {
	t.Helper()
	for _, output := range cfg.Outputs {
		if output.Type == "kafka" {
			return output.Config.SASL.Password
		}
	}
	t.Fatal("no kafka output in the example config")
	return ""
}

func TestLoadConfigExpandsEnv(t *testing.T) {
	t.Setenv("SIPHON_TEST_PASSWORD", "s3cret")
	path := writeExampleConfigWithPassword(t, "${SIPHON_TEST_PASSWORD}")

	cfg, err := LoadConfig(path, true)
	if err != nil {
		t.Fatalf("LoadConfig() error = %v", err)
	}
	if got := kafkaPassword(t, cfg); got != "s3cret" {
		t.Errorf("password = %q, want s3cret", got)
	}
}

func TestLoadConfigWithoutEnvExpandKeepsRefs(t *testing.T) {
	t.Setenv("SIPHON_TEST_PASSWORD", "s3cret")
	path := writeExampleConfigWithPassword(t, "${SIPHON_TEST_PASSWORD}")

	cfg, err := LoadConfig(path, false)
	if err != nil {
		t.Fatalf("LoadConfig() error = %v", err)
	}
	if got := kafkaPassword(t, cfg); got != "${SIPHON_TEST_PASSWORD}" {
		t.Errorf("password = %q, want the reference left as written", got)
	}
}
