package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// inTempDir runs the test in an empty dir so a real .env can't leak in.
func inTempDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Chdir(dir)
	return dir
}

func TestDefaults(t *testing.T) {
	inTempDir(t)

	c, err := Load(nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.Worker.Addr != "localhost:5555" || c.Manager.Addr != "localhost:5556" {
		t.Fatalf("addrs: %+v", c)
	}
	if len(c.Manager.Workers) != 1 || c.Manager.Workers[0] != "localhost:5555" {
		t.Fatalf("workers default to the local worker, got %v", c.Manager.Workers)
	}
	if c.Manager.UpdateEvery != 5*time.Second {
		t.Fatalf("update every: %s", c.Manager.UpdateEvery)
	}
}

func TestPriority(t *testing.T) {
	dir := inTempDir(t)
	// .env sets all three; env overrides one, a flag overrides another.
	os.WriteFile(filepath.Join(dir, ".env"), []byte(
		"ORCTOR_WORKER_NAME=from-dotenv\n"+
			"ORCTOR_WORKER_ADDR=localhost:6001\n"+
			"ORCTOR_MANAGER_ADDR=localhost:6002\n"), 0o600)
	t.Setenv("ORCTOR_WORKER_ADDR", "localhost:7001")

	c, err := Load([]string{"-manager-addr", "localhost:8002"})
	if err != nil {
		t.Fatal(err)
	}
	if c.Worker.Name != "from-dotenv" {
		t.Errorf(".env should apply: %q", c.Worker.Name)
	}
	if c.Worker.Addr != "localhost:7001" {
		t.Errorf("env should beat .env: %q", c.Worker.Addr)
	}
	if c.Manager.Addr != "localhost:8002" {
		t.Errorf("flag should beat everything: %q", c.Manager.Addr)
	}
}

func TestWorkersList(t *testing.T) {
	inTempDir(t)
	t.Setenv("ORCTOR_MANAGER_WORKERS", " a:1, b:2 ,,")

	c, err := Load(nil)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(c.Manager.Workers, "|") != "a:1|b:2" {
		t.Fatalf("got %v", c.Manager.Workers)
	}
}

func TestValidateReportsAllErrors(t *testing.T) {
	inTempDir(t)
	t.Setenv("ORCTOR_WORKER_ADDR", "5555")    // no host:port
	t.Setenv("ORCTOR_MANAGER_ADDR", "5555")   // also bad
	t.Setenv("ORCTOR_MANAGER_WORKERS", "x:1") // fine

	_, err := Load(nil)
	if err == nil {
		t.Fatal("want error")
	}
	for _, want := range []string{"worker address", "manager address", "both listen"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error should mention %q: %v", want, err)
		}
	}
}

func TestBadDuration(t *testing.T) {
	inTempDir(t)
	t.Setenv("ORCTOR_MANAGER_UPDATE_EVERY", "5")

	if _, err := Load(nil); err == nil || !strings.Contains(err.Error(), "5s") {
		t.Fatalf("want a hint about the format, got %v", err)
	}
}
