package main

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadConfigurationUsesDefaultsAndFlags(t *testing.T) {
	config, err := loadConfiguration([]string{
		"-listen", "127.0.0.1:7000",
		"-max-backends", "4",
		"-drain-timeout", "2s",
	}, "environment-password")
	if err != nil {
		t.Fatalf("load configuration: %v", err)
	}
	if config.ListenAddress != "127.0.0.1:7000" || config.AdminAddress != "127.0.0.1:8080" {
		t.Fatalf("listen addresses = %q, %q", config.ListenAddress, config.AdminAddress)
	}
	if config.Proxy.MaxBackends != 4 || config.Proxy.DrainTimeout != 2*time.Second {
		t.Fatalf("proxy limits = %d backends, %s drain", config.Proxy.MaxBackends, config.Proxy.DrainTimeout)
	}
	if config.Proxy.BackendPassword != "environment-password" {
		t.Fatal("environment backend password was not used as the default")
	}
	if config.LogFormat != "json" || config.LogLevel != slog.LevelInfo {
		t.Fatalf("logging = %s at %s", config.LogFormat, config.LogLevel)
	}
}

func TestLoadConfigurationFileWithFlagOverrides(t *testing.T) {
	path := writeTestConfiguration(t, `{
  "listen": "127.0.0.1:7100",
  "admin_listen": "127.0.0.1:8100",
  "backend_password": "file-password",
  "max_backends": 3,
  "pool_acquire_timeout": "7s",
  "log_level": "warn",
  "log_format": "text"
}`)
	config, err := loadConfiguration([]string{
		"-config", path,
		"-listen", "127.0.0.1:7200",
		"-max-backends", "5",
	}, "environment-password")
	if err != nil {
		t.Fatalf("load configuration: %v", err)
	}
	if config.ListenAddress != "127.0.0.1:7200" || config.AdminAddress != "127.0.0.1:8100" {
		t.Fatalf("listen addresses = %q, %q", config.ListenAddress, config.AdminAddress)
	}
	if config.Proxy.BackendPassword != "file-password" || config.Proxy.MaxBackends != 5 {
		t.Fatalf("file and flag overrides were not applied: password=%q max=%d", config.Proxy.BackendPassword, config.Proxy.MaxBackends)
	}
	if config.Proxy.PoolAcquireTimeout != 7*time.Second || config.LogLevel != slog.LevelWarn || config.LogFormat != "text" {
		t.Fatalf("loaded values = timeout %s, logging %s at %s", config.Proxy.PoolAcquireTimeout, config.LogFormat, config.LogLevel)
	}
}

func TestProtocolDebugEnablesDebugLogging(t *testing.T) {
	config, err := loadConfiguration([]string{"-protocol-debug"}, "")
	if err != nil {
		t.Fatalf("load configuration: %v", err)
	}
	if config.LogLevel != slog.LevelDebug {
		t.Fatalf("log level = %s, want debug", config.LogLevel)
	}
}

func TestLoadConfigurationRejectsInvalidInput(t *testing.T) {
	unsafePath := filepath.Join(t.TempDir(), "unsafe.json")
	if err := os.WriteFile(unsafePath, []byte(`{}`), 0o644); err != nil {
		t.Fatalf("write unsafe configuration: %v", err)
	}
	if err := os.Chmod(unsafePath, 0o644); err != nil {
		t.Fatalf("set unsafe configuration permissions: %v", err)
	}
	unknownPath := writeTestConfiguration(t, `{"unknown_option": true}`)
	symlinkPath := filepath.Join(t.TempDir(), "linked.json")
	if err := os.Symlink(unknownPath, symlinkPath); err != nil {
		t.Fatalf("create configuration symlink: %v", err)
	}

	tests := []struct {
		name      string
		arguments []string
	}{
		{name: "unsafe file", arguments: []string{"-config", unsafePath}},
		{name: "symbolic link", arguments: []string{"-config", symlinkPath}},
		{name: "unknown file option", arguments: []string{"-config", unknownPath}},
		{name: "invalid listen", arguments: []string{"-listen", "invalid"}},
		{name: "trust on non-loopback", arguments: []string{"-listen", "0.0.0.0:6432"}},
		{name: "invalid duration", arguments: []string{"-drain-timeout", "later"}},
		{name: "invalid log format", arguments: []string{"-log-format", "binary"}},
		{name: "unknown flag", arguments: []string{"-does-not-exist"}},
		{name: "duplicate config", arguments: []string{"-config", unknownPath, "-config", unknownPath}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := loadConfiguration(test.arguments, ""); err == nil {
				t.Fatal("loadConfiguration accepted invalid input")
			}
		})
	}
}

func writeTestConfiguration(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pgobouncer.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write configuration: %v", err)
	}
	return path
}
