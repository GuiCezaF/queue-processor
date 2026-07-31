package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadUsesDefaultsAndAutoDetectsONNXRuntime(t *testing.T) {
	workingDirectory, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	temp := t.TempDir()
	if err := os.MkdirAll(filepath.Join(temp, "assets", "models"), 0o755); err != nil {
		t.Fatal(err)
	}
	model := filepath.Join(temp, "assets", "models", "emotion_model.onnx")
	runtime := filepath.Join(temp, "libonnxruntime.so.1")
	writeArtifact(t, model)
	writeArtifact(t, runtime)
	if err := os.Chdir(temp); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(workingDirectory) })

	t.Setenv("HTTP_ADDR", "")
	t.Setenv("RABBITMQ_CONN", "amqp://example")
	t.Setenv("POSTGRES_CONN", "postgres://example")
	t.Setenv("MODEL_PATH", "")
	t.Setenv("ONNXRUNTIME_SHARED_LIBRARY_PATH", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Fatalf("HTTPAddr = %q, want :8080", cfg.HTTPAddr)
	}
	if cfg.ModelPath != defaultModelPath {
		t.Fatalf("ModelPath = %q, want %q", cfg.ModelPath, defaultModelPath)
	}
	if cfg.RuntimeLibraryPath != "libonnxruntime.so.1" {
		t.Fatalf("RuntimeLibraryPath = %q, want auto-detected path", cfg.RuntimeLibraryPath)
	}
}

func TestLoadUsesExplicitArtifactPaths(t *testing.T) {
	model := filepath.Join(t.TempDir(), "custom.onnx")
	runtime := filepath.Join(t.TempDir(), "custom-runtime.so")
	writeArtifact(t, model)
	writeArtifact(t, runtime)
	t.Setenv("HTTP_ADDR", "127.0.0.1:9090")
	t.Setenv("RABBITMQ_CONN", "amqp://example")
	t.Setenv("POSTGRES_CONN", "postgres://example")
	t.Setenv("MODEL_PATH", model)
	t.Setenv("ONNXRUNTIME_SHARED_LIBRARY_PATH", runtime)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.ModelPath != model || cfg.RuntimeLibraryPath != runtime {
		t.Fatalf("artifact paths = %q, %q", cfg.ModelPath, cfg.RuntimeLibraryPath)
	}
}

func TestValidateRejectsMissingConnectionsAndInvalidHTTPAddress(t *testing.T) {
	model, runtime := validArtifacts(t)
	cfg := Config{
		HTTPAddr:           ":8080",
		ModelPath:          model,
		RuntimeLibraryPath: runtime,
	}
	if err := Validate(cfg); err == nil ||
		!strings.Contains(err.Error(), "RABBITMQ_CONN") ||
		!strings.Contains(err.Error(), "POSTGRES_CONN") {
		t.Fatalf("Validate() error = %v, want both missing connections", err)
	}

	cfg.RabbitMQConn = "amqp://example"
	cfg.PostgresConn = "postgres://example"
	cfg.HTTPAddr = "localhost"
	if err := Validate(cfg); err == nil || !strings.Contains(err.Error(), "HTTP_ADDR") {
		t.Fatalf("Validate() error = %v, want invalid HTTP address", err)
	}
}

func TestValidateRejectsMissingArtifactsAndDirectories(t *testing.T) {
	model, runtime := validArtifacts(t)
	base := Config{
		HTTPAddr:           ":8080",
		RabbitMQConn:       "amqp://example",
		PostgresConn:       "postgres://example",
		ModelPath:          model,
		RuntimeLibraryPath: runtime,
	}
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{
			name: "missing model",
			mutate: func(cfg *Config) {
				cfg.ModelPath = filepath.Join(t.TempDir(), "missing.onnx")
			},
		},
		{
			name:   "model directory",
			mutate: func(cfg *Config) { cfg.ModelPath = t.TempDir() },
		},
		{
			name: "missing runtime",
			mutate: func(cfg *Config) {
				cfg.RuntimeLibraryPath = filepath.Join(t.TempDir(), "missing.so")
			},
		},
		{
			name:   "runtime directory",
			mutate: func(cfg *Config) { cfg.RuntimeLibraryPath = t.TempDir() },
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := base
			test.mutate(&cfg)
			if err := Validate(cfg); err == nil {
				t.Fatal("Validate() error = nil, want artifact rejection")
			}
		})
	}
}

func validArtifacts(t *testing.T) (string, string) {
	t.Helper()
	model := filepath.Join(t.TempDir(), "model.onnx")
	runtime := filepath.Join(t.TempDir(), "runtime.so")
	writeArtifact(t, model)
	writeArtifact(t, runtime)
	return model, runtime
}

func writeArtifact(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("artifact"), 0o600); err != nil {
		t.Fatalf("write artifact: %v", err)
	}
}
