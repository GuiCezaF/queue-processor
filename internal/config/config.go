package config

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const defaultModelPath = "./assets/models/emotion_model.onnx"

type Config struct {
	HTTPAddr           string
	RabbitMQConn       string
	PostgresConn       string
	ModelPath          string
	RuntimeLibraryPath string
}

func Load() (Config, error) {
	runtimePath, err := runtimeLibraryPath()
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		HTTPAddr:           getEnv("HTTP_ADDR", ":8080"),
		RabbitMQConn:       os.Getenv("RABBITMQ_CONN"),
		PostgresConn:       os.Getenv("POSTGRES_CONN"),
		ModelPath:          getEnv("MODEL_PATH", defaultModelPath),
		RuntimeLibraryPath: runtimePath,
	}
	if err := Validate(cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate rejects invalid configuration before the runtime acquires resources.
func Validate(cfg Config) error {
	var missing []string
	if strings.TrimSpace(cfg.RabbitMQConn) == "" {
		missing = append(missing, "RABBITMQ_CONN")
	}
	if strings.TrimSpace(cfg.PostgresConn) == "" {
		missing = append(missing, "POSTGRES_CONN")
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required configuration: %s", strings.Join(missing, ", "))
	}

	if err := validateHTTPAddr(cfg.HTTPAddr); err != nil {
		return err
	}
	if err := validateFile("model", cfg.ModelPath); err != nil {
		return err
	}
	return validateFile("ONNX Runtime shared library", cfg.RuntimeLibraryPath)
}

func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func runtimeLibraryPath() (string, error) {
	if path := os.Getenv("ONNXRUNTIME_SHARED_LIBRARY_PATH"); path != "" {
		return path, nil
	}
	for _, candidate := range sharedLibraryCandidates() {
		if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() {
			return candidate, nil
		}
	}
	return "", fmt.Errorf(
		"ONNX Runtime shared library not found; set ONNXRUNTIME_SHARED_LIBRARY_PATH",
	)
}

func sharedLibraryCandidates() []string {
	directories := []string{
		".",
		"./assets",
		"/usr/lib",
		"/usr/local/lib",
		"/usr/lib/x86_64-linux-gnu",
	}
	names := []string{"onnxruntime.so", "libonnxruntime.so", "libonnxruntime.so.1"}
	var candidates []string
	for _, directory := range directories {
		for _, name := range names {
			candidates = append(candidates, filepath.Join(directory, name))
		}
		matches, _ := filepath.Glob(filepath.Join(directory, "libonnxruntime.so.*"))
		candidates = append(candidates, matches...)
	}
	return candidates
}

func validateHTTPAddr(addr string) error {
	if strings.TrimSpace(addr) == "" {
		return fmt.Errorf("invalid HTTP_ADDR %q: address is required", addr)
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid HTTP_ADDR %q: %w", addr, err)
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return fmt.Errorf(
			"invalid HTTP_ADDR %q: port must be between 1 and 65535",
			addr,
		)
	}
	return nil
}

func validateFile(name, path string) error {
	if strings.TrimSpace(path) == "" {
		return fmt.Errorf("%s path is required", name)
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("validate %s path %q: %w", name, path, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf(
			"validate %s path %q: path is not a regular file",
			name,
			path,
		)
	}
	return nil
}
