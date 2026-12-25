// SPDX-License-Identifier: Apache-2.0

package restart

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"
)

const (
	envHelper = "RESTART_TEST_HELPER"
	envStage  = "RESTART_TEST_STAGE"
)

// TestMain позволяет тестовому бинарнику работать как "компонент",
// который перезапускает сам себя.
func TestMain(m *testing.M) {
	if os.Getenv(envHelper) == "1" {
		runHelper()
		return
	}

	os.Exit(m.Run())
}

func runHelper() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))

	switch os.Getenv(envStage) {
	case "":
		// Первый запуск: помечаем стадию и перезапускаемся.
		os.Setenv(envStage, "restarted")
		Exec(log, "test-component")
		// Сюда попадаем только при неудачном Exec.
		os.Stdout.WriteString("EXEC_FAILED\n")
		os.Exit(3)
	case "restarted":
		// Образ заменён, окружение унаследовано.
		os.Stdout.WriteString("RESTARTED_OK\n")
		os.Exit(0)
	}

	os.Exit(4)
}

func TestExec_ReplacesProcessImage(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^$")

	cmd.Env = append(os.Environ(), envHelper+"=1")

	var stdout, stderr bytes.Buffer

	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		t.Fatalf("helper failed: %v\nstdout: %s\nstderr: %s", err, stdout.String(), stderr.String())
	}

	if !strings.Contains(stdout.String(), "RESTARTED_OK") {
		t.Fatalf("process was not re-executed, stdout: %q", stdout.String())
	}

	if strings.Contains(stdout.String(), "EXEC_FAILED") {
		t.Fatalf("unexpected fallback, stdout: %q", stdout.String())
	}
}

func TestExec_LogsRestarting(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^$")

	cmd.Env = append(os.Environ(), envHelper+"=1")

	var stderr bytes.Buffer

	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		t.Fatalf("helper failed: %v\nstderr: %s", err, stderr.String())
	}

	out := stderr.String()
	for _, want := range []string{"restarting", "component=test-component", "exe="} {
		if !strings.Contains(out, want) {
			t.Errorf("log missing %q, got: %s", want, out)
		}
	}
}

// newTestLogger возвращает логгер, пишущий в buf (для проверок).
func newTestLogger(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(buf, nil))
}

// TestExecExecutablePathError — ошибка os.Executable логируется,
// exec не вызывается.
func TestExecExecutablePathError(t *testing.T) {
	origPath, origExec := executablePath, execSystem
	defer func() {
		executablePath, execSystem = origPath, origExec
	}()

	executablePath = func() (string, error) {
		return "", errors.New("no exe")
	}

	execCalled := false

	execSystem = func(string, []string, []string) error {
		execCalled = true

		return nil
	}

	var buf bytes.Buffer

	Exec(newTestLogger(&buf), "gateway")

	if execCalled {
		t.Error("exec must not be called on executable path error")
	}

	if !strings.Contains(buf.String(), "executable path") {
		t.Errorf("log = %q, want executable path error", buf.String())
	}
}

// TestExecExecError — syscall.Exec с несуществующим путём возвращает
// ошибку, которая логируется (fallback без перезапуска).
func TestExecExecError(t *testing.T) {
	origPath, origExec := executablePath, execSystem
	defer func() {
		executablePath, execSystem = origPath, origExec
	}()

	executablePath = func() (string, error) {
		return "/nonexistent/kilg-binary", nil
	}

	// Реальный syscall.Exec: путь не существует -> ошибка.
	var buf bytes.Buffer

	Exec(newTestLogger(&buf), "worker")

	out := buf.String()

	if !strings.Contains(out, "restarting") {
		t.Errorf("log = %q, want restarting line", out)
	}

	if !strings.Contains(out, "restart: exec") {
		t.Errorf("log = %q, want exec error", out)
	}
}

// TestRestartPassesProcessContext — restart передаёт в execSystem
// текущие os.Args и os.Environ и логирует компонент с путём.
func TestRestartPassesProcessContext(t *testing.T) {
	origExec := execSystem
	defer func() {
		execSystem = origExec
	}()

	var (
		gotExe     string
		gotArgs    []string
		gotEnviron []string
	)

	execSystem = func(exe string, args, environ []string) error {
		gotExe, gotArgs, gotEnviron = exe, args, environ

		return nil
	}

	var buf bytes.Buffer

	restart(newTestLogger(&buf), "gateway", "/usr/bin/kilg")

	if gotExe != "/usr/bin/kilg" {
		t.Errorf("exe = %q", gotExe)
	}

	if len(gotArgs) != len(os.Args) {
		t.Errorf("args = %v, want os.Args", gotArgs)
	}

	if len(gotEnviron) == 0 {
		t.Error("environ must not be empty")
	}

	out := buf.String()

	if !strings.Contains(out, "restarting") ||
		!strings.Contains(out, "gateway") ||
		!strings.Contains(out, "/usr/bin/kilg") {
		t.Errorf("log = %q, want restart info line", out)
	}
}
