// SPDX-License-Identifier: Apache-2.0

// Package restart — единый механизм бесшовного перезапуска
// компонента из UI (AUD-41): drain выполняется вызывающей
// стороной (gracefulStop), Exec лишь заменяет образ процесса.
package restart

import (
	"log/slog"
	"os"
	"syscall"
)

// Exec заменяет образ процесса собой же (syscall.Exec):
// fd лога и переменные окружения процесса наследуются, пулы
// соединений должны быть закрыты вызывающей стороной ДО этого
// вызова. Ошибка Exec логируется — процесс тогда завершается
// обычным образом (fallback без перезапуска).
func Exec(log *slog.Logger, component string) {
	exe, err := os.Executable()
	if err != nil {
		log.Error("restart: executable path", "err", err)
		return
	}

	log.Info("restarting", "component", component, "exe", exe)

	if err := syscall.Exec(exe, os.Args, os.Environ()); err != nil {
		log.Error("restart: exec", "err", err)
	}
}
