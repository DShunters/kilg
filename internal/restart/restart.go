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

// executablePath — косвенный вызов os.Executable; заменяется
// в тестах для симуляции ошибки получения пути.
var executablePath = os.Executable

// execSystem — косвенный вызов syscall.Exec; заменяется в тестах,
// чтобы не заменять образ процесса тестового бинарника.
var execSystem = syscall.Exec

// Exec заменяет образ процесса собой же (syscall.Exec):
// fd лога и переменные окружения процесса наследуются, пулы
// соединений должны быть закрыты вызывающей стороной ДО этого
// вызова. Ошибка Exec логируется — процесс тогда завершается
// обычным образом (fallback без перезапуска).
func Exec(log *slog.Logger, component string) {
	exe, err := executablePath()
	if err != nil {
		log.Error("restart: executable path", "err", err)
		return
	}

	restart(log, component, exe)
}

// restart — тестируемое ядро Exec: логирует намерение и заменяет
// образ процесса; ошибки syscall.Exec логируются без паники.
func restart(log *slog.Logger, component, exe string) {
	log.Info("restarting", "component", component, "exe", exe)

	if err := execSystem(exe, os.Args, os.Environ()); err != nil {
		log.Error("restart: exec", "err", err)
	}
}
