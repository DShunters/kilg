// envfile.go — чтение и безопасное редактирование .env файла
// (AUD-37 Settings).
//
// Принципы безопасности записи (UpdateEnvFile):
//
//  1. Структура сохраняется: комментарии, порядок строк, кавычки
//     и инлайн-комментарии существующих строк не трогаются —
//     меняется только значение изменяемого ключа.
//  2. Атомарность: запись идёт во временный файл того же
//     каталога + os.Rename — сбой не оставляет半个 файла.
//  3. Файл не существует — создаётся с заголовком.
//  4. Ключ отсутствует — добавляется в конец с пометкой.

package config

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// envLineRe — разбор строки .env: префикс (отступ, export, KEY=)
// и остальная часть строки. Префикс сохраняется при замене.
var envLineRe = regexp.MustCompile(
	`^([ \t]*(?:export[ \t]+)?[A-Za-z_][A-Za-z0-9_]*[ \t]*=[ \t]?)(.*)$`,
)

// envKeyRe — извлечение имени ключа из префикса строки .env.
var envKeyRe = regexp.MustCompile(
	`^[ \t]*(?:export[ \t]+)?([A-Za-z_][A-Za-z0-9_]*)[ \t]*=`,
)

// ParseEnvFile читает .env файл в map KEY -> value.
//
// Поддерживаются: комментарии (#), пустые строки, кавычки
// (двойные и одинарные — снимаются), инлайн-комментарии
// (только для некавыченных значений, с обязательным пробелом
// перед #, как в dotenv-конвенции), префикс export.
// Последнее вхождение ключа побеждает (семантика shell source).
//
// Отсутствующий файл — пустая карта без ошибки (UI трактует
// это как «env-файл не создан»).
func ParseEnvFile(path string) (map[string]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return map[string]string{}, nil
		}

		return nil, fmt.Errorf("read env file: %w", err)
	}

	return parseEnvBytes(string(data)), nil
}

// parseEnvBytes — разбор содержимого .env (общий код для
// файла и строк).
func parseEnvBytes(content string) map[string]string {
	out := map[string]string{}

	for _, line := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}

		m := envLineRe.FindStringSubmatch(line)
		if m == nil {
			continue // мусорная строка — пропускаем
		}

		keyM := envKeyRe.FindStringSubmatch(m[1])
		if keyM == nil {
			continue
		}

		out[keyM[1]] = parseEnvValue(m[2])
	}

	return out
}

// parseEnvValue — значение из правой части строки: кавычки
// снимаются, инлайн-комментарий (для некавыченных) отбрасывается.
func parseEnvValue(rest string) string {
	rest = strings.TrimRight(rest, "\r")

	if len(rest) >= 2 && rest[0] == '"' && rest[len(rest)-1] == '"' {
		inner := rest[1 : len(rest)-1]
		// Экранированные последовательности внутри двойных
		// кавычек раскрываются минимально: \" и \\.
		inner = strings.ReplaceAll(inner, `\"`, `"`)

		return strings.ReplaceAll(inner, `\\`, `\`)
	}

	if len(rest) >= 2 && rest[0] == '\'' && rest[len(rest)-1] == '\'' {
		return rest[1 : len(rest)-1]
	}

	// Инлайн-комментарий: « #» вне кавычек (dotenv-конвенция).
	if idx := strings.Index(rest, " #"); idx >= 0 {
		rest = rest[:idx]
	}

	return strings.TrimSpace(rest)
}

// UpdateEnvFile применяет изменения ключей к .env файлу.
//
// Существующий ключ заменяется на месте (структура строки —
// отступ, export, инлайн-комментарий, стиль кавычек — сохраняется);
// отсутствующий добавляется в конец. Запись атомарная
// (temp + rename в том же каталоге).
func UpdateEnvFile(path string, changes map[string]string) error {
	if len(changes) == 0 {
		return nil
	}

	content, mode, exists, err := readEnvForWrite(path)
	if err != nil {
		return err
	}

	var lines []string
	if content != "" {
		lines = strings.Split(content, "\n")
	} else if exists {
		lines = []string{""}
	}

	if !exists {
		// Новый файл — заголовок-пояснение.
		lines = append(lines,
			"# KILG environment file (edited via UI /#/settings)",
			"",
		)
	}

	for key, value := range changes {
		lines = applyEnvChange(lines, key, value)
	}

	newContent := strings.Join(lines, "\n")

	return writeEnvAtomic(path, newContent, mode)
}

// applyEnvChange — применяет одно изменение к строкам файла:
// заменяет ВСЕ вхождения ключа (shell source даёт силу
// последнему вхождению — оставить дубликат со старым значением
// означало бы «тихо не применить» изменение; у владельца
// API_KEYS встречается дважды) либо добавляет ключ в конец.
func applyEnvChange(lines []string, key string, value string) []string {
	replaced := false

	for i, line := range lines {
		m := envLineRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}

		keyM := envKeyRe.FindStringSubmatch(m[1])
		if keyM == nil || keyM[1] != key {
			continue
		}

		lines[i] = rebuildEnvLine(m[1], m[2], value)
		replaced = true
	}

	if replaced {
		return lines
	}

	// Ключа нет в файле — добавляем в конец.
	return append(lines, fmt.Sprintf("%s=%s", key, formatEnvValue(value, false)))
}

// readEnvForWrite — содержимое файла, режим и флаг
// существования; отсутствующий файл — пустое содержимое и 0644.
func readEnvForWrite(
	path string,
) (content string, mode os.FileMode, exists bool, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return "", 0o644, false, nil
		}

		return "", 0, false, fmt.Errorf("read env file: %w", err)
	}

	info, statErr := os.Stat(path)
	if statErr != nil {
		return string(data), 0o644, true, nil
	}

	return string(data), info.Mode().Perm(), true, nil
}

// rebuildEnvLine — пересобирает строку KEY=... с новым значением,
// сохраняя префикс, стиль кавычек и инлайн-комментарий.
func rebuildEnvLine(prefix string, oldRest string, newValue string) string {
	oldRest = strings.TrimRight(oldRest, "\r")

	if isQuotedEnvValue(oldRest) {
		return rebuildQuotedLine(prefix, oldRest, newValue)
	}

	return rebuildPlainLine(prefix, oldRest, newValue)
}

// isQuotedEnvValue — значение в кавычках (двойных или одинарных).
func isQuotedEnvValue(rest string) bool {
	if len(rest) < 2 {
		return false
	}

	first := rest[0]

	return (first == '"' && rest[len(rest)-1] == '"') ||
		(first == '\'' && rest[len(rest)-1] == '\'')
}

// rebuildQuotedLine — замена в кавыченном стиле (кавычки и
// хвостовой комментарий сохраняются).
func rebuildQuotedLine(prefix string, oldRest string, newValue string) string {
	quote := string(oldRest[0])
	tail := ""

	// Инлайн-комментарий после закрывающей кавычки.
	if after := oldRest[len(oldRest)-1+1:]; strings.HasPrefix(strings.TrimSpace(after), "#") {
		tail = " " + strings.TrimSpace(after)
	}

	escaped := newValue
	if quote == `"` {
		escaped = strings.ReplaceAll(escaped, `\`, `\\`)
		escaped = strings.ReplaceAll(escaped, `"`, `\"`)
	}

	return prefix + quote + escaped + quote + tail
}

// rebuildPlainLine — замена в некавыченном стиле; значение со
// спецсимволами берётся в кавычки.
func rebuildPlainLine(prefix string, oldRest string, newValue string) string {
	tail := ""
	if idx := strings.Index(oldRest, " #"); idx >= 0 {
		tail = oldRest[idx:]
	}

	needsQuote := strings.ContainsAny(newValue, `#"'|; `) ||
		strings.TrimSpace(newValue) != newValue || newValue == ""

	return prefix + formatEnvValue(newValue, needsQuote) + tail
}

// formatEnvValue — значение для записи: кавычки при необходимости.
func formatEnvValue(value string, force bool) string {
	if !force {
		return value
	}

	escaped := strings.ReplaceAll(value, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `"`, `\"`)

	return `"` + escaped + `"`
}

// writeEnvAtomic — атомарная запись: temp файл в том же
// каталоге + rename.
func writeEnvAtomic(path string, content string, mode os.FileMode) error {
	dir := filepath.Dir(path)

	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp.*")
	if err != nil {
		return fmt.Errorf("create temp env file: %w", err)
	}

	tmpName := tmp.Name()

	if _, err := tmp.WriteString(content); err != nil {
		tmp.Close()
		os.Remove(tmpName)

		return fmt.Errorf("write temp env file: %w", err)
	}

	if err := tmp.Chmod(mode); err != nil {
		// На некоторых ФС chmod не поддерживается — не фатально.
		_ = err
	}

	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("close temp env file: %w", err)
	}

	if err := os.Rename(tmpName, path); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("rename env file: %w", err)
	}

	return nil
}
