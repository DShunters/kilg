// settings.go — страница настроек (AUD-37): GET/PUT
// /ui/api/settings.
//
// Источник истины для отображения — эффективные значения:
// переменные окружения процесса (то, что реально работает
// сейчас), затем .env файл, затем дефолт реестра. Для записи
// (PUT) значения сохраняются в .env файл; hot-применимые поля
// (LOG_LEVEL) дополнительно применяются к работающему процессу.
//
// Безопасность секретов:
//   - GET НИКОГДА не отдаёт значения secret-полей — только флаг
//     set и маскировку «•••last3»;
//   - PUT с пустым secret-полем = «без изменений» (значение не
//     затирается);
//   - секреты не логируются.

package ui

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/config"
)

// maxSettingsBody — лимит тела PUT /ui/api/settings.
const maxSettingsBody = 64 << 10 // 64 KiB

// SettingsField — поле настроек в GET-ответе.
type SettingsField struct {
	config.FieldMeta
	Value  string `json:"value"`            // не-секрет: текущее значение
	Set    bool   `json:"set"`              // секрет: задано ли значение
	Masked string `json:"masked,omitempty"` // секрет: «•••last3»
}

// SettingsResponse — GET /ui/api/settings.
type SettingsResponse struct {
	EnvFile       string          `json:"env_file"`
	EnvFileExists bool            `json:"env_file_exists"`
	Fields        []SettingsField `json:"fields"`
}

// SettingsSaveRequest — тело PUT /ui/api/settings.
type SettingsSaveRequest struct {
	Values map[string]string `json:"values"`
}

// SettingsSaveResponse — PUT /ui/api/settings.
type SettingsSaveResponse struct {
	Saved           []string          `json:"saved"`
	HotApplied      []string          `json:"hot_applied"`
	RestartRequired []string          `json:"restart_required"`
	Skipped         []string          `json:"skipped"` // пустой секрет = без изменений
	Errors          map[string]string `json:"errors,omitempty"`
	EnvFile         string            `json:"env_file"`
}

// handleSettings — диспетчер метода /ui/api/settings (cyclop:
// вложенный switch вынесен из handleAPI).
func (s *Server) handleSettings(
	w http.ResponseWriter,
	r *http.Request,
) {
	switch r.Method {
	case http.MethodGet:
		s.handleSettingsGet(w, r)
	case http.MethodPut:
		s.handleSettingsPut(w, r)
	default:
		s.requireMethod(w, r, http.MethodGet)
	}
}

// handleSettingsGet — текущие значения всех полей (секрет
// замаскирован) + metadata реестра.
func (s *Server) handleSettingsGet(
	w http.ResponseWriter,
	r *http.Request,
) {
	if !s.requireSession(w, r) {
		return
	}

	envMap, err := config.ParseEnvFile(s.cfg.EnvFile)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "env file: "+err.Error())
		return
	}

	_, statErr := os.Stat(s.cfg.EnvFile)

	resp := SettingsResponse{
		EnvFile:       s.cfg.EnvFile,
		EnvFileExists: statErr == nil,
		Fields:        make([]SettingsField, 0, 32),
	}

	for _, meta := range config.FieldRegistry() {
		value := effectiveSettingValue(meta.Key, envMap, meta.Default)

		field := SettingsField{FieldMeta: meta}

		if meta.Secret {
			field.Set = value != ""
			field.Masked = maskSecret(value)
			// Value остаётся пустым — секрет не отдаём.
		} else {
			// AUD-40: составные секреты (api_key внутри
			// EMBEDDING_PROVIDERS / PROVIDER_METRICS_TARGETS)
			// маскируются так же, как secret-поля.
			field.Value = config.MaskCompositeSecret(meta.Key, value)
		}

		resp.Fields = append(resp.Fields, field)
	}

	writeJSON(w, http.StatusOK, resp)
}

// effectiveSettingValue — эффективное значение: env процесса →
// .env файл → дефолт реестра.
func effectiveSettingValue(
	key string,
	envMap map[string]string,
	def string,
) string {
	// Переменная процесса имеет приоритет: это то, что реально
	// работает в запущенном gateway. Пустое значение env —
	// осознанная установка (напр. API_KEYS= — auth выключен),
	// поэтому используем LookupEnv.
	if v, ok := os.LookupEnv(key); ok {
		return v
	}

	if v, ok := envMap[key]; ok {
		return v
	}

	return def
}

// maskSecret — маскировка секрета: «•••» + последние 3 символа.
func maskSecret(v string) string {
	// AUD-40: единая маска секретов в config (составные
	// значения и secret-поля).
	return config.MaskSecret(v)
}

// handleSettingsPut — сохранение изменений в .env + hot-apply.
//
// Семантика атомарная: если хоть одно поле не прошло валидацию —
// файл НЕ изменяется (422 + карта ошибок по ключам). Пустое
// значение secret-поля означает «без изменений» и в изменения не
// попадает.
func (s *Server) handleSettingsPut(
	w http.ResponseWriter,
	r *http.Request,
) {
	if !s.requireSession(w, r) {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxSettingsBody)

	var req SettingsSaveRequest

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid json body")
		return
	}

	if len(req.Values) == 0 {
		writeJSONError(w, http.StatusBadRequest, "values are required")
		return
	}

	// Детерминированный порядок обработки.
	keys := make([]string, 0, len(req.Values))
	for k := range req.Values {
		keys = append(keys, k)
	}

	sort.Strings(keys)

	changes, skipped, errorsMap := validateSettingsChanges(
		keys, s.inheritCompositeSecrets(req.Values),
	)

	// AUD-41: после записи .env синхронизируем env процесса —
	// иначе перезапуск (syscall.Exec наследует env процесса)
	// поднял бы старые значения restart-required ключей.

	for k, v := range changes {
		_ = os.Setenv(k, v)
	}

	resp := SettingsSaveResponse{
		Saved:           []string{},
		HotApplied:      []string{},
		RestartRequired: []string{},
		Skipped:         skipped,
		Errors:          errorsMap,
		EnvFile:         s.cfg.EnvFile,
	}

	// Атомарность: любая ошибка валидации → 422, файл не трогаем.
	if len(errorsMap) > 0 {
		writeJSON(w, http.StatusUnprocessableEntity, resp)
		return
	}

	if len(changes) == 0 {
		writeJSON(w, http.StatusOK, resp)
		return
	}

	if err := config.UpdateEnvFile(s.cfg.EnvFile, changes); err != nil {
		writeJSONError(w, http.StatusInternalServerError, "env file: "+err.Error())
		return
	}

	s.recordSavedChanges(&resp, keys, changes)

	writeJSON(w, http.StatusOK, resp)
}

// inheritCompositeSecrets — AUD-40: пустой api_key в
// составных значениях означает «сохранить текущий» (семантика
// secret-полей): embedding-провайдеры наследуют ключ по name,
// цели скрапа — по provider.
func (s *Server) inheritCompositeSecrets(
	values map[string]string,
) map[string]string {
	out := make(map[string]string, len(values))

	envMap, err := config.ParseEnvFile(s.cfg.EnvFile)
	if err != nil {
		return values
	}

	for k, v := range values {
		switch k {
		case "EMBEDDING_PROVIDERS":
			out[k] = inheritEmbedKeys(
				v, s.currentValue(k, envMap),
			)
		case "PROVIDER_METRICS_TARGETS":
			out[k] = inheritTargetKeys(
				v, s.currentValue(k, envMap),
			)
		default:
			out[k] = v
		}
	}

	return out
}

// currentValue — эффективное текущее значение ключа.
func (s *Server) currentValue(
	key string,
	envMap map[string]string,
) string {
	meta, ok := config.FieldMetaByKey(key)
	if !ok {
		return ""
	}

	return effectiveSettingValue(key, envMap, meta.Default)
}

// inheritEmbedKeys подставляет текущие api_key провайдеров,
// где в новом JSON ключ пуст.
func inheritEmbedKeys(newRaw string, current string) string {
	newRaw = strings.TrimSpace(newRaw)
	if newRaw == "" {
		return newRaw
	}

	newSpecs, err := config.ParseEmbeddingProviders(newRaw)
	if err != nil {
		return newRaw // валидация сообщит об ошибке
	}

	currentSpecs, err := config.ParseEmbeddingProviders(current)
	if err != nil {
		return newRaw
	}

	byName := make(map[string]string, len(currentSpecs))
	for _, spec := range currentSpecs {
		byName[spec.Name] = spec.APIKey
	}

	for i := range newSpecs {
		if newSpecs[i].APIKey == "" {
			newSpecs[i].APIKey = byName[newSpecs[i].Name]
		}
	}

	data, merr := json.Marshal(newSpecs)
	if merr != nil {
		return newRaw
	}

	return string(data)
}

// inheritTargetKeys подставляет текущие api_key целей,
// где ключ пуст (3-я часть или отсутствующая).
func inheritTargetKeys(newRaw string, current string) string {
	newRaw = strings.TrimSpace(newRaw)
	if newRaw == "" {
		return newRaw
	}

	currentByKey := make(map[string]string)

	for _, seg := range strings.Split(current, ";") {
		parts := strings.Split(strings.TrimSpace(seg), "|")
		if len(parts) >= 3 && strings.TrimSpace(parts[2]) != "" {
			currentByKey[strings.TrimSpace(parts[0])] =
				strings.TrimSpace(parts[2])
		}
	}

	segs := strings.Split(newRaw, ";")

	for i, seg := range segs {
		parts := strings.Split(strings.TrimSpace(seg), "|")

		if len(parts) >= 3 && strings.TrimSpace(parts[2]) != "" {
			continue // ключ задан явно
		}

		provider := strings.TrimSpace(parts[0])
		if key, ok := currentByKey[provider]; ok {
			for len(parts) < 3 {
				parts = append(parts, "")
			}

			parts[2] = key
			segs[i] = strings.Join(parts, "|")
		}
	}

	return strings.Join(segs, ";")
}

// applyHot — горячее применение настройки к работающему процессу.
// Поля UI применяются внутри пакета (hot-protected состояние
// Server); остальные делегируются cfg.ApplyHot (например,
// LOG_LEVEL → slog.LevelVar в main).
func (s *Server) applyHot(key string, value string) error {
	switch key {
	case "UI_ADMIN_USER":
		s.hotMu.Lock()
		s.hotUser = value
		s.hotMu.Unlock()

		return nil
	case "UI_ADMIN_PASSWORD":
		s.hotMu.Lock()
		s.hotPassword = value
		s.hotMu.Unlock()

		return nil
	case "UI_SESSION_TTL":
		d, err := time.ParseDuration(value)
		if err != nil {
			return fmt.Errorf("UI_SESSION_TTL: %w", err)
		}

		s.hotMu.Lock()
		s.hotTTL = d
		s.hotMu.Unlock()

		return nil
	default:
		if s.cfg.ApplyHot == nil {
			return fmt.Errorf("hot apply не поддерживается для %s", key)
		}

		return s.cfg.ApplyHot(key, value)
	}
}

// validateSettingsChanges — валидация значений по реестру;
// возвращает изменения, пропущенные ключи (пустые секреты) и
// ошибки по ключам.
func validateSettingsChanges(
	keys []string,
	values map[string]string,
) (changes map[string]string, skipped []string, errorsMap map[string]string) {
	changes = map[string]string{}
	skipped = []string{}
	errorsMap = map[string]string{}

	for _, key := range keys {
		value := values[key]

		meta, ok := config.FieldMetaByKey(key)
		if !ok {
			errorsMap[key] = "неизвестная настройка"
			continue
		}

		if !meta.Editable {
			errorsMap[key] = "поле только для чтения"
			continue
		}

		// Пустой секрет = без изменений (значение не затираем).
		if meta.Secret && value == "" {
			skipped = append(skipped, key)
			continue
		}

		if err := config.ValidateValue(meta, value); err != nil {
			errorsMap[key] = err.Error()
			continue
		}

		// AUD-39: JSON провайдеров embeddings валидируется
		// до записи в .env (атомарность PUT).
		if key == "EMBEDDING_PROVIDERS" {
			if _, perr := config.ParseEmbeddingProviders(
				value,
			); perr != nil {
				errorsMap[key] = perr.Error()
				continue
			}
		}

		changes[key] = value
	}

	return changes, skipped, errorsMap
}

// recordSavedChanges — заполняет отчёт saved/hot_applied/
// restart_required. Hot-применимые поля применяются к процессу;
// при сбое hot-apply ключ честно уходит в restart_required
// (вместо молчаливого «сохранено, но не применено»).
func (s *Server) recordSavedChanges(
	resp *SettingsSaveResponse,
	keys []string,
	changes map[string]string,
) {
	for _, key := range keys {
		newValue, ok := changes[key]
		if !ok {
			continue // пропущен (пустой секрет) — в saved не попадает
		}

		meta, _ := config.FieldMetaByKey(key)

		resp.Saved = append(resp.Saved, key)

		hotOK := false

		if meta.Hot {
			if err := s.applyHot(key, newValue); err != nil {
				if s.cfg.Log != nil {
					s.cfg.Log.Warn(
						"ui: hot apply failed", "key", key, "err", err,
					)
				}
			} else {
				hotOK = true

				resp.HotApplied = append(resp.HotApplied, key)
			}
		}

		if !hotOK && (meta.Restart || meta.Hot) {
			resp.RestartRequired = append(resp.RestartRequired, key)
		}
	}
}
