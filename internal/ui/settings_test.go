package ui

// settings_test.go — страница настроек (AUD-37): GET/PUT
// /ui/api/settings — маскировка секретов, атомарная валидация,
// сохранение в .env, hot-apply.

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// settingsTestServer — сервер с временным .env и записывающим
// ApplyHot.
type settingsTestServer struct {
	server *Server
	hot    []string
	envDir string
}

func newSettingsTestServer(t *testing.T, envContent string) *settingsTestServer {
	t.Helper()

	dir := t.TempDir()
	envPath := filepath.Join(dir, ".env")

	if err := os.WriteFile(envPath, []byte(envContent), 0o644); err != nil {
		t.Fatal(err)
	}

	s := newTestServer(t, time.Hour)
	s.cfg.EnvFile = envPath

	st := &settingsTestServer{server: s, envDir: dir}
	s.cfg.ApplyHot = func(key, value string) error {
		st.hot = append(st.hot, key+"="+value)
		return nil
	}

	return st
}

func (st *settingsTestServer) doJSON(
	t *testing.T,
	method string,
	body string,
) *httptest.ResponseRecorder {
	t.Helper()

	var req *http.Request
	if body == "" {
		req = httptest.NewRequest(method, "/ui/api/settings", nil)
	} else {
		req = httptest.NewRequest(
			method, "/ui/api/settings", strings.NewReader(body),
		)
		req.Header.Set("Content-Type", "application/json")
	}

	for _, c := range loginCookies(t, st.server.Mount(nextHandler())) {
		req.AddCookie(c)
	}

	rec := httptest.NewRecorder()
	st.server.Mount(nextHandler()).ServeHTTP(rec, req)

	return rec
}

func (st *settingsTestServer) envContent(t *testing.T) string {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(st.envDir, ".env"))
	if err != nil {
		t.Fatal(err)
	}

	return string(data)
}

// TestSettingsGetAuth — без сессии 401.
func TestSettingsGetAuth(t *testing.T) {
	st := newSettingsTestServer(t, "LOG_LEVEL=info\n")

	req := httptest.NewRequest(http.MethodGet, "/ui/api/settings", nil)
	rec := httptest.NewRecorder()
	st.server.Mount(nextHandler()).ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
}

// TestSettingsGetMasksSecrets — секреты не отдаются значениями.
func TestSettingsGetMasksSecrets(t *testing.T) {
	st := newSettingsTestServer(t,
		"HTTP_ADDR=:18080\nOPENAI_KEY=MEGASECRET123\nLOG_LEVEL=info\n",
	)

	rec := st.doJSON(t, http.MethodGet, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	body := rec.Body.String()

	// Секрет: значения нет, есть маскировка с последними символами.
	if !strings.Contains(body, `"key":"OPENAI_KEY"`) {
		t.Fatal("OPENAI_KEY field missing")
	}

	if strings.Contains(body, "MEGASECRET123") {
		t.Error("secret value leaked in GET response")
	}

	if !strings.Contains(body, `"set":true`) {
		t.Error("secret set flag missing")
	}

	// Не-секрет: значение присутствует.
	if !strings.Contains(body, `":18080"`) {
		t.Error("HTTP_ADDR value missing")
	}

	// env_file метаданные.
	if !strings.Contains(body, `"env_file_exists":true`) {
		t.Error("env_file_exists missing")
	}
}

// TestSettingsPutHotApply — LOG_LEVEL сохраняется и применяется
// hot; структура файла сохраняется.
func TestSettingsPutHotApply(t *testing.T) {
	st := newSettingsTestServer(t,
		"# header\nLOG_LEVEL=info\nHTTP_ADDR=:18080\n",
	)

	rec := st.doJSON(t, http.MethodPut,
		`{"values":{"LOG_LEVEL":"debug"}}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	body := rec.Body.String()
	if !strings.Contains(body, `"hot_applied":["LOG_LEVEL"]`) {
		t.Errorf("hot_applied missing: %s", body)
	}

	if len(st.hot) != 1 || st.hot[0] != "LOG_LEVEL=debug" {
		t.Errorf("ApplyHot calls = %v", st.hot)
	}

	content := st.envContent(t)
	if !strings.Contains(content, "LOG_LEVEL=debug") {
		t.Errorf("file not updated:\n%s", content)
	}
	// Структура: комментарии и другие ключи на месте.
	if !strings.Contains(content, "# header") ||
		!strings.Contains(content, "HTTP_ADDR=:18080") {
		t.Errorf("structure lost:\n%s", content)
	}
}

// TestSettingsPutAtomicValidation — ошибка в любом поле →
// 422 и файл не изменяется.
func TestSettingsPutAtomicValidation(t *testing.T) {
	original := "# header\nLOG_LEVEL=info\nHTTP_ADDR=:18080\n"

	st := newSettingsTestServer(t, original)

	rec := st.doJSON(t, http.MethodPut,
		`{"values":{"LOG_LEVEL":"verbose","HTTP_ADDR":"no-port","UI_ADMIN_USER":"bob"}}`)

	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422", rec.Code)
	}

	body := rec.Body.String()
	if !strings.Contains(body, `"LOG_LEVEL"`) || !strings.Contains(body, `"HTTP_ADDR"`) {
		t.Errorf("errors map incomplete: %s", body)
	}

	if st.envContent(t) != original {
		t.Errorf("file changed despite errors:\n%s", st.envContent(t))
	}

	if len(st.hot) != 0 {
		t.Errorf("ApplyHot called despite errors: %v", st.hot)
	}
}

// TestSettingsPutSecretNoChange — пустой секрет = без изменений.
func TestSettingsPutSecretNoChange(t *testing.T) {
	original := "OPENAI_KEY=MEGASECRET123\nLOG_LEVEL=info\n"

	st := newSettingsTestServer(t, original)

	rec := st.doJSON(t, http.MethodPut, `{"values":{"OPENAI_KEY":""}}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}

	if !strings.Contains(rec.Body.String(), `"skipped":["OPENAI_KEY"]`) {
		t.Errorf("skipped missing: %s", rec.Body.String())
	}

	if st.envContent(t) != original {
		t.Errorf("secret overwritten by empty value:\n%s", st.envContent(t))
	}
}

// TestSettingsPutSecretUpdates — непустой секрет обновляется.
func TestSettingsPutSecretUpdates(t *testing.T) {
	st := newSettingsTestServer(t, "OPENAI_KEY=old\n")

	rec := st.doJSON(t, http.MethodPut, `{"values":{"OPENAI_KEY":"new secret"}}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	// Значение с пробелом — должно быть закавычено.
	if !strings.Contains(st.envContent(t), `OPENAI_KEY="new secret"`) {
		t.Errorf("secret not updated:\n%s", st.envContent(t))
	}
}

// TestSettingsPutUnknownKey — неизвестный ключ → 422.
func TestSettingsPutUnknownKey(t *testing.T) {
	st := newSettingsTestServer(t, "LOG_LEVEL=info\n")

	rec := st.doJSON(t, http.MethodPut, `{"values":{"NO_SUCH_KEY":"x"}}`)

	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422", rec.Code)
	}

	if !strings.Contains(rec.Body.String(), "неизвестная настройка") {
		t.Errorf("error message missing: %s", rec.Body.String())
	}
}

// TestSettingsPutRestartReport — не-hot изменения помечаются
// restart_required; hot-поля (LOG_LEVEL, UI_ADMIN_USER) —
// hot_applied.
func TestSettingsPutRestartReport(t *testing.T) {
	st := newSettingsTestServer(t, "UI_ADMIN_USER=admin\nLOG_LEVEL=info\n")

	rec := st.doJSON(t, http.MethodPut,
		`{"values":{"HTTP_ADDR":":19090","UI_ADMIN_USER":"bob","LOG_LEVEL":"warn"}}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}

	body := rec.Body.String()
	if !strings.Contains(body, `"restart_required":["HTTP_ADDR"]`) {
		t.Errorf("restart_required missing: %s", body)
	}

	if !strings.Contains(body, `"hot_applied":["LOG_LEVEL","UI_ADMIN_USER"]`) {
		t.Errorf("hot_applied missing: %s", body)
	}
}

// TestSettingsHotPassword — регрессия инцидента: смена пароля
// UI через Settings должна работать СРАЗУ (без рестарта):
// логин с новым паролем — 200, со старым — 401.
func TestSettingsHotPassword(t *testing.T) {
	st := newSettingsTestServer(t, "UI_ADMIN_USER=admin\nUI_ADMIN_PASSWORD=secret-pass\n")
	h := st.server.Mount(nextHandler())

	// Сохраняем новый пароль (secret-поле: непустое → изменение).
	rec := st.doJSON(t, http.MethodPut,
		`{"values":{"UI_ADMIN_PASSWORD":"admin777"}}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("put status = %d", rec.Code)
	}

	if !strings.Contains(rec.Body.String(), `"hot_applied":["UI_ADMIN_PASSWORD"]`) {
		t.Errorf("hot_applied missing: %s", rec.Body.String())
	}

	// Новый пароль — пускает.
	loginReq := func(user, pass string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(
			http.MethodPost, "/ui/api/login",
			strings.NewReader(`{"username":"`+user+`","password":"`+pass+`"}`),
		)
		req.Header.Set("Content-Type", "application/json")

		r := httptest.NewRecorder()
		h.ServeHTTP(r, req)

		return r
	}

	if r := loginReq(testAdmin, "admin777"); r.Code != http.StatusOK {
		t.Errorf("new password: status = %d, want 200", r.Code)
	}

	// Старый пароль — больше не работает.
	if r := loginReq(testAdmin, "secret-pass"); r.Code != http.StatusUnauthorized {
		t.Errorf("old password: status = %d, want 401", r.Code)
	}

	// Сессия с новым паролем валидна.
	r := loginReq(testAdmin, "admin777")

	req := httptest.NewRequest(http.MethodGet, "/ui/api/session", nil)
	for _, c := range r.Result().Cookies() {
		req.AddCookie(c)
	}

	srec := httptest.NewRecorder()
	h.ServeHTTP(srec, req)

	if srec.Code != http.StatusOK {
		t.Errorf("session: status = %d, want 200", srec.Code)
	}
}

// TestSettingsHotUser — смена логина применяется сразу.
func TestSettingsHotUser(t *testing.T) {
	st := newSettingsTestServer(t, "UI_ADMIN_USER=admin\nUI_ADMIN_PASSWORD=secret-pass\n")
	h := st.server.Mount(nextHandler())

	rec := st.doJSON(t, http.MethodPut, `{"values":{"UI_ADMIN_USER":"boss"}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("put status = %d", rec.Code)
	}

	req := httptest.NewRequest(
		http.MethodPost, "/ui/api/login",
		strings.NewReader(`{"username":"boss","password":"secret-pass"}`),
	)
	req.Header.Set("Content-Type", "application/json")

	r := httptest.NewRecorder()
	h.ServeHTTP(r, req)

	if r.Code != http.StatusOK {
		t.Errorf("new user login: status = %d, want 200", r.Code)
	}
}

// TestSettingsPutReadOnly — не-editable поле → 422.
func TestSettingsPutReadOnly(t *testing.T) {
	st := newSettingsTestServer(t, "CONTEXT_WINDOW=8192\n")

	rec := st.doJSON(t, http.MethodPut, `{"values":{"CONTEXT_WINDOW":"4096"}}`)

	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422", rec.Code)
	}

	if !strings.Contains(rec.Body.String(), "только для чтения") {
		t.Errorf("read-only error missing: %s", rec.Body.String())
	}
}

// TestSettingsPutEmptyValues — пустые values → 400.
func TestSettingsPutEmptyValues(t *testing.T) {
	st := newSettingsTestServer(t, "LOG_LEVEL=info\n")

	rec := st.doJSON(t, http.MethodPut, `{"values":{}}`)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}
