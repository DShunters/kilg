// SPDX-License-Identifier: Apache-2.0

package ui

import (
	"net/http"
	"strings"
	"testing"
)

// AUD-40: составные секреты (api_key в EMBEDDING_PROVIDERS и
// PROVIDER_METRICS_TARGETS) маскируются в GET и наследуются
// при пустом значении в PUT.

const secretKey = "supersecretkey"

// embedEnv — стартовый .env с составными секретами.
const embedEnv = `LOG_LEVEL=info
EMBEDDING_PROVIDERS=[{"name":"a","url":"http://a.llm.net:11434",` +
	`"type":"ollama","models":["m"],"api_key":"` + secretKey + `"}]
PROVIDER_METRICS_TARGETS=heavy|http://h.llm.net:9400/metrics|` +
	secretKey + `
`

// inheritPutBody — PUT с пустыми api_key (наследование).
const inheritPutBody = `{"values":{"EMBEDDING_PROVIDERS":"[{\"name\":\"a\",` +
	`\"url\":\"http://a.llm.net:11434\",\"type\":\"ollama\",` +
	`\"models\":[\"m\"]}]",` +
	`"PROVIDER_METRICS_TARGETS":` +
	`"heavy|http://h.llm.net:9400/metrics"}}`

// overridePutBody — PUT с явными новыми ключами.
const overridePutBody = `{"values":{"EMBEDDING_PROVIDERS":"[{\"name\":\"a\",` +
	`\"url\":\"http://a.llm.net:11434\",\"type\":\"ollama\",` +
	`\"models\":[\"m\"],\"api_key\":\"newkey123\"}]",` +
	`"PROVIDER_METRICS_TARGETS":` +
	`"heavy|http://h.llm.net:9400/metrics|newkey123"}}`

// TestSettingsGetMasksCompositeSecrets — api_key внутри
// составных значений не светится в GET /ui/api/settings.
func TestSettingsGetMasksCompositeSecrets(t *testing.T) {
	st := newSettingsTestServer(t, embedEnv)

	rec := st.doJSON(t, http.MethodGet, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}

	body := rec.Body.String()

	if strings.Contains(body, secretKey) {
		t.Error("api_key leaked in GET response")
	}

	if !strings.Contains(body, "•••key") {
		t.Errorf("mask missing in GET response: %s", body)
	}
}

// TestSettingsPutInheritsCompositeKeys — пустой api_key при
// сохранении оставляет текущий (семантика secret-полей).
func TestSettingsPutInheritsCompositeKeys(t *testing.T) {
	st := newSettingsTestServer(t, embedEnv)

	rec := st.doJSON(t, http.MethodPut, inheritPutBody)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	env := st.envContent(t)

	// UpdateEnvFile экранирует кавычки внутри двойных кавычек.
	if !strings.Contains(env, `\"api_key\":\"`+secretKey+`\"`) {
		t.Errorf("embed key not inherited: %s", env)
	}

	if !strings.Contains(env, "heavy|http://h.llm.net:9400/metrics|"+secretKey) {
		t.Errorf("target key not inherited: %s", env)
	}
}

// TestSettingsPutExplicitKeyOverrides — явный ключ перезаписывает
// текущий в обоих составных полях.
func TestSettingsPutExplicitKeyOverrides(t *testing.T) {
	st := newSettingsTestServer(t, embedEnv)

	rec := st.doJSON(t, http.MethodPut, overridePutBody)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	env := st.envContent(t)

	if strings.Contains(env, secretKey) {
		t.Errorf("old key still in env: %s", env)
	}

	if !strings.Contains(env, "newkey123") {
		t.Errorf("new key missing: %s", env)
	}
}
