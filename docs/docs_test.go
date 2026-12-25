// SPDX-License-Identifier: Apache-2.0

package docs

// docs_test.go — sanity-проверки сгенерированного swagger-спека:
// пакет регистрирует спецификацию в реестре swag при init;
// проверяем, что регистрация состоялась и данные не пустые.

import (
	"strings"
	"testing"

	"github.com/swaggo/swag"
)

// TestSwaggerInfoFields проверяет, что сгенерированные поля Spec
// заполнены (DO-NOT-EDIT код не должен регрессировать в пустоту).
func TestSwaggerInfoFields(t *testing.T) {
	if SwaggerInfo == nil {
		t.Fatal("SwaggerInfo must not be nil")
	}

	if SwaggerInfo.Title == "" {
		t.Error("Title must not be empty")
	}

	if SwaggerInfo.Version == "" {
		t.Error("Version must not be empty")
	}

	if SwaggerInfo.SwaggerTemplate == "" {
		t.Error("SwaggerTemplate must not be empty")
	}

	if !strings.Contains(SwaggerInfo.SwaggerTemplate, "/v1/chat/completions") {
		t.Error("template must describe the chat completions endpoint")
	}
}

// TestSwaggerRegisteredInRegistry проверяет, что init() пакета
// зарегистрировал спецификацию в реестре swag.
func TestSwaggerRegisteredInRegistry(t *testing.T) {
	got := swag.GetSwagger(SwaggerInfo.InstanceName())
	if got == nil {
		t.Fatalf("swagger %q not registered", SwaggerInfo.InstanceName())
	}

	doc := got.ReadDoc()
	if doc == "" {
		t.Fatal("ReadDoc() must not be empty")
	}

	if !strings.Contains(doc, SwaggerInfo.Title) {
		t.Error("rendered doc must contain the title")
	}
}

// TestSwaggerReadDoc проверяет, что рендеринг шаблона не паникует
// и даёт валидный JSON с ожидаемыми ключами.
func TestSwaggerReadDoc(t *testing.T) {
	doc := SwaggerInfo.ReadDoc()
	if doc == "" {
		t.Fatal("ReadDoc() must not be empty")
	}

	for _, want := range []string{
		`"swagger": "2.0"`,
		`"/health"`,
		`"/metrics"`,
		`"/ready"`,
		`"securityDefinitions"`,
	} {
		if !strings.Contains(doc, want) {
			t.Errorf("rendered doc must contain %s", want)
		}
	}
}

// TestSwaggerInstanceName фиксирует имя инстанса, под которым
// пакет регистрируется в реестре.
func TestSwaggerInstanceName(t *testing.T) {
	if got := SwaggerInfo.InstanceName(); got != "swagger" {
		t.Errorf("InstanceName = %q, want %q", got, "swagger")
	}
}
