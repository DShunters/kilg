// SPDX-License-Identifier: Apache-2.0

package config

import (
	"strings"
	"testing"
)

// TestMaskCompositeSecrets — AUD-40: api_key внутри составных
// значений маскируется для UI и логов.
func TestMaskCompositeSecrets(t *testing.T) {
	embed := `[{"name":"a","url":"http://x","type":"ollama","models":["m"],"api_key":"supersecretkey"}]`

	got := MaskCompositeSecret("EMBEDDING_PROVIDERS", embed)

	if strings.Contains(got, "supersecretkey") {
		t.Errorf("embed key leaked: %s", got)
	}

	if !strings.Contains(got, "•••key") {
		t.Errorf("embed mask missing: %s", got)
	}

	targets := "heavy|http://h:9400/metrics|supersecretkey;litellm|http://l:9400/metrics"

	got = MaskCompositeSecret("PROVIDER_METRICS_TARGETS", targets)

	if strings.Contains(got, "supersecretkey") {
		t.Errorf("target key leaked: %s", got)
	}

	if !strings.Contains(got, "heavy|http://h:9400/metrics|•••key") {
		t.Errorf("target mask missing: %s", got)
	}

	// Прочие ключи без изменений.
	if v := MaskCompositeSecret("LOG_LEVEL", "debug"); v != "debug" {
		t.Errorf("plain key changed: %s", v)
	}
}
