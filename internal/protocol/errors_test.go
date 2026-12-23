// SPDX-License-Identifier: Apache-2.0

package protocol

import "testing"

// TestErrorBodyResponse — AUD-38 Phase 9: обёртка
// ErrorBody → APIErrorResponse.
func TestErrorBodyResponse(t *testing.T) {
	body := NewErrorBody(
		"boom", ErrTypeInvalidRequest,
	).WithParam(respParamModel)

	resp := body.Response()

	if resp.Error.Message != "boom" {
		t.Errorf("message = %q", resp.Error.Message)
	}

	if resp.Error.Type != ErrTypeInvalidRequest {
		t.Errorf("type = %q", resp.Error.Type)
	}

	if resp.Error.Param == nil || *resp.Error.Param != respParamModel {
		t.Errorf("param = %v", resp.Error.Param)
	}
}
