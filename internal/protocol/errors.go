// SPDX-License-Identifier: Apache-2.0

package protocol

// AUD-38: OpenAI-совместимый формат ошибок.
//
// Публичный контракт:
//
//	{"error":{"message":"...","type":"invalid_request_error",
//	          "param":"model","code":"model_not_found"}}
//
// writeJSONError в internal/api оставлен для BC (числовой code),
// новый writeAPIError использует эти типы.

// APIErrorType — публичные типы ошибок (OpenAI-совместимые).
type APIErrorType string

// Типы ошибок API (OpenAI-compatible).
const (
	ErrTypeInvalidRequest APIErrorType = "invalid_request_error"
	ErrTypeAuthentication APIErrorType = "authentication_error"
	ErrTypePermission     APIErrorType = "permission_error"
	ErrTypeNotFound       APIErrorType = "not_found_error"
	ErrTypeRateLimit      APIErrorType = "rate_limit_error"
	ErrTypeServerError    APIErrorType = "server_error"
	ErrTypeUpstream       APIErrorType = "api_error"
)

// Публичные строковые коды ошибок (OpenAI-стиль).
const (
	CodeModelNotFound         = "model_not_found"
	CodeInvalidRequest        = "invalid_request"
	CodeContextLengthExceeded = "context_length_exceeded"
	CodeRateLimitExceeded     = "rate_limit_exceeded"
	CodeServerError           = "server_error"
	CodeUpstreamError         = "upstream_error"
	CodeToolInvalid           = "invalid_tools"
	CodeAuthentication        = "authentication_error"
)

// ErrorBody — тело ошибки OpenAI-совместимого API.
type ErrorBody struct {
	Message string       `json:"message"`
	Type    APIErrorType `json:"type"`
	// Param — имя поля запроса, вызвавшего ошибку (опционально).
	Param *string `json:"param,omitempty"`
	// Code — строковый код ошибки (опционально).
	Code *string `json:"code,omitempty"`
}

// APIErrorResponse — публичный ответ ошибки.
type APIErrorResponse struct {
	Error ErrorBody `json:"error"`
}

// NewErrorBody создаёт тело ошибки с обязательным message/type.
// Возвращает указатель — валидаторы используют цепочки
// WithParam/WithCode и возвращают *ErrorBody (nil = корректно).
func NewErrorBody(
	msg string,
	typ APIErrorType,
) *ErrorBody {
	return &ErrorBody{Message: msg, Type: typ}
}

// WithParam добавляет имя поля (chainable).
func (b *ErrorBody) WithParam(param string) *ErrorBody {
	b.Param = &param
	return b
}

// WithCode добавляет строковый код ошибки (chainable).
func (b *ErrorBody) WithCode(code string) *ErrorBody {
	b.Code = &code
	return b
}

// Response упаковывает тело ошибки в публичный формат.
func (b ErrorBody) Response() APIErrorResponse {
	return APIErrorResponse{Error: b}
}
