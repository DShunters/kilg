package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
)

func jsonUnmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }

// decodeRequestBody декодирует JSON-тело запроса с лимитом размера
// (AUD-06/H3).
//
// При превышении `MaxRequestBytes` отвечает 413 Request Entity Too
// Large; при невалидном JSON — 400 (прежнее поведение). Возвращает
// false, если ответ уже записан.
func (s *Server) decodeRequestBody(
	w http.ResponseWriter,
	r *http.Request,
	dst any,
) bool {
	if s.cfg.MaxRequestBytes > 0 {
		r.Body = http.MaxBytesReader(
			w,
			r.Body,
			s.cfg.MaxRequestBytes,
		)
	}

	if err := json.NewDecoder(r.Body).Decode(dst); err != nil {
		var maxErr *http.MaxBytesError

		if errors.As(err, &maxErr) {
			writeJSONError(
				w,
				http.StatusRequestEntityTooLarge,
				"request body too large (max "+
					strconv.FormatInt(s.cfg.MaxRequestBytes, 10)+
					" bytes)",
			)

			return false
		}

		writeJSONError(
			w,
			http.StatusBadRequest,
			"invalid JSON body: "+err.Error(),
		)

		return false
	}

	return true
}
