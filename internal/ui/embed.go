package ui

import (
	"embed"
	"io/fs"
)

// staticFS содержит собранный SPA (вывод `make frontend`:
// internal/ui/static/). Каталог закоммичен с .gitkeep, чтобы
// `go build` работал без установленного Node; при отсутствии
// index.html отдаётся страница-заглушка «frontend not built».
//
//go:embed all:static
var staticFiles embed.FS

// staticFS возвращает корень встроенного SPA.
func staticFS() fs.FS {
	sub, err := fs.Sub(staticFiles, "static")
	if err != nil {
		// static всегда существует (закоммичен .gitkeep).
		panic(err)
	}

	return sub
}
