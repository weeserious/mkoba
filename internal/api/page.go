package api

import (
	_ "embed"
	"net/http"
)

// The demo page: a few buttons that call this same API, so a visitor can
// move money and then open the trace of what they just did.
//
//go:embed page.html
var pageHTML []byte

func page(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Write(pageHTML)
}
