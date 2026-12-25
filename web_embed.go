// Package lookupx exposes the embedded web console. It lives at the module
// root because go:embed cannot reference parent directories from pkg/ or
// cmd/lookupx.
package lookupx

import (
	"embed"
	"io/fs"
)

//go:embed all:web
var webEmbed embed.FS

// WebFS returns the embedded web console rooted at web/.
func WebFS() fs.FS {
	sub, err := fs.Sub(webEmbed, "web")
	if err != nil {
		return webEmbed
	}
	return sub
}
