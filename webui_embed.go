//go:build embed

package main

import (
	"embed"
	"io/fs"
)

//go:embed dist/web/**
var embeddedUI embed.FS

func embeddedUIFS() (fs.FS, bool) {
	sub, err := fs.Sub(embeddedUI, "dist/web")
	if err != nil {
		return nil, false
	}
	return sub, true
}
