//go:build !embed

package main

import "io/fs"

func embeddedUIFS() (fs.FS, bool) {
	return nil, false
}
