package web

import (
	"embed"
	"net/http"
)

//go:embed index.html assets/*
var files embed.FS

// Handler serves the embedded zero-build Workflow Server Web console.
func Handler() http.Handler {
	return http.FileServerFS(files)
}
