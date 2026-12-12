// Package web embeds the trader UI and the OpenAPI description.
package web

import _ "embed"

// Index is the single-page trader UI.
//
//go:embed index.html
var Index []byte

// OpenAPI is the machine-readable description of the API and rule schema.
//
//go:embed openapi.json
var OpenAPI []byte
