// Package api embeds the OpenAPI spec so the binary serves its own docs.
package api

import _ "embed"

//go:embed openapi.yaml
var OpenAPISpec []byte
