# laravel-go-ai-credits

[![Go Reference](https://pkg.go.dev/badge/github.com/kitze/laravel-go-ai-credits.svg)](https://pkg.go.dev/github.com/kitze/laravel-go-ai-credits)
[![Go](https://img.shields.io/badge/Go-1.27+-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Atomic AI credit ledger for Laravel for Go: double-spend-proof balance holds, partial settlement, idempotent grants/clawbacks, and metering outbox.

Built for [Laravel for Go (`go.laravel.com`)](https://go.laravel.com).

## Installation

```bash
go get github.com/kitze/laravel-go-ai-credits
```

## Key Features

- Atomic credit accounts with double-spend-proof pre-flight holds, TTL expiration, and heartbeats.
- Partial settlement and automatic refund of unused reserved credits after AI generations finish.
- Idempotent credit grants, debits, and clawbacks keyed by caller idempotency tokens.
- Fenced at-least-once metering outbox for syncing usage with external billing providers.

## Quick Start

Register the package in your Laravel for Go `bootstrap/app.go`:

```go
package bootstrap

import (
	"github.com/kitze/laravel-go-ai-credits"
	laravel "go.laravel.com"
)

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			aicredits.New(),
		},
	}
}

// Retrieve inside any handler:
// credits := aicredits.From(r)
```

## Verification

```bash
go vet ./...
go test -race -count=1 ./...
```

## License

MIT — see [LICENSE](LICENSE).
