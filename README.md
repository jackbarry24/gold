# gold 

**gold** is a no-frills hot reloader for Go.
It watches your source files, rebuilds on change, and restarts your app automatically.

### Installation
Clone repo and run `go install gold.go` **OR** `go install github.com/jackbarry24/gold@latest`.

### Usage
`gold <go-package-or-dir> [args...]` 

### Examples
Run your main package in current directory:
`gold .`

Run a specific sub-package (e.g. your server):
`gold ./cmd/server.go` 

Pass through flags to your app:
`gold ./cmd/api --port=8080 --env=dev`