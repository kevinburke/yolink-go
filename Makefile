.PHONY: test release

test:
	go vet ./...
	go test -trimpath -race ./...

version ?= minor

release: test
	go run github.com/kevinburke/bump_version@latest --tag-prefix=v $(version) version.go
