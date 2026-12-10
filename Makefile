APP_CLI := drift
APP_GUI := drift-gui
DIST := dist
VERSION := $(shell ./scripts/version.sh tag)
COMMIT := $(shell ./scripts/version.sh commit)
VERSION_LDFLAGS := -X github.com/drift/drift/internal/version.Version=$(VERSION) -X github.com/drift/drift/internal/version.Commit=$(COMMIT)
LDFLAGS := -s -w $(VERSION_LDFLAGS)
SLIM_TAGS := $(shell tr -d '\n' < scripts/slim-tags.txt)
GO_BUILD_FLAGS := -trimpath -tags="$(SLIM_TAGS)" -ldflags="$(LDFLAGS)"

.PHONY: test build build-cli build-gui build-macos-app build-all clean

test:
	CGO_ENABLED=0 go test -v ./...

build: build-cli build-gui

build-cli:
	@mkdir -p $(DIST)
	CGO_ENABLED=0 go build $(GO_BUILD_FLAGS) -o $(DIST)/$(APP_CLI) ./cmd/drift

build-gui:
	@mkdir -p $(DIST)
	CGO_ENABLED=0 go build $(GO_BUILD_FLAGS) -o $(DIST)/$(APP_GUI) ./cmd/drift-gui

build-macos-app:
	./scripts/build-macos-app.sh arm64 --dmg

build-all:
	@mkdir -p $(DIST)
	CGO_ENABLED=0 GOOS=darwin  GOARCH=arm64 go build $(GO_BUILD_FLAGS) -o $(DIST)/$(APP_CLI)-darwin-arm64 ./cmd/drift
	CGO_ENABLED=0 GOOS=linux   GOARCH=amd64 go build $(GO_BUILD_FLAGS) -o $(DIST)/$(APP_CLI)-linux-amd64 ./cmd/drift
	CGO_ENABLED=0 GOOS=linux   GOARCH=arm64 go build $(GO_BUILD_FLAGS) -o $(DIST)/$(APP_CLI)-linux-arm64 ./cmd/drift
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build $(GO_BUILD_FLAGS) -o $(DIST)/$(APP_CLI)-windows-amd64.exe ./cmd/drift
	CGO_ENABLED=0 GOOS=darwin  GOARCH=arm64 go build $(GO_BUILD_FLAGS) -o $(DIST)/$(APP_GUI)-darwin-arm64 ./cmd/drift-gui
	CGO_ENABLED=0 GOOS=linux   GOARCH=amd64 go build $(GO_BUILD_FLAGS) -o $(DIST)/$(APP_GUI)-linux-amd64 ./cmd/drift-gui
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build $(GO_BUILD_FLAGS) -o $(DIST)/$(APP_GUI)-windows-amd64.exe ./cmd/drift-gui

clean:
	rm -rf $(DIST)
