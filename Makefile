APP_CLI := drift
APP_GUI := drift-gui
DIST := dist
LDFLAGS := -s -w
SLIM_TAGS := ts_omit_aws,ts_omit_bird,ts_omit_tap,ts_omit_kube,ts_omit_completion,ts_omit_taildrop,ts_omit_drive,ts_omit_capture,ts_omit_debugportmapper,ts_omit_webclient,ts_omit_syspolicy,ts_omit_sdnotify,ts_omit_wakeonlan,ts_omit_portlist,ts_omit_posture,ts_omit_tpm,ts_omit_ssh,ts_omit_netlog,ts_omit_serve,ts_omit_relayserver,ts_omit_outboundproxy,ts_omit_clientupdate,ts_omit_useproxy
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
