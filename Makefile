APP_CLI := drift
APP_GUI := drift-gui
DIST := dist
LDFLAGS := -s -w
SLIM_TAGS := ts_omit_ace,ts_omit_acme,ts_omit_advertiseexitnode,ts_omit_advertiseroutes,ts_omit_appconnectors,ts_omit_aws,ts_omit_bird,ts_omit_cachenetmap,ts_omit_captiveportal,ts_omit_capture,ts_omit_cliconndiag,ts_omit_clientmetrics,ts_omit_clientupdate,ts_omit_cloud,ts_omit_colorable,ts_omit_completion,ts_omit_completion_scripts,ts_omit_conn25,ts_omit_connreject,ts_omit_debug,ts_omit_debugeventbus,ts_omit_debugportmapper,ts_omit_desktop_sessions,ts_omit_dns,ts_omit_dnsresolvecache,ts_omit_doctor,ts_omit_drive,ts_omit_exitnodehealth,ts_omit_favorites,ts_omit_flashappliance,ts_omit_health,ts_omit_hujsonconf,ts_omit_identityfederation,ts_omit_ipnbus,ts_omit_iptables,ts_omit_kube,ts_omit_linkspeed,ts_omit_linuxdnsfight,ts_omit_listenrawdisco,ts_omit_logtail,ts_omit_netlog,ts_omit_networkmanager,ts_omit_oauthkey,ts_omit_osrouter,ts_omit_outboundproxy,ts_omit_peerapiclient,ts_omit_peerapiserver,ts_omit_portlist,ts_omit_portmapper,ts_omit_posture,ts_omit_relayserver,ts_omit_remoteconfig,ts_omit_resolved,ts_omit_routecheck,ts_omit_runtimemetrics,ts_omit_sdnotify,ts_omit_serve,ts_omit_serviceclientprefs,ts_omit_synology,ts_omit_syslog,ts_omit_syspolicy,ts_omit_systray,ts_omit_taildrop,ts_omit_tailnetlock,ts_omit_tap,ts_omit_tpm,ts_omit_tundevstats,ts_omit_unixsocketidentity,ts_omit_useexitnode,ts_omit_usermetrics,ts_omit_useroutes,ts_omit_wakeonlan,ts_omit_webbrowser,ts_omit_webclient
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
