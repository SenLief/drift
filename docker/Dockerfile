FROM golang:1.27-alpine AS builder
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -tags="ts_omit_aws,ts_omit_bird,ts_omit_tap,ts_omit_kube,ts_omit_completion,ts_omit_taildrop,ts_omit_drive,ts_omit_capture,ts_omit_debugportmapper,ts_omit_webclient,ts_omit_syspolicy,ts_omit_sdnotify,ts_omit_wakeonlan,ts_omit_portlist,ts_omit_posture,ts_omit_tpm,ts_omit_ssh,ts_omit_netlog,ts_omit_serve,ts_omit_relayserver,ts_omit_outboundproxy,ts_omit_clientupdate,ts_omit_useproxy" -ldflags="-s -w" -o /out/drift ./cmd/drift

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /out/drift /usr/local/bin/drift
ENV XDG_CONFIG_HOME=/config
VOLUME ["/data", "/config"]
ENTRYPOINT ["/usr/local/bin/drift"]
CMD ["serve", "--config", "/config/drift.yaml"]
