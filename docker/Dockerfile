FROM golang:1.27-alpine AS builder
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
ARG DRIFT_VERSION=""
ARG DRIFT_COMMIT=""
RUN SLIM_TAGS="$(tr -d '\r\n ' < scripts/slim-tags.txt)" && \
    VERSION_LDFLAGS="" && \
    if [ -n "${DRIFT_VERSION}" ]; then VERSION_LDFLAGS="${VERSION_LDFLAGS} -X github.com/drift/drift/internal/version.Version=${DRIFT_VERSION}"; fi && \
    if [ -n "${DRIFT_COMMIT}" ]; then VERSION_LDFLAGS="${VERSION_LDFLAGS} -X github.com/drift/drift/internal/version.Commit=${DRIFT_COMMIT}"; fi && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -tags="${SLIM_TAGS}" -ldflags="-s -w ${VERSION_LDFLAGS}" -o /out/drift ./cmd/drift

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /out/drift /usr/local/bin/drift
ENV XDG_CONFIG_HOME=/config
VOLUME ["/data", "/config"]
ENTRYPOINT ["/usr/local/bin/drift"]
CMD ["serve", "--config", "/config/drift.yaml"]
