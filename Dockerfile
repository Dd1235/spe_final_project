# syntax=docker/dockerfile:1
# One image carries every Tally binary (payments-api, outbox-relay, balance-projector,
# reconciler, loadgen, migrate, remediate); each Kubernetes workload picks its command. One image per
# commit means one tag, one Trivy scan and one push per build, and every service is
# attributable to the same git SHA.

ARG GO_VERSION=1.27
FROM --platform=$BUILDPLATFORM golang:${GO_VERSION}-alpine AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOFLAGS=-trimpath
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
ARG TARGETOS=linux
ARG TARGETARCH
ARG VERSION=dev
# Build tags; only the seeded-bug benchmark sets this (e.g. TAGS=fault_fee_float32).
ARG TAGS=""
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    GOOS=$TARGETOS GOARCH=$TARGETARCH go build -tags "${TAGS}" \
      -ldflags "-s -w -X github.com/Dd1235/spe_final_project/internal/buildinfo.Version=${VERSION}" \
      -o /out/ ./cmd/... \
 && mkdir -p /rootfs/etc /rootfs/tmp \
 && echo 'nonroot:x:65532:65532:nonroot:/home/nonroot:/sbin/nologin' > /rootfs/etc/passwd \
 && echo 'nonroot:x:65532:' > /rootfs/etc/group \
 && cp /etc/ssl/certs/ca-certificates.crt /rootfs/ca-certificates.crt

# Empty base: static binaries, CA bundle and a passwd entry, no shell or package manager
# (the same contents as distroless/static, without depending on another registry).
FROM scratch
ARG VERSION=dev
LABEL org.opencontainers.image.source="https://github.com/Dd1235/spe_final_project" \
      org.opencontainers.image.revision="${VERSION}" \
      org.opencontainers.image.title="tally"
COPY --from=build /rootfs/etc/ /etc/
COPY --from=build /rootfs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build --chown=65532:65532 /rootfs/tmp /tmp
COPY --from=build /out/ /usr/local/bin/
USER 65532:65532
EXPOSE 8080 8081
ENTRYPOINT ["/usr/local/bin/payments-api"]
