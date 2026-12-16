# syntax=docker/dockerfile:1.29.0@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183
#
# Canonical multi-stage Dockerfile for retry-endpoint.
# Final image: distroless/static:nonroot.
#
# NOTE: in production, NACK_ADDR (or --nack-addr) must be set to the
# specific routable IPv6 advertised in beacons. See README.md.

FROM golang:1.27-alpine@sha256:116c17d8c68fa18fe4d06e6701246279c4640780f2b45d91282fa33b3bc8e3b1 AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .
ARG VERSION=dev
# The platform BuildKit is building for. Declared without a value: a
# default here would replace BuildKit's value, and every platform's image
# would carry binaries for the default architecture.
ARG TARGETOS
ARG TARGETARCH
ARG TARGETPLATFORM
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -buildvcs=false \
      -ldflags "-s -w -X github.com/lightwebinc/retry-endpoint/metrics.Version=${VERSION}" \
      -o /out/retry-endpoint .

# Refuse an image whose binaries are not for its platform: each one's ELF
# machine (bytes 18-19) must match TARGETPLATFORM, read apart from the
# TARGETARCH the build used.
RUN set -eu; \
    case "${TARGETPLATFORM}" in linux/amd64*) want='3e 00';; linux/arm64*) want='b7 00';; \
      *) echo "unsupported TARGETPLATFORM '${TARGETPLATFORM}'" >&2; exit 1;; esac; \
    for b in /out/*; do \
      got=$(od -An -tx1 -j18 -N2 "$b" | xargs); \
      [ "$got" = "$want" ] || { echo "$b: ELF machine '$got', want '$want' for ${TARGETPLATFORM}" >&2; exit 1; }; \
    done

FROM gcr.io/distroless/static:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
USER nonroot:nonroot
COPY --from=builder /out/retry-endpoint /usr/local/bin/retry-endpoint
# The licenses travel with the image, not only with the source tree. The binary
# above is statically linked, so it contains the code of every module in
# LICENSE-THIRD-PARTY and none of their license files. Apache-2.0 section 4,
# MIT and BSD-3 all require their text to reach the recipient of a binary.
COPY LICENSE NOTICE LICENSE-THIRD-PARTY /usr/share/doc/retry-endpoint/
ENTRYPOINT ["/usr/local/bin/retry-endpoint"]
