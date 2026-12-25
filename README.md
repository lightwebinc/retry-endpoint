# retry-endpoint

[![CI](https://github.com/lightwebinc/retry-endpoint/actions/workflows/ci.yml/badge.svg)](https://github.com/lightwebinc/retry-endpoint/actions/workflows/ci.yml)
[![CodeQL](https://github.com/lightwebinc/retry-endpoint/actions/workflows/codeql.yml/badge.svg)](https://github.com/lightwebinc/retry-endpoint/actions/workflows/codeql.yml)
[![Release](https://img.shields.io/github/v/release/lightwebinc/retry-endpoint)](https://github.com/lightwebinc/retry-endpoint/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/lightwebinc/retry-endpoint.svg)](https://pkg.go.dev/github.com/lightwebinc/retry-endpoint)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

> Part of the [**BSV Layered Multicast**](https://github.com/lightwebinc/bsv-multicast) open-source project; see the main repository for the full architecture, design docs, and BRC specifications.

Caching endpoint for NACK-based retransmission in the BSV multicast pipeline.
Receives BRC-124/BRC-128 frames from the multicast fabric, caches them, and retransmits
on demand to `shard-listener` nodes that detect sequence gaps.

![retry-endpoint keeps a copy of every multicast frame and sends a frame again when a listener that missed it asks](docs/figures/gap-recovery.svg)

The cache can also (or instead) be fed by co-resident processes.
`-tee-listen` accepts the proxy's `-retry-tee` mirror (own-origin frames, raw)
and the listener's `-retry-tee` mirror (fabric-received frames, source-preserving
`teewire` envelope) over loopback UDP. `-tee-ring` reads raw frames from a
shared-memory ring instead, with no loopback stack; any co-resident process can
write it in the ring format of shard-common's `teering` package.
With `-mc-join-enabled=false` the endpoint runs tee-only:
no multicast join and no shared data-port bind at all. See
[Configuration](docs/configuration.md) for the fail-closed rules.

```
shard-proxy ──multicast──▶ FF05::B:<shard>:9001
                                         │
                          ┌──────────────┤
                          │              │
                          ▼              ▼
               shard-listener  retry-endpoint
               (gap detected → NACK) ──UDP──▶ [nack-addr]:9300
                          │                   │
                          ◀── ACK / MISS ─────┘
```

## Documentation

- [Architecture](docs/architecture.md): pipeline overview, ingress, cache, NACK server, retransmit, beacon, NACK bind address, package structure
- [Configuration](docs/configuration.md): all flags, environment variables, defaults, deployment examples
- [Unified Component Logging](https://github.com/lightwebinc/shard-common/blob/main/docs/logging.md): `-log-format json`, `host.inventory`, `-trace-sampling`, runtime `/loglevel`
- [BRC-126 Retransmission Protocol](https://github.com/lightwebinc/bsv-multicast/blob/main/docs/brc-126-retransmission-protocol.md)
- [BRC-124 Frame Format](https://github.com/lightwebinc/bsv-multicast/blob/main/docs/brc-124-frame-format.md)

## Dependencies

- [`github.com/lightwebinc/shard-common`](https://github.com/lightwebinc/shard-common): `frame`, `bundle`, `shard`, `netjoin`, `bootstrap`, `teewire`, `teering`, the modular `cache` backend (memory / redis / aerospike), and the shared `logging`, `tracing` and `hostinfo`
- Prometheus client + OpenTelemetry SDK

## Requirements

- Go 1.26.2 or later (the `go.mod` minimum)
- Linux (any modern kernel; `SO_REUSEADDR` cross-EUID co-bind) or FreeBSD
  (`SO_REUSEPORT` co-bind, which requires the co-resident listener to run as
  the **same** uid; FreeBSD has no cross-EUID share)
- IPv6 enabled on the multicast fabric interface
- Multicast routing configured for the same scope as proxy and listeners

## Build

```bash
make build   # host go build
make test    # unit tests (race detector)
make lint    # vet + golangci-lint
make ci      # full Dagger pipeline
make help    # list targets
```

## Run

```bash
# In-memory cache (single node)
./retry-endpoint \
  -mc-iface eth0 \
  -egress-iface eth0 \
  -shard-bits 2

# SSM (RFC 4607). Requires PIM-SSM in the fabric and a
# raised net.ipv6.mld_max_msf. See the SSM section of bsv-multicast DESIGN.md.
./retry-endpoint \
  -mc-iface enp6s0 \
  -egress-iface enp6s0 \
  -shard-bits 2 \
  -scope site \
  -source-mode ssm \
  -bind-source 2001:db8::24 \
  -ssm-bootstrap-manifest shard-manifest-headless.svc.cluster.local \
  -ssm-publishers-static  2001:db8::a01,2001:db8::a02   # the publisher (S,G) roster: shard groups and block-broadcast
```

Redis-cache, multi-homed and tier-1 fallback invocations are in
[docs/configuration.md](docs/configuration.md#example-in-memory-cache-single-nic), with every flag and its environment variable.

## NACK_ADDR (required in production)

Set `-nack-addr` / `NACK_ADDR` to the advertised fabric address; see [Configuration](docs/configuration.md#-nack-addr--nack_addr-default-auto-detected).

## Container image

The Dockerfile produces a `gcr.io/distroless/static:nonroot` image with a
single static binary at `/usr/local/bin/retry-endpoint`, and `LICENSE`,
`NOTICE` and `LICENSE-THIRD-PARTY` in `/usr/share/doc/retry-endpoint/`. No in-image
`ENV` defaults are set; configure via Helm `values.yaml` or container
environment variables / CLI flags.

## Helm chart

A Kubernetes Helm chart is published from a dedicated chart repository:

- Repository: [`charts/retry-endpoint`](https://github.com/lightwebinc/charts/tree/main/charts/retry-endpoint)
- OCI (the only published form): `helm install retry-node-1 oci://ghcr.io/lightwebinc/charts/retry-endpoint` (add `--version` to pin a released chart)

`config.nackAddr` is effectively required: the chart emits a `helm.sh/chart-warnings` annotation when empty. The chart does **not** bundle a Redis subchart; operators install Redis separately when `config.cacheBackend=redis`. See the chart README for the full reference.

## Releases

Releases and release notes live on [GitHub Releases](https://github.com/lightwebinc/retry-endpoint/releases); there is no CHANGELOG.

## License

See [LICENSE](LICENSE).
Third-party notices are in [NOTICE](NOTICE) and [LICENSE-THIRD-PARTY](LICENSE-THIRD-PARTY).
