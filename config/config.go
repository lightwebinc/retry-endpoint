// Package config loads and validates runtime configuration for
// retry-endpoint. Parameters are accepted from CLI flags first;
// environment variables serve as fallbacks; hard-coded defaults apply when
// neither is present.
package config

import (
	"flag"
	"fmt"
	"net"
	"net/netip"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/lightwebinc/shard-common/shard"
)

// splitCSV trims and returns the non-empty comma-separated tokens of s.
// Used by the SSM bootstrap-list flags.
func splitCSV(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Differentiated default TTLs per FrameVer. These mirror the typical
// retransmit-window expectations for each frame type and are overridden
// by either an explicit semantic flag/env (CACHE_TTL_TX, CACHE_TTL_BLOCK,
// CACHE_TTL_SUBTREE, CACHE_TTL_ANCHOR) or, as a fallback, by an explicit
// CACHE_TTL value (which collapses all four to the same TTL).
const (
	defaultCacheTTLTx      = 60 * time.Second // BRC-124/128 regular tx
	defaultCacheTTLBlock   = 10 * time.Minute // BRC-131 block control
	defaultCacheTTLSubtree = 5 * time.Minute  // BRC-132 subtree data
	defaultCacheTTLAnchor  = 2 * time.Minute  // BRC-134 anchor tx
	defaultCacheTTLBEEF    = 60 * time.Second // BRC-148 BEEF object (live-tail resend window)
)

// Dedup claim defaults. A claim delays the repair it gates, so its timeout is
// tens of milliseconds, against well under one for a same-site Redis; the
// breaker then spares the repairs behind a failed claim the same wait for a
// few seconds at a time.
const (
	DefaultDedupClaimTimeout  = 25 * time.Millisecond
	DefaultDedupBreakerWindow = 5 * time.Second
)

// Scopes maps a human-readable scope name to the two-byte big-endian IPv6
// multicast prefix. See RFC 4291 §2.7.
var Scopes = map[string]uint16{
	"link":   0xFF02,
	"site":   0xFF05,
	"org":    0xFF08,
	"global": 0xFF0E,
}

// Config holds all runtime parameters for the retry endpoint.
type Config struct {
	// Ingress (multicast receive)
	MCIface    string // NIC for multicast ingress
	ListenPort int    // Multicast listen port
	ShardBits  uint   // Number of txid prefix bits used as the group key (1–12)
	NumGroups  uint32 // Derived: 1 << ShardBits
	MCScope    string // "site" | "global", also accepts legacy "link"/"org" in ASM mode
	MCPrefix   uint16 // Derived from (SourceMode, MCScope): upper 16 bits of the IPv6 group address
	MCGroupID  uint16 // IANA group-id occupying bytes 12–13 (default 0x000B)

	// Tee ingest (loopback frame mirror). TeeListen binds a dedicated
	// loopback UDP socket fed by co-resident processes: the proxy's
	// -retry-tee (own-origin frames, raw) and the listener's -retry-tee
	// (fabric-received frames, teewire-enveloped with the original source).
	// The address MUST be loopback, the envelope asserts a source address,
	// so accepting it off the network would let a remote sender forge
	// per-source attribution. MCJoinEnabled=false runs tee-only: no
	// multicast join and no wildcard data-port bind at all (the co-bind
	// end-state); it fails closed unless TeeListen or TeeRing is set, because a retry
	// with neither feed answers every NACK with MISS while looking healthy.
	TeeListen     netip.AddrPort // zero = disabled
	TeeRing       string         // shared-memory tee ring file (shard-common teering format) written by a co-resident process; "" = disabled
	MCJoinEnabled bool           // default true

	// SSM (RFC 4607)
	// SourceMode: "asm" (default) | "ssm"
	// BindSource: optional IPv6 literal for beacon emit; required when
	//   listeners pre-declare this retry-endpoint in sources.bootstrap.beacon
	// SSMBootstrap{Beacon,Manifest,SubtreeAnn}: per-control-group
	//   bootstrap source lists (IPv6 literals or DNS names; resolved via
	//   the shared bootstrap.Resolver at startup and refreshed periodically).
	//   SubtreeAnn sources the subtree-data join; this endpoint joins
	//   neither the beacon nor the manifest group.
	// PublishersStatic: lab/CI escape hatch, pre-declared data-plane
	//   publisher source list, the (S,G) roster of the shard groups, the
	//   BEEF plane band and block-broadcast (0xFFFE, emitted by the
	//   proxies). Production must learn the data-plane source set from
	//   manifest discovery.
	SourceMode             string
	BindSource             string
	SSMBootstrapManifest   []string
	SSMBootstrapBeacon     []string
	SSMBootstrapSubtreeAnn []string
	SSMPublishersStatic    []string
	SSMBootstrapRefresh    time.Duration

	// Cache (modular shard-common backend)
	CacheBackend     string // "memory" | "redis" | "aerospike"
	RedisAddr        string // Redis-protocol address (Redis/Valkey/Dragonfly); also enables cross-instance dedup when CacheBackend=memory
	AeroHosts        []string
	AeroNamespace    string
	AeroSet          string
	CacheDialTimeout time.Duration
	CacheOpTimeout   time.Duration
	CacheTTL         time.Duration
	CacheMaxKeys     int // Maximum number of keys in cache (0 = no limit)
	CacheMaxBytes    int // Maximum bytes of cached fragments, memory backend (0 = no limit)
	CacheArenaBytes  int // Memory backend: keep fragments in one block of this size (0 = allocate each)

	// Per-FrameVer TTLs. Resolution order applied in Load():
	//   1. explicit semantic flag/env (e.g. CACHE_TTL_TX): wins
	//   2. else, explicit CACHE_TTL: overrides differentiated default
	//   3. else, differentiated default below
	CacheTTLTx      time.Duration // FrameVer V2 (BRC-124/128 regular tx)
	CacheTTLBlock   time.Duration // FrameVer V4 (BRC-131 block control)
	CacheTTLSubtree time.Duration // FrameVer V5 (BRC-132 subtree data)
	CacheTTLAnchor  time.Duration // FrameVer V6 (BRC-134 anchor tx)
	CacheTTLBEEF    time.Duration // FrameVer V9 (BRC-148 BEEF object); own flag, outside the CACHE_TTL collapse

	// BRC-148 BEEF object plane. When enabled the endpoint joins the plane's
	// band groups (0x1000 + 2^BEEFShardBits) and caches/retransmits V9
	// frames; the retransmit group derives from the TopicID at the plane
	// width, which must match the proxy's.
	BEEFEnabled   bool
	BEEFShardBits uint

	// Server (NACK receive)
	NACKPort    int // NACK listen port (default 9300)
	NACKWorkers int // Worker goroutines for NACK processing

	// Retransmit
	EgressIfaces        []string      // NIC names for multicast egress
	EgressPort          int           // Destination UDP port for retransmitted frames
	DedupWindow         time.Duration // Deduplication window (default 60s)
	DedupClaimTimeout   time.Duration // per-claim backend timeout of the dedup claims (retransmit and NACK proxy), on a client of their own (default 25ms)
	DedupBreakerWindow  time.Duration // after a claim fails, claims are skipped this long, then one probe decides (default 5s; 0 = no breaker)
	EgressHopLimit      int           // IPV6_MULTICAST_HOPS for beacons and multicast retransmits; 1 = one segment, raise to cross routers. Same as shard-proxy -egress-hoplimit.
	EgressMulticastLoop bool          // IPV6_MULTICAST_LOOP on the retransmit socket; REQUIRED on a collapsed/mesh router node where egress rides a dummy mc-local iface, the kernel only submits locally-originated multicast to the MFC (for forwarding onto tunnels) when loop is on. Mirrors shard-proxy EGRESS_MULTICAST_LOOP. Default off.

	// NACK proxying (cross-domain recovery). When enabled, a cache miss
	// triggers an asynchronous recovery from an upstream retry-endpoint.
	ProxyEnabled           bool
	UpstreamRetryEndpoints []string      // upstream NACK targets (host:port)
	ProxyTimeout           time.Duration // per-upstream response wait
	ProxyMaxEndpoints      int           // upstream endpoints tried per gap (0 = all)
	ProxyDedupWindow       time.Duration // in-flight SETNX claim TTL
	ProxyWorkers           int           // recovery worker goroutines
	ProxyQueue             int           // recovery job queue depth

	// Rate limiting
	RLIPRate         float64       // IP rate limit (tokens per second)
	RLIPBurst        int           // IP burst size
	RLSenderRate     float64       // Alias for RLChainRate (backward-compat)
	RLSenderWindow   time.Duration // Alias for RLChainWindow (backward-compat)
	RLChainRate      float64       // Max NACKs per window per (srcIP, HashKey)
	RLChainWindow    time.Duration // Sliding window for per-HashKey limiter
	RLSequenceMax    int           // Max requests per SeqNum per SequenceWindow
	RLSequenceWindow time.Duration // SeqNum sliding window duration
	RLGroupRate      float64       // Retransmits per second per (srcIP, groupIdx)
	RLGroupBurst     int           // Burst size per (srcIP, groupIdx)

	// Runtime
	NumWorkers   int           // Worker goroutines for multicast ingress (-ingress-workers)
	RecvBufBytes int           // SO_RCVBUF asked for each ingress socket, multicast and tee (-ingress-recv-buf-bytes)
	QueueDepth   int           // Datagrams queued between receive and processing, per ingress socket (-ingress-queue-depth)
	IngressProcs int           // Processing goroutines per ingress socket (-ingress-procs)
	IngressGRO   bool          // Receive GRO on the multicast ingress sockets (-ingress-gro)
	Debug        bool          // Enable per-packet debug logging
	DrainTimeout time.Duration // Pre-drain delay before closing sockets

	// Observability
	MetricsAddr   string        // HTTP bind address for /metrics, /healthz, /readyz
	PprofListen   string        // loopback address for net/http/pprof; "" = off
	InstanceID    string        // OTel service.instance.id
	OTLPEndpoint  string        // gRPC OTLP endpoint (empty = disabled)
	OTLPInterval  time.Duration // OTLP push interval
	LogFormat     string        // "text" (default) | "json"
	LogLevel      string        // debug|info|warn|error
	TraceSampling float64       // 0..1 head sampling ratio; 0 disables tracing

	// Beacon (BRC-126 endpoint discovery)
	BeaconEnabled bool
	BeaconPort    int // destination UDP port of ADVERT beacons (the listener's -beacon-port)

	// ControlGroupCompat selects which multicast prefix the control-plane
	// groups (BRC-129 index 0xFFFD: ADVERT beacon + BRC-139 manifest) are
	// derived from: "asm-only" | "both" | "derived". All three resolve to
	// the same FF0X::B group at site and global scope; see
	// config/controlgroup.go.
	ControlGroupCompat   string
	BeaconTier           uint          // 0 = closest to source
	BeaconPreference     uint          // weighting within tier; higher = preferred
	BeaconInterval       time.Duration // ADVERT cadence
	BeaconScope          string        // "site" | "org" | "global" | "both" | "all"
	BeaconScopeByte      byte          // derived: 0x05 | 0x08 | 0x0E | 0xFF
	BeaconFlagsUnicast   bool
	BeaconFlagsMulticast bool
	BeaconFlagsDraining  bool
	BeaconNACKAddr       string // explicit IPv6 unicast NACK address for ADVERT; auto-detected if empty

	// BRC-132 subtree data
	SubtreeDataEnabled bool // join GroupSubtreeDataAnnounce (0xFFFB) for subtree data caching

	// Response suppression (BRC-126)
	SuppressACK  bool // do not emit ACK responses
	SuppressMISS bool // do not emit MISS responses

	// ThrottleResponse emits a THROTTLED hint on honest-congestion throttles
	// (sequence/chain/group tiers) so listeners hold instead of timing out;
	// the IP flood tier stays silent.
	ThrottleResponse bool
}

// Load parses flags and environment variables, validates all values, and
// returns a populated Config. It calls flag.Parse internally; callers
// must not call flag.Parse separately.
func Load() (*Config, error) {
	c := &Config{}

	flag.StringVar(&c.MCIface, "mc-iface", envStr("MC_IFACE", "eth0"),
		"NIC for multicast ingress")
	flag.IntVar(&c.ListenPort, "listen-port", envInt("LISTEN_PORT", 9001),
		"multicast listen port")
	teeListen := flag.String("tee-listen", envStr("TEE_LISTEN", ""),
		"loopback host:port (e.g. [::1]:9002) for the tee ingest socket fed by a co-resident proxy/listener -retry-tee; must be a loopback literal; empty = disabled")
	flag.StringVar(&c.TeeRing, "tee-ring", envStr("TEE_RING", ""),
		"shared-memory tee ring file (a path on /dev/shm) written by any co-resident process in the shard-common teering ring format: its raw frames are read from the ring instead of a loopback socket; empty = disabled; may be set beside -tee-listen")
	flag.BoolVar(&c.MCJoinEnabled, "mc-join-enabled", envBool("MC_JOIN_ENABLED", true),
		"join multicast groups and bind the wildcard data port for cache ingest; false = tee-only ingest (requires -tee-listen or -tee-ring; frees the shared data port on a collapsed node)")

	flag.StringVar(&c.CacheBackend, "cache-backend", envStr("CACHE_BACKEND", "memory"),
		"cache backend: memory | redis | aerospike")
	flag.StringVar(&c.RedisAddr, "redis-addr", envStr("REDIS_ADDR", ""),
		"Redis-protocol address (Redis/Valkey/Dragonfly); required when cache-backend=redis; also enables cross-instance dedup when cache-backend=memory")
	aeroHosts := flag.String("aerospike-hosts", envStr("AEROSPIKE_HOSTS", ""),
		"Aerospike seed nodes host:port (comma-separated); required when cache-backend=aerospike")
	flag.StringVar(&c.AeroNamespace, "aerospike-namespace", envStr("AEROSPIKE_NAMESPACE", "cache"),
		"Aerospike namespace for the frame cache")
	flag.StringVar(&c.AeroSet, "aerospike-set", envStr("AEROSPIKE_SET", "bre"),
		"Aerospike set for the frame cache")
	flag.DurationVar(&c.CacheDialTimeout, "cache-dial-timeout", envDuration("CACHE_DIAL_TIMEOUT", time.Second),
		"backend dial timeout")
	flag.DurationVar(&c.CacheOpTimeout, "cache-op-timeout", envDuration("CACHE_OP_TIMEOUT", time.Second),
		"backend per-operation timeout")
	flag.DurationVar(&c.CacheTTL, "cache-ttl", envDuration("CACHE_TTL", 60*time.Second),
		"cache TTL for frames (fallback default for any per-FrameVer TTL not explicitly set)")
	flag.DurationVar(&c.CacheTTLTx, "cache-ttl-tx", envDuration("CACHE_TTL_TX", defaultCacheTTLTx),
		"cache TTL for regular tx frames (BRC-124/128, FrameVer V2)")
	flag.DurationVar(&c.CacheTTLBlock, "cache-ttl-block", envDuration("CACHE_TTL_BLOCK", defaultCacheTTLBlock),
		"cache TTL for block control frames (BRC-131, FrameVer V4)")
	flag.DurationVar(&c.CacheTTLSubtree, "cache-ttl-subtree", envDuration("CACHE_TTL_SUBTREE", defaultCacheTTLSubtree),
		"cache TTL for subtree data frames (BRC-132, FrameVer V5)")
	flag.DurationVar(&c.CacheTTLAnchor, "cache-ttl-anchor", envDuration("CACHE_TTL_ANCHOR", defaultCacheTTLAnchor),
		"cache TTL for anchor tx frames (BRC-134, FrameVer V6)")
	flag.DurationVar(&c.CacheTTLBEEF, "cache-ttl-beef", envDuration("CACHE_TTL_BEEF", defaultCacheTTLBEEF),
		"cache TTL for BEEF object frames (BRC-148, FrameVer V9)")
	flag.BoolVar(&c.BEEFEnabled, "beef-enabled", envBool("BEEF_ENABLED", false),
		"join and serve the BRC-148 BEEF plane band (0x1000 + 2^beef-shard-bits groups)")
	beefBits := flag.Uint("beef-shard-bits", uint(envInt("BEEF_SHARD_BITS", 0)),
		"BRC-148 BEEF plane shard-bit width (0-12, 0 = single group); must match proxy")
	flag.IntVar(&c.CacheMaxKeys, "cache-max-keys", envInt("CACHE_MAX_KEYS", 0),
		"maximum number of keys in cache (0 = no limit)")
	flag.IntVar(&c.CacheMaxBytes, "cache-max-bytes", envInt("CACHE_MAX_BYTES", 0),
		"maximum bytes of cached fragments in the memory backend (0 = no limit); size it as the repair window times the plane's rate, under GOMEMLIMIT with room for the collector")
	flag.IntVar(&c.CacheArenaBytes, "cache-arena-bytes", envInt("CACHE_ARENA_BYTES", 0),
		"memory backend: keep cached fragments in one block of this many bytes, allocated at start (0 = allocate each fragment); the block's size is then the byte cap and -cache-max-bytes is not read")

	flag.IntVar(&c.NACKPort, "nack-port", envInt("NACK_PORT", 9300),
		"NACK listen port")
	flag.IntVar(&c.NACKWorkers, "nack-workers", envInt("NACK_WORKERS", runtime.NumCPU()),
		"NACK worker goroutines")
	flag.IntVar(&c.NumWorkers, "ingress-workers", envInt("INGRESS_WORKERS", 1),
		"multicast ingress workers: each joins every Nth group on its own socket, so the cache's receive path scales across cores (one worker carries about 100k datagrams/s). More workers than groups are trimmed to the group count")

	flag.IntVar(&c.RecvBufBytes, "ingress-recv-buf-bytes", envInt("INGRESS_RECV_BUF_BYTES", 64<<20),
		"receive buffer asked for each ingress socket, the multicast workers' and the tee's (SO_RCVBUF, clamped by net.core.rmem_max). An origin's proxy flushes a whole object as one burst: a 4 MiB piece at a 9000-byte fragment MTU is 4.7 MB, and the tee carries every fragment the listener gets, so this must hold the burst or the cache misses exactly the frames a NACK will ask for")
	flag.IntVar(&c.QueueDepth, "ingress-queue-depth", envInt("INGRESS_QUEUE_DEPTH", 1024),
		"datagrams queued between an ingress socket's receive loop and its processors. The receive loop drains the socket in batches and never decodes or stores, so the kernel buffer empties while frames are processed. When the queue stays full past 100 ms the datagram is dropped and counted (bre_frames_dropped_total{reason=\"queue_full\"})")
	flag.IntVar(&c.IngressProcs, "ingress-procs", envInt("INGRESS_PROCS", 4),
		"processing goroutines per ingress socket, multicast and tee. Each datagram goes to the one chosen by its cache key (HashKey, SeqNum), so every write of one key keeps its order")
	flag.BoolVar(&c.IngressGRO, "ingress-gro", envBool("INGRESS_GRO", false),
		"receive GRO on each multicast ingress socket (UDP_GRO, Linux): the kernel hands a run of equal datagrams from one sender over as one message and the processor splits it, so a plane of large fragments costs a fraction of the kernel queue work and socket reads; a kernel without it is logged and read as before")
	egressFlag := flag.String("egress-iface", envStr("EGRESS_IFACE", "eth0"),
		"comma-separated NIC names for multicast egress")
	flag.IntVar(&c.EgressPort, "egress-port", envInt("EGRESS_PORT", 9001),
		"destination UDP port for retransmitted frames")
	flag.DurationVar(&c.DedupWindow, "dedup-window", envDuration("DEDUP_WINDOW", 60*time.Second),
		"retransmission deduplication window")
	flag.DurationVar(&c.DedupClaimTimeout, "dedup-claim-timeout", envDuration("DEDUP_CLAIM_TIMEOUT", DefaultDedupClaimTimeout),
		"per-claim timeout of the cross-instance dedup claims (retransmit and NACK proxy), which run on a backend client of their own: a claim not answered in time fails open (the frame is sent without it)")
	flag.DurationVar(&c.DedupBreakerWindow, "dedup-breaker-window", envDuration("DEDUP_BREAKER_WINDOW", DefaultDedupBreakerWindow),
		"after a dedup claim fails, skip claims for this long (fail open at once), then let one probe claim decide whether they resume; 0 = no breaker (every claim waits on the backend)")

	flag.BoolVar(&c.ProxyEnabled, "proxy-enabled", envBool("PROXY_ENABLED", false),
		"recover cache misses from an upstream retry-endpoint (cross-domain NACK proxying)")
	upstreamFlag := flag.String("upstream-retry-endpoints", envStr("UPSTREAM_RETRY_ENDPOINTS", ""),
		"CSV of upstream retry-endpoint NACK targets (host:port); required when -proxy-enabled")
	flag.DurationVar(&c.ProxyTimeout, "proxy-timeout", envDuration("PROXY_TIMEOUT", 300*time.Millisecond),
		"per-upstream response wait for a proxied NACK")
	flag.IntVar(&c.ProxyMaxEndpoints, "proxy-max-endpoints", envInt("PROXY_MAX_ENDPOINTS", 0),
		"upstream endpoints tried per gap (0 = all)")
	flag.DurationVar(&c.ProxyDedupWindow, "proxy-dedup-window", envDuration("PROXY_DEDUP_WINDOW", 60*time.Second),
		"in-flight SETNX claim TTL deduping sibling endpoints (shared cache backend only)")
	flag.IntVar(&c.ProxyWorkers, "proxy-workers", envInt("PROXY_WORKERS", 4),
		"proxy recovery worker goroutines")
	flag.IntVar(&c.ProxyQueue, "proxy-queue", envInt("PROXY_QUEUE", 1024),
		"proxy recovery job queue depth")

	flag.Float64Var(&c.RLIPRate, "rl-ip-rate", envFloat("RL_IP_RATE", 100),
		"IP rate limit (tokens per second)")
	flag.IntVar(&c.RLIPBurst, "rl-ip-burst", envInt("RL_IP_BURST", 10),
		"IP rate limit burst size")
	flag.Float64Var(&c.RLSenderRate, "rl-sender-rate", envFloat("RL_SENDER_RATE", 0),
		"alias for rl-chain-rate (backward-compat)")
	flag.DurationVar(&c.RLSenderWindow, "rl-sender-window", envDuration("RL_SENDER_WINDOW", 0),
		"alias for rl-chain-window (backward-compat)")
	flag.Float64Var(&c.RLChainRate, "rl-chain-rate", envFloat("RL_CHAIN_RATE", 500),
		"max NACKs per window per (srcIP, HashKey)")
	flag.DurationVar(&c.RLChainWindow, "rl-chain-window", envDuration("RL_CHAIN_WINDOW", time.Minute),
		"sliding window for per-chain NACK limiter")
	flag.IntVar(&c.RLSequenceMax, "rl-sequence-max", envInt("RL_SEQUENCE_MAX", 100),
		"max requests per SequenceID per sliding window")
	flag.DurationVar(&c.RLSequenceWindow, "rl-sequence-window", envDuration("RL_SEQUENCE_WINDOW", time.Minute),
		"SequenceID sliding window duration")
	flag.Float64Var(&c.RLGroupRate, "rl-group-rate", envFloat("RL_GROUP_RATE", 200),
		"retransmits per second per (srcIP, groupIdx)")
	flag.IntVar(&c.RLGroupBurst, "rl-group-burst", envInt("RL_GROUP_BURST", 50),
		"burst size per (srcIP, groupIdx) for group retransmit limiter")

	flag.StringVar(&c.MCScope, "scope", envStr("MC_SCOPE", "site"),
		"multicast scope: link | site | org | global (site|global also accepted in SSM mode)")
	groupIDFlag := flag.String("mc-group-id", envStr("MC_GROUP_ID", "0x000B"),
		"IANA group-id (bytes 12–13 of the IPv6 multicast address); default 0x000B (IANA Bitcoin)")
	flag.StringVar(&c.SourceMode, "source-mode", envStr("SOURCE_MODE", "asm"),
		"multicast addressing model: asm | ssm")
	flag.StringVar(&c.BindSource, "bind-source", envStr("BIND_SOURCE", ""),
		"optional IPv6 literal to bind for beacon egress (so SSM listeners can pre-declare this retry-endpoint as a beacon source)")
	ssmBootstrapManifest := flag.String("ssm-bootstrap-manifest", envStr("SSM_BOOTSTRAP_MANIFEST", ""),
		"CSV of shard-manifest sources (IPv6 literals or DNS names); resolved at startup (fail-closed) but feeds no join: this endpoint does not join the manifest group, and block-broadcast (0xFFFE) takes -ssm-publishers-static")
	ssmBootstrapBeacon := flag.String("ssm-bootstrap-beacon", envStr("SSM_BOOTSTRAP_BEACON", ""),
		"CSV of retry-endpoint sources of the beacon group (typically a headless-Service name fronting retry-endpoint pods); resolved at startup (fail-closed) but feeds no join: this endpoint sends ADVERTs and does not join the beacon group")
	ssmBootstrapSubtreeAnn := flag.String("ssm-bootstrap-subtree-announce", envStr("SSM_BOOTSTRAP_SUBTREE_ANNOUNCE", ""),
		"CSV of subtree-announce emitter sources for SSM join of that control group")
	ssmPublishersStatic := flag.String("ssm-publishers-static", envStr("SSM_PUBLISHERS_STATIC", ""),
		"lab/CI escape hatch: CSV of data-plane publisher IPv6 sources, the (S,G) roster of the shard groups, the BEEF band and block-broadcast (0xFFFE) (production uses manifest discovery)")
	flag.DurationVar(&c.SSMBootstrapRefresh, "ssm-bootstrap-refresh", envDuration("SSM_BOOTSTRAP_REFRESH", 30*time.Second),
		"DNS re-resolve interval for SSM bootstrap entries")

	flag.BoolVar(&c.SubtreeDataEnabled, "subtree-data-enabled", envBool("SUBTREE_DATA_ENABLED", false),
		"enable BRC-132 subtree data caching: join GroupSubtreeDataAnnounce (0xFFFB) group")
	flag.IntVar(&c.EgressHopLimit, "egress-hoplimit", envInt("EGRESS_HOPLIMIT", 1),
		"IPv6 multicast hop limit for beacons and multicast retransmits (IPV6_MULTICAST_HOPS); raise above 1 for routed/tunneled mesh fabrics")
	flag.BoolVar(&c.EgressMulticastLoop, "egress-multicast-loop", envBool("EGRESS_MULTICAST_LOOP", false),
		"IPV6_MULTICAST_LOOP on the retransmit socket (collapsed/mesh node: lets locally-originated retransmits reach the MFC for fan-out onto tunnels)")
	flag.BoolVar(&c.Debug, "debug", envBool("DEBUG", false),
		"enable per-packet debug logging; deprecated alias for -log-level=debug")
	flag.StringVar(&c.LogFormat, "log-format", envStr("LOG_FORMAT", "text"),
		"log output format: text (default, stderr) | json (stdout, for log aggregation)")
	flag.StringVar(&c.LogLevel, "log-level", envStr("LOG_LEVEL", "info"),
		"log level: debug|info|warn|error (overridden to debug when -debug is set)")
	flag.Float64Var(&c.TraceSampling, "trace-sampling", envFloat("TRACE_SAMPLING", 0),
		"distributed-trace head sampling ratio 0..1 (0 = tracing off; exports via -otlp-endpoint)")
	flag.DurationVar(&c.DrainTimeout, "drain-timeout", envDuration("DRAIN_TIMEOUT", 0),
		"pre-drain delay before closing sockets")

	flag.StringVar(&c.MetricsAddr, "metrics-addr", envStr("METRICS_ADDR", ":9400"),
		"HTTP bind address for /metrics, /healthz, /readyz")
	flag.StringVar(&c.PprofListen, "pprof-listen", envStr("PPROF_LISTEN", ""),
		"loopback address (e.g. 127.0.0.1:6071) serving net/http/pprof for profiling; empty = off")
	flag.StringVar(&c.InstanceID, "instance", envStr("INSTANCE_ID", ""),
		"OTel service.instance.id (default: hostname)")
	flag.StringVar(&c.OTLPEndpoint, "otlp-endpoint", envStr("OTLP_ENDPOINT", ""),
		"OTLP gRPC endpoint for metric push (empty = disabled)")
	otlpInterval := flag.Duration("otlp-interval", envDuration("OTLP_INTERVAL", 30*time.Second),
		"OTLP push interval")

	shardBitsDefault := uint(envInt("SHARD_BITS", 2))
	bits := flag.Uint("shard-bits", shardBitsDefault,
		"txid prefix bit width used as the shard key (1–12)")

	// Beacon flags.
	flag.BoolVar(&c.BeaconEnabled, "beacon-enabled", envBool("BEACON_ENABLED", true),
		"enable ADVERT beacon multicasting")
	beaconTier := flag.Uint("beacon-tier", uint(envInt("BEACON_TIER", 0)),
		"beacon tier (0 = closest to source)")
	beaconPref := flag.Uint("beacon-preference", uint(envInt("BEACON_PREFERENCE", 128)),
		"beacon preference within tier (higher = preferred)")
	flag.IntVar(&c.BeaconPort, "beacon-port", envInt("BEACON_PORT", 9300),
		"destination UDP port of ADVERT beacons; must equal the listeners' -beacon-port")
	flag.DurationVar(&c.BeaconInterval, "beacon-interval", envDuration("BEACON_INTERVAL", 60*time.Second),
		"beacon multicast interval")
	flag.StringVar(&c.BeaconScope, "beacon-scope", envStr("BEACON_SCOPE", "site"),
		"beacon scope: site | org | global | both | all")
	flag.StringVar(&c.ControlGroupCompat, "control-group-compat", envStr("CONTROL_GROUP_COMPAT", ControlGroupASMOnly),
		"prefix for the BRC-129 0xFFFD control groups this endpoint advertises into: "+
			"'asm-only' (default) = the scope-table FF0X form; "+
			"'both' = scope-table and -source-mode-derived prefixes, deduplicated; "+
			"'derived' = BRC-126/129 derivation from -source-mode and scope. "+
			"All three yield FF05::B:FFFD at site and FF0E::B:FFFD at global")
	flag.BoolVar(&c.BeaconFlagsUnicast, "beacon-flags-unicast", envBool("BEACON_FLAGS_UNICAST", false),
		"advertise unicast retransmit support")
	flag.BoolVar(&c.BeaconFlagsMulticast, "beacon-flags-multicast", envBool("BEACON_FLAGS_MULTICAST", true),
		"advertise multicast retransmit support")
	flag.BoolVar(&c.BeaconFlagsDraining, "beacon-flags-draining", envBool("BEACON_FLAGS_DRAINING", false),
		"advertise draining status (listeners will not add this endpoint)")
	flag.StringVar(&c.BeaconNACKAddr, "nack-addr", envStr("NACK_ADDR", ""),
		"explicit IPv6 unicast address for ADVERT (auto-detected from egress iface if empty)")

	// Response suppression flags.
	flag.BoolVar(&c.SuppressACK, "suppress-ack", envBool("SUPPRESS_ACK", false),
		"suppress ACK responses (listeners fall back to timeout + backoff)")
	flag.BoolVar(&c.SuppressMISS, "suppress-miss", envBool("SUPPRESS_MISS", false),
		"suppress MISS responses")
	flag.BoolVar(&c.ThrottleResponse, "rl-throttle-response", envBool("RL_THROTTLE_RESPONSE", false),
		"reply to sequence/chain/group rate-limit throttles with a THROTTLED backoff hint (IP flood tier stays silent)")

	flag.Parse()

	// Resolve per-FrameVer cache TTLs.
	//
	// Detect explicit-ness via env presence (already applied to defaults
	// above) plus flag.Visit (CLI overrides). For any per-FrameVer TTL not
	// explicitly set, fall back to CACHE_TTL when the operator set it
	// explicitly; otherwise keep the differentiated default.
	cacheTTLExplicit := os.Getenv("CACHE_TTL") != ""
	ttlTxExplicit := os.Getenv("CACHE_TTL_TX") != ""
	ttlBlockExplicit := os.Getenv("CACHE_TTL_BLOCK") != ""
	ttlSubtreeExplicit := os.Getenv("CACHE_TTL_SUBTREE") != ""
	ttlAnchorExplicit := os.Getenv("CACHE_TTL_ANCHOR") != ""
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "cache-ttl":
			cacheTTLExplicit = true
		case "cache-ttl-tx":
			ttlTxExplicit = true
		case "cache-ttl-block":
			ttlBlockExplicit = true
		case "cache-ttl-subtree":
			ttlSubtreeExplicit = true
		case "cache-ttl-anchor":
			ttlAnchorExplicit = true
		}
	})
	resolveCacheTTLs(c, cacheTTLExplicit, ttlTxExplicit, ttlBlockExplicit, ttlSubtreeExplicit, ttlAnchorExplicit)

	c.BeaconTier = *beaconTier
	c.BeaconPreference = *beaconPref

	// Validate shard bit width. BRC-129 zones the 16-bit shard space: shard
	// group indices are 0x0000–0x0FFF, so bits is bounded at 12.
	if *bits < 1 || *bits > 12 {
		return nil, fmt.Errorf("shard-bits must be in [1, 12], got %d", *bits)
	}
	if c.EgressHopLimit < 0 || c.EgressHopLimit > 255 {
		return nil, fmt.Errorf("egress-hoplimit must be in [0, 255], got %d", c.EgressHopLimit)
	}
	if c.BeaconPort < 1 || c.BeaconPort > 65535 {
		return nil, fmt.Errorf("beacon-port must be in [1, 65535], got %d", c.BeaconPort)
	}
	c.ShardBits = *bits
	if *beefBits > 12 {
		return nil, fmt.Errorf("beef-shard-bits must be in [0, 12], got %d", *beefBits)
	}
	c.BEEFShardBits = *beefBits
	c.NumGroups = 1 << c.ShardBits
	c.OTLPInterval = *otlpInterval

	// Resolve multicast scope + source-mode → upper-16-bit prefix.
	switch strings.ToLower(c.SourceMode) {
	case "asm":
		c.SourceMode = "asm"
		prefix, ok := Scopes[c.MCScope]
		if !ok {
			return nil, fmt.Errorf("unknown scope %q; valid values: link, site, org, global", c.MCScope)
		}
		c.MCPrefix = prefix
	case "ssm":
		c.SourceMode = "ssm"
		scope, err := shard.ParseScope(c.MCScope)
		if err != nil {
			return nil, fmt.Errorf("source-mode=ssm requires -scope site|global: %w", err)
		}
		prefix, err := shard.Prefix(shard.SourceModeSSM, scope)
		if err != nil {
			return nil, err
		}
		c.MCPrefix = prefix
	default:
		return nil, fmt.Errorf("invalid source-mode %q (asm|ssm)", c.SourceMode)
	}

	c.SSMBootstrapManifest = splitCSV(*ssmBootstrapManifest)
	c.SSMBootstrapBeacon = splitCSV(*ssmBootstrapBeacon)
	c.SSMBootstrapSubtreeAnn = splitCSV(*ssmBootstrapSubtreeAnn)
	c.SSMPublishersStatic = splitCSV(*ssmPublishersStatic)
	if c.SSMBootstrapRefresh <= 0 {
		return nil, fmt.Errorf("ssm-bootstrap-refresh must be > 0")
	}
	if c.SourceMode == "ssm" {
		if c.BindSource != "" {
			ip := net.ParseIP(c.BindSource)
			if ip == nil || ip.To4() != nil {
				return nil, fmt.Errorf("invalid -bind-source %q: must be an IPv6 literal", c.BindSource)
			}
		}
		// Posture C requires at least one bootstrap list OR a static
		// data-plane source list (lab/CI). Fail closed otherwise so
		// operators don't silently get ASM fallback.
		if len(c.SSMBootstrapManifest) == 0 &&
			len(c.SSMBootstrapBeacon) == 0 &&
			len(c.SSMBootstrapSubtreeAnn) == 0 &&
			len(c.SSMPublishersStatic) == 0 {
			return nil, fmt.Errorf("source-mode=ssm requires at least one of -ssm-bootstrap-manifest/-beacon/-subtree-announce or -ssm-publishers-static")
		}
		if len(c.SSMPublishersStatic) > 16 && len(c.SSMBootstrapManifest) == 0 {
			return nil, fmt.Errorf("ssm-publishers-static has %d entries; production at this size must use manifest discovery (set -ssm-bootstrap-manifest)", len(c.SSMPublishersStatic))
		}
	}

	// Parse IANA group-id (default 0x000B = IANA Bitcoin allocation).
	gid, err := parseGroupID(*groupIDFlag)
	if err != nil {
		return nil, fmt.Errorf("invalid -mc-group-id %q: %w", *groupIDFlag, err)
	}
	c.MCGroupID = gid

	// Validate tee ingest. The tee socket accepts source-asserting envelopes,
	// so it must never be reachable off-node: loopback literals only.
	if *teeListen != "" {
		ap, err := netip.ParseAddrPort(*teeListen)
		if err != nil {
			return nil, fmt.Errorf("invalid -tee-listen %q: %w", *teeListen, err)
		}
		if !ap.Addr().IsLoopback() || ap.Addr().Is4() || ap.Addr().Is4In6() {
			return nil, fmt.Errorf("-tee-listen %q must be an IPv6 loopback literal such as [::1]:9002 (the tee envelope asserts frame sources, and the socket is AF_INET6)", *teeListen)
		}
		if ap.Port() == 0 {
			return nil, fmt.Errorf("-tee-listen %q must carry an explicit port", *teeListen)
		}
		c.TeeListen = ap
	}
	// pprof exposes the process's internals: loopback literals only.
	if c.PprofListen != "" {
		ap, err := netip.ParseAddrPort(c.PprofListen)
		if err != nil {
			return nil, fmt.Errorf("invalid -pprof-listen %q: %w", c.PprofListen, err)
		}
		if !ap.Addr().IsLoopback() {
			return nil, fmt.Errorf("-pprof-listen %q must be a loopback literal such as 127.0.0.1:6071", c.PprofListen)
		}
	}
	if !c.MCJoinEnabled && !c.TeeListen.IsValid() && c.TeeRing == "" {
		return nil, fmt.Errorf("mc-join-enabled=false requires -tee-listen or -tee-ring: with neither multicast join nor tee ingest the cache never fills and every NACK is answered MISS")
	}

	// Parse Aerospike seed nodes.
	for _, h := range strings.Split(*aeroHosts, ",") {
		if h = strings.TrimSpace(h); h != "" {
			c.AeroHosts = append(c.AeroHosts, h)
		}
	}

	// Validate cache backend.
	switch c.CacheBackend {
	case "memory", "redis", "aerospike":
	default:
		return nil, fmt.Errorf("cache-backend must be 'memory', 'redis', or 'aerospike', got %q", c.CacheBackend)
	}
	if c.CacheBackend == "redis" && c.RedisAddr == "" {
		return nil, fmt.Errorf("redis-addr required when cache-backend=redis")
	}
	if c.CacheBackend == "aerospike" && len(c.AeroHosts) == 0 {
		return nil, fmt.Errorf("aerospike-hosts required when cache-backend=aerospike")
	}

	// Validate per-FrameVer TTLs.
	for name, ttl := range map[string]time.Duration{
		"cache-ttl-tx":      c.CacheTTLTx,
		"cache-ttl-block":   c.CacheTTLBlock,
		"cache-ttl-subtree": c.CacheTTLSubtree,
		"cache-ttl-anchor":  c.CacheTTLAnchor,
		"cache-ttl-beef":    c.CacheTTLBEEF,
	} {
		if ttl <= 0 {
			return nil, fmt.Errorf("%s must be > 0, got %s", name, ttl)
		}
	}

	// Dedup claims: the claim timeout must be positive; a breaker window of 0
	// turns the breaker off.
	if c.DedupClaimTimeout <= 0 {
		return nil, fmt.Errorf("dedup-claim-timeout must be > 0, got %s", c.DedupClaimTimeout)
	}
	if c.DedupBreakerWindow < 0 {
		return nil, fmt.Errorf("dedup-breaker-window must be >= 0 (0 = no breaker), got %s", c.DedupBreakerWindow)
	}

	// Ingress workers partition the groups: each socket joins every Nth group
	// and, with IPV6_MULTICAST_ALL off (Linux), receives only those, so no frame
	// is cached twice. Elsewhere multicast is delivered to every socket bound to
	// the port, and several workers WOULD duplicate each frame, so they stay at
	// one.
	if c.NumWorkers < 1 || runtime.GOOS != "linux" {
		c.NumWorkers = 1
	}

	if c.QueueDepth <= 0 {
		return nil, fmt.Errorf("ingress-queue-depth must be > 0, got %d", c.QueueDepth)
	}
	if c.IngressProcs <= 0 {
		return nil, fmt.Errorf("ingress-procs must be > 0, got %d", c.IngressProcs)
	}

	// Default NACK workers to NumCPU if set to zero.
	if c.NACKWorkers <= 0 {
		c.NACKWorkers = runtime.NumCPU()
	}

	// Parse and validate egress interfaces.
	for _, name := range strings.Split(*egressFlag, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if _, err := net.InterfaceByName(name); err != nil {
			return nil, fmt.Errorf("egress interface %q not found: %w", name, err)
		}
		c.EgressIfaces = append(c.EgressIfaces, name)
	}
	if len(c.EgressIfaces) == 0 {
		return nil, fmt.Errorf("at least one egress interface must be specified via -egress-iface")
	}

	// NACK proxying.
	c.UpstreamRetryEndpoints = splitCSV(*upstreamFlag)
	if c.ProxyEnabled {
		if len(c.UpstreamRetryEndpoints) == 0 {
			return nil, fmt.Errorf("proxy-enabled requires at least one -upstream-retry-endpoints (host:port)")
		}
		for _, ep := range c.UpstreamRetryEndpoints {
			if _, _, err := net.SplitHostPort(ep); err != nil {
				return nil, fmt.Errorf("invalid -upstream-retry-endpoints entry %q: %w", ep, err)
			}
		}
		if c.ProxyTimeout <= 0 {
			return nil, fmt.Errorf("proxy-timeout must be > 0, got %s", c.ProxyTimeout)
		}
		if c.ProxyMaxEndpoints < 0 {
			return nil, fmt.Errorf("proxy-max-endpoints must be >= 0, got %d", c.ProxyMaxEndpoints)
		}
		if c.ProxyWorkers <= 0 {
			c.ProxyWorkers = 4
		}
		if c.ProxyQueue <= 0 {
			return nil, fmt.Errorf("proxy-queue must be > 0, got %d", c.ProxyQueue)
		}
	}

	// Validate beacon scope and tier/preference ranges.
	switch c.BeaconScope {
	case "site":
		c.BeaconScopeByte = 0x05
	case "org":
		c.BeaconScopeByte = 0x08
	case "global":
		c.BeaconScopeByte = 0x0E
	case "both", "all":
		c.BeaconScopeByte = 0xFF
	default:
		return nil, fmt.Errorf("beacon-scope must be one of site|org|global|both|all, got %q", c.BeaconScope)
	}

	// Control-plane group prefix (BRC-126 §Beacon Scopes / BRC-129 §Source
	// Mode and Address Range). See config/controlgroup.go.
	c.ControlGroupCompat = strings.ToLower(strings.TrimSpace(c.ControlGroupCompat))
	switch c.ControlGroupCompat {
	case ControlGroupASMOnly, ControlGroupBoth, ControlGroupDerived:
	default:
		return nil, fmt.Errorf("invalid -control-group-compat %q (%s)",
			c.ControlGroupCompat, strings.Join(ControlGroupCompatValues, "|"))
	}
	if c.BeaconEnabled {
		if _, err := c.BeaconGroupPrefixes(); err != nil {
			return nil, fmt.Errorf("beacon group: %w", err)
		}
	}
	// 255 (0xFF) is the sentinel a listener assigns to statically configured
	// endpoints so they sort last; advertising it would make this endpoint
	// indistinguishable from a fallback seed.
	if c.BeaconTier > 254 {
		return nil, fmt.Errorf("beacon-tier must be in [0, 254] (255 is reserved for static seeds), got %d", c.BeaconTier)
	}
	if c.BeaconPreference > 255 {
		return nil, fmt.Errorf("beacon-preference must fit in uint8, got %d", c.BeaconPreference)
	}
	if c.BeaconInterval < time.Second {
		return nil, fmt.Errorf("beacon-interval must be ≥ 1s (advert carries an integer seconds field), got %s", c.BeaconInterval)
	}
	if c.BeaconNACKAddr != "" {
		ip := net.ParseIP(c.BeaconNACKAddr)
		if ip == nil || ip.To16() == nil || ip.To4() != nil {
			return nil, fmt.Errorf("nack-addr must be a valid IPv6 unicast address, got %q", c.BeaconNACKAddr)
		}
	}

	return c, nil
}

// resolveCacheTTLs applies the per-FrameVer TTL fallback rule:
// for any per-type TTL that was not explicitly set by the operator,
// substitute CacheTTL when the operator set it explicitly. The
// differentiated defaults from envDuration remain in place when neither
// the per-type knob nor CACHE_TTL was set.
func resolveCacheTTLs(c *Config, cacheTTLExplicit, txExplicit, blockExplicit, subtreeExplicit, anchorExplicit bool) {
	if !cacheTTLExplicit {
		return
	}
	if !txExplicit {
		c.CacheTTLTx = c.CacheTTL
	}
	if !blockExplicit {
		c.CacheTTLBlock = c.CacheTTL
	}
	if !subtreeExplicit {
		c.CacheTTLSubtree = c.CacheTTL
	}
	if !anchorExplicit {
		c.CacheTTLAnchor = c.CacheTTL
	}
}

func envStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envBool(key string, def bool) bool {
	if v := os.Getenv(key); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return def
}

func envFloat(key string, def float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

// parseGroupID accepts either a hex literal (0x000B, 000B) or a decimal
// integer in the range [0, 0xFFFF].
func parseGroupID(s string) (uint16, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("empty value")
	}
	base := 10
	low := strings.ToLower(s)
	if strings.HasPrefix(low, "0x") {
		s = s[2:]
		base = 16
	} else if _, err := strconv.ParseUint(s, 10, 16); err != nil {
		base = 16
	}
	n, err := strconv.ParseUint(s, base, 16)
	if err != nil {
		return 0, err
	}
	return uint16(n), nil
}
