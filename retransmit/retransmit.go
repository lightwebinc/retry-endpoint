// Package retransmit handles retransmitting cached frames to the multicast network.
package retransmit

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lightwebinc/shard-common/frame"
	"github.com/lightwebinc/shard-common/logging"
	"github.com/lightwebinc/shard-common/shard"

	"github.com/lightwebinc/retry-endpoint/cache"
	"github.com/lightwebinc/retry-endpoint/metrics"
)

// DedupErrorLogWindow is the most often a failing dedup claim is logged: the
// first error in a window is logged with the number hidden since the last
// line, the rest only counted (bre_dedup_errors_total). A backend that is
// down fails every claim, so logging each would put a line per NACK in the
// log for as long as the outage lasts.
const DedupErrorLogWindow = 30 * time.Second

// ErrDedupSuppressed reports that a multicast retransmit was NOT put on the
// wire because a sibling instance already claimed this frame's
// (HashKey, SeqNum) within the cross-instance dedup window.
//
// It is not a failure, but it is also not a send: a caller must never report a
// multicast retransmit to the requester on the strength of it. A bare or
// multicast-flagged ACK cancels the listener's gap on trust (BRC-126 § NACK
// Dispatch Flow), and the sibling's copy may have left the wire up to a full
// dedup window ago, so claiming it would close a gap that nothing repaired.
var ErrDedupSuppressed = errors.New("retransmit suppressed by cross-instance dedup")

// Retransmitter handles retransmitting cached frames.
type Retransmitter struct {
	engine      *shard.Engine
	beefEngine  *shard.PlaneEngine // nil = BRC-148 plane disabled (V9 retransmits error)
	ifaces      []*net.Interface
	egressPort  int
	dedupWindow time.Duration
	dedup       cache.Deduper // nil = no cross-instance dedup
	dedupErrLog *logging.Throttle
	rec         *metrics.Recorder
	debug       bool
	log         *slog.Logger

	unicastSrc    net.IP       // optional source IP for the unicast retransmit socket
	unicastConn   *net.UDPConn // opened in Open(); used by RetransmitUnicast
	hopLimit      int          // IPV6_MULTICAST_HOPS on egress sockets; 0 = kernel default (1)
	multicastLoop bool         // IPV6_MULTICAST_LOOP on egress sockets (collapsed/mesh node)

	mu      sync.Mutex
	sockets map[string]*net.UDPConn // iface name -> socket
}

// New constructs a Retransmitter.
func New(
	engine *shard.Engine,
	ifaces []*net.Interface,
	egressPort int,
	dedupWindow time.Duration,
	dedup cache.Deduper,
	rec *metrics.Recorder,
	debug bool,
) *Retransmitter {
	return &Retransmitter{
		engine:      engine,
		ifaces:      ifaces,
		egressPort:  egressPort,
		dedupWindow: dedupWindow,
		dedup:       dedup,
		dedupErrLog: logging.NewThrottle(DedupErrorLogWindow),
		rec:         rec,
		debug:       debug,
		log:         slog.Default().With("component", "retransmit"),
		sockets:     make(map[string]*net.UDPConn),
	}
}

// SetUnicastSource sets the source IP bound on the unicast retransmit socket.
// Set it to the advertised NACK address so the frame returned to a requester
// is sourced from the address its registry expects. Must be called before Open.
func (r *Retransmitter) SetUnicastSource(ip net.IP) { r.unicastSrc = ip }

// SetMulticastLoop enables IPV6_MULTICAST_LOOP on the egress socket(s). Required on a
// collapsed/mesh router node whose egress iface is a dummy (mc-local): the kernel only
// submits locally-originated multicast to the MFC for forwarding onto the fabric
// tunnels when loop is on (mirrors shard-proxy EGRESS_MULTICAST_LOOP). Call before Open.
func (r *Retransmitter) SetMulticastLoop(b bool) { r.multicastLoop = b }

// SetHopLimit sets IPV6_MULTICAST_HOPS for every multicast egress socket.
// 0 leaves the kernel default (1, one segment). Call before the first
// multicast retransmit.
func (r *Retransmitter) SetHopLimit(n int) { r.hopLimit = n }

// Open opens egress sockets for all interfaces plus the unicast retransmit socket.
func (r *Retransmitter) Open() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, iface := range r.ifaces {
		conn, err := r.openEgressSocket(iface)
		if err != nil {
			return fmt.Errorf("open egress socket on %s: %w", iface.Name, err)
		}
		r.sockets[iface.Name] = conn
		r.log.Info("egress socket opened", "iface", iface.Name)
	}

	// Unicast retransmit socket (port 0; source-bound to unicastSrc when set).
	uc, err := net.ListenUDP("udp6", &net.UDPAddr{IP: r.unicastSrc})
	if err != nil {
		return fmt.Errorf("open unicast retransmit socket: %w", err)
	}
	r.unicastConn = uc
	return nil
}

// Close closes all egress sockets.
func (r *Retransmitter) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	var lastErr error
	for name, conn := range r.sockets {
		if err := conn.Close(); err != nil {
			r.log.Warn("close egress socket error", "iface", name, "err", err)
			lastErr = err
		}
	}
	if r.unicastConn != nil {
		if err := r.unicastConn.Close(); err != nil {
			r.log.Warn("close unicast retransmit socket error", "err", err)
			lastErr = err
		}
	}
	return lastErr
}

// RetransmitUnicast sends a cached frame verbatim back to a single requester
// (dst), the source address of an incoming NACK. Unlike the multicast path it
// does NOT apply cross-instance dedup, each requester needs its own copy, and
// the cross-domain NACK proxy depends on this as its only return channel. dst
// must be non-nil.
func (r *Retransmitter) RetransmitUnicast(raw []byte, dst *net.UDPAddr) error {
	if dst == nil {
		return fmt.Errorf("retransmit unicast: nil dst")
	}
	if r.unicastConn == nil {
		return fmt.Errorf("retransmit unicast: socket not open")
	}
	if _, err := r.unicastConn.WriteToUDP(raw, dst); err != nil {
		return err
	}
	if r.debug {
		r.log.Debug("frame retransmitted (unicast)", "dst", dst.String())
	}
	return nil
}

// SetBEEF wires the BRC-148 plane engine used to derive a cached BEEF
// frame's domain-tagged retransmit group from its TopicID. Call before Open.
func (r *Retransmitter) SetBEEF(pe *shard.PlaneEngine) { r.beefEngine = pe }

// targetGroup derives the retransmission destination for a cached frame,
// re-computed from the frame's own fields per FrameVer:
//   - V4/V6: GroupBlockBroadcast (0xFFFE)
//   - V5:    GroupSubtreeDataAnnounce (0xFFFB)
//   - V8:    the group index carried in the bundle header (offset 56)
//   - V9:    BRC-148 domain-tagged group from the TopicID at offset 56 at
//     the BEEF plane's width, never from offset 8 (the ContentID)
//   - else:  shard group derived from the TxID
func (r *Retransmitter) targetGroup(raw []byte, txID [32]byte) (*net.UDPAddr, error) {
	if len(raw) >= 7 {
		switch raw[6] {
		case frame.FrameVerV4, frame.FrameVerV6:
			ctrlIP := shard.GroupAddr(r.engine.Prefix(), r.engine.GroupID(), shard.GroupBlockBroadcast)
			return &net.UDPAddr{IP: ctrlIP, Port: r.egressPort}, nil
		case frame.FrameVerV5:
			subtreeIP := shard.GroupAddr(r.engine.Prefix(), r.engine.GroupID(), shard.GroupSubtreeDataAnnounce)
			return &net.UDPAddr{IP: subtreeIP, Port: r.egressPort}, nil
		case frame.FrameVerV9:
			if r.beefEngine == nil {
				return nil, fmt.Errorf("retransmit: BEEF frame cached but plane disabled")
			}
			if len(raw) < 88 {
				return nil, fmt.Errorf("retransmit: BEEF frame too short for TopicID")
			}
			var topicID [32]byte
			copy(topicID[:], raw[56:88])
			return r.engine.Addr(r.beefEngine.GroupIndex(&topicID), r.egressPort), nil
		case frame.FrameVerV3:
			// BRC-130 fragment: route per the fragmented class (protocol
			// rule: "same as the original frame's group").
			if ff, err := frame.DecodeFragment(raw); err == nil {
				switch ff.OrigFrameVer {
				case frame.FrameVerV4, frame.FrameVerV6:
					ctrlIP := shard.GroupAddr(r.engine.Prefix(), r.engine.GroupID(), shard.GroupBlockBroadcast)
					return &net.UDPAddr{IP: ctrlIP, Port: r.egressPort}, nil
				case frame.FrameVerV5:
					subtreeIP := shard.GroupAddr(r.engine.Prefix(), r.engine.GroupID(), shard.GroupSubtreeDataAnnounce)
					return &net.UDPAddr{IP: subtreeIP, Port: r.egressPort}, nil
				case frame.FrameVerV9:
					if r.beefEngine == nil {
						return nil, fmt.Errorf("retransmit: BEEF fragment cached but plane disabled")
					}
					topicID := ff.SubtreeID // TopicID rides the SubtreeID slot
					return r.engine.Addr(r.beefEngine.GroupIndex(&topicID), r.egressPort), nil
				default:
					groupIdx := r.engine.GroupIndex(&ff.TxID)
					return r.engine.Addr(groupIdx, r.egressPort), nil
				}
			}
		case frame.FrameVerV8:
			// BRC-142 bundle: the group is carried in the header (offset 56),
			// not derived from a TxID (a bundle has none).
			if len(raw) >= 58 {
				groupIdx := uint32(binary.BigEndian.Uint16(raw[56:58]))
				return r.engine.Addr(groupIdx, r.egressPort), nil
			}
		}
	}
	groupIdx := r.engine.GroupIndex(&txID)
	return r.engine.Addr(groupIdx, r.egressPort), nil
}

// Retransmit sends a cached frame to the multicast network for a caller with
// no requester to name (a proxied recovery re-injected downstream). It is
// RetransmitFor with a nil requester.
func (r *Retransmitter) Retransmit(raw []byte, txID [32]byte) error {
	return r.RetransmitFor(raw, txID, nil)
}

// RetransmitFor sends a cached frame to the multicast network in answer to a
// NACK from requester (the NACK's source address; nil if unknown).
//
// With cross-instance dedup the frame is first claimed by a SET NX on the
// shared backend (HashKey ∥ SeqNum, -dedup-window), and a claim a sibling, or
// an earlier NACK to this endpoint, already holds suppresses the send
// (ErrDedupSuppressed): the copy that claim sent serves every listener in the
// group, so the NACKs of one loss get one repair. That rule covers each
// requester's FIRST NACK for the frame. A requester that asks again inside the
// window did not get the copy, so its repeat is sent whatever the claim says:
// every NACK also sets a mark for its requester (HashKey ∥ SeqNum ∥ source
// IP, the same window), and a NACK that finds its own mark already set is a
// repeat (counted in bre_retransmit_repeats_total). The mark is shared like
// the claim, so a repeat sent to a sibling endpoint, as a listener escalating
// after an unanswered NACK does, is recognized there too. It keys on the
// source IP alone because a listener sends each NACK from a fresh port.
//
// A claim the backend cannot answer (down, timed out, refused) fails OPEN: the
// frame is sent without one. Dedup exists to save a duplicate copy; failing
// closed would instead leave the requester's gap unrepaired while this
// endpoint holds the frame, for as long as the backend is out. The error is
// counted (bre_dedup_errors_total{claim="retransmit"}) and logged at most once
// per DedupErrorLogWindow. An endpoint whose dedup-only backend (-redis-addr
// beside the memory cache) is unreachable at startup runs without
// cross-instance dedup the same way.
//
// The claim waits at most -dedup-claim-timeout, and after one fails the claim
// breaker skips claims for -dedup-breaker-window (cache.ErrClaimSkipped,
// counted in bre_dedup_skipped_total): the frame is then sent at once. A
// backend that stops answering delays the claims in flight when it fails,
// then one probe per window, by one claim timeout each.
func (r *Retransmitter) RetransmitFor(raw []byte, txID [32]byte, requester net.IP) error {
	if r.dedup != nil {
		if dedupKey := r.buildDedupKey(raw); len(dedupKey) > 0 {
			if err := r.claim(dedupKey, requester); err != nil {
				if r.debug {
					r.log.Debug("retransmit dropped by dedup", "txid", fmt.Sprintf("%x", txID[:8]))
				}
				return err
			}
		}
	}

	groupAddr, gerr := r.targetGroup(raw, txID)
	if gerr != nil {
		return gerr
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	// Send to all egress interfaces.
	for name, conn := range r.sockets {
		if _, err := conn.WriteTo(raw, groupAddr); err != nil {
			r.log.Error("egress write error", "iface", name, "err", err)
			if r.rec != nil {
				r.rec.CacheError()
			}
			return err
		}
	}

	if r.debug {
		r.log.Debug("frame retransmitted",
			"txid", fmt.Sprintf("%x", txID[:8]),
			"group_addr", groupAddr.String(),
		)
	}

	return nil
}

// claim decides whether this NACK's multicast copy goes out: nil to send,
// ErrDedupSuppressed to hold it. See RetransmitFor for the rules. Every
// backend failure, and every claim the breaker skips, sends (fail open).
func (r *Retransmitter) claim(key []byte, requester net.IP) error {
	if ip := requester.To16(); ip != nil {
		mark := make([]byte, 0, len(key)+net.IPv6len)
		mark = append(append(mark, key...), ip...)
		first, ok := r.claimOK(r.dedup.SetNX(mark, []byte("1"), r.dedupWindow))
		if !ok {
			return nil
		}
		if !first {
			// This requester asked for the frame inside the window and asks
			// again: the copy it was counting on did not arrive.
			if r.rec != nil {
				r.rec.RetransmitRepeat()
			}
			return nil
		}
	}
	set, ok := r.claimOK(r.dedup.SetNX(key, []byte("1"), r.dedupWindow))
	if ok && !set {
		// A sibling, or an earlier NACK for this frame, already sent it.
		if r.rec != nil {
			r.rec.RetransmitDedup()
		}
		return ErrDedupSuppressed
	}
	return nil
}

// claimOK sorts a SET NX result: ok is false when the backend gave no answer
// (an error, counted and logged, or a claim the breaker skipped, counted),
// and the caller then sends without a claim.
func (r *Retransmitter) claimOK(set bool, err error) (bool, bool) {
	switch {
	case errors.Is(err, cache.ErrClaimSkipped):
		// The backend failed a recent claim. Counted, not logged: that
		// failure was.
		if r.rec != nil {
			r.rec.DedupSkipped("retransmit")
		}
		return false, false
	case err != nil:
		r.dedupError(err)
		return false, false
	}
	return set, true
}

// dedupError counts a dedup claim the backend could not answer and logs it,
// at most once per DedupErrorLogWindow with the number of errors not logged
// since the last line. The caller sends the frame anyway (fail open).
func (r *Retransmitter) dedupError(err error) {
	if r.rec != nil {
		r.rec.DedupError("retransmit")
	}
	if emit, suppressed := r.dedupErrLog.Allow("retransmit"); emit {
		r.log.Warn("dedup claim error, retransmitting without a claim",
			"err", err, "suppressed", suppressed)
	}
}

// openEgressSocket opens a multicast egress socket on the given interface.
func (r *Retransmitter) openEgressSocket(iface *net.Interface) (*net.UDPConn, error) {
	conn, err := net.ListenPacket("udp6", "[::]:0")
	if err != nil {
		return nil, fmt.Errorf("listen: %w", err)
	}
	udpConn, ok := conn.(*net.UDPConn)
	if !ok {
		_ = conn.Close()
		return nil, fmt.Errorf("not a UDP connection")
	}

	// Set multicast interface.
	file, err := udpConn.File()
	if err != nil {
		_ = udpConn.Close()
		return nil, fmt.Errorf("get file descriptor: %w", err)
	}
	defer func() { _ = file.Close() }()

	fd := int(file.Fd())
	if err := unix.SetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_MULTICAST_IF, iface.Index); err != nil {
		_ = udpConn.Close()
		return nil, fmt.Errorf("set multicast interface: %w", err)
	}
	if r.hopLimit > 0 {
		if err := unix.SetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_MULTICAST_HOPS, r.hopLimit); err != nil {
			_ = udpConn.Close()
			return nil, fmt.Errorf("set multicast hop limit: %w", err)
		}
	}
	if r.multicastLoop {
		// Collapsed/mesh node: locally-originated multicast on a dummy egress iface is
		// only handed to the MFC (for forwarding onto the fabric tunnels) when loop is on.
		if err := unix.SetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_MULTICAST_LOOP, 1); err != nil {
			_ = udpConn.Close()
			return nil, fmt.Errorf("set multicast loop: %w", err)
		}
	}

	return udpConn, nil
}

// buildDedupKey builds the cross-instance deduplication key for a frame.
//
// Key: HashKey ∥ SeqNum (bytes 40–55), the per-flow identifier followed by
// that flow's monotonic counter. Both fields sit at these offsets in every
// cached frame version (BRC-124/128 92B, BRC-130's 104B fragment, BRC-132,
// BRC-142's 66B bundle header and BRC-149 0x09), so one slice covers the
// family; the length guard below is what rejects anything shorter.
//
// SeqNum ALONE is not a frame identity. Every flow's counter starts at 1, so
// low sequence numbers collide across unrelated flows with near-certainty, and
// a collision suppressed a live repair because some other flow happened to be
// repairing the same counter value. Keying on the flow as well restores the
// BRC-126 contract that a resent frame is identified by HashKey ∥ SeqNum. This
// reads fields the proxy already stamps; it changes no wire format.
func (r *Retransmitter) buildDedupKey(raw []byte) []byte {
	if len(raw) < 56 {
		return nil
	}
	key := make([]byte, 16)
	copy(key, raw[40:56]) // HashKey ∥ SeqNum
	return key
}
