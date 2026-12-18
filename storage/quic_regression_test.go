package storage

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/tl"
)

type returnPath struct {
	drop      atomic.Bool
	dropped   atomic.Int64
	forwarded atomic.Int64
	rate      atomic.Int64
}

func (path *returnPath) relay(t *testing.T, dest string) string {
	sock, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sock.Close() })
	target, err := net.ResolveUDPAddr("udp4", dest)
	if err != nil {
		t.Fatal(err)
	}
	type packet struct {
		peer net.Addr
		data []byte
	}
	queue := make(chan packet, 64)
	go func() {
		var client net.Addr
		buf := make([]byte, 65536)
		defer close(queue)
		for {
			n, from, err := sock.ReadFrom(buf)
			if err != nil {
				return
			}
			if from.String() != dest {
				client = from
				sock.WriteTo(buf[:n], target)
				continue
			}
			if path.drop.Load() {
				path.dropped.Add(int64(n))
				continue
			}
			select {
			case queue <- packet{client, bytes.Clone(buf[:n])}:
			default:
			}
		}
	}()
	go func() {
		next := time.Now()
		for p := range queue {
			if rate := path.rate.Load(); rate > 0 {
				if next.Before(time.Now()) {
					next = time.Now()
				}
				next = next.Add(time.Second * time.Duration(len(p.data)) / time.Duration(rate))
				time.Sleep(time.Until(next))
			}
			if t.Context().Err() != nil {
				return
			}
			n, err := sock.WriteTo(p.data, p.peer)
			if err == nil {
				path.forwarded.Add(int64(n))
			}
		}
	}()
	return sock.LocalAddr().String()
}

func setupQUICPaths(t *testing.T, seed, down storageTestNode) (*returnPath, *returnPath) {
	t.Helper()
	q, r := new(returnPath), new(returnPath)
	for _, srv := range []*Server{seed.srv, down.srv} {
		if err := srv.EnableQUIC("127.0.0.1:0"); err != nil {
			t.Fatal(err)
		}
	}
	addr, err := address.DialString(seed.srv.gate.GetAddressList().Addresses[0])
	if err != nil {
		t.Fatal(err)
	}
	ax, err := down.srv.gate.RegisterClient(r.relay(t, addr), seed.srv.key.Public().(ed25519.PublicKey))
	if err != nil {
		t.Fatal(err)
	}
	conn := down.srv.bootstrapPeer(ax)
	node, err := overlay.NewNode(seed.tor.BagID, seed.srv.key)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var caps storageCapabilities
	if err = conn.adnl.Query(ctx, overlay.WrapQuery(node.Overlay, storageCapabilities{Version: 1}), &caps); err != nil {
		t.Fatal(err)
	}
	if caps.Version != 1 {
		t.Fatalf("unexpected QUIC version %d", caps.Version)
	}
	conn.capable.Store(true)
	proxy := q.relay(t, seed.srv.quicNet.Load().socket.LocalAddr().String())
	if _, err = down.srv.quicNet.Load().gate.DialDefault(ctx, ax.GetPubKey(), proxy); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, time.Second, func() bool {
		return seed.srv.GetPeerIfActive(down.srv.GetID()).readyQUIC() != nil && conn.readyQUIC() != nil
	}, "QUIC through relay")
	return q, r
}

func connectTestBag(t *testing.T, seed, down storageTestNode) *storagePeer {
	t.Helper()
	node, err := overlay.NewNode(seed.tor.BagID, seed.srv.key)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err = down.srv.ConnectToNode(ctx, down.tor, node, nil); err != nil {
		t.Fatal(err)
	}
	local := down.srv.GetPeerIfActive(seed.srv.GetID()).GetFor(seed.tor.BagID)
	remote := seed.srv.GetPeerIfActive(down.srv.GetID()).GetFor(seed.tor.BagID)
	waitUntil(t, time.Second, func() bool { return local.isSessionReady() && remote.isSessionReady() }, "complete initialization")
	return local
}

func TestQUICLostUpdateReplies(t *testing.T) {
	seed, down, source := newStoragePair(t, 4096, 32*4096+69)
	q, r := setupQUICPaths(t, seed, down)
	file := e2eFileRef{path: filepath.Join(seed.tor.Path, "payload.bin"), name: "payload.bin", size: uint64(len(source))}
	second, err := CreateTorrentWithInitialHeader(t.Context(), seed.tor.Path, "other", &TorrentHeader{},
		seed.store, seed.tor.GetConnector(), []FileRef{file}, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	activateTorrent(second, true)
	defer second.Stop()
	second.downloadAll = true
	if err = seed.store.SetTorrent(second); err != nil {
		t.Fatal(err)
	}
	d2 := NewTorrent(t.TempDir(), down.store, down.tor.GetConnector())
	d2.BagID = second.BagID
	activateTorrent(d2, false)
	defer d2.Stop()
	if err = down.store.SetTorrent(d2); err != nil {
		t.Fatal(err)
	}
	secondSeed, secondDown := seed, down
	secondSeed.tor, secondDown.tor = second, d2
	other := connectTestBag(t, secondSeed, secondDown)
	last, err := seed.tor.getPiece(32)
	if err != nil {
		t.Fatal(err)
	}
	if err = seed.tor.removePiece(32); err != nil {
		t.Fatal(err)
	}
	peer := connectTestBag(t, seed, down)
	remote := seed.srv.GetPeerIfActive(down.srv.GetID()).GetFor(seed.tor.BagID)
	if other.conn != peer.conn {
		t.Fatal("bags not sharing peer")
	}
	if err = down.tor.startDownload(nil); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 3*time.Second, func() bool { return down.tor.DownloadedPiecesNum() == 32 && down.tor.currentNewPiecesCursor() == 32 }, "first 32 pieces")
	q.drop.Store(true)
	r.drop.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	err = peer.updateHavePieces(ctx)
	cancel()
	q.drop.Store(false)
	r.drop.Store(false)
	if err == nil || !remote.hasPiece(0) || q.dropped.Load() == 0 || r.dropped.Load() == 0 {
		t.Fatalf("expected lost ACKs after application: %v", err)
	}
	otherCtx, cancelOther := context.WithTimeout(t.Context(), time.Second)
	defer cancelOther()
	if _, _, err = other.downloadPiece(otherCtx, 0); err != nil {
		t.Fatal(err)
	}
	if peer.closerCtx.Err() != nil {
		t.Fatalf("lost session after both ACKs timed out at %d/33 pieces", down.tor.DownloadedPiecesNum())
	}
	seq := atomic.LoadInt64(&remote.session.remoteSeqno)
	cursor := down.tor.currentNewPiecesCursor()
	if atomic.LoadUint64(&peer.lastSentNewPiecesPos) >= cursor {
		t.Fatal("cursor advanced without ACK")
	}
	if err = peer.updateHavePieces(t.Context()); err != nil {
		t.Fatal(err)
	}
	if atomic.LoadInt64(&remote.session.remoteSeqno) != seq || atomic.LoadUint64(&peer.lastSentNewPiecesPos) != cursor {
		t.Fatal("retry did not confirm the original sequence and cursor")
	}
	if err = seed.tor.setPiece(32, last, false); err != nil {
		t.Fatal(err)
	}
	if err = remote.updateHavePieces(t.Context()); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 3*time.Second, down.tor.IsCompleted, "final piece")
	got, err := os.ReadFile(filepath.Join(down.tor.Path, "payload.bin"))
	if err != nil || !bytes.Equal(got, source) {
		t.Fatal("file mismatch", err)
	}
}

func TestQUICSlowLink(t *testing.T) {
	if testing.Short() {
		t.Skip("rate-limited UDP transfer")
	}
	seed, down, source := newStoragePair(t, 1<<20, (1<<20)-300)
	q, r := setupQUICPaths(t, seed, down)
	conn := down.srv.GetPeerIfActive(seed.srv.GetID())
	conn.rldp = observedRLDP{conn.rldp, func(_ context.Context, req tl.Serializable) {
		t.Errorf("unexpected RLDP2 request on slow link: %T", req)
	}}
	connectTestBag(t, seed, down)
	q.rate.Store(93000)
	r.rate.Store(93000)
	done := make(chan error, 1)
	if err := down.tor.startDownload(func(e Event) {
		switch e.Name {
		case EventDone:
			done <- nil
		case EventErr:
			done <- e.Value.(error)
		}
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(70 * time.Second):
		t.Fatalf("no completion, pieces=%d", down.tor.DownloadedPiecesNum())
	}
	if q.forwarded.Load() < int64(len(source)) {
		t.Fatal("slow link did not exercise QUIC")
	}
	t.Logf("UDP bytes QUIC=%d RLDP/ADNL=%d", q.forwarded.Load(), r.forwarded.Load())
	got, err := os.ReadFile(filepath.Join(down.tor.Path, "payload.bin"))
	if err != nil || !bytes.Equal(got, source) {
		t.Fatal("file mismatch", err)
	}
}

func TestPieceFallbackKeepsDeadline(t *testing.T) {
	seed, down, _ := newStoragePair(t, 4096, 8192)
	setupQUICPaths(t, seed, down)
	conn := down.srv.GetPeerIfActive(seed.srv.GetID())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	var fallbacks atomic.Int32
	conn.rldp = observedRLDP{conn.rldp, func(queryCtx context.Context, req tl.Serializable) {
		if _, ok := req.(*GetPiece); !ok {
			return
		}
		fallbacks.Add(1)
		if dl, ok := queryCtx.Deadline(); !ok || !dl.Equal(deadline) {
			t.Errorf("fallback deadline %v, want %v", dl, deadline)
		}
	}}
	peer := connectTestBag(t, seed, down)
	remote := seed.srv.GetPeerIfActive(down.srv.GetID())
	q := remote.readyQUIC()
	var interrupted atomic.Bool
	q.SetQueryHandler(func(stream context.Context, b []byte) ([]byte, error) {
		var header overlay.Query
		rest, err := tl.Parse(&header, b, true)
		var piece GetPiece
		if err == nil {
			if _, err = tl.Parse(&piece, rest, true); err == nil {
				interrupted.Store(true)
				q.Close()
				return nil, context.Canceled
			}
		}
		return remote.handleStream(stream, b)
	})
	got, _, err := peer.downloadPiece(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	want, err := seed.tor.GetPiece(0)
	if err != nil {
		t.Fatal(err)
	}
	if !interrupted.Load() || fallbacks.Load() != 1 || !bytes.Equal(got.Data, want.Data) {
		t.Fatalf("interrupted=%t fallbacks=%d identical=%t", interrupted.Load(), fallbacks.Load(), bytes.Equal(got.Data, want.Data))
	}
}
