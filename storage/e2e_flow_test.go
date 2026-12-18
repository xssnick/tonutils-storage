package storage

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/adnl"
	"github.com/xssnick/tonutils-go/adnl/address"
	adnladdr "github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/adnl/rldp"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/tlb"
)

type e2eFileRef struct {
	path string
	name string
	size uint64
}

func (e e2eFileRef) GetName() string {
	return e.name
}

func (e e2eFileRef) GetSize() uint64 {
	return e.size
}

func (e e2eFileRef) CreateReader() (_ io.ReaderAt, _ func() error, err error) {
	f, err := os.Open(e.path)
	if err != nil {
		return nil, nil, err
	}
	return f, f.Close, nil
}

type e2eFSController struct{}

func (e *e2eFSController) AcquireRead(path string, p []byte, off int64) (n int, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	return f.ReadAt(p, off)
}

func (e *e2eFSController) RemoveFile(path string) error {
	return os.Remove(path)
}

type e2eFS struct {
	ctrl *e2eFSController
}

func (e *e2eFS) Open(name string, mode OpenMode) (FSFile, error) {
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		return nil, err
	}

	flags := os.O_RDONLY
	if mode == OpenModeWrite {
		flags = os.O_CREATE | os.O_RDWR
	}
	return os.OpenFile(name, flags, 0o644)
}

func (e *e2eFS) Delete(name string) error {
	return os.Remove(name)
}

func (e *e2eFS) Exists(name string) bool {
	_, err := os.Stat(name)
	return err == nil
}

func (e *e2eFS) GetController() FSController {
	return e.ctrl
}

type e2eStorage struct {
	mx             sync.RWMutex
	fs             *e2eFS
	torrents       map[string]*Torrent
	torrentsByOver map[string]*Torrent
	activeFiles    map[string][]uint32
	pieces         map[string]map[uint32]*PieceInfo
	forcePieceSize uint32
}

func newE2EStorage(forcePieceSize uint32) *e2eStorage {
	return &e2eStorage{
		fs:             &e2eFS{ctrl: &e2eFSController{}},
		torrents:       map[string]*Torrent{},
		torrentsByOver: map[string]*Torrent{},
		activeFiles:    map[string][]uint32{},
		pieces:         map[string]map[uint32]*PieceInfo{},
		forcePieceSize: forcePieceSize,
	}
}

func (e *e2eStorage) GetFS() FS {
	return e.fs
}

func (e *e2eStorage) GetAll() []*Torrent {
	return nil
}

func (e *e2eStorage) GetTorrentByOverlay(over []byte) *Torrent {
	e.mx.RLock()
	defer e.mx.RUnlock()

	return e.torrentsByOver[string(over)]
}

func (e *e2eStorage) SetTorrent(t *Torrent) error {
	overlayID, err := tl.Hash(keys.PublicKeyOverlay{Key: t.BagID})
	if err != nil {
		return err
	}

	e.mx.Lock()
	defer e.mx.Unlock()

	e.torrents[string(t.BagID)] = t
	e.torrentsByOver[string(overlayID)] = t
	e.torrentsByOver[string(t.BagID)] = t
	return nil
}

func (e *e2eStorage) SetActiveFiles(bagID []byte, ids []uint32) error {
	e.mx.Lock()
	defer e.mx.Unlock()

	cp := append([]uint32(nil), ids...)
	e.activeFiles[string(bagID)] = cp
	return nil
}

func (e *e2eStorage) GetActiveFiles(bagID []byte) ([]uint32, error) {
	e.mx.RLock()
	defer e.mx.RUnlock()

	return append([]uint32(nil), e.activeFiles[string(bagID)]...), nil
}

func (e *e2eStorage) GetPiece(bagID []byte, id uint32) (*PieceInfo, error) {
	e.mx.RLock()
	defer e.mx.RUnlock()

	bagPieces := e.pieces[string(bagID)]
	if bagPieces == nil {
		return nil, ErrFileNotExist
	}
	p := bagPieces[id]
	if p == nil {
		return nil, ErrFileNotExist
	}

	cp := *p
	cp.Proof = append([]byte(nil), p.Proof...)
	return &cp, nil
}

func (e *e2eStorage) RemovePiece(bagID []byte, id uint32) error {
	e.mx.Lock()
	defer e.mx.Unlock()

	if e.pieces[string(bagID)] != nil {
		delete(e.pieces[string(bagID)], id)
	}
	return nil
}

func (e *e2eStorage) SetPiece(bagID []byte, id uint32, p *PieceInfo) error {
	e.mx.Lock()
	defer e.mx.Unlock()

	if e.pieces[string(bagID)] == nil {
		e.pieces[string(bagID)] = map[uint32]*PieceInfo{}
	}
	cp := *p
	cp.Proof = append([]byte(nil), p.Proof...)
	e.pieces[string(bagID)][id] = &cp
	return nil
}

func (e *e2eStorage) PiecesMask(bagID []byte, num uint32) []byte {
	e.mx.RLock()
	defer e.mx.RUnlock()

	mask := make([]byte, piecesBitsetBytes(num))
	for id := range e.pieces[string(bagID)] {
		_ = bitsetSet(mask, id)
	}
	return mask
}

func (e *e2eStorage) UpdateUploadStats(_ []byte, _ uint64) error {
	return nil
}

func (e *e2eStorage) VerifyOnStartup() bool {
	return false
}

func (e *e2eStorage) GetForcedPieceSize() uint32 {
	return e.forcePieceSize
}

func activateTorrent(tor *Torrent, upload bool) {
	ctx, cancel := context.WithCancel(context.Background())
	tor.globalCtx = ctx
	tor.pause = cancel
	tor.activeUpload = upload
}

func freeUDPPort(t *testing.T) int {
	t.Helper()

	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to reserve udp port: %v", err)
	}
	defer pc.Close()

	return pc.LocalAddr().(*net.UDPAddr).Port
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, what string) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

type loopbackTorrentServer struct {
	id  []byte
	key ed25519.PrivateKey
}

func (l *loopbackTorrentServer) ConnectToNode(context.Context, *Torrent, *overlay.Node, *address.List) error {
	return nil
}

func (l *loopbackTorrentServer) GetADNLPrivateKey() ed25519.PrivateKey {
	return l.key
}

func (l *loopbackTorrentServer) GetID() []byte {
	return l.id
}

func (l *loopbackTorrentServer) Stop() {}

type loopbackADNL struct {
	remoteID   []byte
	remoteKey  ed25519.PublicKey
	remote     *loopbackSide
	remoteAddr string
	ctx        context.Context
	cancel     context.CancelFunc

	customHandler     func(msg *adnl.MessageCustom) error
	queryHandler      func(msg *adnl.MessageQuery) error
	disconnectHandler func(addr string, key ed25519.PublicKey)
}

func newLoopbackADNL(remoteID []byte, remoteKey ed25519.PublicKey, remote *loopbackSide, remoteAddr string) *loopbackADNL {
	ctx, cancel := context.WithCancel(context.Background())
	return &loopbackADNL{
		remoteID:   remoteID,
		remoteKey:  remoteKey,
		remote:     remote,
		remoteAddr: remoteAddr,
		ctx:        ctx,
		cancel:     cancel,
	}
}

func (l *loopbackADNL) SetCustomMessageHandler(handler func(msg *adnl.MessageCustom) error) {
	l.customHandler = handler
}

func (l *loopbackADNL) SetQueryHandler(handler func(msg *adnl.MessageQuery) error) {
	l.queryHandler = handler
}

func (l *loopbackADNL) GetDisconnectHandler() func(addr string, key ed25519.PublicKey) {
	return l.disconnectHandler
}

func (l *loopbackADNL) SetDisconnectHandler(handler func(addr string, key ed25519.PublicKey)) {
	l.disconnectHandler = handler
}

func (l *loopbackADNL) SendCustomMessage(context.Context, tl.Serializable) error {
	return nil
}

func (l *loopbackADNL) SendNop(context.Context) error {
	return nil
}

func (l *loopbackADNL) Query(ctx context.Context, req, result tl.Serializable) error {
	inner, over := overlay.UnwrapQuery(req)
	switch q := inner.(type) {
	case Ping:
		remotePeer, sessionAttempt := l.remote.torrent.prepareStoragePeer(over, nil, l.remote.conn, &q.SessionID)
		if sessionAttempt != nil {
			go func() {
				_ = remotePeer.initializeSession(sessionAttempt, false)
			}()
		}
		remotePeer.touch()

		if res, ok := result.(*Pong); ok {
			*res = Pong{}
		}
		return nil
	case *Ping:
		remotePeer, sessionAttempt := l.remote.torrent.prepareStoragePeer(over, nil, l.remote.conn, &q.SessionID)
		if sessionAttempt != nil {
			go func() {
				_ = remotePeer.initializeSession(sessionAttempt, false)
			}()
		}
		remotePeer.touch()

		if res, ok := result.(*Pong); ok {
			*res = Pong{}
		}
		return nil
	case overlay.GetRandomPeers:
		if res, ok := result.(*overlay.NodesList); ok {
			*res = overlay.NodesList{}
		}
		return nil
	default:
		return fmt.Errorf("unsupported adnl query type %T", inner)
	}
}

func (l *loopbackADNL) Answer(context.Context, []byte, tl.Serializable) error {
	return nil
}

func (l *loopbackADNL) Ping(context.Context) (time.Duration, error) {
	return 0, nil
}

func (l *loopbackADNL) GetQueryHandler() func(msg *adnl.MessageQuery) error {
	return l.queryHandler
}

func (l *loopbackADNL) GetCloserCtx() context.Context {
	return l.ctx
}

func (l *loopbackADNL) SetAddresses(address.List) {}

func (l *loopbackADNL) RemoteAddr() string {
	return l.remoteAddr
}

func (l *loopbackADNL) GetID() []byte {
	return l.remoteID
}

func (l *loopbackADNL) GetPubKey() ed25519.PublicKey {
	return l.remoteKey
}

func (l *loopbackADNL) Stats() adnl.PeerStats {
	return adnl.PeerStats{}
}

func (l *loopbackADNL) Reinit() {}

func (l *loopbackADNL) Close() {
	l.cancel()
}

type loopbackSide struct {
	torrent *Torrent
	conn    *PeerConnection
}

type loopbackRLDP struct {
	adnl   *loopbackADNL
	remote *loopbackSide
}

func (l *loopbackRLDP) GetADNL() rldp.ADNL {
	return l.adnl
}

func (l *loopbackRLDP) GetRateInfo() (left int64, total int64) {
	return 0, 0
}

func (l *loopbackRLDP) Stats() rldp.Stats {
	return rldp.Stats{}
}

func (l *loopbackRLDP) Close() {}

func (l *loopbackRLDP) DoQuery(ctx context.Context, _ uint64, query, result tl.Serializable) error {
	inner, over := overlay.UnwrapQuery(query)
	switch q := inner.(type) {
	case GetTorrentInfo:
		if l.remote.torrent.Info == nil {
			return fmt.Errorf("remote torrent info is nil")
		}
		c, err := tlb.ToCell(l.remote.torrent.Info)
		if err != nil {
			return err
		}
		if res, ok := result.(*TorrentInfoContainer); ok {
			*res = TorrentInfoContainer{Data: c.ToBOC()}
			return nil
		}
		return fmt.Errorf("unexpected torrent info result type %T", result)
	case *GetTorrentInfo:
		if l.remote.torrent.Info == nil {
			return fmt.Errorf("remote torrent info is nil")
		}
		c, err := tlb.ToCell(l.remote.torrent.Info)
		if err != nil {
			return err
		}
		if res, ok := result.(*TorrentInfoContainer); ok {
			*res = TorrentInfoContainer{Data: c.ToBOC()}
			return nil
		}
		return fmt.Errorf("unexpected torrent info result type %T", result)
	case AddUpdate:
		remotePeer, _ := l.remote.torrent.prepareStoragePeer(over, nil, l.remote.conn, &q.SessionID)
		remotePeer.touch()

		if err := remotePeer.applySessionUpdate(q.Update); err != nil {
			return err
		}

		if res, ok := result.(*Ok); ok {
			*res = Ok{}
			return nil
		}
		return fmt.Errorf("unexpected update result type %T", result)
	case GetPiece:
		pc, err := l.remote.torrent.GetPiece(uint32(q.PieceID))
		if err != nil {
			return err
		}
		if remotePeer := l.remote.conn.GetFor(l.remote.torrent.BagID); remotePeer != nil {
			l.remote.torrent.UpdateUploadedPeer(remotePeer, uint64(len(pc.Data)))
		}
		if res, ok := result.(*Piece); ok {
			*res = *pc
			return nil
		}
		return fmt.Errorf("unexpected piece result type %T", result)
	case *GetPiece:
		pc, err := l.remote.torrent.GetPiece(uint32(q.PieceID))
		if err != nil {
			return err
		}
		if remotePeer := l.remote.conn.GetFor(l.remote.torrent.BagID); remotePeer != nil {
			l.remote.torrent.UpdateUploadedPeer(remotePeer, uint64(len(pc.Data)))
		}
		if res, ok := result.(*Piece); ok {
			*res = *pc
			return nil
		}
		return fmt.Errorf("unexpected piece result type %T", result)
	default:
		return fmt.Errorf("unsupported rldp query type %T", inner)
	}
}

func (l *loopbackRLDP) DoQueryAsync(ctx context.Context, maxAnswerSize uint64, id []byte, query tl.Serializable, result chan<- rldp.AsyncQueryResult) error {
	return fmt.Errorf("async loopback queries are not implemented")
}

func (l *loopbackRLDP) SetOnQuery(func(transferId []byte, query *rldp.Query) error) {}

func (l *loopbackRLDP) SetOnMessage(func([]byte, []byte) error) {}

func (l *loopbackRLDP) SetOnDisconnect(func()) {}

func (l *loopbackRLDP) SendAnswer(context.Context, uint64, uint32, []byte, []byte, tl.Serializable) error {
	return nil
}

func newLoopbackPeerConnection(id []byte, remoteID []byte, remoteKey ed25519.PublicKey, remote *loopbackSide, remoteAddr string) *PeerConnection {
	conn := &PeerConnection{
		usedByBags:       map[string]*storagePeer{},
		controlQueue:     make(chan struct{}, 4),
		initControlQueue: make(chan struct{}, 2),
		dataQueue:        make(chan struct{}, 10),
		bagsInitQueue:    make(chan struct{}, 8),
	}
	conn.MaxInflightPieces.Store(1)
	conn.srv = &Server{}
	conn.srv.downloadMaxInflight.Store(300)
	conn.adnl = newLoopbackADNL(remoteID, remoteKey, remote, remoteAddr)
	conn.rldp = &loopbackRLDP{
		adnl:   conn.adnl.(*loopbackADNL),
		remote: remote,
	}
	_ = id
	return conn
}

func TestE2E_TwoNodeDownloadFlow(t *testing.T) {
	runStorageFlow(t, "legacy", 4096, 64<<10)
}

type observedRLDP struct {
	overlay.RLDP
	before func(context.Context, tl.Serializable)
}

func (o observedRLDP) DoQuery(ctx context.Context, limit uint64, query, result tl.Serializable) error {
	req, _ := overlay.UnwrapQuery(query)
	o.before(ctx, req)
	return o.RLDP.DoQuery(ctx, limit, query, result)
}

func TestStorageTransports(t *testing.T) {
	for _, mode := range []string{"quic", "seedOnly", "downOnly", "blocked", "lostACK", "large", "baseline", "cold", "cut", "streamTimeout"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "baseline" || mode == "cold" {
				runStorageFlow(t, mode, 256<<10, 4<<20)
				return
			}
			if mode == "large" {
				runStorageFlow(t, mode, 8<<20, 8<<20)
				return
			}
			runStorageFlow(t, mode, 64<<10, 1<<20)
		})
	}
}

type storageTestNode struct {
	srv   *Server
	store *e2eStorage
	tor   *Torrent
}

func newStoragePair(t *testing.T, pieceSize uint32, size int) (storageTestNode, storageTestNode, []byte) {
	t.Helper()
	seedDir := t.TempDir()
	downloadDir := t.TempDir()

	source := make([]byte, size)
	for i := range source {
		source[i] = byte((i*31 + 17) % 251)
	}

	sourceName := "payload.bin"
	sourcePath := filepath.Join(seedDir, sourceName)
	if err := os.WriteFile(sourcePath, source, 0o644); err != nil {
		t.Fatalf("failed to write source file: %v", err)
	}

	_, seedKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("failed to generate seeder key: %v", err)
	}
	seedGate := adnl.NewGateway(seedKey)
	seedPort := freeUDPPort(t)
	seedGate.SetAddressList([]adnladdr.Address{&adnladdr.UDP{
		IP:   net.ParseIP("127.0.0.1"),
		Port: int32(seedPort),
	}})
	if err = seedGate.StartServer(fmt.Sprintf("127.0.0.1:%d", seedPort), 1); err != nil {
		t.Fatalf("failed to start seeder gateway: %v", err)
	}
	t.Cleanup(func() { seedGate.Close() })

	seedSrv := NewServer(nil, seedGate, seedKey, false, 1)
	t.Cleanup(seedSrv.Stop)

	seedStore := newE2EStorage(pieceSize)
	seedConnector := NewConnector(seedSrv)
	seedSrv.SetStorage(seedStore)

	seedTorrent, err := CreateTorrentWithInitialHeader(
		context.Background(),
		seedDir,
		"e2e two-node download",
		&TorrentHeader{},
		seedStore,
		seedConnector,
		[]FileRef{e2eFileRef{
			path: sourcePath,
			name: sourceName,
			size: uint64(len(source)),
		}},
		nil,
		false,
	)
	if err != nil {
		t.Fatalf("failed to create seeder torrent: %v", err)
	}
	activateTorrent(seedTorrent, true)
	seedTorrent.downloadAll = true
	if err = seedStore.SetTorrent(seedTorrent); err != nil {
		t.Fatalf("failed to register seeder torrent: %v", err)
	}

	_, downKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("failed to generate downloader key: %v", err)
	}
	downGate := adnl.NewGateway(downKey)
	if err = downGate.StartClient(1); err != nil {
		t.Fatalf("failed to start downloader gateway client: %v", err)
	}
	t.Cleanup(func() { downGate.Close() })

	downSrv := NewServer(nil, downGate, downKey, false, 1)
	t.Cleanup(downSrv.Stop)

	downStore := newE2EStorage(pieceSize)
	downConnector := NewConnector(downSrv)
	downSrv.SetStorage(downStore)

	downTorrent := NewTorrent(downloadDir, downStore, downConnector)
	downTorrent.BagID = append([]byte(nil), seedTorrent.BagID...)
	downTorrent.downloadAll = true
	activateTorrent(downTorrent, false)
	if err = downStore.SetTorrent(downTorrent); err != nil {
		t.Fatalf("failed to register downloader torrent: %v", err)
	}

	t.Cleanup(func() {
		downTorrent.Stop()
		seedTorrent.Stop()
		downTorrent.Wait()
		seedTorrent.Wait()
	})
	return storageTestNode{seedSrv, seedStore, seedTorrent}, storageTestNode{downSrv, downStore, downTorrent}, source
}

func runStorageFlow(t *testing.T, mode string, pieceSize uint32, size int) {
	seed, down, source := newStoragePair(t, pieceSize, size+137)
	seedSrv, downSrv := seed.srv, down.srv
	seedTorrent, downTorrent := seed.tor, down.tor
	warm := mode == "streamTimeout" || mode == "cut" || mode == "quic" || mode == "large" || mode == "lostACK"
	if warm || mode == "cold" || mode == "seedOnly" || mode == "blocked" {
		if err := seedSrv.EnableQUIC("127.0.0.1:0"); err != nil {
			t.Fatal(err)
		}
	}
	if warm || mode == "cold" || mode == "downOnly" || mode == "blocked" {
		if err := downSrv.EnableQUIC("127.0.0.1:0"); err != nil {
			t.Fatal(err)
		}
	}
	if mode == "blocked" {
		seedSrv.quicNet.Load().socket.Close()
		downSrv.quicNet.Load().socket.Close()
	}
	var first atomic.Int64
	started := time.Now()
	var cut atomic.Bool
	var verified sync.Map
	var fallbackPieces atomic.Int32
	doneCh := make(chan DownloadResult, 1)
	errCh := make(chan error, 1)
	if err := downTorrent.startDownload(func(event Event) {
		switch event.Name {
		case EventPieceDownloaded:
			first.CompareAndSwap(0, int64(time.Since(started)))
			if mode == "cut" {
				verified.Store(event.Value, true)
			}
			if mode == "cut" && cut.CompareAndSwap(false, true) {
				downSrv.GetPeerIfActive(seedSrv.GetID()).closeQUIC()
			}
		case EventDone:
			select {
			case doneCh <- event.Value.(DownloadResult):
			default:
			}
		case EventErr:
			select {
			case errCh <- event.Value.(error):
			default:
			}
		}
	}); err != nil {
		t.Fatalf("failed to start downloader flow: %v", err)
	}

	seedNode, err := overlay.NewNode(seedTorrent.BagID, seedSrv.key)
	if err != nil {
		t.Fatalf("failed to build overlay node: %v", err)
	}
	addrs := seedSrv.gate.GetAddressList()

	var calls sync.Map
	var dropped atomic.Bool
	if warm {
		addr, err := address.DialString(addrs.Addresses[0])
		if err != nil {
			t.Fatal(err)
		}
		ax, err := downSrv.gate.RegisterClient(addr, seedSrv.key.Public().(ed25519.PublicKey))
		if err != nil {
			t.Fatal(err)
		}
		conn := downSrv.bootstrapPeer(ax)
		if mode == "cut" || mode == "streamTimeout" {
			conn.rldp = observedRLDP{conn.rldp, func(_ context.Context, req tl.Serializable) {
				if mode == "streamTimeout" {
					t.Errorf("unexpected RLDP2 query on a live QUIC connection: %T", req)
					return
				}
				if piece, ok := req.(*GetPiece); ok {
					fallbackPieces.Add(1)
					if _, ok := verified.Load(uint32(piece.PieceID)); ok {
						t.Errorf("requested verified piece %d again", piece.PieceID)
					}
				}
			}}
		}
		conn.negotiate.Do(func() { go conn.watchQUIC(seedNode.Overlay) })
		waitUntil(t, 5*time.Second, func() bool {
			remote := seedSrv.GetPeerIfActive(downSrv.GetID())
			return remote != nil && remote.readyQUIC() != nil && conn.readyQUIC() != nil
		}, "QUIC handshake")
		for side, c := range map[string]*PeerConnection{"seed": seedSrv.GetPeerIfActive(downSrv.GetID()), "down": conn} {
			c.readyQUIC().SetQueryHandler(func(ctx context.Context, b []byte) ([]byte, error) {
				var h overlay.Query
				rest, _ := tl.Parse(&h, b, true)
				var req tl.Serializable
				_, _ = tl.Parse(&req, rest, true)
				u, update := req.(AddUpdate)
				if update {
					req = u.Update
				}
				calls.Store(fmt.Sprintf("%s/%T", side, req), true)
				data, err := c.handleStream(ctx, b)
				if mode == "lostACK" && update && side == "seed" && err == nil && dropped.CompareAndSwap(false, true) {
					return nil, fmt.Errorf("drop ACK")
				}
				return data, err
			})
		}
	}
	connectCtx, cancelConnect := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelConnect()
	if err = downSrv.ConnectToNode(connectCtx, downTorrent, seedNode, &addrs); err != nil {
		t.Fatalf("failed to connect downloader to seeder: %v", err)
	}

	waitUntil(t, 10*time.Second, func() bool {
		seedPeer := seedTorrent.GetPeer(downSrv.GetID())
		downPeer := downTorrent.GetPeer(seedSrv.GetID())
		return seedPeer != nil && seedPeer.peer != nil && seedPeer.peer.isSessionReady() &&
			downPeer != nil && downPeer.peer != nil && downPeer.peer.isSessionReady()
	}, "both nodes to finish session init")

	select {
	case err = <-errCh:
		t.Fatalf("download flow failed: %v", err)
	case <-doneCh:
	case <-time.After(30 * time.Second):
		t.Fatal("timeout waiting for download completion")
	}

	t.Logf("first=%s total=%s useful=%.2f MiB/s", time.Duration(first.Load()), time.Since(started), float64(len(source))/(1<<20)/time.Since(started).Seconds())
	if mode == "lostACK" && !dropped.Load() {
		t.Fatal("ACK was not dropped")
	}
	if mode == "cut" {
		if !cut.Load() || fallbackPieces.Load() == 0 {
			t.Fatal("did not interrupt transfer")
		}
		waitUntil(t, 6*time.Second, func() bool { return downSrv.GetPeerIfActive(seedSrv.GetID()).readyQUIC() != nil }, "QUIC reconnection")
	}
	if mode == "quic" || mode == "large" {
		for _, p := range []*storagePeer{downTorrent.GetPeer(seedSrv.GetID()).peer, seedTorrent.GetPeer(downSrv.GetID()).peer} {
			if err := p.updateState(connectCtx); err != nil {
				t.Fatal(err)
			}
			p.torrent.enqueueNewPiece(0)
			if err := p.updateHavePieces(connectCtx); err != nil {
				t.Fatal(err)
			}
		}
		for _, key := range []string{"seed/storage.GetPiece", "seed/storage.GetTorrentInfo", "seed/storage.UpdateInit", "down/storage.UpdateInit", "seed/storage.UpdateState", "down/storage.UpdateState", "seed/storage.UpdateHavePieces", "down/storage.UpdateHavePieces"} {
			if _, ok := calls.Load(key); !ok {
				t.Errorf("missing QUIC %s", key)
			}
		}
	}
	if mode == "quic" || mode == "streamTimeout" {
		id := bytes.Repeat([]byte{7}, 32)
		session := int64(101)
		makePeer := func(db *e2eStorage, connector NetConnector, c *PeerConnection) *storagePeer {
			tor := NewTorrent(t.TempDir(), db, connector)
			tor.BagID = id
			tor.Info = &TorrentInfo{PieceSize: 1, FileSize: (maxPiecesBytesPerRequest + 1) * 8}
			tor.pieceMask = bytes.Repeat([]byte{0xff}, maxPiecesBytesPerRequest+1)
			activateTorrent(tor, true)
			t.Cleanup(tor.pause)
			if err := db.SetTorrent(tor); err != nil {
				t.Fatal(err)
			}
			p, _ := tor.prepareStoragePeer(id, nil, c, &session)
			return p
		}
		sender := makePeer(down.store, downTorrent.GetConnector(), downSrv.GetPeerIfActive(seedSrv.GetID()))
		receiver := makePeer(seed.store, seedTorrent.GetConnector(), seedSrv.GetPeerIfActive(downSrv.GetID()))
		applied := make(chan struct{}, 1)
		resume := make(chan struct{})
		shared := sender.conn.readyQUIC()
		var attempts atomic.Int32
		receiver.conn.readyQUIC().SetQueryHandler(func(ctx context.Context, b []byte) ([]byte, error) {
			if mode == "streamTimeout" {
				var header overlay.Query
				rest, parseErr := tl.Parse(&header, b, true)
				var piece GetPiece
				if parseErr == nil && bytes.Equal(header.Overlay, seedNode.Overlay) {
					if _, parseErr = tl.Parse(&piece, rest, true); parseErr == nil {
						switch piece.PieceID {
						case 0:
							time.Sleep(2 * time.Millisecond)
						case 1:
							switch attempts.Add(1) {
							case 1:
								<-ctx.Done()
								return nil, ctx.Err()
							case 2:
								return nil, fmt.Errorf("reset one stream")
							}
						}
					}
				}
			}
			data, err := receiver.conn.handleStream(ctx, b)
			if err == nil && len(b) >= 36 && bytes.Equal(b[4:36], id) && dropped.CompareAndSwap(false, true) {
				applied <- struct{}{}
				select {
				case <-resume:
					if mode == "streamTimeout" {
						return data, err
					}
				case <-ctx.Done():
				}
				return nil, fmt.Errorf("lost snapshot ACK")
			}
			return data, err
		})
		done := make(chan error, 1)
		go func() { done <- sender.updateInitPieces(connectCtx) }()
		select {
		case <-applied:
		case <-time.After(3 * time.Second):
			t.Fatal("snapshot never arrived")
		}
		primary := downTorrent.GetPeer(seedSrv.GetID()).peer
		if mode == "streamTimeout" {
			fetch := NewPreFetcher(connectCtx, downTorrent, nil, 1, []byte{1, 1})
			defer fetch.Stop()
			for id := uint32(0); id < 2; id++ {
				data, _, fetchErr := fetch.WaitGet(connectCtx, id)
				if fetchErr != nil {
					t.Fatal(fetchErr)
				}
				want, readErr := seedTorrent.GetPiece(id)
				if readErr != nil || !bytes.Equal(data, want.Data) {
					t.Fatalf("piece %d mismatch: %v", id, readErr)
				}
				fetch.Free(id)
			}
			if attempts.Load() != 3 || shared == nil || primary.conn.readyQUIC() != shared {
				t.Errorf("piece attempts=%d, shared QUIC connection preserved=%v", attempts.Load(), primary.conn.readyQUIC() == shared)
			}
		} else {
			err = primary.updateState(connectCtx)
		}
		close(resume)
		if err != nil {
			t.Fatal(err)
		}
		if err = <-done; err != nil {
			t.Fatal(err)
		}
		if atomic.LoadInt64(&receiver.session.remoteSeqno) != 2 || atomic.LoadInt32(&receiver.session.remoteInitComplete) != 1 || atomic.LoadUint32(&receiver.knownPieces) != receiver.torrent.Info.PiecesNum() {
			t.Fatal("snapshot did not resume at second chunk")
		}
	}
	downloadedPath := filepath.Join(downTorrent.Path, "payload.bin")
	got, err := os.ReadFile(downloadedPath)
	if err != nil {
		t.Fatalf("failed to read downloaded file: %v", err)
	}
	if !bytes.Equal(got, source) {
		t.Fatal("downloaded file content mismatch")
	}
	if downTorrent.Header == nil || downTorrent.Info == nil {
		t.Fatal("expected downloader torrent metadata to be resolved")
	}
	if downTorrent.DownloadedPiecesNum() == 0 {
		t.Fatal("expected downloader to persist downloaded pieces")
	}
	if seedTorrent.GetUploadStats() == 0 {
		t.Fatal("expected seeder to report uploaded bytes")
	}
	waitUntil(t, time.Second, func() bool {
		seedSrv.uploadBudget.mx.Lock()
		defer seedSrv.uploadBudget.mx.Unlock()
		return seedSrv.uploadBudget.used == 0
	}, "seeder to return upload memory after final completion ACKs")
}

func TestLoopback_TwoNodeDownloadFlow(t *testing.T) {
	seedDir := t.TempDir()
	downloadDir := t.TempDir()

	source := make([]byte, 64*1024+137)
	for i := range source {
		source[i] = byte((i*31 + 17) % 251)
	}

	sourceName := "payload.bin"
	sourcePath := filepath.Join(seedDir, sourceName)
	if err := os.WriteFile(sourcePath, source, 0o644); err != nil {
		t.Fatalf("failed to write source file: %v", err)
	}

	seedStore := newE2EStorage(4096)
	downStore := newE2EStorage(4096)

	_, seedKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("failed to generate seeder key: %v", err)
	}
	_, downKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("failed to generate downloader key: %v", err)
	}

	seedServer := &loopbackTorrentServer{
		id:  append([]byte(nil), seedKey.Public().(ed25519.PublicKey)...),
		key: seedKey,
	}
	downServer := &loopbackTorrentServer{
		id:  append([]byte(nil), downKey.Public().(ed25519.PublicKey)...),
		key: downKey,
	}

	seedConnector := NewConnector(seedServer)
	downConnector := NewConnector(downServer)

	seedTorrent, err := CreateTorrentWithInitialHeader(
		context.Background(),
		seedDir,
		"loopback two-node download",
		&TorrentHeader{},
		seedStore,
		seedConnector,
		[]FileRef{e2eFileRef{
			path: sourcePath,
			name: sourceName,
			size: uint64(len(source)),
		}},
		nil,
		false,
	)
	if err != nil {
		t.Fatalf("failed to create seeder torrent: %v", err)
	}
	activateTorrent(seedTorrent, true)
	seedTorrent.downloadAll = true
	if err = seedStore.SetTorrent(seedTorrent); err != nil {
		t.Fatalf("failed to register seeder torrent: %v", err)
	}

	downTorrent := NewTorrent(downloadDir, downStore, downConnector)
	downTorrent.BagID = append([]byte(nil), seedTorrent.BagID...)
	downTorrent.downloadAll = true
	activateTorrent(downTorrent, false)
	if err = downStore.SetTorrent(downTorrent); err != nil {
		t.Fatalf("failed to register downloader torrent: %v", err)
	}

	seedSide := &loopbackSide{torrent: seedTorrent}
	downSide := &loopbackSide{torrent: downTorrent}

	seedConn := newLoopbackPeerConnection(seedServer.id, downServer.id, downKey.Public().(ed25519.PublicKey), downSide, "loopback-downloader")
	downConn := newLoopbackPeerConnection(downServer.id, seedServer.id, seedKey.Public().(ed25519.PublicKey), seedSide, "loopback-seeder")
	seedSide.conn = seedConn
	downSide.conn = downConn

	downPeer, sessionAttempt := downTorrent.prepareStoragePeer(seedTorrent.BagID, nil, downConn, nil)
	if sessionAttempt == nil {
		t.Fatal("expected a fresh loopback session context")
	}
	if err = downPeer.initializeSession(sessionAttempt, true); err != nil {
		t.Fatalf("failed to initialize loopback downloader session: %v", err)
	}
	downPeer.touch()

	waitUntil(t, 5*time.Second, func() bool {
		seedPeer := seedTorrent.GetPeer(downServer.id)
		downPeerInfo := downTorrent.GetPeer(seedServer.id)
		return seedPeer != nil && seedPeer.peer != nil && seedPeer.peer.isSessionReady() &&
			downPeerInfo != nil && downPeerInfo.peer != nil && downPeerInfo.peer.isSessionReady()
	}, "loopback session init on both sides")

	doneCh := make(chan DownloadResult, 1)
	errCh := make(chan error, 1)
	if err = downTorrent.startDownload(func(event Event) {
		switch event.Name {
		case EventDone:
			select {
			case doneCh <- event.Value.(DownloadResult):
			default:
			}
		case EventErr:
			select {
			case errCh <- event.Value.(error):
			default:
			}
		}
	}); err != nil {
		t.Fatalf("failed to start loopback downloader flow: %v", err)
	}

	select {
	case err = <-errCh:
		t.Fatalf("loopback download flow failed: %v", err)
	case <-doneCh:
	case <-time.After(15 * time.Second):
		t.Fatal("timeout waiting for loopback download completion")
	}

	downloadedPath := filepath.Join(downloadDir, sourceName)
	got, err := os.ReadFile(downloadedPath)
	if err != nil {
		t.Fatalf("failed to read downloaded file: %v", err)
	}
	if !bytes.Equal(got, source) {
		t.Fatal("downloaded file content mismatch")
	}
	if downTorrent.Header == nil || downTorrent.Info == nil {
		t.Fatal("expected downloader torrent metadata to be resolved")
	}
	if downTorrent.DownloadedPiecesNum() == 0 {
		t.Fatal("expected downloader to persist downloaded pieces")
	}
	if seedTorrent.GetUploadStats() == 0 {
		t.Fatal("expected seeder to report uploaded bytes")
	}

	downTorrent.Stop()
	seedTorrent.Stop()
	downTorrent.Wait()
	seedTorrent.Wait()
}

func TestLoopback_DownloadStartsWithPartialInitCompatibility(t *testing.T) {
	seedDir := t.TempDir()
	downloadDir := t.TempDir()

	source := make([]byte, 64*1024+137)
	for i := range source {
		source[i] = byte((i*17 + 29) % 251)
	}

	sourceName := "compat.bin"
	sourcePath := filepath.Join(seedDir, sourceName)
	if err := os.WriteFile(sourcePath, source, 0o644); err != nil {
		t.Fatalf("failed to write source file: %v", err)
	}

	seedStore := newE2EStorage(4096)
	downStore := newE2EStorage(4096)

	_, seedKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("failed to generate seeder key: %v", err)
	}
	_, downKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("failed to generate downloader key: %v", err)
	}

	seedServer := &loopbackTorrentServer{
		id:  append([]byte(nil), seedKey.Public().(ed25519.PublicKey)...),
		key: seedKey,
	}
	downServer := &loopbackTorrentServer{
		id:  append([]byte(nil), downKey.Public().(ed25519.PublicKey)...),
		key: downKey,
	}

	seedConnector := NewConnector(seedServer)
	downConnector := NewConnector(downServer)

	seedTorrent, err := CreateTorrentWithInitialHeader(
		context.Background(),
		seedDir,
		"loopback partial init compatibility",
		&TorrentHeader{},
		seedStore,
		seedConnector,
		[]FileRef{e2eFileRef{
			path: sourcePath,
			name: sourceName,
			size: uint64(len(source)),
		}},
		nil,
		false,
	)
	if err != nil {
		t.Fatalf("failed to create seeder torrent: %v", err)
	}
	activateTorrent(seedTorrent, true)
	seedTorrent.downloadAll = true
	if err = seedStore.SetTorrent(seedTorrent); err != nil {
		t.Fatalf("failed to register seeder torrent: %v", err)
	}

	downTorrent := NewTorrent(downloadDir, downStore, downConnector)
	downTorrent.BagID = append([]byte(nil), seedTorrent.BagID...)
	downTorrent.Info = seedTorrent.Info
	downTorrent.Header = seedTorrent.Header
	downTorrent.downloadAll = true
	activateTorrent(downTorrent, false)
	if err = downStore.SetTorrent(downTorrent); err != nil {
		t.Fatalf("failed to register downloader torrent: %v", err)
	}

	seedSide := &loopbackSide{torrent: seedTorrent}
	downSide := &loopbackSide{torrent: downTorrent}

	seedConn := newLoopbackPeerConnection(seedServer.id, downServer.id, downKey.Public().(ed25519.PublicKey), downSide, "loopback-downloader")
	downConn := newLoopbackPeerConnection(downServer.id, seedServer.id, seedKey.Public().(ed25519.PublicKey), seedSide, "loopback-seeder")
	seedSide.conn = seedConn
	downSide.conn = downConn

	downPeer, sessionAttempt := downTorrent.prepareStoragePeer(seedTorrent.BagID, nil, downConn, nil)
	if sessionAttempt == nil {
		t.Fatal("expected a fresh partial-init loopback session context")
	}
	atomic.StoreInt32(&downPeer.session.localInitSent, 1)

	complete, err := downPeer.applyInitChunk(seedTorrent.Info.PiecesNum(), 0, seedTorrent.PiecesMask())
	if err != nil {
		t.Fatalf("failed to apply compatibility init chunk: %v", err)
	}
	if !complete {
		t.Fatal("expected small test bag init chunk to carry full mask")
	}
	if atomic.LoadInt32(&downPeer.session.remoteInitComplete) != 0 {
		t.Fatal("expected compatibility peer to stay partial and skip remoteInitComplete")
	}
	if !downPeer.isDownloadUsable() {
		t.Fatal("expected partial-init peer with known pieces to be download-usable")
	}
	downPeer.touch()

	doneCh := make(chan DownloadResult, 1)
	errCh := make(chan error, 1)
	if err = downTorrent.startDownload(func(event Event) {
		switch event.Name {
		case EventDone:
			select {
			case doneCh <- event.Value.(DownloadResult):
			default:
			}
		case EventErr:
			select {
			case errCh <- event.Value.(error):
			default:
			}
		}
	}); err != nil {
		t.Fatalf("failed to start compatibility downloader flow: %v", err)
	}

	select {
	case err = <-errCh:
		t.Fatalf("compatibility download flow failed: %v", err)
	case <-doneCh:
	case <-time.After(15 * time.Second):
		t.Fatal("timeout waiting for compatibility download completion")
	}

	downloadedPath := filepath.Join(downloadDir, sourceName)
	got, err := os.ReadFile(downloadedPath)
	if err != nil {
		t.Fatalf("failed to read downloaded file: %v", err)
	}
	if !bytes.Equal(got, source) {
		t.Fatal("downloaded file content mismatch")
	}

	downTorrent.Stop()
	seedTorrent.Stop()
	downTorrent.Wait()
	seedTorrent.Wait()
}
