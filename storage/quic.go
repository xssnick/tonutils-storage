package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/adnl/quic"
	"github.com/xssnick/tonutils-go/adnl/rldp"
	"github.com/xssnick/tonutils-go/tl"
)

type storageCapabilities struct {
	Version int32 `tl:"int"`
	Port    int32 `tl:"int"`
}

func init() {
	tl.Register(storageCapabilities{}, "storage.quicCapabilities version:int port:int = storage.QuicCapabilities")
}

type storageQUIC struct {
	gate   *quic.Gateway
	socket net.PacketConn
	port   int32
	slots  chan struct{}
}

func (n *storageQUIC) close() { n.gate.Close(); n.socket.Close() }

func (s *Server) EnableQUIC(addr string) error {
	g, err := quic.NewGateway(s.key)
	if err != nil {
		return err
	}
	pc, err := net.ListenPacket("udp", addr)
	if err != nil {
		g.Close()
		return err
	}
	n := &storageQUIC{g, pc, int32(pc.LocalAddr().(*net.UDPAddr).Port), make(chan struct{}, 8)}
	g.SetConnectionHandler(func(q *quic.Peer) error {
		c := s.GetPeerIfActive(q.PeerID())
		if c == nil || !c.capable.Load() || !bytes.Equal(c.adnl.GetPubKey(), q.PeerKey()) {
			return fmt.Errorf("unnegotiated storage peer")
		}
		q.SetQueryHandler(c.handleStream)
		q.SetDisconnectHandler(func(peer *quic.Peer) { c.streamPeer.CompareAndSwap(peer, nil) })
		c.streamPeer.Store(q)
		return nil
	})
	go func() { _ = g.Serve(pc) }()
	ctx, cancel := context.WithTimeout(s.closeCtx, 3*time.Second)
	defer cancel()
	if err = g.WaitReady(ctx); err != nil {
		n.close()
		return err
	}
	if !s.quicNet.CompareAndSwap(nil, n) {
		n.close()
		return fmt.Errorf("QUIC already enabled")
	}
	return nil
}

func (c *PeerConnection) readyQUIC() *quic.Peer {
	q := c.streamPeer.Load()
	if q == nil || c.adnl.GetCloserCtx().Err() != nil {
		return nil
	}
	return q
}
func (c *PeerConnection) closeQUIC() {
	if q := c.streamPeer.Swap(nil); q != nil {
		q.Close()
	}
}
func (c *PeerConnection) watchQUIC(over []byte) {
	n := c.srv.quicNet.Load()
	if n == nil {
		return
	}
	ctx, cancel := context.WithCancel(c.adnl.GetCloserCtx())
	defer cancel()
	stop := context.AfterFunc(c.srv.closeCtx, cancel)
	defer stop()
	delay := time.Duration(0)
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		if c.readyQUIC() != nil {
			delay = time.Second
			continue
		}
		delay = min(30*time.Second, 2*delay+time.Second)
		select {
		case n.slots <- struct{}{}:
		default:
			continue
		}
		attempt, end := context.WithTimeout(ctx, 3*time.Second)
		var caps storageCapabilities
		err := c.adnl.Query(attempt, overlay.WrapQuery(over, storageCapabilities{Version: 1}), &caps)
		host, _, splitErr := net.SplitHostPort(c.adnl.RemoteAddr())
		if err == nil && splitErr == nil && caps.Version == 1 && caps.Port > 0 && caps.Port <= 65535 {
			c.capable.Store(true)
			if c.readyQUIC() == nil {
				_, _ = n.gate.DialDefault(attempt, c.adnl.GetPubKey(), net.JoinHostPort(host, strconv.Itoa(int(caps.Port))))
			}
		}
		end()
		<-n.slots
	}
}

type storageResponder interface {
	SendAnswer(context.Context, uint64, uint32, []byte, []byte, tl.Serializable) error
}
type streamAnswer struct {
	ctx  context.Context
	data []byte
}

func (a *streamAnswer) SendAnswer(_ context.Context, _ uint64, _ uint32, _, _ []byte, v tl.Serializable) error {
	var err error
	a.data, err = tl.Serialize(v, true)
	return err
}
func (a *streamAnswer) sendPiece(l *uploadLease, v tl.Serializable) error {
	c := l.conn
	c.uploadMx.Lock()
	if l.finishPending || c.uploadsClosed {
		c.uploadMx.Unlock()
		return fmt.Errorf("upload retired")
	}
	l.sending = true
	c.uploadMx.Unlock()
	data, err := tl.Serialize(v, true)
	a.data = data
	finish := func() {
		c.uploadMx.Lock()
		l.sending = false
		c.uploadMx.Unlock()
		l.release(err == nil && context.Cause(a.ctx) == context.Canceled)
	}
	if err != nil {
		finish()
	} else {
		context.AfterFunc(a.ctx, finish)
	}
	return err
}

func (c *PeerConnection) handleStream(ctx context.Context, data []byte) ([]byte, error) {
	var header overlay.Query
	rest, err := tl.Parse(&header, data, true)
	if err != nil {
		return nil, err
	}
	var req tl.Serializable
	rest, err = tl.Parse(&req, rest, true)
	if err != nil || len(rest) != 0 {
		return nil, fmt.Errorf("invalid storage request")
	}
	switch req.(type) {
	case GetPiece, GetTorrentInfo, AddUpdate:
	default:
		return nil, fmt.Errorf("unsupported request")
	}
	a := &streamAnswer{ctx: ctx}
	id := make([]byte, 32)
	if _, err = rand.Read(id); err != nil {
		return nil, err
	}
	err = c.srv.storageHandler(c.adnl.GetID(), a)(id, &rldp.Query{Data: overlay.WrapQuery(header.Overlay, req), Timeout: ^uint32(0)})
	return a.data, err
}

func (c *PeerConnection) query(ctx context.Context, maxSize uint64, req, result tl.Serializable) error {
	_, err := c.queryWithTransport(ctx, maxSize, req, result)
	return err
}

func (c *PeerConnection) queryWithTransport(ctx context.Context, maxSize uint64, req, result tl.Serializable) (attemptedQUIC bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	q := c.readyQUIC()
	if q == nil {
		return false, c.rldp.DoQuery(ctx, maxSize, req, result)
	}
	payload, err := tl.Serialize(req, true)
	if err != nil {
		return false, err
	}
	_, isPiece := result.(*Piece)
	streamCtx := ctx
	if deadline, ok := ctx.Deadline(); ok && !isPiece {
		var cancel context.CancelFunc
		streamCtx, cancel = context.WithTimeout(ctx, time.Until(deadline)*3/4)
		defer cancel()
	}
	data, err := q.Query(streamCtx, payload, int64(maxSize))
	if err != nil {
		if ctx.Err() != nil {
			return true, ctx.Err()
		}
		if isPiece && !errors.Is(err, quic.ErrPeerClosed) && !errors.Is(err, quic.ErrGatewayClosed) && !errors.Is(err, net.ErrClosed) {
			return true, err
		}
		return true, c.rldp.DoQuery(ctx, maxSize, req, result)
	}
	rest, err := tl.Parse(result, data, true)
	if err != nil {
		return true, err
	}
	if len(rest) != 0 {
		return true, fmt.Errorf("trailing storage response")
	}
	return true, nil
}
