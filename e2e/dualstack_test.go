package e2e_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"errors"
	"io"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/whole"
	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
)

func TestDualStackConcurrentBroadcastStreamsDatagrams(t *testing.T) {
	const customProto wire.Protocol = 42

	profiles := []struct {
		name      string
		profile   transport.Profile
		alpn      string
		capFlag   enr.EntryEthp2p
		libPrefix []byte
	}{
		{
			name:      "ProfilePrefix",
			profile:   transport.ProfilePrefix,
			alpn:      transport.AlpnEthp2pPrefix,
			capFlag:   enr.Ethp2pCapPrefix,
			libPrefix: append([]byte{byte(wire.ReservedProtocol)}, "/multistream/1.0.0\n"...),
		},
		{
			name:      "ProfileDirection",
			profile:   transport.ProfileDirection,
			alpn:      transport.AlpnEthp2pDir,
			capFlag:   enr.Ethp2pCapDirection,
			libPrefix: []byte("/custom-non-0x13/1.0.0\n"),
		},
	}

	for _, pf := range profiles {
		t.Run(pf.name, func(t *testing.T) {
			ctx := testCtx(t)
			var regA, regB *ethp2p.Registration
			a := newNode(t, withProfiles(pf.profile), withLibp2p(), withProtocol(customProto, &regA))
			b := newNode(t, withProfiles(pf.profile), withLibp2p(), withProtocol(customProto, &regB))

			rsA, err := a.eng.Join("dual-rs", broadcast.TopicConfig{Scheme: mustRSScheme(t, 4, 4)})
			if err != nil {
				t.Fatal(err)
			}
			rsB, err := b.eng.Join("dual-rs", broadcast.TopicConfig{Scheme: mustRSScheme(t, 4, 4)})
			if err != nil {
				t.Fatal(err)
			}
			wA, err := a.eng.Join("dual-whole", broadcast.TopicConfig{Scheme: whole.NewScheme()})
			if err != nil {
				t.Fatal(err)
			}
			wB, err := b.eng.Join("dual-whole", broadcast.TopicConfig{Scheme: whole.NewScheme()})
			if err != nil {
				t.Fatal(err)
			}

			info := connect(t, ctx, a, b)
			if info.Record == nil {
				t.Fatal("expected remote ENR in PeerInfo")
			}
			gotCaps, err := info.Record.Get[enr.EntryEthp2p]()
			if err != nil || gotCaps != pf.capFlag {
				t.Fatalf("remote ENR EntryEthp2p = (%v, %v), want %v", gotCaps, err, pf.capFlag)
			}

			peerA, err := regA.AcceptPeer(ctx)
			if err != nil {
				t.Fatalf("regA.AcceptPeer: %v", err)
			}
			peerB, err := regB.AcceptPeer(ctx)
			if err != nil {
				t.Fatalf("regB.AcceptPeer: %v", err)
			}
			libConnA, err := a.libLn.Accept(ctx)
			if err != nil {
				t.Fatalf("a.libLn.Accept: %v", err)
			}
			libConnB, err := b.libLn.Accept(ctx)
			if err != nil {
				t.Fatalf("b.libLn.Accept: %v", err)
			}

			// Verify both views share the same physical QUIC connection and ALPN.
			if gotA, gotB := libConnA.ConnectionState().TLS.NegotiatedProtocol, libConnB.ConnectionState().TLS.NegotiatedProtocol; gotA != pf.alpn || gotB != pf.alpn {
				t.Fatalf("negotiated ALPN = (%q, %q), want %q", gotA, gotB, pf.alpn)
			}
			if libConnA.LocalAddr().String() != a.ep.Addr().String() || libConnA.RemoteAddr().String() != b.ep.Addr().String() {
				t.Fatalf("libConnA addrs = (%s -> %s), want (%s -> %s)",
					libConnA.LocalAddr(), libConnA.RemoteAddr(), a.ep.Addr(), b.ep.Addr())
			}

			waitTopicPeers(t, ctx, rsA, b.id)
			waitTopicPeers(t, ctx, rsB, a.id)
			waitTopicPeers(t, ctx, wA, b.id)
			waitTopicPeers(t, ctx, wB, a.id)

			// Prove libp2p view traffic flows over the stack's physical QUIC connection
			// by observing Stack.Stats().Totals() reflect a 32 KiB libp2p exchange.
			const probeSize = 32 << 10
			probeBody := make([]byte, probeSize)
			for i := range probeBody {
				probeBody[i] = byte(i%241 + 1)
			}
			probeFrame := append(bytes.Clone(pf.libPrefix), probeBody...)
			sent0, recv0 := a.stack.Stats().Totals()
			checkLibp2pBidi(t, ctx, libConnA, libConnB, probeFrame, probeBody)
			sent1, recv1 := a.stack.Stats().Totals()
			if sent1-sent0 < probeSize || recv1-recv0 < probeSize {
				t.Fatalf("stack traffic delta = (sent=%d, recv=%d), want >= %d each", sent1-sent0, recv1-recv0, probeSize)
			}

			if pf.profile == transport.ProfileDirection {
				for _, p := range []*ethp2p.Peer{peerA, peerB} {
					if _, err := p.OpenStream(ctx); !errors.Is(err, transport.ErrBidiDisabled) {
						t.Fatalf("OpenStream = %v, want ErrBidiDisabled", err)
					}
					if _, err := p.AcceptStream(ctx); !errors.Is(err, transport.ErrBidiDisabled) {
						t.Fatalf("AcceptStream = %v, want ErrBidiDisabled", err)
					}
				}
			}

			// Run RS broadcast, whole broadcast, custom uni/bidi streams, RFC 9221
			// datagrams, and libp2p streams concurrently on the single shared connection.
			rsID1, rsData1 := makeObject(101, 48<<10)
			rsID2, rsData2 := makeObject(102, 32<<10)
			wID1, wData1 := makeObject(103, 12<<10)
			wID2, wData2 := makeObject(104, 10<<10)

			var wg sync.WaitGroup
			wg.Go(func() {
				if err := rsA.Publish(ctx, broadcast.Object{ID: rsID1, Data: rsData1}, broadcast.PublishOptions{}); err != nil {
					t.Errorf("rsA.Publish: %v", err)
					return
				}
				d := receiveExact(t, ctx, rsB, rsID1, rsData1)
				if err := d.Accept(); err != nil {
					t.Errorf("rsB Accept: %v", err)
				}
			})
			wg.Go(func() {
				if err := rsB.Publish(ctx, broadcast.Object{ID: rsID2, Data: rsData2}, broadcast.PublishOptions{}); err != nil {
					t.Errorf("rsB.Publish: %v", err)
					return
				}
				d := receiveExact(t, ctx, rsA, rsID2, rsData2)
				if err := d.Accept(); err != nil {
					t.Errorf("rsA Accept: %v", err)
				}
			})
			wg.Go(func() {
				if err := wA.Publish(ctx, broadcast.Object{ID: wID1, Data: wData1}, broadcast.PublishOptions{}); err != nil {
					t.Errorf("wA.Publish: %v", err)
					return
				}
				d := receiveExact(t, ctx, wB, wID1, wData1)
				if err := d.Accept(); err != nil {
					t.Errorf("wB Accept: %v", err)
				}
			})
			wg.Go(func() {
				if err := wB.Publish(ctx, broadcast.Object{ID: wID2, Data: wData2}, broadcast.PublishOptions{}); err != nil {
					t.Errorf("wB.Publish: %v", err)
					return
				}
				d := receiveExact(t, ctx, wA, wID2, wData2)
				if err := d.Accept(); err != nil {
					t.Errorf("wA Accept: %v", err)
				}
			})
			wg.Go(func() {
				checkPeerUni(t, ctx, peerA, peerB, []byte("custom-uni-a-to-b"))
				checkPeerUni(t, ctx, peerB, peerA, []byte("custom-uni-b-to-a"))
			})
			wg.Go(func() {
				checkPeerDatagram(t, ctx, peerA, peerB, []byte("rfc9221-dgram-a-to-b"))
				checkPeerDatagram(t, ctx, peerB, peerA, []byte("rfc9221-dgram-b-to-a"))
			})
			wg.Go(func() {
				req := append(bytes.Clone(pf.libPrefix), "concurrent-libp2p-stream"...)
				checkLibp2pBidi(t, ctx, libConnA, libConnB, req, []byte("libp2p-ack"))
			})
			if pf.profile == transport.ProfilePrefix {
				wg.Go(func() {
					checkPeerBidi(t, ctx, peerA, peerB, []byte("custom-bidi-req"), []byte("custom-bidi-resp"))
				})
			}
			wg.Wait()

			// Asymmetric fate sharing (G2): closing local libp2p view leaves native
			// broadcast, uni streams, and datagrams alive on the same connection.
			if err := libConnA.CloseWithError(0, "trim"); err != nil {
				t.Fatalf("libConnA.CloseWithError: %v", err)
			}
			if libConnA.Context().Err() == nil {
				t.Fatal("expected libConnA context canceled after trim")
			}
			if libConnB.Context().Err() != nil {
				t.Fatalf("expected libConnB context still open after local trim, got %v", libConnB.Context().Err())
			}

			postID, postData := makeObject(105, 8<<10)
			if err := rsA.Publish(ctx, broadcast.Object{ID: postID, Data: postData}, broadcast.PublishOptions{}); err != nil {
				t.Fatalf("post-trim Publish: %v", err)
			}
			d := receiveExact(t, ctx, rsB, postID, postData)
			if err := d.Accept(); err != nil {
				t.Fatalf("post-trim Accept: %v", err)
			}
			checkPeerUni(t, ctx, peerA, peerB, []byte("post-trim-uni"))
			checkPeerDatagram(t, ctx, peerA, peerB, []byte("post-trim-dgram"))

			// Closing native ethp2p connection tears down the physical QUIC connection
			// and propagates closure to the remote libp2p view.
			if !a.stack.Disconnect(b.id, info.Conn) {
				t.Fatal("expected Disconnect to close active connection")
			}
			for _, done := range []<-chan struct{}{peerA.Context().Done(), peerB.Context().Done(), libConnB.Context().Done()} {
				select {
				case <-done:
				case <-ctx.Done():
					t.Fatal("timed out waiting for peer/libp2p closure after native Disconnect")
				}
			}
		})
	}
}

func TestDualStackLibp2pTransportDialSharesConnWithBroadcast(t *testing.T) {
	ctx := testCtx(t)
	a := newNode(t, withProfiles(transport.ProfilePrefix), withLibp2p())
	b := newNode(t, withProfiles(transport.ProfilePrefix), withLibp2p())

	tA, err := a.eng.Join("lib-dial", broadcast.TopicConfig{Scheme: mustRSScheme(t, 4, 4)})
	if err != nil {
		t.Fatal(err)
	}
	tB, err := b.eng.Join("lib-dial", broadcast.TopicConfig{Scheme: mustRSScheme(t, 4, 4)})
	if err != nil {
		t.Fatal(err)
	}

	tlsConf := testLibp2pClientTLS(t, a.key)
	libConnA, err := a.lib.Dial(ctx, b.ep.Addr(), tlsConf)
	if err != nil {
		t.Fatalf("a.lib.Dial: %v", err)
	}
	libConnB, err := b.libLn.Accept(ctx)
	if err != nil {
		t.Fatalf("b.libLn.Accept: %v", err)
	}

	if got := libConnA.ConnectionState().TLS.NegotiatedProtocol; got != transport.AlpnEthp2pPrefix {
		t.Fatalf("ALPN = %q, want %q", got, transport.AlpnEthp2pPrefix)
	}
	waitTopicPeers(t, ctx, tA, b.id)
	waitTopicPeers(t, ctx, tB, a.id)

	objID, objData := makeObject(110, 16<<10)
	var wg sync.WaitGroup
	wg.Go(func() {
		req := append([]byte{byte(wire.ReservedProtocol)}, "/multistream/1.0.0\n"...)
		checkLibp2pBidi(t, ctx, libConnA, libConnB, req, []byte("ok"))
	})
	wg.Go(func() {
		if err := tA.Publish(ctx, broadcast.Object{ID: objID, Data: objData}, broadcast.PublishOptions{}); err != nil {
			t.Errorf("Publish: %v", err)
			return
		}
		d := receiveExact(t, ctx, tB, objID, objData)
		if err := d.Accept(); err != nil {
			t.Errorf("Accept: %v", err)
		}
	})
	wg.Wait()
}

func checkLibp2pBidi(t *testing.T, ctx context.Context, from, to transport.Libp2pConn, req, resp []byte) {
	t.Helper()
	var wg sync.WaitGroup
	wg.Go(func() {
		in, err := to.AcceptStream(ctx)
		if err != nil {
			t.Errorf("libp2p AcceptStream: %v", err)
			return
		}
		defer in.Close()
		got := make([]byte, len(req))
		if _, err := io.ReadFull(in, got); err != nil {
			t.Errorf("libp2p read req: %v", err)
			return
		}
		if !bytes.Equal(got, req) {
			t.Errorf("libp2p req mismatch: got %d bytes, want %d bytes", len(got), len(req))
			return
		}
		if _, err := in.Write(resp); err != nil {
			t.Errorf("libp2p write resp: %v", err)
		}
	})

	out, err := from.OpenStreamSync(ctx)
	if err != nil {
		t.Errorf("libp2p OpenStreamSync: %v", err)
		return
	}
	if _, err := out.Write(req); err != nil {
		t.Errorf("libp2p write req: %v", err)
		_ = out.Close()
		return
	}
	if err := out.Close(); err != nil {
		t.Errorf("libp2p close write: %v", err)
		return
	}
	gotResp := make([]byte, len(resp))
	if _, err := io.ReadFull(out, gotResp); err != nil {
		t.Errorf("libp2p read resp: %v", err)
	} else if !bytes.Equal(gotResp, resp) {
		t.Errorf("libp2p resp mismatch: got %q, want %q", gotResp, resp)
	}
	wg.Wait()
}

func checkPeerUni(t *testing.T, ctx context.Context, from, to *ethp2p.Peer, payload []byte) {
	t.Helper()
	var wg sync.WaitGroup
	wg.Go(func() {
		in, err := to.AcceptUniStream(ctx)
		if err != nil {
			t.Errorf("AcceptUniStream: %v", err)
			return
		}
		got, err := io.ReadAll(in)
		if err != nil {
			t.Errorf("uni read: %v", err)
			return
		}
		if !bytes.Equal(got, payload) {
			t.Errorf("uni payload = %q, want %q", got, payload)
		}
	})

	out, err := from.OpenUniStream(ctx)
	if err != nil {
		t.Errorf("OpenUniStream: %v", err)
		return
	}
	if _, err := out.Write(payload); err != nil {
		t.Errorf("uni write: %v", err)
	}
	if err := out.Close(); err != nil {
		t.Errorf("uni close: %v", err)
	}
	wg.Wait()
}

func checkPeerBidi(t *testing.T, ctx context.Context, from, to *ethp2p.Peer, req, resp []byte) {
	t.Helper()
	var wg sync.WaitGroup
	wg.Go(func() {
		in, err := to.AcceptStream(ctx)
		if err != nil {
			t.Errorf("AcceptStream: %v", err)
			return
		}
		defer in.Close()
		got, err := io.ReadAll(in)
		if err != nil {
			t.Errorf("bidi read req: %v", err)
			return
		}
		if !bytes.Equal(got, req) {
			t.Errorf("bidi req = %q, want %q", got, req)
			return
		}
		if _, err := in.Write(resp); err != nil {
			t.Errorf("bidi write resp: %v", err)
		}
	})

	out, err := from.OpenStream(ctx)
	if err != nil {
		t.Errorf("OpenStream: %v", err)
		return
	}
	if _, err := out.Write(req); err != nil {
		t.Errorf("bidi write req: %v", err)
	}
	if err := out.Close(); err != nil {
		t.Errorf("bidi close write: %v", err)
	}
	gotResp, err := io.ReadAll(out)
	if err != nil {
		t.Errorf("bidi read resp: %v", err)
	} else if !bytes.Equal(gotResp, resp) {
		t.Errorf("bidi resp = %q, want %q", gotResp, resp)
	}
	wg.Wait()
}

func checkPeerDatagram(t *testing.T, ctx context.Context, from, to *ethp2p.Peer, payload []byte) {
	t.Helper()
	if maxDG := from.MaxDatagramSize(); maxDG < len(payload) {
		t.Errorf("MaxDatagramSize = %d, want >= %d", maxDG, len(payload))
		return
	}
	done := make(chan error, 1)
	go func() {
		for {
			got, err := to.ReceiveDatagram(ctx)
			if err != nil {
				done <- err
				return
			}
			if bytes.Equal(got, payload) {
				done <- nil
				return
			}
		}
	}()

	// Re-send periodically on loopback only if needed until delivered (datagrams are unreliable).
	if err := from.SendDatagram(payload); err != nil {
		t.Errorf("SendDatagram: %v", err)
		return
	}
	tk := time.NewTicker(10 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("ReceiveDatagram: %v", err)
			}
			return
		case <-tk.C:
			if err := from.SendDatagram(payload); err != nil {
				t.Errorf("SendDatagram retry: %v", err)
				return
			}
		case <-ctx.Done():
			t.Errorf("timed out waiting for datagram: %v", ctx.Err())
			return
		}
	}
}

func testLibp2pClientTLS(t *testing.T, key *identity.PrivKey) *tls.Config {
	t.Helper()
	type signedKey struct {
		PubKey    []byte
		Signature []byte
	}
	certKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	certPub, err := x509.MarshalPKIXPublicKey(certKey.Public())
	if err != nil {
		t.Fatal(err)
	}
	sig := key.Sign(append([]byte("libp2p-tls-handshake:"), certPub...))
	extVal, err := asn1.Marshal(signedKey{PubKey: key.Public().Marshal(), Signature: sig})
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:    serial,
		NotBefore:       now.Add(-time.Hour),
		NotAfter:        now.Add(24 * time.Hour),
		Subject:         pkix.Name{SerialNumber: serial.String()},
		ExtraExtensions: []pkix.Extension{{Id: asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 53594, 1, 1}, Value: extVal}},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, certKey.Public(), certKey)
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true,
		Certificates:       []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: certKey}},
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if len(rawCerts) != 1 {
				return errors.New("expected 1 peer cert")
			}
			return nil
		},
	}
}
