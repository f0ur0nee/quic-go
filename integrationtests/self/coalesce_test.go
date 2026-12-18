package self_test

import (
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/testutils/simnet"

	"github.com/stretchr/testify/require"
)

// coalesceRun connects a client with the given SendCoalesceDelay to a server 5 ms away, then lets write send on
// fresh unidirectional streams. It returns how many packets the client had sent from the first write on when the
// last stream's data was all at the server (before any acknowledgment is back), and when each stream's data was,
// relative to the first write.
func coalesceRun(t *testing.T, delay time.Duration, mtuDiscovery bool, write func(send func(size int))) (packets int, arrivals []time.Duration) {
	const latency = 10 * time.Millisecond // two endpoints' worth: 5 ms one way
	synctest.Test(t, func(t *testing.T) {
		n := &simnet.Simnet{Router: &simnet.PerfectRouter{}}
		defer n.Close()
		clientConn := n.NewEndpoint(&net.UDPAddr{IP: net.ParseIP("1.0.0.1"), Port: 9001},
			simnet.NodeBiDiLinkSettings{Latency: latency / 2})
		defer clientConn.Close()
		serverConn := n.NewEndpoint(&net.UDPAddr{IP: net.ParseIP("1.0.0.2"), Port: 9002},
			simnet.NodeBiDiLinkSettings{Latency: latency / 2})
		defer serverConn.Close()

		ln, err := quic.Listen(serverConn, getTLSConfig(), getQuicConfig(nil))
		require.NoError(t, err)
		defer ln.Close()
		conn, err := quic.Dial(context.Background(), clientConn, ln.Addr(), getTLSClientConfig(),
			getQuicConfig(&quic.Config{SendCoalesceDelay: delay, DisablePathMTUDiscovery: !mtuDiscovery}))
		require.NoError(t, err)
		defer conn.CloseWithError(0, "")
		sconn, err := ln.Accept(context.Background())
		require.NoError(t, err)
		defer sconn.CloseWithError(0, "")

		type arrival struct {
			at      time.Time
			packets int
		}
		got := make(chan arrival, 16)
		go func() {
			for {
				str, err := sconn.AcceptUniStream(context.Background())
				if err != nil {
					return
				}
				go func() {
					// The data, not the FIN: each write starts with its length.
					var size [2]byte
					if _, err := io.ReadFull(str, size[:]); err != nil {
						return
					}
					if _, err := io.ReadFull(str, make([]byte, int(size[0])<<8|int(size[1])-2)); err != nil {
						return
					}
					got <- arrival{time.Now(), clientConn.Stats().PacketsSent}
				}()
			}
		}()
		time.Sleep(time.Second) // the handshake and its acknowledgments are over
		synctest.Wait()

		before := clientConn.Stats().PacketsSent
		start := time.Now()
		streams := 0
		write(func(size int) {
			str, err := conn.OpenUniStream()
			require.NoError(t, err)
			b := make([]byte, size)
			b[0], b[1] = byte(size>>8), byte(size)
			_, err = str.Write(b)
			require.NoError(t, err)
			require.NoError(t, str.Close())
			streams++
		})
		for range streams {
			a := <-got
			arrivals = append(arrivals, a.at.Sub(start))
			packets = a.packets - before
		}
	})
	return packets, arrivals
}

// Small writes on several streams wait for each other (up to the delay) and share packets.
func TestSendCoalesceSmallWrites(t *testing.T) {
	smallWrites := func(send func(int)) {
		for range 4 {
			send(100)
			time.Sleep(500 * time.Microsecond)
		}
	}
	packets, arrivals := coalesceRun(t, 0, false, smallWrites)
	require.Equal(t, 4, packets, "without a delay, a packet a write")
	require.Equal(t, 5*time.Millisecond, arrivals[0])

	packets, arrivals = coalesceRun(t, 2*time.Millisecond, false, smallWrites)
	require.Equal(t, 1, packets, "the four writes in one packet")
	for _, a := range arrivals {
		require.Equal(t, 7*time.Millisecond, a, "sent when the 2 ms delay ran out")
	}
}

// A packet sent during the hold without the data (here an MTU probe, due when the delay runs out) doesn't start
// another hold.
func TestSendCoalesceOtherPacketsDontExtend(t *testing.T) {
	_, arrivals := coalesceRun(t, 2*time.Millisecond, true, func(send func(int)) {
		send(100)
		time.Sleep(500 * time.Microsecond)
		send(100)
	})
	for _, a := range arrivals {
		require.Equal(t, 7*time.Millisecond, a, "sent when the 2 ms delay ran out")
	}
}

// A packet's worth of data goes at once: a large write isn't delayed, and it takes the small data waiting with it.
func TestSendCoalesceFullPacketGoesAtOnce(t *testing.T) {
	large := func(send func(int)) { send(5000) }
	_, plain := coalesceRun(t, 0, false, large)
	_, delayed := coalesceRun(t, 2*time.Millisecond, false, large)
	require.Equal(t, plain, delayed, "a large write arrives as without a delay")

	_, arrivals := coalesceRun(t, 2*time.Millisecond, false, func(send func(int)) {
		send(100)
		time.Sleep(500 * time.Microsecond)
		send(5000)
	})
	require.Equal(t, 5*time.Millisecond+500*time.Microsecond, arrivals[0], "the small write left with the large one")
}
