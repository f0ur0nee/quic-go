package ackhandler

import (
	"github.com/quic-go/quic-go/congestion"
	cgInternal "github.com/quic-go/quic-go/internal/congestion"
	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/protocol"
)

// extCC runs an application's congestion controller (SetCongestionControl)
// behind the internal interface. The internal callbacks carry less than the
// public ones, so the handler calls the controller itself for acknowledgements
// and losses (per packet, and batched through OnCongestionEventEx when ex is
// set), and supplies bytes in flight.
type extCC struct {
	cc congestion.CongestionControl
	ex congestion.CongestionControlEx // cc, if it takes the batched event
	h  *sentPacketHandler
}

var _ cgInternal.SendAlgorithm = &extCC{}

func (a *extCC) TimeUntilSend() monotime.Time {
	return a.cc.TimeUntilSend(congestion.ByteCount(a.h.bytesInFlight))
}

func (a *extCC) HasPacingBudget(now monotime.Time) bool { return a.cc.HasPacingBudget(now) }

func (a *extCC) OnPacketSent(t monotime.Time, pn protocol.PacketNumber, bytes protocol.ByteCount, isRetransmittable bool) {
	a.cc.OnPacketSent(t, congestion.ByteCount(a.h.bytesInFlight), congestion.PacketNumber(pn), congestion.ByteCount(bytes), isRetransmittable)
}

func (a *extCC) CanSend(bytesInFlight protocol.ByteCount) bool {
	return a.cc.CanSend(congestion.ByteCount(bytesInFlight))
}

func (a *extCC) GetCongestionWindow() protocol.ByteCount {
	return protocol.ByteCount(a.cc.GetCongestionWindow())
}

func (a *extCC) MaybeExitSlowStart() { a.cc.MaybeExitSlowStart() }

// Per-packet events: the handler calls the controller with what these lack.
func (a *extCC) OnPacketAcked(protocol.PacketNumber, protocol.ByteCount) {}
func (a *extCC) OnCongestionEvent(protocol.PacketNumber)                 {}
func (a *extCC) OnSpuriousLoss(protocol.PacketNumber)                    {}

func (a *extCC) SetMaxDatagramSize(s protocol.ByteCount) {
	a.cc.SetMaxDatagramSize(congestion.ByteCount(s))
}
