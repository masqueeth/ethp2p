package sim

import "time"

const (
	masqueHop1Processing   = 1 * time.Millisecond
	masqueHop2Processing   = 1 * time.Millisecond
	masqueBoundaryAckDelay = 1 * time.Millisecond
)

type masqueRelayStrategy struct{}

func (masqueRelayStrategy) Name() string { return StrategyNameMASQUERelayModel }

func (masqueRelayStrategy) Timeline(path relayPathTimings) relayMessageTimeline {
	// MASQUE is fire-and-forget: conn.WriteTo() sends a UDP datagram through
	// the persistent QUIC tunnel without waiting for a response. Cost per hop
	// = one-way latency. See: validator-egress/relay/masqueclient.go lines 207-209.
	hop1Ingress := path.SourceToHop1
	hop2Ingress := hop1Ingress + masqueHop1Processing + path.Hop1ToHop2
	boundaryAccept := hop2Ingress + masqueHop2Processing + path.Hop2ToBoundary + masqueBoundaryAckDelay
	return relayMessageTimeline{
		UsesRelay:             true,
		Hop1Ingress:           hop1Ingress,
		Hop2Ingress:           hop2Ingress,
		Beacon2BoundaryAccept: boundaryAccept,
		ObserverFirstSeen:     boundaryAccept + path.BoundaryToObserver,
	}
}
