package sim

import "time"

const (
	ohttpHop1Processing   = 2 * time.Millisecond
	ohttpHop2Processing   = 2 * time.Millisecond
	ohttpBoundaryAckDelay = 1 * time.Millisecond
)

type ohttpRelayStrategy struct{}

func (ohttpRelayStrategy) Name() string { return StrategyNameOHTTPRelayModel }

func (ohttpRelayStrategy) Timeline(path relayPathTimings) relayMessageTimeline {
	// OHTTP is blocking request-response: httpClient.Do() waits for the full
	// round-trip on each hop. Cost per hop = RTT = 2× one-way latency.
	// See: validator-egress/relay/httpclient.go lines 84-96.
	hop1Ingress := 2 * path.SourceToHop1
	hop2Ingress := hop1Ingress + ohttpHop1Processing + 2*path.Hop1ToHop2
	boundaryAccept := hop2Ingress + ohttpHop2Processing + path.Hop2ToBoundary + ohttpBoundaryAckDelay
	return relayMessageTimeline{
		UsesRelay:             true,
		Hop1Ingress:           hop1Ingress,
		Hop2Ingress:           hop2Ingress,
		Beacon2BoundaryAccept: boundaryAccept,
		ObserverFirstSeen:     boundaryAccept + path.BoundaryToObserver,
	}
}
