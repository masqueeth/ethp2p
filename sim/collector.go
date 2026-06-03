package sim

import (
	"context"
	"log/slog"
	"time"

	"github.com/ethp2p/ethp2p/broadcast"
)

// NodeEvent represents a publish or receive event from a node.
type NodeEvent struct {
	MessageID string
	Data      []byte
	NodeNum   int
	At        time.Time
}

type RelayBoundary string

const (
	RelayBoundarySourceEmit            RelayBoundary = "source_emit"
	RelayBoundaryHop1Ingress           RelayBoundary = "hop1_ingress"
	RelayBoundaryHop2Ingress           RelayBoundary = "hop2_ingress"
	RelayBoundaryBeacon2BoundaryAccept RelayBoundary = "beacon2_boundary_accept"
	RelayBoundaryObserverFirstSeen     RelayBoundary = "observer_first_seen"
)

// RelayMarkerEvent represents an explicit role/boundary marker emitted by a relay-model scenario.
type RelayMarkerEvent struct {
	MessageID string
	NodeNum   int
	Role      string
	Boundary  RelayBoundary
	Strategy  string
	PathClass string
	At        time.Time
}

// RelayMessageMarkers holds explicit per-message relay boundary timestamps.
type RelayMessageMarkers struct {
	Strategy              string
	PathClass             string
	SourceEmit            time.Time
	Hop1Ingress           time.Time
	Hop2Ingress           time.Time
	Beacon2BoundaryAccept time.Time
	ObserverFirstSeen     time.Time
	ObserverByNode        map[int]time.Time
	Incomplete            bool
	Missing               []string
}

// BandwidthEvent represents a periodic bandwidth usage sample from a node.
type BandwidthEvent struct {
	NodeNum            int
	SentBps            int
	ReceivedBps        int
	SentBytesTotal     int
	ReceivedBytesTotal int
	At                 time.Time
}

// ScenarioStats holds collected publish/receive data from a simulation run.
type ScenarioStats struct {
	PublishedMessages map[broadcast.MessageID][]byte
	PublishedAt       map[broadcast.MessageID]time.Time

	ReceivedMessages map[int]map[broadcast.MessageID][]byte        // nodeNum → messageID → data
	ReceivedAt       map[int]map[broadcast.MessageID]time.Time     // nodeNum → messageID → time
	ReceivedLatency  map[int]map[broadcast.MessageID]time.Duration // nodeNum → messageID → latency from PublishedAt
	RelayMarkers     map[broadcast.MessageID]RelayMessageMarkers   // messageID → explicit relay boundary timestamps

	OriginBytesSent map[int]int // nodeNum → total bytes sent as origin
	RelayBytesSent  map[int]int // nodeNum → total bytes sent as relay

	TransportBytesSent     map[int]int // nodeNum → total bytes sent (transport level)
	TransportBytesReceived map[int]int // nodeNum → total bytes received (transport level)

	ChunksPerNode map[int]ChunkStats // nodeNum → chunk reception verdicts
}

// LogCollector reads Published, Received, RelayMarker, and Bandwidth events from a
// Scenario and logs them. Call Run in a goroutine before starting the node.
type LogCollector struct {
	logger       *slog.Logger
	published    chan NodeEvent
	received     chan NodeEvent
	relayMarkers chan RelayMarkerEvent
	bandwidth    chan BandwidthEvent
}

func (c *LogCollector) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-c.published:
			c.logger.Info("Published Message", "node-num", ev.NodeNum, "message-id", ev.MessageID, "at", ev.At.UnixMilli())
		case ev := <-c.received:
			c.logger.Info("Received Message", "node-num", ev.NodeNum, "message-id", ev.MessageID, "at", ev.At.UnixMilli())
		case ev := <-c.relayMarkers:
			c.logger.Info("Relay Marker", "node-num", ev.NodeNum, "message-id", ev.MessageID, "role", ev.Role, "boundary", ev.Boundary, "strategy", ev.Strategy, "path-class", ev.PathClass, "at", ev.At.UnixMilli())
		case ev := <-c.bandwidth:
			c.logger.Info("bandwidth usage", "node-num", ev.NodeNum,
				"sentbps", ev.SentBps, "receivedbps", ev.ReceivedBps,
				"sentBytesTotal", ev.SentBytesTotal, "receivedBytesTotal", ev.ReceivedBytesTotal,
				"at", ev.At.UnixMilli())
		}
	}
}

// StatsCollector collects Published, Received, and RelayMarker events from a Scenario into
// a ScenarioStats. Call Run in a goroutine; it blocks until the context is
// cancelled and then returns the collected stats.
type StatsCollector struct {
	published    chan NodeEvent
	received     chan NodeEvent
	relayMarkers chan RelayMarkerEvent
}

func (c *StatsCollector) Run(ctx context.Context) ScenarioStats {
	stats := ScenarioStats{
		PublishedMessages: make(map[broadcast.MessageID][]byte),
		PublishedAt:       make(map[broadcast.MessageID]time.Time),
		ReceivedMessages:  make(map[int]map[broadcast.MessageID][]byte),
		ReceivedAt:        make(map[int]map[broadcast.MessageID]time.Time),
		ReceivedLatency:   make(map[int]map[broadcast.MessageID]time.Duration),
		RelayMarkers:      make(map[broadcast.MessageID]RelayMessageMarkers),
	}
	for {
		select {
		case <-ctx.Done():
			c.drainBufferedEvents(&stats)
			finalizeRelayMarkers(stats.RelayMarkers)
			return stats
		case ev := <-c.published:
			applyPublishedEvent(&stats, ev)
		case ev := <-c.received:
			applyReceivedEvent(&stats, ev)
		case ev := <-c.relayMarkers:
			applyRelayMarkerEvent(&stats, ev)
		}
	}
}

func (c *StatsCollector) drainBufferedEvents(stats *ScenarioStats) {
	for {
		drained := false

		select {
		case ev := <-c.published:
			applyPublishedEvent(stats, ev)
			drained = true
		default:
		}

		select {
		case ev := <-c.received:
			applyReceivedEvent(stats, ev)
			drained = true
		default:
		}

		select {
		case ev := <-c.relayMarkers:
			applyRelayMarkerEvent(stats, ev)
			drained = true
		default:
		}

		if !drained {
			return
		}
	}
}

func applyPublishedEvent(stats *ScenarioStats, ev NodeEvent) {
	mid := broadcast.MessageID(ev.MessageID)
	stats.PublishedMessages[mid] = ev.Data
	stats.PublishedAt[mid] = ev.At
	for nodeNum, receivedAtByMessage := range stats.ReceivedAt {
		receivedAt, ok := receivedAtByMessage[mid]
		if !ok {
			continue
		}
		ensureReceivedMaps(stats, nodeNum)
		stats.ReceivedLatency[nodeNum][mid] = receivedAt.Sub(ev.At)
	}
}

func applyReceivedEvent(stats *ScenarioStats, ev NodeEvent) {
	mid := broadcast.MessageID(ev.MessageID)
	ensureReceivedMaps(stats, ev.NodeNum)
	stats.ReceivedMessages[ev.NodeNum][mid] = ev.Data
	stats.ReceivedAt[ev.NodeNum][mid] = ev.At
	if pubTime, ok := stats.PublishedAt[mid]; ok {
		stats.ReceivedLatency[ev.NodeNum][mid] = ev.At.Sub(pubTime)
	}
}

func ensureReceivedMaps(stats *ScenarioStats, nodeNum int) {
	if _, ok := stats.ReceivedMessages[nodeNum]; ok {
		return
	}
	stats.ReceivedMessages[nodeNum] = make(map[broadcast.MessageID][]byte)
	stats.ReceivedAt[nodeNum] = make(map[broadcast.MessageID]time.Time)
	stats.ReceivedLatency[nodeNum] = make(map[broadcast.MessageID]time.Duration)
}

func applyRelayMarkerEvent(stats *ScenarioStats, ev RelayMarkerEvent) {
	mid := broadcast.MessageID(ev.MessageID)
	marker := stats.RelayMarkers[mid]
	marker.Strategy = ev.Strategy
	marker.PathClass = ev.PathClass
	if marker.ObserverByNode == nil {
		marker.ObserverByNode = make(map[int]time.Time)
	}
	switch ev.Boundary {
	case RelayBoundarySourceEmit:
		marker.SourceEmit = ev.At
	case RelayBoundaryHop1Ingress:
		marker.Hop1Ingress = ev.At
	case RelayBoundaryHop2Ingress:
		marker.Hop2Ingress = ev.At
	case RelayBoundaryBeacon2BoundaryAccept:
		marker.Beacon2BoundaryAccept = ev.At
	case RelayBoundaryObserverFirstSeen:
		marker.ObserverByNode[ev.NodeNum] = ev.At
		if marker.ObserverFirstSeen.IsZero() || ev.At.Before(marker.ObserverFirstSeen) {
			marker.ObserverFirstSeen = ev.At
		}
	}
	stats.RelayMarkers[mid] = marker
}

func finalizeRelayMarkers(markers map[broadcast.MessageID]RelayMessageMarkers) {
	for mid, marker := range markers {
		missing := make([]string, 0, 5)
		if marker.SourceEmit.IsZero() {
			missing = append(missing, string(RelayBoundarySourceEmit))
		}
		if marker.Strategy != StrategyNameDirect {
			if marker.Hop1Ingress.IsZero() {
				missing = append(missing, string(RelayBoundaryHop1Ingress))
			}
			if marker.Hop2Ingress.IsZero() {
				missing = append(missing, string(RelayBoundaryHop2Ingress))
			}
			if marker.Beacon2BoundaryAccept.IsZero() {
				missing = append(missing, string(RelayBoundaryBeacon2BoundaryAccept))
			}
		}
		if marker.ObserverFirstSeen.IsZero() {
			missing = append(missing, string(RelayBoundaryObserverFirstSeen))
		}
		if !marker.ObserverFirstSeen.IsZero() && !marker.SourceEmit.IsZero() && marker.ObserverFirstSeen.Before(marker.SourceEmit) {
			missing = append(missing, "observer_first_seen_before_source_emit")
		}
		marker.Missing = missing
		marker.Incomplete = len(missing) > 0
		markers[mid] = marker
	}
}
