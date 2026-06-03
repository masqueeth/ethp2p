package sim

import (
	"context"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/stretchr/testify/require"
)

func TestFinalizeRelayMarkers_DirectModeDoesNotRequireRelayBoundaries(t *testing.T) {
	markers := map[broadcast.MessageID]RelayMessageMarkers{
		broadcast.MessageID("msg-0"): {
			Strategy:          StrategyNameDirect,
			SourceEmit:        time.Unix(100, 0),
			ObserverFirstSeen: time.Unix(101, 0),
		},
	}

	finalizeRelayMarkers(markers)

	marker := markers[broadcast.MessageID("msg-0")]
	require.False(t, marker.Incomplete)
	require.Empty(t, marker.Missing)
}

func TestFinalizeRelayMarkers_MissingRelayBoundaryMarkersAreExplicit(t *testing.T) {
	markers := map[broadcast.MessageID]RelayMessageMarkers{
		broadcast.MessageID("msg-0"): {
			Strategy:   StrategyNameOHTTPRelayModel,
			SourceEmit: time.Unix(100, 0),
		},
	}

	finalizeRelayMarkers(markers)

	marker := markers[broadcast.MessageID("msg-0")]
	require.True(t, marker.Incomplete)
	require.ElementsMatch(t, []string{
		string(RelayBoundaryHop1Ingress),
		string(RelayBoundaryHop2Ingress),
		string(RelayBoundaryBeacon2BoundaryAccept),
		string(RelayBoundaryObserverFirstSeen),
	}, marker.Missing)
}

func TestStatsCollector_ReceivedLatencyBackfillsWhenReceiveArrivesBeforePublish(t *testing.T) {
	collector := &StatsCollector{
		published:    make(chan NodeEvent),
		received:     make(chan NodeEvent),
		relayMarkers: make(chan RelayMarkerEvent),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	resultCh := make(chan ScenarioStats, 1)
	go func() {
		resultCh <- collector.Run(ctx)
	}()

	publishedAt := time.Unix(100, 0)
	receivedAt := publishedAt.Add(25 * time.Millisecond)

	collector.received <- NodeEvent{MessageID: "msg-0", NodeNum: 4, At: receivedAt, Data: []byte("payload")}
	collector.published <- NodeEvent{MessageID: "msg-0", NodeNum: 0, At: publishedAt, Data: []byte("payload")}

	cancel()
	stats := <-resultCh

	require.Equal(t, 25*time.Millisecond, stats.ReceivedLatency[4][broadcast.MessageID("msg-0")])
}

func TestStatsCollector_DrainsBufferedEventsOnShutdown(t *testing.T) {
	collector := &StatsCollector{
		published:    make(chan NodeEvent, 1),
		received:     make(chan NodeEvent, 1),
		relayMarkers: make(chan RelayMarkerEvent, 2),
	}

	publishedAt := time.Unix(100, 0)
	receivedAt := publishedAt.Add(30 * time.Millisecond)
	collector.published <- NodeEvent{MessageID: "msg-0", NodeNum: 0, At: publishedAt, Data: []byte("payload")}
	collector.received <- NodeEvent{MessageID: "msg-0", NodeNum: 4, At: receivedAt, Data: []byte("payload")}
	collector.relayMarkers <- RelayMarkerEvent{
		MessageID: "msg-0",
		NodeNum:   0,
		Role:      "source",
		Boundary:  RelayBoundarySourceEmit,
		Strategy:  StrategyNameDirect,
		PathClass: PathClassA,
		At:        publishedAt,
	}
	collector.relayMarkers <- RelayMarkerEvent{
		MessageID: "msg-0",
		NodeNum:   4,
		Role:      "observer",
		Boundary:  RelayBoundaryObserverFirstSeen,
		Strategy:  StrategyNameDirect,
		PathClass: PathClassA,
		At:        receivedAt,
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	stats := collector.Run(ctx)

	require.Equal(t, []byte("payload"), stats.PublishedMessages[broadcast.MessageID("msg-0")])
	require.Equal(t, []byte("payload"), stats.ReceivedMessages[4][broadcast.MessageID("msg-0")])
	require.Equal(t, 30*time.Millisecond, stats.ReceivedLatency[4][broadcast.MessageID("msg-0")])
	marker := stats.RelayMarkers[broadcast.MessageID("msg-0")]
	require.False(t, marker.Incomplete)
	require.Equal(t, publishedAt, marker.SourceEmit)
	require.Equal(t, receivedAt, marker.ObserverFirstSeen)
}
