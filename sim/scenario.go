package sim

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// Scenario orchestrates simulation test scenarios.
type Scenario struct {
	NumMessages           int
	MessageSize           int
	Driver                Driver
	BandwidthLogFrequency time.Duration
	Logger                *slog.Logger
	RelayModel            *RelayScenarioConfig

	mu               sync.RWMutex
	publishChans     []chan NodeEvent
	receiveChans     []chan NodeEvent
	relayMarkerChans []chan RelayMarkerEvent
	bandwidthChans   []chan BandwidthEvent
	ctx              context.Context
	cancel           context.CancelFunc
	once             sync.Once
	relayDoneOnce    sync.Once
	relayDone        chan struct{}
	runErr           error
	wg               sync.WaitGroup
}

type RelayScenarioConfig struct {
	Strategy  relayTransportStrategy
	PathClass string
	Roles     RelayRoleBindings
	Topology  Topology
}

type plannedRelayMessage struct {
	Published NodeEvent
	Markers   []RelayMarkerEvent
	Received  []NodeEvent
}

func (s *Scenario) init() {
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.relayDone = make(chan struct{})
}

// PushEventsTo registers channels to receive scenario events.
// Nil channels are ignored. Each call adds new channels; multiple
// consumers each get a copy of every event.
func (s *Scenario) PushEventsTo(published, received chan NodeEvent, bandwidth chan BandwidthEvent) {
	s.once.Do(s.init)
	s.mu.Lock()
	defer s.mu.Unlock()
	if published != nil {
		s.publishChans = append(s.publishChans, published)
	}
	if received != nil {
		s.receiveChans = append(s.receiveChans, received)
	}
	if bandwidth != nil {
		s.bandwidthChans = append(s.bandwidthChans, bandwidth)
	}
}

func (s *Scenario) PushRelayMarkersTo(markers chan RelayMarkerEvent) {
	s.once.Do(s.init)
	s.mu.Lock()
	defer s.mu.Unlock()
	if markers != nil {
		s.relayMarkerChans = append(s.relayMarkerChans, markers)
	}
}

// NewNode creates a node for the given node number.
func (s *Scenario) NewNode(ctx context.Context, nodeNum int) (Node, error) {
	s.once.Do(s.init)
	logger := s.Logger
	if logger == nil {
		logger = newNodeLogger(nodeNum)
	}
	return s.Driver.NewNode(nodeNum, logger)
}

// Start begins the simulation.
func (s *Scenario) Start() {
	s.Driver.Start()
}

// RunNode starts a node and handles publishing/receiving based on role.
func (s *Scenario) RunNode(ctx context.Context, node Node, peers []int, publishWait time.Duration) {
	nodeNum := node.NodeNum()
	nodeCtx := context.WithoutCancel(ctx)
	node.Start(nodeCtx)
	if s.BandwidthLogFrequency != 0 {
		s.wg.Go(func() { s.reportNodeBandwidth(s.ctx, s.BandwidthLogFrequency, nodeNum, node) })
	}

	if s.RelayModel != nil {
		s.runRelayModelNode(nodeCtx, node, publishWait)
		return
	}

	time.Sleep(10 * time.Second)

	ch := make(chan struct{}, 20)
	var wg sync.WaitGroup
	for _, p := range peers {
		if nodeNum > p {
			continue
		}
		ch <- struct{}{}
		wg.Go(func() {
			defer func() { <-ch }()
			addr := s.Driver.NodeAddr(p)
			err := node.DialPeer(nodeCtx, p, addr)
			if err != nil {
				panic(fmt.Sprintf("failed to dial: %d %s: %s", p, addr, err.Error()))
			}
		})
	}
	wg.Wait()
	if nodeNum == 0 {
		time.Sleep(2 * time.Minute)
		s.publishMessages(nodeCtx, nodeNum, node, publishWait)
	} else {
		s.receiveMessages(nodeCtx, nodeNum, node)
	}
}

func (s *Scenario) runRelayModelNode(ctx context.Context, node Node, publishWait time.Duration) {
	roles := s.RelayModel.Roles
	nodeNum := node.NodeNum()
	if roles.Source != nil && nodeNum == *roles.Source {
		defer s.signalRelayDone()
		s.publishRelayModelMessages(ctx, nodeNum, publishWait)
		return
	}
	select {
	case <-s.relayDone:
	case <-ctx.Done():
	case <-s.ctx.Done():
	}
}

func (s *Scenario) publishMessages(ctx context.Context, nodeNum int, node Node, publishWait time.Duration) {
	for i := range s.NumMessages {
		messageID := fmt.Sprintf("msg-%d", i)
		data := make([]byte, s.MessageSize)
		_, err := rand.Read(data)
		if err != nil {
			return
		}

		node.Publish(messageID, data)

		now := time.Now()
		nextPublishAt := time.Now().Add(publishWait)
		ev := NodeEvent{MessageID: messageID, Data: data, NodeNum: nodeNum, At: now}
		if !s.emitPublished(ctx, ev) {
			return
		}
		delay := time.Until(nextPublishAt)
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return
		case <-s.ctx.Done():
			return
		}
	}
}

func (s *Scenario) publishRelayModelMessages(ctx context.Context, nodeNum int, publishWait time.Duration) {
	for i := range s.NumMessages {
		messageID := fmt.Sprintf("msg-%d", i)
		data := make([]byte, s.MessageSize)
		_, err := rand.Read(data)
		if err != nil {
			s.setRunError(fmt.Errorf("generate relay-model payload for %s: %w", messageID, err))
			return
		}
		if err := s.emitRelayModelMessage(ctx, nodeNum, messageID, data); err != nil {
			s.setRunError(fmt.Errorf("emit relay-model message %s: %w", messageID, err))
			return
		}
		nextPublishAt := time.Now().Add(publishWait)
		delay := time.Until(nextPublishAt)
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return
		case <-s.ctx.Done():
			return
		}
	}
}

func (s *Scenario) emitRelayModelMessage(ctx context.Context, sourceNode int, messageID string, data []byte) error {
	emitAt := time.Now()
	plan, err := s.planRelayModelMessage(sourceNode, messageID, data, emitAt)
	if err != nil {
		return err
	}
	if !s.emitPublished(ctx, plan.Published) {
		return nil
	}
	for _, marker := range plan.Markers {
		if !s.emitRelayMarker(ctx, marker) {
			return nil
		}
	}
	for _, received := range plan.Received {
		if !s.emitReceived(ctx, received) {
			return nil
		}
	}
	return nil
}

func (s *Scenario) planRelayModelMessage(sourceNode int, messageID string, data []byte, emitAt time.Time) (plannedRelayMessage, error) {
	cfg := s.RelayModel
	roles := cfg.Roles
	strategyName := cfg.Strategy.Name()
	plan := plannedRelayMessage{
		Published: NodeEvent{MessageID: messageID, Data: data, NodeNum: sourceNode, At: emitAt},
		Markers: []RelayMarkerEvent{{
			MessageID: messageID,
			NodeNum:   sourceNode,
			Role:      "source",
			Boundary:  RelayBoundarySourceEmit,
			Strategy:  strategyName,
			PathClass: cfg.PathClass,
			At:        emitAt,
		}},
	}

	basePath := relayPathTimings{}
	if strategyName != StrategyNameDirect {
		sourceToHop1, err := shortestPathLatency(cfg.Topology, sourceNode, *roles.Hop1)
		if err != nil {
			return plannedRelayMessage{}, err
		}
		hop1ToHop2, err := shortestPathLatency(cfg.Topology, *roles.Hop1, *roles.Hop2)
		if err != nil {
			return plannedRelayMessage{}, err
		}
		hop2ToBoundary, err := shortestPathLatency(cfg.Topology, *roles.Hop2, *roles.Beacon2Boundary)
		if err != nil {
			return plannedRelayMessage{}, err
		}
		basePath = relayPathTimings{
			SourceToHop1:   sourceToHop1,
			Hop1ToHop2:     hop1ToHop2,
			Hop2ToBoundary: hop2ToBoundary,
		}
		baseTimeline := cfg.Strategy.Timeline(basePath)
		plan.Markers = append(plan.Markers,
			RelayMarkerEvent{
				MessageID: messageID,
				NodeNum:   *roles.Hop1,
				Role:      "hop1",
				Boundary:  RelayBoundaryHop1Ingress,
				Strategy:  strategyName,
				PathClass: cfg.PathClass,
				At:        emitAt.Add(baseTimeline.Hop1Ingress),
			},
			RelayMarkerEvent{
				MessageID: messageID,
				NodeNum:   *roles.Hop2,
				Role:      "hop2",
				Boundary:  RelayBoundaryHop2Ingress,
				Strategy:  strategyName,
				PathClass: cfg.PathClass,
				At:        emitAt.Add(baseTimeline.Hop2Ingress),
			},
			RelayMarkerEvent{
				MessageID: messageID,
				NodeNum:   *roles.Beacon2Boundary,
				Role:      "beacon2_boundary",
				Boundary:  RelayBoundaryBeacon2BoundaryAccept,
				Strategy:  strategyName,
				PathClass: cfg.PathClass,
				At:        emitAt.Add(baseTimeline.Beacon2BoundaryAccept),
			},
		)
	}

	for _, observerNode := range roles.Observer {
		sourceToObserver, err := shortestPathLatency(cfg.Topology, sourceNode, observerNode)
		if err != nil {
			return plannedRelayMessage{}, err
		}
		path := basePath
		path.SourceToObserver = sourceToObserver
		if strategyName != StrategyNameDirect {
			boundaryToObserver, err := shortestPathLatency(cfg.Topology, *roles.Beacon2Boundary, observerNode)
			if err != nil {
				return plannedRelayMessage{}, err
			}
			path.BoundaryToObserver = boundaryToObserver
		}
		timeline := cfg.Strategy.Timeline(path)
		receiveAt := emitAt.Add(timeline.ObserverFirstSeen)
		plan.Markers = append(plan.Markers, RelayMarkerEvent{
			MessageID: messageID,
			NodeNum:   observerNode,
			Role:      "observer",
			Boundary:  RelayBoundaryObserverFirstSeen,
			Strategy:  strategyName,
			PathClass: cfg.PathClass,
			At:        receiveAt,
		})
		plan.Received = append(plan.Received, NodeEvent{MessageID: messageID, Data: data, NodeNum: observerNode, At: receiveAt})
	}

	return plan, nil
}

func (s *Scenario) setRunError(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if s.runErr == nil {
		s.runErr = err
	}
	s.mu.Unlock()
	s.signalRelayDone()
	if s.cancel != nil {
		s.cancel()
	}
}

func (s *Scenario) runError() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.runErr
}

func (s *Scenario) receiveMessages(ctx context.Context, nodeNum int, node Node) {
	for range s.NumMessages {
		messageID, data, err := node.Receive(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return
			}
			panic(err)
		}
		now := time.Now()
		if !s.emitReceived(ctx, NodeEvent{MessageID: messageID, Data: data, NodeNum: nodeNum, At: now}) {
			return
		}
	}
}

func (s *Scenario) emitPublished(ctx context.Context, ev NodeEvent) bool {
	s.mu.RLock()
	chans := append([]chan NodeEvent(nil), s.publishChans...)
	s.mu.RUnlock()
	for _, ch := range chans {
		select {
		case ch <- ev:
		case <-ctx.Done():
			return false
		case <-s.ctx.Done():
			return false
		}
	}
	return true
}

func (s *Scenario) emitReceived(ctx context.Context, ev NodeEvent) bool {
	s.mu.RLock()
	chans := append([]chan NodeEvent(nil), s.receiveChans...)
	s.mu.RUnlock()
	for _, ch := range chans {
		select {
		case ch <- ev:
		case <-ctx.Done():
			return false
		case <-s.ctx.Done():
			return false
		}
	}
	return true
}

func (s *Scenario) emitRelayMarker(ctx context.Context, ev RelayMarkerEvent) bool {
	s.mu.RLock()
	chans := append([]chan RelayMarkerEvent(nil), s.relayMarkerChans...)
	s.mu.RUnlock()
	for _, ch := range chans {
		select {
		case ch <- ev:
		case <-ctx.Done():
			return false
		case <-s.ctx.Done():
			return false
		}
	}
	if tw := s.traceWriter(); tw != nil {
		tw.WriteRelayMarker(ev.At, ev.NodeNum, ev.MessageID, ev.Role, string(ev.Boundary))
	}
	return true
}

func (s *Scenario) signalRelayDone() {
	s.relayDoneOnce.Do(func() {
		close(s.relayDone)
	})
}

// Close shuts down the scenario.
func (s *Scenario) Close() {
	s.Driver.Close()
	if s.cancel != nil {
		s.cancel()
	}
	s.wg.Wait()
}

func (s *Scenario) reportNodeBandwidth(ctx context.Context, d time.Duration, nodeNum int, n Node) {
	t := time.NewTicker(d)
	defer t.Stop()
	prevSent, prevReceived := 0, 0
	for {
		select {
		case <-t.C:
			sent, received := n.BandwidthStats()
			ds, dr := sent-prevSent, received-prevReceived
			prevSent, prevReceived = sent, received
			sbps, rbps := int(float64(ds*8)/d.Seconds()), int(float64((dr*8))/d.Seconds())
			if sbps < 10 && rbps < 10 {
				continue
			}
			ev := BandwidthEvent{
				NodeNum:            nodeNum,
				SentBps:            sbps,
				ReceivedBps:        rbps,
				SentBytesTotal:     sent,
				ReceivedBytesTotal: received,
				At:                 time.Now(),
			}
			s.mu.RLock()
			chans := append([]chan BandwidthEvent(nil), s.bandwidthChans...)
			s.mu.RUnlock()
			for _, ch := range chans {
				select {
				case ch <- ev:
				case <-ctx.Done():
					return
				}
			}
		case <-ctx.Done():
			return
		}
	}
}

func (s *Scenario) NewLogCollector() *LogCollector {
	if s.Logger == nil {
		panic("Scenario.Logger must be set before calling NewLogCollector")
	}
	published := make(chan NodeEvent, 100)
	received := make(chan NodeEvent, 100)
	relayMarkers := make(chan RelayMarkerEvent, 100)
	bandwidth := make(chan BandwidthEvent, 100)
	s.PushEventsTo(published, received, bandwidth)
	s.PushRelayMarkersTo(relayMarkers)
	return &LogCollector{
		logger:       s.Logger,
		published:    published,
		received:     received,
		relayMarkers: relayMarkers,
		bandwidth:    bandwidth,
	}
}

func (s *Scenario) NewStatsCollector() *StatsCollector {
	published := make(chan NodeEvent, 100)
	received := make(chan NodeEvent, 100)
	relayMarkers := make(chan RelayMarkerEvent, 100)
	s.PushEventsTo(published, received, nil)
	s.PushRelayMarkersTo(relayMarkers)
	return &StatsCollector{
		published:    published,
		received:     received,
		relayMarkers: relayMarkers,
	}
}

func (s *Scenario) traceWriter() *TraceWriter {
	switch drv := s.Driver.(type) {
	case *SimnetDriver:
		return drv.TraceWriter
	case *ShadowDriver:
		return drv.TraceWriter
	default:
		return nil
	}
}

// RunSimnetScenario runs a complete simnet scenario: creates nodes,
// wires them according to the topology, and returns collected stats.
func RunSimnetScenario(ctx context.Context, s *Scenario, publishWait time.Duration) (ScenarioStats, error) {
	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()

	topology := s.Driver.(*SimnetDriver).Topology
	nodes := make(map[int]Node)
	for _, ns := range topology.Nodes {
		nd, err := s.NewNode(runCtx, ns.Num)
		if err != nil {
			return ScenarioStats{}, fmt.Errorf("new node failed: %w", err)
		}
		nodes[ns.Num] = nd
		defer nd.Close()
	}

	var stats ScenarioStats
	collector := s.NewStatsCollector()
	var wg sync.WaitGroup
	wg.Go(func() {
		stats = collector.Run(runCtx)
	})

	peers := topology.EdgesMap()
	s.Start()
	var nodeWg sync.WaitGroup
	for _, nd := range nodes {
		nodeWg.Go(func() { s.RunNode(runCtx, nd, peers[nd.NodeNum()], publishWait) })
	}
	nodeWg.Wait()
	runErr := s.runError()
	runCancel()
	wg.Wait()
	if runErr != nil {
		return stats, runErr
	}

	if sh, ok := s.Driver.(*SimnetDriver); ok {
		origin, relay := sh.BandwidthByRole()
		stats.OriginBytesSent = origin
		stats.RelayBytesSent = relay
		stats.TransportBytesSent, stats.TransportBytesReceived = sh.TransportStats()
		stats.ChunksPerNode = sh.ChunkStatsByNode()
	}

	return stats, nil
}

func shortestPathLatency(t Topology, src, dst int) (time.Duration, error) {
	if src == dst {
		return 0, nil
	}
	adj := make(map[int]map[int]time.Duration)
	for _, e := range t.Edges {
		d := time.Duration(e.LatencyMs) * time.Millisecond
		setAdjacencyLatency(adj, e.Source, e.Target, d)
		if _, ok := adj[e.Target][e.Source]; !ok {
			setAdjacencyLatency(adj, e.Target, e.Source, d)
		}
	}
	nodes := t.NodeIDs()
	dist := make(map[int]time.Duration, len(nodes))
	visited := make(map[int]bool, len(nodes))
	for nodeID := range nodes {
		dist[nodeID] = time.Duration(1<<63 - 1)
	}
	dist[src] = 0

	for range len(nodes) {
		current := -1
		currentDist := time.Duration(1<<63 - 1)
		for nodeID := range nodes {
			if visited[nodeID] {
				continue
			}
			if dist[nodeID] < currentDist {
				current = nodeID
				currentDist = dist[nodeID]
			}
		}
		if current == -1 || currentDist == time.Duration(1<<63-1) {
			break
		}
		if current == dst {
			return currentDist, nil
		}
		visited[current] = true
		for next, edgeLatency := range adj[current] {
			if visited[next] {
				continue
			}
			candidate := currentDist + edgeLatency
			if candidate < dist[next] {
				dist[next] = candidate
			}
		}
	}

	return 0, fmt.Errorf("no relay-model path between node %d and node %d", src, dst)
}

func setAdjacencyLatency(adj map[int]map[int]time.Duration, src, dst int, d time.Duration) {
	if _, ok := adj[src]; !ok {
		adj[src] = make(map[int]time.Duration)
	}
	if prev, ok := adj[src][dst]; !ok || d < prev {
		adj[src][dst] = d
	}
}
