package sim

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/ethp2p/ethp2p/broadcast"
)

type relayPathTimings struct {
	SourceToHop1       time.Duration
	Hop1ToHop2         time.Duration
	Hop2ToBoundary     time.Duration
	BoundaryToObserver time.Duration
	SourceToObserver   time.Duration
}

type relayMessageTimeline struct {
	UsesRelay             bool
	Hop1Ingress           time.Duration
	Hop2Ingress           time.Duration
	Beacon2BoundaryAccept time.Duration
	ObserverFirstSeen     time.Duration
}

type relayTransportStrategy interface {
	Name() string
	Timeline(path relayPathTimings) relayMessageTimeline
}

type relayModelNode struct {
	num  int
	conn net.PacketConn
}

func newRelayModelNode(nodeNum int, conn net.PacketConn) Node {
	return &relayModelNode{num: nodeNum, conn: conn}
}

func (n *relayModelNode) Start(context.Context) {}

func (n *relayModelNode) Publish(string, []byte) {}

func (n *relayModelNode) Receive(ctx context.Context) (string, []byte, error) {
	<-ctx.Done()
	return "", nil, ctx.Err()
}

func (n *relayModelNode) DialPeer(context.Context, int, net.Addr) error { return nil }

func (n *relayModelNode) BandwidthStats() (sent, received int) { return 0, 0 }

func (n *relayModelNode) ResetBandwidthStats() (sent, received int) { return 0, 0 }

func (n *relayModelNode) Addr() net.Addr {
	if n.conn == nil {
		return nil
	}
	return n.conn.LocalAddr()
}

func (n *relayModelNode) NodeNum() int { return n.num }

func (n *relayModelNode) Close() error {
	if n.conn == nil {
		return nil
	}
	return n.conn.Close()
}

func RelayModelNodeStrategy() StrategyFunc {
	return func(nodeNum int, conn net.PacketConn, logger *slog.Logger, obs broadcast.Observer, tw *TraceWriter) (Node, error) {
		return newRelayModelNode(nodeNum, conn), nil
	}
}

type directRelayStrategy struct{}

func (directRelayStrategy) Name() string { return StrategyNameDirect }

func (directRelayStrategy) Timeline(path relayPathTimings) relayMessageTimeline {
	return relayMessageTimeline{
		UsesRelay:         false,
		ObserverFirstSeen: path.SourceToObserver,
	}
}

func newRelayTransportStrategy(name string) (relayTransportStrategy, error) {
	switch name {
	case StrategyNameDirect:
		return directRelayStrategy{}, nil
	case StrategyNameOHTTPRelayModel:
		return ohttpRelayStrategy{}, nil
	case StrategyNameMASQUERelayModel:
		return masqueRelayStrategy{}, nil
	default:
		return nil, fmt.Errorf("unknown relay-model strategy: %s", name)
	}
}
