package eipbatch

type Decision string

const (
	Accept Decision = "accept"
	Ignore Decision = "ignore"
)

type DutyKey struct {
	Slot           uint64
	CommitteeIndex uint64
	DataRoot       string
}

type DedupCache struct {
	seenAttesters map[DutyKey]map[uint64]uint64
	seenBatchers  map[DutyKey]map[uint64]uint64
}

type DedupReservation struct {
	Decision Decision
	rollback func()
}

func (r DedupReservation) Rollback() {
	if r.rollback != nil {
		r.rollback()
	}
}

func NewDedupCache() *DedupCache {
	return &DedupCache{
		seenAttesters: make(map[DutyKey]map[uint64]uint64),
		seenBatchers:  make(map[DutyKey]map[uint64]uint64),
	}
}

func (c *DedupCache) ObserveSingle(key DutyKey, attester uint64) Decision {
	return c.ReserveSingle(key, attester).Decision
}

func (c *DedupCache) ReserveSingle(key DutyKey, attester uint64) DedupReservation {
	c.init()
	attesters := c.attesters(key)
	if attesters[attester] > 0 {
		return DedupReservation{Decision: Ignore}
	}
	attesters[attester]++
	return DedupReservation{
		Decision: Accept,
		rollback: func() {
			decrementCount(attesters, attester)
		},
	}
}

func (c *DedupCache) ObserveBatch(key DutyKey, batcher uint64, attesters []uint64) Decision {
	return c.ReserveBatch(key, batcher, attesters).Decision
}

func (c *DedupCache) ReserveBatch(key DutyKey, batcher uint64, attesters []uint64) DedupReservation {
	c.init()
	batchers := c.batchers(key)
	if batchers[batcher] > 0 {
		return DedupReservation{Decision: Ignore}
	}

	seenAttesters := c.attesters(key)
	newAttesters := make([]uint64, 0, len(attesters))
	uniqueAttesters := make([]uint64, 0, len(attesters))
	attesterSet := make(map[uint64]struct{}, len(attesters))
	for _, attester := range attesters {
		if _, duplicate := attesterSet[attester]; duplicate {
			continue
		}
		attesterSet[attester] = struct{}{}
		uniqueAttesters = append(uniqueAttesters, attester)
		if seenAttesters[attester] == 0 {
			newAttesters = append(newAttesters, attester)
		}
	}
	if len(newAttesters) == 0 {
		return DedupReservation{Decision: Ignore}
	}

	batchers[batcher]++
	for _, attester := range uniqueAttesters {
		seenAttesters[attester]++
	}
	return DedupReservation{
		Decision: Accept,
		rollback: func() {
			decrementCount(batchers, batcher)
			for _, attester := range uniqueAttesters {
				decrementCount(seenAttesters, attester)
			}
		},
	}
}

func (c *DedupCache) init() {
	if c.seenAttesters == nil {
		c.seenAttesters = make(map[DutyKey]map[uint64]uint64)
	}
	if c.seenBatchers == nil {
		c.seenBatchers = make(map[DutyKey]map[uint64]uint64)
	}
}

func (c *DedupCache) attesters(key DutyKey) map[uint64]uint64 {
	attesters := c.seenAttesters[key]
	if attesters == nil {
		attesters = make(map[uint64]uint64)
		c.seenAttesters[key] = attesters
	}
	return attesters
}

func (c *DedupCache) batchers(key DutyKey) map[uint64]uint64 {
	batchers := c.seenBatchers[key]
	if batchers == nil {
		batchers = make(map[uint64]uint64)
		c.seenBatchers[key] = batchers
	}
	return batchers
}

func decrementCount(counts map[uint64]uint64, key uint64) {
	if counts[key] <= 1 {
		delete(counts, key)
		return
	}
	counts[key]--
}
