package eipbatch

import "testing"

func TestDedupLeakedSingleDoesNotSuppressUsefulBatch(t *testing.T) {
	cache := NewDedupCache()
	key := DutyKey{Slot: 12, CommitteeIndex: 3, DataRoot: "0xabc"}

	if got := cache.ObserveSingle(key, 10); got != Accept {
		t.Fatalf("ObserveSingle(attester 10) = %s, want %s", got, Accept)
	}
	if got := cache.ObserveBatch(key, 10, []uint64{10, 11, 12}); got != Accept {
		t.Fatalf("ObserveBatch(batcher 10, attesters 10/11/12) = %s, want %s", got, Accept)
	}
	if got := cache.ObserveSingle(key, 11); got != Ignore {
		t.Fatalf("ObserveSingle(attester 11) = %s, want %s", got, Ignore)
	}
}

func TestDedupIgnoresSecondBatchFromSameBatcherEvenWithNewAttesters(t *testing.T) {
	cache := NewDedupCache()
	key := DutyKey{Slot: 12, CommitteeIndex: 3, DataRoot: "0xabc"}

	if got := cache.ObserveBatch(key, 20, []uint64{1, 2}); got != Accept {
		t.Fatalf("first ObserveBatch() = %s, want %s", got, Accept)
	}
	if got := cache.ObserveBatch(key, 20, []uint64{3, 4}); got != Ignore {
		t.Fatalf("second ObserveBatch() = %s, want %s", got, Ignore)
	}
}

func TestDedupIgnoresFullySeenBatch(t *testing.T) {
	cache := NewDedupCache()
	key := DutyKey{Slot: 12, CommitteeIndex: 3, DataRoot: "0xabc"}

	if got := cache.ObserveSingle(key, 1); got != Accept {
		t.Fatalf("ObserveSingle(attester 1) = %s, want %s", got, Accept)
	}
	if got := cache.ObserveSingle(key, 2); got != Accept {
		t.Fatalf("ObserveSingle(attester 2) = %s, want %s", got, Accept)
	}
	if got := cache.ObserveBatch(key, 30, []uint64{1, 2}); got != Ignore {
		t.Fatalf("ObserveBatch(fully seen) = %s, want %s", got, Ignore)
	}
}

func TestDedupIgnoresEmptyBatch(t *testing.T) {
	cache := NewDedupCache()
	key := DutyKey{Slot: 12, CommitteeIndex: 3, DataRoot: "0xabc"}

	if got := cache.ObserveBatch(key, 40, nil); got != Ignore {
		t.Fatalf("ObserveBatch(empty) = %s, want %s", got, Ignore)
	}
}

func TestDedupIsScopedByDutyKey(t *testing.T) {
	cache := NewDedupCache()
	keyA := DutyKey{Slot: 12, CommitteeIndex: 3, DataRoot: "0xabc"}
	keyB := DutyKey{Slot: 12, CommitteeIndex: 3, DataRoot: "0xdef"}

	if got := cache.ObserveSingle(keyA, 10); got != Accept {
		t.Fatalf("ObserveSingle(keyA) = %s, want %s", got, Accept)
	}
	if got := cache.ObserveSingle(keyB, 10); got != Accept {
		t.Fatalf("ObserveSingle(keyB) = %s, want %s", got, Accept)
	}
}

func TestDedupReservationRollbackAllowsRetry(t *testing.T) {
	cache := NewDedupCache()
	key := DutyKey{Slot: 12, CommitteeIndex: 3, DataRoot: "0xabc"}

	reservation := cache.ReserveBatch(key, 20, []uint64{1, 2})
	if reservation.Decision != Accept {
		t.Fatalf("ReserveBatch() = %s, want %s", reservation.Decision, Accept)
	}
	reservation.Rollback()

	if got := cache.ObserveBatch(key, 20, []uint64{1, 2}); got != Accept {
		t.Fatalf("ObserveBatch(after rollback) = %s, want %s", got, Accept)
	}
}

func TestDedupReservationRollbackPreservesPreviouslySeenAttesters(t *testing.T) {
	cache := NewDedupCache()
	key := DutyKey{Slot: 12, CommitteeIndex: 3, DataRoot: "0xabc"}

	if got := cache.ObserveSingle(key, 1); got != Accept {
		t.Fatalf("ObserveSingle(attester 1) = %s, want %s", got, Accept)
	}
	reservation := cache.ReserveBatch(key, 20, []uint64{1, 2})
	if reservation.Decision != Accept {
		t.Fatalf("ReserveBatch() = %s, want %s", reservation.Decision, Accept)
	}
	reservation.Rollback()

	if got := cache.ObserveSingle(key, 1); got != Ignore {
		t.Fatalf("ObserveSingle(previously seen attester) = %s, want %s", got, Ignore)
	}
	if got := cache.ObserveSingle(key, 2); got != Accept {
		t.Fatalf("ObserveSingle(rolled back attester) = %s, want %s", got, Accept)
	}
}

func TestDedupReservationRollbackPreservesLaterOverlappingReservation(t *testing.T) {
	cache := NewDedupCache()
	key := DutyKey{Slot: 12, CommitteeIndex: 3, DataRoot: "0xabc"}

	failed := cache.ReserveBatch(key, 20, []uint64{1, 2})
	if failed.Decision != Accept {
		t.Fatalf("first ReserveBatch() = %s, want %s", failed.Decision, Accept)
	}
	successful := cache.ReserveBatch(key, 21, []uint64{2, 3})
	if successful.Decision != Accept {
		t.Fatalf("second ReserveBatch() = %s, want %s", successful.Decision, Accept)
	}

	failed.Rollback()

	if got := cache.ObserveSingle(key, 2); got != Ignore {
		t.Fatalf("ObserveSingle(attester owned by later reservation) = %s, want %s", got, Ignore)
	}
	if got := cache.ObserveSingle(key, 1); got != Accept {
		t.Fatalf("ObserveSingle(attester owned only by rolled back reservation) = %s, want %s", got, Accept)
	}
}
