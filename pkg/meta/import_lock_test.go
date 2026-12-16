package meta

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func putImportLock(t *testing.T, s Store, volume string, lock ImportLock) {
	t.Helper()
	b, err := json.Marshal(lock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(context.Background(), PrefixImportLocks, volume, b, -1); err != nil {
		t.Fatal(err)
	}
}

func storedImportLock(t *testing.T, s Store, volume string) (ImportLock, bool) {
	t.Helper()
	b, _, err := s.Get(context.Background(), PrefixImportLocks, volume)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return ImportLock{}, false
		}
		t.Fatal(err)
	}
	var lock ImportLock
	if err := json.Unmarshal(b, &lock); err != nil {
		t.Fatal(err)
	}
	return lock, true
}

func TestAcquireImportLockRefusesFreshHolder(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	now := int64(1000)
	holder := ImportLock{JobID: "holder", Owner: "node-a", Heartbeat: now - 10}
	putImportLock(t, s, "v1", holder)

	want := ImportLock{JobID: "new", Owner: "node-b", Heartbeat: now}
	acquired, cur, err := AcquireImportLock(ctx, s, "v1", want, now, ImportStaleSeconds)
	if err != nil {
		t.Fatal(err)
	}
	if acquired {
		t.Fatal("AcquireImportLock took a fresh lock")
	}
	if cur != holder {
		t.Fatalf("cur = %+v, want %+v", cur, holder)
	}
	if got, ok := storedImportLock(t, s, "v1"); !ok || got != holder {
		t.Fatalf("stored lock = %+v (ok=%v), want %+v", got, ok, holder)
	}
}

func TestAcquireImportLockTakesOverStaleHolder(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	now := int64(1000)
	stale := ImportLock{JobID: "dead", Owner: "node-a", Heartbeat: now - ImportStaleSeconds}
	putImportLock(t, s, "v1", stale)

	want := ImportLock{JobID: "new", Owner: "node-b", Heartbeat: now}
	acquired, cur, err := AcquireImportLock(ctx, s, "v1", want, now, ImportStaleSeconds)
	if err != nil {
		t.Fatal(err)
	}
	if !acquired || cur != want {
		t.Fatalf("AcquireImportLock = (%v, %+v), want (true, %+v)", acquired, cur, want)
	}
	if got, ok := storedImportLock(t, s, "v1"); !ok || got != want {
		t.Fatalf("stored lock = %+v (ok=%v), want %+v", got, ok, want)
	}
}

func TestAcquireImportLockCreatesMissingLock(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	want := ImportLock{JobID: "new", Owner: "node-b", Heartbeat: 1000}
	acquired, cur, err := AcquireImportLock(ctx, s, "v1", want, 1000, ImportStaleSeconds)
	if err != nil {
		t.Fatal(err)
	}
	if !acquired || cur != want {
		t.Fatalf("AcquireImportLock = (%v, %+v), want (true, %+v)", acquired, cur, want)
	}
}

func TestTakeoverImportLockHonorsStaleness(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	now := int64(1000)
	holder := ImportLock{JobID: "holder", Owner: "node-a", Heartbeat: now - 10}
	putImportLock(t, s, "v1", holder)
	want := ImportLock{JobID: "new", Owner: "node-b", Heartbeat: now}

	acquired, cur, err := TakeoverImportLock(ctx, s, "v1", want, now, ImportStaleSeconds)
	if err != nil {
		t.Fatal(err)
	}
	if acquired || cur != holder {
		t.Fatalf("TakeoverImportLock fresh = (%v, %+v), want (false, %+v)", acquired, cur, holder)
	}

	acquired, cur, err = TakeoverImportLock(ctx, s, "v1", want, now+ImportStaleSeconds, ImportStaleSeconds)
	if err != nil {
		t.Fatal(err)
	}
	if !acquired || cur != want {
		t.Fatalf("TakeoverImportLock stale = (%v, %+v), want (true, %+v)", acquired, cur, want)
	}

	if err := ReleaseImportLock(ctx, s, "v1", "new"); err != nil {
		t.Fatal(err)
	}
	acquired, _, err = TakeoverImportLock(ctx, s, "v1", want, now, ImportStaleSeconds)
	if err != nil || !acquired {
		t.Fatalf("TakeoverImportLock missing = (%v, %v), want (true, nil)", acquired, err)
	}
}
