package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/unistack-org/storage/pkg/meta"
)

func putImportLock(t *testing.T, env *vacuumEnv, volume string, lock meta.ImportLock) {
	t.Helper()
	b, err := json.Marshal(lock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.ms.Put(context.Background(), meta.PrefixImportLocks, volume, b, -1); err != nil {
		t.Fatal(err)
	}
}

func getImportLock(t *testing.T, env *vacuumEnv, volume string) (meta.ImportLock, bool) {
	t.Helper()
	b, _, err := env.ms.Get(context.Background(), meta.PrefixImportLocks, volume)
	if err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			return meta.ImportLock{}, false
		}
		t.Fatal(err)
	}
	var lock meta.ImportLock
	if err := json.Unmarshal(b, &lock); err != nil {
		t.Fatal(err)
	}
	return lock, true
}

// TestAdminImportBodyRefusesFreshLock: a body import must leave a fresh
// ingest lock alone and answer 409 instead of overwriting the holder.
func TestAdminImportBodyRefusesFreshLock(t *testing.T) {
	env := startVacuumEnv(t)
	h := env.admin.srv.Handler
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := env.cl.CreateVolume(ctx, "img", 8<<20, 0, 3, 0, 64, "data"); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	holder := meta.ImportLock{JobID: "live-holder", Owner: "other-node", Heartbeat: now}
	putImportLock(t, env, "img", holder)

	payload := bytes.Repeat([]byte{0x5a}, 4096)
	req := httptest.NewRequest(http.MethodPut, "/v1/volumes/img/import", bytes.NewReader(payload))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("PUT import with fresh lock: %d, want 409 (%s)", rec.Code, rec.Body.String())
	}
	got, ok := getImportLock(t, env, "img")
	if !ok || got.JobID != holder.JobID || got.Owner != holder.Owner || got.Heartbeat != holder.Heartbeat {
		t.Fatalf("fresh lock was overwritten: got %+v, want %+v", got, holder)
	}
}

// TestAdminURLImportRefusesFreshLock: the async URL ingest answers 409
// when another job holds a fresh lock.
func TestAdminURLImportRefusesFreshLock(t *testing.T) {
	env := startVacuumEnv(t)
	h := env.admin.srv.Handler
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := env.cl.CreateVolume(ctx, "img", 8<<20, 0, 3, 0, 64, "data"); err != nil {
		t.Fatal(err)
	}
	payload := []byte("fresh lock payload")
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer src.Close()
	now := time.Now().Unix()
	holder := meta.ImportLock{JobID: "live-holder", Owner: "other-node", Heartbeat: now}
	putImportLock(t, env, "img", holder)

	code, resp := doAdminBody(t, h, http.MethodPost, "/v1/volumes/img/import",
		fmt.Sprintf(`{"url":%q}`, src.URL))
	if code != http.StatusConflict {
		t.Fatalf("POST import with fresh lock: %d %+v, want 409", code, resp)
	}
	got, ok := getImportLock(t, env, "img")
	if !ok || got.JobID != holder.JobID || got.Owner != holder.Owner || got.Heartbeat != holder.Heartbeat {
		t.Fatalf("fresh lock was overwritten: got %+v, want %+v", got, holder)
	}
}

// TestAdminImportBodyTakesOverStaleLock: a dead holder's stale lock is
// replaced and released once the body import completes.
func TestAdminImportBodyTakesOverStaleLock(t *testing.T) {
	env := startVacuumEnv(t)
	h := env.admin.srv.Handler
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := env.cl.CreateVolume(ctx, "img", 8<<20, 0, 3, 0, 64, "data"); err != nil {
		t.Fatal(err)
	}
	stale := meta.ImportLock{JobID: "dead-holder", Owner: "other-node", Heartbeat: time.Now().Unix() - meta.ImportStaleSeconds - 5}
	putImportLock(t, env, "img", stale)

	payload := bytes.Repeat([]byte{0x3c}, 4096)
	req := httptest.NewRequest(http.MethodPut, "/v1/volumes/img/import", bytes.NewReader(payload))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT import with stale lock: %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	if got, ok := getImportLock(t, env, "img"); ok {
		t.Fatalf("lock was not released after import: %+v", got)
	}
}
