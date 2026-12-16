package main

import (
	"net/http"
	"testing"
	"time"

	"github.com/laedeli/download-gateway/internal/adapters"
)

// A paused job is still in its client: each poll publishes progress with the
// state paused, no speed and no time left, and no completed or failed event;
// it stays tracked, and a later state moves it on.
func TestPausedJobStaysTrackedAndMovesOn(t *testing.T) {
	fake := newFakeAdapter("usenet")
	tg := newTestGateway(t, adapters.NewRegistry(fake), openVerifier())
	rec := tg.call(t, http.MethodPost, "/api/v1/downloads", map[string]any{
		"client": "usenet", "source": "https://indexer.example/get/1", "title": "Show", "wanted_item_id": "w_1",
	}, "")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("add = %d %s", rec.Code, rec.Body)
	}
	id := decode[map[string]string](t, rec)["client_job_id"]

	view := func(state adapters.Status, native string, done int64) adapters.JobView {
		v := adapters.NewJobView()
		v.State, v.NativeState, v.Title = state, native, "Show"
		v.BytesDone, v.BytesTotal = done, 1000
		return v
	}

	// A paused job whose client still hands out a speed and a time left.
	held := view(adapters.StatusPaused, "PAUSED", 400)
	held.SpeedBps, held.EtaSec = 500, 30
	fake.set(id, held)
	for i := 1; i <= 3; i++ { // polled on, every time
		tg.pollAll(t.Context())
		if len(tg.pub.progress) != i {
			t.Fatalf("after poll %d: %d progress events, want %d", i, len(tg.pub.progress), i)
		}
	}
	p := tg.pub.progress[2]
	if p.State != "paused" || p.NativeState != "PAUSED" || p.SpeedBps != 0 || p.EtaSec != nil {
		t.Errorf("paused progress = state %q native %q speed %d eta %v", p.State, p.NativeState, p.SpeedBps, p.EtaSec)
	}
	if len(tg.pub.completed) != 0 || len(tg.pub.failed) != 0 {
		t.Fatalf("a paused job published completed %d / failed %d", len(tg.pub.completed), len(tg.pub.failed))
	}
	if !tg.hasJobs("usenet") {
		t.Fatal("a paused job is no longer tracked")
	}
	list := decode[[]jobDTO](t, tg.call(t, http.MethodGet, "/api/v1/downloads", nil, ""))
	if len(list) != 1 || list[0].State != "paused" || list[0].SpeedBps != 0 || list[0].EtaSec != nil {
		t.Errorf("list = %+v", list)
	}

	// Resumed.
	fake.set(id, view(adapters.StatusDownloading, "DOWNLOADING", 500))
	tg.pollAll(t.Context())
	if got := tg.pub.progress[len(tg.pub.progress)-1].State; got != "downloading" || !tg.hasJobs("usenet") {
		t.Fatalf("after resume: state %q tracked %v", got, tg.hasJobs("usenet"))
	}

	// Finished.
	done := view(adapters.StatusCompleted, "SUCCESS/ALL", 1000)
	done.Files = []string{"/d/x"}
	fake.set(id, done)
	tg.pollAll(t.Context())
	if len(tg.pub.completed) != 1 || tg.pub.completed[0].WantedItemID != "w_1" || len(tg.pub.failed) != 0 {
		t.Fatalf("completed %+v failed %+v", tg.pub.completed, tg.pub.failed)
	}
	if tg.hasJobs("usenet") {
		t.Fatal("a completed job is still tracked")
	}
}

// A paused job is not a vanished one: it is never given up on, however long it
// stays paused.
func TestPausedJobIsNeverLost(t *testing.T) {
	fake := newFakeAdapter("usenet")
	tg := newTestGateway(t, adapters.NewRegistry(fake), openVerifier())
	rec := tg.call(t, http.MethodPost, "/api/v1/downloads", map[string]any{"client": "usenet", "source": "https://indexer.example/get/2"}, "")
	id := decode[map[string]string](t, rec)["client_job_id"]
	v := adapters.NewJobView()
	v.State, v.NativeState = adapters.StatusPaused, "PAUSED"
	fake.set(id, v)

	for _, j := range tg.snapshot() { // it was unseen far past the grace window
		tg.mu.Lock()
		j.missingSince = time.Now().Add(-2 * lostAfter)
		tg.mu.Unlock()
	}
	tg.pollAll(t.Context())
	tg.pollAll(t.Context())
	if len(tg.pub.failed) != 0 || !tg.hasJobs("usenet") {
		t.Fatalf("a paused job was given up on: failed %+v", tg.pub.failed)
	}
}
