package adapters

import "testing"

// A paused job is held by its owner: no speed, no time left.
func assertHeld(t *testing.T, name string, v JobView) {
	t.Helper()
	if v.SpeedBps != 0 || v.EtaSec != -1 {
		t.Errorf("%s: paused speed/eta = %d/%d, want 0/-1", name, v.SpeedBps, v.EtaSec)
	}
}

// The usenet client's whole queue fold. Only its own PAUSED is paused; a client
// that is paused as a whole leaves its groups at what they say themselves.
func TestNZBGetFoldWithPaused(t *testing.T) {
	for _, tc := range []struct {
		status string
		want   Status
	}{
		{"QUEUED", StatusQueued},
		{"PAUSED", StatusPaused},
		{"FETCHING", StatusDownloading},
		{"DOWNLOADING", StatusDownloading},
		{"PP_QUEUED", StatusDownloading},
		{"LOADING_PARS", StatusDownloading},
		{"VERIFYING_SOURCES", StatusDownloading},
		{"REPAIRING", StatusDownloading},
		{"VERIFYING_REPAIRED", StatusDownloading},
		{"RENAMING", StatusDownloading},
		{"UNPACKING", StatusDownloading},
		{"MOVING", StatusDownloading},
		{"EXECUTING_SCRIPT", StatusDownloading},
		{"PP_FINISHED", StatusDownloading},
	} {
		v := foldNZBGroup(nzbGroup{NZBID: 1, NZBName: "x", Status: tc.status, DownloadRate: 900})
		if v.State != tc.want {
			t.Errorf("queue %q folded to %q, want %q", tc.status, v.State, tc.want)
		}
		if v.NativeState != tc.status {
			t.Errorf("queue %q kept native %q", tc.status, v.NativeState)
		}
		if tc.want == StatusPaused {
			assertHeld(t, tc.status, v)
		}
	}
	// History is finished or failed, never paused.
	for st, want := range map[string]Status{
		"SUCCESS/ALL": StatusCompleted, "SUCCESS/HEALTH": StatusCompleted,
		"FAILURE/HEALTH": StatusFailed, "WARNING/DAMAGED": StatusFailed, "DELETED/MANUAL": StatusFailed,
		"PAUSED": StatusFailed,
	} {
		if v := foldNZBHistory(nzbHistory{Status: st}); v.State != want {
			t.Errorf("history %q folded to %q, want %q", st, v.State, want)
		}
	}
}

// The torrent client's whole fold. A paused or stopped download that is not
// finished is paused; a paused or stopped upload after the download finished is
// completed, whatever its progress field says.
func TestQBittorrentFoldWithPaused(t *testing.T) {
	for _, tc := range []struct {
		state    string
		progress float64
		want     Status
	}{
		{"pausedDL", 0.4, StatusPaused},
		{"stoppedDL", 0.4, StatusPaused},
		{"pausedDL", 0, StatusPaused},
		{"pausedUP", 1, StatusCompleted},
		{"stoppedUP", 1, StatusCompleted},
		{"pausedUP", 0.999, StatusCompleted},
		{"stoppedUP", 0.999, StatusCompleted},
		{"pausedDL", 1, StatusCompleted},
		{"stoppedDL", 1, StatusCompleted},
		{"uploading", 1, StatusCompleted},
		{"stalledUP", 1, StatusCompleted},
		{"queuedUP", 1, StatusCompleted},
		{"checkingUP", 1, StatusCompleted},
		{"forcedUP", 1, StatusCompleted},
		{"downloading", 0.4, StatusDownloading},
		{"stalledDL", 0.4, StatusDownloading},
		{"forcedDL", 0.4, StatusDownloading},
		{"queuedDL", 0.4, StatusDownloading},
		{"checkingDL", 0.4, StatusDownloading},
		{"metaDL", 0, StatusDownloading},
		{"forcedMetaDL", 0, StatusDownloading},
		{"allocating", 0, StatusDownloading},
		{"checkingResumeData", 0.4, StatusDownloading},
		{"moving", 0.4, StatusDownloading},
		{"error", 0.4, StatusFailed},
		{"missingFiles", 0.4, StatusFailed},
	} {
		v := foldQB(qbTorrent{State: tc.state, Progress: tc.progress, DlSpeed: 700, Eta: 50, ContentPath: "/x/a"})
		if v.State != tc.want {
			t.Errorf("%s at %v folded to %q, want %q", tc.state, tc.progress, v.State, tc.want)
		}
		if v.NativeState != tc.state {
			t.Errorf("%s kept native %q", tc.state, v.NativeState)
		}
		if tc.want == StatusPaused {
			assertHeld(t, tc.state, v)
		}
		if tc.want == StatusCompleted && len(v.Files) != 1 {
			t.Errorf("%s completed without its files: %v", tc.state, v.Files)
		}
	}
}

// A paused torrent is still in its client, so a restart adopts it again; a
// finished one that is paused or stopped is not replayed.
func TestQBittorrentAdoptsPausedNotFinished(t *testing.T) {
	for state, progress := range map[string]float64{"pausedDL": 0.3, "stoppedDL": 0.3} {
		if v := foldQB(qbTorrent{State: state, Progress: progress}); v.State == StatusCompleted || v.State == StatusFailed {
			t.Errorf("%s would be skipped by adoption as %q", state, v.State)
		}
	}
}

func odlLink(state string) odlDownloadView { return odlDownloadView{Name: "f", State: state} }

// The download manager's package fold: paused only when every link still to do
// is PAUSED and none failed; the rest keeps its fold.
func TestODownloaderFoldWithPaused(t *testing.T) {
	for _, tc := range []struct {
		name  string
		links []string
		want  Status
	}{
		{"all paused", []string{"PAUSED", "PAUSED"}, StatusPaused},
		{"one paused", []string{"PAUSED"}, StatusPaused},
		{"paused and finished", []string{"FINISHED", "PAUSED"}, StatusPaused},
		{"paused and running", []string{"PAUSED", "RUNNING"}, StatusDownloading},
		{"paused and queued", []string{"PAUSED", "QUEUED"}, StatusDownloading},
		{"paused and failed", []string{"PAUSED", "FAILED"}, StatusDownloading},
		{"all finished", []string{"FINISHED", "FINISHED"}, StatusCompleted},
		{"failed", []string{"FAILED", "FINISHED"}, StatusFailed},
		{"cancelled", []string{"CANCELLED"}, StatusFailed},
		{"running", []string{"RUNNING"}, StatusDownloading},
		{"waiting", []string{"WAITING_FOR_CHALLENGE"}, StatusDownloading},
		{"queued", []string{"QUEUED"}, StatusQueued},
		{"finished and queued", []string{"FINISHED", "QUEUED"}, StatusDownloading},
	} {
		var links []odlDownloadView
		for _, s := range tc.links {
			l := odlLink(s)
			l.SpeedBytesPerSecond = 100
			links = append(links, l)
		}
		v := foldODL(links)
		if v.State != tc.want {
			t.Errorf("%s folded to %q, want %q", tc.name, v.State, tc.want)
		}
		if tc.want == StatusPaused {
			assertHeld(t, tc.name, v)
		}
	}
	if v := foldODL(nil); v.State != StatusQueued || v.NativeState != NotFoundState {
		t.Errorf("an empty package = %q/%q, want the not-found queued fold", v.State, v.NativeState)
	}
}

// The stub has no notion of a paused job and keeps its fold.
func TestJDownloaderKeepsItsFold(t *testing.T) {
	v, _ := (&JDownloader{}).Describe(t.Context(), "x")
	if v.State != StatusQueued {
		t.Errorf("stub folded to %q, want queued", v.State)
	}
}
