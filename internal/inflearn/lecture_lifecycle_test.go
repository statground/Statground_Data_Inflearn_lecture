package inflearn

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func lectureCapture() ObservationInput {
	return ObservationInput{
		At: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC), Outcome: "observed",
		SpokenLanguage: "ja", Targets: []string{"ko", "en", "en-US", "ja"},
		Course: CourseFetchedData{
			CourseID: 42, Locale: "ko",
			OnlineInfo: map[string]any{"data": map[string]any{
				"id": 42, "title": "기초", "description": "설명", "status": "PUBLISH",
				"lastUpdatedAt": "2026-12-01T10:00:00Z",
				"paymentInfo":   map[string]any{"regularPrice": 100, "currency": "KRW"},
			}},
			MetaInfo: map[string]any{"data": map[string]any{}},
			Curriculum: map[string]any{"data": map[string]any{"curriculum": []any{
				map[string]any{"id": 1, "title": "시작", "units": []any{map[string]any{"id": 2, "title": "첫 수업"}}},
			}}},
		},
	}
}

func observeLecture(t *testing.T, in ObservationInput) Delta {
	t.Helper()
	delta, err := Observe(in)
	if err != nil {
		t.Fatal(err)
	}
	return delta
}

func unitSourceHash(in ObservationInput) uint64 {
	row := buildCourseRows(&in.Course, in.At).CurriculumUnit[0]
	return (displayCurriculumTranslationCandidate{
		CourseID: in.Course.CourseID, SourceLocale: in.Course.Locale,
		SectionID: asInt(row["section_id"]), SectionTitle: asString(row["section_title"]),
		UnitID: asInt(row["unit_id"]), UnitTitle: asString(row["unit_title"]),
	}).SourceHash()
}

func TestLectureRevisionAndTranslation(t *testing.T) {
	in := lectureCapture()
	base := observeLecture(t, in)
	if !slices.Equal(base.Changes, []string{"new"}) || !slices.Equal(base.TranslationMissing, []string{"en", "ja"}) ||
		base.State.SpokenLanguage != "ja" || base.State.Locale != "ko" {
		t.Fatal(base)
	}
	unit := unitSourceHash(in)
	for _, field := range []string{"title", "price", "currency", "spoken_language", "curriculum"} {
		t.Run(field, func(t *testing.T) {
			next := lectureCapture()
			next.At = in.At.Add(time.Hour)
			next.Previous = &base.State
			next.TranslationHashes = map[string]uint64{"en": base.State.DisplayHash}
			d := asMap(next.Course.OnlineInfo["data"])
			d["lastUpdatedAt"] = "2026-12-01T11:00:00Z"
			key := field
			switch field {
			case "title":
				d["title"] = "심화"
			case "price":
				asMap(d["paymentInfo"])["regularPrice"] = 90
				key = "paymentInfo"
			case "currency":
				asMap(d["paymentInfo"])["currency"] = "USD"
				key = "paymentInfo"
			case "spoken_language":
				next.SpokenLanguage = "fr"
			case "curriculum":
				section := asMap(asSlice(asMap(next.Course.Curriculum["data"])["curriculum"])[0])
				asMap(asSlice(section["units"])[0])["title"] = "바뀐 수업"
			}
			got := observeLecture(t, next)
			if !slices.Equal(got.Changes, []string{key}) || got.State.Revision == base.State.Revision ||
				got.State.FirstSeen != in.At || got.State.LastChanged != next.At || got.State.LastSeen != next.At ||
				got.State.SpokenLanguage != next.SpokenLanguage || got.State.SourceRef != "inflearn:42:ko" ||
				got.PriceChanged != (key == "paymentInfo") {
				t.Errorf("changes=%v price=%t revision changed=%t", got.Changes, got.PriceChanged, got.State.Revision != base.State.Revision)
			}
			var stale []string
			if field == "title" {
				stale = []string{"en"}
			}
			if !slices.Equal(got.TranslationStale, stale) || !slices.Equal(got.TranslationMissing, []string{"ja"}) ||
				(got.State.DisplayHash != base.State.DisplayHash) != (field == "title") ||
				(unitSourceHash(next) != unit) != (field == "curriculum") {
				t.Errorf("stale=%v missing=%v", got.TranslationStale, got.TranslationMissing)
			}
			next.Previous = &got.State
			next.TranslationHashes = map[string]uint64{"en": got.State.DisplayHash, "ja": got.State.DisplayHash}
			replay := observeLecture(t, next)
			if !reflect.DeepEqual(got.State, replay.State) || len(replay.Changes)+len(replay.TranslationMissing)+len(replay.TranslationStale) != 0 {
				t.Fatal("same capture with matching translations changed the candidate")
			}
			next.Course.Curriculum = nil
			if sparse := observeLecture(t, next); sparse.State.Revision != got.State.Revision {
				t.Fatal("missing curriculum erased prior evidence")
			}
		})
	}
}

func TestLectureWithdrawalOrder(t *testing.T) {
	for _, outcome := range []string{"restricted", "deleted"} {
		t.Run(outcome, func(t *testing.T) {
			in := lectureCapture()
			base := observeLecture(t, in)
			in.At = in.At.Add(time.Hour)
			in.Outcome = outcome
			in.Previous = &base.State
			in.Course = CourseFetchedData{CourseID: 42, Locale: "ko"}
			closed := observeLecture(t, in)
			if closed.State.Availability != outcome || closed.State.LastSeen != base.State.LastSeen ||
				!slices.Equal(closed.Changes, []string{outcome}) || len(closed.TranslationMissing)+len(closed.TranslationStale) != 0 {
				t.Fatal(closed)
			}
			for _, prior := range []*CourseObservation{&base.State, &closed.State} {
				for _, miss := range []string{"temporary", "search_missing"} {
					in.Outcome, in.Previous = miss, prior
					if r := observeLecture(t, in); !reflect.DeepEqual(r.State, *prior) || len(r.Changes) != 0 {
						t.Fatalf("%s changed %s", miss, prior.Availability)
					}
				}
			}
			for _, tc := range []struct {
				name, status, updated string
				lag                   time.Duration
			}{
				{"older_capture", "PUBLISH", "2026-12-01T09:00:00Z", -time.Minute},
				{"same_time", "PUBLISH", "2026-12-01T12:30:00Z", 0},
				{"late_revision", "PUBLISH", "2026-12-01T09:00:00Z", time.Hour},
				{"before_withdrawal", "PUBLISH", "2026-12-01T12:45:00Z", time.Hour},
				{"replayed_revision", "PUBLISH", "2026-12-01T10:00:00Z", time.Hour},
				{"unknown_revision", "PUBLISH", "", time.Hour},
				{"future_revision", "PUBLISH", "2026-12-01T14:00:01Z", time.Hour},
				{"still_hidden", "HIDE", "2026-12-01T13:30:00Z", time.Hour},
				{"missing_status", "", "2026-12-01T13:30:00Z", time.Hour},
			} {
				t.Run(tc.name, func(t *testing.T) {
					old := lectureCapture()
					old.At, old.Previous = in.At.Add(tc.lag), &closed.State
					d := asMap(old.Course.OnlineInfo["data"])
					d["status"], d["lastUpdatedAt"] = tc.status, tc.updated
					if r, err := Observe(old); err == nil && (r.State.Availability == "observed" || slices.Contains(r.Changes, "restored") ||
						len(r.TranslationMissing)+len(r.TranslationStale) != 0) {
						t.Fatalf("withdrawal reopened by %s", tc.name)
					}
				})
			}
			fresh := lectureCapture()
			fresh.At, fresh.Previous = in.At.Add(time.Hour), &closed.State
			asMap(fresh.Course.OnlineInfo["data"])["lastUpdatedAt"] = "2026-12-01T13:30:00Z"
			restored := observeLecture(t, fresh)
			if restored.State.Availability != "observed" || !slices.Equal(restored.Changes, []string{"restored"}) ||
				restored.State.LastChanged != fresh.At || restored.State.FirstSeen != base.State.FirstSeen {
				t.Fatal(restored)
			}
			stale := lectureCapture()
			stale.At, stale.Previous = fresh.At.Add(time.Hour), &restored.State
			asMap(stale.Course.OnlineInfo["data"])["title"] = "과거"
			if _, err := Observe(stale); err == nil {
				t.Error("late provider revision replaced the newer title")
			}
		})
	}
}

func TestLectureSparseTitleCannotReuseTranslation(t *testing.T) {
	in := lectureCapture()
	base := observeLecture(t, in)
	in.At, in.Previous = in.At.Add(time.Hour), &base.State
	in.TranslationHashes = map[string]uint64{"en": base.State.DisplayHash}
	d := asMap(in.Course.OnlineInfo["data"])
	d["title"] = "심화"
	delete(d, "description")
	if _, err := Observe(in); err == nil {
		t.Fatal("partial title change reused an old display hash")
	}
}

// The five views below are synthetic inputs to a collector contract test.
// Reader receipts alone do not contain per-course search or cache entries.
func TestLectureCandidateWithdrawal(t *testing.T) {
	in := lectureCapture()
	base := observeLecture(t, in)
	original := buildCourseRows(&in.Course, in.At).CourseDim[0]
	in.At, in.Previous = in.At.Add(time.Hour), &base.State
	d := asMap(in.Course.OnlineInfo["data"])
	d["title"], d["lastUpdatedAt"] = "심화", "2026-12-01T12:30:00Z"
	in.TranslationHashes = map[string]uint64{"en": base.State.DisplayHash}
	changed := observeLecture(t, in)
	if !slices.Contains(changed.TranslationStale, "en") {
		t.Fatal("old English title remains eligible")
	}
	in.Previous = &changed.State
	in.TranslationHashes["en"] = changed.State.DisplayHash
	ready := observeLecture(t, in)
	if len(ready.TranslationStale) != 0 || ready.State.SpokenLanguage != "ja" {
		t.Fatal("replacement translation rejected or language changed")
	}

	type candidate struct {
		ref, target, revision string
		hash                  uint64
	}
	current := candidate{ready.State.SourceRef, "en", ready.State.Revision, ready.State.DisplayHash}
	before := candidate{base.State.SourceRef, "en", base.State.Revision, base.State.DisplayHash}
	views := []string{"list", "detail", "search", "sitemap", "cache"}
	for _, status := range []string{"HIDE", "DELETED"} {
		in.At = in.At.Add(time.Hour)
		d["status"] = status
		closed := observeLecture(t, in)
		rows := buildCourseRows(&in.Course, in.At)
		// A late PUBLISH in the same batch cannot supersede a newer restriction.
		events, err := sourceAuthorityEventsFromCourseRows(append(rows.CourseDim, original))
		if err != nil || len(events) != 1 || !events[0].restrictive() || events[0].Status != status ||
			closed.State.Availability == "observed" || len(closed.TranslationStale)+len(closed.TranslationMissing) != 0 {
			t.Fatalf("authority=%v observation=%s err=%v", events, closed.State.Availability, err)
		}
		for _, view := range views {
			t.Run(status+"/"+view, func(t *testing.T) {
				visible := map[string]candidate{}
				for _, name := range views {
					visible[name] = current
				}
				consistent := func() bool {
					for _, name := range views {
						if visible[name] != current {
							return false
						}
					}
					return true
				}
				if !consistent() {
					t.Fatal("current candidates disagree")
				}
				visible[view] = before
				if consistent() {
					t.Fatal("old revision undetected")
				}
				// Leave only the stale alias. Map its presence to a simulated
				// admission leak on one replica, then remove it and check again.
				for _, name := range views {
					if name != view {
						delete(visible, name)
					}
				}
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					query, _ := clickHouseTestRequest(r)
					if strings.Count(query, "(42,'ko')") != 3 || !strings.HasPrefix(query, "SELECT ") {
						t.Errorf("expected all three catalogs scoped to the original locale")
					}
					counts := sourceAuthorityAdmissionRows(0)
					for _, c := range visible {
						if c.ref == closed.State.SourceRef {
							counts[2]["admitted_rows"] = 1
						}
					}
					writeCHRows(w, counts)
				}))
				defer server.Close()
				svc := testClickHouseService(t, server)
				check := func() error {
					return svc.requireSourceAuthorityAdmissionClosed(context.Background(), publicationTopology(), events)
				}
				if err := check(); err == nil || !strings.Contains(err.Error(), "withdrawal_still_admitted") {
					t.Fatalf("stale alias accepted: %v", err)
				}
				delete(visible, view)
				if err := check(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// This path bypasses Observe: take the actual course_dim row to the writer gate.
func TestLectureWriterRecoveryRequiresNewerSource(t *testing.T) {
	in := lectureCapture()
	closedAt := in.At.Add(time.Hour)
	closedRow := map[string]any{"course_id": 42, "locale": "ko", "status": "HIDE", "fetched_at": FormatCHTime(closedAt)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query, _ := clickHouseTestRequest(r)
		if !strings.HasPrefix(query, "SELECT ") || !strings.Contains(query, "v_inflearn_public_catalog_source_authority_latest_local") {
			t.Error("expected only a latest-authority read")
		}
		writeCHRows(w, []map[string]any{{
			"course_id": 42, "locale": "ko", "status": "HIDE", "source_fetched_ms": closedAt.UnixMilli(),
			"authority_revision": 7, "operation_uuid": testActivationUUID,
		}})
	}))
	defer server.Close()
	svc := testClickHouseService(t, server)
	for _, tc := range []struct {
		name, updated string
		allow         bool
	}{
		{"late_old", "2026-12-01T10:00:00Z", false},
		{"missing_revision", "", false},
		{"same_revision", "2026-12-01T13:00:00Z", false},
		{"new_revision", "2026-12-01T13:01:00Z", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			asMap(in.Course.OnlineInfo["data"])["lastUpdatedAt"] = tc.updated
			row := buildCourseRows(&in.Course, closedAt.Add(time.Hour)).CourseDim[0]
			events, err := sourceAuthorityEventsFromCourseRows([]map[string]any{row})
			if err != nil {
				t.Fatal(err)
			}
			pending, _, err := svc.pendingSourceAuthorityEvents(context.Background(), events)
			if tc.allow {
				if err != nil || len(pending) != 1 || pending[0].restrictive() {
					t.Fatalf("recovery blocked: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "stale_restoration") || len(pending) != 0 {
				t.Errorf("unproven recovery at writer preflight: pending=%d err=%v", len(pending), err)
			}
			for _, rows := range [][]map[string]any{{closedRow, row}, {row, closedRow}} {
				selected, err := sourceAuthorityEventsFromCourseRows(rows)
				if err != nil || len(selected) != 1 || selected[0].restrictive() == tc.allow {
					t.Errorf("order-dependent or stale batch decision: %v %v", selected, err)
				}
			}
		})
	}
}

func TestLectureCloseDominatesStaleListingAndRejectsFutureRecovery(t *testing.T) {
	for _, status := range []string{"HIDE", "DELETED"} {
		t.Run(status, func(t *testing.T) {
			original := lectureCapture()
			asMap(original.Course.OnlineInfo["data"])["lastUpdatedAt"] = "2026-12-01T11:30:00Z"
			initial := observeLecture(t, original)
			hide := lectureCapture()
			hide.At, hide.Previous = original.At.Add(time.Hour), &initial.State
			row := asMap(hide.Course.OnlineInfo["data"])
			row["lastUpdatedAt"], row["status"] = "2026-12-01T10:00:00Z", status
			closed := observeLecture(t, hide)
			if closed.State.Availability == "observed" || !closed.State.LastWithdrawal.Equal(hide.At) || !closed.State.SourceUpdatedAt.Equal(initial.State.SourceUpdatedAt) {
				t.Fatal("restrictive observation or high-water mark lost")
			}
			fresh := lectureCapture()
			fresh.At, fresh.Previous = hide.At.Add(time.Hour), &closed.State
			asMap(fresh.Course.OnlineInfo["data"])["lastUpdatedAt"] = "2026-12-01T14:00:01Z"
			if _, err := Observe(fresh); err == nil {
				t.Fatal("future correction reopened listing")
			}
		})
	}
}

// Go through the course_dim projection, not the retained-observation reader.
// A first batch can include a withdrawal before any previous event is on disk.
func TestLectureMixedBatchWithdrawal(t *testing.T) {
	in := lectureCapture()
	stop := in.At.Add(time.Hour)
	capture := stop.Add(time.Hour)
	record := func(status string, fetched time.Time, updated string) map[string]any {
		d := asMap(in.Course.OnlineInfo["data"])
		d["status"], d["lastUpdatedAt"] = status, updated
		return buildCourseRows(&in.Course, fetched).CourseDim[0]
	}
	for _, status := range []string{"HIDE", "DELETED"} {
		closed := record(status, stop, "")
		for _, tc := range []struct {
			name, updated, duplicate string
			reopen                   bool
		}{
			{"absent", "", "", false},
			{"older", "2026-12-01T12:59:59Z", "", false},
			{"equal", "2026-12-01T13:00:00Z", "", false},
			{"future", "2026-12-01T14:00:00.001Z", "", false},
			{"newer", "2026-12-01T13:01:00Z", "", true},
			{"at_capture", "2026-12-01T14:00:00Z", "", true},
			{"repeat", "2026-12-01T13:01:00Z", "2026-12-01T13:01:00Z", true},
			{"conflict", "2026-12-01T13:01:00Z", "2026-12-01T13:02:00Z", false},
			{"conflict_old", "2026-12-01T12:50:00Z", "2026-12-01T13:02:00Z", false},
			{"conflict_missing", "", "2026-12-01T13:02:00Z", false},
			{"conflict_future", "2026-12-01T14:01:00Z", "2026-12-01T13:02:00Z", false},
		} {
			t.Run(status+"_"+tc.name, func(t *testing.T) {
				published := record("PUBLISH", capture, tc.updated)
				batches := [][]map[string]any{{closed, published}, {published, closed}}
				if tc.duplicate != "" {
					other := record("PUBLISH", capture, tc.duplicate)
					batches = [][]map[string]any{
						{closed, published, other}, {closed, other, published},
						{published, closed, other}, {other, closed, published},
						{published, other, closed}, {other, published, closed},
					}
				}
				for index, batch := range batches {
					events, err := sourceAuthorityEventsFromCourseRows(batch)
					if err != nil || len(events) != 1 {
						t.Fatalf("permutation %d: %v, got %d events", index, err, len(events))
					}
					got := events[0]
					if tc.reopen {
						if got.restrictive() || !got.SourceFetched.Equal(capture) || !got.SourceUpdated.After(stop) || got.SourceUpdated.After(capture) {
							t.Errorf("permutation %d: valid provider correction lost", index)
						}
					} else if got.Status != status || !got.SourceFetched.Equal(stop) {
						t.Errorf("permutation %d: unproven restoration replaced withdrawal", index)
					}
				}
			})
		}
	}
}
