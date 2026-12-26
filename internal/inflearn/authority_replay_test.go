package inflearn

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAuthorityWriterToReader(t *testing.T) {
	for _, closed := range []string{"HIDE", "DELETED"} {
		for _, mode := range []string{"missing", "old", "same", "new", "missing_history", "restored_replay", "fence_change", "lost_response", "retry_withdrawn", "failed_read"} {
			t.Run(closed+"_"+mode, func(t *testing.T) {
				in := lectureCapture()
				stop := in.At.Add(time.Hour)
				in.At = stop.Add(time.Hour)
				stamp := map[string]string{"missing": "", "old": "2026-12-01T10:00:00Z", "same": "2026-12-01T13:00:00Z", "restored_replay": "2026-12-01T10:00:00Z"}[mode]
				if stamp == "" && mode != "missing" {
					stamp = "2026-12-01T13:30:00Z"
				}
				asMap(in.Course.OnlineInfo["data"])["lastUpdatedAt"] = stamp
				rows := buildCourseRows(&in.Course, in.At)
				state := map[string]any{"course_id": 42, "locale": "ko", "operation_uuid": testActivationUUID, "authority_revision": 1, "source_fetched_ms": stop.UnixMilli(), "status": closed, "withdrawal_ms": stop.UnixMilli()}
				if mode == "restored_replay" || mode == "missing_history" {
					state["status"] = "PUBLISH"
					state["source_fetched_ms"] = stop.Add(45 * time.Minute).UnixMilli()
				}
				op := ""
				writes, dim, latest := 0, 0, 0
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					q, b := clickHouseTestRequest(r)
					switch {
					case strings.Contains(q, "FROM system.clusters"):
						writeCHRows(w, publicationTopologyRows())
					case strings.Contains(q, "source_authority_latest_local"):
						latest++
						if mode == "failed_read" {
							w.WriteHeader(503)
							return
						}
						if mode == "fence_change" && op != "" {
							state["source_fetched_ms"] = in.At.Add(time.Minute).UnixMilli()
						}
						if mode == "missing_history" || !strings.Contains(q, "last_closed_ms") {
							delete(state, "withdrawal_ms")
						}
						writeCHRows(w, []map[string]any{state})
					case strings.Contains(q, "source_authority_fence_current_local"):
						if op == "" {
							writeCHRows(w, sourceAuthorityRevisionRows(1, testActivationUUID))
						} else {
							writeCHRows(w, sourceAuthorityRevisionRows(2, op))
						}
					case strings.Contains(q, "SELECT toUnixTimestamp64Milli(now64"):
						writeCHRows(w, []map[string]any{{"server_time_ms": in.At.Add(time.Minute).UnixMilli()}})
					case strings.HasPrefix(q, "INSERT INTO "+sourceAuthorityFenceTable):
						var x map[string]any
						if json.Unmarshal([]byte(b), &x) != nil {
							t.Error("invalid fence")
						}
						op = asString(x["operation_uuid"])
					case strings.Contains(q, "source_authority_fence_local"):
						writeCHRows(w, sourceAuthorityFenceReadbackRows(4))
					case strings.HasPrefix(q, "INSERT INTO "+sourceAuthorityEventTable):
						writes++
						if mode == "retry_withdrawn" {
							state["source_fetched_ms"] = in.At.Add(time.Minute).UnixMilli()
							w.WriteHeader(200)
							return
						}
						if json.Unmarshal([]byte(b), &state) != nil {
							t.Error("invalid event")
						}
						state["source_fetched_ms"] = mustParseTestTime(t, asString(state["source_fetched_at"])).UnixMilli()
						if mode == "lost_response" {
							w.WriteHeader(503)
						}
					case strings.Contains(q, "source_authority_local"):
						if mode == "retry_withdrawn" {
							writeCHRows(w, nil)
						} else {
							writeCHRows(w, sourceAuthorityEventReadbackRows(1))
						}
					case strings.HasPrefix(q, "INSERT INTO") && strings.Contains(q, "inflearn_course_"):
						if asString(state["status"]) != "PUBLISH" || latest < 3 {
							t.Error("course before authority readback")
						}
						if strings.Contains(q, "inflearn_course_dim") {
							dim++
						}
					default:
						t.Errorf("unexpected statement %.65s", q)
						w.WriteHeader(400)
					}
				}))
				defer server.Close()
				svc := testClickHouseService(t, server)
				svc.Cfg.PublicationV2Enabled = true
				svc.Cfg.PublicationCHUser = "fixture"
				svc.Cfg.PublicationCHPassword = t.Name()
				svc.Cfg.PublicationWriterID = "fixture"
				svc.Cfg.CHServiceDatabase = "mock"
				svc.Cfg.CHDirectOutboxFallback = false
				ctx := context.Background()
				err := svc.InsertCourseRowsClickHouse(ctx, rows)
				valid := mode == "new" || mode == "lost_response"
				if valid {
					if err != nil || writes != 1 || dim != 1 {
						t.Fatalf("publish %v events=%d dim=%d", err, writes, dim)
					}
					events, e := sourceAuthorityEventsFromCourseRows(rows.CourseDim)
					if e != nil {
						t.Fatal(e)
					}
					got, e := svc.readLatestSourceAuthorityEvents(ctx, events)
					if e != nil || asString(got["42\x00ko"]["status"]) != "PUBLISH" || asInt64(got["42\x00ko"]["source_fetched_ms"]) != in.At.UnixMilli() {
						t.Fatal("reader did not see exact publication")
					}
				} else {
					want := 0
					if mode == "retry_withdrawn" {
						want = 1
						if latest < 3 {
							t.Fatal("no authoritative retry check")
						}
					}
					if err == nil || dim != 0 || writes != want {
						t.Fatalf("unsafe retry error=%v events=%d dim=%d", err, writes, dim)
					}
				}
			})
		}
	}
}
