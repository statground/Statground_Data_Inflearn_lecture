package inflearn

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func warehouseTestSnapshot(t *testing.T, id int, key string, body map[string]any) string {
	t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	row, err := json.Marshal(map[string]any{
		"course_id": id, "locale": "ko", "source_url": "https://www.inflearn.com/course/test-lecture",
		"fetched_at": "2026-12-06 05:22:00.000", "query_key": key, "status_code": "OK",
		"payload_json": string(payload), "payload_hash": H64(string(payload)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(row) + "\n"
}

func TestReplayWarehouseL0UsesCollectorNormalization(t *testing.T) {
	online := map[string]any{"data": map[string]any{
		"title": "R 데이터 분석", "status": "PUBLISH", "slug": "r-analysis",
		"studentCount": json.Number("17"),
		"paymentInfo":  map[string]any{"krwRegularPrice": json.Number("16000"), "krwPaymentPrice": json.Number("12000")},
	}}
	meta := map[string]any{"data": map[string]any{"keywords": "R 데이터 분석", "skillSlugs": []any{"r"}}}
	source := warehouseTestSnapshot(t, 1, `["/client/api/v1/course/1/online/info",{"lang":"ko"}]`, online) +
		warehouseTestSnapshot(t, 1, "/client/api/v1/course/1/meta", meta)
	result, err := ReplayWarehouseSnapshots(strings.NewReader(source))
	if err != nil {
		t.Fatal(err)
	}
	stamp, _ := ParseDT64("2026-12-06 05:22:00.000")
	want := buildCourseRows(&CourseFetchedData{CourseID: 1, Locale: "ko", OnlineInfo: online, MetaInfo: meta}, stamp)
	for _, table := range [][]map[string]any{want.CourseDim, want.MetricFact, want.PriceFact} {
		for _, row := range table {
			row["ingested_at"] = FormatCHTime(stamp)
		}
	}
	if !reflect.DeepEqual(result.Rows, want) || len(result.Quarantined) != 0 {
		t.Fatalf("replay changed parser semantics: %#v", result)
	}
	// A valid JSON edit which changes the retained payload must fail its digest.
	altered := bytes.ReplaceAll([]byte(source), []byte("12000"), []byte("13000"))
	if _, err := ReplayWarehouseSnapshots(bytes.NewReader(altered)); err == nil {
		t.Fatal("changed raw payload was accepted")
	}
}

func TestReplayWarehouseQuarantinesIncompleteAndConflictingVersions(t *testing.T) {
	status := map[string]any{"data": map[string]any{"status": "PUBLISH", "title": "영어 회화"}}
	other := map[string]any{"data": map[string]any{"status": "UNPUBLISH", "title": "영어 회화"}}
	source := warehouseTestSnapshot(t, 1, "/client/api/v1/course/1/online/info", status) +
		warehouseTestSnapshot(t, 2, "/client/api/v1/course/2/online/info", status) +
		warehouseTestSnapshot(t, 2, "/client/api/v1/course/2/online/info", other)
	source += strings.Replace(warehouseTestSnapshot(t, 3, "/client/api/v1/course/3/online/info", status),
		"www.inflearn.com/course/", "www.inflearn.com/ja/course/", 1)
	result, err := ReplayWarehouseSnapshots(strings.NewReader(source))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows.CourseDim) != 0 || len(result.Quarantined) != 3 ||
		result.Quarantined[0].Reason != "incomplete_online_or_meta" ||
		result.Quarantined[1].Reason != "conflicting_component" ||
		result.Quarantined[2].Reason != "source_identity_mismatch" {
		t.Fatalf("unexpected quarantine: %#v", result)
	}
}
