package inflearn

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Warehouse replay consumes retained L0 JSONEachRow. It has no HTTP,
// ClickHouse or checkpoint side effects.
const warehouseReplayMaxBytes = 128 << 20

type warehouseSnapshot struct {
	CourseID    int             `json:"course_id"`
	Locale      string          `json:"locale"`
	SourceURL   string          `json:"source_url"`
	FetchedAt   string          `json:"fetched_at"`
	IngestedAt  string          `json:"ingested_at"`
	QueryKey    string          `json:"query_key"`
	StatusCode  string          `json:"status_code"`
	PayloadJSON string          `json:"payload_json"`
	PayloadHash json.RawMessage `json:"payload_hash"`
}

type replayKey struct {
	id                int
	locale, sourceURL string
	fetched           time.Time
}

type ReplayWarehouseResult struct {
	Rows        CourseRows
	Quarantined []ReplayWarehouseRejection
}

type ReplayWarehouseRejection struct {
	CourseID  int    `json:"course_id"`
	Locale    string `json:"locale"`
	FetchedAt string `json:"fetched_at"`
	Reason    string `json:"reason"`
}

func ReplayWarehouseSnapshots(input io.Reader) (ReplayWarehouseResult, error) {
	capped := &io.LimitedReader{R: input, N: warehouseReplayMaxBytes + 1}
	scan := bufio.NewScanner(capped)
	scan.Buffer(make([]byte, 64<<10), 8<<20)
	batches := make(map[replayKey]map[string]string)
	rejections := make(map[replayKey]string)
	ingestionByBatch := make(map[replayKey]time.Time)
	for line := 1; scan.Scan(); line++ {
		var s warehouseSnapshot
		if err := json.Unmarshal(scan.Bytes(), &s); err != nil {
			return ReplayWarehouseResult{}, fmt.Errorf("invalid snapshot at line %d: %w", line, err)
		}
		fetched, ok := ParseDT64(s.FetchedAt)
		sourceID, sourceLocale := ParseCourseIDAndLocale(s.SourceURL)
		hash, hashErr := strconv.ParseUint(strings.Trim(string(s.PayloadHash), `"`), 10, 64)
		if !ok || s.CourseID <= 0 || s.Locale == "" || hashErr != nil ||
			s.PayloadJSON == "" || H64(s.PayloadJSON) != hash {
			return ReplayWarehouseResult{}, fmt.Errorf("invalid snapshot evidence at line %d", line)
		}
		key := replayKey{s.CourseID, s.Locale, s.SourceURL, fetched.In(KST)}
		ingested := fetched
		if s.IngestedAt != "" {
			var valid bool
			ingested, valid = ParseDT64(s.IngestedAt)
			if !valid {
				return ReplayWarehouseResult{}, fmt.Errorf("invalid ingestion time at line %d", line)
			}
		}
		if ingested.After(ingestionByBatch[key]) {
			ingestionByBatch[key] = ingested
		}
		batch := batches[key]
		if batch == nil {
			batch = make(map[string]string)
			batches[key] = batch
		}
		// A historical locale can disagree with the original URL. Keep its
		// capture for diagnosis and leave its L1 version quarantined.
		if sourceLocale != s.Locale || (sourceID > 0 && sourceID != s.CourseID) {
			rejections[key] = "source_identity_mismatch"
			continue
		}
		kind := warehouseComponent(s.QueryKey, s.CourseID, s.Locale)
		if kind == "" || s.StatusCode != "OK" {
			continue
		}
		if old, exists := batch[kind]; exists && old != s.PayloadJSON {
			if rejections[key] == "" {
				rejections[key] = "conflicting_component"
			}
			continue
		}
		batch[kind] = s.PayloadJSON
	}
	if err := scan.Err(); err != nil {
		return ReplayWarehouseResult{}, err
	}
	if capped.N == 0 {
		return ReplayWarehouseResult{}, errors.New("raw capture exceeds the replay budget")
	}
	keys := make([]replayKey, 0, len(batches))
	for key := range batches {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.id != b.id {
			return a.id < b.id
		}
		if a.locale != b.locale {
			return a.locale < b.locale
		}
		if !a.fetched.Equal(b.fetched) {
			return a.fetched.Before(b.fetched)
		}
		return a.sourceURL < b.sourceURL
	})
	var result ReplayWarehouseResult
	for _, key := range keys {
		batch := batches[key]
		fields := CourseFetchedData{CourseID: key.id, Locale: key.locale, SourceURL: key.sourceURL}
		targets := map[string]*map[string]any{
			"online": &fields.OnlineInfo, "meta": &fields.MetaInfo, "curriculum": &fields.Curriculum,
			"discounts": &fields.DiscountsBest, "contents": &fields.Contents,
		}
		reason := rejections[key]
		if reason == "" {
			for kind, body := range batch {
				decoder := json.NewDecoder(strings.NewReader(body))
				decoder.UseNumber()
				if err := decoder.Decode(targets[kind]); err != nil {
					reason = "invalid_component"
					break
				}
				if _, err := decoder.Token(); err != io.EOF {
					reason = "invalid_component"
					break
				}
			}
			if reason == "" && (asString(asMap(fields.OnlineInfo["data"])["status"]) == "" ||
				asMap(fields.MetaInfo["data"]) == nil) {
				reason = "incomplete_online_or_meta"
			}
		}
		if reason != "" {
			result.Quarantined = append(result.Quarantined, ReplayWarehouseRejection{key.id, key.locale, FormatCHTime(key.fetched), reason})
			continue
		}
		rows := buildCourseRows(&fields, key.fetched)
		// The isolated rebuild keeps the source batch's ingestion instant. A
		// new replay time would change later fingerprints for identical L0.
		stamp := FormatCHTime(ingestionByBatch[key])
		for _, table := range [][]map[string]any{
			rows.CourseDim, rows.MetricFact, rows.PriceFact, rows.CurriculumUnit, rows.InstructorDim, rows.CourseInstructor,
		} {
			for _, row := range table {
				row["ingested_at"] = stamp
			}
		}
		result.Rows.Append(rows)
	}
	return result, nil
}

func warehouseComponent(queryKey string, id int, locale string) string {
	course := fmt.Sprintf("/client/api/v1/course/%d/", id)
	curriculum := fmt.Sprintf("/client/api/v2/courses/%d/curriculum", id)
	var parts []string
	if strings.HasPrefix(queryKey, "[") {
		var values []any
		if json.Unmarshal([]byte(queryKey), &values) != nil {
			return ""
		}
		for _, value := range values {
			if candidate, ok := value.(string); ok {
				parts = append(parts, candidate)
			}
		}
	} else {
		parts = []string{queryKey}
	}
	for _, candidate := range parts {
		token, err := url.Parse(candidate)
		if err != nil {
			continue
		}
		switch token.Path {
		case course + "online/info":
			return "online"
		case course + "meta":
			return "meta"
		case curriculum:
			return "curriculum"
		case course + "contents":
			if lang := token.Query().Get("lang"); lang == "" || lang == locale {
				return "contents"
			}
		case "/client/api/v1/discounts/best":
			if token.Query().Get("courseIds") == fmt.Sprint(id) {
				return "discounts"
			}
		}
	}
	return ""
}
