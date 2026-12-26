package inflearn

import (
	"testing"
	"time"
)

func TestObservation(t *testing.T) {
	d := map[string]any{"title": "T", "description": "A", "status": "PUBLISH", "paymentInfo": map[string]any{"regularPrice": 10}}
	in := ObservationInput{At: time.Now(), Outcome: "observed", Course: CourseFetchedData{CourseID: 42, Locale: "ko", OnlineInfo: map[string]any{"data": d}, MetaInfo: map[string]any{"data": map[string]any{}}}, Targets: []string{"ko", "en", "ru"}, PracticeIDs: []string{"keep"}}
	a, e := Observe(in)
	if e != nil || len(a.Changes) != 1 || a.Changes[0] != "new" || len(a.TranslationMissing) != 2 || a.State.SpokenLanguage != "" {
		t.Fatal(a, e)
	}
	in.At = in.At.Add(time.Hour)
	in.Previous = &a.State
	in.TranslationHashes = map[string]uint64{"ru": a.State.DisplayHash}
	b, e := Observe(in)
	if e != nil || len(b.Changes) != 0 || b.State.LastChanged != a.State.FirstSeen {
		t.Fatal(b, e)
	}
	d["paymentInfo"] = map[string]any{"regularPrice": 9}
	b, e = Observe(in)
	if e != nil || !b.PriceChanged || len(b.TranslationStale) != 0 {
		t.Fatal(b, e)
	}
	in.Previous = &b.State
	d["title"] = "T2"
	in.PracticeIDs = nil
	c, e := Observe(in)
	if e != nil || len(c.TranslationStale) != 1 || c.State.PracticeIDs[0] != "keep" || c.State.SourceRef != "inflearn:42:ko" || c.State.Revision == b.State.Revision {
		t.Fatal(c, e)
	}
	in.Previous = &c.State
	in.At = in.At.Add(time.Hour)
	for _, status := range []string{"search_missing", "restricted", "deleted"} {
		in.Outcome = status
		r, e := Observe(in)
		if e != nil || r.State.LastSeen != c.State.LastSeen || (status == "search_missing" && r.State.Availability != "observed") || (status != "search_missing" && r.State.Availability != status) {
			t.Fatal(r, e)
		}
	}
}

func TestSparseAndPracticeIdentity(t *testing.T) {
	now := time.Now()
	c := CourseFetchedData{CourseID: 3, Locale: "ko", OnlineInfo: map[string]any{"data": map[string]any{"title": "A", "description": "B", "status": "PUBLISH"}}, MetaInfo: map[string]any{"data": map[string]any{}}}
	in := ObservationInput{At: now, Outcome: "search_missing", Course: c}
	r, e := Observe(in)
	if e != nil || !r.State.FirstSeen.IsZero() {
		t.Fatal(r, e)
	}
	in.Outcome = "observed"
	in.PracticeIDs = []string{"existing"}
	before, _ := Observe(in)
	in.Previous = &before.State
	in.PracticeIDs = []string{"new"}
	if _, err := Observe(in); err == nil {
		t.Fatal("practice replacement")
	}
	in.PracticeIDs = nil
	in.Targets = []string{"ru"}
	delete(asMap(c.OnlineInfo["data"]), "description")
	sparse, e := Observe(in)
	if e != nil || sparse.State.DisplayHash != before.State.DisplayHash || len(sparse.TranslationMissing) != 0 {
		t.Fatal(sparse, e)
	}
}
