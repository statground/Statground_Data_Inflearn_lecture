package inflearn

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"sort"
	"time"
)

// CourseObservation is an owner-side projection of one retained capture. Display
// locale is deliberately separate from an evidenced spoken language.
type CourseObservation struct {
	CourseID                                     int
	Locale, SourceRef, SourceURL, SpokenLanguage string
	PracticeIDs                                  []string
	FirstSeen, LastSeen, LastChanged             time.Time
	Revision, Availability                       string
	DisplayHash                                  uint64
	Fields                                       map[string]string
}

type ObservationInput struct {
	At                time.Time
	Outcome           string
	Course            CourseFetchedData
	Previous          *CourseObservation
	PracticeIDs       []string
	SpokenLanguage    string
	Targets           []string
	TranslationHashes map[string]uint64
}

type Delta struct {
	EventID                                       string
	State                                         CourseObservation
	Changes, TranslationMissing, TranslationStale []string
	PriceChanged                                  bool
}

func fingerprint(v any) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(MustJSON(v)))) }

func Observe(in ObservationInput) (Delta, error) {
	c := in.Course
	if c.CourseID <= 0 || c.Locale == "" || in.At.IsZero() {
		return Delta{}, fmt.Errorf("missing identity")
	}
	ref := fmt.Sprintf("inflearn:%d:%s", c.CourseID, c.Locale)
	state := CourseObservation{CourseID: c.CourseID, Locale: c.Locale, SourceRef: ref, PracticeIDs: in.PracticeIDs, FirstSeen: time.Time{}}
	if in.Previous != nil {
		state = *in.Previous
		if state.SourceRef != ref || state.CourseID != c.CourseID || state.Locale != c.Locale || in.At.Before(state.LastSeen) || in.At.Before(state.LastChanged) {
			return Delta{}, fmt.Errorf("identity or time regression")
		}
	}
	if len(state.PracticeIDs) > 0 && len(in.PracticeIDs) > 0 {
		old, newIDs := slices.Clone(state.PracticeIDs), slices.Clone(in.PracticeIDs)
		sort.Strings(old)
		sort.Strings(newIDs)
		if !slices.Equal(old, newIDs) {
			return Delta{}, fmt.Errorf("practice identity review required")
		}
	} else if len(state.PracticeIDs) == 0 {
		state.PracticeIDs = slices.Clone(in.PracticeIDs)
	}
	out := Delta{EventID: UUIDv7String(in.At), State: state}
	switch in.Outcome {
	case "search_missing", "temporary":
		return out, nil // Lack of evidence cannot advance last seen or end a course.
	case "restricted", "deleted":
		if in.Previous == nil {
			return Delta{}, fmt.Errorf("unlinked status")
		}
		if state.Availability != in.Outcome {
			out.Changes = []string{in.Outcome}
			out.State.LastChanged = in.At
		}
		out.State.Availability = in.Outcome
		return out, nil
	case "observed":
	default:
		return Delta{}, fmt.Errorf("unknown outcome")
	}
	d := asMap(c.OnlineInfo["data"])
	m := asMap(c.MetaInfo["data"])
	if d == nil || m == nil || asString(d["title"]) == "" {
		return Delta{}, fmt.Errorf("partial source")
	}
	if id := asInt(d["id"]); id > 0 && id != c.CourseID {
		return Delta{}, fmt.Errorf("provider identity mismatch")
	}
	// Keep volatile metrics out of revision and retain absence instead of inferring a free course.
	fields := map[string]string{}
	for _, k := range []string{"title", "description", "status", "thumbnailUrl", "category", "levels", "unitSummary", "paymentInfo", "instructors", "slug"} {
		if v, ok := d[k]; ok {
			fields[k] = fingerprint(v)
		}
	}
	for _, k := range []string{"keywords", "categorySlugs", "skillSlugs", "commonTagsSlugs"} {
		if v, ok := m[k]; ok {
			fields[k] = fingerprint(v)
		}
	}
	if c.DiscountsBest != nil {
		fields["discount"] = fingerprint(c.DiscountsBest["data"])
	}
	if c.SourceURL != "" {
		out.State.SourceURL = c.SourceURL
	}
	if in.SpokenLanguage != "" {
		out.State.SpokenLanguage = in.SpokenLanguage
	}
	fields["url"] = fingerprint(out.State.SourceURL)
	fields["spoken_language"] = fingerprint(out.State.SpokenLanguage)
	if state.Fields == nil {
		out.Changes = []string{"new"}
	} else {
		for k, old := range state.Fields {
			if _, found := fields[k]; !found {
				fields[k] = old
			} // Sparse observations never erase prior evidence.
		}
		for k, value := range fields {
			if state.Fields[k] != value {
				out.Changes = append(out.Changes, k)
				if k == "paymentInfo" || k == "discount" {
					out.PriceChanged = true
				}
			}
		}
		if state.Availability != "observed" {
			out.Changes = append(out.Changes, "restored")
		}
		sort.Strings(out.Changes)
	}
	out.State.Fields = fields
	out.State.Revision = fingerprint(fields)
	out.State.Availability = "observed"
	out.State.LastSeen = in.At
	if state.FirstSeen.IsZero() {
		out.State.FirstSeen = in.At
	}
	if len(out.Changes) > 0 {
		out.State.LastChanged = in.At
	}
	row := buildCourseRows(&c, in.At).CourseDim[0]
	display := displayTranslationCandidate{CourseID: c.CourseID, SourceLocale: c.Locale,
		Title: asString(row["title"]), Description: asString(row["description"]), CategoryMainTitle: asString(row["category_main_title"]),
		CategorySubTitle: asString(row["category_sub_title"]), LevelCode: asString(row["level_code"]), Keywords: asString(row["keywords"])}
	out.State.DisplayHash = display.SourceHash()
	// A sparse response is not a new translation source. Keep the last complete revision.
	if state.Fields != nil {
		for _, key := range []string{"description", "category", "levels", "keywords", "status"} {
			src := d
			if key == "keywords" {
				src = m
			}
			if _, known := state.Fields[key]; known {
				if _, provided := src[key]; !provided {
					out.State.DisplayHash = state.DisplayHash
					return out, nil
				}
			}
		}
	}
	if asString(d["status"]) == "PUBLISH" {
		for _, lang := range normalizeTranslationTargets(in.Targets) {
			if lang == normalizeTranslationTarget(c.Locale) {
				continue
			}
			if hash, ok := in.TranslationHashes[lang]; !ok {
				out.TranslationMissing = append(out.TranslationMissing, lang)
			} else if hash != out.State.DisplayHash {
				out.TranslationStale = append(out.TranslationStale, lang)
			}
		}
	}
	return out, nil
}
