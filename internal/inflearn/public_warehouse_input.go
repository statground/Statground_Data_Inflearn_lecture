package inflearn

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
)

type warehousePublicationInput struct {
	Schema                     string                           `json:"schema"`
	WarehouseGeneration        string                           `json:"warehouse_generation"`
	WarehouseReplica           string                           `json:"warehouse_replica"`
	ServingGenerationMS        int64                            `json:"serving_generation_ms"`
	SourceAuthorityRevision    uint64                           `json:"source_authority_revision"`
	PreviousActivationRevision uint64                           `json:"previous_activation_revision"`
	Surfaces                   map[string]warehouseInputSurface `json:"surfaces"`
	ActivationSubmitted        bool                             `json:"activation_submitted"`
}

type warehouseInputSurface struct {
	Destination          string                    `json:"destination"`
	Columns              []string                  `json:"columns"`
	WarehouseFingerprint warehouseRowsFingerprint  `json:"warehouse_fingerprint"`
	ServingFingerprint   warehouseInputFingerprint `json:"serving_fingerprint"`
}

type warehouseRowsFingerprint struct {
	Rows uint64 `json:"rows"`
	Sum  string `json:"sum"`
	XOR  string `json:"xor"`
}

type warehouseInputFingerprint struct {
	Rows            uint64 `json:"rows"`
	UniqueKeys      uint64 `json:"unique_keys"`
	FingerprintSum  string `json:"fingerprint_sum"`
	FingerprintXOR  string `json:"fingerprint_xor"`
	SourceFetchedMS int64  `json:"source_fetched_ms"`
	GenerationMS    int64  `json:"generation_ms"`
}

type WarehouseInputPreflight struct {
	PublicRefreshPreflight
	WarehouseGeneration string            `json:"warehouse_generation"`
	ServingGenerationMS int64             `json:"serving_generation_ms"`
	SurfaceKeys         map[string]uint64 `json:"surface_keys"`
	ActivationSubmitted bool              `json:"activation_submitted"`
}

const maxWarehouseInputBytes = 32 << 10

func readWarehousePublicationInput(path string) (warehousePublicationInput, error) {
	var input warehousePublicationInput
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || info.Size() > maxWarehouseInputBytes {
		return input, fmt.Errorf("invalid warehouse publication input file")
	}
	file, err := os.Open(path)
	if err != nil {
		return input, fmt.Errorf("open warehouse publication input")
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return input, fmt.Errorf("warehouse publication input changed during open")
	}
	decoder := json.NewDecoder(io.LimitReader(file, maxWarehouseInputBytes+1))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil || decoder.Decode(new(json.RawMessage)) != io.EOF {
		return input, fmt.Errorf("invalid warehouse publication input JSON")
	}
	return input, nil
}

var warehouseServingDestinations = map[string]string{
	"webr":       "webr_lecture.inflearn_r_lecture_catalog_serving_local",
	"mirtype":    "mirtype_lecture.inflearn_language_lecture_catalog_serving_local",
	"statground": "statground_lecture.inflearn_workbench_catalog_serving_local",
}

var warehouseReplicaName = regexp.MustCompile(`^Clickhouse_S[12]_R[12]$`)
var warehouseColumnName = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

func isWarehouseFingerprint(sum, xor string) bool {
	_, sumErr := strconv.ParseUint(sum, 10, 64)
	_, xorErr := strconv.ParseUint(xor, 10, 64)
	return sumErr == nil && xorErr == nil
}

func (input warehousePublicationInput) validate() error {
	if input.Schema != "sg.inflearn.hdd_publication_input.v1" || !isCanonicalUUID(input.WarehouseGeneration) ||
		!warehouseReplicaName.MatchString(input.WarehouseReplica) || input.SourceAuthorityRevision == 0 || input.PreviousActivationRevision == 0 ||
		input.ServingGenerationMS <= 0 || input.ActivationSubmitted || len(input.Surfaces) != len(warehouseServingDestinations) {
		return fmt.Errorf("invalid warehouse publication input identity")
	}
	for surface, destination := range warehouseServingDestinations {
		item := input.Surfaces[surface]
		proof := item.ServingFingerprint
		stored := item.WarehouseFingerprint
		if item.Destination != destination || len(item.Columns) == 0 ||
			proof.Rows == 0 || proof.Rows != proof.UniqueKeys || proof.Rows != stored.Rows ||
			!isWarehouseFingerprint(stored.Sum, stored.XOR) || !isWarehouseFingerprint(proof.FingerprintSum, proof.FingerprintXOR) ||
			proof.GenerationMS != input.ServingGenerationMS || proof.SourceFetchedMS <= 0 {
			return fmt.Errorf("invalid warehouse projection proof: %s", surface)
		}
		columns := make(map[string]bool, len(item.Columns))
		for _, name := range item.Columns {
			if columns[name] || !warehouseColumnName.MatchString(name) {
				return fmt.Errorf("invalid warehouse projection columns: %s", surface)
			}
			columns[name] = true
		}
		if !columns["refresh_batch"] || !columns["course_id"] {
			return fmt.Errorf("missing warehouse serving columns: %s", surface)
		}
	}
	return nil
}

// CheckWarehousePublicationInput checks the sealed warehouse generation against
// the current activation, source authority and freshness. It acquires no lease.
func (s *Service) CheckWarehousePublicationInput(ctx context.Context, path string) (WarehouseInputPreflight, error) {
	var result WarehouseInputPreflight
	input, err := readWarehousePublicationInput(path)
	if err != nil {
		return result, err
	}
	if err := input.validate(); err != nil {
		return result, err
	}
	preflight, err := s.CheckPublicLectureViews(ctx)
	if err != nil {
		return result, err
	}
	if preflight.PreviousActivation != input.PreviousActivationRevision ||
		preflight.SourceAuthorityRevision != input.SourceAuthorityRevision {
		return result, fmt.Errorf("warehouse publication input predates the current activation or authority")
	}
	pointers, _, err := s.readPublicationPointer(ctx, "warehouse_input_preflight")
	if err != nil {
		return result, err
	}
	now, err := s.readServerTimeMS(ctx)
	if err != nil {
		return result, err
	}
	if input.ServingGenerationMS > now || len(pointers) != len(input.Surfaces) {
		return result, fmt.Errorf("warehouse publication input time or pointer inventory differs")
	}
	keys := make(map[string]uint64, len(input.Surfaces))
	for surface, item := range input.Surfaces {
		proof := item.ServingFingerprint
		previous := pointers[surface]
		if previous.Surface != surface || previous.ActivationRevision != input.PreviousActivationRevision ||
			input.ServingGenerationMS <= previous.GenerationMS ||
			proof.SourceFetchedMS <= previous.SourceFetchedMaxMS || proof.SourceFetchedMS > input.ServingGenerationMS ||
			now-proof.SourceFetchedMS > publicationSourceFreshnessMillis {
			return result, fmt.Errorf("warehouse publication input watermark is stale or has not advanced: %s", surface)
		}
		keys[surface] = proof.UniqueKeys
	}
	return WarehouseInputPreflight{
		PublicRefreshPreflight: preflight,
		WarehouseGeneration:    input.WarehouseGeneration, ServingGenerationMS: input.ServingGenerationMS,
		SurfaceKeys: keys,
	}, nil
}
