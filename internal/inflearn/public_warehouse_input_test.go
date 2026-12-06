package inflearn

import "testing"

func TestWarehousePublicationInputRejectsInconsistentProjection(t *testing.T) {
	input := warehousePublicationInput{
		Schema: "sg.inflearn.hdd_publication_input.v1", WarehouseGeneration: "9a1126de-d66b-432a-ad1d-722c2db3168a",
		WarehouseReplica: "Clickhouse_S2_R2", ServingGenerationMS: 1796532977739,
		SourceAuthorityRevision: 1, PreviousActivationRevision: 1,
		Surfaces: make(map[string]warehouseInputSurface),
	}
	for surface, destination := range warehouseServingDestinations {
		input.Surfaces[surface] = warehouseInputSurface{
			Destination:          destination,
			Columns:              []string{"course_id", "refresh_batch"},
			WarehouseFingerprint: warehouseRowsFingerprint{Rows: 4, Sum: "901", XOR: "28"},
			ServingFingerprint: warehouseInputFingerprint{
				Rows: 4, UniqueKeys: 4, FingerprintSum: "12529953981570416991", FingerprintXOR: "28",
				SourceFetchedMS: 1796502136434, GenerationMS: input.ServingGenerationMS,
			},
		}
	}
	if err := input.validate(); err != nil {
		t.Fatalf("valid warehouse input: %v", err)
	}
	bad := input.Surfaces["webr"]
	bad.WarehouseFingerprint.Rows--
	input.Surfaces["webr"] = bad
	if err := input.validate(); err == nil {
		t.Fatal("accepted a projection whose source row count differs")
	}
}
