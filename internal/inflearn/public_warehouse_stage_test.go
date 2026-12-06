package inflearn

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestStageWarehouseSnapshotsRejectsSSDPlacementBeforeAnyQuery(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("SSD placement reached ClickHouse")
		http.Error(w, "unexpected query", http.StatusInternalServerError)
	}))
	defer server.Close()
	now := time.Now()
	placement := warehouseHDDPlacement{
		Schema: "sg.inflearn.hdd_placement.v1", ObservedAt: now, Replicas: make(map[string]warehouseReplicaDisk),
	}
	for i, host := range publicationHosts() {
		placement.Replicas[host] = warehouseReplicaDisk{
			ServerUUID: fmt.Sprintf("9a1126de-d66b-432a-ad1d-722c2db3168%d", i), FilesystemUUID: "9a1126de-d66b-432a-ad1d-722c2db3168a",
			DataPath: "/var/lib/clickhouse/", StartedAt: now.Add(-time.Hour).Unix(), Rotational: i == 3,
		}
	}
	data, err := json.Marshal(placement)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	placementPath := filepath.Join(dir, "placement.json")
	if err := os.WriteFile(placementPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	service := publicRefreshTestService(t, server)
	receipt, err := service.StageWarehouseSnapshots(context.Background(), filepath.Join(dir, "unread.json"), placementPath)
	if err == nil || !strings.Contains(err.Error(), "HDD storage at s1r1, s1r2, s2r1") || receipt.ActivationSubmitted {
		t.Fatalf("unexpected staging result %+v: %v", receipt, err)
	}
}

func TestWarehouseSnapshotUsesLocalQuorumAndSealedGeneration(t *testing.T) {
	input := warehousePublicationInput{
		WarehouseGeneration: "9a1126de-d66b-432a-ad1d-722c2db3168a",
		ServingGenerationMS: 1796532977739, SourceAuthorityRevision: 11,
		Surfaces: map[string]warehouseInputSurface{
			"webr": {
				Destination: warehouseServingDestinations["webr"], Columns: []string{"course_id", "refresh_batch"},
				ServingFingerprint: warehouseInputFingerprint{Rows: 4, UniqueKeys: 4, FingerprintSum: "901", FingerprintXOR: "28", SourceFetchedMS: 1796502136434},
			},
		},
	}
	sql, proof := input.snapshotSQL("webr")
	for _, fragment := range []string{
		"INSERT INTO webr_lecture.inflearn_r_lecture_catalog_serving_local (`course_id`, `refresh_batch`)",
		"SELECT `course_id`, fromUnixTimestamp64Milli(1796532977739, 'Asia/Seoul')",
		"FROM inflearn_warehouse_9a1126ded66b432aad1d722c2db3168a.l3_webr", "insert_quorum=4",
		"insert_deduplication_token='inflearn-hdd-snapshot-v1-9a1126de-d66b-432a-ad1d-722c2db3168a-webr-1796532977739'",
	} {
		if !strings.Contains(sql, fragment) {
			t.Fatalf("missing %q in %s", fragment, sql)
		}
	}
	if proof.Rows != 4 || proof.Unique != 4 || proof.FingerprintSum != 901 || proof.FingerprintXOR != 28 ||
		proof.GenerationMS != input.ServingGenerationMS || proof.SourceAuthorityRevision != input.SourceAuthorityRevision {
		t.Fatalf("unexpected warehouse readback evidence %+v", proof)
	}
	t.Logf("snapshot statement:\n%s", sql)
}
