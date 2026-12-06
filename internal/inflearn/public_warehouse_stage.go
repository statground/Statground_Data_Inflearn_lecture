package inflearn

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

type warehouseHDDPlacement struct {
	Schema     string                          `json:"schema"`
	ObservedAt time.Time                       `json:"observed_at"`
	Replicas   map[string]warehouseReplicaDisk `json:"replicas"`
}

type warehouseReplicaDisk struct {
	ServerUUID     string `json:"server_uuid"`
	FilesystemUUID string `json:"filesystem_uuid"`
	DataPath       string `json:"data_path"`
	Rotational     bool   `json:"rotational"`
	StartedAt      int64  `json:"started_at_unix"`
}

type WarehouseSnapshotReceipt struct {
	WarehouseGeneration string            `json:"warehouse_generation"`
	ServingGenerationMS int64             `json:"serving_generation_ms"`
	SurfaceKeys         map[string]uint64 `json:"surface_keys"`
	ReplicasVerified    int               `json:"replicas_verified"`
	ActivationSubmitted bool              `json:"activation_submitted"`
}

const warehousePlacementMaxAge = 15 * time.Minute

func (p warehouseHDDPlacement) validate(now time.Time) error {
	if p.Schema != "sg.inflearn.hdd_placement.v1" || p.ObservedAt.IsZero() ||
		p.ObservedAt.After(now) || now.Sub(p.ObservedAt) > warehousePlacementMaxAge || len(p.Replicas) != 4 {
		return fmt.Errorf("warehouse snapshot staging requires a fresh four-replica HDD placement proof")
	}
	serverIDs := make(map[string]bool, len(p.Replicas))
	var nonRotational []string
	for host, disk := range p.Replicas {
		if !disk.Rotational {
			nonRotational = append(nonRotational, host)
		}
		if !isCanonicalUUID(disk.ServerUUID) || serverIDs[disk.ServerUUID] || !isCanonicalUUID(disk.FilesystemUUID) ||
			disk.DataPath != "/var/lib/clickhouse/" || disk.StartedAt < 3 || disk.StartedAt > p.ObservedAt.Unix()+2 {
			return fmt.Errorf("warehouse HDD placement identity is invalid")
		}
		serverIDs[disk.ServerUUID] = true
	}
	if len(nonRotational) > 0 {
		sort.Strings(nonRotational)
		return fmt.Errorf("warehouse snapshot staging requires HDD storage at %s", strings.Join(nonRotational, ", "))
	}
	return nil
}

func (s *Service) verifyWarehousePlacement(ctx context.Context, topology map[string]int, placement warehouseHDDPlacement) error {
	if err := placement.validate(time.Now()); err != nil {
		return err
	}
	rows, err := s.CHQueryRows(ctx, fmt.Sprintf(`SELECT local_hostname AS hostname, local_server_uuid AS server_uuid, path, started_at_unix
		FROM clusterAllReplicas(%s, view(
		  SELECT hostName() AS local_hostname, toString(serverUUID()) AS local_server_uuid, path,
		    toUnixTimestamp(now()) - uptime() AS started_at_unix
		  FROM system.disks WHERE name='default'))
		SETTINGS skip_unavailable_shards=0, max_threads=1, max_execution_time=15`, QuoteSQLString(s.Cfg.CHCluster)))
	if err != nil {
		return newUpdateReadStateError("warehouse_hdd_placement", err)
	}
	if len(rows) != len(topology) {
		return fmt.Errorf("warehouse HDD placement endpoint count differs")
	}
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		host := asString(row["hostname"])
		disk, ok := placement.Replicas[host]
		startedAt, startErr := exactUint64(row["started_at_unix"])
		if !ok || startErr != nil || topology[host] == 0 || seen[host] || asString(row["path"]) != disk.DataPath ||
			asString(row["server_uuid"]) != disk.ServerUUID || startedAt < uint64(disk.StartedAt-2) || startedAt > uint64(disk.StartedAt+2) {
			return fmt.Errorf("warehouse HDD placement no longer matches the running replica set")
		}
		seen[host] = true
	}
	return nil
}

func (input warehousePublicationInput) sourceTable(surface string) string {
	return "inflearn_warehouse_" + strings.ReplaceAll(input.WarehouseGeneration, "-", "") + ".l3_" + surface
}

func (s *Service) verifyWarehouseSource(ctx context.Context, input warehousePublicationInput, surface string) error {
	item := input.Surfaces[surface]
	source := input.sourceTable(surface)
	rows, err := s.CHQueryRows(ctx, fmt.Sprintf(`SELECT toString(count()) AS rows,
		toString(sumWithOverflow(cityHash64(tuple(*)))) AS sum,
		toString(groupBitXor(cityHash64(tuple(*)))) AS xor,
		countIf(warehouse_generation != toUUID(%s) OR source_authority_revision != toUInt64(%d)) AS invalid
		FROM %s SETTINGS max_threads=1, max_execution_time=90, %s`,
		QuoteSQLString(input.WarehouseGeneration), input.SourceAuthorityRevision, source, lectureProjectionResources))
	if err != nil {
		return newUpdateReadStateError("warehouse_source_fingerprint", err)
	}
	if len(rows) != 1 {
		return fmt.Errorf("warehouse source fingerprint unavailable: %s", surface)
	}
	count, countErr := exactUint64(rows[0]["rows"])
	invalid, invalidErr := exactUint64(rows[0]["invalid"])
	installed := item.WarehouseFingerprint
	if countErr != nil || invalidErr != nil || invalid != 0 || count != installed.Rows ||
		asString(rows[0]["sum"]) != installed.Sum || asString(rows[0]["xor"]) != installed.XOR {
		return fmt.Errorf("warehouse source fingerprint changed: %s", surface)
	}
	database, table, _ := strings.Cut(item.Destination, ".")
	rows, err = s.CHQueryRows(ctx, fmt.Sprintf(`SELECT name, default_kind FROM system.columns
		WHERE database=%s AND table=%s ORDER BY position SETTINGS max_threads=1, max_execution_time=10`,
		QuoteSQLString(database), QuoteSQLString(table)))
	if err != nil {
		return newUpdateReadStateError("warehouse_serving_columns", err)
	}
	if len(rows) != len(item.Columns) {
		return fmt.Errorf("warehouse serving schema changed: %s", surface)
	}
	for i, row := range rows {
		kind := asString(row["default_kind"])
		if asString(row["name"]) != item.Columns[i] || kind != "" && kind != "DEFAULT" {
			return fmt.Errorf("warehouse serving columns changed: %s", surface)
		}
	}
	return nil
}

func (input warehousePublicationInput) snapshotSQL(surface string) (string, generationEvidence) {
	item := input.Surfaces[surface]
	proof := item.ServingFingerprint
	columns := make([]string, 0, len(item.Columns))
	projection := make([]string, 0, len(item.Columns))
	for _, name := range item.Columns {
		columns = append(columns, chIdent(name))
		if name == "refresh_batch" {
			projection = append(projection, fmt.Sprintf("fromUnixTimestamp64Milli(%d, 'Asia/Seoul')", input.ServingGenerationMS))
		} else {
			projection = append(projection, chIdent(name))
		}
	}
	sum, _ := strconv.ParseUint(proof.FingerprintSum, 10, 64)
	xor, _ := strconv.ParseUint(proof.FingerprintXOR, 10, 64)
	token := fmt.Sprintf("inflearn-hdd-snapshot-v1-%s-%s-%d", input.WarehouseGeneration, surface, input.ServingGenerationMS)
	sql := fmt.Sprintf(`INSERT INTO %s (%s) SELECT %s FROM %s
		SETTINGS distributed_foreground_insert=1, insert_distributed_sync=1, async_insert=0,
		insert_quorum=4, insert_quorum_parallel=0, insert_quorum_timeout=60000, insert_deduplicate=1,
		insert_deduplication_token=%s, max_threads=1, max_execution_time=180, %s`,
		item.Destination, strings.Join(columns, ", "), strings.Join(projection, ", "),
		input.sourceTable(surface), QuoteSQLString(token), lectureProjectionResources)
	return sql, generationEvidence{
		Surface: surface, GenerationMS: input.ServingGenerationMS, Rows: proof.Rows, Unique: proof.UniqueKeys,
		FingerprintSum: sum, FingerprintXOR: xor, SourceFetchedMaxMS: proof.SourceFetchedMS,
		SourceAuthorityRevision: input.SourceAuthorityRevision,
	}
}

func (s *Service) requireEmptyWarehouseSnapshot(ctx context.Context, evidence generationEvidence) error {
	rows, err := s.CHQueryRows(ctx, fmt.Sprintf(`SELECT count() AS present
		FROM clusterAllReplicas(%s, 'lecture_publication', 'v_inflearn_public_catalog_projection_snapshot_local')
		WHERE surface=%s AND generation=fromUnixTimestamp64Milli(%d)
		SETTINGS skip_unavailable_shards=0,max_threads=1,max_execution_time=60`,
		QuoteSQLString(s.Cfg.CHCluster), QuoteSQLString(evidence.Surface), evidence.GenerationMS))
	if err != nil {
		return newUpdateReadStateError("warehouse_snapshot_custody", err)
	}
	if len(rows) == 1 {
		present, err := exactUint64(rows[0]["present"])
		if err == nil && present == 0 {
			return nil
		}
	}
	return stateError("deferred", "warehouse_snapshot_custody", "nonempty_snapshot_requires_exact_replica_readback")
}

// StageWarehouseSnapshots writes the exact three HDD snapshots under the existing
// publication lease. It does not append markers or change the public pointer.
func (s *Service) StageWarehouseSnapshots(ctx context.Context, inputPath, placementPath string) (WarehouseSnapshotReceipt, error) {
	var receipt WarehouseSnapshotReceipt
	if !s.Cfg.PublicationV2Enabled || strings.TrimSpace(s.Cfg.PublicationWriterID) == "" {
		return receipt, stateError("degraded", "warehouse_snapshot_admission", "publication_writer_disabled")
	}
	var placement warehouseHDDPlacement
	if err := readPrivateWarehouseJSON(placementPath, &placement); err != nil {
		return receipt, err
	}
	if err := placement.validate(time.Now()); err != nil {
		return receipt, err
	}
	input, err := readWarehousePublicationInput(inputPath)
	if err != nil {
		return receipt, err
	}
	if err := input.validate(); err != nil {
		return receipt, err
	}
	if err := s.validatePublicRefreshWriteSafety(ctx); err != nil {
		return receipt, err
	}
	keys, err := s.checkWarehouseInputWatermarks(ctx, input)
	if err != nil {
		return receipt, err
	}
	topology, err := s.readPublicationTopology(ctx)
	if err != nil {
		return receipt, err
	}
	if err := s.verifyWarehousePlacement(ctx, topology, placement); err != nil {
		return receipt, err
	}
	writer, err := s.CHQueryRows(ctx, "SELECT hostName() AS hostname")
	if err != nil {
		return receipt, newUpdateReadStateError("warehouse_source_endpoint", err)
	}
	if len(writer) != 1 || asString(writer[0]["hostname"]) != strings.ReplaceAll(strings.ToLower(input.WarehouseReplica), "_", "-") {
		return receipt, fmt.Errorf("warehouse writer must connect to the replica that owns the prepared L3")
	}
	needsWrite := make([]string, 0, len(expectedPublicationSurfaces))
	for _, surface := range expectedPublicationSurfaces {
		if err := s.verifyWarehouseSource(ctx, input, surface); err != nil {
			return receipt, err
		}
		_, evidence := input.snapshotSQL(surface)
		if s.readbackSnapshot(ctx, topology, evidence) == nil {
			continue
		}
		if err := s.requireEmptyWarehouseSnapshot(ctx, evidence); err != nil {
			return receipt, err
		}
		needsWrite = append(needsWrite, surface)
	}
	if len(needsWrite) > 0 {
		if err := s.verifyWarehousePlacement(ctx, topology, placement); err != nil {
			return receipt, err
		}
		if err := s.requireWarehousePublicationBoundary(ctx, topology, input); err != nil {
			return receipt, err
		}
		lease, err := s.acquirePublicationLease(ctx, topology)
		if err != nil {
			return receipt, err
		}
		for _, surface := range needsWrite {
			if err := s.stageWarehouseSnapshot(ctx, topology, placement, lease, input, surface); err != nil {
				return receipt, err
			}
		}
	}
	if err := s.requireWarehousePublicationBoundary(ctx, topology, input); err != nil {
		return receipt, err
	}
	if err := s.verifyWarehousePlacement(ctx, topology, placement); err != nil {
		return receipt, err
	}
	return WarehouseSnapshotReceipt{
		WarehouseGeneration: input.WarehouseGeneration, ServingGenerationMS: input.ServingGenerationMS,
		SurfaceKeys: keys, ReplicasVerified: len(topology),
	}, nil
}

func (s *Service) requireWarehousePublicationBoundary(ctx context.Context, topology map[string]int, input warehousePublicationInput) error {
	revision, err := s.readRawActivationRevision(ctx, topology)
	if err != nil {
		return err
	}
	authority, _, err := s.readSourceAuthorityRevision(ctx, topology, "warehouse_snapshot_authority")
	if err != nil {
		return err
	}
	if revision != input.PreviousActivationRevision || authority != input.SourceAuthorityRevision {
		return fmt.Errorf("active publication or source authority changed during warehouse staging")
	}
	return nil
}

func (s *Service) stageWarehouseSnapshot(ctx context.Context, topology map[string]int, placement warehouseHDDPlacement, lease publicationLease, input warehousePublicationInput, surface string) error {
	if err := s.requireCurrentPublicationLease(ctx, lease, "warehouse_snapshot_lease"); err != nil {
		return err
	}
	if err := s.verifyWarehousePlacement(ctx, topology, placement); err != nil {
		return err
	}
	if err := s.requireWarehousePublicationBoundary(ctx, topology, input); err != nil {
		return err
	}
	if err := s.verifyWarehouseSource(ctx, input, surface); err != nil {
		return err
	}
	sql, evidence := input.snapshotSQL(surface)
	if s.readbackSnapshot(ctx, topology, evidence) == nil {
		return nil
	}
	if err := s.requireEmptyWarehouseSnapshot(ctx, evidence); err != nil {
		return err
	}
	if err := s.requireCurrentPublicationLease(ctx, lease, "warehouse_snapshot_insert_lease"); err != nil {
		return err
	}
	return reconcilePublicationWrite("warehouse_snapshot_"+surface, s.execPublicRefreshCommand(ctx, sql, 5*time.Minute), func() error {
		return s.readbackSnapshot(ctx, topology, evidence)
	})
}
