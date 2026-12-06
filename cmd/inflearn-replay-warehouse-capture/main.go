package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"statground_inflearn/internal/inflearn"
)

type datasetReceipt struct {
	Rows   int    `json:"rows"`
	Bytes  int    `json:"bytes"`
	SHA256 string `json:"sha256"`
}

func run(input, output string) error {
	if input == "" || output == "" {
		return fmt.Errorf("raw capture and a new output directory are required")
	}
	f, err := os.Open(input)
	if err != nil {
		return err
	}
	defer f.Close()
	original := sha256.New()
	result, err := inflearn.ReplayWarehouseSnapshots(io.TeeReader(f, original))
	if err != nil {
		return err
	}
	if _, err := os.Lstat(output); !os.IsNotExist(err) {
		return fmt.Errorf("output must be a new directory")
	}
	staging, err := os.MkdirTemp(filepath.Dir(output), ".inflearn-l1-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(staging)
	datasets := map[string][]map[string]any{
		"inflearn_course_dim":             result.Rows.CourseDim,
		"inflearn_course_metric_fact":     result.Rows.MetricFact,
		"inflearn_course_price_fact":      result.Rows.PriceFact,
		"inflearn_course_curriculum_unit": result.Rows.CurriculumUnit,
		"inflearn_instructor_dim":         result.Rows.InstructorDim,
		"inflearn_course_instructor_map":  result.Rows.CourseInstructor,
	}
	receipts := make(map[string]datasetReceipt, len(datasets))
	for name, rows := range datasets {
		body := []byte{}
		for _, row := range rows {
			encoded, err := json.Marshal(row)
			if err != nil {
				return err
			}
			body = append(body, encoded...)
			body = append(body, '\n')
		}
		hash := sha256.Sum256(body)
		receipts[name] = datasetReceipt{len(rows), len(body), hex.EncodeToString(hash[:])}
		if err := os.WriteFile(filepath.Join(staging, name+".jsonl"), body, 0600); err != nil {
			return err
		}
	}
	receipt := struct {
		Schema      string                              `json:"schema"`
		RawSHA256   string                              `json:"raw_sha256"`
		Datasets    map[string]datasetReceipt           `json:"datasets"`
		Quarantined []inflearn.ReplayWarehouseRejection `json:"quarantined"`
	}{"sg.inflearn.warehouse.raw-replay.v1", hex.EncodeToString(original.Sum(nil)), receipts, result.Quarantined}
	body, err := json.MarshalIndent(receipt, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(staging, "replay.json"), append(body, '\n'), 0600); err != nil {
		return err
	}
	return os.Rename(staging, output)
}

func main() {
	input := flag.String("raw", "", "retained raw JSONEachRow capture")
	output := flag.String("output", "", "new private L1 output directory")
	flag.Parse()
	if err := run(*input, *output); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
