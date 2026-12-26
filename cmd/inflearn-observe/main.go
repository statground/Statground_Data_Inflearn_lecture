// Stream bounded retained CourseFetchedData envelopes. No network, DB or translation.
package main

import (
	"bufio"
	"encoding/json"
	"os"
	"statground_inflearn/internal/inflearn"
)

func main() {
	s := bufio.NewScanner(os.Stdin)
	s.Buffer(make([]byte, 64<<10), 8<<20)
	out := json.NewEncoder(os.Stdout)
	for s.Scan() {
		var in inflearn.ObservationInput
		if json.Unmarshal(s.Bytes(), &in) != nil {
			os.Exit(2)
		}
		delta, err := inflearn.Observe(in)
		if err != nil || out.Encode(delta) != nil {
			os.Exit(1)
		}
	}
	if s.Err() != nil {
		os.Exit(1)
	}
}
