// Command generator emits deterministic logical windows as JSONEachRow.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"time"
)

type window struct {
	Timestamp string   `json:"timestamp"`
	Node      string   `json:"node"`
	Target    string   `json:"target"`
	Protocol  string   `json:"protocol"`
	IP        string   `json:"target_ip"`
	Interval  uint64   `json:"interval_us"`
	Offset    []uint32 `json:"send_offset_us"`
	RTT       []uint32 `json:"rtt_us"`
	Status    []uint16 `json:"status"`
}

func generate(nodes, targets, windows int, seed uint64, emit func(window) error) error {
	rng := rand.New(rand.NewPCG(seed, 71))
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	// Interleave independent nodes. The runner changes insertion order for replay tests.
	for w := 0; w < windows; w++ {
		for n := 0; n < nodes; n++ {
			for t := 0; t < targets; t++ {
				v := window{Timestamp: start.Add(time.Duration(w*10) * time.Second).Format("2006-01-02 15:04:05.000000"), Node: fmt.Sprintf("n%03d", n), Target: fmt.Sprintf("t%04d", t), Protocol: "icmp", IP: fmt.Sprintf("::ffff:192.0.2.%d", t%250+1), Interval: 1000000, Offset: make([]uint32, 10), RTT: make([]uint32, 10), Status: make([]uint16, 10)}
				if t%2 == 1 {
					v.Protocol = "tcp"
				}
				if w >= windows/2 && t%7 == 0 {
					v.IP = fmt.Sprintf("2001:db8::%x", t+1)
				}
				base := []float64{800, 35000, 150000}[t%3]
				for i := range v.RTT {
					s := w*10 + i
					drift := 1 + 0.07*math.Sin(float64(s)/1800)
					peak := 1.0
					if s%86400 >= 64800 && s%86400 < 79200 {
						peak = 1.8
					}
					rtt := base*drift*peak + math.Abs(rng.NormFloat64())*base*0.04
					if rng.Float64() < 0.005 {
						rtt += 100000 + rng.Float64()*200000
					}
					v.RTT[i] = uint32(rtt)
					v.Offset[i] = uint32(i * 1000000)
					if rng.Float64() < 0.03 {
						v.Offset[i] += uint32(rng.IntN(50000) + 1)
					}
					if rng.Float64() < 0.01 || (s%1200 >= 600 && s%1200 < 620) || (t%11 == 0 && w >= windows/3 && w < windows/3+10) {
						v.Status[i] = 1
						v.RTT[i] = 0
					}
					if rng.Float64() < 0.001 {
						v.Status[i] = 6
						v.RTT[i] = 0
						v.Offset[i] = math.MaxUint32
					}
				}
				if err := emit(v); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func main() {
	nodes := flag.Int("nodes", 3, "independent nodes")
	targets := flag.Int("targets", 20, "targets per node")
	windows := flag.Int("windows", 360, "ten-second windows per target")
	seed := flag.Uint64("seed", 20261130, "PCG seed")
	flag.Parse()
	if *nodes < 1 || *targets < 1 || *windows < 1 {
		fmt.Fprintln(os.Stderr, "counts must be positive")
		os.Exit(2)
	}
	enc := json.NewEncoder(os.Stdout)
	if err := generate(*nodes, *targets, *windows, *seed, func(w window) error { return enc.Encode(w) }); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
