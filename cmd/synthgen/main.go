package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand"

	"github.com/user-vm/go-analytics/internal/analytics"
)

type sample struct {
	Value   float64 `json:"value"`
	Anomaly bool    `json:"anomaly"`
}

type confusion struct {
	Total     int     `json:"Total"`
	TP        int     `json:"TP"`
	FP        int     `json:"FP"`
	FN        int     `json:"FN"`
	TN        int     `json:"TN"`
	Precision float64 `json:"Precision"`
	Recall    float64 `json:"Recall"`
	F1        float64 `json:"F1"`
	Accuracy  float64 `json:"Accuracy"`
	FPRate    float64 `json:"FPRate"`
}

func gen(n int, rate float64, seed int64, window int) ([]sample, int) {
	rng := rand.New(rand.NewSource(seed))
	out := make([]sample, 0, n)
	anomalies := 0
	base := 120.0
	for i := 0; i < n; i++ {
		v := base + 4.0*math.Sin(2*math.Pi*float64(i)/2500.0)
		u := rng.Float64()
		labeled := false
		switch {
		case i < window:
			v += rng.NormFloat64() * 6
		case u < rate:
			z := 2.2 + rng.Float64()*2.8
			v += 12.0 * z
			labeled = true
			anomalies++
		case u < rate+0.02:
			v += rng.NormFloat64() * 20
		default:
			v += rng.NormFloat64() * 6
		}
		out = append(out, sample{Value: v, Anomaly: labeled})
	}
	return out, anomalies
}

func evaluate(c *confusion) {
	if c.TP+c.FN > 0 {
		c.Recall = float64(c.TP) / float64(c.TP+c.FN)
	}
	if c.TP+c.FP > 0 {
		c.Precision = float64(c.TP) / float64(c.TP+c.FP)
	}
	if c.Precision+c.Recall > 0 {
		c.F1 = 2 * c.Precision * c.Recall / (c.Precision + c.Recall)
	}
	if c.FP+c.TN > 0 {
		c.FPRate = float64(c.FP) / float64(c.FP+c.TN)
	}
	c.Accuracy = float64(c.TP+c.TN) / float64(c.Total)
}

func main() {
	n := flag.Int("n", 10000, "number of events")
	rate := flag.Float64("anomaly-rate", 0.05, "share of labeled anomalies")
	seed := flag.Int64("seed", 42, "rng seed")
	window := flag.Int("window", 50, "analyzer window")
	threshold := flag.Float64("threshold", 2.0, "z-score threshold")
	flag.Parse()

	stream, anomalies := gen(*n, *rate, *seed, *window)
	a := analytics.NewAnalyzer(*window, *threshold)
	c := confusion{Total: *n}
	for _, s := range stream {
		res := a.Push(s.Value)
		switch {
		case s.Anomaly && res.Anomaly:
			c.TP++
		case !s.Anomaly && res.Anomaly:
			c.FP++
		case s.Anomaly && !res.Anomaly:
			c.FN++
		default:
			c.TN++
		}
	}
	evaluate(&c)
	fmt.Printf("threshold=%.1f window=%d events=%d anomalies=%d seed=%d\n", *threshold, *window, *n, anomalies, *seed)
	fmt.Printf("TP=%d FP=%d FN=%d TN=%d\n", c.TP, c.FP, c.FN, c.TN)
	fmt.Printf("precision=%.4f recall=%.4f f1=%.4f accuracy=%.4f fp_rate=%.4f\n", c.Precision, c.Recall, c.F1, c.Accuracy, c.FPRate)
	b, _ := json.Marshal(c)
	fmt.Println(string(b))
}
