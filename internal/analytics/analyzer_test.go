package analytics

import (
	"math"
	"sync"
	"testing"
)

func almost(a, b float64) bool {
	return math.Abs(a-b) < 1e-9
}

func TestRingPushOrder(t *testing.T) {
	r := NewRing(4)
	for _, v := range []float64{10, 20, 30, 40} {
		r.Push(v)
	}
	got := r.Values()
	if len(got) != 4 {
		t.Fatalf("len = %d, want 4", len(got))
	}
	for i, want := range []float64{10, 20, 30, 40} {
		if !almost(got[i], want) {
			t.Fatalf("got[%d] = %v, want %v", i, got[i], want)
		}
	}
}

func TestRingWraparound(t *testing.T) {
	r := NewRing(3)
	for _, v := range []float64{1, 2, 3, 4, 5} {
		r.Push(v)
	}
	got := r.Values()
	if len(got) != 3 || !almost(got[0], 3) || !almost(got[2], 5) {
		t.Fatalf("unexpected window: %v", got)
	}
	if r.Len() != 3 || r.Cap() != 3 {
		t.Fatalf("len=%d cap=%d", r.Len(), r.Cap())
	}
}

func TestMeanAndStdDev(t *testing.T) {
	xs := []float64{2, 4, 6}
	if !almost(Mean(xs), 4) {
		t.Fatalf("mean = %v", Mean(xs))
	}
	if !almost(StdDev(xs, 4), math.Sqrt(8.0/3.0)) {
		t.Fatalf("stddev = %v", StdDev(xs, 4))
	}
	if !almost(StdDev(nil, 0), 0) || !almost(Mean(nil), 0) {
		t.Fatal("empty input must give zero stats")
	}
}

func TestWarmupNoFalsePositive(t *testing.T) {
	a := NewAnalyzer(50, 2.0)
	if a.Push(120).Anomaly {
		t.Fatal("first event must not be an anomaly")
	}
	if a.Push(125).Anomaly {
		t.Fatal("second event must not be an anomaly")
	}
}

func TestSigmaZeroFlatWindow(t *testing.T) {
	a := NewAnalyzer(50, 2.0)
	for i := 0; i < 10; i++ {
		a.Push(150)
	}
	res := a.Push(400)
	if !res.Anomaly {
		t.Fatal("spike on flat window must be detected")
	}
	if res.ZScore != 0 {
		t.Fatalf("z = %v, want 0 for sigma zero", res.ZScore)
	}
	if a.Push(150).Anomaly {
		t.Fatal("value equal to mean on flat window is not an anomaly")
	}
}

func TestSpikeDetection(t *testing.T) {
	a := NewAnalyzer(50, 2.0)
	for i := 0; i < 50; i++ {
		a.Push(100 + float64(i%7)*4)
	}
	res := a.Push(160)
	if !res.Anomaly {
		t.Fatalf("spike not detected: z = %v", res.ZScore)
	}
	if res.ZScore <= 2 {
		t.Fatalf("z = %v, want above threshold", res.ZScore)
	}
}

func TestWindowUsesLastFifty(t *testing.T) {
	a := NewAnalyzer(50, 2.0)
	for i := 0; i < 80; i++ {
		a.Push(float64(i))
	}
	s := a.Snapshot()
	if s.Filled != 50 {
		t.Fatalf("filled = %d, want 50", s.Filled)
	}
	if !almost(s.Mean, 54.5) {
		t.Fatalf("mean = %v, want 54.5", s.Mean)
	}
}

func TestConcurrentPush(t *testing.T) {
	a := NewAnalyzer(50, 2.0)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				a.Push(float64(i + g))
			}
		}(g)
	}
	wg.Wait()
	if a.Snapshot().Filled != 50 {
		t.Fatal("window must stay bounded under concurrency")
	}
}
