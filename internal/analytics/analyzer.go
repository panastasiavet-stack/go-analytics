package analytics

import (
	"math"
	"sync"
)

const (
	DefaultWindow    = 50
	DefaultThreshold = 2.0
)

type Result struct {
	Value   float64
	Mean    float64
	StdDev  float64
	ZScore  float64
	Anomaly bool
}

type Snapshot struct {
	WindowSize  int     `json:"window_size"`
	Filled      int     `json:"filled"`
	Mean        float64 `json:"mean"`
	StdDev      float64 `json:"stddev"`
	RollingAvg  float64 `json:"rolling_avg"`
	LastValue   float64 `json:"last_value"`
	LastZ       float64 `json:"last_z"`
	LastAnomaly bool    `json:"last_anomaly"`
}

type Analyzer struct {
	mu        sync.RWMutex
	window    int
	threshold float64
	ring      *Ring
}

func NewAnalyzer(window int, threshold float64) *Analyzer {
	if window < 1 {
		window = DefaultWindow
	}
	return &Analyzer{window: window, threshold: threshold, ring: NewRing(window)}
}

func Mean(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sum := 0.0
	for _, v := range values {
		sum += v
	}
	return sum / float64(len(values))
}

func StdDev(values []float64, mean float64) float64 {
	if len(values) == 0 {
		return 0
	}
	acc := 0.0
	for _, v := range values {
		d := v - mean
		acc += d * d
	}
	return math.Sqrt(acc / float64(len(values)))
}

func (a *Analyzer) evaluate(value float64, history []float64) Result {
	mean := Mean(history)
	sd := StdDev(history, mean)
	res := Result{Value: value, Mean: mean, StdDev: sd}
	switch {
	case len(history) < 2:
		res.ZScore = 0
		res.Anomaly = false
	case sd == 0:
		res.ZScore = 0
		res.Anomaly = value != mean
	default:
		res.ZScore = (value - mean) / sd
		res.Anomaly = math.Abs(res.ZScore) > a.threshold
	}
	return res
}

func (a *Analyzer) Push(value float64) Result {
	a.mu.Lock()
	defer a.mu.Unlock()
	res := a.evaluate(value, a.ring.Values())
	a.ring.Push(value)
	return res
}

func (a *Analyzer) Snapshot() Snapshot {
	a.mu.RLock()
	defer a.mu.RUnlock()
	vals := a.ring.Values()
	mean := Mean(vals)
	s := Snapshot{
		WindowSize: a.window,
		Filled:     len(vals),
		Mean:       mean,
		StdDev:     StdDev(vals, mean),
		RollingAvg: mean,
	}
	if last, ok := a.ring.Last(); ok {
		s.LastValue = last
		res := a.evaluate(last, vals[:len(vals)-1])
		s.LastZ = res.ZScore
		s.LastAnomaly = res.Anomaly
	}
	return s
}

func (a *Analyzer) Filled() int {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.ring.Len()
}

func (a *Analyzer) Window() int {
	return a.window
}

func (a *Analyzer) Threshold() float64 {
	return a.threshold
}
