package runtime

import "math"

func round(v float64) float64 { return math.Round(v*1000) / 1000 }
func sqrt(v float64) float64  { return math.Sqrt(v) }
