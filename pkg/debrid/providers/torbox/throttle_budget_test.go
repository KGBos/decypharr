package torbox

import (
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

func TestRequestdlPerMinute(t *testing.T) {
	for value, want := range map[string]float64{"": 60, "30/minute": 30, "nonsense": 60} {
		if got := requestdlPerMinute(config.Debrid{RequestdlBudget: value}, zerolog.Nop()); got != want {
			t.Errorf("requestdl_budget %q = %v, want %v", value, got, want)
		}
	}
}
