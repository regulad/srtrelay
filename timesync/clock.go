package timesync

import (
	"errors"
	"log/slog"
	"strings"
)

// CheckClock logs whether a time client disciplines the system clock, which maxClockOffset
// measures streams against. Alignment doesn't depend on it: an error in the relay's clock
// shifts every stream's latency alike.
func CheckClock() {
	log := slog.With("component", "timesync")
	problems, attrs, err := clockProblems()
	switch {
	case errors.Is(err, errors.ErrUnsupported):
		log.Warn("can't tell if the clock is being disciplined on this platform, maxClockOffset could be inaccurate; check your OS's guidance on timekeeping")
	case err != nil:
		log.Warn("can't tell if the clock is being disciplined, maxClockOffset could be inaccurate", "error", err)
	case len(problems) > 0:
		log.Warn("the clock isn't being disciplined, maxClockOffset could be inaccurate",
			append([]any{"problems", strings.Join(problems, "; ")}, attrs...)...)
	default:
		log.Info("the clock is being disciplined", attrs...)
	}
}
