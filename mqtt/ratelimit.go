package mqtt

import (
	"time"

	"github.com/mstgnz/gomqtt/v2/rate"
)

const limitPoll = 10 * time.Millisecond

// Limits are the allowed operations per second. Zero switches a limit off.
type Limits struct {
	Connect   float64 // new connections per IP address
	Publish   float64 // PUBLISH packets per client
	Subscribe float64 // topic filters per client
	Burst     float64 // operations at once, as a multiple of the rate
}

func (l Limits) burst(perSecond float64) float64 {
	return max(1, perSecond*max(1, l.Burst))
}

func (l Limits) limiter(perSecond float64) *rate.Limiter {
	if perSecond <= 0 {
		return nil
	}
	return rate.New(perSecond, l.burst(perSecond))
}

func (l Limits) perClient() (publish, subscribe *rate.Limiter) {
	return l.limiter(l.Publish), l.limiter(l.Subscribe)
}

func (l Limits) perAddress() *rate.Keyed {
	return rate.NewKeyed(l.Connect, l.burst(l.Connect))
}
