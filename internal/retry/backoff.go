package retry

import "time"

func Backoff(attempt int, base, max time.Duration) time.Duration {
	if attempt <= 0 {
		return base
	}

	d := base
	for range attempt - 1 {
		if d >= max {
			return max
		}
		d *= 2
	}
	return min(d, max)
}

func Jitter(d time.Duration, rnd func() float64) time.Duration {
	return time.Duration(float64(d) * rnd())
}
