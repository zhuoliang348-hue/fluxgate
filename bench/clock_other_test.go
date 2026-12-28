//go:build !windows

package bench

import "time"

var epoch = time.Now()

func sampleNow() time.Duration { return time.Since(epoch) }
