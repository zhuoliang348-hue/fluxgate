package bench

import (
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Go's Windows interrupt clock can report identical times for a burst of
// enqueues. QPC is monotonic and resolves sub-tick latency on this platform.
var (
	kernel    = windows.NewLazySystemDLL("kernel32.dll")
	counter   = kernel.NewProc("QueryPerformanceCounter")
	frequency = query(kernel.NewProc("QueryPerformanceFrequency"))
)

func query(proc *windows.LazyProc) int64 {
	var value int64
	if ok, _, err := proc.Call(uintptr(unsafe.Pointer(&value))); ok == 0 {
		panic(err)
	}
	return value
}

func sampleNow() time.Duration {
	n := query(counter)
	return time.Duration(n/frequency)*time.Second + time.Duration((n%frequency)*1e9/frequency)
}
