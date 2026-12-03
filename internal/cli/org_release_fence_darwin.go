package cli

import "golang.org/x/sys/unix"

// Darwin's CLOCK_MONOTONIC_RAW includes sleep (unlike CLOCK_UPTIME_RAW).
const orgFenceClock = unix.CLOCK_MONOTONIC_RAW

func orgFenceDevice(st *unix.Stat_t) uint64 { return uint64(uint32(st.Dev)) }
