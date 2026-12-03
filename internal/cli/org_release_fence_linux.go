package cli

import "golang.org/x/sys/unix"

const orgFenceClock = unix.CLOCK_BOOTTIME

func orgFenceDevice(st *unix.Stat_t) uint64 { return uint64(st.Dev) }
