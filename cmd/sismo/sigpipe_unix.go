//go:build unix

package main

import (
	"os/signal"
	"syscall"
)

func ignoreSigpipe() {
	// M13: Ignore SIGPIPE so writes to a closed stdout pipe return syscall.EPIPE
	// and reach the CLI/MCP write-error path (exit 1) instead of terminating with signal 13.
	signal.Ignore(syscall.SIGPIPE)
}
