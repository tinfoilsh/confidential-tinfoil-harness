//go:build !linux

package main

// confine sets no hard limits outside Linux, where the harness runs: on a
// developer's machine the soft memory limit and the harness's deadline bound
// a conversion.
func confine() error { return nil }
