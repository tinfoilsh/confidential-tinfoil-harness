//go:build !linux

package confine

// Outside Linux, where the enclave runs, soft Go memory limits and context
// deadlines bound workers on a developer's machine.

func Undumpable() error { return nil }

func DieWithParent(_ int) error { return nil }

func CloseExtraFiles(_ ...int) {}

func Converter(_, _ uint64) error { return nil }

func Archive(_ string, _ ...uint16) error { return nil }

func Worker(_ ...uint16) error { return nil }
