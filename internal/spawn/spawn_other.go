//go:build !linux

package spawn

import (
	"errors"
	"syscall"
)

func Check(_, _ uint32) error {
	return errors.New("unique worker user ids require Linux capabilities")
}

func FrontProcAttr(_, _ uint32) *syscall.SysProcAttr { return nil }

func childProcAttr(_ uint32) *syscall.SysProcAttr { return nil }
