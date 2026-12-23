//go:build linux

package grpcserver

import (
	"fmt"
	"net"
	"os"
	"os/user"
	"strconv"
	"syscall"
)

func peerUIDOrSIDFromConn(rawConn net.Conn) (string, error) {
	uc, ok := rawConn.(*net.UnixConn)
	if !ok {
		return currentUIDOrSID()
	}
	sc, err := uc.SyscallConn()
	if err != nil {
		return "", fmt.Errorf("unix syscall conn: %w", err)
	}
	var cred *syscall.Ucred
	var sockErr error
	if ctrlErr := sc.Control(func(fd uintptr) {
		cred, sockErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED) //nolint:gosec // G115: fd fits in int on Linux.
	}); ctrlErr != nil {
		return "", fmt.Errorf("unix control fd: %w", ctrlErr)
	}
	if sockErr != nil {
		return "", fmt.Errorf("getsockopt SO_PEERCRED: %w", sockErr)
	}
	if cred == nil {
		return "", fmt.Errorf("nil SO_PEERCRED ucred")
	}
	return strconv.FormatUint(uint64(cred.Uid), 10), nil
}

func currentUIDOrSID() (string, error) {
	if uid := os.Getuid(); uid >= 0 {
		return strconv.Itoa(uid), nil
	}
	u, err := user.Current()
	if err != nil {
		return "", fmt.Errorf("lookup current user: %w", err)
	}
	return u.Uid, nil
}
