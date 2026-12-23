//go:build !linux

package grpcserver

import (
	"fmt"
	"net"
	"os"
	"os/user"
	"strconv"
)

func peerUIDOrSIDFromConn(_ net.Conn) (string, error) {
	return currentUIDOrSID()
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
