// TINYGO: The hooks called from server.go. See server_wasip3.go for wasip3.

//go:build !wasip3

package http

import (
	"context"
	"net"
)

func listen(addr string) (net.Listener, error) {
	return net.Listen("tcp", addr)
}

func (srv *Server) platformServe(l net.Listener, ctx context.Context) error {
	return nil
}
