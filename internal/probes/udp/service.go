package udp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"syscall"
	"time"

	probeHttp "github.com/opsway-io/monitoring/internal/probes/http"
)

type Service interface {
	Probe(ctx context.Context, target string, timeout time.Duration) (*probeHttp.Result, error)
}

type ServiceImpl struct{}

func NewService() Service {
	return &ServiceImpl{}
}

func (s *ServiceImpl) Probe(ctx context.Context, target string, timeout time.Duration) (*probeHttp.Result, error) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	start := time.Now()

	var d net.Dialer
	d.Timeout = timeout
	conn, err := d.DialContext(ctx, "udp", target)
	if err != nil {
		return nil, fmt.Errorf("udp dial failed: %w", err)
	}
	defer conn.Close()

	deadline := time.Now().Add(timeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	_ = conn.SetDeadline(deadline)

	// Send a minimal UDP probe datagram and wait briefly for either a response
	// or an ICMP port-unreachable error (ECONNREFUSED).
	if _, err := conn.Write([]byte("opsway-udp-ping")); err != nil {
		return nil, fmt.Errorf("udp write failed: %w", err)
	}

	readWait := timeout
	if readWait > 2*time.Second {
		readWait = 2 * time.Second
	}
	_ = conn.SetReadDeadline(time.Now().Add(readWait))

	buf := make([]byte, 512)
	n, readErr := conn.Read(buf)
	duration := time.Since(start)

	if readErr != nil {
		if errors.Is(readErr, syscall.ECONNREFUSED) {
			return nil, fmt.Errorf("udp port unreachable: %w", readErr)
		}
		var netErr net.Error
		if !(errors.As(readErr, &netErr) && netErr.Timeout()) {
			return nil, fmt.Errorf("udp read failed: %w", readErr)
		}
		// UDP services often do not echo arbitrary datagrams; timeout without ICMP
		// port-unreachable indicates the socket accepted the packet (open|filtered).
	}

	body := []byte("OK")
	if n > 0 {
		body = buf[:n]
	}

	return &probeHttp.Result{
		Timing: probeHttp.Timing{
			Phases: probeHttp.TimingPhases{
				TCPConnection: duration,
				Total:         duration,
			},
		},
		Response: probeHttp.Response{
			StatusCode: 200,
			Body:       body,
		},
	}, nil
}
