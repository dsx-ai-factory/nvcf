package main

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

func TestRunGatewayStartResult(t *testing.T) {
	startErr := errors.New("gateway start failed")

	tests := []struct {
		name     string
		startErr error
		wantErr  error
	}{
		{
			name:     "regular start error",
			startErr: startErr,
			wantErr:  startErr,
		},
		{
			name:     "server closed",
			startErr: http.ErrServerClosed,
			wantErr:  nil,
		},
		{
			name:     "clean start result",
			startErr: nil,
			wantErr:  nil,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			const addr = "127.0.0.1:18080"

			addrCh := make(chan string, 1)
			shutdownCalled := make(chan struct{}, 1)

			err := runGateway(
				context.Background(),
				addr,
				time.Second,
				func(gotAddr string) error {
					addrCh <- gotAddr
					return tt.startErr
				},
				func(context.Context) error {
					shutdownCalled <- struct{}{}
					return nil
				},
			)

			if gotAddr := <-addrCh; gotAddr != addr {
				t.Fatalf("start address = %q, want %q", gotAddr, addr)
			}

			select {
			case <-shutdownCalled:
				t.Fatal("shutdown was called after start returned")
			default:
			}

			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("runGateway() error = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("runGateway() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestRunGatewayCancellationAndShutdown(t *testing.T) {
	startErr := errors.New("start failed after cancellation")
	shutdownErr := errors.New("shutdown failed")

	tests := []struct {
		name        string
		shutdownErr error
		startErr    error
		wantErr     error
	}{
		{
			name:        "shutdown error",
			shutdownErr: shutdownErr,
			startErr:    startErr,
			wantErr:     shutdownErr,
		},
		{
			name:        "shutdown server closed",
			shutdownErr: http.ErrServerClosed,
			startErr:    nil,
			wantErr:     nil,
		},
		{
			name:        "start error after cancellation",
			shutdownErr: nil,
			startErr:    startErr,
			wantErr:     startErr,
		},
		{
			name:        "start server closed after cancellation",
			shutdownErr: nil,
			startErr:    http.ErrServerClosed,
			wantErr:     nil,
		},
	}

	const (
		addr    = "127.0.0.1:18081"
		timeout = time.Hour
	)

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			started := make(chan struct{})
			release := make(chan struct{})
			exited := make(chan struct{})
			addrCh := make(chan string, 1)
			shutdownCtxCh := make(chan context.Context, 1)

			start := func(gotAddr string) error {
				addrCh <- gotAddr
				close(started)
				<-release
				close(exited)
				return tt.startErr
			}

			shutdown := func(shutdownCtx context.Context) error {
				shutdownCtxCh <- shutdownCtx
				close(release)
				return tt.shutdownErr
			}

			cancelDone := make(chan struct{})
			go func() {
				defer close(cancelDone)
				<-started
				cancel()
			}()

			err := runGateway(ctx, addr, timeout, start, shutdown)

			<-cancelDone
			<-exited

			if gotAddr := <-addrCh; gotAddr != addr {
				t.Fatalf("start address = %q, want %q", gotAddr, addr)
			}

			shutdownCtx := <-shutdownCtxCh
			deadline, ok := shutdownCtx.Deadline()
			if !ok {
				t.Fatal("shutdown context has no deadline")
			}
			remaining := time.Until(deadline)
			if remaining <= 0 || remaining > timeout {
				t.Fatalf("shutdown context remaining duration = %v, want in (0, %v]", remaining, timeout)
			}
			if !errors.Is(shutdownCtx.Err(), context.Canceled) {
				t.Fatalf("shutdown context error = %v, want context.Canceled", shutdownCtx.Err())
			}

			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("runGateway() error = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("runGateway() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestShutdownTimeout(t *testing.T) {
	tests := []struct {
		name string
		in   time.Duration
		want time.Duration
	}{
		{
			name: "zero uses default",
			in:   0,
			want: defaultGatewayShutdownTimeout,
		},
		{
			name: "negative uses default",
			in:   -time.Second,
			want: defaultGatewayShutdownTimeout,
		},
		{
			name: "positive uses configured",
			in:   7 * time.Second,
			want: 7 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := shutdownTimeout(tt.in); got != tt.want {
				t.Fatalf("shutdownTimeout(%v) = %v, want %v", tt.in, got, tt.want)
			}
		})
	}
}
