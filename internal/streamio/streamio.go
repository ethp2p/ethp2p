// Package streamio binds context cancellation and deadlines to ethp2p/QUIC
// streams whose read and write methods do not auto-cancel on error.
package streamio

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p/wire"
)

// ReadCanceller is a readable stream whose deadline and read cancellation can
// be bound to a context.
type ReadCanceller interface {
	SetReadDeadline(time.Time) error
	CancelRead(wire.Code)
}

// WriteCanceller is a writable stream whose deadline and write cancellation can
// be bound to a context.
type WriteCanceller interface {
	SetWriteDeadline(time.Time) error
	CancelWrite(wire.Code)
}

// WithRead binds ctx cancellation and an optional timeout (> 0) to s for the
// duration of fn. If ctx cancels before or during fn, s.CancelRead is called
// with codeFn(context.Cause(ctx)). Any running cancel callback is stopped and
// joined before clearing the read deadline on exit.
func WithRead(ctx context.Context, s ReadCanceller, timeout time.Duration, codeFn func(error) wire.Code, fn func() error) error {
	return withCancel(ctx, timeout, codeFn, s.SetReadDeadline, s.CancelRead, fn)
}

// WithWrite binds ctx cancellation and an optional timeout (> 0) to s for the
// duration of fn. If ctx cancels before or during fn, s.CancelWrite is called
// with codeFn(context.Cause(ctx)). Any running cancel callback is stopped and
// joined before clearing the write deadline on exit.
func WithWrite(ctx context.Context, s WriteCanceller, timeout time.Duration, codeFn func(error) wire.Code, fn func() error) error {
	return withCancel(ctx, timeout, codeFn, s.SetWriteDeadline, s.CancelWrite, fn)
}

func withCancel(
	ctx context.Context,
	timeout time.Duration,
	codeFn func(error) wire.Code,
	setDeadline func(time.Time) error,
	cancelStream func(wire.Code),
	fn func() error,
) error {
	if codeFn == nil {
		codeFn = defaultCode
	}
	if ctx.Err() != nil {
		cause := context.Cause(ctx)
		cancelStream(codeFn(cause))
		return cause
	}
	if timeout > 0 {
		_ = setDeadline(time.Now().Add(timeout))
	}
	var cancelled bool
	done := make(chan struct{})
	stopAfter := context.AfterFunc(ctx, func() {
		defer close(done)
		cancelled = true
		cancelStream(codeFn(context.Cause(ctx)))
	})
	stop := sync.OnceFunc(func() {
		if !stopAfter() {
			<-done
		}
	})
	defer func() {
		stop()
		if timeout > 0 {
			_ = setDeadline(time.Time{})
		}
	}()

	err := fn()
	stop()
	if ctx.Err() != nil {
		cause := context.Cause(ctx)
		if !cancelled {
			cancelStream(codeFn(cause))
		}
		if err == nil {
			return cause
		}
		return errors.Join(err, cause)
	}
	return err
}

func defaultCode(error) wire.Code { return wire.Unspecified }
