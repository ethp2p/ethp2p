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

// Do binds ctx cancellation and an optional timeout (> 0) to fn using
// setDeadline and onCancel callbacks, either of which may be nil.
//
// If ctx is already cancelled on entry, onCancel is invoked with
// context.Cause(ctx) and that cause is returned without modifying the deadline
// or calling fn. Otherwise, any running onCancel callback is stopped and joined
// before clearing the deadline on exit; if ctx cancels during fn, Do returns
// context.Cause(ctx) when fn returns nil, or errors.Join(err, cause).
func Do(
	ctx context.Context,
	timeout time.Duration,
	setDeadline func(time.Time) error,
	onCancel func(error),
	fn func() error,
) error {
	if ctx.Err() != nil {
		cause := context.Cause(ctx)
		if onCancel != nil {
			onCancel(cause)
		}
		return cause
	}
	if timeout > 0 && setDeadline != nil {
		_ = setDeadline(time.Now().Add(timeout))
	}
	var cancelled bool
	done := make(chan struct{})
	stopAfter := context.AfterFunc(ctx, func() {
		defer close(done)
		cancelled = true
		if onCancel != nil {
			onCancel(context.Cause(ctx))
		}
	})
	stop := sync.OnceFunc(func() {
		if !stopAfter() {
			<-done
		}
	})
	defer func() {
		stop()
		if timeout > 0 && setDeadline != nil {
			_ = setDeadline(time.Time{})
		}
	}()

	err := fn()
	stop()
	if ctx.Err() != nil {
		cause := context.Cause(ctx)
		if !cancelled && onCancel != nil {
			onCancel(cause)
		}
		if err == nil {
			return cause
		}
		return errors.Join(err, cause)
	}
	return err
}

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
	return Do(ctx, timeout, s.SetReadDeadline, cancelWithCode(codeFn, s.CancelRead), fn)
}

// WithWrite binds ctx cancellation and an optional timeout (> 0) to s for the
// duration of fn. If ctx cancels before or during fn, s.CancelWrite is called
// with codeFn(context.Cause(ctx)). Any running cancel callback is stopped and
// joined before clearing the write deadline on exit.
func WithWrite(ctx context.Context, s WriteCanceller, timeout time.Duration, codeFn func(error) wire.Code, fn func() error) error {
	return Do(ctx, timeout, s.SetWriteDeadline, cancelWithCode(codeFn, s.CancelWrite), fn)
}

func cancelWithCode(codeFn func(error) wire.Code, cancelStream func(wire.Code)) func(error) {
	if codeFn == nil {
		codeFn = defaultCode
	}
	return func(cause error) {
		cancelStream(codeFn(cause))
	}
}

func defaultCode(error) wire.Code { return wire.Unspecified }
