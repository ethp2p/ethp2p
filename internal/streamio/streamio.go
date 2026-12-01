// Package streamio binds context cancellation and deadlines to ethp2p/QUIC
// streams whose read and write methods do not auto-cancel on error.
package streamio

import (
	"context"
	"errors"
	"sync"
	"time"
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
