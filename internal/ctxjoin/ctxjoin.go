package ctxjoin

import "context"

func noop() {}

// Join returns a context cancelled when either primary or secondary cancels,
// preserving primary's values/deadlines and secondary's cancellation cause.
func Join(primary, secondary context.Context) (context.Context, func()) {
	if primary == secondary || secondary.Done() == nil || primary.Err() != nil {
		return primary, noop
	}
	if primary == context.Background() || primary == context.TODO() {
		return secondary, noop
	}
	joined, cancel := context.WithCancelCause(primary)
	if secondary.Err() != nil {
		cancel(context.Cause(secondary))
		return joined, noop
	}
	stop := context.AfterFunc(secondary, func() { cancel(context.Cause(secondary)) })
	return joined, func() { stop(); cancel(nil) }
}
