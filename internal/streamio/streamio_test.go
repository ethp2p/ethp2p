package streamio

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/wire"
)

type fakeStream struct {
	mu          sync.Mutex
	deadlines   []time.Time
	cancelCodes []wire.Code
	onCancel    func()
}

func (s *fakeStream) SetReadDeadline(t time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deadlines = append(s.deadlines, t)
	return nil
}

func (s *fakeStream) SetWriteDeadline(t time.Time) error {
	return s.SetReadDeadline(t)
}

func (s *fakeStream) CancelRead(code wire.Code) {
	s.mu.Lock()
	s.cancelCodes = append(s.cancelCodes, code)
	cb := s.onCancel
	s.mu.Unlock()
	if cb != nil {
		cb()
	}
}

func (s *fakeStream) CancelWrite(code wire.Code) {
	s.CancelRead(code)
}

func (s *fakeStream) snapshot() (deadlines []time.Time, codes []wire.Code) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.deadlines...), append([]wire.Code(nil), s.cancelCodes...)
}

func TestWithReadAndWriteNormalReturn(t *testing.T) {
	for _, isWrite := range []bool{false, true} {
		s := &fakeStream{}
		var err error
		if isWrite {
			err = WithWrite(t.Context(), s, 100*time.Millisecond, nil, func() error { return nil })
		} else {
			err = WithRead(t.Context(), s, 100*time.Millisecond, nil, func() error { return nil })
		}
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		deadlines, codes := s.snapshot()
		if len(codes) != 0 {
			t.Fatalf("cancel codes = %v, want none", codes)
		}
		if len(deadlines) != 2 || deadlines[0].IsZero() || !deadlines[1].IsZero() {
			t.Fatalf("deadlines = %v, want [non-zero, zero]", deadlines)
		}
	}
}

func TestWithReadNoTimeoutDoesNotTouchDeadline(t *testing.T) {
	s := &fakeStream{}
	wantErr := errors.New("boom")
	err := WithRead(t.Context(), s, 0, nil, func() error { return wantErr })
	if !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}
	deadlines, codes := s.snapshot()
	if len(deadlines) != 0 || len(codes) != 0 {
		t.Fatalf("deadlines=%v codes=%v, want both empty", deadlines, codes)
	}
}

func TestWithReadPreCancelledContextSkipsFn(t *testing.T) {
	s := &fakeStream{}
	cause := errors.New("already dead")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(cause)

	called := false
	err := WithRead(ctx, s, time.Second, func(e error) wire.Code {
		if !errors.Is(e, cause) {
			t.Fatalf("codeFn err = %v, want %v", e, cause)
		}
		return wire.Refused
	}, func() error {
		called = true
		return nil
	})
	if called {
		t.Fatal("fn ran on pre-cancelled context")
	}
	if !errors.Is(err, cause) {
		t.Fatalf("err = %v, want %v", err, cause)
	}
	deadlines, codes := s.snapshot()
	if len(deadlines) != 0 {
		t.Fatalf("deadlines = %v, want empty", deadlines)
	}
	if len(codes) != 1 || codes[0] != wire.Refused {
		t.Fatalf("codes = %v, want [Refused]", codes)
	}
}

func TestWithWriteJoinsCancelCallbackAndMapsCause(t *testing.T) {
	cause := errors.New("redundant")
	redundant := wire.ProtocolCode(2)
	ctx, cancel := context.WithCancelCause(t.Context())

	cbStarted := make(chan struct{})
	cbRelease := make(chan struct{})
	s := &fakeStream{
		onCancel: func() {
			close(cbStarted)
			<-cbRelease
		},
	}

	fnStarted := make(chan struct{})
	fnErr := errors.New("io aborted")
	returned := make(chan error, 1)
	go func() {
		returned <- WithWrite(ctx, s, time.Second, func(e error) wire.Code {
			if errors.Is(e, cause) {
				return redundant
			}
			return wire.Unspecified
		}, func() error {
			close(fnStarted)
			<-cbStarted
			return fnErr
		})
	}()

	<-fnStarted
	cancel(cause)
	<-cbStarted

	select {
	case err := <-returned:
		t.Fatalf("WithWrite returned before cancel callback finished: %v", err)
	case <-time.After(15 * time.Millisecond):
	}

	close(cbRelease)
	err := <-returned
	if !errors.Is(err, fnErr) || !errors.Is(err, cause) {
		t.Fatalf("err = %v, want joined %v and %v", err, fnErr, cause)
	}
	deadlines, codes := s.snapshot()
	if len(codes) != 1 || codes[0] != redundant {
		t.Fatalf("codes = %v, want [%v]", codes, redundant)
	}
	if len(deadlines) != 2 || !deadlines[1].IsZero() {
		t.Fatalf("deadlines = %v, want cleared deadline after callback join", deadlines)
	}
}

type doRecorder struct {
	mu        sync.Mutex
	deadlines []time.Time
	causes    []error
	events    []string
	onCancel  func(error)
}

func (r *doRecorder) setDeadline(t time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deadlines = append(r.deadlines, t)
	if t.IsZero() {
		r.events = append(r.events, "clear-deadline")
	} else {
		r.events = append(r.events, "set-deadline")
	}
	return nil
}

func (r *doRecorder) cancel(err error) {
	r.mu.Lock()
	r.causes = append(r.causes, err)
	r.events = append(r.events, "cancel-start")
	cb := r.onCancel
	r.mu.Unlock()

	if cb != nil {
		cb(err)
	}

	r.mu.Lock()
	r.events = append(r.events, "cancel-end")
	r.mu.Unlock()
}

func (r *doRecorder) snapshot() (deadlines []time.Time, causes []error, events []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.deadlines), slices.Clone(r.causes), slices.Clone(r.events)
}

func TestDoNormalReturnWithTimeout(t *testing.T) {
	wantErr := errors.New("boom")
	for _, tc := range []struct {
		name    string
		fnErr   error
		wantErr error
	}{
		{name: "sets_and_clears_deadline"},
		{name: "propagates_fn_error", fnErr: wantErr, wantErr: wantErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &doRecorder{}
			err := Do(t.Context(), 100*time.Millisecond, rec.setDeadline, rec.cancel, func() error { return tc.fnErr })
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			deadlines, causes, events := rec.snapshot()
			if len(causes) != 0 {
				t.Fatalf("causes = %v, want none", causes)
			}
			if len(deadlines) != 2 || deadlines[0].IsZero() || !deadlines[1].IsZero() {
				t.Fatalf("deadlines = %v, want [non-zero, zero]", deadlines)
			}
			if !slices.Equal(events, []string{"set-deadline", "clear-deadline"}) {
				t.Fatalf("events = %v, want [set-deadline clear-deadline]", events)
			}
		})
	}

	t.Run("nil_callbacks_with_timeout", func(t *testing.T) {
		if err := Do(t.Context(), 100*time.Millisecond, nil, nil, func() error { return nil }); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

func TestDoZeroTimeoutLeavesDeadlineUntouched(t *testing.T) {
	for _, timeout := range []time.Duration{0, -time.Second} {
		rec := &doRecorder{}
		wantErr := errors.New("boom")
		err := Do(t.Context(), timeout, rec.setDeadline, rec.cancel, func() error { return wantErr })
		if !errors.Is(err, wantErr) {
			t.Fatalf("timeout=%v: err = %v, want %v", timeout, err, wantErr)
		}
		deadlines, causes, _ := rec.snapshot()
		if len(deadlines) != 0 || len(causes) != 0 {
			t.Fatalf("timeout=%v: deadlines=%v causes=%v, want both empty", timeout, deadlines, causes)
		}
	}
}

func TestDoPreCancelledContextSkipsFnAndInvokesOnCancel(t *testing.T) {
	for _, tc := range []struct {
		name         string
		withOnCancel bool
	}{
		{name: "invokes_onCancel", withOnCancel: true},
		{name: "nil_onCancel", withOnCancel: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &doRecorder{}
			cause := errors.New("already dead")
			ctx, cancel := context.WithCancelCause(t.Context())
			cancel(cause)

			var onCancel func(error)
			if tc.withOnCancel {
				onCancel = rec.cancel
			}
			called := false
			err := Do(ctx, time.Second, rec.setDeadline, onCancel, func() error {
				called = true
				return nil
			})
			if called {
				t.Fatal("fn ran on pre-cancelled context")
			}
			if !errors.Is(err, cause) {
				t.Fatalf("err = %v, want %v", err, cause)
			}
			deadlines, causes, _ := rec.snapshot()
			if len(deadlines) != 0 {
				t.Fatalf("deadlines = %v, want empty", deadlines)
			}
			if tc.withOnCancel && (len(causes) != 1 || !errors.Is(causes[0], cause)) {
				t.Fatalf("causes = %v, want [%v]", causes, cause)
			}
		})
	}
}

func TestDoMidCallCancelJoinsOnCancelBeforeClearingDeadline(t *testing.T) {
	cause := errors.New("redundant")
	fnErr := errors.New("io aborted")
	ctx, cancel := context.WithCancelCause(t.Context())

	cbStarted := make(chan struct{})
	cbRelease := make(chan struct{})
	release := sync.OnceFunc(func() { close(cbRelease) })

	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)
	t.Cleanup(release)

	rec := &doRecorder{
		onCancel: func(error) {
			close(cbStarted)
			<-cbRelease
		},
	}

	fnStarted := make(chan struct{})
	returned := make(chan error, 1)
	wg.Go(func() {
		returned <- Do(ctx, time.Second, rec.setDeadline, rec.cancel, func() error {
			close(fnStarted)
			<-cbStarted
			return fnErr
		})
	})

	<-fnStarted
	cancel(cause)
	<-cbStarted

	select {
	case err := <-returned:
		t.Fatalf("Do returned before onCancel finished: %v", err)
	case <-time.After(15 * time.Millisecond):
	}

	deadlinesBeforeRelease, _, eventsBeforeRelease := rec.snapshot()
	if len(deadlinesBeforeRelease) != 1 || deadlinesBeforeRelease[0].IsZero() {
		t.Fatalf("deadlines before onCancel finished = %v, want [non-zero]", deadlinesBeforeRelease)
	}
	if !slices.Equal(eventsBeforeRelease, []string{"set-deadline", "cancel-start"}) {
		t.Fatalf("events before release = %v, want [set-deadline cancel-start]", eventsBeforeRelease)
	}

	release()
	err := <-returned
	if !errors.Is(err, fnErr) || !errors.Is(err, cause) {
		t.Fatalf("err = %v, want joined %v and %v", err, fnErr, cause)
	}

	deadlines, causes, events := rec.snapshot()
	if len(causes) != 1 || !errors.Is(causes[0], cause) {
		t.Fatalf("causes = %v, want [%v]", causes, cause)
	}
	if len(deadlines) != 2 || deadlines[0].IsZero() || !deadlines[1].IsZero() {
		t.Fatalf("deadlines = %v, want [non-zero, zero]", deadlines)
	}
	if !slices.Equal(events, []string{"set-deadline", "cancel-start", "cancel-end", "clear-deadline"}) {
		t.Fatalf("events = %v, want [set-deadline cancel-start cancel-end clear-deadline]", events)
	}
}

func TestDoNilFnErrorOnCancelReturnsUnwrappedCause(t *testing.T) {
	assertUnwrappedCause := func(t *testing.T, err, cause error) {
		t.Helper()
		if !errors.Is(err, cause) {
			t.Fatalf("err = %v, want %v", err, cause)
		}
		if errors.Unwrap(err) != nil {
			t.Fatalf("err = %v has non-nil Unwrap(), want unwrapped cause", err)
		}
		if _, joined := errors.AsType[interface {
			error
			Unwrap() []error
		}](err); joined {
			t.Fatalf("err = %v is a joined error, want unwrapped cause", err)
		}
	}

	t.Run("with_callbacks", func(t *testing.T) {
		cause := errors.New("cancelled")
		ctx, cancel := context.WithCancelCause(t.Context())
		rec := &doRecorder{}

		err := Do(ctx, time.Second, rec.setDeadline, rec.cancel, func() error {
			cancel(cause)
			return nil
		})
		assertUnwrappedCause(t, err, cause)

		deadlines, causes, _ := rec.snapshot()
		if len(causes) != 1 || !errors.Is(causes[0], cause) {
			t.Fatalf("causes = %v, want [%v]", causes, cause)
		}
		if len(deadlines) != 2 || deadlines[0].IsZero() || !deadlines[1].IsZero() {
			t.Fatalf("deadlines = %v, want [non-zero, zero]", deadlines)
		}
	})

	t.Run("nil_callbacks", func(t *testing.T) {
		cause := errors.New("cancelled")
		ctx, cancel := context.WithCancelCause(t.Context())

		err := Do(ctx, time.Second, nil, nil, func() error {
			cancel(cause)
			return nil
		})
		assertUnwrappedCause(t, err, cause)
	})
}
