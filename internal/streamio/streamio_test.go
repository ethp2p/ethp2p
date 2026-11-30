package streamio

import (
	"context"
	"errors"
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
