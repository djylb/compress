package teststream

import (
	"errors"
	"testing"
	"testing/synctest"
)

type failingWriter struct {
	*Pipe
	err error
}

func (w failingWriter) Write(p []byte) (int, error) {
	n, err := w.Pipe.Write(p[:1])
	if err != nil {
		return n, err
	}
	return n, w.err
}

func TestTransferWriteFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := Pair()
		want := errors.New("write failed")
		err := transfer(failingWriter{a, want}, b, []byte("ab"))
		if !errors.Is(err, want) || !errors.Is(b.Cause(), want) {
			t.Fatalf("transfer returned %v, peer cancelled with %v", err, b.Cause())
		}
	})
}

func TestRoundTripWriteFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := Pair()
		want := errors.New("write failed")
		err := RoundTrip(failingWriter{a, want}, b, []byte("ab"), []byte("cd"))
		if !errors.Is(err, want) || !errors.Is(b.Cause(), want) {
			t.Fatalf("round trip returned %v, peer cancelled with %v", err, b.Cause())
		}
	})
}
