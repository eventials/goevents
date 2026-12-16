package amqp

import (
	"net"
	"testing"
	"time"

	amqplib "github.com/streadway/amqp"
)

// unreachableURL points to a local port that was just released, so the dial
// is refused immediately instead of waiting for a connect timeout.
func unreachableURL(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return "amqp://guest:guest@" + addr + "/"
}

// Regression: a failed redial used to store a nil connection, and the next
// openChannel call (producer setupTopology) panicked with a nil pointer.
func TestOpenChannelAfterFailedDialReturnsError(t *testing.T) {
	c := &connection{url: unreachableURL(t)}

	if err := c.dial(); err == nil {
		t.Fatal("expected dial to fail")
	}

	if c.connection != nil {
		t.Fatal("failed dial must not overwrite the connection")
	}

	ch, err := c.openChannel()
	if err != amqplib.ErrClosed || ch != nil {
		t.Fatalf("expected ErrClosed and nil channel, got %v, %v", ch, err)
	}
}

// A failed dial must keep the previous connection (same pointer), not replace it.
func TestFailedDialPreservesExistingConnection(t *testing.T) {
	sentinel := &amqplib.Connection{}
	c := &connection{url: unreachableURL(t), connection: sentinel}

	if err := c.dial(); err == nil {
		t.Fatal("expected dial to fail")
	}

	if c.connection != sentinel {
		t.Fatal("failed dial replaced the existing connection")
	}
}

// notifyReestablished is the code used by handleConnectionClose. With every
// receiver buffer already full it must return instead of blocking.
func TestNotifyReestablishedDoesNotBlockWhenBufferIsFull(t *testing.T) {
	c := &connection{}
	r1 := c.NotifyReestablish()
	r2 := c.NotifyReestablish()

	done := make(chan struct{})
	go func() {
		for i := 0; i < 3; i++ { // more signals than the buffer (1) holds
			c.notifyReestablished()
		}
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("notifyReestablished blocked with a full receiver buffer")
	}

	for _, r := range []<-chan bool{r1, r2} {
		select {
		case <-r:
		default:
			t.Fatal("receiver did not get the reestablish signal")
		}
	}
}
