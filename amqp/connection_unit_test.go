package amqp

import (
	"testing"
	"time"

	amqplib "github.com/streadway/amqp"
)

// Regression: a failed redial used to store a nil connection, and the next
// openChannel call (producer setupTopology) panicked with a nil pointer.
func TestOpenChannelAfterFailedDialReturnsError(t *testing.T) {
	c := &connection{url: "amqp://guest:guest@127.0.0.1:1/", config: ConnectionConfig{ReconnectInterval: time.Millisecond}}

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

func TestReestablishNotificationDoesNotBlock(t *testing.T) {
	c := &connection{}
	r := c.NotifyReestablish()

	done := make(chan struct{})
	go func() {
		c.m.Lock()
		receivers := append([]chan bool(nil), c.reestablishs...)
		c.m.Unlock()
		for i := 0; i < 3; i++ { // more signals than the buffer holds
			for _, ch := range receivers {
				select {
				case ch <- true:
				default:
				}
			}
		}
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("notification blocked")
	}
	<-r
}
