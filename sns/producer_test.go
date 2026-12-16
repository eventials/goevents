package sns

import (
	"fmt"
	"io/ioutil"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
)

func TestMain(m *testing.M) {
	logrus.SetOutput(ioutil.Discard)
	os.Exit(m.Run())
}

type fakeSNS struct {
	m         sync.Mutex
	published map[string][]string
	attempts  map[string]int
	respond   func(topic string, attempt int, hasAttributes bool) (int, string)
	block     chan struct{}
}

func newFakeSNS(t *testing.T, respond func(topic string, attempt int, hasAttributes bool) (int, string)) (*fakeSNS, *producer) {
	fake := &fakeSNS{
		published: map[string][]string{},
		attempts:  map[string]int{},
		respond:   respond,
	}

	server := httptest.NewServer(http.HandlerFunc(fake.serve))
	t.Cleanup(server.Close)

	sess := session.Must(session.NewSession(&aws.Config{
		Region:      aws.String("us-east-1"),
		Endpoint:    aws.String(server.URL),
		Credentials: credentials.NewStaticCredentials("key", "secret", ""),
		MaxRetries:  aws.Int(0),
	}))

	p := newProducerFromSession(ProducerConfig{Region: "us-east-1", PublishInterval: 10 * time.Millisecond}, sess).(*producer)

	return fake, p
}

func (f *fakeSNS) serve(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	if f.block != nil {
		<-f.block
	}

	topic := r.PostForm.Get("TopicArn")
	hasAttributes := r.PostForm.Get("MessageAttributes.entry.1.Name") != ""

	f.m.Lock()
	f.attempts[topic]++
	attempt := f.attempts[topic]
	f.m.Unlock()

	status, code := http.StatusOK, ""
	if f.respond != nil {
		status, code = f.respond(topic, attempt, hasAttributes)
	}

	if status != http.StatusOK {
		w.WriteHeader(status)
		fmt.Fprintf(w, `<ErrorResponse><Error><Type>Sender</Type><Code>%s</Code><Message>fake</Message></Error><RequestId>r</RequestId></ErrorResponse>`, code)
		return
	}

	f.m.Lock()
	f.published[topic] = append(f.published[topic], r.PostForm.Get("Message"))
	f.m.Unlock()

	fmt.Fprint(w, `<PublishResponse><PublishResult><MessageId>id</MessageId></PublishResult><ResponseMetadata><RequestId>r</RequestId></ResponseMetadata></PublishResponse>`)
}

func (f *fakeSNS) publishedTo(topic string) []string {
	f.m.Lock()
	defer f.m.Unlock()

	return append([]string{}, f.published[topic]...)
}

func (f *fakeSNS) attemptsOn(topic string) int {
	f.m.Lock()
	defer f.m.Unlock()

	return f.attempts[topic]
}

func waitClosed(t *testing.T, p *producer) {
	drained := p.NotifyClose()
	p.Close()

	select {
	case <-drained:
	case <-time.After(5 * time.Second):
		t.Fatal("producer did not finish closing")
	}
}

func TestDeniedTopicDoesNotBlockOtherTopics(t *testing.T) {
	fake, p := newFakeSNS(t, func(topic string, attempt int, hasAttributes bool) (int, string) {
		if topic == "denied" {
			return http.StatusForbidden, "AuthorizationError"
		}
		return http.StatusOK, ""
	})

	for i := 0; i < 5; i++ {
		p.Publish("denied", []byte(fmt.Sprintf("denied-%d", i)))
	}
	p.Publish("allowed", []byte("allowed"))

	assert.Eventually(t, func() bool { return len(fake.publishedTo("allowed")) == 1 }, time.Second, 5*time.Millisecond)
	assert.Eventually(t, func() bool { return fake.attemptsOn("denied") == 5*maxPermanentErrorAttempts }, 5*time.Second, 5*time.Millisecond)

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, 5*maxPermanentErrorAttempts, fake.attemptsOn("denied"))

	waitClosed(t, p)
}

func TestTransientErrorsAreRetriedUntilPublished(t *testing.T) {
	fake, p := newFakeSNS(t, func(topic string, attempt int, hasAttributes bool) (int, string) {
		if attempt <= maxPermanentErrorAttempts+2 {
			return http.StatusInternalServerError, "InternalError"
		}
		return http.StatusOK, ""
	})

	p.Publish("topic", []byte("payload"))

	assert.Eventually(t, func() bool { return len(fake.publishedTo("topic")) == 1 }, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, maxPermanentErrorAttempts+3, fake.attemptsOn("topic"))

	waitClosed(t, p)
}

func TestRejectedAttributesArePublishedWithout(t *testing.T) {
	fake, p := newFakeSNS(t, func(topic string, attempt int, hasAttributes bool) (int, string) {
		if hasAttributes {
			return http.StatusBadRequest, "InvalidParameter"
		}
		return http.StatusOK, ""
	})

	p.PublishWithAttributes("topic", []byte("payload"), map[string]string{"traceparent": "00-abc"})

	assert.Eventually(t, func() bool { return len(fake.publishedTo("topic")) == 1 }, time.Second, 5*time.Millisecond)
	assert.Equal(t, 2, fake.attemptsOn("topic"))

	waitClosed(t, p)
}

func TestMessagesKeepTheirOrderWithinATopic(t *testing.T) {
	fake, p := newFakeSNS(t, nil)

	for i := 0; i < 50; i++ {
		p.Publish("topic", []byte(fmt.Sprintf("%d", i)))
	}

	waitClosed(t, p)

	published := fake.publishedTo("topic")
	if assert.Len(t, published, 50) {
		for i, body := range published {
			assert.Equal(t, fmt.Sprintf("%d", i), body)
		}
	}
}

func TestCloseFlushesQueuedMessages(t *testing.T) {
	fake, p := newFakeSNS(t, nil)
	fake.block = make(chan struct{})

	for i := 0; i < 10; i++ {
		p.Publish("topic", []byte(fmt.Sprintf("%d", i)))
	}

	drained := p.NotifyClose()
	p.Close()
	close(fake.block)

	select {
	case <-drained:
	case <-time.After(5 * time.Second):
		t.Fatal("producer did not finish closing")
	}

	assert.Len(t, fake.publishedTo("topic"), 10)
}

func TestCloseStopsRetryingAFailingMessage(t *testing.T) {
	fake, p := newFakeSNS(t, func(topic string, attempt int, hasAttributes bool) (int, string) {
		return http.StatusInternalServerError, "InternalError"
	})

	p.Publish("topic", []byte("payload"))
	assert.Eventually(t, func() bool { return fake.attemptsOn("topic") >= 2 }, time.Second, 5*time.Millisecond)

	waitClosed(t, p)
	assert.Empty(t, fake.publishedTo("topic"))
}

func TestPublishAfterCloseDoesNotPanic(t *testing.T) {
	fake, p := newFakeSNS(t, nil)

	waitClosed(t, p)

	assert.NotPanics(t, func() {
		p.Publish("topic", []byte("late"))
		p.PublishWithAttributes("topic", []byte("late"), map[string]string{"a": "b"})
		p.Close()
	})
	assert.Empty(t, fake.publishedTo("topic"))
}

func TestPublishBlockedOnFullQueueIsReleasedByClose(t *testing.T) {
	fake, p := newFakeSNS(t, nil)
	fake.block = make(chan struct{})
	defer close(fake.block)

	released := make(chan struct{})
	go func() {
		for i := 0; i < topicQueueSize+2; i++ {
			p.Publish("topic", []byte("payload"))
		}
		close(released)
	}()

	select {
	case <-released:
		t.Fatal("publisher should block once the topic queue is full")
	case <-time.After(100 * time.Millisecond):
	}

	assert.NotPanics(t, p.Close)

	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not release the blocked publisher")
	}
}

func TestConcurrentPublishAndClose(t *testing.T) {
	_, p := newFakeSNS(t, nil)

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				p.Publish(fmt.Sprintf("topic-%d", i%4), []byte("payload"))
			}
		}(i)
	}

	time.Sleep(5 * time.Millisecond)
	waitClosed(t, p)
	wg.Wait()
}
