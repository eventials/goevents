package sns

import (
	"sync"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/sns"
	"github.com/eventials/goevents/messaging"
	"github.com/sirupsen/logrus"
)

const (
	topicQueueSize = 1024

	// A few attempts ride out IAM propagation; after that a denied or missing topic
	// would only retry forever.
	maxPermanentErrorAttempts = 3
)

var permanentErrorCodes = map[string]bool{
	sns.ErrCodeAuthorizationErrorException:          true,
	sns.ErrCodeNotFoundException:                    true,
	sns.ErrCodeInvalidParameterException:            true,
	sns.ErrCodeInvalidParameterValueException:       true,
	sns.ErrCodeInvalidSecurityException:             true,
	sns.ErrCodeKMSAccessDeniedException:             true,
	sns.ErrCodeKMSDisabledException:                 true,
	sns.ErrCodeKMSInvalidStateException:             true,
	sns.ErrCodeKMSNotFoundException:                 true,
	sns.ErrCodeKMSOptInRequired:                     true,
	sns.ErrCodeEndpointDisabledException:            true,
	sns.ErrCodePlatformApplicationDisabledException: true,
}

type message struct {
	action     string
	data       []byte
	attributes map[string]*sns.MessageAttributeValue
}

type ProducerConfig struct {
	AccessKey       string
	SecretKey       string
	Region          string
	PublishInterval time.Duration
}

func (p *ProducerConfig) setDefaults() {
	if p.PublishInterval == 0 {
		p.PublishInterval = 2 * time.Second
	}
}

func (p *ProducerConfig) isValid() error {
	if p == nil {
		return ErrEmptyConfig
	}

	if p.Region == "" {
		return ErrEmptyRegion
	}

	return nil
}

// Each topic has its own queue and worker, so a topic that keeps failing only
// holds back its own messages.
type producer struct {
	config     ProducerConfig
	m          sync.Mutex
	sns        *sns.SNS
	queues     map[string]chan message
	done       chan struct{}
	publishers sync.WaitGroup
	workers    sync.WaitGroup
	closes     []chan bool
	closed     bool
	closeOnce  sync.Once
}

func newProducerFromSession(config ProducerConfig, sess *session.Session) messaging.Producer {
	return &producer{
		sns:    sns.New(sess),
		queues: make(map[string]chan message),
		done:   make(chan struct{}),
		config: config,
	}
}

func NewProducer(config ProducerConfig) (messaging.Producer, error) {
	if err := config.isValid(); err != nil {
		return nil, err
	}

	config.setDefaults()

	sess, err := session.NewSession(&aws.Config{
		Region: aws.String(config.Region),
	})
	if err != nil {
		return nil, err
	}

	if _, credErr := sess.Config.Credentials.Get(); credErr != nil {
		logrus.Info("[Producer] No ambient credentials found; falling back to static credentials.")
		if config.AccessKey == "" {
			return nil, ErrEmptyAccessKey
		}
		if config.SecretKey == "" {
			return nil, ErrEmptySecretKey
		}
		sess, err = session.NewSession(&aws.Config{
			Region:      aws.String(config.Region),
			Credentials: credentials.NewStaticCredentials(config.AccessKey, config.SecretKey, ""),
		})
		if err != nil {
			return nil, err
		}
	}

	return newProducerFromSession(config, sess), nil
}

func MustNewProducer(config ProducerConfig) messaging.Producer {
	p, err := NewProducer(config)

	if err != nil {
		panic(err)
	}

	return p
}

func (p *producer) Publish(action string, data []byte) {
	p.PublishWithAttributes(action, data, nil)
}

func (p *producer) PublishWithAttributes(action string, data []byte, attributes map[string]string) {
	var messageAttributes map[string]*sns.MessageAttributeValue
	for name, value := range attributes {
		// SNS rejects empty attribute values.
		if value == "" {
			continue
		}
		if messageAttributes == nil {
			messageAttributes = make(map[string]*sns.MessageAttributeValue, len(attributes))
		}
		messageAttributes[name] = &sns.MessageAttributeValue{
			DataType:    aws.String("String"),
			StringValue: aws.String(value),
		}
	}

	m := message{
		action:     action,
		data:       data,
		attributes: messageAttributes,
	}

	queue, ok := p.acquireQueue(action)
	if !ok {
		logrus.WithField("action", action).Error("Producer is closed, dropping message.")
		return
	}
	defer p.publishers.Done()

	select {
	case queue <- m:
		return
	default:
	}

	select {
	case queue <- m:
	case <-p.done:
		logrus.WithField("action", action).Error("Producer closed while the message waited for a full queue, dropping message.")
	}
}

// acquireQueue registers the caller in publishers, which Close waits on before
// closing the queues, so a queue is never written after it is closed.
func (p *producer) acquireQueue(action string) (chan message, bool) {
	p.m.Lock()
	defer p.m.Unlock()

	if p.closed {
		return nil, false
	}

	queue, ok := p.queues[action]
	if !ok {
		queue = make(chan message, topicQueueSize)
		p.queues[action] = queue
		p.workers.Add(1)
		go p.drainQueue(queue)
	}

	p.publishers.Add(1)

	return queue, true
}

func (p *producer) isClosed() bool {
	p.m.Lock()
	defer p.m.Unlock()

	return p.closed
}

func (p *producer) drainQueue(queue chan message) {
	defer p.workers.Done()

	for m := range queue {
		p.publishMessage(m)
	}
}

// publishMessage retries transient errors until the producer is closed. After
// Close, each queued message still gets one attempt.
func (p *producer) publishMessage(m message) {
	permanentFailures := 0

	for {
		output, err := p.sns.Publish(&sns.PublishInput{
			Message:           aws.String(string(m.data)),
			MessageAttributes: m.attributes,
			TopicArn:          aws.String(m.action),
		})

		if err == nil {
			logrus.WithFields(logrus.Fields{
				"message_id": aws.StringValue(output.MessageId),
			}).Debug("Successfully published message.")

			return
		}

		aerr, isAWSError := err.(awserr.Error)

		// Attributes are metadata: publish without them instead of retrying a rejected request forever.
		if isAWSError && m.attributes != nil &&
			(aerr.Code() == sns.ErrCodeInvalidParameterException || aerr.Code() == sns.ErrCodeInvalidParameterValueException) {
			logrus.WithFields(logrus.Fields{
				"action": m.action,
				"error":  err,
			}).Warn("SNS rejected the message attributes, publishing without them.")

			m.attributes = nil
			continue
		}

		logrus.WithFields(logrus.Fields{
			"action": m.action,
			"error":  err,
		}).Error("Failed to publish message.")

		if isAWSError && permanentErrorCodes[aerr.Code()] {
			permanentFailures++

			if permanentFailures >= maxPermanentErrorAttempts {
				logrus.WithFields(logrus.Fields{
					"action":   m.action,
					"error":    err,
					"attempts": permanentFailures,
				}).Error("Dropping message after a permanent publish error.")

				return
			}
		}

		if p.isClosed() {
			logrus.WithFields(logrus.Fields{
				"action": m.action,
				"error":  err,
			}).Error("Producer is closed, dropping message that failed to publish.")

			return
		}

		select {
		case <-time.After(p.config.PublishInterval):
		case <-p.done:
		}
	}
}

func (p *producer) NotifyClose() <-chan bool {
	receiver := make(chan bool, 1)

	p.m.Lock()
	p.closes = append(p.closes, receiver)
	p.m.Unlock()

	return receiver
}

func (p *producer) doClose() {
	p.m.Lock()
	p.closed = true
	close(p.done)
	p.m.Unlock()

	go p.flushAndNotify()
}

func (p *producer) flushAndNotify() {
	p.publishers.Wait()

	p.m.Lock()
	for _, queue := range p.queues {
		close(queue)
	}
	p.m.Unlock()

	p.workers.Wait()

	p.m.Lock()
	for _, c := range p.closes {
		c <- true
	}
	p.m.Unlock()
}

func (p *producer) Close() {
	p.closeOnce.Do(p.doClose)
}
