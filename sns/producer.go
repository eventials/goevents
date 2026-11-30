package sns

import (
	"sync"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/sns"
	"github.com/eventials/goevents/messaging"
	"github.com/sirupsen/logrus"
)

type message struct {
	action     string
	data       []byte
	attributes map[string]string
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

type producer struct {
	config        ProducerConfig
	m             sync.Mutex
	sns           *sns.SNS
	internalQueue chan message
	closes        []chan bool
	closed        bool
	closeOnce     sync.Once
}

func newProducerFromSession(config ProducerConfig, sess *session.Session) messaging.Producer {
	p := &producer{
		sns:           sns.New(sess),
		internalQueue: make(chan message),
		config:        config,
		closed:        false,
	}

	go p.drainInternalQueue()

	return p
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
	p.internalQueue <- message{
		action:     action,
		data:       data,
		attributes: attributes,
	}
}

func (p *producer) isClosed() bool {
	p.m.Lock()
	defer p.m.Unlock()

	return p.closed
}

func (p *producer) drainInternalQueue() {
	for m := range p.internalQueue {
		var attributes map[string]*sns.MessageAttributeValue
		for name, value := range m.attributes {
			// SNS rejects empty values, and a rejected message is retried forever.
			if value == "" {
				continue
			}
			if attributes == nil {
				attributes = make(map[string]*sns.MessageAttributeValue, len(m.attributes))
			}
			attributes[name] = &sns.MessageAttributeValue{
				DataType:    aws.String("String"),
				StringValue: aws.String(value),
			}
		}

		retry := true

		for retry && !p.isClosed() {
			output, err := p.sns.Publish(&sns.PublishInput{
				Message:           aws.String(string(m.data)),
				MessageAttributes: attributes,
				TopicArn:          aws.String(m.action),
			})

			if err != nil {
				logrus.WithFields(logrus.Fields{
					"message": m,
					"error":   err,
				}).Error("Failed to publish message.")

				time.Sleep(p.config.PublishInterval)
			} else {
				logrus.WithFields(logrus.Fields{
					"message_id": output.MessageId,
				}).Debug("Successfully published message.")

				retry = false
			}
		}
	}

	p.m.Lock()
	for _, c := range p.closes {
		c <- true
	}
	p.m.Unlock()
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
	defer p.m.Unlock()

	p.closed = true

	close(p.internalQueue)
}

func (p *producer) Close() {
	p.closeOnce.Do(p.doClose)
}
