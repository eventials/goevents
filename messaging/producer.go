package messaging

type Producer interface {
	Publish(action string, data []byte)
	PublishWithAttributes(action string, data []byte, attributes map[string]string)
	NotifyClose() <-chan bool
	Close()
}
