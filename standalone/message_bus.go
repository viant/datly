package standalone

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/sns"
	"github.com/aws/aws-sdk-go/service/sqs"
	"github.com/viant/datly/standalone/config"
	"github.com/viant/xdatly/mbus"
)

// awsMessageBus owns fixed publish destinations. Its clients and destinations
// are prepared at server construction and shared by concurrent invocations.
type awsMessageBus map[string]*awsMessageDestination

// Reserved options use xDatly's existing WithAttribute contract. They map to
// top-level transport fields, keeping them out of consumer-visible attributes.
const (
	fifoGroupKey         = "datly.messageGroupId"
	fifoDeduplicationKey = "datly.messageDeduplicationId"
)

type awsMessageDestination struct {
	name     string
	queue    *sqs.SQS
	queueURL string
	topic    *sns.SNS
	topicARN string
	fifo     bool
	binary   bool
}

func newAWSMessageBus(configured map[string]config.MessageBusDestination) (mbus.Service, error) {
	source, err := session.NewSession()
	if err != nil {
		return nil, fmt.Errorf("initialize AWS message bus: %w", err)
	}
	type clientKey struct{ region, endpoint string }
	queueClients := map[clientKey]*sqs.SQS{}
	topicClients := map[clientKey]*sns.SNS{}
	result := make(awsMessageBus, len(configured))
	for name, destination := range configured {
		key := clientKey{destination.Region, destination.Endpoint}
		clientConfig := aws.NewConfig().WithRegion(key.region)
		if key.endpoint != "" {
			clientConfig.WithEndpoint(key.endpoint)
		}
		entry := &awsMessageDestination{
			name:   name,
			fifo:   strings.HasSuffix(destination.QueueURL, ".fifo") || strings.HasSuffix(destination.TopicARN, ".fifo"),
			binary: destination.BodyEncoding == "base64",
		}
		if destination.QueueURL != "" {
			client := queueClients[key]
			if client == nil {
				client = sqs.New(source, clientConfig)
				queueClients[key] = client
			}
			entry.queue, entry.queueURL = client, destination.QueueURL
		} else {
			client := topicClients[key]
			if client == nil {
				client = sns.New(source, clientConfig)
				topicClients[key] = client
			}
			entry.topic, entry.topicARN = client, destination.TopicARN
		}
		result[name] = entry
	}
	return result, nil
}

func (b awsMessageBus) Message(name string, data any, options ...mbus.Option) *mbus.Message {
	return newBusMessage(name, data, options)
}

func (b awsMessageBus) Destination(name string) (mbus.Service, bool) {
	destination, ok := b[name]
	if !ok {
		return nil, false
	}
	return destination, true
}

func (d *awsMessageDestination) Message(name string, data any, options ...mbus.Option) *mbus.Message {
	if name == "" {
		name = d.name
	}
	return newBusMessage(name, data, options)
}

func newBusMessage(name string, data any, options mbus.Options) *mbus.Message {
	message := &mbus.Message{Resource: name, Data: data}
	options.Apply(message)
	return message
}

func (b awsMessageBus) Push(ctx context.Context, message *mbus.Message) (*mbus.Confirmation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if message == nil {
		return nil, fmt.Errorf("message bus payload is required")
	}
	destination, ok := b[message.Resource]
	if !ok {
		return nil, fmt.Errorf("message bus destination is not configured")
	}
	return destination.Push(ctx, message)
}

func (destination *awsMessageDestination) Push(ctx context.Context, message *mbus.Message) (*mbus.Confirmation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if message == nil || message.Resource != destination.name {
		return nil, fmt.Errorf("message bus destination differs from the bound resource")
	}
	body, err := destination.messageBody(message.Data)
	if err != nil {
		return nil, fmt.Errorf("encode message bus payload: %w", err)
	}
	groupID, deduplicationID, attributes, err := destination.attributes(message)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	var id *string
	if destination.queue != nil {
		input := &sqs.SendMessageInput{
			QueueUrl: &destination.queueURL, MessageBody: &body,
			MessageGroupId: groupID, MessageDeduplicationId: deduplicationID,
		}
		if len(attributes) != 0 {
			input.MessageAttributes = make(map[string]*sqs.MessageAttributeValue, len(attributes))
			for name, value := range attributes {
				input.MessageAttributes[name] = &sqs.MessageAttributeValue{
					DataType: value.DataType, StringValue: value.StringValue, BinaryValue: value.BinaryValue,
				}
			}
		}
		response, sendErr := destination.queue.SendMessageWithContext(ctx, input)
		err = sendErr
		if response != nil {
			id = response.MessageId
		}
	} else {
		input := &sns.PublishInput{
			TopicArn: &destination.topicARN, Message: &body,
			MessageGroupId: groupID, MessageDeduplicationId: deduplicationID, MessageAttributes: attributes,
		}
		if message.Subject != "" {
			input.Subject = &message.Subject
		}
		response, publishErr := destination.topic.PublishWithContext(ctx, input)
		err = publishErr
		if response != nil {
			id = response.MessageId
		}
	}
	if err != nil {
		return nil, &publishError{destination: message.Resource, elapsed: time.Since(start), cause: errors.Join(err, ctx.Err())}
	}
	if aws.StringValue(id) == "" {
		return nil, fmt.Errorf("message bus destination %q returned no confirmation ID", message.Resource)
	}
	return &mbus.Confirmation{MessageID: *id}, nil
}

// Keep the SDK cause available to callers without printing response bodies.
type publishError struct {
	destination string
	elapsed     time.Duration
	cause       error
}

func (e *publishError) Unwrap() error { return e.cause }

func (e *publishError) Error() string {
	detail := fmt.Sprintf("publish to %q failed after %s", e.destination, e.elapsed)
	var failure awserr.RequestFailure
	if errors.As(e.cause, &failure) {
		return fmt.Sprintf("%s (HTTP %d, code %s, request %s)", detail, failure.StatusCode(), failure.Code(), failure.RequestID())
	}
	return detail
}

func (d awsMessageDestination) attributes(message *mbus.Message) (*string, *string, map[string]*sns.MessageAttributeValue, error) {
	if d.queue != nil && message.Subject != "" {
		return nil, nil, nil, fmt.Errorf("message subject requires an SNS topic")
	}
	var groupID, deduplicationID *string
	var attributes map[string]*sns.MessageAttributeValue
	for name, value := range message.Attributes {
		switch name {
		case fifoGroupKey, fifoDeduplicationKey:
			id, ok := value.(string)
			if !ok || id == "" {
				return nil, nil, nil, fmt.Errorf("message bus FIFO identifier requires a nonempty string")
			}
			if name == fifoGroupKey {
				groupID = aws.String(id)
			} else {
				deduplicationID = aws.String(id)
			}
		default:
			attribute, err := messageAttribute(value)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("encode message bus attribute: %w", err)
			}
			if attributes == nil {
				attributes = make(map[string]*sns.MessageAttributeValue, len(message.Attributes))
			}
			attributes[name] = attribute
		}
	}
	if d.fifo && groupID == nil {
		return nil, nil, nil, fmt.Errorf("FIFO destination requires a message group ID")
	}
	if !d.fifo && deduplicationID != nil {
		return nil, nil, nil, fmt.Errorf("deduplication ID requires a FIFO destination")
	}
	return groupID, deduplicationID, attributes, nil
}

func (d awsMessageDestination) messageBody(data any) (string, error) {
	if d.binary {
		raw, ok := data.([]byte)
		if !ok || len(raw) == 0 {
			return "", fmt.Errorf("base64 encoding requires nonempty bytes")
		}
		return base64.StdEncoding.EncodeToString(raw), nil
	}
	var body string
	switch value := data.(type) {
	case string:
		body = value
	case []byte:
		body = string(value)
	case json.RawMessage:
		if !json.Valid(value) {
			return "", fmt.Errorf("invalid raw JSON")
		}
		body = string(value)
	case nil:
		return "", fmt.Errorf("payload is required")
	default:
		raw, err := json.Marshal(data)
		if err != nil {
			return "", err
		}
		return string(raw), nil
	}
	if body == "" || !utf8.ValidString(body) {
		return "", fmt.Errorf("expected nonempty UTF-8 text")
	}
	for _, ch := range body {
		if ch < 0x20 && ch != '\t' && ch != '\n' && ch != '\r' || ch == 0xfffe || ch == 0xffff {
			return "", fmt.Errorf("non-text payload requires base64 encoding")
		}
	}
	return body, nil
}

func messageAttribute(data any) (*sns.MessageAttributeValue, error) {
	switch value := data.(type) {
	case string:
		return &sns.MessageAttributeValue{DataType: aws.String("String"), StringValue: aws.String(value)}, nil
	case []byte:
		return &sns.MessageAttributeValue{DataType: aws.String("Binary"), BinaryValue: value}, nil
	case json.Number, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		encoded, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		return &sns.MessageAttributeValue{DataType: aws.String("Number"), StringValue: aws.String(string(encoded))}, nil
	default:
		return nil, fmt.Errorf("unsupported AWS message attribute type %T", data)
	}
}
