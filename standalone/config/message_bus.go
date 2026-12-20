package config

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go/aws/arn"
)

// MessageBusDestination selects one queue URL or topic ARN in an AWS region.
// Endpoint is an optional AWS service endpoint override, typically for tests.
type MessageBusDestination struct {
	QueueURL string
	TopicARN string
	Region   string
	Endpoint string
	// BodyEncoding defaults to UTF-8 text or JSON. Use "base64" for binary payloads.
	BodyEncoding string
}

func mergeMessageBus(target *map[string]MessageBusDestination, source map[string]MessageBusDestination) error {
	if len(source) == 0 {
		return nil
	}
	if *target == nil {
		*target = make(map[string]MessageBusDestination, len(source))
	}
	for name, destination := range source {
		if _, exists := (*target)[name]; exists {
			return fmt.Errorf("duplicate MessageBus destination %q", name)
		}
		(*target)[name] = destination
	}
	return nil
}

func (c *Config) validateMessageBus() error {
	for name, destination := range c.MessageBus {
		if name == "" || strings.TrimSpace(name) != name {
			return fmt.Errorf("MessageBus requires a nonempty destination name")
		}
		if (destination.QueueURL == "") == (destination.TopicARN == "") {
			return fmt.Errorf("MessageBus %q requires exactly one QueueURL or TopicARN", name)
		}
		if destination.Region == "" || strings.ContainsAny(destination.Region, " \r\n\t") {
			return fmt.Errorf("MessageBus %q requires an AWS Region", name)
		}
		if destination.BodyEncoding != "" && destination.BodyEncoding != "base64" {
			return fmt.Errorf("MessageBus %q has an unsupported BodyEncoding", name)
		}
		if destination.QueueURL != "" && !validMessageBusURL(destination.QueueURL, true) {
			return fmt.Errorf("MessageBus %q has an invalid QueueURL", name)
		}
		if destination.TopicARN != "" {
			topic, err := arn.Parse(destination.TopicARN)
			if err != nil || topic.Partition == "" || topic.Service != "sns" || topic.Region != destination.Region ||
				topic.AccountID == "" || topic.Resource == "" || strings.ContainsAny(topic.Resource, ":/ \t\r\n") {
				return fmt.Errorf("MessageBus %q requires an SNS TopicARN in its configured Region", name)
			}
		}
		if destination.Endpoint != "" && !validMessageBusURL(destination.Endpoint, false) {
			return fmt.Errorf("MessageBus %q has an invalid Endpoint", name)
		}
	}
	return nil
}

func validMessageBusURL(value string, queue bool) bool {
	parsed, err := url.Parse(value)
	return err == nil && (parsed.Scheme == "https" || parsed.Scheme == "http") &&
		(!queue || strings.Trim(parsed.Path, "/") != "") &&
		parsed.Hostname() != "" && parsed.User == nil && parsed.RawQuery == "" && parsed.Fragment == ""
}
