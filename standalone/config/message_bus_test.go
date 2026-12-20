package config_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/viant/datly/standalone/config"
)

func TestMessageBusDependenciesAndConstants(t *testing.T) {
	root := t.TempDir()
	write := func(name, contents string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, name), []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("env.yaml", "Region: us-east-1\nHost: http://localhost:4566\n")
	write("topics.json", `{"MessageBus":{"exports":{"Region":"$Region","TopicARN":"arn:aws:sns:$Region:123456789012:exports"}}}`)
	write("config.yaml", `ConstURL: env.yaml
DependencyURL: topics.json
GoBootstrap:
  Packages: [example.com/app]
MessageBus:
  approvals:
    QueueURL: $Host/123456789012/approve
    Region: $Region
    Endpoint: $Host
`)
	loader := config.Loader{}
	load := func() (*config.Config, error) {
		return loader.Load(context.Background(), filepath.Join(root, "config.yaml"))
	}
	authored, err := load()
	if err != nil {
		t.Fatal(err)
	}
	actual, err := authored.ResolveConstants()
	if err != nil {
		t.Fatal(err)
	}
	if err = actual.Validate(); err != nil {
		t.Fatal(err)
	}
	got := actual.MessageBus["approvals"]
	if got.Region != "us-east-1" || got.Endpoint != "http://localhost:4566" || got.QueueURL != "http://localhost:4566/123456789012/approve" ||
		actual.MessageBus["exports"].TopicARN != "arn:aws:sns:us-east-1:123456789012:exports" {
		t.Fatalf("unexpected destinations: %+v", actual.MessageBus)
	}
	if authored.MessageBus["approvals"].Endpoint != "$Host" {
		t.Fatal("configuration resolution mutated the original destination")
	}
	write("topics.json", `{"MessageBus":{"approvals":{"Region":"us-east-1","QueueURL":"https://example.test/other"}}}`)
	if _, err := load(); err == nil {
		t.Fatal("accepted a duplicate destination across configuration files")
	}
}

func TestMessageBusRejectsInvalidResources(t *testing.T) {
	const queue = "https://example.test/123456789012/test"
	const topic = "arn:aws:sns:us-east-1:123456789012:topic"
	for name, destination := range map[string]config.MessageBusDestination{
		"missing target":       {Region: "us-east-1"},
		"missing region":       {QueueURL: queue},
		"both targets":         {QueueURL: queue, TopicARN: topic, Region: "us-east-1"},
		"invalid URL":          {QueueURL: "file:///tmp/destination", Region: "us-east-1"},
		"embedded credentials": {QueueURL: queue, Region: "us-east-1", Endpoint: "https://user:pass@example.test"},
		"mismatched region":    {TopicARN: topic, Region: "us-west-2"},
		"subscription":         {TopicARN: topic + ":subscription", Region: "us-east-1"},
		"unknown encoding":     {QueueURL: queue, Region: "us-east-1", BodyEncoding: "unknown"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := config.Config{
				GoBootstrap: &config.Packages{Packages: []string{"example.com/app"}},
				MessageBus:  map[string]config.MessageBusDestination{"records": destination},
			}
			if err := cfg.Validate(); err == nil {
				t.Fatal("admitted invalid message bus resource")
			}
		})
	}
}
