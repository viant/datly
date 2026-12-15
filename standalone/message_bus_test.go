package standalone

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/viant/datly/standalone/config"
	fixture "github.com/viant/datly/standalone/testdata/loggerapp"
	"github.com/viant/datly/standalone/testdata/loggerapp/components"
	"github.com/viant/xdatly/mbus"
)

func TestConfiguredAWSMessageBus(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "isolated-test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "isolated-test")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	type awsCall struct {
		target    string
		queueBody map[string]any
		topicBody url.Values
	}
	newEndpoint := func(id string) (*httptest.Server, <-chan awsCall) {
		calls := make(chan awsCall, 4)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			target := r.Header.Get("X-Amz-Target")
			if target != "" {
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Errorf("decode SQS request: %v", err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				calls <- awsCall{target: target, queueBody: body}
				w.Header().Set("Content-Type", "application/x-amz-json-1.0")
				payload, _ := body["MessageBody"].(string)
				digest := md5.Sum([]byte(payload))
				_ = json.NewEncoder(w).Encode(map[string]string{"MessageId": id, "MD5OfMessageBody": hex.EncodeToString(digest[:])})
				return
			}
			if err := r.ParseForm(); err != nil {
				t.Errorf("decode SNS request: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			calls <- awsCall{target: r.Form.Get("Action"), topicBody: r.Form}
			w.Header().Set("Content-Type", "text/xml")
			_, _ = w.Write([]byte("<PublishResponse><PublishResult><MessageId>" + id + "</MessageId></PublishResult></PublishResponse>"))
		}))
		t.Cleanup(server.Close)
		return server, calls
	}
	first, firstCalls := newEndpoint("first-message")
	second, secondCalls := newEndpoint("second-message")
	const fifoQueue = "https://sqs.us-east-1.amazonaws.com/123456789012/generation.fifo"
	const standardQueue = "https://sqs.us-east-1.amazonaws.com/123456789012/records"
	const exportTopic = "arn:aws:sns:us-east-1:123456789012:exports"
	const fifoTopic = "arn:aws:sns:us-east-1:123456789012:notifications.fifo"
	ctx := context.Background()
	f := fixture.New(t)
	cfg, err := (config.Loader{}).Load(ctx, f.Config)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MessageBus = map[string]config.MessageBusDestination{
		"records":       {QueueURL: standardQueue, Region: "us-east-1", Endpoint: first.URL},
		"generation":    {QueueURL: fifoQueue, Region: "us-east-1", Endpoint: second.URL},
		"exports":       {TopicARN: exportTopic, Region: "us-east-1", Endpoint: first.URL},
		"notifications": {TopicARN: fifoTopic, Region: "us-east-1", Endpoint: second.URL},
		"binary":        {QueueURL: standardQueue + "-binary", Region: "us-east-1", Endpoint: first.URL, BodyEncoding: "base64"},
	}
	options := Options{Config: cfg, Holders: []any{components.MbusComponent{}}, RequireLinked: true}
	server, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Shutdown(ctx) })
	if err = server.Reload(ctx, 1); err != nil {
		t.Fatal(err)
	}

	invoke := httptest.NewRequest(http.MethodPost, "/publish", strings.NewReader(`{"body":"source payload"}`))
	invoke.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	server.manager.ServeHTTP(response, invoke)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "first-message") {
		t.Fatalf("configured bus did not reach the handler binding: %d %s", response.Code, response.Body)
	}
	call := <-firstCalls
	if !strings.HasSuffix(call.target, ".SendMessage") || call.queueBody["QueueUrl"] != standardQueue || call.queueBody["MessageBody"] != "source payload" {
		t.Fatalf("unexpected standard SQS request: %+v", call)
	}

	bus := server.source.invocationMessageBus
	destinations := bus.(awsMessageBus)
	scoped, ok := destinations.Destination("records")
	if !ok {
		t.Fatal("missing configured records queue")
	}
	if _, err := scoped.Push(ctx, bus.Message("exports", "wrong resource")); err == nil {
		t.Fatal("bound queue allowed cross-destination publication")
	}
	if destinations["binary"].queue != destinations["records"].queue || destinations["records"].queue == destinations["generation"].queue {
		t.Fatal("client reuse must be scoped to service, region, and endpoint")
	}
	data := []byte{0x00, 0xff, 0x7f}
	_, err = bus.Push(ctx, bus.Message("binary", data, mbus.WithAttribute("bytes", data), mbus.WithAttribute("count", 7)))
	if err != nil {
		t.Fatal(err)
	}
	call = <-firstCalls
	wantAttributes := map[string]any{
		"bytes": map[string]any{"DataType": "Binary", "BinaryValue": "AP9/"},
		"count": map[string]any{"DataType": "Number", "StringValue": "7"},
	}
	if call.queueBody["MessageBody"] != "AP9/" || !reflect.DeepEqual(call.queueBody["MessageAttributes"], wantAttributes) {
		t.Fatalf("unexpected encoded SQS body or attributes: %+v", call)
	}
	msg := bus.Message("generation", struct {
		ID int `json:"id"`
	}{8}, mbus.WithAttribute(fifoGroupKey, "account-9"), mbus.WithAttribute(fifoDeduplicationKey, "retry-8"), mbus.WithAttribute("producer", "inventory"))
	confirmation, err := bus.Push(ctx, msg)
	if err != nil || confirmation.MessageID != "second-message" {
		t.Fatalf("FIFO queue confirmation=%+v err=%v", confirmation, err)
	}
	call = <-secondCalls
	if call.queueBody["QueueUrl"] != fifoQueue || call.queueBody["MessageGroupId"] != "account-9" ||
		call.queueBody["MessageDeduplicationId"] != "retry-8" || call.queueBody["MessageBody"] != `{"id":8}` {
		t.Fatalf("unexpected FIFO SQS request: %+v", call)
	}
	attrs, ok := call.queueBody["MessageAttributes"].(map[string]any)
	if !ok || len(attrs) != 1 || attrs["producer"] == nil {
		t.Fatalf("FIFO transport options leaked into attributes: %+v", call)
	}

	_, err = bus.Push(ctx, bus.Message("generation", []byte(`{"id":7}`), mbus.WithAttribute(fifoGroupKey, "account-9")))
	if err != nil {
		t.Fatal(err)
	}
	call = <-secondCalls
	if call.queueBody["MessageGroupId"] != "account-9" || call.queueBody["MessageDeduplicationId"] != nil ||
		call.queueBody["DelaySeconds"] != nil || call.queueBody["MessageBody"] != `{"id":7}` {
		t.Fatalf("content-based deduplication payload changed: %+v", call)
	}

	raw := json.RawMessage(`{ "name": "München & 東京", "fileId": 42 }`)
	confirmation, err = bus.Push(ctx, bus.Message("exports", raw, mbus.WithSubject("File Export Request"),
		mbus.WithAttribute("bytes", data), mbus.WithAttribute("label", "A&B + €"), mbus.WithAttribute("count", json.Number("12.50"))))
	if err != nil || confirmation.MessageID != "first-message" {
		t.Fatalf("topic confirmation=%+v err=%v", confirmation, err)
	}
	call = <-firstCalls
	if call.target != "Publish" || call.topicBody.Get("TopicArn") != exportTopic ||
		call.topicBody.Get("Message") != string(raw) || call.topicBody.Get("Subject") != "File Export Request" {
		t.Fatalf("unexpected standard SNS request: %+v", call)
	}
	wantTopic := map[string]string{"bytes": "Binary:AP9/", "label": "String:A&B + €", "count": "Number:12.50"}
	for i := 1; i <= len(wantTopic); i++ {
		prefix := "MessageAttributes.entry." + strconv.Itoa(i) + "."
		name := call.topicBody.Get(prefix + "Name")
		value := call.topicBody.Get(prefix+"Value.StringValue") + call.topicBody.Get(prefix+"Value.BinaryValue")
		if call.topicBody.Get(prefix+"Value.DataType")+":"+value != wantTopic[name] {
			t.Fatalf("unexpected SNS attribute: %v", call.topicBody)
		}
	}
	_, err = bus.Push(ctx, bus.Message("notifications", "ready", mbus.WithAttribute(fifoGroupKey, "report-9")))
	if err != nil {
		t.Fatal(err)
	}
	call = <-secondCalls
	if call.target != "Publish" || call.topicBody.Get("TopicArn") != fifoTopic ||
		call.topicBody.Get("MessageGroupId") != "report-9" || call.topicBody.Has("MessageDeduplicationId") {
		t.Fatalf("unexpected FIFO SNS request: %+v", call)
	}
	if _, err = bus.Push(ctx, bus.Message(first.URL, "payload")); err == nil {
		t.Fatal("accepted a URL in place of a configured destination name")
	}
	for _, invalid := range []*mbus.Message{
		bus.Message("records", data),
		bus.Message("binary", "already encoded"),
		bus.Message("generation", "missing group"),
		bus.Message("exports", json.RawMessage("{")),
		bus.Message("records", "invalid attribute", mbus.WithAttribute("key", struct{}{})),
	} {
		if _, err = bus.Push(ctx, invalid); err == nil {
			t.Fatal("invalid payload passed validation")
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = bus.Push(cancelled, msg); !errors.Is(err, context.Canceled) {
		t.Fatalf("lost cancellation: %v", err)
	}
	if len(firstCalls)+len(secondCalls) != 0 {
		t.Fatal("unexpected AWS request after validation failure or cancellation")
	}
	options.InvocationMessageBus = new(hostMessageBus)
	if _, err = New(ctx, options); err == nil {
		t.Fatal("accepted conflicting invocation message bus configuration")
	}
}

func TestNamedMessageBusBinding(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "local")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "local")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	var calls atomic.Int32
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var body struct{ MessageBody, QueueUrl string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.MessageBody != "named" ||
			!strings.HasSuffix(body.QueueUrl, "/records.queue") {
			t.Error("unexpected destination or payload")
		}
		digest := md5.Sum([]byte(body.MessageBody))
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		_ = json.NewEncoder(w).Encode(map[string]string{"MessageId": "accepted", "MD5OfMessageBody": hex.EncodeToString(digest[:])})
	}))
	defer endpoint.Close()
	for _, alias := range []string{"unrelated", "records.queue"} {
		t.Run(alias, func(t *testing.T) {
			cfg, err := (config.Loader{}).Load(t.Context(), fixture.New(t).Config)
			if err != nil {
				t.Fatal(err)
			}
			cfg.MessageBus = map[string]config.MessageBusDestination{
				alias: {Endpoint: endpoint.URL, QueueURL: endpoint.URL + "/" + alias, Region: "us-east-1"},
			}
			server, err := New(t.Context(), Options{Config: cfg, Holders: []any{components.NamedMbusComponent{}}, RequireLinked: true})
			if err != nil {
				t.Fatal(err)
			}
			defer server.Shutdown(context.Background())
			if err := server.Reload(t.Context(), 1); err != nil {
				t.Fatal(err)
			}
			request := httptest.NewRequest(http.MethodPost, "/publish-named", strings.NewReader(`{"body":"named"}`))
			request.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			server.ServeHTTP(recorder, request)
			if alias == "unrelated" {
				if recorder.Code < 400 || calls.Load() != 0 {
					t.Fatalf("missing alias reached transport: status %d, calls %d", recorder.Code, calls.Load())
				}
			} else if recorder.Code != http.StatusOK || calls.Load() != 1 || !strings.Contains(recorder.Body.String(), "accepted") {
				t.Fatalf("named publish: status %d, calls %d, body %s", recorder.Code, calls.Load(), recorder.Body)
			}
		})
	}
}

func TestMessageBusPublishFailure(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "local")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "local")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.Header().Set("X-Amzn-Requestid", "test-request")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"__type":"AccessDenied","message":"sensitive request data"}`))
	}))
	defer endpoint.Close()
	bus, err := newAWSMessageBus(map[string]config.MessageBusDestination{
		"denied": {Region: "us-east-1", QueueURL: endpoint.URL + "/queue", Endpoint: endpoint.URL},
	})
	if err != nil {
		t.Fatal(err)
	}
	ack, err := bus.Push(t.Context(), bus.Message("denied", "private body"))
	var failure awserr.RequestFailure
	if ack != nil || !errors.As(err, &failure) || failure.StatusCode() != http.StatusForbidden ||
		!strings.Contains(err.Error(), "test-request") || strings.Contains(err.Error(), "sensitive") || strings.Contains(err.Error(), "private body") {
		t.Fatalf("expected a safe, traceable failure with an SDK cause, got %v", err)
	}
}

func TestMessageBusConcurrentDestinations(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "local")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "local")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	var requests atomic.Int32
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if err := r.ParseForm(); err != nil || r.Form.Get("Action") != "Publish" ||
			r.Form.Get("TopicArn") != "arn:aws:sns:us-east-1:123456789012:"+r.Form.Get("Message") {
			t.Error("unexpected discovery call or cross-destination publish")
		}
		w.Header().Set("Content-Type", "text/xml")
		_, _ = w.Write([]byte("<PublishResponse><PublishResult><MessageId>ack</MessageId></PublishResult></PublishResponse>"))
	}))
	defer endpoint.Close()
	destinations := map[string]config.MessageBusDestination{}
	for _, name := range []string{"one", "two"} {
		destinations[name] = config.MessageBusDestination{
			Region: "us-east-1", TopicARN: "arn:aws:sns:us-east-1:123456789012:" + name, Endpoint: endpoint.URL,
		}
	}
	bus, err := newAWSMessageBus(destinations)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			name := []string{"one", "two"}[i%2]
			if _, err := bus.Push(t.Context(), bus.Message(name, []byte(name))); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if requests.Load() != 12 {
		t.Fatalf("expected one publish per invocation, got %d requests", requests.Load())
	}
}
