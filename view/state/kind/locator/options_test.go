package locator

import (
	"net/http"
	"net/url"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWithQueryOwnsValues(t *testing.T) {
	query := url.Values{"first": {"one"}}
	option := WithQuery(query)
	query.Set("first", "changed")

	options := NewOptions([]Option{
		option,
		WithQuery(url.Values{"second": {"two"}}),
	})
	options.Query.Set("first", "result changed")

	require.Equal(t, "changed", query.Get("first"))
	require.Empty(t, query.Get("second"))
	require.Equal(t, "result changed", options.Query.Get("first"))
	require.Equal(t, "two", options.Query.Get("second"))

	replayed := NewOptions([]Option{option})
	require.Equal(t, "one", replayed.Query.Get("first"))
}

func TestWithQueryConcurrentReplay(t *testing.T) {
	query := url.Values{"first": {"one"}}
	options := []Option{
		WithQuery(query),
		WithQuery(url.Values{"second": {"two"}}),
	}

	for _, actual := range concurrentlyReplayOptions(options) {
		require.Equal(t, "one", actual.Query.Get("first"))
		require.Equal(t, "two", actual.Query.Get("second"))
	}

	require.Equal(t, url.Values{"first": {"one"}}, query)
}

func TestWithHeadersConcurrentReplay(t *testing.T) {
	header := http.Header{"First": {"one"}}
	options := []Option{
		WithHeaders(header),
		WithHeaders(http.Header{"Second": {"two"}}),
	}

	for _, actual := range concurrentlyReplayOptions(options) {
		require.Equal(t, "one", actual.Header.Get("First"))
		require.Equal(t, "two", actual.Header.Get("Second"))
	}

	require.Equal(t, http.Header{"First": {"one"}}, header)
}

func concurrentlyReplayOptions(options []Option) []*Options {
	const concurrency = 100
	result := make([]*Options, concurrency)
	start := make(chan struct{})
	var waitGroup sync.WaitGroup
	waitGroup.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		go func(index int) {
			defer waitGroup.Done()
			<-start
			result[index] = NewOptions(options)
		}(i)
	}
	close(start)
	waitGroup.Wait()
	return result
}

func TestWithOwnsParentOptionStorage(t *testing.T) {
	parent := NewKindsLocator(nil)
	parent.options = make([]Option, 1, 4)
	parent.options[0] = WithQuery(url.Values{"parent": {"value"}})
	start := make(chan struct{})
	one, two := make(chan *KindLocator, 1), make(chan *KindLocator, 1)
	go func() {
		<-start
		one <- parent.With(WithQuery(url.Values{"child": {"one"}}))
	}()
	go func() {
		<-start
		two <- parent.With(WithQuery(url.Values{"child": {"two"}}))
	}()
	close(start)
	require.Equal(t, url.Values{"parent": {"value"}, "child": {"one"}}, (<-one).opts.Query)
	require.Equal(t, url.Values{"parent": {"value"}, "child": {"two"}}, (<-two).opts.Query)
	require.Nil(t, parent.options[:cap(parent.options)][1], "child construction must leave parent backing storage untouched")
}
