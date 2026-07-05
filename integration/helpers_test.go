//go:build integration

// Package integration exercises resolog's resolvers and the poll backend
// against a real-ish AWS API surface provided by LocalStack (community
// edition): loggroup, sfn, sfnmachine (composed with the real sfn resolver as
// its execution delegate, mirroring cmd/resolog/main.go's wiring), and
// cfnstack. It is built only with -tags integration so `go test ./...` never
// touches the network.
//
// batchqueue, ecsservice, and codebuild are not covered here: LocalStack
// community edition does not implement Batch, ECS, or CodeBuild at all (see
// unsupported_test.go for what probing the running LocalStack showed).
//
// Run it via `make integration-test` (spins up LocalStack, waits for its
// health check, runs these tests, tears it down) — see the README's
// "Integration tests" section.
package integration

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	cwl "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	"github.com/aws/aws-sdk-go-v2/service/sfn"

	"github.com/tawAsh1/resolog"
)

// requireEndpoint skips the test when AWS_ENDPOINT_URL is unset, explaining
// how to point it at a running LocalStack. It also fills in dummy credentials
// and a region if the environment doesn't already supply them, so `go test
// -tags integration ./integration/...` works standalone against a LocalStack
// already listening on the default port.
func requireEndpoint(t *testing.T) string {
	t.Helper()
	endpoint := os.Getenv("AWS_ENDPOINT_URL")
	if endpoint == "" {
		t.Skip("AWS_ENDPOINT_URL is not set; start LocalStack and set " +
			"AWS_ENDPOINT_URL=http://localhost:4566 to run these tests " +
			"(or just run `make integration-test`)")
	}
	setDefault("AWS_ACCESS_KEY_ID", "test")
	setDefault("AWS_SECRET_ACCESS_KEY", "test")
	setDefault("AWS_DEFAULT_REGION", "us-east-1")
	setDefault("AWS_REGION", "us-east-1")
	return endpoint
}

func setDefault(key, val string) {
	if os.Getenv(key) == "" {
		os.Setenv(key, val)
	}
}

// loadConfig loads the AWS SDK config the same way the production CLI does
// (config.LoadDefaultConfig). AWS_ENDPOINT_URL is the SDK's own env override —
// no WithEndpointResolver or other test-only wiring needed, which is the thing
// this package is meant to verify.
func loadConfig(t *testing.T, ctx context.Context) aws.Config {
	t.Helper()
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		t.Fatalf("load AWS config: %v", err)
	}
	return cfg
}

// uniqueName returns a name suffixed with the current time and a random
// component, so repeated runs against a shared, persistent LocalStack don't
// collide on leftover resources from a previous run.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), rand.Intn(1_000_000))
}

// collectSink is a resolog.Sink that gathers every event it receives, guarded
// by a mutex since Tail's merge goroutine and test assertions both touch it.
// Mirrors the collectSink in run_test.go at the module root.
type collectSink struct {
	mu     sync.Mutex
	events []resolog.Event
}

func (s *collectSink) Consume(ctx context.Context, events <-chan resolog.Event) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-events:
			if !ok {
				return nil
			}
			s.mu.Lock()
			s.events = append(s.events, ev)
			s.mu.Unlock()
		}
	}
}

func (s *collectSink) snapshot() []resolog.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]resolog.Event, len(s.events))
	copy(out, s.events)
	return out
}

func (s *collectSink) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.events)
}

// newLogsClient builds a CloudWatch Logs client against the LocalStack
// endpoint from cfg (via AWS_ENDPOINT_URL, already honored by cfg).
func newLogsClient(cfg aws.Config) *cwl.Client {
	return cwl.NewFromConfig(cfg)
}

// newSFNClient builds a Step Functions client against the LocalStack endpoint.
func newSFNClient(cfg aws.Config) *sfn.Client {
	return sfn.NewFromConfig(cfg)
}

// waitFor polls check every interval until it returns true or deadline elapses,
// failing the test if the deadline is hit first. Used for eventually-consistent
// assertions (e.g. "did the follow-mode goroutine pick up the new line yet").
func waitFor(t *testing.T, deadline time.Duration, interval time.Duration, check func() bool) {
	t.Helper()
	end := time.Now().Add(deadline)
	for {
		if check() {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("condition not met within %s", deadline)
		}
		time.Sleep(interval)
	}
}
