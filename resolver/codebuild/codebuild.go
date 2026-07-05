// Package codebuild resolves a CodeBuild build or project into its CloudWatch
// log source. A build's CloudWatch log group/stream isn't computed by any
// convention (unlike Lambda or Batch) — BatchGetBuilds reports it directly via
// Logs.GroupName/StreamName — so the resolver polls that call until the build
// is done.
//
// A reference is either a specific build (its id "project:uuid", or its ARN),
// resolved directly via BatchGetBuilds, or a bare project name, resolved by
// taking the most recent build via ListBuildsForProject and then tailing it
// the same way.
//
// Completion is driven by Build.BuildComplete, never by log silence: a build's
// last lines (e.g. a failing step) often land in CloudWatch after the phase
// that emitted them has already ended.
package codebuild

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscb "github.com/aws/aws-sdk-go-v2/service/codebuild"
	"github.com/aws/aws-sdk-go-v2/service/codebuild/types"

	"github.com/tawAsh1/resolog"
)

// Scheme is the reference scheme this Resolver handles. A reference is a build
// id ("project:uuid"), a build ARN, or a bare project name:
// "codebuild:<ref>".
const Scheme = "codebuild"

const defaultPollInterval = 3 * time.Second

// API is the slice of the CodeBuild client this resolver needs. The real
// *codebuild.Client satisfies it.
type API interface {
	BatchGetBuilds(ctx context.Context, in *awscb.BatchGetBuildsInput, optFns ...func(*awscb.Options)) (*awscb.BatchGetBuildsOutput, error)
	ListBuildsForProject(ctx context.Context, in *awscb.ListBuildsForProjectInput, optFns ...func(*awscb.Options)) (*awscb.ListBuildsForProjectOutput, error)
}

// Option configures a Resolver.
type Option func(*Resolver)

// WithPollInterval sets how often an in-progress build is re-polled for
// completion. Values <= 0 are ignored. Defaults to 3s.
func WithPollInterval(d time.Duration) Option {
	return func(r *Resolver) {
		if d > 0 {
			r.pollInterval = d
		}
	}
}

// Resolver resolves CodeBuild builds/projects into a log source.
type Resolver struct {
	api          API
	pollInterval time.Duration
}

// New builds a codebuild Resolver from a CodeBuild client.
func New(api API, opts ...Option) *Resolver {
	r := &Resolver{api: api, pollInterval: defaultPollInterval}
	for _, o := range opts {
		o(r)
	}
	return r
}

// Scheme implements resolog.Resolver.
func (r *Resolver) Scheme() string { return Scheme }

// Resolve implements resolog.Resolver. ref is a build id, a build ARN, or a
// bare project name (no ":" and not an ARN). A project name is resolved to
// its most recent build first; either way the resulting build id is then
// polled via BatchGetBuilds until BuildComplete, emitting its one log source
// as soon as CloudWatch logs are addressable and closing Done on completion.
func (r *Resolver) Resolve(ctx context.Context, ref string) (resolog.Resolution, error) {
	id, err := r.resolveBuildID(ctx, ref)
	if err != nil {
		return resolog.Resolution{}, err
	}

	build, err := r.getBuild(ctx, id)
	if err != nil {
		return resolog.Resolution{}, err
	}

	sources := make(chan resolog.Source, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(sources)

		b := build
		emitted := false
		for {
			if !emitted {
				if s, ok := logSource(b); ok {
					emitted = true
					select {
					case sources <- s:
					case <-ctx.Done():
						return
					}
				}
			}
			if b.BuildComplete {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(r.pollInterval):
			}
			next, err := r.getBuild(ctx, id)
			if err != nil {
				return
			}
			b = next
		}
	}()

	return resolog.Resolution{Sources: sources, Done: done}, nil
}

// resolveBuildID turns ref into a concrete build id: a build id or ARN passes
// through (the ARN form is accepted by BatchGetBuilds directly), and a bare
// project name is resolved to its most recent build.
func (r *Resolver) resolveBuildID(ctx context.Context, ref string) (string, error) {
	if isBuildRef(ref) {
		return ref, nil
	}
	out, err := r.api.ListBuildsForProject(ctx, &awscb.ListBuildsForProjectInput{ProjectName: aws.String(ref)})
	if err != nil {
		return "", fmt.Errorf("list builds for project %q: %w", ref, err)
	}
	if len(out.Ids) == 0 {
		return "", fmt.Errorf("no builds found for project %q", ref)
	}
	return out.Ids[0], nil // ListBuildsForProject defaults to descending (most recent first)
}

// isBuildRef reports whether ref already identifies a specific build: a build
// ARN, or a build id of the form "project:uuid".
func isBuildRef(ref string) bool {
	return strings.HasPrefix(ref, "arn:") || strings.Contains(ref, ":")
}

// getBuild fetches a single build by id/ARN via BatchGetBuilds.
func (r *Resolver) getBuild(ctx context.Context, id string) (types.Build, error) {
	out, err := r.api.BatchGetBuilds(ctx, &awscb.BatchGetBuildsInput{Ids: []string{id}})
	if err != nil {
		return types.Build{}, fmt.Errorf("batch get builds: %w", err)
	}
	if len(out.Builds) == 0 {
		return types.Build{}, fmt.Errorf("codebuild build %q not found", id)
	}
	return out.Builds[0], nil
}

// logSource maps a build to its log source, if CloudWatch logs are configured
// and the stream is addressable yet.
func logSource(b types.Build) (resolog.Source, bool) {
	if b.Logs == nil {
		return resolog.Source{}, false
	}
	group := aws.ToString(b.Logs.GroupName)
	stream := aws.ToString(b.Logs.StreamName)
	if group == "" || stream == "" {
		return resolog.Source{}, false
	}
	return resolog.Source{
		Key:       "codebuild:" + aws.ToString(b.Id),
		Label:     "cb/" + aws.ToString(b.ProjectName),
		LogGroup:  group,
		LogStream: stream,
	}, true
}

// List implements resolog.Lister. filter is a project name; it returns that
// project's builds (most recent first). Resolve then takes one of the
// returned build ids.
func (r *Resolver) List(ctx context.Context, filter string) ([]resolog.ResourceRef, error) {
	if filter == "" {
		return nil, fmt.Errorf("codebuild list needs a project name as the filter")
	}
	out, err := r.api.ListBuildsForProject(ctx, &awscb.ListBuildsForProjectInput{ProjectName: aws.String(filter)})
	if err != nil {
		return nil, err
	}
	if len(out.Ids) == 0 {
		return nil, nil
	}
	builds, err := r.api.BatchGetBuilds(ctx, &awscb.BatchGetBuildsInput{Ids: out.Ids})
	if err != nil {
		return nil, err
	}
	refs := make([]resolog.ResourceRef, 0, len(builds.Builds))
	for _, b := range builds.Builds {
		ref := resolog.ResourceRef{
			Scheme: Scheme,
			Ref:    aws.ToString(b.Id),
			Label:  aws.ToString(b.Id),
			Status: string(b.BuildStatus),
		}
		if b.StartTime != nil {
			ref.StartedAt = *b.StartTime
		}
		refs = append(refs, ref)
	}
	return refs, nil
}
