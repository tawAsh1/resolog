//go:build integration

// This file documents resolvers this package deliberately does not cover, so
// their absence doesn't look like an oversight.
//
// resolver/batchqueue, resolver/ecsservice, and resolver/codebuild all wrap
// AWS services LocalStack's *community* edition does not implement — AWS
// Batch, ECS, and CodeBuild are Pro-only there. This was verified by probing
// the running LocalStack directly rather than trusting docs: each call below
// (issued via the Go SDK against a real LocalStack container, SERVICES set to
// include batch/ecs/codebuild) returned the same shape of error:
//
//	operation error Batch: CreateComputeEnvironment, https response error
//	StatusCode: 501, api error InternalFailure: API for service 'batch' not
//	yet implemented or pro feature - please check
//	https://docs.localstack.cloud/references/coverage/ for further information
//
//	operation error ECS: CreateCluster, https response error StatusCode: 501,
//	api error InternalFailure: API for service 'ecs' not yet implemented or
//	pro feature - ...
//
//	operation error CodeBuild: CreateProject, https response error
//	StatusCode: 501, api error InternalFailure: API for service 'codebuild'
//	not yet implemented or pro feature - ...
//
// With the control plane itself returning 501 for the resource-creation calls
// these resolvers' fixtures would need (compute environments/queues, clusters
// and services, projects), there is no way to construct a working fixture on
// community LocalStack — a fixture-less skip stub would just rot, so none is
// added here. resolver/batch, resolver/ecs, and resolver/lambda are the
// per-item delegates these composite resolvers call into; they're untested
// here for the same reason (batch/ecs need the same unavailable services,
// lambda needs a real Docker-executed function per LocalStack's own
// constraints — see the package doc for why this suite is poll-backend-only
// and avoids invoking Lambda).
//
// If LocalStack ever ships these in community edition (or this project moves
// to a Pro-licensed CI runner), the probe above is the first thing to re-run
// before adding real coverage.
package integration
