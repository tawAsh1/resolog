// Command resolog is the reference CLI for the resolog library. It demonstrates
// the intended wiring: a scheme dispatch table mapping reference prefixes to
// explicitly-composed Resolvers, a chosen Backend, and the default renderer
// Sink. The library itself has no registry — this map is the only dispatch
// layer, and it lives here in the consumer, not in the core.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"regexp"
	"runtime/debug"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	awsbatch "github.com/aws/aws-sdk-go-v2/service/batch"
	awscfn "github.com/aws/aws-sdk-go-v2/service/cloudformation"
	cwl "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	awscb "github.com/aws/aws-sdk-go-v2/service/codebuild"
	awsecs "github.com/aws/aws-sdk-go-v2/service/ecs"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	awssts "github.com/aws/aws-sdk-go-v2/service/sts"
	"golang.org/x/term"

	"github.com/tawAsh1/resolog"
	"github.com/tawAsh1/resolog/backend/livetail"
	"github.com/tawAsh1/resolog/backend/poll"
	"github.com/tawAsh1/resolog/resolver/batch"
	"github.com/tawAsh1/resolog/resolver/batchqueue"
	"github.com/tawAsh1/resolog/resolver/cfnstack"
	"github.com/tawAsh1/resolog/resolver/codebuild"
	"github.com/tawAsh1/resolog/resolver/ecs"
	"github.com/tawAsh1/resolog/resolver/ecsservice"
	"github.com/tawAsh1/resolog/resolver/lambda"
	"github.com/tawAsh1/resolog/resolver/loggroup"
	"github.com/tawAsh1/resolog/resolver/sfn"
	"github.com/tawAsh1/resolog/resolver/sfnmachine"
)

// version is overridden at build time via -ldflags "-X main.version=...".
var version = "dev"

// resolveVersion falls back to the module version from build info when no
// ldflags were set — `go install .../resolog/cmd/resolog@v0.1.0` embeds the
// version there, so those installs report it instead of "dev".
func resolveVersion() string {
	if version != "dev" {
		return version
	}
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		return bi.Main.Version
	}
	return version
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "resolog:", err)
		os.Exit(1)
	}
}

func run(argv []string) error {
	switch {
	case len(argv) > 0 && (argv[0] == "version" || argv[0] == "--version" || argv[0] == "-v"):
		fmt.Println("resolog", resolveVersion())
		return nil
	case len(argv) > 0 && argv[0] == "ls":
		return runLs(argv[1:])
	case len(argv) > 0 && argv[0] == "pick":
		return runPick(argv[1:])
	default:
		return runTail(argv)
	}
}

// tailFlags bundles the tail FlagSet and its parsed values so `resolog <ref>`
// and `resolog pick` share one flag definition and one tail path.
type tailFlags struct {
	fs            *flag.FlagSet
	backendName   *string
	follow        *bool
	since         *string
	until         *string
	noColor       *bool
	showTime      *bool
	sortByTime    *bool
	sortMax       *int
	filterPattern *string
	grep          *string
	output        *string
	fields        *string
}

// newTailFlags builds the tail FlagSet under the given command name.
func newTailFlags(name string) *tailFlags {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	f := &tailFlags{fs: fs}
	f.backendName = fs.String("backend", "live", "backend: live|poll")
	f.follow = fs.Bool("f", false, "keep polling for new events (poll backend)")
	f.since = fs.String("since", "", "only fetch events at/after this time (poll backend): a duration ago (10m, 1h30m), or an absolute time (2026-07-05T14:03:00+09:00, \"2026-07-05 14:03:00\", 15:04:05)")
	f.until = fs.String("until", "", "only fetch events at/before this time; pair with --since for a window (poll backend). Same forms as --since")
	f.noColor = fs.Bool("no-color", false, "disable colored output")
	f.showTime = fs.Bool("t", false, "show timestamps")
	f.sortByTime = fs.Bool("sort", false, "buffer and print in time order across streams (needs --backend poll, no -f)")
	f.sortMax = fs.Int("sort-max", 1_000_000, "max events --sort buffers before erroring (0 = unlimited)")
	f.filterPattern = fs.String("filter", "", "CloudWatch Logs filter pattern, applied server-side (both backends)")
	f.grep = fs.String("grep", "", "client-side regexp; only events whose message matches are shown")
	f.output = fs.String("output", "text", "output format: text|json. json writes one object per line ({\"time\",\"group\",\"stream\",\"label\",\"message\"}); -t and --no-color are ignored")
	f.fields = fs.String("fields", "", "comma-separated JSON fields (dot paths like log.level) to show instead of the full message (text output only)")
	fs.Usage = usage(fs)
	return f
}

func runTail(argv []string) error {
	f := newTailFlags("resolog")
	if err := f.fs.Parse(argv); err != nil {
		return err
	}
	if f.fs.NArg() != 1 {
		f.fs.Usage()
		return errors.New("expected exactly one <ref> argument")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg := loadConfig(ctx)
	return tailRef(ctx, f, cfg, buildResolvers(cfg), f.fs.Arg(0))
}

// tailRef resolves arg and tails it under the parsed flags — the shared back
// half of `resolog <ref>` and `resolog pick`.
func tailRef(ctx context.Context, f *tailFlags, cfg *aws.Config, resolvers map[string]resolog.Resolver, arg string) error {
	now := time.Now()
	sinceTime, err := parseTimeRef(*f.since, now)
	if err != nil {
		return fmt.Errorf("--since: %w", err)
	}
	untilTime, err := parseTimeRef(*f.until, now)
	if err != nil {
		return fmt.Errorf("--until: %w", err)
	}

	var grepRe *regexp.Regexp
	if *f.grep != "" {
		grepRe, err = regexp.Compile(*f.grep)
		if err != nil {
			return fmt.Errorf("--grep: %w", err)
		}
	}

	if *f.output != "text" && *f.output != "json" {
		return fmt.Errorf("unknown --output %q (want text or json)", *f.output)
	}
	var fieldMap func(resolog.Event) resolog.Event
	if *f.fields != "" {
		if *f.output == "json" {
			return errors.New("--fields applies to text output only; --output json already emits the full message (pick fields downstream with jq)")
		}
		paths, err := parseFieldPaths(*f.fields)
		if err != nil {
			return fmt.Errorf("--fields: %w", err)
		}
		fieldMap = fieldMapper(paths)
	}

	scheme, ref := splitRef(arg, resolvers)
	resolver, ok := resolvers[scheme]
	if !ok {
		return fmt.Errorf("scheme %q is unavailable (AWS config may have failed to load)", scheme)
	}

	backend, err := buildBackend(ctx, *f.backendName, cfg, poll.Options{Follow: *f.follow, Since: sinceTime, Until: untilTime, FilterPattern: *f.filterPattern})
	if err != nil {
		return err
	}

	res, err := resolver.Resolve(ctx, ref)
	if err != nil {
		return err
	}

	// Sink chain, assembled inside-out. Events flow into the outermost wrapper
	// first, so the effective order is: --fields mapping, then --grep, then
	// --sort buffering, then the renderer (or JSONSink). --fields precedes
	// --grep so grep matches what the user sees (the extracted fields, not the
	// raw JSON blob); --grep precedes --sort so dropped events never take up
	// space in the sort buffer.
	var sink resolog.Sink
	if *f.output == "json" {
		// JSON mode has no gutter or colors, so -t/--no-color are ignored (the
		// timestamp is always in the "time" field).
		sink = resolog.JSONSink{W: os.Stdout}
	} else {
		renderer := resolog.NewRenderer(os.Stdout, !*f.noColor, *f.showTime)
		renderer.MaxGutter = gutterCap()
		sink = renderer
	}
	if *f.sortByTime {
		if *f.backendName != "poll" || *f.follow {
			return errors.New("--sort requires --backend poll without -f (it buffers a finished resource, then prints in time order)")
		}
		sink = resolog.SortingSink{Inner: sink, Limit: *f.sortMax}
	}
	if grepRe != nil {
		sink = resolog.FilterSink{Inner: sink, Keep: func(ev resolog.Event) bool { return grepRe.MatchString(ev.Message) }}
	}
	if fieldMap != nil {
		sink = resolog.MapSink{Inner: sink, Map: fieldMap}
	}

	onError := func(s resolog.Source, err error) {
		fmt.Fprintf(os.Stderr, "resolog: %s: %v\n", s.LogGroup, err)
	}
	return resolog.Tail(ctx, res, backend, sink, resolog.WithErrorHandler(onError))
}

// timeRefForms lists the accepted --since/--until forms, shared between the
// flag help text and parseTimeRef's error message so they can't drift apart.
const timeRefForms = `a duration ago (e.g. "10m", "1h30m"), ` +
	`an RFC3339 timestamp (e.g. "2026-07-05T14:03:00+09:00"), ` +
	`"2006-01-02T15:04:05" or "2006-01-02 15:04:05" (seconds optional, local time), ` +
	`or a bare time-of-day "15:04" / "15:04:05" (today, local time)`

// parseTimeRef parses a --since/--until value relative to now. An empty string
// means "unset" and returns the zero Time, matching today's behavior. Accepted
// forms, tried in order: a Go duration (subtracted from now), RFC3339, the
// local "2006-01-02T15:04:05"/"2006-01-02 15:04:05" forms (seconds optional),
// and a bare "15:04"/"15:04:05" time-of-day (today, local).
func parseTimeRef(s string, now time.Time) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	if d, err := time.ParseDuration(s); err == nil {
		return now.Add(-d), nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	for _, layout := range []string{
		"2006-01-02T15:04:05",
		"2006-01-02T15:04",
		"2006-01-02 15:04:05",
		"2006-01-02 15:04",
		"15:04:05",
		"15:04",
	} {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			if layout == "15:04:05" || layout == "15:04" {
				// Bare time-of-day: anchor to today's date in local time.
				t = time.Date(now.Year(), now.Month(), now.Day(), t.Hour(), t.Minute(), t.Second(), 0, time.Local)
			}
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid time %q: expected %s", s, timeRefForms)
}

// parseFieldPaths splits a --fields spec ("level,log.msg") into dot paths.
func parseFieldPaths(spec string) ([][]string, error) {
	var paths [][]string
	for _, f := range strings.Split(spec, ",") {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		paths = append(paths, strings.Split(f, "."))
	}
	if len(paths) == 0 {
		return nil, errors.New("no field names given")
	}
	return paths, nil
}

// fieldMapper returns a MapSink Map that replaces a JSON-object message with
// the requested fields, joined by single spaces in the order given. Non-JSON
// messages, and messages where no requested field resolves, pass through
// unchanged: --fields narrows how structured lines are shown, but off-schema
// and plain-text lines must stay visible — silently blanking or hiding them
// would make the output lie about what happened.
func fieldMapper(paths [][]string) func(resolog.Event) resolog.Event {
	return func(ev resolog.Event) resolog.Event {
		if s, ok := extractFields(ev.Message, paths); ok {
			ev.Message = s
		}
		return ev
	}
}

// extractFields renders the selected fields of a JSON-object message. ok is
// false when msg is not a JSON object or none of the fields resolve — the
// caller keeps the original message then. A field that is missing (or
// explicitly null, which carries no more information) contributes nothing to
// the output rather than a literal "null".
func extractFields(msg string, paths [][]string) (out string, ok bool) {
	var obj map[string]any
	if err := json.Unmarshal([]byte(msg), &obj); err != nil {
		return "", false
	}
	var parts []string
	resolved := false
	for _, path := range paths {
		v, found := lookupPath(obj, path)
		if !found || v == nil {
			continue
		}
		resolved = true
		parts = append(parts, formatFieldValue(v))
	}
	if !resolved {
		return "", false
	}
	return strings.Join(parts, " "), true
}

// lookupPath walks a dot path ("log", "level") through nested JSON objects.
func lookupPath(obj map[string]any, path []string) (any, bool) {
	var cur any = obj
	for _, key := range path {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		cur, ok = m[key]
		if !ok {
			return nil, false
		}
	}
	return cur, true
}

// formatFieldValue renders a decoded JSON value as a bare string: strings
// unquoted (that is the point of extraction), everything else re-encoded as
// compact JSON (numbers, bools, nested objects/arrays).
func formatFieldValue(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	b, err := json.Marshal(v)
	if err != nil {
		// Unreachable for values decoded from JSON; fall back rather than drop.
		return fmt.Sprint(v)
	}
	return string(b)
}

// gutterCap returns the max width for the label gutter, based on the terminal.
// When stdout is not a terminal (piped), it returns 0 so labels are never
// truncated — downstream tools should see full names. Otherwise it caps the
// gutter at a third of the width, clamped to a sane range, so a long resource
// name can't push messages off the screen.
func gutterCap() int {
	fd := int(os.Stdout.Fd())
	if !term.IsTerminal(fd) {
		return 0
	}
	w, _, err := term.GetSize(fd)
	if err != nil || w <= 0 {
		return 0
	}
	cap := w / 3
	if cap < 12 {
		cap = 12
	}
	if cap > 40 {
		cap = 40
	}
	return cap
}

// runLs lists the refs a resolver can enumerate: `resolog ls <scheme> [filter]`.
// `resolog pick` is the interactive follow-up: same listing, then choose & tail.
func runLs(argv []string) error {
	if len(argv) < 1 {
		return errors.New("usage: resolog ls <scheme> [filter]  (resolog pick chooses & tails in one step)")
	}
	scheme := argv[0]
	filter := ""
	if len(argv) > 1 {
		filter = argv[1]
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	resolvers := buildResolvers(loadConfig(ctx))
	resolver, ok := resolvers[scheme]
	if !ok {
		return fmt.Errorf("unknown or unavailable scheme %q", scheme)
	}
	lister, ok := resolver.(resolog.Lister)
	if !ok {
		return fmt.Errorf("scheme %q does not support listing", scheme)
	}

	refs, err := lister.List(ctx, filter)
	if err != nil {
		return err
	}
	if len(refs) == 0 {
		fmt.Fprintln(os.Stderr, "no matches")
		return nil
	}

	w := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(w, "STATUS\tSTARTED\tREF")
	for _, r := range refs {
		status, started, label := refColumns(r)
		fmt.Fprintf(w, "%s\t%s\t%s\n", status, started, label)
	}
	return w.Flush()
}

// refColumns renders one ResourceRef into the STATUS/STARTED/REF columns that
// both ls and pick print.
func refColumns(r resolog.ResourceRef) (status, started, label string) {
	if !r.StartedAt.IsZero() {
		started = r.StartedAt.Format(time.RFC3339)
	}
	label = r.Ref
	if r.Label != "" && r.Label != r.Ref {
		label = r.Label + "  (" + r.Ref + ")"
	}
	return dash(r.Status), dash(started), label
}

func usage(fs *flag.FlagSet) func() {
	return func() {
		fmt.Fprintf(fs.Output(), `resolog — resource-aware CloudWatch log tailer

usage: resolog [flags] <ref>
       resolog ls <scheme> [filter]
       resolog pick [flags] <scheme> [filter]
       resolog version

  <ref> is a raw resource ARN, "<scheme>:<rest>", or a bare log group name.
  A raw ARN dispatches by its service, so you can paste one as-is. Schemes:
    log-group:<group[:stream]>   tail a log group (default if no scheme)
    sfn-execution:<arn>          tail a Step Functions execution (primary)
    sfn-state-machine:<arn>      tail a state machine's most recent execution
    batch-job:<jobId>            tail an AWS Batch job
    batch-queue:<queue>          tail every active job in a queue
    lambda:<name>                tail a Lambda function
    ecs-task:<arn|cluster/id>    tail an ECS task (one stream per container)
    ecs-service:<cluster/svc>    tail an ECS service's tasks
    codebuild:<buildId|project>  tail a CodeBuild build or its latest run
    cfn-stack:<name|arn>         tail everything a CloudFormation stack logs

  ls filters: log-group=<prefix>       sfn-execution=<state-machine-arn>
              sfn-state-machine=<prefix (empty = all)>
              batch-job=<queue>        batch-queue=<prefix (empty = all)>
              lambda=<name-prefix>     ecs-task=<cluster>
              ecs-service=<cluster>    codebuild=<project>
              cfn-stack=<prefix (empty = all)>

  pick lists like ls, lets you choose one entry (fzf when installed and
  interactive, else a numbered prompt on stderr), then tails it with the same
  flags as a plain tail. Flags come first: resolog pick [flags] <scheme> [filter]

  --since/--until accept a duration ago ("10m", "1h30m") or an absolute time:
  RFC3339 ("2026-07-05T14:03:00+09:00"), "2026-07-05 14:03:00" (seconds
  optional, local time), or a bare "15:04"/"15:04:05" (today, local time).
  Example: --since "2026-07-05 09:00" --until "2026-07-05 10:00"

flags:
`)
		fs.PrintDefaults()
	}
}

// loadConfig loads AWS config once; nil means it failed (a real backend then
// reports that it needs config). Resolution of a bare log-group ref is lexical
// and still works, but there is nothing to tail it with.
func loadConfig(ctx context.Context) *aws.Config {
	c, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "resolog: AWS config unavailable:", err)
		return nil
	}
	return &c
}

// buildResolvers is the scheme dispatch table — the one and only dispatch layer,
// here in the CLI. Resolvers are composed explicitly. log-group resolves without
// a client; with one it also lists. The rest need a client.
func buildResolvers(cfg *aws.Config) map[string]resolog.Resolver {
	if cfg == nil {
		return map[string]resolog.Resolver{loggroup.Scheme: loggroup.New()}
	}
	batchResolver := batch.New(awsbatch.NewFromConfig(*cfg))
	ecsResolver := ecs.New(awsecs.NewFromConfig(*cfg))
	// The sfn resolver delegates running Batch / ECS tasks to their resolvers
	// so it can tail work that hasn't emitted a log stream into the history yet.
	sfnResolver := sfn.New(awssfn.NewFromConfig(*cfg),
		sfn.WithBatchResolver(batchResolver),
		sfn.WithECSResolver(ecsResolver))
	ecsServiceResolver := ecsservice.New(awsecs.NewFromConfig(*cfg), ecsservice.WithECSResolver(ecsResolver))
	return map[string]resolog.Resolver{
		loggroup.Scheme: loggroup.New(loggroup.WithClient(cwl.NewFromConfig(*cfg))),
		batch.Scheme:    batchResolver,
		sfn.Scheme:      sfnResolver,
		lambda.Scheme:   lambda.New(awslambda.NewFromConfig(*cfg)),
		ecs.Scheme:      ecsResolver,
		// The remaining schemes are composites that delegate to the resolvers
		// above: each picks (or polls for) resources to hand off, and passes the
		// delegate's Resolution through unchanged.
		sfnmachine.Scheme: sfnmachine.New(awssfn.NewFromConfig(*cfg), sfnmachine.WithExecutionResolver(sfnResolver)),
		batchqueue.Scheme: batchqueue.New(awsbatch.NewFromConfig(*cfg), batchqueue.WithBatchResolver(batchResolver)),
		ecsservice.Scheme: ecsServiceResolver,
		codebuild.Scheme:  codebuild.New(awscb.NewFromConfig(*cfg)),
		cfnstack.Scheme: cfnstack.New(awscfn.NewFromConfig(*cfg),
			cfnstack.WithECSServiceResolver(ecsServiceResolver),
			cfnstack.WithSFNClient(awssfn.NewFromConfig(*cfg))),
	}
}

// splitRef turns a CLI argument into the (scheme, ref) pair the dispatch table
// expects. Three forms, tried in order:
//
//  1. A raw resource ARN ("arn:aws:ecs:...:task/...") — dispatched by the ARN's
//     own service, so you can paste an ARN without prefixing it with a scheme.
//  2. An explicit "<scheme>:<rest>" shorthand ("batch-job:abc", "log-group:/x").
//  3. Anything else — a bare log-group name.
func splitRef(arg string, resolvers map[string]resolog.Resolver) (scheme, ref string) {
	if s, r, ok := arnRef(arg); ok && isKnownScheme(s, resolvers) {
		return s, r
	}
	if i := strings.Index(arg, ":"); i >= 0 {
		if s := arg[:i]; isKnownScheme(s, resolvers) {
			return s, arg[i+1:]
		}
	}
	return loggroup.Scheme, arg
}

// arnRef maps a raw resource ARN to the (scheme, ref) its resolver expects. The
// ref is usually the ARN itself — the lambda and sfn resolvers already take ARNs
// — but a couple of services key off the bare resource id, so we strip the
// resource-type prefix for those. Returns ok=false for non-ARNs and for services
// with no resolver, letting splitRef fall through to its other forms.
//
// ARN shape: arn:partition:service:region:account:resource
func arnRef(arg string) (scheme, ref string, ok bool) {
	p := strings.SplitN(arg, ":", 6)
	if len(p) < 6 || p[0] != "arn" {
		return "", "", false
	}
	service, resource := p[2], p[5]
	switch service {
	case "lambda":
		// arn:aws:lambda:...:function:<name>[:<qualifier>]
		return lambda.Scheme, arg, true
	case "states":
		if strings.HasPrefix(resource, "execution:") {
			return sfn.Scheme, arg, true
		}
		if strings.HasPrefix(resource, "stateMachine:") {
			return sfnmachine.Scheme, arg, true
		}
	case "ecs":
		if strings.HasPrefix(resource, "task/") {
			return ecs.Scheme, arg, true
		}
		if strings.HasPrefix(resource, "service/") {
			return ecsservice.Scheme, arg, true
		}
	case "batch":
		// The batch resolver keys off the bare job id, not the ARN.
		if id := strings.TrimPrefix(resource, "job/"); id != resource {
			return batch.Scheme, id, true
		}
	case "codebuild":
		if strings.HasPrefix(resource, "build/") {
			return codebuild.Scheme, arg, true
		}
	case "cloudformation":
		// arn:aws:cloudformation:...:stack/<name>/<id> — ListStackResources
		// accepts the full stack ARN as StackName.
		if strings.HasPrefix(resource, "stack/") {
			return cfnstack.Scheme, arg, true
		}
	case "logs":
		// arn:aws:logs:...:log-group:<name>[:*] -> the bare group name.
		if name := strings.TrimPrefix(resource, "log-group:"); name != resource {
			return loggroup.Scheme, strings.TrimSuffix(name, ":*"), true
		}
	}
	return "", "", false
}

func isKnownScheme(s string, resolvers map[string]resolog.Resolver) bool {
	_, ok := resolvers[s]
	return ok
}

func buildBackend(ctx context.Context, name string, cfg *aws.Config, opts poll.Options) (resolog.Backend, error) {
	switch name {
	case "poll":
		if cfg == nil {
			return nil, fmt.Errorf("backend %q needs AWS config, which failed to load", name)
		}
		return poll.New(cwl.NewFromConfig(*cfg), opts), nil
	case "live":
		if cfg == nil {
			return nil, fmt.Errorf("backend %q needs AWS config, which failed to load", name)
		}
		// StartLiveTail identifies log groups by ARN, so the live backend needs the
		// caller's account id (region comes from the config). One STS call at start.
		account, err := callerAccount(ctx, *cfg)
		if err != nil {
			return nil, fmt.Errorf("backend %q: %w", name, err)
		}
		// opts.FilterPattern doubles as the live backend's filter: both backends
		// take the same --filter flag, so the poll Options struct carries it
		// through even though only poll.New consumes Options directly.
		livetailOpts := []livetail.Option{
			livetail.WithNotify(func(m string) { fmt.Fprintln(os.Stderr, "resolog:", m) }),
		}
		if opts.FilterPattern != "" {
			livetailOpts = append(livetailOpts, livetail.WithFilterPattern(opts.FilterPattern))
		}
		return livetail.New(cwl.NewFromConfig(*cfg), cfg.Region, account, livetailOpts...), nil
	default:
		return nil, fmt.Errorf("unknown backend %q", name)
	}
}

// callerAccount returns the AWS account id of the active credentials via STS
// GetCallerIdentity. The live backend needs it to form log-group ARNs.
func callerAccount(ctx context.Context, cfg aws.Config) (string, error) {
	out, err := awssts.NewFromConfig(cfg).GetCallerIdentity(ctx, &awssts.GetCallerIdentityInput{})
	if err != nil {
		return "", fmt.Errorf("resolving AWS account id (sts:GetCallerIdentity): %w", err)
	}
	return aws.ToString(out.Account), nil
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
