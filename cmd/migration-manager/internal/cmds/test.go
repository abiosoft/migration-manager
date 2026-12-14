package cmds

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	"github.com/FuturFusion/migration-manager/internal/version"
	"github.com/FuturFusion/migration-manager/shared/api"
)

type CmdTest struct {
	Global *CmdGlobal
}

const migrationTestSchemaVersion = 4

func (r *migrationTestRecord) logf(output io.Writer, format string, args ...any) {
	line := fmt.Sprintf("[%s] %s", time.Now().UTC().Format(time.RFC3339), fmt.Sprintf(format, args...))
	// Keep the snapshot history when recovering records created before CLI logging.
	if r.Log != nil {
		r.Log = append(r.Log, line)
	}

	fmt.Fprintln(output, line)
}

func (c *CmdTest) Command() *cobra.Command {
	cmd := &cobra.Command{
		Use:    "test",
		Short:  "Run end-to-end migration tests",
		Hidden: true,
		Args:   cobra.NoArgs,
	}

	cmd.RunE = func(cmd *cobra.Command, args []string) error { return cmd.Help() }

	prepare := cmdTestPrepare{global: c.Global}
	cmd.AddCommand(prepare.Command())
	run := cmdTestPrepare{global: c.Global, execute: true}
	cmd.AddCommand(run.Command())
	recoverCmd := cmdTestRecover{global: c.Global}
	cmd.AddCommand(recoverCmd.Command())
	finish := func() {}
	cmd.PersistentPreRunE = func(child *cobra.Command, args []string) error {
		if child == cmd {
			return nil
		}

		timeout, err := child.Flags().GetDuration("timeout")
		if err != nil || timeout <= 0 {
			return fmt.Errorf("Test timeout must be positive")
		}

		parent := child.Context()
		ctx, cancel := context.WithTimeout(parent, timeout)
		previousContext := c.Global.requestContext
		previousAutonomous := c.Global.autonomous
		c.Global.requestContext = ctx
		c.Global.autonomous = true
		child.SetContext(ctx)
		finish = func() {
			cancel()
			c.Global.requestContext = previousContext
			c.Global.autonomous = previousAutonomous
			child.SetContext(parent)
		}

		if c.Global.Cmd != nil {
			err = c.Global.PreRun(child, args)
			if err != nil {
				finish()
			}
		}

		return err
	}

	for _, child := range cmd.Commands() {
		run := child.RunE
		child.RunE = func(command *cobra.Command, args []string) error {
			defer func() { finish() }()
			err := run(command, args)
			if err != nil {
				return fmt.Errorf("[%s] %w", time.Now().UTC().Format(time.RFC3339), err)
			}

			return nil
		}
	}

	return cmd
}

type cmdTestPrepare struct {
	global  *CmdGlobal
	execute bool

	flagBatches         []string
	flagTimeout         time.Duration
	flagResultsDir      string
	flagPollInterval    time.Duration
	flagCleanupTimeout  time.Duration
	flagVerify          bool
	flagCheckAgent      bool
	flagExpectedVersion string
	flagUIURL           string
}

func (c *cmdTestPrepare) Command() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "prepare",
		Short: "Capture selected batches and inventory without starting migrations",
		Args:  cobra.NoArgs,
		RunE:  c.Run,
	}

	cmd.Flags().StringArrayVar(&c.flagBatches, "batch", nil, "Existing batch to include (repeatable, case-insensitive with exact matches preferred)")
	cmd.Flags().DurationVar(&c.flagTimeout, "timeout", time.Hour, "Maximum preparation duration")
	cmd.Flags().StringVar(&c.flagResultsDir, "results-dir", "migration-test-results", "Directory for test records")
	cmd.Flags().StringVar(&c.flagUIURL, "ui-url", "", "Public Migration Manager base URL for report links (inferred when possible)")
	if c.execute {
		cmd.Use = "run"
		cmd.Short = "Reset selected batches, migrate, and verify target properties"
		cmd.Long = `Fully reset the selected batches, deleting their completed target VMs and migration volumes.
Restore source power, refresh inventory, and run the batches using their existing migration windows.
Completed target VMs are retained after a successful run; failures trigger bounded cleanup.
Target properties are verified by default; --verify=false records workflow completion only.
Running guests must report processes through their agent by default. Use --check-agent=false to skip this check.
Checks do not validate file contents or application health.
Use the same results directory for runs sharing a lab so the runner can prevent overlapping invocations.`
		cmd.Flags().Lookup("timeout").Usage = "Maximum duration for preparation, reset, source sync, migration, and verification"
		cmd.Flags().DurationVar(&c.flagPollInterval, "poll-interval", 5*time.Second, "Interval between migration progress checks")
		cmd.Flags().DurationVar(&c.flagCleanupTimeout, "cleanup-timeout", 5*time.Minute, "Maximum additional duration for cleanup after failure or interruption")
		cmd.Flags().BoolVar(&c.flagVerify, "verify", true, "Compare target properties with the captured baseline and final placement")
		cmd.Flags().BoolVar(&c.flagCheckAgent, "check-agent", true, "Also wait for agent-reported guest processes on VMs expected to run")
		cmd.Flags().StringVar(&c.flagExpectedVersion, "expected-version", "", "Require this daemon version before changing any batches")
	}

	return cmd
}

type migrationTestRecord struct {
	SchemaVersion         int                            `json:"schema_version"`
	ID                    string                         `json:"id"`
	Status                string                         `json:"status"`
	StartedAt             time.Time                      `json:"started_at"`
	CompletedAt           time.Time                      `json:"completed_at"`
	Timeout               string                         `json:"timeout"`
	PollInterval          string                         `json:"poll_interval,omitempty"`
	CleanupTimeout        string                         `json:"cleanup_timeout,omitempty"`
	ClientVersion         string                         `json:"client_version"`
	ServerVersion         string                         `json:"server_version"`
	BatchStates           map[string]api.BatchStatusType `json:"batch_states,omitempty"`
	BatchNames            []string                       `json:"batch_names"`
	Batches               []migrationTestBatchSnapshot   `json:"batches"`
	Error                 string                         `json:"error,omitempty"`
	InitialQueue          []api.QueueEntry               `json:"initial_queue,omitempty"`
	Log                   []string                       `json:"log,omitempty"`
	Observations          []migrationTestObservation     `json:"observations,omitempty"`
	CleanupErrors         []string                       `json:"cleanup_errors,omitempty"`
	VerifyProperties      bool                           `json:"verify_properties"`
	CheckAgent            bool                           `json:"check_agent"`
	Verifications         []migrationTestVerification    `json:"verifications,omitempty"`
	ServerEndpoint        string                         `json:"server_endpoint,omitempty"`
	ServerFingerprint     string                         `json:"server_fingerprint,omitempty"`
	PendingCleanup        []string                       `json:"pending_cleanup,omitempty"`
	RecoveryAttempts      []migrationTestRecovery        `json:"recovery_attempts,omitempty"`
	ExpectedServerVersion string                         `json:"expected_server_version,omitempty"`
	InitialStartDates     map[string]time.Time           `json:"initial_start_dates,omitempty"`
	WorkerLogs            []migrationTestWorkerLog       `json:"worker_logs,omitempty"`
	DiagnosticErrors      []string                       `json:"diagnostic_errors,omitempty"`
	UIURL                 string                         `json:"ui_url,omitempty"`
	UpdatedAt             time.Time                      `json:"updated_at"`
	ReportError           string                         `json:"report_error,omitempty"`
}

type migrationTestObservation struct {
	At      time.Time        `json:"at"`
	Entries []api.QueueEntry `json:"entries"`
}

type migrationTestBatchSnapshot struct {
	Batch     api.Batch      `json:"batch"`
	Instances []api.Instance `json:"instances"`
}

func (c *cmdTestPrepare) Run(cmd *cobra.Command, args []string) (runErr error) {
	if len(c.flagBatches) == 0 {
		return fmt.Errorf("Select at least one batch with --batch")
	}

	if c.flagTimeout <= 0 {
		return fmt.Errorf("Timeout must be positive")
	}

	if c.execute && (c.flagPollInterval <= 0 || c.flagCleanupTimeout <= 0) {
		return fmt.Errorf("Poll interval and cleanup timeout must be positive")
	}

	if !c.flagVerify && c.flagCheckAgent && cmd.Flags().Changed("check-agent") {
		return fmt.Errorf("--check-agent requires target verification")
	}

	if strings.TrimSpace(c.flagResultsDir) == "" {
		return fmt.Errorf("Results directory must not be empty")
	}

	uiURL, err := migrationTestUIURL(c.flagUIURL)
	if err != nil {
		return err
	}

	seen := map[string]bool{}
	for _, name := range c.flagBatches {
		if strings.TrimSpace(name) == "" || seen[name] {
			return fmt.Errorf("Batch names must be nonempty and unique: %q", name)
		}

		seen[name] = true
	}

	if uiURL == "" && !c.global.FlagForceLocal {
		remote := c.global.GetDefaultRemote()
		parsed, parseErr := url.Parse(remote.Addr)
		if parseErr == nil && parsed.Scheme == "https" {
			uiURL, err = migrationTestUIURL(parsed.Scheme + "://" + parsed.Host)
			if err != nil {
				uiURL = ""
			}
		}
	}

	ctx := cmd.Context()
	if c.execute {
		var stop context.CancelFunc
		ctx, stop = signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		defer stop()
	}

	ctx, cancel := context.WithTimeout(ctx, c.flagTimeout)
	defer cancel()

	record := migrationTestRecord{
		SchemaVersion:         migrationTestSchemaVersion,
		ID:                    uuid.NewString(),
		Status:                "preparing",
		StartedAt:             time.Now().UTC(),
		Timeout:               c.flagTimeout.String(),
		ClientVersion:         version.Version,
		BatchNames:            c.flagBatches,
		Log:                   []string{},
		Batches:               []migrationTestBatchSnapshot{},
		VerifyProperties:      c.flagVerify,
		CheckAgent:            c.flagVerify && c.flagCheckAgent,
		ExpectedServerVersion: c.flagExpectedVersion,
		UIURL:                 uiURL,
	}

	if c.execute {
		record.PollInterval = c.flagPollInterval.String()
		record.CleanupTimeout = c.flagCleanupTimeout.String()
	}

	err = os.MkdirAll(c.flagResultsDir, 0o700)
	if err != nil {
		return err
	}

	var lock *migrationTestLock
	if c.execute {
		lock, err = acquireMigrationTestLock(c.flagResultsDir)
		if err != nil {
			return err
		}

		defer func() { runErr = errors.Join(runErr, lock.file.Close()) }()
		err = lock.checkPending(c.flagResultsDir)
		if err != nil {
			return err
		}
	}

	dir := filepath.Join(c.flagResultsDir, record.ID)
	err = os.Mkdir(dir, 0o700)
	if err != nil {
		return err
	}

	file := filepath.Join(dir, "record.json")
	record.logf(cmd.OutOrStderr(), "Preparing migration test %s; record: %s", record.ID, file)
	record.logf(cmd.OutOrStderr(), "HTML report: %s", filepath.Join(dir, "result.html"))
	err = writeMigrationTestRecord(file, &record)
	if err != nil {
		return err
	}

	if lock != nil {
		err = lock.setRunID(record.ID)
		if err != nil {
			return err
		}
	}

	if record.ReportError != "" {
		record.logf(cmd.ErrOrStderr(), "Warning: %s; inspect %s", record.ReportError, file)
	}

	defer func() {
		record.CompletedAt = time.Now().UTC()
		record.Status = "prepared"
		if c.execute {
			record.Status = "migration_complete"
			if c.flagVerify {
				record.Status = "checks_passed"
			}
		}

		if runErr != nil {
			record.Status = "failed"
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				record.Status = "timed_out"
			} else if errors.Is(ctx.Err(), context.Canceled) {
				record.Status = "interrupted"
			}

			record.Error = runErr.Error()
		} else {
			record.PendingCleanup = nil
		}

		record.logf(cmd.OutOrStderr(), "Migration test %s: %s", record.ID, record.Status)
		err := writeMigrationTestRecord(file, &record)
		runErr = errors.Join(runErr, err)
		if record.ReportError != "" {
			record.logf(cmd.ErrOrStderr(), "Warning: %s; inspect %s", record.ReportError, file)
		}

		if err == nil && lock != nil && len(record.PendingCleanup) == 0 {
			runErr = errors.Join(runErr, lock.setRunID(""))
		}
	}()

	var server api.ServerUntrusted
	err = c.get(ctx, "", "", &server)
	if err != nil {
		return err
	}

	record.ServerVersion = server.ServerVersion
	if record.UIURL == "" {
		c.discoverReportURL(ctx, &record)
	}

	if c.flagExpectedVersion != "" && c.flagExpectedVersion != server.ServerVersion {
		return fmt.Errorf("Expected daemon version %q, connected to %q", c.flagExpectedVersion, server.ServerVersion)
	}

	if c.execute {
		if !slices.Contains(server.APIExtensions, api.APIExtensionTestRunGuard) || (c.flagVerify && !slices.Contains(server.APIExtensions, api.APIExtensionTargetObservation)) {
			return fmt.Errorf("Daemon version %q lacks the API capabilities required for this test run", server.ServerVersion)
		}

		record.ServerEndpoint, err = c.serverEndpoint()
		if err != nil {
			return err
		}

		record.ServerFingerprint = server.ServerFingerprint
		if record.ServerFingerprint == "" {
			return fmt.Errorf("Daemon does not report a server fingerprint required for recoverable runs")
		}

		err = validateSHA256Format(record.ServerFingerprint)
		if err != nil {
			return err
		}
	}

	names, err := c.resolveBatchNames(ctx)
	if err != nil {
		return err
	}

	record.BatchNames = names
	for _, name := range record.BatchNames {
		endpoint := "/batches/" + url.PathEscape(name)
		var snapshot migrationTestBatchSnapshot
		err = c.get(ctx, endpoint, "", &snapshot.Batch)
		if err != nil {
			return fmt.Errorf("Failed to read batch %q: %w", name, err)
		}

		err = c.get(ctx, endpoint+"/instances", "recursion=1", &snapshot.Instances)
		if err != nil {
			return fmt.Errorf("Failed to read instances for batch %q: %w", name, err)
		}

		if len(snapshot.Instances) == 0 {
			return fmt.Errorf("Batch %q has no instances", name)
		}

		record.Batches = append(record.Batches, snapshot)
	}

	if c.execute {
		return c.runMigrations(ctx, cmd, &record, file)
	}

	return ctx.Err()
}

func (c *cmdTestPrepare) resolveBatchNames(ctx context.Context) ([]string, error) {
	var paths []string
	err := c.get(ctx, "/batches", "", &paths)
	if err != nil {
		return nil, fmt.Errorf("Failed to list batches: %w", err)
	}

	names := make([]string, 0, len(c.flagBatches))
	for _, requested := range c.flagBatches {
		var matches []string
		for _, path := range paths {
			name := strings.TrimPrefix(path, "/"+api.APIVersion+"/batches/")
			if name == requested {
				matches = []string{name}
				break
			}

			if strings.EqualFold(name, requested) {
				matches = append(matches, name)
			}
		}

		if len(matches) == 0 {
			return nil, fmt.Errorf("Batch %q not found", requested)
		}

		if len(matches) > 1 {
			return nil, fmt.Errorf("Batch %q is ambiguous. Use the exact name of one of %q", requested, matches)
		}

		if slices.Contains(names, matches[0]) {
			return nil, fmt.Errorf("Batch %q was selected more than once", matches[0])
		}

		names = append(names, matches[0])
	}

	return names, nil
}

func (c *cmdTestPrepare) get(ctx context.Context, endpoint string, query string, result any) error {
	response, _, err := c.global.makeHTTPRequestContext(ctx, endpoint, http.MethodGet, query, nil)
	if err != nil {
		return err
	}

	return responseToStruct(response, result)
}

func writeMigrationTestRecord(path string, record *migrationTestRecord) error {
	record.UpdatedAt = time.Now().UTC()
	record.ReportError = ""
	report, reportErr := renderMigrationTestReport(*record)
	if reportErr != nil {
		record.ReportError = "HTML report could not be rendered: " + reportErr.Error()
	}

	err := writeMigrationTestJSON(path, record)
	if err != nil {
		return err
	}

	// HTML export failures must not interrupt journal updates or cleanup.
	if reportErr != nil {
		return nil
	}

	err = writeMigrationTestFile(filepath.Join(filepath.Dir(path), "result.html"), report)
	if err == nil {
		return nil
	}

	record.ReportError = "HTML report could not be updated: " + err.Error()
	return writeMigrationTestJSON(path, record)
}

func writeMigrationTestJSON(path string, record *migrationTestRecord) error {
	content, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return err
	}

	return writeMigrationTestFile(path, append(content, '\n'))
}

func writeMigrationTestFile(path string, content []byte) error {
	temporary := path + ".tmp"
	file, err := os.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}

	_, writeErr := file.Write(content)
	err = errors.Join(writeErr, file.Sync(), file.Close())
	if err != nil {
		return err
	}

	err = os.Rename(temporary, path)
	if err != nil {
		return err
	}

	return syncMigrationTestDirectory(filepath.Dir(path))
}
