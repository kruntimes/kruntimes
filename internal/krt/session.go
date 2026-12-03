package krt

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/term"
	"k8s.io/cli-runtime/pkg/genericclioptions"

	"github.com/kruntimes/kruntimes/sdk/go/sandbox"
)

const (
	sessionInputShell   = "shell"
	sessionInputStdin   = "stdin"
	sessionOutputText   = "text"
	sessionOutputNDJSON = "ndjson"
)

func newSessionCmd(getter genericclioptions.RESTClientGetter) *cobra.Command {
	command := &cobra.Command{Use: "session", Short: "Operate an existing ready Session Run."}
	command.AddCommand(newSessionExecCmd(getter), newSessionAttachCmd(getter))
	return command
}

func newSessionExecCmd(getter genericclioptions.RESTClientGetter) *cobra.Command {
	var output string
	var showEvents bool
	command := &cobra.Command{
		Use:          "exec <run> -- <command> [args...]",
		Short:        "Execute one command in a ready Session Run.",
		Args:         cobra.MinimumNArgs(2),
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := validateSessionOutput(output); err != nil {
				return err
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
			defer stop()
			opened, err := openKRTSandbox(ctx, getter, args[0])
			if err != nil {
				return err
			}
			session, err := opened.OpenSession(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = session.Close() }()
			return runSessionOperation(ctx, session, sandbox.Operation{Command: &sandbox.Command{Argv: args[1:]}}, output, showEvents, cmd.OutOrStdout(), cmd.ErrOrStderr())
		},
	}
	command.Flags().StringVarP(&output, "output", "o", sessionOutputText, "Event output: text or ndjson")
	command.Flags().BoolVar(&showEvents, "show-events", false, "Show Session operation IDs, progress, and completion messages in text output")
	return command
}

func newSessionAttachCmd(getter genericclioptions.RESTClientGetter) *cobra.Command {
	options := sessionAttachInput{}
	var output string
	var history string
	var env []string
	var timeout time.Duration
	var showEvents bool
	command := &cobra.Command{
		Use:          "attach <run> [-- <command> [args...]]",
		Short:        "Submit operations to an existing Session Run, one line at a time.",
		SilenceUsage: true,
		Args: func(cmd *cobra.Command, args []string) error {
			runArgs := len(args)
			if dash := cmd.ArgsLenAtDash(); dash >= 0 {
				runArgs = dash
			}
			if runArgs != 1 {
				return errors.New("expected a Run name, followed by optional command arguments after --")
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := validateSessionOutput(output); err != nil {
				return err
			}
			if history != "none" && history != "all" {
				return fmt.Errorf("unsupported Session history %q: use none or all", history)
			}
			flags := cmd.Flags()
			switch options.format {
			case sessionInputShell, sessionInputStdin:
			case sessionOutputNDJSON:
				if len(args) > 1 || flags.Changed("env") ||
					flags.Changed("working-directory") || flags.Changed("timeout") {
					return errors.New("--input ndjson takes command fields from each input line")
				}
			default:
				return fmt.Errorf("unsupported Session input %q: use shell, stdin, or ndjson", options.format)
			}
			options.command.Argv = args[1:]
			options.command.TimeoutMillis = timeout.Milliseconds()
			options.command.Env = make(map[string]string, len(env))
			for _, entry := range env {
				key, value, ok := strings.Cut(entry, "=")
				if !ok || key == "" {
					return errors.New("--env expects KEY=VALUE")
				}
				options.command.Env[key] = value
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
			defer stop()
			opened, err := openKRTSandbox(ctx, getter, args[0])
			if err != nil {
				return err
			}
			session, err := opened.OpenSession(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = session.Close() }()
			if history == "all" {
				if err := replaySessionHistory(ctx, opened, output, cmd.OutOrStdout(), cmd.ErrOrStderr()); err != nil {
					return err
				}
			}
			return attachSession(ctx, session, args[0], cmd.InOrStdin(), cmd.OutOrStdout(), cmd.ErrOrStderr(), options, output, showEvents)
		},
	}
	command.Flags().StringVarP(&output, "output", "o", sessionOutputText, "Event output: text or ndjson")
	command.Flags().StringVar(&options.format, "input", sessionInputShell, "Input format: shell, stdin, or ndjson")
	command.Flags().StringVar(&history, "history", "none", "Replay retained Session operation history before reading input: none or all")
	command.Flags().StringVar(&options.command.WorkingDirectory, "working-directory", "", "Workspace-relative working directory for every command")
	command.Flags().StringArrayVar(&env, "env", nil, "Environment variable for every command (KEY=VALUE, repeatable)")
	command.Flags().DurationVar(&timeout, "timeout", 0, "Timeout for every command (for example, 5s)")
	command.Flags().BoolVar(&showEvents, "show-events", false, "Show Session operation IDs, progress, and completion messages in text output")
	return command
}

func validateSessionOutput(output string) error {
	if output != sessionOutputText && output != sessionOutputNDJSON {
		return fmt.Errorf("unsupported Session output %q: use text or ndjson", output)
	}
	return nil
}

func openKRTSandbox(ctx context.Context, getter genericclioptions.RESTClientGetter, runName string) (*sandbox.Sandbox, error) {
	config, err := restConfigFromConfig(getter)
	if err != nil {
		return nil, err
	}
	client, err := sandbox.NewFromRESTConfig(config, sandbox.Config{})
	if err != nil {
		return nil, fmt.Errorf("configure Session client: %w", err)
	}
	return client.Open(ctx, namespaceFromConfig(getter), runName)
}

type sessionAttachInput struct {
	format  string
	command sandbox.Command
}

func attachSession(ctx context.Context, session *sandbox.Session, runName string, input io.Reader, stdout, stderr io.Writer, options sessionAttachInput, outputFormat string, showEvents bool) error {
	type scannedLine struct {
		value string
		err   error
	}
	lines := make(chan scannedLine)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(input)
		scanner.Buffer(make([]byte, 64<<10), 2<<20)
		for scanner.Scan() {
			select {
			case lines <- scannedLine{value: scanner.Text()}:
			case <-ctx.Done():
				return
			}
		}
		if err := scanner.Err(); err != nil {
			select {
			case lines <- scannedLine{err: err}:
			case <-ctx.Done():
			}
		}
	}()
	interactive := false
	if file, ok := input.(*os.File); ok {
		interactive = term.IsTerminal(int(file.Fd()))
	}
	var lastFailure error
	for {
		if interactive {
			if _, err := fmt.Fprintf(stderr, "%s> ", runName); err != nil {
				return err
			}
		}
		var line scannedLine
		select {
		case <-ctx.Done():
			return fmt.Errorf("session interrupted: %w", ctx.Err())
		case next, ok := <-lines:
			if !ok {
				return lastFailure
			}
			line = next
		}
		if line.err != nil {
			return fmt.Errorf("read Session input: %w", line.err)
		}
		if options.format == sessionOutputNDJSON && strings.TrimSpace(line.value) == "" {
			continue
		}
		var operation sandbox.Operation
		switch options.format {
		case sessionOutputNDJSON:
			if err := json.Unmarshal([]byte(line.value), &operation); err != nil {
				return fmt.Errorf("decode Session operation: %w", err)
			}
		case sessionInputStdin:
			command := options.command
			command.Stdin = []byte(line.value)
			operation.Command = &command
		case sessionInputShell:
			command := options.command
			command.Shell = line.value
			operation.Command = &command
		}
		if err := runSessionOperation(ctx, session, operation, outputFormat, showEvents, stdout, stderr); err != nil {
			if ctx.Err() != nil || !isSessionOperationFailure(err) {
				return err
			}
			lastFailure = err
			if _, writeErr := fmt.Fprintln(stderr, err); writeErr != nil {
				return writeErr
			}
		}
	}
}

type sessionOperationFailure struct{ message string }

func (e sessionOperationFailure) Error() string { return e.message }

func isSessionOperationFailure(err error) bool {
	var failure sessionOperationFailure
	return errors.As(err, &failure)
}

func runSessionOperation(ctx context.Context, session *sandbox.Session, operation sandbox.Operation, format string, showEvents bool, stdout, stderr io.Writer) error {
	result, err := session.Exec(ctx, operation, &sandbox.ExecOptions{
		OnEvent: func(event sandbox.OperationEvent) error {
			return renderSessionEvent(event, format, showEvents, stdout, stderr)
		},
	})
	if err != nil {
		var failed *sandbox.OperationFailedError
		if errors.As(err, &failed) {
			return sessionOperationFailure{message: failed.Error()}
		}
		var transport *sandbox.TransportError
		if errors.As(err, &transport) {
			return fmt.Errorf("receive Session operation: %w", err)
		}
		return err
	}
	if command := result.Command; command != nil {
		if command.TimedOut {
			return sessionOperationFailure{message: "Session command timed out"}
		}
		if command.ExitCode != 0 {
			return sessionOperationFailure{message: fmt.Sprintf("Session command exited with status %d", command.ExitCode)}
		}
	}
	return nil
}

func renderSessionEvent(event sandbox.OperationEvent, format string, showEvents bool, stdout, stderr io.Writer) error {
	if format == sessionOutputNDJSON {
		return json.NewEncoder(stdout).Encode(event)
	}
	switch event.Type {
	case "accepted":
		if !showEvents {
			return nil
		}
		_, err := fmt.Fprintf(stderr, "Session operation accepted: %s\n", event.Accepted.OperationID)
		return err
	case "output":
		if event.Output == nil {
			return errors.New("session output event has no payload")
		}
		target := stdout
		if event.Output.Stream == "stderr" {
			target = stderr
		}
		_, err := target.Write(event.Output.Data)
		return err
	case "progress":
		if event.Progress == nil {
			return errors.New("session progress event has no payload")
		}
		if event.Progress.Kind == "text_delta" {
			_, err := stdout.Write(event.Progress.Data)
			return err
		}
		if !showEvents {
			return nil
		}
		_, err := fmt.Fprintf(stderr, "Session progress (%s): %s\n", event.Progress.Kind, event.Progress.Message)
		return err
	case "completed":
		if !showEvents {
			return nil
		}
		_, err := fmt.Fprintln(stderr, "Session operation completed")
		return err
	case "failed":
		return nil
	default:
		return fmt.Errorf("unsupported Session event %q", event.Type)
	}
}
