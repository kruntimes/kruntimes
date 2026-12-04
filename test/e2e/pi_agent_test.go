package e2e

// Exercise the persistent Session connection and progress forwarding without
// provider credentials. The fixture intentionally leaves the model unset.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kruntimes/kruntimes/api/runextensionapi"
	"github.com/kruntimes/kruntimes/api/v1alpha1"
	"github.com/kruntimes/kruntimes/internal/krt"
)

func TestPiAgentRuntimeRejectsInvalidSessionOperations(t *testing.T) {
	t.Parallel()
	name := fmt.Sprintf("pi-agent-%d", time.Now().UnixNano())
	ensureRuntimeWithRunsCapacity(t, name, piAgentRuntimeImage(), 9092, 1)

	// The system prompt annotation is the demo Runtime's caller contract; it is
	// public metadata copied to RegisterSessionRequest.metadata by runtimed.
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "e2e-pi-agent-",
			Namespace:    testNamespace,
			Annotations:  map[string]string{"kruntimes.io/system-prompt": "You are a test agent."},
		},
		Spec: v1alpha1.RunSpec{
			Runtime: name,
			Mode:    v1alpha1.RunMode{Session: &v1alpha1.RunSessionMode{}},
		},
	}
	if err := k8sClient.Create(t.Context(), run); err != nil {
		t.Fatalf("create Pi Agent Session Run: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), run) })
	waitForRunPhase(t, run, 45*time.Second, v1alpha1.RunReady)

	client := aggregatedAPIClient(t, sessionGatewayToken(t, run))
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	session, err := client.Sessions().NewExecutor(ctx, run.Namespace, run.Name, nil)
	if err != nil {
		t.Fatalf("open Pi Agent Session: %v", err)
	}
	defer session.Close()

	assertPiAgentOperationRejected(t, ctx, session, runextensionapi.Operation{
		Command: &runextensionapi.Command{Shell: "echo hi"},
	}, "shell commands are not supported")
	assertPiAgentOperationRejected(t, ctx, session, runextensionapi.Operation{
		Command: &runextensionapi.Command{
			Argv:  []string{"kruntime-agent", "message"},
			Stdin: []byte{0xff},
		},
	}, "stdin must be valid UTF-8 text")

	var progressSeen bool
	_, err = session.Exec(ctx, runextensionapi.Operation{Command: &runextensionapi.Command{
		Argv:  []string{"kruntime-agent", "message"},
		Stdin: []byte("你好，请介绍一下你能做什么。"),
	}}, &runextensionapi.ExecOptions{OnEvent: func(event runextensionapi.OperationEvent) error {
		if event.Progress != nil && event.Progress.Kind == "status" && event.Progress.Message == "Generating response" {
			progressSeen = true
		}
		return nil
	}})
	var failed *runextensionapi.OperationFailedError
	if !progressSeen || !errors.As(err, &failed) || failed.Code != int32(codes.Internal) {
		t.Fatalf("unconfigured Pi turn: progress seen = %t, error = %v, want progress and a terminal model failure", progressSeen, err)
	}

	cmd := krt.NewRootCmd()
	var stderr strings.Builder
	cmd.SetIn(strings.NewReader("你好，能帮忙吗？\n"))
	cmd.SetOut(io.Discard)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{
		"session", "attach", run.Name, "--namespace", run.Namespace,
		"--input", "stdin", "--show-events", "--", "kruntime-agent", "message",
	})
	err = cmd.ExecuteContext(ctx)
	if err == nil || !strings.Contains(err.Error(), "agent Runtime failed to process the message") ||
		!strings.Contains(stderr.String(), "Session progress (status): Generating response") {
		t.Fatalf("krt attach with plain text: stderr = %q, error = %v, want progress and a terminal model failure", stderr.String(), err)
	}

	requestRunCancel(t, run)
	waitForRunPhase(t, run, 20*time.Second, v1alpha1.RunCancelled)
	assertCancelledRun(t, run)
}

// assertPiAgentOperationRejected submits one operation through the aggregated
// Session API and requires the Runtime Server's validation error. A transport
// or gateway error would not contain the expected message, so this also proves
// the streaming operation RPC was reached.
func assertPiAgentOperationRejected(t *testing.T, ctx context.Context, session *runextensionapi.SessionExecutor, operation runextensionapi.Operation, want string) {
	t.Helper()
	_, err := session.Exec(ctx, operation, nil)
	var failed *runextensionapi.OperationFailedError
	if !errors.As(err, &failed) || failed.Code != int32(codes.InvalidArgument) || !strings.Contains(failed.Message, want) {
		t.Fatalf("invalid Pi Agent Session operation error = %q, want it to contain %q", err, want)
	}
}
