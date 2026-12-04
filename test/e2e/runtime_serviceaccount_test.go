package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kruntimes/kruntimes/api/runextensionapi"
	"github.com/kruntimes/kruntimes/api/v1alpha1"
)

func TestRuntimeSessionUsesCustomServiceAccount(t *testing.T) {
	t.Parallel()
	name := fmt.Sprintf("runtime-pod-reader-%d", time.Now().UnixNano())
	serviceAccountName := name
	serviceAccount := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: serviceAccountName, Namespace: testNamespace}}
	if err := k8sClient.Create(t.Context(), serviceAccount); err != nil {
		t.Fatalf("create Runtime ServiceAccount: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), serviceAccount) })
	role := &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: serviceAccountName, Namespace: testNamespace},
		Rules:      []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"list"}}},
	}
	if err := k8sClient.Create(t.Context(), role); err != nil {
		t.Fatalf("create Runtime Role: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), role) })
	binding := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: role.Name, Namespace: testNamespace},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: role.Name},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: serviceAccountName, Namespace: testNamespace}},
	}
	if err := k8sClient.Create(t.Context(), binding); err != nil {
		t.Fatalf("create Runtime RoleBinding: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), binding) })

	runtimeObject := &v1alpha1.Runtime{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
		Spec: v1alpha1.RuntimeSpec{
			Template: runtimePodTemplate(pythonRuntimeImage(), 9092),
			Port:     9092,
			Replicas: 1,
			Capacity: &v1alpha1.RuntimeCapacity{Resources: corev1.ResourceList{
				corev1.ResourceName(v1alpha1.RuntimeResourceRuns): *resource.NewQuantity(1, resource.DecimalSI),
			}},
		},
	}
	runtimeObject.Spec.Template.Spec.ServiceAccountName = serviceAccountName
	if err := k8sClient.Create(t.Context(), runtimeObject); err != nil {
		t.Fatalf("create Python Runtime: %v", err)
	}
	cleanupRuntime(t, name)
	waitForRuntimePod(t, name, pythonRuntimeImage(), runtimedImage(), 1, "Python Runtime Pod")

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "e2e-runtime-pod-reader-", Namespace: testNamespace},
		Spec:       v1alpha1.RunSpec{Runtime: name, Mode: v1alpha1.RunMode{Session: &v1alpha1.RunSessionMode{}}},
	}
	if err := k8sClient.Create(t.Context(), run); err != nil {
		t.Fatalf("create Session Run: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), run) })
	waitForRunPhase(t, run, 45*time.Second, v1alpha1.RunReady)

	pod, err := coreClientset.CoreV1().Pods(run.Namespace).Get(t.Context(), run.Status.AssignedPod, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get assigned Runtime Pod: %v", err)
	}
	if pod.Spec.ServiceAccountName != serviceAccountName {
		t.Fatalf("Runtime Pod ServiceAccount = %q, want %q", pod.Spec.ServiceAccountName, serviceAccountName)
	}

	client := aggregatedAPIClient(t, sessionGatewayToken(t, run))
	operation, err := runSessionOperation(t.Context(), client, run, runextensionapi.Operation{
		Command: &runextensionapi.Command{Argv: []string{"python", "-c", listPodsWithServiceAccount, run.Namespace, pod.Name}},
	})
	if err != nil || operation.ExitCode != 0 {
		t.Fatalf("list Pods from Session: exit=%d stderr=%q error=%v", operation.ExitCode, operation.Stderr, err)
	}
	var podNames []string
	if err := json.Unmarshal(operation.Stdout, &podNames); err != nil || !slices.Contains(podNames, pod.Name) {
		t.Fatalf("list Pods returned %q with error %v, want Pod %q", operation.Stdout, err, pod.Name)
	}
}

// Use the mounted ServiceAccount token and CA from the built-in Python image.
// A field selector keeps the command output bounded as other E2E Pods come up.
const listPodsWithServiceAccount = `
import json
import ssl
import sys
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

namespace, pod_name = sys.argv[1:]
credentials = Path("/var/run/secrets/kubernetes.io/serviceaccount")
token = (credentials / "token").read_text().strip()
context = ssl.create_default_context(cafile=str(credentials / "ca.crt"))
query = urlencode({"fieldSelector": "metadata.name=" + pod_name})
request = Request(
    f"https://kubernetes.default.svc/api/v1/namespaces/{namespace}/pods?{query}",
    headers={"Authorization": f"Bearer {token}"},
)
with urlopen(request, context=context, timeout=10) as response:
    print(json.dumps([pod["metadata"]["name"] for pod in json.load(response)["items"]]))
`
