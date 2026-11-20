/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//nolint:revive // Match the existing controller package name.
package zero_trust_workload_identity_manager

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/openshift/zero-trust-workload-identity-manager/api/v1alpha1"
	"github.com/openshift/zero-trust-workload-identity-manager/pkg/client/fakes"
	operatorv1 "github.com/operator-framework/api/pkg/operators/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestUpgradeableEventsRequirePersistedTransitions(t *testing.T) {
	fc := &fakes.FakeCustomCtrlClient{}
	r := newTestReconciler(fc)
	recorder := record.NewFakeRecorder(20)
	r.eventRecorder = recorder
	r.operatorConditionName = "operator"
	target := &v1alpha1.ZeroTrustWorkloadIdentityManager{ObjectMeta: metav1.ObjectMeta{Name: "cluster", UID: "parent"}}
	persisted := &operatorv1.OperatorCondition{ObjectMeta: metav1.ObjectMeta{Name: "operator"}}
	fc.GetStub = func(_ context.Context, _ client.ObjectKey, obj client.Object) error {
		*obj.(*operatorv1.OperatorCondition) = *persisted.DeepCopy()
		return nil
	}
	var writeErr error
	fc.StatusUpdateWithRetryStub = func(_ context.Context, obj client.Object, _ ...client.SubResourceUpdateOption) error {
		if writeErr != nil {
			return writeErr
		}
		persisted = obj.(*operatorv1.OperatorCondition).DeepCopy()
		return nil
	}
	expect := func(reason string) {
		t.Helper()
		select {
		case got := <-recorder.Events:
			if reason == "" || !strings.Contains(got, "Normal "+reason) {
				t.Fatalf("unexpected event %q; wanted %q", got, reason)
			}
		default:
			if reason != "" {
				t.Fatalf("missing %s", reason)
			}
		}
	}
	sync := func(blocked bool) {
		t.Helper()
		err := r.updateOperatorCondition(context.Background(), blocked, nil, target)
		if (err != nil) != (writeErr != nil) {
			t.Fatalf("unexpected update error: %v", err)
		}
	}
	// Initial allowed state is not a recovery.
	sync(false)
	expect("")
	writeErr = errors.New("forbidden")
	sync(true)
	expect("")
	writeErr = nil
	sync(true)
	expect("UpgradeableBlocked")
	writes := fc.StatusUpdateWithRetryCallCount()
	sync(true)
	expect("")
	if fc.StatusUpdateWithRetryCallCount() != writes {
		t.Fatal("unchanged OLM status was written again")
	}
	sync(false)
	expect("UpgradeableRestored")
	// Missing operands do not block; existing unready operands do.
	missing := []v1alpha1.OperandStatus{{Kind: "SpireAgent", Ready: "false", Message: OperandMessageCRNotFound}}
	if err := r.updateOperatorCondition(context.Background(), false, missing, target); err != nil {
		t.Fatal(err)
	}
	expect("")
	existing := []v1alpha1.OperandStatus{{Kind: "SpireAgent", Ready: "false", Message: "not ready"}}
	if err := r.updateOperatorCondition(context.Background(), false, existing, target); err != nil {
		t.Fatal(err)
	}
	expect("UpgradeableBlocked")
	fc.GetStub = nil
	fc.GetReturns(apierrors.NewNotFound(schema.GroupResource{Resource: "operatorconditions"}, "operator"))
	writes = fc.StatusUpdateWithRetryCallCount()
	if err := r.updateOperatorCondition(context.Background(), false, nil, target); err != nil {
		t.Fatal(err)
	}
	expect("")
	if fc.StatusUpdateWithRetryCallCount() != writes {
		t.Fatal("status persisted outside OLM")
	}
}
