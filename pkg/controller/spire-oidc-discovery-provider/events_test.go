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
package spire_oidc_discovery_provider

import (
	"context"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	"github.com/openshift/zero-trust-workload-identity-manager/api/v1alpha1"
	"github.com/openshift/zero-trust-workload-identity-manager/pkg/client/fakes"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestMissingParentEventIsAssociatedWithOperandAndDeduplicated(t *testing.T) {
	fc := &fakes.FakeCustomCtrlClient{}
	recorder := record.NewFakeRecorder(20)
	r := &SpireOidcDiscoveryProviderReconciler{ctrlClient: fc, eventRecorder: recorder, log: logr.Discard()}
	persisted := &v1alpha1.SpireOIDCDiscoveryProvider{ObjectMeta: metav1.ObjectMeta{Name: "cluster", UID: "operand"}}
	fc.GetStub = func(_ context.Context, _ client.ObjectKey, obj client.Object) error {
		if operand, ok := obj.(*v1alpha1.SpireOIDCDiscoveryProvider); ok {
			*operand = *persisted.DeepCopy()
			return nil
		}
		return apierrors.NewNotFound(schema.GroupResource{Resource: "zerotrustworkloadidentitymanagers"}, "cluster")
	}
	fc.StatusUpdateWithRetryStub = func(_ context.Context, obj client.Object, _ ...client.SubResourceUpdateOption) error {
		persisted = obj.(*v1alpha1.SpireOIDCDiscoveryProvider).DeepCopy()
		return nil
	}
	for attempt := 0; attempt < 2; attempt++ {
		if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}); err != nil {
			t.Fatal(err)
		}
		if attempt == 0 {
			select {
			case got := <-recorder.Events:
				if !strings.HasPrefix(got, "Warning ParentUnavailable ") {
					t.Fatalf("unexpected event %q", got)
				}
			default:
				t.Fatal("missing parent event")
			}
		}
		select {
		case got := <-recorder.Events:
			t.Fatalf("unexpected repeated event %q", got)
		default:
		}
	}
	// A failed initial Get has no loaded object on which to record an Event.
	fc.GetStub = nil
	fc.GetReturns(apierrors.NewForbidden(schema.GroupResource{Resource: "operands"}, "cluster", nil))
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}); err == nil {
		t.Fatal("expected initial Get error")
	}
	select {
	case got := <-recorder.Events:
		t.Fatalf("event without a loaded target: %q", got)
	default:
	}
}
