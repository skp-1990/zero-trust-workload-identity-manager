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

package status

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/openshift/zero-trust-workload-identity-manager/api/v1alpha1"
	"github.com/openshift/zero-trust-workload-identity-manager/pkg/client/fakes"
	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/record"
)

type eventHarness struct {
	obj       *v1alpha1.SpireAgent
	persisted v1alpha1.ConditionalStatus
	tracker   EventTracker
	recorder  *record.FakeRecorder
	client    *fakes.FakeCustomCtrlClient
	now       time.Time
}

func newEventHarness() *eventHarness {
	h := &eventHarness{
		obj:      &v1alpha1.SpireAgent{ObjectMeta: metav1.ObjectMeta{Name: "cluster", UID: "operand-1"}},
		recorder: record.NewFakeRecorder(100), client: &fakes.FakeCustomCtrlClient{}, now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	h.tracker.now = func() time.Time { return h.now }
	return h
}
func (h *eventHarness) run(t *testing.T, statusErr error, collect func(*Manager)) {
	t.Helper()
	h.obj.Status.ConditionalStatus = *h.persisted.DeepCopy()
	h.client.StatusUpdateWithRetryReturns(statusErr)
	m := NewManager(h.client)
	m.WithEvents(h.recorder, &h.tracker)
	collect(m)
	err := m.ApplyStatus(context.Background(), h.obj, func() *v1alpha1.ConditionalStatus { return &h.obj.Status.ConditionalStatus })
	if (err != nil) != (statusErr != nil) {
		t.Fatalf("status error: %v", err)
	}
	if err == nil {
		h.persisted = *h.obj.Status.ConditionalStatus.DeepCopy()
	}
}
func expectEvents(t *testing.T, recorder *record.FakeRecorder, reasons ...string) {
	t.Helper()
	for _, reason := range reasons {
		select {
		case got := <-recorder.Events:
			if !strings.Contains(got, reason) {
				t.Fatalf("expected %q, got %q", reason, got)
			}
			if strings.Contains(got, "secret-token") {
				t.Fatalf("sensitive error leaked: %s", got)
			}
		default:
			t.Fatalf("missing event %q", reason)
		}
	}
	select {
	case extra := <-recorder.Events:
		t.Fatalf("unexpected event: %s", extra)
	default:
	}
}

func TestFailureEventEpisodes(t *testing.T) {
	for _, tt := range []struct {
		condition, reason, event string
		state                    metav1.ConditionStatus
	}{
		{"ConfigurationValid", "ProxyConfigurationInvalid", "InvalidProxyConfiguration", metav1.ConditionFalse},
		{"ConfigurationValid", "InvalidFederationConfiguration", "InvalidFederationConfiguration", metav1.ConditionFalse},
		{"ConfigurationValid", "InvalidResources", "InvalidResources", metav1.ConditionFalse},
		{"ConfigurationValid", "InvalidTolerations", "InvalidTolerations", metav1.ConditionFalse},
		{"TTLConfigurationValid", "TTLValidationFailed", "TTLConfigurationInvalid", metav1.ConditionFalse},
		{"TTLConfigurationValid", "TTLValidationWarning", "TTLConfigurationWarning", metav1.ConditionTrue},
		{v1alpha1.Ready, "ParentUnavailable", "ParentUnavailable", metav1.ConditionFalse},
		{v1alpha1.Ready, "OwnershipUpdateFailed", "OwnershipUpdateFailed", metav1.ConditionFalse},
		{"DaemonSetAvailable", "ResourceConflict", "ResourceConflict", metav1.ConditionFalse},
		{"DaemonSetAvailable", "DaemonSetUpdateFailed", "ReconciliationFailed", metav1.ConditionFalse},
		{"OperatorConditionSynchronized", "OperatorConditionUpdateFailed", "OperatorConditionUpdateFailed", metav1.ConditionFalse},
	} {
		t.Run(tt.reason, func(t *testing.T) {
			h := newEventHarness()
			fail := func(m *Manager) {
				m.AddCondition(tt.condition, tt.reason, "secret-token in raw admission response", tt.state)
			}
			h.run(t, nil, fail)
			expectEvents(t, h.recorder, "Warning "+tt.event)
			h.run(t, nil, fail)
			expectEvents(t, h.recorder)
			h.run(t, nil, func(m *Manager) { m.AddCondition(tt.condition, "Resolved", "resolved", metav1.ConditionTrue) })
			expectEvents(t, h.recorder) // Apply success is not observed workload recovery.
			h.run(t, nil, fail)
			expectEvents(t, h.recorder, "Warning "+tt.event)
		})
	}
}

func TestFinalOutcomeAndCauseChanges(t *testing.T) {
	h := newEventHarness()
	h.run(t, nil, func(m *Manager) {
		m.AddCondition("ConfigurationValid", "InvalidResources", "bad", metav1.ConditionFalse)
		m.AddCondition("ConfigurationValid", "Valid", "fixed within reconcile", metav1.ConditionTrue)
	})
	expectEvents(t, h.recorder)
	for _, reason := range []string{"InvalidResources", "InvalidTolerations"} {
		h.run(t, nil, func(m *Manager) { m.AddCondition("ConfigurationValid", reason, "bad", metav1.ConditionFalse) })
		expectEvents(t, h.recorder, "Warning "+reason)
	}
}

func TestCreateOnlyDriftEpisodes(t *testing.T) {
	h := newEventHarness()
	enabled := func(m *Manager) {
		m.AddCondition("CreateOnlyMode", "CreateOnlyModeEnabled", "enabled", metav1.ConditionTrue)
		m.CompleteDriftCheck()
	}
	h.run(t, nil, enabled)
	expectEvents(t, h.recorder)
	for i := 0; i < 2; i++ {
		h.run(t, nil, func(m *Manager) { enabled(m); m.RecordDrift() })
		if i == 0 {
			expectEvents(t, h.recorder, "Warning CreateOnlyDriftDetected")
		} else {
			expectEvents(t, h.recorder)
		}
	}
	h.run(t, nil, enabled)
	expectEvents(t, h.recorder)
	h.run(t, nil, func(m *Manager) { enabled(m); m.RecordDrift() })
	expectEvents(t, h.recorder, "Warning CreateOnlyDriftDetected")
}

func TestWorkloadLifecycleAndRolloutDeadline(t *testing.T) {
	h := newEventHarness()
	ds := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "spire-agent", Namespace: "operator", UID: "ds-1", Generation: 1}}
	health := func(healthy bool) func(*Manager) {
		return func(m *Manager) {
			m.observeWorkload(ds, healthy, "DaemonSet has 0/1 pods ready")
			state, reason := metav1.ConditionFalse, "DaemonSetNotReady"
			if healthy {
				state, reason = metav1.ConditionTrue, "DaemonSetReady"
			}
			m.AddCondition("DaemonSetAvailable", reason, "health observation", state)
			if m.NeedsHealthRequeue() == healthy {
				t.Fatal("incorrect health requeue decision")
			}
		}
	}
	h.run(t, nil, health(false))
	expectEvents(t, h.recorder)
	h.now = h.now.Add(operandUnavailableGrace - time.Second)
	h.run(t, nil, health(false))
	expectEvents(t, h.recorder)
	// A new desired revision receives its own rollout grace period.
	ds.Generation++
	h.run(t, nil, health(false))
	expectEvents(t, h.recorder)
	h.now = h.now.Add(operandUnavailableGrace)
	h.run(t, nil, health(false))
	expectEvents(t, h.recorder, "Warning OperandUnavailable")
	h.run(t, nil, health(false))
	expectEvents(t, h.recorder)
	h.now = h.now.Add(rolloutDeadline - operandUnavailableGrace)
	h.run(t, nil, health(false))
	expectEvents(t, h.recorder, "Warning RolloutStalled")
	h.run(t, nil, health(false))
	expectEvents(t, h.recorder)
	h.run(t, nil, health(true))
	expectEvents(t, h.recorder, "Normal ComponentRecovered")
	h.run(t, nil, health(true))
	expectEvents(t, h.recorder)
	// A new object starts a new lifecycle.
	h.obj.UID = "operand-2"
	h.persisted = v1alpha1.ConditionalStatus{}
	h.run(t, nil, health(true))
	expectEvents(t, h.recorder, "Normal ComponentReady")
	h.run(t, nil, health(false))
	expectEvents(t, h.recorder)
	h.now = h.now.Add(time.Minute)
	h.run(t, nil, health(true))
	expectEvents(t, h.recorder) // A brief rollout is not a fault.
}

func TestHealthyWorkloadDoesNotAnnounceFailedComponentReady(t *testing.T) {
	h := newEventHarness()
	h.run(t, nil, func(m *Manager) {
		m.observeWorkload(&appsv1.Deployment{}, true, "")
		m.AddCondition("RouteAvailable", "RouteCreationFailed", "secret-token", metav1.ConditionFalse)
	})
	expectEvents(t, h.recorder, "Warning ReconciliationFailed")
}

func TestStatusFailureThrottlingWithoutPersistedConditions(t *testing.T) {
	h := newEventHarness()
	collect := func(m *Manager) {
		m.AddCondition("ConfigurationValid", "InvalidResources", "secret-token", metav1.ConditionFalse)
	}
	for i := 0; i < 5; i++ {
		h.run(t, errors.New("forbidden secret-token"), collect)
		switch i {
		case 0:
			expectEvents(t, h.recorder, "Warning InvalidResources")
		case 2:
			expectEvents(t, h.recorder, "Warning StatusUpdateFailed")
		default:
			expectEvents(t, h.recorder)
		}
	}
	h.now = h.now.Add(statusFailureInterval)
	h.run(t, errors.New("forbidden"), collect)
	expectEvents(t, h.recorder, "Warning StatusUpdateFailed")
	h.run(t, nil, collect)
	expectEvents(t, h.recorder)
}

func TestOrdinaryConflictDoesNotWarn(t *testing.T) {
	h := newEventHarness()
	h.run(t, nil, func(m *Manager) {
		m.AddCondition("DaemonSetAvailable", "DaemonSetUpdateFailed", "conflict", metav1.ConditionFalse)
		m.ReconcileError(apierrors.NewConflict(schema.GroupResource{Group: "apps", Resource: "daemonsets"}, "spire-agent", errors.New("retry")))
	})
	expectEvents(t, h.recorder)
}

func TestAggregateFailureAndRecovery(t *testing.T) {
	h := newEventHarness()
	aggregate := func(state metav1.ConditionStatus, reason string) func(*Manager) {
		return func(m *Manager) {
			m.AddCondition("OperandsAvailable", reason, "aggregate", state)
			m.AddCondition(v1alpha1.Ready, reason, "aggregate", state)
		}
	}
	h.run(t, nil, aggregate(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
	expectEvents(t, h.recorder)
	h.run(t, nil, aggregate(metav1.ConditionFalse, v1alpha1.ReasonFailed))
	expectEvents(t, h.recorder, "Warning ComponentDegraded")
	h.run(t, nil, aggregate(metav1.ConditionFalse, v1alpha1.ReasonFailed))
	expectEvents(t, h.recorder)
	h.run(t, nil, aggregate(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
	expectEvents(t, h.recorder)
	h.run(t, nil, aggregate(metav1.ConditionTrue, v1alpha1.ReasonReady))
	expectEvents(t, h.recorder, "Normal ComponentRecovered")
	h.run(t, nil, aggregate(metav1.ConditionTrue, v1alpha1.ReasonReady))
	expectEvents(t, h.recorder)
}

func TestAPIErrorEventsExcludeRawResponse(t *testing.T) {
	h := newEventHarness()
	forbidden := apierrors.NewForbidden(schema.GroupResource{Group: "apps", Resource: "daemonsets"}, "spire-agent", errors.New("secret-token in admission response"))
	collect := func(m *Manager) {
		m.AddCondition("DaemonSetAvailable", "DaemonSetUpdateFailed", "secret-token", metav1.ConditionFalse)
		m.ReconcileError(forbidden)
	}
	h.run(t, nil, collect)
	select {
	case got := <-h.recorder.Events:
		if !strings.Contains(got, "Warning ReconciliationFailed") || !strings.Contains(got, "daemonsets spire-agent (Forbidden)") || strings.Contains(got, "secret-token") {
			t.Fatalf("unsafe or incomplete event: %q", got)
		}
	default:
		t.Fatal("missing API failure event")
	}
	h.run(t, nil, collect)
	expectEvents(t, h.recorder)
}

func TestConfigurationRecoveryRequiresObservedHealth(t *testing.T) {
	h := newEventHarness()
	healthy := func(m *Manager) { m.observeWorkload(&appsv1.DaemonSet{}, true, "") }
	h.run(t, nil, healthy)
	expectEvents(t, h.recorder, "Normal ComponentReady")
	h.run(t, nil, func(m *Manager) {
		m.AddCondition("ConfigurationValid", "InvalidResources", "invalid", metav1.ConditionFalse)
	})
	expectEvents(t, h.recorder, "Warning InvalidResources")
	h.run(t, nil, func(m *Manager) { m.AddCondition("ConfigurationValid", "Valid", "valid", metav1.ConditionTrue) })
	expectEvents(t, h.recorder)
	h.run(t, nil, healthy)
	expectEvents(t, h.recorder, "Normal ComponentRecovered")
}

func TestHealthCacheLagIsProgressing(t *testing.T) {
	for name, check := range map[string]func(*Manager){
		"StatefulSet": func(m *Manager) {
			m.CheckStatefulSetHealth(context.Background(), "workload", "operator", "StatefulSetAvailable")
		},
		"DaemonSet": func(m *Manager) {
			m.CheckDaemonSetHealth(context.Background(), "workload", "operator", "DaemonSetAvailable")
		},
		"Deployment": func(m *Manager) {
			m.CheckDeploymentHealth(context.Background(), "workload", "operator", "DeploymentAvailable")
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newEventHarness()
			h.client.GetReturns(apierrors.NewNotFound(schema.GroupResource{Resource: "workloads"}, "workload"))
			h.run(t, nil, func(m *Manager) {
				check(m)
				if !m.NeedsHealthRequeue() {
					t.Fatal("cache lag must requeue")
				}
			})
			expectEvents(t, h.recorder)
			for _, c := range h.persisted.Conditions {
				if c.Type == v1alpha1.Ready && c.Reason != v1alpha1.ReasonInProgress {
					t.Fatalf("cache lag treated as failure: %+v", c)
				}
			}
		})
	}
}

func TestUnclassifiedAPIErrorIsNotHiddenByProgressingWorkload(t *testing.T) {
	h := newEventHarness()
	for i := 0; i < 2; i++ {
		h.run(t, nil, func(m *Manager) {
			m.AddCondition("DaemonSetAvailable", "DaemonSetNotReady", "starting up", metav1.ConditionFalse)
			m.ReconcileError(errors.New("secret-token in API response"))
		})
		if i == 0 {
			expectEvents(t, h.recorder, "Warning ReconciliationFailed")
		} else {
			expectEvents(t, h.recorder)
		}
	}
}

func TestDisabledRoutesDoNotReportFailures(t *testing.T) {
	for _, reason := range []string{"ManagedRouteDisabled", "FederationRouteDisabled"} {
		t.Run(reason, func(t *testing.T) {
			h := newEventHarness()
			h.run(t, nil, func(m *Manager) {
				m.AddCondition("RouteAvailable", reason, "optional route disabled", metav1.ConditionFalse)
			})
			expectEvents(t, h.recorder)
			for _, condition := range h.persisted.Conditions {
				if condition.Type == v1alpha1.Ready && condition.Status != metav1.ConditionTrue {
					t.Fatalf("disabled route prevented readiness: %+v", condition)
				}
			}
		})
	}
}

func TestValidationFailurePreservesUncheckedDrift(t *testing.T) {
	h := newEventHarness()
	h.run(t, nil, func(m *Manager) { m.RecordDrift() })
	expectEvents(t, h.recorder, "Warning CreateOnlyDriftDetected")
	h.run(t, nil, func(m *Manager) {
		m.AddCondition("ConfigurationValid", "InvalidResources", "invalid configuration", metav1.ConditionFalse)
	})
	expectEvents(t, h.recorder, "Warning InvalidResources")
	found := false
	for _, condition := range h.persisted.Conditions {
		if condition.Type == createOnlyDriftCondition {
			found = true
			if condition.Status != metav1.ConditionTrue {
				t.Fatalf("unchecked drift cleared: %+v", condition)
			}
		}
	}
	if !found {
		t.Fatal("drift condition was removed")
	}
	h.run(t, nil, func(m *Manager) { m.RecordDrift() })
	expectEvents(t, h.recorder)
}
