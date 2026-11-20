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
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/openshift/zero-trust-workload-identity-manager/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// HealthCheckInterval ensures stalled rollouts are checked even without watch events.
	HealthCheckInterval        = 30 * time.Second
	operandUnavailableGrace    = 5 * time.Minute
	rolloutDeadline            = 10 * time.Minute
	statusFailureInterval      = 5 * time.Minute
	createOnlyDriftCondition   = "CreateOnlyDrift"
	createOnlyDriftReason      = "CreateOnlyDriftDetected"
	reconciliationFailedReason = "ReconciliationFailed"
	ttlValidationWarningReason = "TTLValidationWarning"
)

// EventTracker retains episode state across reconciles, including failed status writes.
// Each controller manages a singleton; a different UID starts a new lifecycle.
// The zero value is ready for use. Events remain best effort across restarts.
type EventTracker struct {
	mu                sync.Mutex
	uid               types.UID
	initialized       bool
	outcomes          map[string]string
	healthy           bool
	fault             bool
	revision          string
	unhealthySince    time.Time
	unavailable       bool
	stalled           bool
	statusFailures    int
	lastStatusFailure time.Time
	now               func() time.Time
}

type workloadObservation struct {
	revision string
	healthy  bool
	message  string
}

// WithEvents enables final-outcome event reporting. A nil recorder is supported
// for callers that only need status management.
func (m *Manager) WithEvents(recorder record.EventRecorder, tracker *EventTracker) {
	m.recorder, m.events = recorder, tracker
}

// RecordResourceIdentity supplies safe child identity when an API error was
// translated into a controller-specific error (for example an AlreadyExists).
func (m *Manager) RecordResourceIdentity(obj client.Object) {
	m.failureIdentity = fmt.Sprintf("%s %s/%s", reflect.TypeOf(obj).Elem().Name(), obj.GetNamespace(), obj.GetName())
}

// RecordDrift records an actual skipped update, rather than simply enabling the mode.
func (m *Manager) RecordDrift() {
	m.AddCondition(createOnlyDriftCondition, createOnlyDriftReason, "Managed resources differ from the desired configuration; create-only mode prevents updates", metav1.ConditionTrue)
}

// CompleteDriftCheck clears prior drift only after all resource comparisons
// complete. Early validation or API failures leave the previous state intact.
func (m *Manager) CompleteDriftCheck() {
	if _, driftDetected := m.conditions[createOnlyDriftCondition]; !driftDetected {
		m.AddCondition(createOnlyDriftCondition, "NoDriftDetected", "No skipped resource updates detected", metav1.ConditionFalse)
	}
}

// ReconcileError covers API failures without conditions, while suppressing ordinary retries.
func (m *Manager) ReconcileError(err error) {
	if err == nil {
		return
	}
	m.failureCause = string(apierrors.ReasonForError(err))
	var apiStatus apierrors.APIStatus
	if errors.As(err, &apiStatus) && apiStatus.Status().Details != nil {
		details := apiStatus.Status().Details
		m.failureIdentity = fmt.Sprintf("%s %s", details.Kind, details.Name)
	}
	if apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) {
		// ResourceConflict is recorded separately by the create-conflict helper.
		m.suppressFailureEvents = apierrors.IsConflict(err)
		return
	}
	for _, c := range m.conditions {
		eventType, reason := conditionEvent(c)
		if c.Status == metav1.ConditionFalse && eventType == corev1.EventTypeWarning && reason != "" {
			return
		}
	}
	m.AddCondition(v1alpha1.Ready, reconciliationFailedReason, "A managed resource operation failed; consult controller logs", metav1.ConditionFalse)
}

// NeedsHealthRequeue keeps observing unhealthy workloads without relying on Pod events.
func (m *Manager) NeedsHealthRequeue() bool {
	if m.workload != nil {
		return !m.workload.healthy
	}
	for _, key := range []string{"StatefulSetAvailable", "DaemonSetAvailable", "DeploymentAvailable"} {
		if c, ok := m.conditions[key]; ok && c.Status != metav1.ConditionTrue {
			return true
		}
	}
	return false
}

func (m *Manager) observeWorkload(obj client.Object, healthy bool, message string) {
	if healthy {
		message = "Workload readiness has been observed"
	}
	m.workload = &workloadObservation{
		revision: fmt.Sprintf("%s/%s/%s/%s/%d", reflect.TypeOf(obj).Elem().Name(), obj.GetNamespace(), obj.GetName(), obj.GetUID(), obj.GetGeneration()),
		healthy:  healthy,
		message:  fmt.Sprintf("%s %s/%s: %s", reflect.TypeOf(obj).Elem().Name(), obj.GetNamespace(), obj.GetName(), message),
	}
}

// reportEvents compares only final conditions. Intermediate AddCondition calls
// can overwrite each other without producing false failure or recovery signals.
func (m *Manager) reportEvents(obj client.Object, old []metav1.Condition, statusErr error) {
	if m.recorder == nil || m.events == nil {
		return
	}
	t := m.events
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	if t.now != nil {
		now = t.now()
	}
	t.initialize(obj, old)
	emit := func(eventType, reason, message string) { m.recorder.Event(obj, eventType, reason, message) }
	m.reportConditionEvents(t, obj, old, emit)
	m.reportWorkloadEvents(t, now, emit)
	t.reportStatusFailure(now, statusErr, emit)
}

type eventEmitter func(eventType, reason, message string)

func (t *EventTracker) initialize(obj client.Object, old []metav1.Condition) {
	if !t.initialized || t.uid != obj.GetUID() {
		t.uid, t.initialized = obj.GetUID(), true
		t.outcomes = make(map[string]string)
		t.healthy = apimeta.IsStatusConditionTrue(old, v1alpha1.Ready)
		t.fault = false
		if ready := apimeta.FindStatusCondition(old, v1alpha1.Ready); ready != nil {
			t.fault = ready.Status == metav1.ConditionFalse && ready.Reason != v1alpha1.ReasonInProgress
		}
		t.revision, t.unhealthySince = "", time.Time{}
		t.unavailable, t.stalled = false, false
		t.statusFailures, t.lastStatusFailure = 0, time.Time{}
	}
}

func (m *Manager) reportConditionEvents(t *EventTracker, obj client.Object, old []metav1.Condition, emit eventEmitter) {
	keys := make([]string, 0, len(m.conditions))
	for key := range m.conditions {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		c := m.conditions[key]
		signature := string(c.Status) + "/" + c.Reason
		if c.Reason == ttlValidationWarningReason {
			signature += "/" + c.Message
		}
		if c.Type == "OperandsAvailable" && c.Reason == v1alpha1.ReasonFailed {
			signature += aggregateFailureSignature(obj)
		}
		if c.Status == metav1.ConditionFalse && m.failureCause != "" {
			signature += "/" + m.failureCause
		}
		previous, seen := t.outcomes[key]
		if !seen {
			if before := apimeta.FindStatusCondition(old, key); before != nil {
				previous = string(before.Status) + "/" + before.Reason
				if before.Reason == ttlValidationWarningReason {
					previous += "/" + before.Message
				}
			}
		}
		if !m.suppressFailureEvents {
			t.outcomes[key] = signature
		}
		if signature == previous {
			continue
		}
		eventType, reason := conditionEvent(c)
		if reason == "" || (m.suppressFailureEvents && eventType == corev1.EventTypeWarning) {
			continue
		}
		// The condition type/reason identify the operation without copying arbitrary
		// API/admission errors, user configuration, URLs or credentials into Events.
		message := fmt.Sprintf("%s: %s; inspect resource conditions and controller logs for details", c.Type, c.Reason)
		if (reason == reconciliationFailedReason || reason == v1alpha1.ReasonResourceConflict) && m.failureIdentity != "" {
			message = fmt.Sprintf("%s: %s (%s); consult controller logs", c.Type, m.failureIdentity, m.failureCause)
		}
		if reason == v1alpha1.ReasonResourceConflict {
			message = fmt.Sprintf("%s: %s already exists; ownership has not been confirmed", c.Type, m.failureIdentity)
		}
		if reason == "ComponentDegraded" || reason == createOnlyDriftReason {
			message = c.Message
		}
		if eventType == corev1.EventTypeWarning && reason != "TTLConfigurationWarning" && reason != createOnlyDriftReason && reason != "OperatorConditionUpdateFailed" {
			t.fault = true
		}
		emit(eventType, reason, message)
	}
	if aggregate, ok := m.conditions["OperandsAvailable"]; ok && aggregate.Status == metav1.ConditionTrue && t.fault {
		emit(corev1.EventTypeNormal, "ComponentRecovered", "All operand CRs have recovered readiness")
		t.fault = false
	}
}

func (m *Manager) reportWorkloadEvents(t *EventTracker, now time.Time, emit eventEmitter) {
	w := m.workload
	if w == nil {
		return
	}
	if w.healthy {
		// Workload observation is mandatory, and other resource failures must not
		// announce component readiness. A healthy observation still resets the timer.
		if m.conditions[v1alpha1.Ready].Status == metav1.ConditionTrue {
			if !t.healthy || t.fault {
				reason := "ComponentReady"
				if t.fault {
					reason = "ComponentRecovered"
				}
				emit(corev1.EventTypeNormal, reason, w.message)
			}
			t.healthy, t.fault = true, false
		}
		t.revision, t.unhealthySince = w.revision, time.Time{}
		t.unavailable, t.stalled = false, false
		return
	}
	if t.revision != w.revision || t.unhealthySince.IsZero() {
		t.revision, t.unhealthySince = w.revision, now
		t.unavailable, t.stalled = false, false
	}
	elapsed := now.Sub(t.unhealthySince)
	if elapsed >= operandUnavailableGrace && !t.unavailable {
		emit(corev1.EventTypeWarning, "OperandUnavailable", w.message)
		t.unavailable, t.fault = true, true
	}
	if elapsed >= rolloutDeadline && !t.stalled {
		emit(corev1.EventTypeWarning, "RolloutStalled", "Workload has remained unhealthy for at least 10 minutes at the observed revision")
		t.stalled, t.fault = true, true
	}
}

func (t *EventTracker) reportStatusFailure(now time.Time, statusErr error, emit eventEmitter) {
	if statusErr != nil {
		t.statusFailures++
		if t.statusFailures >= 3 && (t.lastStatusFailure.IsZero() || now.Sub(t.lastStatusFailure) >= statusFailureInterval) {
			emit(corev1.EventTypeWarning, "StatusUpdateFailed", "Resource status could not be persisted after repeated attempts; consult controller logs")
			t.lastStatusFailure = now
		}
	} else {
		t.statusFailures, t.lastStatusFailure = 0, time.Time{}
	}
}

func conditionEvent(c Condition) (string, string) {
	if intentionallyDisabledFeature(c) {
		return "", ""
	}
	warning := corev1.EventTypeWarning
	if c.Type == createOnlyDriftCondition {
		if c.Status == metav1.ConditionTrue {
			return warning, createOnlyDriftReason
		}
		return "", ""
	}
	if c.Type == "OperandsAvailable" {
		if c.Status == metav1.ConditionFalse && c.Reason == v1alpha1.ReasonFailed {
			return warning, "ComponentDegraded"
		}
		// Recovery is gated separately on a previously reported aggregate failure.
		return "", ""
	}
	if c.Reason == ttlValidationWarningReason {
		return warning, "TTLConfigurationWarning"
	}
	if c.Status != metav1.ConditionFalse || c.Type == "CreateOnlyMode" || c.Type == v1alpha1.Degraded {
		return "", ""
	}
	if c.Type == v1alpha1.Ready && c.Reason != "ParentUnavailable" && c.Reason != "OwnershipUpdateFailed" && c.Reason != reconciliationFailedReason {
		return "", ""
	}
	switch c.Reason {
	case "StatefulSetNotReady", "DaemonSetNotReady", "DeploymentNotReady":
		return "", ""
	case "ProxyConfigurationInvalid":
		return warning, "InvalidProxyConfiguration"
	case "TTLValidationFailed":
		return warning, "TTLConfigurationInvalid"
	case "InvalidJWTIssuerURL":
		return warning, "ConfigurationInvalid"
	case "OperatorConditionUpdateFailed", v1alpha1.ReasonResourceConflict, "InvalidFederationConfiguration", "ParentUnavailable", "OwnershipUpdateFailed":
		return warning, c.Reason
	}
	if strings.HasPrefix(c.Reason, "Invalid") {
		return warning, c.Reason
	}
	return warning, reconciliationFailedReason
}

// aggregateFailureSignature detects a changed operand cause even while the
// aggregate condition remains False/Failed. Messages may contain arbitrary data;
// only structured condition types/reasons participate in this fingerprint.
func aggregateFailureSignature(obj client.Object) string {
	config, ok := obj.(*v1alpha1.ZeroTrustWorkloadIdentityManager)
	if !ok {
		return ""
	}
	var causes []string
	for _, operand := range config.Status.Operands {
		if operand.Ready == "true" {
			continue
		}
		for _, condition := range operand.Conditions {
			if condition.Status == metav1.ConditionFalse {
				causes = append(causes, operand.Kind+"/"+condition.Type+"/"+condition.Reason)
			}
		}
	}
	sort.Strings(causes)
	return "/" + strings.Join(causes, ",")
}

// intentionallyDisabledFeature identifies optional resources whose absence is
// requested configuration rather than a reconciliation or readiness failure.
func intentionallyDisabledFeature(c Condition) bool {
	switch c.Reason {
	case "ManagedRouteDisabled", "FederationRouteDisabled":
		return true
	default:
		return false
	}
}
