/*
Copyright 2026 The HAMi Authors.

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

package scheduler

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	"github.com/Project-HAMi/HAMi/pkg/util"
	"github.com/Project-HAMi/HAMi/pkg/util/leaderelection"
)

// TestReview3830ReleasedAllocationDoesNotAnchorOrReserve starts with a real,
// successful Filter. It then delivers the PodScheduled=False transition used
// by the existing #3484 regression tests. A standby leaves annotation cleanup
// to the leader. During that real cleanup window the physical allocation is
// gone, so the old assignment must not manufacture a superpod reservation.
func TestReview3830ReleasedAllocationDoesNotAnchorOrReserve(t *testing.T) {
	holder := review3830Pod("released-holder", "team-a", "task-a", "2", "superpod")
	s := review3830Scheduler(t, holder)
	live := review3830Admit(t, s, holder)

	// Deliver the successful Filter patch through the informer path first.
	// This settles filterWrites so the following failure belongs to this
	// allocation, rather than an older scheduling attempt.
	s.podLister = newTestPodLister(t, live)
	s.onUpdatePod(holder, live)
	_, pending := s.filterWrites[live.UID]
	require.False(t, pending, "the successful Filter write must first be observed")
	require.Empty(t, live.Spec.NodeName, "Filter has reserved, but Bind has not run")

	before, _ := review3830Reservations(t, s)
	require.Equal(t, int64(1), before, "admitted total two minus one placed replica")

	// This is a supported production role: only the leader clears API
	// annotations; a standby releases its accounting and keeps the failed
	// allocation's marker while the leader's cleanup has not arrived.
	s.leaderManager = leaderelection.NewDummyLeaderManager(false)
	failed := withSchedulingFailure(live, "Permit timeout")
	s.podLister = newTestPodLister(t, failed)
	s.onUpdatePod(live, failed)
	s.allocationCleanups.Wait()
	_, held := s.podManager.GetPod(failed)
	require.False(t, held, "the release event must remove the physical allocation")
	require.True(t, s.reservationReleased(failed), "the actual Filter allocation must be marked released")
	require.Equal(t, "n1", failed.Annotations[util.AssignedNodeAnnotations],
		"the test exercises the window before leader cleanup removes the old annotation")

	after, _ := review3830Reservations(t, s)
	t.Logf("successful Filter total=2; outstanding before release=%d after=%d", before, after)
	if after != 0 {
		t.Errorf("released allocation must reserve no future replicas: before=%d after=%d, want after=0",
			before, after)
	}

	sibling := review3830Pod("next-task-a", "team-a", "task-a", "2", "superpod")
	ctx := s.prepareSuperpodContext(sibling, util.NodeSchedulerPolicySuperpod.String())
	require.NotNil(t, ctx)
	if ctx.TaskAnchored {
		t.Errorf("released unbound allocation must not anchor a sibling: superpods=%v", ctx.Superpods)
	}
}

// A failed replica must not erase an independently held same-task sibling.
func TestReview3830ReleasedSiblingKeepsValidTaskReservation(t *testing.T) {
	first := review3830Pod("first", "team-a", "task-a", "2", "superpod")
	second := review3830Pod("second", "team-a", "task-a", "2", "superpod")
	s := review3830Scheduler(t, first, second)
	firstLive := review3830Admit(t, s, first)
	s.podLister = newTestPodLister(t, firstLive, second)
	s.onUpdatePod(first, firstLive)
	secondLive := review3830Admit(t, s, second)
	s.podLister = newTestPodLister(t, firstLive, secondLive)
	s.onUpdatePod(second, secondLive)
	before, _ := review3830Reservations(t, s)
	require.Zero(t, before, "both replicas have actual Filter allocations")

	s.leaderManager = leaderelection.NewDummyLeaderManager(false)
	failed := withSchedulingFailure(firstLive, "Permit timeout for first replica")
	s.podLister = newTestPodLister(t, failed, secondLive)
	s.onUpdatePod(firstLive, failed)
	s.allocationCleanups.Wait()
	_, firstHeld := s.podManager.GetPod(failed)
	_, secondHeld := s.podManager.GetPod(secondLive)
	require.False(t, firstHeld)
	require.True(t, secondHeld, "the valid sibling still owns its Filter allocation")
	require.True(t, s.reservationReleased(failed))
	require.False(t, s.reservationReleased(secondLive))
	after, _ := review3830Reservations(t, s)
	require.Equal(t, int64(1), after, "the remaining valid sibling preserves outstanding task demand")

	next := review3830Pod("next", "team-a", "task-a", "2", "superpod")
	ctx := s.prepareSuperpodContext(next, "superpod")
	require.NotNil(t, ctx)
	require.True(t, ctx.TaskAnchored)
	require.Contains(t, ctx.Superpods, "sp-1")
}

// A later successful Filter creates a new allocation epoch. A release marker
// for the previous attempt must not hide the new reservation.
func TestReview3830RefilterAfterReleaseKeepsNewAllocation(t *testing.T) {
	holder := review3830Pod("holder", "team-a", "task-a", "2", "superpod")
	s := review3830Scheduler(t, holder)
	live := review3830Admit(t, s, holder)
	s.podLister = newTestPodLister(t, live)
	s.onUpdatePod(holder, live)
	s.leaderManager = leaderelection.NewDummyLeaderManager(false)
	failed := withSchedulingFailure(live, "Permit timeout before retry")
	s.podLister = newTestPodLister(t, failed)
	s.onUpdatePod(live, failed)
	s.allocationCleanups.Wait()
	_, held := s.podManager.GetPod(failed)
	require.False(t, held)
	require.True(t, s.reservationReleased(failed))

	s.leaderManager = leaderelection.NewDummyLeaderManager(true)
	refiltered := review3830Admit(t, s, failed)
	require.NotEqual(t, live.Annotations[util.AllocationIDAnnotation],
		refiltered.Annotations[util.AllocationIDAnnotation], "Filter must assign a new allocation identity")
	s.podLister = newTestPodLister(t, refiltered)
	s.onUpdatePod(failed, refiltered)
	require.False(t, s.reservationReleased(refiltered))
	_, held = s.podManager.GetPod(refiltered)
	require.True(t, held)
	reserved, _ := review3830Reservations(t, s)
	require.Equal(t, int64(1), reserved)

	next := review3830Pod("next", "team-a", "task-a", "2", "superpod")
	ctx := s.prepareSuperpodContext(next, "superpod")
	require.NotNil(t, ctx)
	require.True(t, ctx.TaskAnchored)
	require.Contains(t, ctx.Superpods, "sp-1")
}

// The successful Filter and failure event are real scheduler calls. The
// later bound Pod is an explicitly modeled API state, not a claim that this
// fake-client fixture has executed Bind. A stale in-memory release marker
// must never erase the resources or anchoring of a now-bound Pod.
func TestReview3830BoundPodSurvivesStaleReleaseMarker(t *testing.T) {
	holder := review3830Pod("holder", "team-a", "task-a", "2", "superpod")
	s := review3830Scheduler(t, holder)
	live := review3830Admit(t, s, holder)
	s.podLister = newTestPodLister(t, live)
	s.onUpdatePod(holder, live)
	s.leaderManager = leaderelection.NewDummyLeaderManager(false)
	failed := withSchedulingFailure(live, "earlier scheduling failure")
	s.podLister = newTestPodLister(t, failed)
	s.onUpdatePod(live, failed)
	s.allocationCleanups.Wait()
	require.True(t, s.reservationReleased(failed))

	bound := live.DeepCopy()
	bound.Spec.NodeName = "n1"
	bound.Status.Phase = corev1.PodRunning
	s.podLister = newTestPodLister(t, bound)
	s.onAddPod(bound)
	_, held := s.podManager.GetPod(bound)
	require.True(t, held, "informer restore accounts the now-bound Pod")
	// Reintroduce an old in-memory marker to directly exercise the guard's
	// bound-Pod exception instead of relying on cleanup to forget it.
	s.markReservationReleased(bound.UID, reservationKey(bound))
	require.Len(t, s.releasedReservations, 1)
	require.False(t, s.reservationReleased(bound), "bound usage takes precedence over a stale release marker")
	reserved, _ := review3830Reservations(t, s)
	require.Equal(t, int64(1), reserved)

	next := review3830Pod("next", "team-a", "task-a", "2", "superpod")
	ctx := s.prepareSuperpodContext(next, "superpod")
	require.NotNil(t, ctx)
	require.True(t, ctx.TaskAnchored)
	require.Contains(t, ctx.Superpods, "sp-1")
}
