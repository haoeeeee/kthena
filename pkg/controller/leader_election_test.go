/*
Copyright The Volcano Authors.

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

package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/client-go/util/flowcontrol"
)

type leaseRoundTripper struct {
	handle func(*http.Request) (*http.Response, error)
}

func (f *leaseRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f.handle(r) }

func leaseResponse(r *http.Request, obj interface{}) (*http.Response, error) {
	data, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(bytes.NewReader(data)), Request: r}, nil
}

func TestLeaderElectionClientConfiguration(t *testing.T) {
	for _, inherited := range []bool{false, true} {
		t.Run(fmt.Sprint(inherited), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				config := &rest.Config{Host: "https://api.example.test", QPS: 200, Burst: 400, Timeout: time.Minute, UserAgent: "business", BearerToken: "test-token"}
				if inherited {
					config.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(200, 400)
				}
				var agent, auth, path string
				config.Transport = &leaseRoundTripper{handle: func(r *http.Request) (*http.Response, error) {
					agent, auth, path = r.UserAgent(), r.Header.Get("Authorization"), r.URL.Path
					return leaseResponse(r, &coordinationv1.Lease{TypeMeta: metav1.TypeMeta{Kind: "Lease", APIVersion: "coordination.k8s.io/v1"}})
				}}
				before := rest.CopyConfig(config)
				business, err := kubernetes.NewForConfig(config)
				require.NoError(t, err)
				leader, err := newLeaderElectionClient(config)
				require.NoError(t, err)
				second, err := newLeaderElectionClient(config)
				require.NoError(t, err)
				limiter := leader.CoordinationV1().RESTClient().GetRateLimiter()
				require.NotSame(t, business.CoreV1().RESTClient().GetRateLimiter(), limiter)
				require.NotSame(t, second.CoordinationV1().RESTClient().GetRateLimiter(), limiter)
				require.Equal(t, float32(leaderElectionQPS), limiter.QPS())
				require.Equal(t, defaultRenewDeadline/2, leader.CoordinationV1().RESTClient().(*rest.RESTClient).Client.Timeout)
				_, err = leader.CoordinationV1().Leases("test").Get(context.Background(), leaseName, metav1.GetOptions{})
				require.NoError(t, err)
				require.Contains(t, agent, "/leader-election")
				require.Equal(t, "Bearer test-token", auth)
				require.Equal(t, "/apis/coordination.k8s.io/v1/namespaces/test/leases/"+leaseName, path)
				// One Lease GET has already consumed one of the initial tokens.
				for i := 1; i < leaderElectionBurst; i++ {
					require.True(t, limiter.TryAccept())
				}
				require.False(t, limiter.TryAccept())
				require.Equal(t, before.QPS, config.QPS)
				require.Equal(t, before.Burst, config.Burst)
				require.Equal(t, before.Timeout, config.Timeout)
				require.Equal(t, before.UserAgent, config.UserAgent)
				require.Same(t, before.Transport, config.Transport)
				if inherited {
					require.Same(t, before.RateLimiter, config.RateLimiter)
				} else {
					require.Nil(t, config.RateLimiter)
				}
			})
		})
	}
}

func TestLeaderElectionClientRequestTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seen := false
		config := &rest.Config{Host: "https://api.example.test", Timeout: time.Minute, Transport: &leaseRoundTripper{handle: func(r *http.Request) (*http.Response, error) {
			seen = true
			<-r.Context().Done()
			return nil, r.Context().Err()
		}}}
		client, err := newLeaderElectionClient(config)
		require.NoError(t, err)
		started := time.Now()
		_, err = client.CoordinationV1().Leases("test").Get(context.Background(), leaseName, metav1.GetOptions{})
		require.True(t, seen)
		require.Error(t, err)
		var timeout net.Error
		require.True(t, errors.As(err, &timeout))
		require.True(t, timeout.Timeout())
		require.Equal(t, defaultRenewDeadline/2, time.Since(started), "use the dedicated request timeout, not the inherited business timeout")
		require.Equal(t, time.Minute, config.Timeout)
	})
}

// Keep a business request parked before transport without sleeping or relying
// on token refill timing. A shared limiter would also park every Lease request.
type blockedBusinessLimiter struct {
	entered chan struct{}
	once    sync.Once
}

func (*blockedBusinessLimiter) TryAccept() bool { return false }
func (*blockedBusinessLimiter) Stop()           {}
func (*blockedBusinessLimiter) QPS() float32    { return 200 }
func (*blockedBusinessLimiter) Accept()         { panic("unexpected Accept") }
func (b *blockedBusinessLimiter) Wait(ctx context.Context) error {
	b.once.Do(func() { close(b.entered) })
	<-ctx.Done()
	return ctx.Err()
}

func TestLeaderElectionRenewsWhileBusinessRequestsAreBlocked(t *testing.T) {
	for _, stop := range []string{"shutdown", "renew-failure"} {
		t.Run(stop, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// This is only a failure guard; the test waits on actual renewal
				// and lifecycle signals, rather than advancing arbitrary sleeps.
				root, cancel := context.WithTimeout(context.Background(), 5*defaultLeaseDuration)
				defer cancel()
				limiter := &blockedBusinessLimiter{entered: make(chan struct{})}
				var mu sync.Mutex
				failed, updates, podRequests := false, 0, 0
				renewed := make(chan struct{})
				lease := &coordinationv1.Lease{TypeMeta: metav1.TypeMeta{Kind: "Lease", APIVersion: "coordination.k8s.io/v1"}, ObjectMeta: metav1.ObjectMeta{Namespace: "test", Name: leaseName}}
				config := &rest.Config{Host: "https://api.example.test", QPS: 200, Burst: 400, RateLimiter: limiter}
				config.ContentType = "application/json"
				config.Transport = &leaseRoundTripper{handle: func(r *http.Request) (*http.Response, error) {
					mu.Lock()
					if !strings.Contains(r.URL.Path, "/leases/") {
						podRequests++
						mu.Unlock()
						return nil, fmt.Errorf("unexpected business request reached transport")
					}
					unavailable := failed
					mu.Unlock()
					if unavailable {
						<-r.Context().Done()
						return nil, r.Context().Err()
					}
					mu.Lock()
					defer mu.Unlock()
					if r.Method == http.MethodPut {
						var updated coordinationv1.Lease
						if err := json.NewDecoder(r.Body).Decode(&updated); err != nil {
							return nil, err
						}
						lease = updated.DeepCopy()
						updates++
						if updates == 3 {
							close(renewed)
						}
					}
					return leaseResponse(r, lease)
				}}
				business, err := kubernetes.NewForConfig(config)
				require.NoError(t, err)
				businessDone := make(chan struct{})
				go func() {
					defer close(businessDone)
					_, _ = business.CoreV1().Pods("test").Get(root, "blocked", metav1.GetOptions{})
				}()
				<-limiter.entered
				client, err := newLeaderElectionClient(config)
				require.NoError(t, err)
				lock := &resourcelock.LeaseLock{LeaseMeta: metav1.ObjectMeta{Namespace: "test", Name: leaseName}, Client: client.CoordinationV1(), LockConfig: resourcelock.ResourceLockConfig{Identity: "test-leader"}}
				started := make(chan context.Context, 1)
				elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{Lock: lock, LeaseDuration: defaultLeaseDuration, RenewDeadline: defaultRenewDeadline, RetryPeriod: defaultRetryPeriod, ReleaseOnCancel: false,
					Callbacks: leaderelection.LeaderCallbacks{OnStartedLeading: func(ctx context.Context) { started <- ctx }, OnStoppedLeading: func() {}},
				})
				require.NoError(t, err)
				health := NewHealthMonitor(root)
				done := make(chan struct{})
				health.start(root, "leader-election", func(ctx context.Context) error { defer close(done); elector.Run(ctx); return nil })
				var leaderCtx context.Context
				select {
				case leaderCtx = <-started:
				case <-root.Done():
					t.Fatal("leadership was blocked by the business limiter")
				}
				select {
				case <-renewed:
				case <-root.Done():
					t.Fatal("lease could not be renewed while business was blocked")
				}
				require.NoError(t, health.Check())
				mu.Lock()
				observed, businessRequests := lease.DeepCopy(), podRequests
				failed = stop == "renew-failure"
				mu.Unlock()
				require.Zero(t, businessRequests)
				require.Equal(t, int32(defaultLeaseDuration/time.Second), *observed.Spec.LeaseDurationSeconds)
				require.Equal(t, "test-leader", *observed.Spec.HolderIdentity)
				if stop == "shutdown" {
					cancel()
					require.NoError(t, health.wait())
				} else {
					require.ErrorContains(t, health.wait(), "leader-election stopped")
					require.NoError(t, root.Err(), "a failed renewal must stop the elector before the test guard expires")
				}
				<-done
				require.ErrorIs(t, leaderCtx.Err(), context.Canceled)
				cancel()
				<-businessDone
				synctest.Wait()
			})
		})
	}
}

func TestLeaderElectionClientRejectsInvalidConfig(t *testing.T) {
	_, err := newLeaderElectionClient(&rest.Config{Host: "https://[invalid"})
	require.Error(t, err)
}
