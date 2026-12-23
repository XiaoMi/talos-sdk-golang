/**
 * Copyright 2018, Xiaomi.
 * All rights reserved.
 *
 * Regression test: deadlock between TalosProducer.Shutdown() and
 * TalosProducer.ProducerMonitorTask() on producerLock (pre-fix bug; the test
 * now asserts the fix holds).
 *
 * Pre-fix deadlock chain (matching the production goroutine dump):
 *
 *	G1: Shutdown()                    — holds producerLock, stuck in WaitGroup.Wait()
 *	G2: initProducerMonitorTask()     — ticker fires, enters ProducerMonitorTask()
 *	    └─ producerLock.Lock()        — waits for G1's lock, never returns to select,
 *	       so monitorTaskSign is never received, WaitGroup.Done() never runs
 *
 *	=> G1 waits for G2 to exit, G2 waits for G1 to release the lock: permanent mutual lock.
 *
 * Fix: Shutdown releases the lock before WaitGroup.Wait(); ProducerMonitorTask
 * copies sender references under the lock and aggregates/pushes outside it.
 * This test verifies the fix under the worst interleaving: the test itself
 * takes producerLock first, lets Shutdown and the monitor task queue on the
 * lock in order, then releases it — the deterministic equivalent of the
 * production case "Shutdown critical section collides with the 60s tick".
 *
 * The test only orchestrates (test-side lock holding controls the ordering);
 * everything executed is real code paths:
 *   - real initProducerMonitorTask / initCheckPartitionTask background loops
 *   - real ProducerMonitorTask (invoked by the real ticker)
 *   - real Shutdown (including stopAndwait / close / WaitGroup.Wait)
 *   - real channel / WaitGroup / mutex semantics
 * Only external dependencies that a unit test cannot provide are replaced:
 *   - falcon endpoint -> httptest.Server
 *   - ScheduleInfoCache -> client.NewNonAutoLocationScheduleInfoCache (pure in-memory, no network)
 *   - not constructed via NewDefaultTalosProducer (it needs a real Talos cluster
 *     for GetDescribeInfo); the struct is built directly in-package with the
 *     exact same fields as the constructor.
 *
 * Assertion semantics (regression test): PASS with the fix, FAIL on regression —
 *  1. Under the worst interleaving Shutdown must return before the timeout;
 *  2. If it times out, verifyDeadlockCycle gathers evidence (same instance,
 *     same lock + circular wait) as failure proof;
 *  3. After Shutdown returns, both background goroutines must have exited
 *     (leak check).
 */
package producer

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/XiaoMi/talos-sdk-golang/client"
	"github.com/XiaoMi/talos-sdk-golang/thrift/auth"
	"github.com/XiaoMi/talos-sdk-golang/thrift/consumer"
	"github.com/XiaoMi/talos-sdk-golang/thrift/message"
	"github.com/XiaoMi/talos-sdk-golang/thrift/quota"
	"github.com/XiaoMi/talos-sdk-golang/thrift/topic"
	"github.com/XiaoMi/talos-sdk-golang/utils"
	"github.com/sirupsen/logrus"
)

// goroutineStackDump captures the full goroutine stack dump, used to verify
// each of the two deadlock participants is stuck in its target function.
func goroutineStackDump() string {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	return string(buf[:n])
}

// waitForStackContains polls until a goroutine enters the target function
// (needle appears in its stack). Used as a deterministic barrier for
// interleaving orchestration, replacing bare sleeps that guess timing.
func waitForStackContains(t *testing.T, needle string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if strings.Contains(goroutineStackDump(), needle) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %q in the goroutine stack (%v), "+
		"orchestration precondition failed", needle, timeout)
}

// splitGoroutineBlocks splits the full runtime.Stack dump into one block per
// goroutine.
func splitGoroutineBlocks(dump string) []string {
	parts := strings.Split(dump, "\ngoroutine ")
	blocks := make([]string, 0, len(parts))
	for i, part := range parts {
		if i > 0 {
			part = "goroutine " + part
		}
		if strings.TrimSpace(part) != "" {
			blocks = append(blocks, part)
		}
	}
	return blocks
}

// findGoroutineBlock returns the unique goroutine block containing the target
// function symbol. The needle must be precise (method name + left paren, e.g.
// "(*TalosProducer).Shutdown(") to avoid prefix matches like
// initProducerMonitorTask.
func findGoroutineBlock(t *testing.T, blocks []string, needle, desc string) string {
	t.Helper()
	var found []string
	for _, b := range blocks {
		if strings.Contains(b, needle) {
			found = append(found, b)
		}
	}
	if len(found) != 1 {
		t.Fatalf("[deadlock-check] %s: expected exactly 1 goroutine containing %q, got %d",
			desc, needle, len(found))
	}
	return found[0]
}

var (
	reProducerReceiver = regexp.MustCompile(`producer\.\(\*TalosProducer\)\.(?:Shutdown|ProducerMonitorTask)\((0x[0-9a-f]+)\)`)
	reLockSlowMutex    = regexp.MustCompile(`lockSlow\((0x[0-9a-f]+)\)`)
)

// verifyDeadlockCycle verifies that a sampled dump really shows the deadlock
// cycle (used for failure evidence). phase only labels the sampling point in
// failure messages.
func verifyDeadlockCycle(t *testing.T, p *TalosProducer, dump, phase string) {
	t.Helper()
	blocks := splitGoroutineBlocks(dump)

	// —— locate the two deadlock participants ——
	shutdownBlock := findGoroutineBlock(t, blocks, "(*TalosProducer).Shutdown(", phase+" G1(Shutdown)")
	monitorBlock := findGoroutineBlock(t, blocks, "(*TalosProducer).ProducerMonitorTask(", phase+" G2(ProducerMonitorTask)")

	// —— check 1: circular wait ——
	// G1 must be parked in WaitGroup.Wait. producerLock's Unlock is an explicit
	// call inside Shutdown; with the Shutdown frame still on the stack the
	// function has not returned, so the lock is still held by G1.
	if !strings.Contains(shutdownBlock, "sync.(*WaitGroup).Wait") {
		t.Fatalf("[deadlock-check][%s] G1 is not parked in WaitGroup.Wait, circular wait not established.\nG1 stack:\n%s",
			phase, shutdownBlock)
	}
	// G2 must be parked acquiring the mutex (blocked in producerLock.Lock),
	// unable to return to the select loop => it never receives monitorTaskSign
	// => WaitGroup.Done() never runs.
	if !(strings.Contains(monitorBlock, "sync.(*Mutex).Lock") ||
		strings.Contains(monitorBlock, "lockSlow") ||
		strings.Contains(monitorBlock, "SemacquireMutex")) {
		t.Fatalf("[deadlock-check][%s] G2 is not blocked acquiring the mutex, circular wait not established.\nG2 stack:\n%s",
			phase, monitorBlock)
	}

	// —— check 2: same instance / same lock ——
	// The receiver pointers of both methods must be identical and equal to the
	// producer instance held by the test; same-named methods of different
	// producers cannot form a deadlock.
	recv := fmt.Sprintf("%p", p)
	for name, block := range map[string]string{"G1(Shutdown)": shutdownBlock, "G2(ProducerMonitorTask)": monitorBlock} {
		m := reProducerReceiver.FindStringSubmatch(block)
		if m == nil {
			// With inlining/argument elision the stack frame may not print
			// receiver arguments; pointer verification is skipped.
			t.Logf("[deadlock-check][%s] %s stack frame does not print the receiver argument, skipping instance pointer check", phase, name)
			continue
		}
		if m[1] != recv {
			t.Fatalf("[deadlock-check][%s] %s is not operating on the tested instance: got %s, want %s\nstack:\n%s",
				phase, name, m[1], recv, block)
		}
	}
	// If the toolchain printed the lockSlow mutex address, further proof that
	// G2 is waiting on this exact producerLock.
	if m := reLockSlowMutex.FindStringSubmatch(monitorBlock); m != nil {
		lockAddr := fmt.Sprintf("%p", &p.producerLock)
		if m[1] != lockAddr {
			t.Fatalf("[deadlock-check][%s] mutex G2 waits on (%s) is not producerLock (%s), circular wait not established",
				phase, m[1], lockAddr)
		}
	} else {
		t.Logf("[deadlock-check][%s] stack frame does not print the lockSlow argument, skipping mutex address check", phase)
	}
}

func TestShutdownProducerMonitorTaskDeadlock(t *testing.T) {
	// ---------- arrange ----------

	// Falcon reporting stub: a server that responds immediately, so reporting
	// adds no extra latency.
	falconSrv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer falconSrv.Close()

	props := utils.NewProperties()
	props.SetProperty(client.GALAXY_TALOS_METRIC_FALCON_URL, falconSrv.URL)
	// The reporting interval unit is seconds; use the minimum 1s to shorten
	// the wait for the ticker to fire.
	props.SetProperty(client.GALAXY_TALOS_REPORT_METRIC_INTERVAL, "1")
	props.SetProperty(client.GALAXY_TALOS_CLIENT_FALCON_MONITOR_SWITCH, "true")

	logger := logrus.New()
	logger.SetOutput(io.Discard)

	producerConfig := NewTalosProducerConfigByProperties(props)
	if producerConfig == nil {
		t.Fatal("NewTalosProducerConfigByProperties returned nil")
	}

	resourceName := topic.NewTopicTalosResourceName()
	resourceName.TopicTalosResourceName = "deadlock-repro-resource"

	p := &TalosProducer{
		producerConfig:         producerConfig,
		topicName:              "deadlock-repro-topic",
		topicTalosResourceName: resourceName,
		scheduleInfoCache: client.NewNonAutoLocationScheduleInfoCache(
			resourceName, producerConfig.TalosClientConfig, nil, logger),
		falconWriter:       utils.NewFalconWriter(falconSrv.URL, logger),
		partitionSenderMap: make(map[int32]*PartitionSender),
		BufferFullChan:     make(chan utils.LockState, 1),
		checkPartTaskSign:  make(chan utils.StopSign, 1),
		monitorTaskSign:    make(chan utils.StopSign, 1),
		WaitGroup:          new(sync.WaitGroup),
		log:                logger,
	}
	p.producerState.Store(utils.ACTIVE)
	p.requestId.Store(int64(1))

	// Same as NewDefaultTalosProducer: Add(2) for the two background tasks.
	p.WaitGroup.Add(2)
	go p.initCheckPartitionTask()  // checkPartition period defaults to 3min; never fires in this test
	go p.initProducerMonitorTask() // real 1s ticker; enters ProducerMonitorTask when it fires

	// ---------- act: deterministic orchestration of the worst interleaving ----------

	// 1. The test itself holds producerLock first, creating the "lock occupied" state.
	p.producerLock.Lock()

	// 2. Start the real Shutdown(). It blocks immediately on producerLock.Lock()
	//    while the test holds the lock.
	shutdownDone := make(chan struct{})
	go func() {
		p.Shutdown()
		close(shutdownDone)
	}()

	// 3. Wait until the Shutdown goroutine has entered the Shutdown function
	//    (at this point it can only be stuck on the Lock).
	waitForStackContains(t, "(*TalosProducer).Shutdown", 5*time.Second)

	// 4. Wait for the real ticker to fire and the monitor goroutine to enter
	//    ProducerMonitorTask, blocking on producerLock.Lock(). It has left the
	//    select loop and can no longer consume monitorTaskSign.
	waitForStackContains(t, "(*TalosProducer).ProducerMonitorTask", 10*time.Second)

	// 5. Release the lock. Go's sync.Mutex allows barging, so either waiter
	//    may acquire it; both orderings pass with the fix and deadlock without
	//    it — equivalent to the production case "Shutdown critical section
	//    collides with the 60s tick".
	p.producerLock.Unlock()

	// ---------- assert: fix holds (on regression, FAIL with evidence) ----------

	// 1. Under the worst interleaving Shutdown must return before the timeout.
	//    Pre-fix it would hang forever in WaitGroup.Wait(); with the fix the
	//    lock is released first, the monitor task completes its round after
	//    acquiring the lock, returns to select and exits, and WaitGroup.Wait
	//    returns.
	select {
	case <-shutdownDone:
		// expected path: Shutdown returned normally
	case <-time.After(5 * time.Second):
		// timed out: confirm the scene matches this deadlock (same instance,
		// same lock + circular wait) as failure evidence
		verifyDeadlockCycle(t, p, goroutineStackDump(), "timeout evidence")
		t.Fatal("Shutdown() timed out: Shutdown and ProducerMonitorTask deadlock on producerLock")
	}

	// 2. Shutdown returning means WaitGroup.Wait passed; both background tasks
	//    must have exited. Confirm no background task goroutines remain on the
	//    stack (leak check).
	deadline := time.Now().Add(5 * time.Second)
	for {
		dump := goroutineStackDump()
		if !strings.Contains(dump, "(*TalosProducer).initProducerMonitorTask") &&
			!strings.Contains(dump, "(*TalosProducer).initCheckPartitionTask") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("background goroutines still running after Shutdown() returned\n%s", dump)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// mockAdmin implements admin.Admin by stubbing every method except
// GetTopicAttribute, which blocks until released — simulating an in-flight
// RPC inside the real CheckPartitionTask call chain.
type mockAdmin struct {
	release         chan struct{}
	partitionNumber int32
	resName         *topic.TopicTalosResourceName
	called          chan struct{}
}

func (m *mockAdmin) GetTopicAttribute(
	request *topic.GetTopicAttributeRequest) (*topic.GetTopicAttributeResponse, error) {
	m.called <- struct{}{}
	<-m.release
	return &topic.GetTopicAttributeResponse{
		TopicTalosResourceName: m.resName,
		TopicAttribute: &topic.TopicAttribute{
			PartitionNumber: &m.partitionNumber,
		},
	}, nil
}
func (m *mockAdmin) CreateTopic(request *topic.CreateTopicRequest) (*topic.CreateTopicResponse, error) { return nil, nil }
func (m *mockAdmin) DescribeTopic(request *topic.DescribeTopicRequest) (*topic.Topic, error) { return nil, nil }
func (m *mockAdmin) GetDescribeInfo(request *topic.GetDescribeInfoRequest) (*topic.GetDescribeInfoResponse, error) { return nil, nil }
func (m *mockAdmin) DeleteTopic(request *topic.DeleteTopicRequest) error { return nil }
func (m *mockAdmin) ChangeTopicAttribute(request *topic.ChangeTopicAttributeRequest) error { return nil }
func (m *mockAdmin) ListTopics() ([]*topic.TopicInfo, error) { return nil, nil }
func (m *mockAdmin) ListTopicsByOrgId(orgId string) ([]*topic.Topic, error) { return nil, nil }
func (m *mockAdmin) ListTopicsInfo() ([]*topic.Topic, error) { return nil, nil }
func (m *mockAdmin) LookupTopics(request *topic.LookupTopicsRequest) (*topic.LookupTopicsResponse, error) { return nil, nil }
func (m *mockAdmin) GetTopicOffset(request *message.GetTopicOffsetRequest) ([]*message.OffsetInfo, error) { return nil, nil }
func (m *mockAdmin) GetPartitionOffset(request *message.GetPartitionOffsetRequest) (*message.OffsetInfo, error) { return nil, nil }
func (m *mockAdmin) GetScheduleInfo(request *message.GetScheduleInfoRequest) (map[*topic.TopicAndPartition]string, error) { return nil, nil }
func (m *mockAdmin) SetPermission(request *topic.SetPermissionRequest) error { return nil }
func (m *mockAdmin) ListPermission(request *topic.ListPermissionRequest) (map[string]int32, error) { return nil, nil }
func (m *mockAdmin) QueryPermission(request *topic.GetPermissionRequest) (int32, error) { return 0, nil }
func (m *mockAdmin) RevokePermission(request *topic.RevokePermissionRequest) error { return nil }
func (m *mockAdmin) ApplyQuota(request *quota.ApplyQuotaRequest) error { return nil }
func (m *mockAdmin) ApproveQuota(request *quota.ApproveQuotaRequest) (*quota.ApproveQuotaResponse, error) { return nil, nil }
func (m *mockAdmin) RevokeQuota(request *quota.RevokeQuotaRequest) (*quota.RevokeQuotaResponse, error) { return nil, nil }
func (m *mockAdmin) ListQuota() (*quota.ListQuotaResponse, error) { return nil, nil }
func (m *mockAdmin) ListPendingQuota() (*quota.ListPendingQuotaResponse, error) { return nil, nil }
func (m *mockAdmin) SetUserQuota(request *quota.SetUserQuotaRequest) error { return nil }
func (m *mockAdmin) ListAllUserQuota() (map[string]*quota.UserQuota, error) { return nil, nil }
func (m *mockAdmin) DeleteUserQuota(request *quota.DeleteUserQuotaRequest) error { return nil }
func (m *mockAdmin) QueryUserQuota() (*quota.UserQuota, error) { return nil, nil }
func (m *mockAdmin) SetTopicQuota(request *topic.SetTopicQuotaRequest) error { return nil }
func (m *mockAdmin) QueryTopicQuota(request *topic.QueryTopicQuotaRequest) (*topic.QueryTopicQuotaResponse, error) { return nil, nil }
func (m *mockAdmin) DeleteTopicQuota(request *topic.DeleteTopicQuotaRequest) error { return nil }
func (m *mockAdmin) AddSubResourceName(request *topic.AddSubResourceNameRequest) error { return nil }
func (m *mockAdmin) GetOrgOffsetMap(request *consumer.QueryOrgOffsetRequest) (*consumer.QueryOrgOffsetResponse, error) { return nil, nil }
func (m *mockAdmin) GetWorkerId(request *consumer.GetWorkerIdRequest) (string, error) { return "", nil }

// P1 regression: a partition change racing Shutdown must not create new
// PartitionSenders after shutdown — their MessageWriterTask would never
// receive a stop signal, hanging WaitGroup.Wait forever and spinning on CPU.
// The whole chain is real code: CheckPartitionTask -> (RPC in flight, stubbed
// by mockAdmin) -> adjustPartitionSender -> createPartitionSender. The fix
// gates sender creation on IsActive() under producerLock; the racing
// RPC-return path is reproduced deterministically by releasing the stub only
// after Shutdown completed.
func TestNoSenderCreatedAfterShutdown(t *testing.T) {
	// ---------- arrange: same construction as the deadlock test ----------
	falconSrv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer falconSrv.Close()

	props := utils.NewProperties()
	props.SetProperty(client.GALAXY_TALOS_METRIC_FALCON_URL, falconSrv.URL)
	props.SetProperty(client.GALAXY_TALOS_REPORT_METRIC_INTERVAL, "1")
	props.SetProperty(client.GALAXY_TALOS_CLIENT_FALCON_MONITOR_SWITCH, "true")

	logger := logrus.New()
	logger.SetOutput(io.Discard)

	producerConfig := NewTalosProducerConfigByProperties(props)
	if producerConfig == nil {
		t.Fatal("NewTalosProducerConfigByProperties returned nil")
	}

	resourceName := topic.NewTopicTalosResourceName()
	resourceName.TopicTalosResourceName = "p1-repro-resource"

	adminMock := &mockAdmin{
		release:         make(chan struct{}),
		partitionNumber: 2,
		resName:         resourceName,
		called:          make(chan struct{}, 1),
	}

	p := &TalosProducer{
		producerConfig:         producerConfig,
		topicName:              "p1-repro-topic",
		topicTalosResourceName: resourceName,
		bufferedCount: NewBufferedMessageCount(
			producerConfig.GetMaxBufferedMsgNumber(),
			producerConfig.GetMaxBufferedMsgBytes()),
		scheduleInfoCache: client.NewNonAutoLocationScheduleInfoCache(
			resourceName, producerConfig.TalosClientConfig, nil, logger),
		falconWriter:       utils.NewFalconWriter(falconSrv.URL, logger),
		partitionSenderMap: make(map[int32]*PartitionSender),
		BufferFullChan:     make(chan utils.LockState, 1),
		checkPartTaskSign:  make(chan utils.StopSign, 1),
		monitorTaskSign:    make(chan utils.StopSign, 1),
		WaitGroup:          new(sync.WaitGroup),
		log:                logger,
		// the only real-network dependency is swapped:
		talosAdmin: adminMock,
		talosClientFactory: client.NewTalosClientFactory(
			producerConfig.TalosClientConfig, &auth.Credential{}),
	}
	p.producerState.Store(utils.ACTIVE)
	p.requestId.Store(int64(1))

	// Same as NewDefaultTalosProducer: Add(2) for the two background tasks.
	p.WaitGroup.Add(2)
	go p.initCheckPartitionTask()
	go p.initProducerMonitorTask()

	// ---------- act: real chain with the RPC in flight across Shutdown ----------
	// 1. CheckPartitionTask starts for real and blocks inside the RPC stub.
	checkDone := make(chan struct{})
	go func() {
		p.CheckPartitionTask()
		close(checkDone)
	}()
	<-adminMock.called

	// 2. Shutdown runs for real while the RPC is in flight (stopAndwait /
	//    WaitGroup.Wait are real code paths).
	p.Shutdown()

	// 3. The RPC returns; CheckPartitionTask keeps running for real:
	//    adjustPartitionSender (holds producerLock) -> createPartitionSender.
	//    With the fix, IsActive() is false inside the lock -> zero creation.
	//    Without it, 2 senders would be created and WaitGroup.Add(1) twice.
	close(adminMock.release)
	<-checkDone

	// ---------- assert ----------
	if len(p.partitionSenderMap) != 0 {
		t.Fatalf("partition sender created after shutdown: map size=%d", len(p.partitionSenderMap))
	}
}

// P2: Shutdown must not return while the monitor task is mid-push; the
// WaitGroup.Wait waits for the in-flight round (bounded by the falconHTTPClient
// 10s timeout). Real ticker -> real ProducerMonitorTask -> real PushToFalcon,
// with the falcon stub blocking like an unreachable endpoint.
func TestShutdownWaitsForInFlightFalconPush(t *testing.T) {
	// The falcon endpoint blocks for 3s (well below the 10s client timeout).
	falconSrv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) { time.Sleep(3 * time.Second) }))
	defer falconSrv.Close()

	// ---------- arrange: same construction as the deadlock test ----------
	props := utils.NewProperties()
	props.SetProperty(client.GALAXY_TALOS_METRIC_FALCON_URL, falconSrv.URL)
	props.SetProperty(client.GALAXY_TALOS_REPORT_METRIC_INTERVAL, "1")
	props.SetProperty(client.GALAXY_TALOS_CLIENT_FALCON_MONITOR_SWITCH, "true")

	logger := logrus.New()
	logger.SetOutput(io.Discard)

	producerConfig := NewTalosProducerConfigByProperties(props)
	if producerConfig == nil {
		t.Fatal("NewTalosProducerConfigByProperties returned nil")
	}

	resourceName := topic.NewTopicTalosResourceName()
	resourceName.TopicTalosResourceName = "falcon-push-repro-resource"

	p := &TalosProducer{
		producerConfig:         producerConfig,
		topicName:              "falcon-push-repro-topic",
		topicTalosResourceName: resourceName,
		scheduleInfoCache: client.NewNonAutoLocationScheduleInfoCache(
			resourceName, producerConfig.TalosClientConfig, nil, logger),
		falconWriter:       utils.NewFalconWriter(falconSrv.URL, logger),
		partitionSenderMap: make(map[int32]*PartitionSender),
		BufferFullChan:     make(chan utils.LockState, 1),
		checkPartTaskSign:  make(chan utils.StopSign, 1),
		monitorTaskSign:    make(chan utils.StopSign, 1),
		WaitGroup:          new(sync.WaitGroup),
		log:                logger,
	}
	p.producerState.Store(utils.ACTIVE)
	p.requestId.Store(int64(1))

	p.WaitGroup.Add(2)
	go p.initCheckPartitionTask()
	go p.initProducerMonitorTask()

	// 1. The real 1s ticker fires the real ProducerMonitorTask, which enters
	//    the real PushToFalcon (blocked on the stub).
	waitForStackContains(t, "(*FalconWriter).PushToFalcon", 10*time.Second)

	// 2. Shutdown runs for real; it must NOT return while the push is in flight.
	shutdownDone := make(chan struct{})
	go func() { p.Shutdown(); close(shutdownDone) }()

	select {
	case <-shutdownDone:
		t.Fatal("Shutdown returned while falcon push was still in flight")
	case <-time.After(2500 * time.Millisecond):
		// expected: still waiting on the in-flight push
	}

	// 3. Once the stub lets the push complete (3s), Shutdown must return.
	select {
	case <-shutdownDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Shutdown did not return after the in-flight push completed")
	}
}

// P1 (shrink path): a partition REDUCTION racing Shutdown must not release
// PartitionSenders after shutdown. stopAndwait() already closed every queue's
// wake-up channels; releasing a sender afterwards runs
// PartitionSender.Shutdown() -> partitionMessageQueue.shutdown() again and
// panics with "close of closed channel" (and leaks a goroutine blocked on the
// full MessageWriterStopSign). Real chain: CheckPartitionTask -> (RPC in
// flight, stubbed) -> adjustPartitionSender -> releasePartitionSender.
func TestNoPartitionReleasedAfterShutdown(t *testing.T) {
	// ---------- arrange ----------
	falconSrv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer falconSrv.Close()

	props := utils.NewProperties()
	props.SetProperty(client.GALAXY_TALOS_METRIC_FALCON_URL, falconSrv.URL)
	props.SetProperty(client.GALAXY_TALOS_REPORT_METRIC_INTERVAL, "1")
	props.SetProperty(client.GALAXY_TALOS_CLIENT_FALCON_MONITOR_SWITCH, "true")

	logger := logrus.New()
	logger.SetOutput(io.Discard)

	producerConfig := NewTalosProducerConfigByProperties(props)
	if producerConfig == nil {
		t.Fatal("NewTalosProducerConfigByProperties returned nil")
	}

	resourceName := topic.NewTopicTalosResourceName()
	resourceName.TopicTalosResourceName = "p1-shrink-repro-resource"

	// The RPC stub reports partitions 2 -> 1 after Shutdown: a shrink.
	adminMock := &mockAdmin{
		release:         make(chan struct{}),
		partitionNumber: 1,
		resName:         resourceName,
		called:          make(chan struct{}, 1),
	}

	p := &TalosProducer{
		producerConfig:         producerConfig,
		topicName:              "p1-shrink-repro-topic",
		topicTalosResourceName: resourceName,
		bufferedCount: NewBufferedMessageCount(
			producerConfig.GetMaxBufferedMsgNumber(),
			producerConfig.GetMaxBufferedMsgBytes()),
		scheduleInfoCache: client.NewNonAutoLocationScheduleInfoCache(
			resourceName, producerConfig.TalosClientConfig, nil, logger),
		falconWriter:       utils.NewFalconWriter(falconSrv.URL, logger),
		partitionSenderMap: make(map[int32]*PartitionSender),
		BufferFullChan:     make(chan utils.LockState, 1),
		checkPartTaskSign:  make(chan utils.StopSign, 1),
		monitorTaskSign:    make(chan utils.StopSign, 1),
		WaitGroup:          new(sync.WaitGroup),
		log:                logger,
		talosAdmin:         adminMock,
		talosClientFactory: client.NewTalosClientFactory(
			producerConfig.TalosClientConfig, &auth.Credential{}),
	}
	p.producerState.Store(utils.ACTIVE)
	p.requestId.Store(int64(1))

	// Real initial state: 2 partitions, both senders alive (same path as the
	// constructor's initPartitionSender).
	p.adjustPartitionSender(2)
	p.setPartitionNumber(2)

	p.WaitGroup.Add(2)
	go p.initCheckPartitionTask()
	go p.initProducerMonitorTask()

	// ---------- act: shrink RPC in flight across Shutdown ----------
	checkDone := make(chan struct{})
	go func() {
		p.CheckPartitionTask()
		close(checkDone)
	}()
	<-adminMock.called // RPC in flight

	p.Shutdown() // real shutdown; stopAndwait() closes all queue channels

	close(adminMock.release) // RPC returns with fewer partitions
	<-checkDone              // CheckPartitionTask finished (or panicked)

	// ---------- assert ----------
	// With the fix, releasePartitionSender is gated on IsActive() under
	// producerLock: the map is left untouched after shutdown, so both senders
	// survive — no double close, no panic. Without it, this test ends in
	// "close of closed channel" process panic.
	if len(p.partitionSenderMap) != 2 {
		t.Fatalf("partition senders should survive shutdown untouched, map size=%d", len(p.partitionSenderMap))
	}
}

// P2: NewFalconMetrics must be safe under concurrent callers. Before the
// snapshot refactor it wrote a shared plain map (producerMetricsMap) guarded
// only by the "single caller" convention; concurrent writers panic with
// "concurrent map writes". With the refactor each call reads atomics into a
// fresh local map, so any number of concurrent callers converge safely.
func TestNewFalconMetricsConcurrentSafe(t *testing.T) {
	props := utils.NewProperties()
	props.SetProperty(client.GALAXY_TALOS_METRIC_FALCON_URL, "http://127.0.0.1:1")

	producerConfig := NewTalosProducerConfigByProperties(props)
	if producerConfig == nil {
		t.Fatal("NewTalosProducerConfigByProperties returned nil")
	}

	logger := logrus.New()
	logger.SetOutput(io.Discard)

	s := &PartitionSender{
		partitionId:         0,
		talosProducerConfig: producerConfig,
		topicAndPartition: &topic.TopicAndPartition{
			TopicName: "concurrent-metrics-topic",
			PartitionId: 0,
		},
		producerMetrics: NewProducerMetrics(),
		log:             logger,
	}
	s.producerMetrics.MarkPutMsgDuration(123)

	// 8 goroutines x 100 calls: under the old shared-map code this crashes
	// the process with "concurrent map writes"; with the snapshot refactor
	// every call returns a valid metric list.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if len(s.NewFalconMetrics()) == 0 {
					t.Error("expected non-empty metrics")
				}
			}
		}()
	}
	wg.Wait()
}
