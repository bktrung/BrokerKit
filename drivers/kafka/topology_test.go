package kafka

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/bktrung/brokerkit/driver"
)

func TestVerifyTopologyTreatsUnknownTopicIDAsMissing(t *testing.T) {
	versions := kversion.FromString("2.8.0")
	versions.SetMaxKeyVersion(18, -1)
	versions.SetMaxKeyVersion(3, 10)
	client := newWireKafkaClient(t, "127.0.0.1:9092", versions,
		func(key uint16, version int16) bool { return key == 3 && version >= 9 },
		func(key uint16, version int16, payload []byte) ([]byte, bool) {
			req := kmsg.NewPtrMetadataRequest()
			req.SetVersion(version)
			if key != 3 || req.ReadFrom(payload) != nil {
				return nil, false
			}
			resp := req.ResponseKind().(*kmsg.MetadataResponse)
			resp.SetVersion(version)
			resp.Brokers = []kmsg.MetadataResponseBroker{{NodeID: 1, Host: "127.0.0.1", Port: 9092}}
			resp.ControllerID = 1
			if len(req.Topics) > 0 && req.Topics[0].Topic != nil {
				resp.Topics = []kmsg.MetadataResponseTopic{{Topic: req.Topics[0].Topic, ErrorCode: kerr.UnknownTopicID.Code}}
			}
			return resp.AppendTo(nil), true
		},
	)
	a := &admin{client: kadm.NewClient(client)}
	_, err := a.verifyTopology(context.Background(), driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: "orders"}}})
	require.ErrorIs(t, err, driver.ErrDestinationMissing)
	requireKind(t, driver.KindNotFound, err)
}

func TestEnsureTopologyCleanupPolicyWaitsForExistingTopicVisibility(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		visible := func() bool { return time.Since(start) >= 3*kafkaTopologyVisibilityPoll }
		stubTopicListing(t, func(_ context.Context, names []string) (kadm.TopicDetails, error) {
			if !visible() {
				return kadm.TopicDetails{}, nil
			}
			return visibleTopicDetails(names...), nil
		})
		a := topologyWireAdmin(t, []string{"shared-dlq"}, nil, nil, func(req *kmsg.DescribeConfigsRequest) []byte {
			resource := topologyPolicyResource("shared-dlq", new("delete"))
			if !visible() {
				resource.ErrorCode = kerr.UnknownTopicOrPartition.Code
			}
			return topologyPolicyReply(req, resource)
		})
		diff, err := a.EnsureTopology(context.Background(), driver.TopologySpec{
			Destinations: []driver.DestinationSpec{{Name: "shared-dlq", Kind: driver.DestDLQ}},
		})
		require.NoError(t, err)
		require.Equal(t, []string{"shared-dlq"}, diff.ExistingDestinations)
	})
}

// A compacted retry or dead-letter topic would lose messages, so setup reads the policy of both roles
// in one request and refuses a destination whose policy it cannot read.
func TestEnsureTopologyCleanupPolicy(t *testing.T) {
	type describe = func(req *kmsg.DescribeConfigsRequest, cancel context.CancelFunc) []byte
	reply := func(resources ...kmsg.DescribeConfigsResponseResource) describe {
		return func(req *kmsg.DescribeConfigsRequest, _ context.CancelFunc) []byte {
			return topologyPolicyReply(req, resources...)
		}
	}
	failed := func(cause *kerr.Error) describe {
		return reply(kmsg.DescribeConfigsResponseResource{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: "retry", ErrorCode: cause.Code})
	}
	retry, dlq := topologyPolicyResource("retry", new("delete")), topologyPolicyResource("dlq", new("delete"))
	type refusal struct {
		kind  driver.Kind
		cause error
		text  string
	}
	for name, tc := range map[string]struct {
		describe describe
		want     *refusal
	}{
		"delete, in another order": {reply(dlq, retry), nil},
		"compact in another word":  {reply(retry, topologyPolicyResource("dlq", new(" compacted , delete "))), nil},
		"compact":                  {reply(dlq, topologyPolicyResource("retry", new("compact"))), &refusal{driver.KindFatal, nil, `destination "retry" has cleanup.policy="compact"`}},
		"delete and compact":       {reply(topologyPolicyResource("dlq", new("delete,compact")), retry), &refusal{driver.KindFatal, nil, `destination "dlq" has cleanup.policy="delete,compact"`}},
		"compact between blanks":   {reply(topologyPolicyResource("dlq", new(" \tdelete , \tcompact\t ")), retry), &refusal{driver.KindFatal, nil, `destination "dlq" has cleanup.policy=`}},
		"no resource":              {reply(), &refusal{driver.KindNotFound, driver.ErrDestinationMissing, ""}},
		"one resource missing":     {reply(retry), &refusal{driver.KindNotFound, driver.ErrDestinationMissing, ""}},
		"no policy":                {reply(kmsg.DescribeConfigsResponseResource{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: "retry"}), &refusal{driver.KindFatal, errProtocolResponse, "retry"}},
		"nil policy":               {reply(topologyPolicyResource("retry", nil)), &refusal{driver.KindFatal, errProtocolResponse, "retry"}},
		"empty policy":             {reply(topologyPolicyResource("retry", new(""))), &refusal{driver.KindFatal, errProtocolResponse, "retry"}},
		"leader unavailable":       {failed(kerr.LeaderNotAvailable), &refusal{driver.KindTransient, kerr.LeaderNotAvailable, ""}},
		"permission denied":        {failed(kerr.TopicAuthorizationFailed), &refusal{driver.KindPermission, kerr.TopicAuthorizationFailed, ""}},
		"malformed reply":          {func(*kmsg.DescribeConfigsRequest, context.CancelFunc) []byte { return []byte{0} }, &refusal{driver.KindTransient, nil, ""}},
		"cancelled meanwhile":      {func(_ *kmsg.DescribeConfigsRequest, cancel context.CancelFunc) []byte { cancel(); return nil }, &refusal{driver.KindTransient, context.Canceled, ""}},
	} {
		for policyName, policy := range map[string]driver.TopologyPolicy{"declare": driver.TopologyDeclare, "verify": driver.TopologyVerify} {
			t.Run(name+"/"+policyName, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				asked := make(chan []string, 10)
				a := topologyWireAdmin(t, []string{"retry", "dlq", "main", "backstop"}, nil, nil, func(req *kmsg.DescribeConfigsRequest) []byte {
					var names []string
					for _, resource := range req.Resources {
						names = append(names, resource.ResourceName)
					}
					asked <- names
					return tc.describe(req, cancel)
				})
				_, err := a.EnsureTopology(ctx, driver.TopologySpec{Policy: policy, Destinations: []driver.DestinationSpec{
					{Name: "retry", Kind: driver.DestRetry},
					{Name: "dlq", Kind: driver.DestDLQ},
					{Name: "main", Kind: driver.DestMain},
					{Name: "backstop", Kind: driver.DestBackstopDLQ},
				}})
				require.Len(t, asked, 1, "one request for all destinations")
				require.ElementsMatch(t, []string{"retry", "dlq"}, <-asked)
				if tc.want == nil {
					require.NoError(t, err)
					return
				}
				var classified *driver.Error
				require.ErrorAs(t, err, &classified)
				require.Equal(t, "ensure_topology", classified.Op)
				require.Equal(t, tc.want.kind, classified.K)
				require.ErrorContains(t, err, tc.want.text)
				if tc.want.cause != nil {
					require.ErrorIs(t, err, tc.want.cause)
				}
			})
		}
	}
}

func TestEnsureTopologyReadsNoPolicyItDoesNotNeed(t *testing.T) {
	main, backstop := driver.DestinationSpec{Name: "main", Kind: driver.DestMain}, driver.DestinationSpec{Name: "backstop", Kind: driver.DestBackstopDLQ}
	retry := driver.DestinationSpec{Name: "retry", Kind: driver.DestRetry}
	for name, spec := range map[string]driver.TopologySpec{
		"declare": {Policy: driver.TopologyDeclare, Destinations: []driver.DestinationSpec{main, backstop}},
		"verify":  {Policy: driver.TopologyVerify, Destinations: []driver.DestinationSpec{main, backstop}},
		"none":    {Policy: driver.TopologyNone, Destinations: []driver.DestinationSpec{main, backstop, retry}},
	} {
		t.Run(name, func(t *testing.T) {
			a := topologyWireAdmin(t, []string{"main", "backstop", "retry"}, nil, nil, func(req *kmsg.DescribeConfigsRequest) []byte {
				t.Error("asked for a policy")
				return topologyPolicyReply(req)
			})
			_, err := a.EnsureTopology(context.Background(), spec)
			require.NoError(t, err)
		})
	}
}

func topologyPolicyResource(name string, value *string) kmsg.DescribeConfigsResponseResource {
	return kmsg.DescribeConfigsResponseResource{
		ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: name,
		Configs: []kmsg.DescribeConfigsResponseResourceConfig{{Name: "cleanup.policy", Value: value}},
	}
}

func topologyPolicyReply(req *kmsg.DescribeConfigsRequest, resources ...kmsg.DescribeConfigsResponseResource) []byte {
	resp := kmsg.NewPtrDescribeConfigsResponse()
	resp.Version = req.Version
	resp.Resources = resources
	return resp.AppendTo(nil)
}

func topologyWireAdmin(
	t *testing.T,
	topics []string,
	onMeta func(*kmsg.MetadataRequest),
	onCreate func(*kmsg.CreateTopicsRequest),
	describe func(*kmsg.DescribeConfigsRequest) []byte,
) *admin {
	t.Helper()
	// Kafka 2.0 has no flexible request versions, so the handler needs no tagged fields. It
	// answers only the requests that topology code sends. It is not a broker emulator.
	versions := kversion.FromString("2.0.0")
	versions.SetMaxKeyVersion(18, -1)
	versions.SetMaxKeyVersion(3, 4)
	versions.SetMaxKeyVersion(19, 0)
	versions.SetMaxKeyVersion(32, 0)
	client := newWireKafkaClient(t, "policy-wire:9092", versions, nil, func(key uint16, version int16, payload []byte) ([]byte, bool) {
		switch key {
		case 3:
			req := kmsg.NewPtrMetadataRequest()
			req.SetVersion(version)
			if err := req.ReadFrom(payload); err != nil {
				t.Errorf("reading MetadataRequest: %v", err)
				return nil, false
			}
			if onMeta != nil {
				onMeta(req)
			}
			resp := kmsg.NewPtrMetadataResponse()
			resp.Version = version
			resp.ControllerID = 1
			resp.Brokers = []kmsg.MetadataResponseBroker{{NodeID: 1, Host: "policy-wire", Port: 9092}}
			for _, name := range topics {
				asked := func(topic kmsg.MetadataRequestTopic) bool { return topic.Topic != nil && *topic.Topic == name }
				if len(req.Topics) == 0 || slices.ContainsFunc(req.Topics, asked) {
					resp.Topics = append(resp.Topics, kmsg.MetadataResponseTopic{
						Topic: &name, Partitions: []kmsg.MetadataResponseTopicPartition{{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}}},
					})
				}
			}
			return resp.AppendTo(nil), true
		case 19:
			req := kmsg.NewPtrCreateTopicsRequest()
			req.SetVersion(version)
			if err := req.ReadFrom(payload); err != nil {
				t.Errorf("reading CreateTopicsRequest: %v", err)
				return nil, false
			}
			if onCreate != nil {
				onCreate(req)
			}
			resp := kmsg.NewPtrCreateTopicsResponse()
			resp.Version = version
			for _, tp := range req.Topics {
				resp.Topics = append(resp.Topics, kmsg.CreateTopicsResponseTopic{Topic: tp.Topic, ErrorCode: kerr.TopicAlreadyExists.Code})
			}
			return resp.AppendTo(nil), true
		case 32:
			req := kmsg.NewPtrDescribeConfigsRequest()
			req.SetVersion(version)
			if err := req.ReadFrom(payload); err != nil {
				t.Errorf("reading DescribeConfigsRequest: %v", err)
				return nil, false
			}
			return describe(req), true
		default:
			t.Errorf("unexpected wire API key %d", key)
			return nil, false
		}
	})
	return &admin{client: kadm.NewClient(client)}
}

func TestPartitionCountAndReplicationDefaults(t *testing.T) {
	for partitions, want := range map[int]int32{0: -1, -3: -1, 7: 7, math.MaxInt32: math.MaxInt32} {
		destination := translateDestination(driver.DestinationSpec{Partitions: partitions})
		require.Equal(t, want, destination.partitions, "%d partitions", partitions)
		require.EqualValues(t, -1, destination.replicationFactor)
	}
	for _, partitions := range []int{math.MaxInt32 + 1, 4294967297} { // the second one wraps around to 1
		_, err := (&admin{}).EnsureTopology(context.Background(), driver.TopologySpec{
			Destinations: []driver.DestinationSpec{{Name: "out-of-range", Partitions: partitions}},
		})
		require.ErrorContains(t, err, "out-of-range")
		requireKind(t, driver.KindFatal, err)
	}
}

func TestEnsureTopologyBatchesCreateTopicsAndFloorChecks(t *testing.T) {
	var (
		mu            sync.Mutex
		created       [][]string
		describeCalls int
		floorChecks   int // metadata requests that name all four destinations
	)
	a := topologyWireAdmin(t, []string{"main-a", "main-b", "retry-a", "dlq-a"},
		func(req *kmsg.MetadataRequest) {
			mu.Lock()
			defer mu.Unlock()
			if len(req.Topics) == 4 {
				floorChecks++
			}
		},
		func(req *kmsg.CreateTopicsRequest) {
			var batch []string
			for _, topic := range req.Topics {
				batch = append(batch, topic.Topic)
			}
			slices.Sort(batch)
			mu.Lock()
			defer mu.Unlock()
			created = append(created, batch)
		},
		func(req *kmsg.DescribeConfigsRequest) []byte {
			mu.Lock()
			defer mu.Unlock()
			describeCalls++
			var resources []kmsg.DescribeConfigsResponseResource
			for _, resource := range req.Resources {
				resources = append(resources, topologyPolicyResource(resource.ResourceName, new("delete")))
			}
			return topologyPolicyReply(req, resources...)
		},
	)
	a.conn = &conn{driverOptions: map[string]string{"kafka.maxExpectedInstances": "1"}}
	diff, err := a.EnsureTopology(context.Background(), driver.TopologySpec{
		Policy: driver.TopologyDeclare,
		Destinations: []driver.DestinationSpec{
			{Name: "main-a", Kind: driver.DestMain, Partitions: 1},
			{Name: "retry-a", Kind: driver.DestRetry, Partitions: 1},
			{Name: "main-b", Kind: driver.DestMain, Partitions: 1},
			{Name: "dlq-a", Kind: driver.DestDLQ, Partitions: 1},
		},
	})
	require.NoError(t, err)
	require.Equal(t, []string{"main-a", "retry-a", "main-b", "dlq-a"}, diff.ExistingDestinations)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, [][]string{{"main-a", "main-b"}, {"dlq-a", "retry-a"}}, created)
	require.Equal(t, 1, describeCalls)
	require.GreaterOrEqual(t, floorChecks, 2)
}

func TestEvaluateTopicDepths(t *testing.T) {
	state, err := evaluateTopicDepths([]string{"a", "b"},
		kadm.ListedOffsets{"a": {0: {Offset: 2}}, "b": {0: {}, 1: {Offset: 1}}},
		kadm.ListedOffsets{"a": {0: {Offset: 5}}, "b": {0: {Offset: 4}, 1: {Offset: 1}}})
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"a": 3, "b": 4}, state.Depth)

	gone := kadm.ListedOffset{Err: kerr.UnknownTopicOrPartition}
	for name, tc := range map[string]struct {
		starts, ends map[int32]kadm.ListedOffset
		kind         driver.Kind
		cause        error
	}{
		"no offsets":                {nil, nil, driver.KindNotFound, driver.ErrDestinationMissing},
		"every partition unknown":   {map[int32]kadm.ListedOffset{0: {Offset: 1}}, map[int32]kadm.ListedOffset{0: gone}, driver.KindNotFound, driver.ErrDestinationMissing},
		"one partition unknown":     {map[int32]kadm.ListedOffset{0: {Offset: 1}, 1: {}}, map[int32]kadm.ListedOffset{0: {Offset: 6}, 1: gone}, driver.KindTransient, errOffsetSnapshotMismatch},
		"partition added meanwhile": {map[int32]kadm.ListedOffset{0: {Offset: 10}}, map[int32]kadm.ListedOffset{0: {Offset: 15}, 1: {Offset: 4}}, driver.KindTransient, errOffsetSnapshotMismatch},
	} {
		starts, ends := kadm.ListedOffsets{}, kadm.ListedOffsets{}
		if tc.starts != nil {
			starts["orders"], ends["orders"] = tc.starts, tc.ends
		}
		_, err := evaluateTopicDepths([]string{"orders"}, starts, ends)
		require.ErrorIs(t, err, tc.cause, name)
		requireKind(t, tc.kind, err)
	}
}

func TestDescribeTopologyRetriesASnapshotMismatchOnce(t *testing.T) {
	for name, mismatches := range map[string]int32{"recovers": 1, "gives up": 2} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			versions := kversion.FromString("2.0.0")
			versions.SetMaxKeyVersion(18, -1)
			versions.SetMaxKeyVersion(3, 4)
			versions.SetMaxKeyVersion(2, 2)
			client := newWireKafkaClient(t, "snapshot-wire:9092", versions, nil, func(key uint16, version int16, payload []byte) ([]byte, bool) {
				switch key {
				case 3:
					resp := kmsg.NewPtrMetadataResponse()
					resp.Version, resp.ControllerID = version, 1
					resp.Brokers = []kmsg.MetadataResponseBroker{{NodeID: 1, Host: "snapshot-wire", Port: 9092}}
					resp.Topics = []kmsg.MetadataResponseTopic{{Topic: new("orders"), Partitions: []kmsg.MetadataResponseTopicPartition{
						{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
						{Partition: 1, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
					}}}
					return resp.AppendTo(nil), true
				case 2:
					// Each attempt reads the start offsets, then the end offsets.
					call := calls.Add(1)
					mismatch := call%2 == 1 && call/2 < mismatches
					req := kmsg.NewPtrListOffsetsRequest()
					req.SetVersion(version)
					if err := req.ReadFrom(payload); err != nil {
						t.Errorf("reading ListOffsetsRequest: %v", err)
						return nil, false
					}
					answer := kmsg.ListOffsetsResponseTopic{Topic: "orders"}
					for _, asked := range req.Topics[0].Partitions {
						partition := kmsg.ListOffsetsResponseTopicPartition{Partition: asked.Partition}
						if asked.Timestamp == -1 { // the end offset
							partition.Offset = 5
						}
						if mismatch && asked.Partition == 1 {
							partition.ErrorCode = kerr.UnknownTopicOrPartition.Code
						}
						answer.Partitions = append(answer.Partitions, partition)
					}
					resp := kmsg.NewPtrListOffsetsResponse()
					resp.Version = version
					resp.Topics = []kmsg.ListOffsetsResponseTopic{answer}
					return resp.AppendTo(nil), true
				default:
					t.Errorf("unexpected API key %d", key)
					return nil, false
				}
			})
			state, err := (&admin{client: kadm.NewClient(client)}).describeTopology(context.Background(), []string{"orders"})
			require.EqualValues(t, 4, calls.Load(), "two attempts")
			if mismatches == 1 {
				require.NoError(t, err)
				require.EqualValues(t, 10, state.Depth["orders"])
				return
			}
			require.ErrorIs(t, err, errOffsetSnapshotMismatch)
			requireKind(t, driver.KindTransient, err)
		})
	}
}

func TestWaitForTopicState(t *testing.T) {
	wait := func(ctx context.Context) error {
		return (&admin{}).waitForTopicState(ctx, "ensure_topology", []string{"orders"}, topicMustExist)
	}
	timed(t, "waits past errors that pass, almost up to its ceiling", func(t *testing.T) {
		const slow = 50 * time.Second
		start := time.Now()
		stubTopicListing(t, func(_ context.Context, names []string) (kadm.TopicDetails, error) {
			switch {
			case time.Since(start) >= slow:
				return visibleTopicDetails(names...), nil
			case time.Since(start) >= slow/2:
				return kadm.TopicDetails{}, nil
			}
			return kadm.TopicDetails{}, classify("list_topics", driver.KindTransient, errors.New("no leader"))
		})
		require.NoError(t, wait(context.Background()))
		require.GreaterOrEqual(t, time.Since(start), slow)
	})
	timed(t, "returns a refusal unchanged", func(t *testing.T) {
		refusal := classify("list_topics", driver.KindPermission, kerr.TopicAuthorizationFailed)
		stubTopicListing(t, func(context.Context, []string) (kadm.TopicDetails, error) { return kadm.TopicDetails{}, refusal })
		within(t, 0, func() { require.Same(t, refusal, wait(context.Background())) })
	})
	untilCancelled := func(ctx context.Context, _ []string) (kadm.TopicDetails, error) {
		<-ctx.Done()
		return kadm.TopicDetails{}, nil
	}
	timed(t, "stops the broker call when the caller cancels", func(t *testing.T) {
		stubTopicListing(t, untilCancelled)
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(time.Second, cancel)
		within(t, time.Second, func() { require.ErrorIs(t, wait(ctx), context.Canceled) })
		stubTopicListing(t, func(context.Context, []string) (kadm.TopicDetails, error) {
			t.Error("asked the broker after the caller cancelled")
			return kadm.TopicDetails{}, nil
		})
		require.ErrorIs(t, wait(ctx), context.Canceled)
	})
	timed(t, "stops the broker call at its ceiling", func(t *testing.T) {
		stubTopicListing(t, untilCancelled)
		within(t, kafkaTopologyVisibilityTimeout, func() {
			err := wait(context.Background())
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.ErrorContains(t, err, `topics ["orders"] did not become present`)
		})
	})
}

func stubTopicListing(t *testing.T, list func(ctx context.Context, names []string) (kadm.TopicDetails, error)) {
	previous := kafkaTopologyListTopics
	kafkaTopologyListTopics = func(_ *admin, ctx context.Context, _ string, names ...string) (kadm.TopicDetails, error) {
		return list(ctx, names)
	}
	t.Cleanup(func() { kafkaTopologyListTopics = previous })
}

func visibleTopicDetails(names ...string) kadm.TopicDetails {
	topics := make(kadm.TopicDetails, len(names))
	for _, name := range names {
		topics[name] = kadm.TopicDetail{
			Topic:      name,
			Partitions: kadm.PartitionDetails{0: {}},
		}
	}
	return topics
}
