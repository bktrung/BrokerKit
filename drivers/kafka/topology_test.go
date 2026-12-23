package kafka

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestVerifyTopologyTreatsUnknownTopicIDAsMissing(t *testing.T) {
	versions := kversion.FromString("2.8.0")
	versions.SetMaxKeyVersion(18, -1)
	versions.SetMaxKeyVersion(3, 10)
	client := newWireKafkaClient(t, "127.0.0.1:9092", versions,
		func(key uint16, version int16) bool { return key == 3 && version >= 9 },
		func(key uint16, version int16, payload []byte) ([]byte, bool) {
			if key != 3 || version > 10 {
				return nil, false
			}
			req := kmsg.NewPtrMetadataRequest()
			req.SetVersion(version)
			if err := req.ReadFrom(payload); err != nil {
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
	if !errors.Is(err, driver.ErrDestinationMissing) {
		t.Fatalf("verifyTopology = %v, want ErrDestinationMissing", err)
	}
	if kind, ok := driver.Classify(err); !ok || kind != driver.KindNotFound {
		t.Fatalf("classification = (%v, %t), want (not_found, true)", kind, ok)
	}
}

func TestEnsureTopologyCleanupPolicyWaitsForExistingTopicVisibility(t *testing.T) {
	fakeClock := clock.NewFake(time.Unix(0, 0))
	var visible atomic.Bool
	calls := 0
	installTopicWaitTestState(t, fakeClock, 0, func(_ *admin, _ context.Context, _ string, names ...string) (kadm.TopicDetails, error) {
		calls++
		if calls == 1 {
			fakeClock.Advance(kafkaTopologyVisibilityPoll)
			return kadm.TopicDetails{}, nil
		}
		visible.Store(true)
		return visibleTopicDetails(names...), nil
	})
	a := topologyPolicyWireAdmin(t, []string{"shared-dlq"}, func(req *kmsg.DescribeConfigsRequest) []byte {
		res := topologyPolicyResource("shared-dlq", new("delete"))
		if !visible.Load() {
			res.ErrorCode = kerr.UnknownTopicOrPartition.Code
		}
		return topologyPolicyReply(req, []kmsg.DescribeConfigsResponseResource{res})
	})
	diff, err := a.EnsureTopology(context.Background(), driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: "shared-dlq", Kind: driver.DestDLQ}},
	})
	if err != nil || !slices.Equal(diff.ExistingDestinations, []string{"shared-dlq"}) {
		t.Fatalf("EnsureTopology = (%#v, %v), want admitted shared-dlq", diff, err)
	}
}

func TestEnsureTopologyCleanupPolicyBoundaryErrors(t *testing.T) {
	for _, policy := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify} {
		for _, tc := range []struct {
			name      string
			resources []kmsg.DescribeConfigsResponseResource
			kind      driver.Kind
			cause     error
		}{
			{name: "missing_resource", kind: driver.KindNotFound},
			{name: "missing_policy", resources: []kmsg.DescribeConfigsResponseResource{{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: "retry"}}, kind: driver.KindFatal, cause: errProtocolResponse},
			{name: "nil_policy", resources: []kmsg.DescribeConfigsResponseResource{topologyPolicyResource("retry", nil)}, kind: driver.KindFatal, cause: errProtocolResponse},
			{name: "empty_policy", resources: []kmsg.DescribeConfigsResponseResource{topologyPolicyResource("retry", new(""))}, kind: driver.KindFatal, cause: errProtocolResponse},
			{name: "leader_unavailable", resources: []kmsg.DescribeConfigsResponseResource{{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: "retry", ErrorCode: kerr.LeaderNotAvailable.Code}}, kind: driver.KindTransient, cause: kerr.LeaderNotAvailable},
			{name: "permission_denied", resources: []kmsg.DescribeConfigsResponseResource{{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: "retry", ErrorCode: kerr.TopicAuthorizationFailed.Code}}, kind: driver.KindPermission, cause: kerr.TopicAuthorizationFailed},
		} {
			t.Run(topologyPolicyName(policy)+"/"+tc.name, func(t *testing.T) {
				var calls atomic.Int32
				a := topologyPolicyWireAdmin(t, []string{"retry"}, func(req *kmsg.DescribeConfigsRequest) []byte {
					calls.Add(1)
					return topologyPolicyReply(req, tc.resources)
				})
				_, err := a.EnsureTopology(context.Background(), driver.TopologySpec{Policy: policy, Destinations: []driver.DestinationSpec{{Name: "retry", Kind: driver.DestRetry}}})
				topologyPolicyAssertError(t, err, tc.kind, tc.cause)
				if calls.Load() != 1 {
					t.Fatalf("DescribeConfigs calls = %d, want 1", calls.Load())
				}
			})
		}
	}
}

func TestEnsureTopologyCleanupPolicyTokens(t *testing.T) {
	for _, policy := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify} {
		for _, kind := range []driver.DestKind{driver.DestRetry, driver.DestDLQ} {
			role := "retry"
			if kind == driver.DestDLQ {
				role = "dlq"
			}
			for _, tc := range []struct {
				value   string
				compact bool
			}{
				{value: "compact", compact: true},
				{value: "delete,compact", compact: true},
				{value: " \tdelete , \tcompact\t ", compact: true},
				{value: "delete"},
				{value: " compacted , delete "},
			} {
				t.Run(topologyPolicyName(policy)+"/"+role+"/"+tc.value, func(t *testing.T) {
					a := topologyPolicyWireAdmin(t, []string{role}, func(req *kmsg.DescribeConfigsRequest) []byte {
						return topologyPolicyReply(req, []kmsg.DescribeConfigsResponseResource{topologyPolicyResource(role, &tc.value)})
					})
					_, err := a.EnsureTopology(context.Background(), driver.TopologySpec{Policy: policy, Destinations: []driver.DestinationSpec{{Name: role, Kind: kind}}})
					if !tc.compact {
						if err != nil {
							t.Fatalf("non-compact policy %q refused: %v", tc.value, err)
						}
						return
					}
					topologyPolicyAssertError(t, err, driver.KindFatal, nil)
					if !strings.Contains(err.Error(), role) || !strings.Contains(err.Error(), "cleanup.policy="+fmt.Sprintf("%q", tc.value)) {
						t.Fatalf("policy refusal lacks topic/policy: %v", err)
					}
				})
			}
		}
	}
}

func TestEnsureTopologyCleanupPolicyBatchMatchesNames(t *testing.T) {
	for _, policy := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify} {
		for _, name := range []string{"reordered", "reordered_compact", "missing_second_resource"} {
			t.Run(topologyPolicyName(policy)+"/"+name, func(t *testing.T) {
				var calls atomic.Int32
				a := topologyPolicyWireAdmin(t, []string{"retry", "dlq", "main", "backstop"}, func(req *kmsg.DescribeConfigsRequest) []byte {
					calls.Add(1)
					var names []string
					for _, r := range req.Resources {
						names = append(names, r.ResourceName)
					}
					slices.Sort(names)
					if !slices.Equal(names, []string{"dlq", "retry"}) {
						t.Errorf("DescribeConfigs names = %v, want [dlq retry]", names)
					}
					res := []kmsg.DescribeConfigsResponseResource{topologyPolicyResource("retry", new("delete"))}
					if name != "missing_second_resource" {
						val := "delete"
						if name == "reordered_compact" {
							val = "compact"
						}
						res = append([]kmsg.DescribeConfigsResponseResource{topologyPolicyResource("dlq", &val)}, res...)
					}
					return topologyPolicyReply(req, res)
				})
				_, err := a.EnsureTopology(context.Background(), driver.TopologySpec{Policy: policy, Destinations: []driver.DestinationSpec{
					{Name: "retry", Kind: driver.DestRetry},
					{Name: "dlq", Kind: driver.DestDLQ},
					{Name: "main", Kind: driver.DestMain},
					{Name: "backstop", Kind: driver.DestBackstopDLQ},
				}})
				switch name {
				case "missing_second_resource":
					topologyPolicyAssertError(t, err, driver.KindNotFound, nil)
				case "reordered_compact":
					topologyPolicyAssertError(t, err, driver.KindFatal, nil)
					if !strings.Contains(err.Error(), `destination "dlq"`) {
						t.Fatalf("wrong topic attributed: %v", err)
					}
				default:
					if err != nil {
						t.Fatalf("reordered complete reply refused: %v", err)
					}
				}
				if calls.Load() != 1 {
					t.Fatalf("DescribeConfigs calls = %d, want 1", calls.Load())
				}
			})
		}
	}
}

func TestEnsureTopologyCleanupPolicyIgnoredRolesAndNone(t *testing.T) {
	for _, policy := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify, driver.TopologyNone} {
		t.Run(topologyPolicyName(policy), func(t *testing.T) {
			var calls atomic.Int32
			a := topologyPolicyWireAdmin(t, []string{"main", "backstop", "retry"}, func(req *kmsg.DescribeConfigsRequest) []byte {
				calls.Add(1)
				return topologyPolicyReply(req, nil)
			})
			dests := []driver.DestinationSpec{{Name: "main", Kind: driver.DestMain}, {Name: "backstop", Kind: driver.DestBackstopDLQ}}
			if policy == driver.TopologyNone {
				dests = append(dests, driver.DestinationSpec{Name: "retry", Kind: driver.DestRetry})
			}
			if _, err := a.EnsureTopology(context.Background(), driver.TopologySpec{Policy: policy, Destinations: dests}); err != nil {
				t.Fatalf("ignored roles/policy refused: %v", err)
			}
			if calls.Load() != 0 {
				t.Fatalf("DescribeConfigs calls = %d, want 0", calls.Load())
			}
		})
	}
}

func TestEnsureTopologyCleanupPolicyRequestFailures(t *testing.T) {
	for _, policy := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify} {
		for _, cancelReq := range []bool{false, true} {
			name := "malformed_reply"
			if cancelReq {
				name = "cancel_inflight_describe"
			}
			t.Run(topologyPolicyName(policy)+"/"+name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var calls atomic.Int32
				a := topologyPolicyWireAdmin(t, []string{"retry"}, func(_ *kmsg.DescribeConfigsRequest) []byte {
					calls.Add(1)
					if cancelReq {
						cancel()
						return nil
					}
					return []byte{0}
				})
				_, err := a.EnsureTopology(ctx, driver.TopologySpec{Policy: policy, Destinations: []driver.DestinationSpec{{Name: "retry", Kind: driver.DestRetry}}})
				var cause error
				if cancelReq {
					cause = context.Canceled
				}
				topologyPolicyAssertError(t, err, driver.KindTransient, cause)
				if calls.Load() != 1 {
					t.Fatalf("DescribeConfigs calls = %d, want 1", calls.Load())
				}
			})
		}
	}
}

func topologyPolicyAssertError(t *testing.T, err error, kind driver.Kind, cause error) {
	t.Helper()
	var classified *driver.Error
	if !errors.As(err, &classified) || classified.Driver != "kafka" || classified.Op != "ensure_topology" || classified.K != kind {
		t.Fatalf("error = %v, want *driver.Error kafka/ensure_topology/%v", err, kind)
	}
	if cause != nil && !errors.Is(err, cause) {
		t.Fatalf("error = %v, want cause %v", err, cause)
	}
}

func topologyPolicyName(policy driver.TopologyPolicy) string {
	switch policy {
	case driver.TopologyDeclare:
		return "declare"
	case driver.TopologyVerify:
		return "verify"
	default:
		return "none"
	}
}

func topologyPolicyResource(name string, value *string) kmsg.DescribeConfigsResponseResource {
	return kmsg.DescribeConfigsResponseResource{
		ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: name,
		Configs: []kmsg.DescribeConfigsResponseResourceConfig{{Name: "cleanup.policy", Value: value}},
	}
}

func topologyPolicyReply(req *kmsg.DescribeConfigsRequest, resources []kmsg.DescribeConfigsResponseResource) []byte {
	resp := kmsg.NewPtrDescribeConfigsResponse()
	resp.Version = req.Version
	resp.Resources = resources
	return resp.AppendTo(nil)
}

func topologyPolicyWireAdmin(t *testing.T, topics []string, describe func(*kmsg.DescribeConfigsRequest) []byte) *admin {
	t.Helper()
	return topologyWireAdmin(t, topics, nil, nil, describe)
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
				requested := len(req.Topics) == 0
				for _, tp := range req.Topics {
					if tp.Topic != nil && *tp.Topic == name {
						requested = true
						break
					}
				}
				if requested {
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
	for _, tc := range []struct {
		name       string
		partitions int
		want       int32
	}{
		{name: "unset", want: -1},
		{name: "zero", partitions: 0, want: -1},
		{name: "negative", partitions: -3, want: -1},
		{name: "positive", partitions: 7, want: 7},
		{name: "max_int32", partitions: math.MaxInt32, want: math.MaxInt32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := translateDestination(driver.DestinationSpec{Partitions: tc.partitions})
			if d.partitions != tc.want || d.replicationFactor != -1 {
				t.Fatalf("translateDestination(%d) = (parts=%d, rf=%d), want (%d, -1)", tc.partitions, d.partitions, d.replicationFactor, tc.want)
			}
		})
	}
	for _, partitions := range []int{math.MaxInt32 + 1, 4294967297} {
		t.Run("overflow/"+strconv.Itoa(partitions), func(t *testing.T) {
			_, err := (&admin{}).EnsureTopology(context.Background(), driver.TopologySpec{
				Destinations: []driver.DestinationSpec{{Name: "out-of-range", Partitions: partitions}},
			})
			var classified *driver.Error
			if !errors.As(err, &classified) || classified.Kind() != driver.KindFatal || !strings.Contains(err.Error(), "out-of-range") {
				t.Fatalf("EnsureTopology(%d) = %v, want fatal naming out-of-range", partitions, err)
			}
		})
	}
}

func TestBindingsAndExchangesAreIgnored(t *testing.T) {
	withRouting := translateTopology(driver.TopologySpec{
		Exchanges:    []driver.ExchangeSpec{{Name: "events", Kind: "fanout", Durable: true}},
		Destinations: []driver.DestinationSpec{{Name: "orders"}},
		Bindings:     []driver.BindingSpec{{Source: "events", Destination: "orders"}},
		Effective:    driver.Capabilities{Fanout: driver.FanoutAtConsume},
	})
	withoutRouting := translateTopology(driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: "orders"}},
		Effective:    driver.Capabilities{Fanout: driver.FanoutAtConsume},
	})
	if !slices.Equal(withRouting.destinations, withoutRouting.destinations) || len(withRouting.destinations) != 1 || withRouting.destinations[0].name != "orders" {
		t.Fatalf("destinations = %#v, want [orders] matching without routing", withRouting.destinations)
	}
}

func TestDescribeTopologyReportsMissingDestinationPure(t *testing.T) {
	_, err := evaluateTopicDepths([]string{"pure-missing"}, kadm.ListedOffsets{}, kadm.ListedOffsets{})
	if !errors.Is(err, driver.ErrDestinationMissing) {
		t.Fatalf("err = %v, want ErrDestinationMissing", err)
	}
	if kind, ok := driver.Classify(err); !ok || kind != driver.KindNotFound {
		t.Fatalf("classification = (%v, %t), want (not_found, true)", kind, ok)
	}
}

func TestEnsureTopologyBatchesCreateTopicsAndFloorChecks(t *testing.T) {
	var (
		mu             sync.Mutex
		createBatches  [][]string
		describeCalls  int
		metadataCalls  int
		floorMetaNames [][]string
	)
	a := topologyWireAdmin(t, []string{"main-a", "main-b", "retry-a", "dlq-a"},
		func(req *kmsg.MetadataRequest) {
			mu.Lock()
			defer mu.Unlock()
			metadataCalls++
			if len(req.Topics) > 0 {
				names := make([]string, 0, len(req.Topics))
				for _, tp := range req.Topics {
					if tp.Topic != nil {
						names = append(names, *tp.Topic)
					}
				}
				floorMetaNames = append(floorMetaNames, names)
			}
		},
		func(req *kmsg.CreateTopicsRequest) {
			batch := make([]string, 0, len(req.Topics))
			for _, tp := range req.Topics {
				batch = append(batch, tp.Topic)
			}
			slices.Sort(batch)
			mu.Lock()
			createBatches = append(createBatches, batch)
			mu.Unlock()
		},
		func(req *kmsg.DescribeConfigsRequest) []byte {
			mu.Lock()
			describeCalls++
			mu.Unlock()
			res := make([]kmsg.DescribeConfigsResponseResource, 0, len(req.Resources))
			for _, r := range req.Resources {
				res = append(res, topologyPolicyResource(r.ResourceName, new("delete")))
			}
			return topologyPolicyReply(req, res)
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
	if err != nil || !slices.Equal(diff.ExistingDestinations, []string{"main-a", "retry-a", "main-b", "dlq-a"}) {
		t.Fatalf("EnsureTopology = (%#v, %v)", diff, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(createBatches) != 2 || !slices.Equal(createBatches[0], []string{"main-a", "main-b"}) || !slices.Equal(createBatches[1], []string{"dlq-a", "retry-a"}) {
		t.Fatalf("CreateTopics batches = %v, want [[main-a main-b] [dlq-a retry-a]]", createBatches)
	}
	if describeCalls != 1 {
		t.Fatalf("DescribeConfigs calls = %d, want 1", describeCalls)
	}
	batched := 0
	for _, names := range floorMetaNames {
		if len(names) == 4 {
			batched++
		}
	}
	if batched < 2 {
		t.Fatalf("batched 4-topic floor metadata checks = %d (calls=%d, names=%v), want >= 2", batched, metadataCalls, floorMetaNames)
	}
}

func TestTopicDepthPartitionGrowthAndSnapshotMismatch(t *testing.T) {
	t.Run("missing start partition when topic exists in start snapshot", func(t *testing.T) {
		starts := kadm.ListedOffsets{"orders": {0: {Offset: 10}}}
		ends := kadm.ListedOffsets{"orders": {0: {Offset: 15}, 1: {Offset: 4}}}
		_, present, err := topicDepth("orders", starts, ends)
		if present || !errors.Is(err, errOffsetSnapshotMismatch) {
			t.Fatalf("topicDepth = (present=%t, err=%v), want (false, errOffsetSnapshotMismatch)", present, err)
		}
		_, evalErr := evaluateTopicDepths([]string{"orders"}, starts, ends)
		if kind, ok := driver.Classify(evalErr); !ok || kind != driver.KindTransient {
			t.Fatalf("evaluateTopicDepths = %v (kind=%v ok=%t), want transient", evalErr, kind, ok)
		}
	})

	t.Run("mixed valid and UnknownTopicOrPartition is snapshot mismatch", func(t *testing.T) {
		starts := kadm.ListedOffsets{"orders": {0: {Offset: 1}, 1: {Offset: 0}}}
		ends := kadm.ListedOffsets{"orders": {0: {Offset: 6}, 1: {Err: kerr.UnknownTopicOrPartition}}}
		_, present, err := topicDepth("orders", starts, ends)
		if present || !errors.Is(err, errOffsetSnapshotMismatch) {
			t.Fatalf("topicDepth = (present=%t, err=%v), want (false, errOffsetSnapshotMismatch)", present, err)
		}
	})

	t.Run("all partitions UnknownTopicOrPartition remains missing", func(t *testing.T) {
		starts := kadm.ListedOffsets{"orders": {0: {Offset: 1}}}
		ends := kadm.ListedOffsets{"orders": {0: {Err: kerr.UnknownTopicOrPartition}}}
		depth, present, err := topicDepth("orders", starts, ends)
		if depth != 0 || present || err != nil {
			t.Fatalf("topicDepth = (%d, %t, %v), want (0, false, nil)", depth, present, err)
		}
	})

	t.Run("describeTopology retries once on snapshot mismatch", func(t *testing.T) {
		for _, recoverOnRetry := range []bool{true, false} {
			name := "recovers"
			if !recoverOnRetry {
				name = "surfaces_transient"
			}
			t.Run(name, func(t *testing.T) {
				var listOffsetsCalls atomic.Int32
				versions := kversion.FromString("2.0.0")
				versions.SetMaxKeyVersion(18, -1)
				versions.SetMaxKeyVersion(3, 4)
				versions.SetMaxKeyVersion(2, 2)
				client := newWireKafkaClient(t, "snapshot-wire:9092", versions, nil, func(key uint16, version int16, payload []byte) ([]byte, bool) {
					switch key {
					case 3:
						req := kmsg.NewPtrMetadataRequest()
						req.SetVersion(version)
						if err := req.ReadFrom(payload); err != nil {
							t.Errorf("reading MetadataRequest: %v", err)
							return nil, false
						}
						topic := "orders"
						resp := kmsg.NewPtrMetadataResponse()
						resp.Version = version
						resp.ControllerID = 1
						resp.Brokers = []kmsg.MetadataResponseBroker{{NodeID: 1, Host: "snapshot-wire", Port: 9092}}
						resp.Topics = []kmsg.MetadataResponseTopic{{
							Topic: &topic,
							Partitions: []kmsg.MetadataResponseTopicPartition{
								{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
								{Partition: 1, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
							},
						}}
						return resp.AppendTo(nil), true
					case 2:
						call := listOffsetsCalls.Add(1)
						req := kmsg.NewPtrListOffsetsRequest()
						req.SetVersion(version)
						if err := req.ReadFrom(payload); err != nil {
							t.Errorf("reading ListOffsetsRequest: %v", err)
							return nil, false
						}
						resp := kmsg.NewPtrListOffsetsResponse()
						resp.Version = version
						for _, topic := range req.Topics {
							rt := kmsg.ListOffsetsResponseTopic{Topic: topic.Topic}
							for _, part := range topic.Partitions {
								offset := int64(0)
								if part.Timestamp == -1 { // end offset
									offset = 5
								}
								// First attempt: start snapshot (call 1) omits partition 1; end snapshot (call 2) includes it.
								// If !recoverOnRetry, repeat mismatch on attempt 2 (calls 3 & 4).
								if (call == 1 || (!recoverOnRetry && call == 3)) && part.Partition == 1 {
									rt.Partitions = append(rt.Partitions, kmsg.ListOffsetsResponseTopicPartition{
										Partition: part.Partition, ErrorCode: kerr.UnknownTopicOrPartition.Code,
									})
									continue
								}
								rt.Partitions = append(rt.Partitions, kmsg.ListOffsetsResponseTopicPartition{
									Partition: part.Partition, Offset: offset,
								})
							}
							resp.Topics = append(resp.Topics, rt)
						}
						return resp.AppendTo(nil), true
					default:
						t.Errorf("unexpected API key %d", key)
						return nil, false
					}
				})
				a := &admin{client: kadm.NewClient(client)}
				state, err := a.describeTopology(context.Background(), []string{"orders"})
				if recoverOnRetry {
					if err != nil {
						t.Fatalf("describeTopology = %v, want nil after retry", err)
					}
					if state.Depth["orders"] != 10 {
						t.Fatalf("depth = %d, want 10", state.Depth["orders"])
					}
				} else {
					if kind, ok := driver.Classify(err); !ok || kind != driver.KindTransient || !errors.Is(err, errOffsetSnapshotMismatch) {
						t.Fatalf("describeTopology = %v (kind=%v ok=%t), want transient snapshot mismatch", err, kind, ok)
					}
				}
				if got := listOffsetsCalls.Load(); got != 4 {
					t.Fatalf("ListOffsets calls = %d, want 4 (two start/end attempts)", got)
				}
			})
		}
	})
}
