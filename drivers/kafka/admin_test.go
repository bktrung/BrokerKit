package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/bktrung/brokerkit/driver"
)

func TestClassifyAdminErrorKinds(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want driver.Kind
	}{
		{name: "unknown topic", err: kerr.UnknownTopicOrPartition, want: driver.KindNotFound},
		{name: "invalid topic", err: kerr.InvalidTopicException, want: driver.KindFatal},
		{name: "invalid partitions", err: kerr.InvalidPartitions, want: driver.KindFatal},
		{name: "invalid replication factor", err: kerr.InvalidReplicationFactor, want: driver.KindFatal},
		{name: "invalid config", err: kerr.InvalidConfig, want: driver.KindFatal},
		{name: "topic deletion disabled", err: kerr.TopicDeletionDisabled, want: driver.KindFatal},
		{name: "unmapped leader unavailable", err: kerr.LeaderNotAvailable, want: driver.KindTransient},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var classified *driver.Error
			if got := classifyAdminError("test", tc.err); !errors.As(got, &classified) || classified.Kind() != tc.want {
				t.Fatalf("classifyAdminError(%v) = %v, want %s", tc.err, got, tc.want)
			}
		})
	}
	if got := kafkaErrorKind(kerr.UnknownTopicID); got != driver.KindNotFound {
		t.Fatalf("kafkaErrorKind(UnknownTopicID) = %v, want %v", got, driver.KindNotFound)
	}
}

func TestClassifyAdminErrorOffsetLookupMissingDestination(t *testing.T) {
	for _, kerrVal := range []error{kerr.UnknownTopicOrPartition, kerr.UnknownTopicID} {
		err := classifyAdminError("describe_topology", fmt.Errorf("list offsets: %w", kerrVal))
		if !errors.Is(err, driver.ErrDestinationMissing) || !errors.Is(err, kerrVal) {
			t.Fatalf("err = %v, want ErrDestinationMissing and %v", err, kerrVal)
		}
		if kind, ok := driver.Classify(err); !ok || kind != driver.KindNotFound {
			t.Fatalf("classification = (%v, %t), want (not_found, true)", kind, ok)
		}
	}
}

func TestAdminPurgeAndPruneWithNilConnDoNotPanic(t *testing.T) {
	a := &admin{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := a.Purge(ctx, "orders"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Purge = %v, want context.Canceled", err)
	}
	if _, err := a.Prune(ctx, []string{"orders"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Prune = %v, want context.Canceled", err)
	}
}

func TestAdminPruneBatchesBrokerRPCs(t *testing.T) {
	type counts struct {
		listOffsets, listGroups, describeGroups, deleteTopics int
		deletedNames                                          []string
	}
	runPrune := func(t *testing.T, names []string) ([]driver.PruneResult, counts) {
		t.Helper()
		var (
			mu      sync.Mutex
			stats   counts
			deleted = map[string]bool{}
		)
		offsets := map[string][2]int64{
			"nonempty": {0, 5}, "local-attached": {0, 0}, "group-attached": {0, 0},
			"empty-a": {3, 3}, "empty-b": {0, 0},
		}
		versions := kversion.FromString("2.0.0")
		for k, v := range map[int16]int16{18: -1, 2: 2, 3: 4, 10: 1, 15: 2, 16: 2, 20: 1} {
			versions.SetMaxKeyVersion(k, v)
		}
		client := newWireKafkaClient(t, "prune-wire:9092", versions, nil, func(key uint16, version int16, payload []byte) ([]byte, bool) {
			switch key {
			case 3:
				req := kmsg.NewPtrMetadataRequest()
				req.SetVersion(version)
				if req.ReadFrom(payload) != nil {
					return nil, false
				}
				resp := kmsg.NewPtrMetadataResponse()
				resp.Version, resp.ControllerID = version, 1
				resp.Brokers = []kmsg.MetadataResponseBroker{{NodeID: 1, Host: "prune-wire", Port: 9092}}
				mu.Lock()
				if len(req.Topics) == 0 {
					for tp := range offsets {
						if !deleted[tp] {
							name := tp
							resp.Topics = append(resp.Topics, kmsg.MetadataResponseTopic{Topic: &name, Partitions: []kmsg.MetadataResponseTopicPartition{{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}}}})
						}
					}
				} else {
					for _, rt := range req.Topics {
						if rt.Topic == nil {
							continue
						}
						name := *rt.Topic
						if _, ok := offsets[name]; !ok || deleted[name] {
							resp.Topics = append(resp.Topics, kmsg.MetadataResponseTopic{Topic: &name, ErrorCode: kerr.UnknownTopicOrPartition.Code})
							continue
						}
						resp.Topics = append(resp.Topics, kmsg.MetadataResponseTopic{Topic: &name, Partitions: []kmsg.MetadataResponseTopicPartition{{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}}}})
					}
				}
				mu.Unlock()
				return resp.AppendTo(nil), true
			case 2:
				req := kmsg.NewPtrListOffsetsRequest()
				req.SetVersion(version)
				if req.ReadFrom(payload) != nil {
					return nil, false
				}
				mu.Lock()
				stats.listOffsets++
				mu.Unlock()
				resp := kmsg.NewPtrListOffsetsResponse()
				resp.Version = version
				for _, rt := range req.Topics {
					out := kmsg.ListOffsetsResponseTopic{Topic: rt.Topic}
					b, ok := offsets[rt.Topic]
					for _, rp := range rt.Partitions {
						if !ok {
							out.Partitions = append(out.Partitions, kmsg.ListOffsetsResponseTopicPartition{Partition: rp.Partition, ErrorCode: kerr.UnknownTopicOrPartition.Code})
							continue
						}
						val := b[1]
						if rp.Timestamp == -2 {
							val = b[0]
						}
						out.Partitions = append(out.Partitions, kmsg.ListOffsetsResponseTopicPartition{Partition: rp.Partition, Offset: val})
					}
					resp.Topics = append(resp.Topics, out)
				}
				return resp.AppendTo(nil), true
			case 10:
				resp := kmsg.NewPtrFindCoordinatorResponse()
				resp.Version, resp.NodeID, resp.Host, resp.Port = version, 1, "prune-wire", 9092
				return resp.AppendTo(nil), true
			case 16:
				mu.Lock()
				stats.listGroups++
				mu.Unlock()
				resp := kmsg.NewPtrListGroupsResponse()
				resp.Version = version
				resp.Groups = []kmsg.ListGroupsResponseGroup{{Group: "grp-1", ProtocolType: "consumer"}}
				return resp.AppendTo(nil), true
			case 15:
				mu.Lock()
				stats.describeGroups++
				mu.Unlock()
				meta := kmsg.NewConsumerMemberMetadata()
				meta.Topics = []string{"group-attached"}
				resp := kmsg.NewPtrDescribeGroupsResponse()
				resp.Version = version
				resp.Groups = []kmsg.DescribeGroupsResponseGroup{{Group: "grp-1", ProtocolType: "consumer", Members: []kmsg.DescribeGroupsResponseGroupMember{{MemberID: "m-1", ProtocolMetadata: meta.AppendTo(nil)}}}}
				return resp.AppendTo(nil), true
			case 20:
				req := kmsg.NewPtrDeleteTopicsRequest()
				req.SetVersion(version)
				if req.ReadFrom(payload) != nil {
					return nil, false
				}
				batch := append([]string(nil), req.TopicNames...)
				slices.Sort(batch)
				mu.Lock()
				stats.deleteTopics++
				stats.deletedNames = append(stats.deletedNames, batch...)
				for _, tp := range req.TopicNames {
					deleted[tp] = true
				}
				mu.Unlock()
				resp := kmsg.NewPtrDeleteTopicsResponse()
				resp.Version = version
				for _, tp := range req.TopicNames {
					name := tp
					resp.Topics = append(resp.Topics, kmsg.DeleteTopicsResponseTopic{Topic: &name})
				}
				return resp.AppendTo(nil), true
			default:
				return nil, false
			}
		})
		a := &admin{
			client: kadm.NewClient(client),
			conn:   &conn{maintenanceGate: make(chan struct{}, 1), consumers: map[*consumer]struct{}{{destinations: []string{"local-attached"}}: {}}},
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		results, err := a.Prune(ctx, names)
		if err != nil {
			t.Fatalf("Prune: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		return results, stats
	}

	t.Run("mixed batch", func(t *testing.T) {
		results, stats := runPrune(t, []string{"missing", "nonempty", "local-attached", "group-attached", "empty-a", "empty-b", "empty-a"})
		want := []driver.PruneResult{
			{Name: "missing", Reason: "destination does not exist"},
			{Name: "nonempty", Reason: "destination holds 5 records"},
			{Name: "local-attached", Reason: "consumer attached"},
			{Name: "group-attached", Reason: "consumer attached"},
			{Name: "empty-a", Deleted: true},
			{Name: "empty-b", Deleted: true},
			{Name: "empty-a", Reason: "destination does not exist"},
		}
		if !slices.Equal(results, want) {
			t.Fatalf("results = %#v, want %#v", results, want)
		}
		if stats.listOffsets != 2 || stats.listGroups != 1 || stats.describeGroups != 1 || stats.deleteTopics != 1 || !slices.Equal(stats.deletedNames, []string{"empty-a", "empty-b"}) {
			t.Fatalf("stats = %+v, want listOffsets=2 listGroups=1 describeGroups=1 deleteTopics=1 deleted=[empty-a empty-b]", stats)
		}
	})
	t.Run("no eligible candidates skips group and delete RPCs", func(t *testing.T) {
		results, stats := runPrune(t, []string{"missing", "nonempty", "local-attached"})
		if len(results) != 3 || results[0].Deleted || results[1].Deleted || results[2].Deleted {
			t.Fatalf("results = %#v, want all refused", results)
		}
		if stats.listOffsets != 2 || stats.listGroups != 0 || stats.describeGroups != 0 || stats.deleteTopics != 0 {
			t.Fatalf("stats = %+v, want listOffsets=2 and zero group/delete RPCs", stats)
		}
	})
}
