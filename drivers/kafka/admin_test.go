package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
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

func TestClassifyAdminErrorKinds(t *testing.T) {
	for want, causes := range map[driver.Kind][]error{
		driver.KindNotFound: {kerr.UnknownTopicOrPartition, kerr.UnknownTopicID},
		driver.KindFatal: {
			kerr.InvalidTopicException, kerr.InvalidPartitions, kerr.InvalidReplicationFactor,
			kerr.InvalidConfig, kerr.TopicDeletionDisabled,
		},
		driver.KindTransient: {kerr.LeaderNotAvailable},
	} {
		for _, cause := range causes {
			err := classifyAdminError("test", fmt.Errorf("list offsets: %w", cause))
			requireKind(t, want, err)
			require.ErrorIs(t, err, cause)
			require.Equal(t, want == driver.KindNotFound, errors.Is(err, driver.ErrDestinationMissing), "%v", cause)
		}
	}
}

func TestAdminPurgeAndPruneWithNilConnDoNotPanic(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := (&admin{}).Purge(ctx, "orders")
	require.ErrorIs(t, err, context.Canceled)
	_, err = (&admin{}).Prune(ctx, []string{"orders"})
	require.ErrorIs(t, err, context.Canceled)
}

func TestMaintenanceWaitsForTheRunningOneWithinItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{}, 1)
		gate <- struct{}{}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		within(t, time.Second, func() {
			_, err := (&admin{conn: &conn{maintenanceGate: gate}}).Purge(ctx, "orders")
			require.ErrorIs(t, err, context.DeadlineExceeded)
			requireKind(t, driver.KindTransient, err)
		})
	})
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
				var names []string
				for _, topic := range req.Topics {
					names = append(names, *topic.Topic)
				}
				if len(names) == 0 {
					names = slices.Collect(maps.Keys(offsets))
				}
				for _, name := range names {
					topic := kmsg.MetadataResponseTopic{Topic: &name}
					if _, ok := offsets[name]; ok && !deleted[name] {
						topic.Partitions = []kmsg.MetadataResponseTopicPartition{{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}}}
					} else {
						topic.ErrorCode = kerr.UnknownTopicOrPartition.Code
					}
					resp.Topics = append(resp.Topics, topic)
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
					resp.Topics = append(resp.Topics, kmsg.DeleteTopicsResponseTopic{Topic: &tp})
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
		require.NoError(t, err)
		mu.Lock()
		defer mu.Unlock()
		return results, stats
	}

	missing := driver.PruneResult{Name: "missing", Reason: "destination does not exist"}
	nonempty := driver.PruneResult{Name: "nonempty", Reason: "destination holds 5 records"}
	attached := driver.PruneResult{Name: "local-attached", Reason: "consumer attached"}
	t.Run("mixed batch", func(t *testing.T) {
		results, stats := runPrune(t, []string{"missing", "nonempty", "local-attached", "group-attached", "empty-a", "empty-b", "empty-a"})
		require.Equal(t, []driver.PruneResult{
			missing, nonempty, attached,
			{Name: "group-attached", Reason: "consumer attached"},
			{Name: "empty-a", Deleted: true},
			{Name: "empty-b", Deleted: true},
			{Name: "empty-a", Reason: "destination does not exist"},
		}, results)
		require.Equal(t, counts{listOffsets: 2, listGroups: 1, describeGroups: 1, deleteTopics: 1, deletedNames: []string{"empty-a", "empty-b"}}, stats)
	})
	t.Run("no eligible candidates skips group and delete RPCs", func(t *testing.T) {
		results, stats := runPrune(t, []string{"missing", "nonempty", "local-attached"})
		require.Equal(t, []driver.PruneResult{missing, nonempty, attached}, results)
		require.Equal(t, counts{listOffsets: 2}, stats)
	})
}
