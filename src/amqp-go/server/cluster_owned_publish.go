package server

import (
	"context"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/stagetrace"
)

type clusterOwnedPublisher interface {
	SupportsOwnedPublishes() bool
	SubmitOwned(context.Context, string, *clusterproposal.Owned) ([]byte, error)
}

func (b *ClusterBroker) ownedPublisher() clusterOwnedPublisher {
	owned, ok := b.cluster.(clusterOwnedPublisher)
	if ok && owned.SupportsOwnedPublishes() {
		return owned
	}
	return nil
}

func (b *ClusterBroker) submitPublishRecord(ctx context.Context, target clusterTarget, record clusterqueue.PublishRecord, tag clusterqueue.PublishTag) (clusterqueue.QueueResponse, error) {
	if owned := b.ownedPublisher(); owned != nil {
		command, err := clusterqueue.EncodeOwnedTaggedPublishCommand(target.Queue, target.Incarnation, record, tag)
		if err != nil {
			return clusterqueue.QueueResponse{}, err
		}
		stagetrace.FromContext(ctx).Mark(stagetrace.Proposed)
		wire, err := owned.SubmitOwned(ctx, target.Queue, command)
		if err != nil {
			return clusterqueue.QueueResponse{}, err
		}
		return clusterqueue.DecodeResponse(wire)
	}
	command, err := clusterqueue.EncodeTaggedPublishCommand(target.Queue, target.Incarnation, record, tag)
	if err != nil {
		return clusterqueue.QueueResponse{}, err
	}
	stagetrace.FromContext(ctx).Mark(stagetrace.Proposed)
	return b.executeEncoded(ctx, target.Queue, command)
}

func (b *ClusterBroker) submitPublishBatch(ctx context.Context, target clusterTarget, records []clusterqueue.PublishRecord, tag clusterqueue.PublishTag) ([]byte, error) {
	if owned := b.ownedPublisher(); owned != nil {
		command, err := clusterqueue.EncodeOwnedTaggedPublishBatchRecords(target.Queue, target.Incarnation, records, tag)
		if err != nil {
			return nil, err
		}
		stagetrace.FromContext(ctx).Mark(stagetrace.Proposed)
		return owned.SubmitOwned(ctx, target.Queue, command)
	}
	command, err := clusterqueue.EncodeTaggedPublishBatchRecords(target.Queue, target.Incarnation, records, tag)
	if err != nil {
		return nil, err
	}
	stagetrace.FromContext(ctx).Mark(stagetrace.Proposed)
	return b.cluster.Submit(ctx, target.Queue, command)
}
