// Package kafkastress runs the Kafka driver through its port against an in-process fake broker
// while members join, leave and crash, and checks at the broker that no record is lost.
//
// It is a module of its own so that users of the SDK do not inherit the fake broker.
package kafkastress
