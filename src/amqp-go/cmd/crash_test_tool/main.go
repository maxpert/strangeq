package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	//nolint:gosec // Default local test broker URL for crash recovery testing.
	defaultAMQPURL = "amqp://guest:guest@localhost:5672/"
	messagePrefix  = "crash test message "
	confirmTimeout = 30 * time.Second
	consumeTimeout = 10 * time.Second
	drainTimeout   = 250 * time.Millisecond
)

func main() {
	publishCmd := flag.NewFlagSet("publish", flag.ExitOnError)
	publishCount := publishCmd.Int("count", 1000, "number of messages to publish")
	publishQueue := publishCmd.String("queue", "crash_test_queue", "queue name")
	publishURL := publishCmd.String("url", defaultAMQPURL, "AMQP URL of the broker")

	verifyCmd := flag.NewFlagSet("verify", flag.ExitOnError)
	verifyCount := verifyCmd.Int("count", 1000, "expected number of messages")
	verifyQueue := verifyCmd.String("queue", "crash_test_queue", "queue name")
	verifyURL := verifyCmd.String("url", defaultAMQPURL, "AMQP URL of the broker")

	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "publish":
		if err := publishCmd.Parse(os.Args[2:]); err != nil {
			os.Exit(2)
		}
		if err := publishMessages(*publishURL, *publishCount, *publishQueue); err != nil {
			log.Fatalf("Publish failed: %v", err)
		}
	case "verify":
		if err := verifyCmd.Parse(os.Args[2:]); err != nil {
			os.Exit(2)
		}
		if err := verifyRecovery(*verifyURL, *verifyCount, *verifyQueue); err != nil {
			log.Fatalf("Verify failed: %v", err)
		}
	default:
		fmt.Println("Unknown command:", os.Args[1])
		fmt.Println("Use 'publish' or 'verify'")
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println("Usage: crash_test_tool [publish|verify] [options]")
	fmt.Println("\nPublish messages:")
	fmt.Println("  crash_test_tool publish --count 1000 --queue test_queue [--url amqp://guest:guest@127.0.0.1:5672/]")
	fmt.Println("\nVerify recovery:")
	fmt.Println("  crash_test_tool verify --count 1000 --queue test_queue [--url amqp://guest:guest@127.0.0.1:5672/]")
}

func publishMessages(amqpURL string, count int, queueName string) error {
	if count < 0 {
		return fmt.Errorf("count must be >= 0, got %d", count)
	}

	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}
	defer func() { _ = conn.Close() }()

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("failed to open channel: %w", err)
	}
	defer func() { _ = ch.Close() }()

	if err := ch.Confirm(false); err != nil {
		return fmt.Errorf("failed to enable publisher confirms: %w", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1024))
	fmt.Println("Publisher confirms enabled; awaiting broker confirmation for all messages")

	_, err = ch.QueueDeclare(
		queueName, // name
		true,      // durable
		false,     // delete when unused
		false,     // exclusive
		false,     // no-wait
		nil,       // arguments
	)
	if err != nil {
		return fmt.Errorf("failed to declare queue: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	confirmErrCh := make(chan error, 1)
	go func() {
		confirmErrCh <- awaitConfirms(ctx, confirms, count)
	}()

	start := time.Now()
	for i := 1; i <= count; i++ {
		body := fmt.Sprintf("%s%d", messagePrefix, i)
		err = ch.PublishWithContext(
			ctx,
			"",        // exchange
			queueName, // routing key
			false,     // mandatory
			false,     // immediate
			amqp.Publishing{
				DeliveryMode: amqp.Persistent,
				ContentType:  "text/plain",
				Body:         []byte(body),
			},
		)
		if err != nil {
			return fmt.Errorf("failed to publish message %d: %w", i, err)
		}

		if i%1000 == 0 || i == count {
			elapsed := time.Since(start)
			rate := float64(i) / maxFloat(elapsed.Seconds(), 1e-9)
			fmt.Printf("\rPublishing %d/%d messages (%.0f msg/s)...", i, count, rate)
		}
	}
	if count > 0 {
		fmt.Println()
	}

	if err := <-confirmErrCh; err != nil {
		return err
	}

	elapsed := time.Since(start)
	rate := float64(count) / maxFloat(elapsed.Seconds(), 1e-9)
	fmt.Printf("OK: published and confirmed %d durable messages in %v (%.0f msg/s)\n", count, elapsed, rate)

	return nil
}

func awaitConfirms(ctx context.Context, confirms <-chan amqp.Confirmation, expected int) error {
	timer := time.NewTimer(confirmTimeout)
	defer timer.Stop()

	for confirmed := 0; confirmed < expected; confirmed++ {
		resetTimer(timer, confirmTimeout)

		select {
		case c, ok := <-confirms:
			if !ok {
				return fmt.Errorf("confirm channel closed after %d/%d confirmations", confirmed, expected)
			}
			if !c.Ack {
				return fmt.Errorf("broker nacked message (delivery tag %d)", c.DeliveryTag)
			}
		case <-timer.C:
			return fmt.Errorf("timed out waiting for publisher confirm (%d/%d confirmed)", confirmed, expected)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func verifyRecovery(amqpURL string, expectedCount int, queueName string) error {
	if expectedCount < 0 {
		return fmt.Errorf("expected count must be >= 0, got %d", expectedCount)
	}

	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}
	defer func() { _ = conn.Close() }()

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("failed to open channel: %w", err)
	}
	defer func() { _ = ch.Close() }()

	_, err = ch.QueueDeclare(
		queueName, // name
		true,      // durable
		false,     // delete when unused
		false,     // exclusive
		false,     // no-wait
		nil,       // arguments
	)
	if err != nil {
		return fmt.Errorf("failed to declare queue: %w", err)
	}

	fmt.Printf("Checking recovery by consuming all %d expected messages...\n", expectedCount)

	msgs, err := ch.Consume(
		queueName, // queue
		"",        // consumer
		false,     // auto-ack
		false,     // exclusive
		false,     // no-local
		false,     // no-wait
		nil,       // args
	)
	if err != nil {
		return fmt.Errorf("failed to start consuming: %w", err)
	}

	start := time.Now()
	stats, err := consumeAndVerify(msgs, expectedCount)
	if err != nil {
		return err
	}

	missing, missingSamples := stats.collectMissing(expectedCount)
	elapsed := time.Since(start)
	fmt.Printf("Verified summary: consumed=%d unique=%d expected=%d missing=%d duplicates=%d corrupted=%d in %v\n",
		stats.consumed, stats.unique, expectedCount, missing, stats.duplicates, stats.corrupted, elapsed)

	if missing > 0 || stats.duplicates > 0 || stats.corrupted > 0 || stats.consumed != expectedCount {
		return fmt.Errorf(
			"recovery verification mismatch: consumed=%d expected=%d missing=%d (samples=%v) duplicates=%d (samples=%v) corrupted=%d (samples=%v)",
			stats.consumed, expectedCount, missing, missingSamples, stats.duplicates, stats.duplicateIDs, stats.corrupted, stats.corruptedSamples,
		)
	}

	fmt.Printf("OK: recovery successful: all %d messages verified and acknowledged\n", expectedCount)
	return nil
}

type recoveryStats struct {
	seen             []int
	duplicateIDs     []int
	corruptedSamples []string
	consumed         int
	unique           int
	duplicates       int
	corrupted        int
}

func newRecoveryStats(expectedCount int) *recoveryStats {
	return &recoveryStats{
		seen: make([]int, expectedCount+1),
	}
}

func (s *recoveryStats) record(body string, expectedCount int) {
	s.consumed++
	id, valid := parseMessageID(body, expectedCount)
	if !valid {
		s.corrupted++
		if len(s.corruptedSamples) < 5 {
			s.corruptedSamples = append(s.corruptedSamples, fmt.Sprintf("%q", body))
		}
		return
	}

	s.seen[id]++
	if s.seen[id] == 1 {
		s.unique++
		return
	}

	s.duplicates++
	if len(s.duplicateIDs) < 5 {
		s.duplicateIDs = append(s.duplicateIDs, id)
	}
}

func (s *recoveryStats) collectMissing(expectedCount int) (missing int, samples []int) {
	for id := 1; id <= expectedCount; id++ {
		if s.seen[id] == 0 {
			missing++
			if len(samples) < 10 {
				samples = append(samples, id)
			}
		}
	}
	return missing, samples
}

func consumeAndVerify(msgs <-chan amqp.Delivery, expectedCount int) (*recoveryStats, error) {
	stats := newRecoveryStats(expectedCount)
	progressStep := 1000
	if expectedCount <= 100 {
		progressStep = 10
	}

	timer := time.NewTimer(consumeTimeout)
	defer timer.Stop()

	for {
		wait := consumeTimeout
		if stats.unique >= expectedCount {
			wait = drainTimeout
		}
		resetTimer(timer, wait)

		select {
		case msg, ok := <-msgs:
			if !ok {
				if stats.unique < expectedCount {
					return nil, fmt.Errorf("channel closed after %d/%d unique messages (%d total consumed)", stats.unique, expectedCount, stats.consumed)
				}
				if stats.consumed > 0 {
					fmt.Println()
				}
				return stats, nil
			}

			stats.record(string(msg.Body), expectedCount)
			if err := msg.Ack(false); err != nil {
				return nil, fmt.Errorf("failed to ack message %d: %w", stats.consumed, err)
			}

			if stats.consumed%progressStep == 0 || (stats.unique == expectedCount && stats.consumed == expectedCount) {
				fmt.Printf("\rVerified %d/%d unique messages (%d consumed)...", stats.unique, expectedCount, stats.consumed)
			}

		case <-timer.C:
			if stats.consumed > 0 {
				fmt.Println()
			}
			return stats, nil
		}
	}
}

func resetTimer(timer *time.Timer, d time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(d)
}

func parseMessageID(body string, expectedCount int) (int, bool) {
	if !strings.HasPrefix(body, messagePrefix) {
		return 0, false
	}
	rawID := strings.TrimPrefix(body, messagePrefix)
	id, err := strconv.Atoi(rawID)
	if err != nil || id < 1 || id > expectedCount {
		return 0, false
	}
	if body != fmt.Sprintf("%s%d", messagePrefix, id) {
		return 0, false
	}
	return id, true
}

func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
