package broker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

type fakeNetError struct{}

func (fakeNetError) Error() string   { return "dial tcp: connection refused" }
func (fakeNetError) Timeout() bool   { return false }
func (fakeNetError) Temporary() bool { return false }

var _ net.Error = fakeNetError{}

func TestClassifyAMQPErr(t *testing.T) {
	if got := classifyAMQPErr(nil); got != nil {
		t.Fatalf("classifyAMQPErr(nil) = %v, want nil", got)
	}

	unavailable := []error{
		amqp.ErrClosed,
		context.DeadlineExceeded,
		context.Canceled,
		fmt.Errorf("wait confirm: %w", context.DeadlineExceeded),
		fakeNetError{},
		&amqp.Error{Code: amqp.ConnectionForced, Reason: "forced", Server: true},
		&amqp.Error{Code: amqp.InternalError, Reason: "internal", Server: true},
		fmt.Errorf("wrapped: %w", &amqp.Error{Code: amqp.ConnectionForced, Reason: "forced", Server: true}),
	}
	for _, err := range unavailable {
		if got := classifyAMQPErr(err); !errors.Is(got, ErrUnavailable) {
			t.Errorf("classifyAMQPErr(%v) = %v, want ErrUnavailable", err, got)
		}
	}

	permanent := []error{
		errors.New("publish nacked by broker"),
		&amqp.Error{Code: amqp.AccessRefused, Reason: "access refused", Server: true},
		&amqp.Error{Code: amqp.NotFound, Reason: "not found", Server: true},
		&amqp.Error{Code: amqp.PreconditionFailed, Reason: "precondition failed", Server: true},
		&amqp.Error{Code: amqp.ResourceLocked, Reason: "locked", Server: true},
		fmt.Errorf("channel closed: %w", &amqp.Error{Code: amqp.NotFound, Reason: "not found", Server: true}),
	}
	for _, err := range permanent {
		got := classifyAMQPErr(err)
		if errors.Is(got, ErrUnavailable) {
			t.Errorf("classifyAMQPErr(%v) = %v, must not be ErrUnavailable", err, got)
		}
		if got == nil {
			t.Errorf("classifyAMQPErr(%v) = nil, want non-nil error", err)
		}
	}
}

func TestClassifyAMQPErrPreservesChannelError(t *testing.T) {
	original := &amqp.Error{Code: amqp.NotFound, Reason: "NOT_FOUND - no exchange", Server: true}
	got := classifyAMQPErr(fmt.Errorf("publish: %w", original))
	var amqpErr *amqp.Error
	if !errors.As(got, &amqpErr) || amqpErr.Code != amqp.NotFound {
		t.Fatalf("channel error was not preserved: %v", got)
	}
	if errors.Is(got, context.Canceled) {
		t.Fatalf("unexpected context classification: %v", got)
	}
}
