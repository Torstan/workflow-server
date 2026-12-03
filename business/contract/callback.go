// Package contract defines configuration for final workflow notifications.
package contract

type CallbackKind string

const (
	CallbackHTTP CallbackKind = "HTTP"
	CallbackGRPC CallbackKind = "GRPC"
)

type CallbackSpec struct {
	Kind     CallbackKind
	Target   string
	Method   string
	Insecure bool
}
