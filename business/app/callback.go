package app

type CallbackKind string

const (
	CallbackHTTP CallbackKind = "HTTP"
	CallbackGRPC CallbackKind = "GRPC"
)

// CallbackSpec configures final-workflow notifications.
type CallbackSpec struct {
	Kind     CallbackKind
	Target   string
	Method   string
	Insecure bool
}
