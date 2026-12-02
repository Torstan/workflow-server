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
type Submission struct {
	RequestID, WorkflowID string
	Callback              CallbackSpec
}
