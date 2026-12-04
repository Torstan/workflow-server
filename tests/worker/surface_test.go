package worker_test

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	_ "workflowmvp/gen/workflow/worker" // Register all public worker protocol descriptors.
)

func TestLegacyStepRPCsAreAbsent(t *testing.T) {
	for _, name := range []protoreflect.FullName{"workflow.worker.Worker.Execute", "workflow.worker.Callback.Complete"} {
		if _, err := protoregistry.GlobalFiles.FindDescriptorByName(name); err != protoregistry.NotFound {
			t.Errorf("%s lookup returned %v, want not found", name, err)
		}
	}
}

func TestPullWorkerProtocol(t *testing.T) {
	for _, rpc := range []struct{ name, input, output protoreflect.FullName }{
		{"workflow.worker.WorkerScheduler.PullTask", "workflow.worker.PullTaskRequest", "workflow.worker.PullTaskResponse"},
		{"workflow.worker.WorkerScheduler.Heartbeat", "workflow.worker.HeartbeatRequest", "workflow.worker.HeartbeatResponse"},
		{"workflow.worker.WorkerScheduler.ReportResult", "workflow.worker.CompleteRequest", "google.protobuf.Empty"},
	} {
		d, err := protoregistry.GlobalFiles.FindDescriptorByName(rpc.name)
		if err != nil {
			t.Errorf("%s: %v", rpc.name, err)
			continue
		}
		m, ok := d.(protoreflect.MethodDescriptor)
		if !ok || m.IsStreamingClient() || m.IsStreamingServer() || m.Input().FullName() != rpc.input || m.Output().FullName() != rpc.output {
			t.Errorf("%s must be unary %s → %s", rpc.name, rpc.input, rpc.output)
		}
	}
	d, err := protoregistry.GlobalFiles.FindDescriptorByName("workflow.worker.CompleteRequest.instance_id")
	field, ok := d.(protoreflect.FieldDescriptor)
	if err != nil || !ok || field.Number() != 7 || field.Kind() != protoreflect.StringKind {
		t.Error("ReportResult needs instance_id in CompleteRequest field 7")
	}
}

func TestWorkflowNotificationRPC(t *testing.T) {
	const name = "workflow.worker.Callback.Report"
	desc, err := protoregistry.GlobalFiles.FindDescriptorByName(name)
	if err != nil {
		t.Fatal(err)
	}
	report, ok := desc.(protoreflect.MethodDescriptor)
	if !ok {
		t.Fatalf("%s resolves to %T, want an RPC method", name, desc)
	}
	if report.IsStreamingClient() || report.IsStreamingServer() {
		t.Errorf("%s must be unary", name)
	}
	if in, out := report.Input().FullName(), report.Output().FullName(); in != "google.protobuf.Any" || out != "google.protobuf.Any" {
		t.Errorf("%s takes %s and returns %s, want google.protobuf.Any for both", name, in, out)
	}
}

func TestCompletionResultFields(t *testing.T) {
	message, err := protoregistry.GlobalTypes.FindMessageByName("workflow.worker.CompleteRequest")
	if err != nil {
		t.Fatalf("workflow.worker.CompleteRequest: %v", err)
	}
	fields := message.Descriptor().Fields()
	for _, want := range []struct {
		name     protoreflect.Name
		number   protoreflect.FieldNumber
		kind     protoreflect.Kind
		typeName string
	}{
		{"workflow_id", 1, protoreflect.StringKind, ""},
		{"step_name", 2, protoreflect.StringKind, ""},
		{"execution_id", 3, protoreflect.StringKind, ""},
		{"status", 4, protoreflect.EnumKind, ".workflow.worker.CompletionStatus"},
		{"output", 5, protoreflect.MessageKind, ".google.protobuf.Any"},
		{"error_message", 6, protoreflect.StringKind, ""},
	} {
		field := fields.ByName(want.name)
		if field == nil {
			t.Errorf("CompleteRequest is missing %s", want.name)
			continue
		}
		typeName := protodesc.ToFieldDescriptorProto(field).GetTypeName()
		if field.Number() != want.number || field.Kind() != want.kind || typeName != want.typeName || field.Cardinality() != protoreflect.Optional {
			t.Errorf("CompleteRequest.%s = %d %s %s %q, want %d optional %s %q", want.name,
				field.Number(), field.Cardinality(), field.Kind(), typeName, want.number, want.kind, want.typeName)
		}
	}
	t.Run("decode all three identifiers together", func(t *testing.T) {
		wire := []byte{
			0x0a, 1, 'w', // workflow_id
			0x12, 1, 's', // step_name
			0x1a, 1, 'e', // execution_id
			0x20, 2, // FAILED
		}
		decoded := message.New()
		if err := proto.Unmarshal(wire, decoded.Interface()); err != nil {
			t.Fatal(err)
		}
		for name, want := range map[protoreflect.Name]string{"workflow_id": "w", "step_name": "s", "execution_id": "e"} {
			field := fields.ByName(name)
			if field == nil || decoded.Get(field).String() != want {
				t.Errorf("decoded CompleteRequest must retain %s = %q", name, want)
			}
		}
	})
}

func TestCompletionStatusValues(t *testing.T) {
	status, err := protoregistry.GlobalTypes.FindEnumByName("workflow.worker.CompletionStatus")
	if err != nil {
		t.Fatalf("workflow.worker.CompletionStatus: %v", err)
	}
	for name, number := range map[protoreflect.Name]protoreflect.EnumNumber{
		"COMPLETION_STATUS_UNSPECIFIED": 0,
		"COMPLETION_STATUS_SUCCEEDED":   1,
		"COMPLETION_STATUS_FAILED":      2,
	} {
		value := status.Descriptor().Values().ByName(name)
		if value == nil || value.Number() != number {
			t.Errorf("CompletionStatus must define %s = %d", name, number)
		}
	}
}

func TestAssignedTaskAndStepOutcomeFields(t *testing.T) {
	assigned, err := protoregistry.GlobalTypes.FindMessageByName("workflow.worker.AssignedTask")
	if err != nil {
		t.Fatalf("workflow.worker.AssignedTask: %v", err)
	}
	fields := assigned.Descriptor().Fields()
	if fields.ByName("input") != nil {
		t.Errorf("AssignedTask should no longer define legacy field input")
	}
	for _, want := range []struct {
		name     protoreflect.Name
		number   protoreflect.FieldNumber
		kind     protoreflect.Kind
		typeName string
	}{
		{"workflow_id", 1, protoreflect.StringKind, ""},
		{"step_name", 2, protoreflect.StringKind, ""},
		{"execution_id", 3, protoreflect.StringKind, ""},
		{"workflow_input", 4, protoreflect.MessageKind, ".google.protobuf.Any"},
		{"workflow_remaining_ms", 5, protoreflect.Int64Kind, ""},
	} {
		field := fields.ByName(want.name)
		if field == nil {
			t.Errorf("AssignedTask is missing %s", want.name)
			continue
		}
		typeName := protodesc.ToFieldDescriptorProto(field).GetTypeName()
		if field.Number() != want.number || field.Kind() != want.kind || typeName != want.typeName {
			t.Errorf("AssignedTask.%s = %d %s %q, want %d %s %q", want.name, field.Number(), field.Kind(), typeName, want.number, want.kind, want.typeName)
		}
	}
	deps := fields.ByName("dependencies")
	if deps == nil || deps.Number() != 6 || !deps.IsMap() ||
		deps.MapKey().Kind() != protoreflect.StringKind ||
		deps.MapValue().Kind() != protoreflect.MessageKind ||
		deps.MapValue().Message().FullName() != "workflow.worker.StepOutcome" {
		t.Errorf("AssignedTask.dependencies must be field 6 map<string, workflow.worker.StepOutcome>, got %v", deps)
	}

	outcome, err := protoregistry.GlobalTypes.FindMessageByName("workflow.worker.StepOutcome")
	if err != nil {
		t.Fatalf("workflow.worker.StepOutcome: %v", err)
	}
	outcomeFields := outcome.Descriptor().Fields()
	for _, want := range []struct {
		name     protoreflect.Name
		number   protoreflect.FieldNumber
		kind     protoreflect.Kind
		typeName string
	}{
		{"status", 1, protoreflect.EnumKind, ".workflow.worker.CompletionStatus"},
		{"output", 2, protoreflect.MessageKind, ".google.protobuf.Any"},
		{"error_message", 3, protoreflect.StringKind, ""},
	} {
		field := outcomeFields.ByName(want.name)
		if field == nil {
			t.Errorf("StepOutcome is missing %s", want.name)
			continue
		}
		typeName := protodesc.ToFieldDescriptorProto(field).GetTypeName()
		if field.Number() != want.number || field.Kind() != want.kind || typeName != want.typeName {
			t.Errorf("StepOutcome.%s = %d %s %q, want %d %s %q", want.name, field.Number(), field.Kind(), typeName, want.number, want.kind, want.typeName)
		}
	}
}
