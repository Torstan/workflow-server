package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	demopb "workflowmvp/gen/demo"
)

type result struct {
	workflowID string
	status     string
	output     *demopb.FormatOutput
	err        error
}

func main() {
	backend := flag.String("backend", "http://127.0.0.1:8080", "business API URL")
	listen := flag.String("listen", "127.0.0.1:0", "result receiver listen address")
	callbackURL := flag.String("callback-url", "", "receiver URL reachable from the backend; default uses listen address")
	text := flag.String("text", "hello", "EnrichInput.text")
	suffix := flag.String("suffix", "-async", "EnrichInput.suffix")
	timeout := flag.Duration("timeout", 75*time.Second, "submission and result deadline")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	if err := run(ctx, *backend, *listen, *callbackURL, &demopb.EnrichInput{Text: *text, Suffix: *suffix}); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, backend, listen, callbackURL string, input *demopb.EnrichInput) error {
	lis, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	results := make(chan result, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /result", func(w http.ResponseWriter, r *http.Request) {
		got := result{workflowID: r.Header.Get("X-Workflow-ID"), status: r.Header.Get("X-Workflow-Status"), output: new(demopb.FormatOutput)}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
		envelope := new(anypb.Any)
		if err == nil {
			err = proto.Unmarshal(body, envelope)
		}
		if err != nil || got.workflowID == "" || got.status == "" {
			http.Error(w, "invalid result envelope or workflow metadata", http.StatusBadRequest)
			return
		}
		if got.status != "SUCCEEDED" {
			got.err = fmt.Errorf("workflow %s finished with %s (result type %s)", got.workflowID, got.status, envelope.TypeUrl)
		} else if err := envelope.UnmarshalTo(got.output); err != nil {
			http.Error(w, "expected demo.FormatOutput", http.StatusBadRequest)
			return
		}
		select {
		case results <- got:
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "receiver busy", http.StatusServiceUnavailable)
		}
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 5 * time.Second}
	served := make(chan error, 1)
	go func() { defer close(served); served <- server.Serve(lis) }()
	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
		}
		<-served
	}()
	if callbackURL == "" {
		callbackURL = "http://" + lis.Addr().String() + "/result"
	}
	payload, err := proto.Marshal(input)
	if err != nil {
		return err
	}
	q := struct {
		RequestID   string `json:"request_id"`
		Type        string `json:"type"`
		TypeURL     string `json:"type_url"`
		Payload     []byte `json:"payload"`
		CallbackURL string `json:"callback_url"`
	}{RequestID: fmt.Sprintf("async-demo-%d", time.Now().UnixNano()), Type: "demo.async", TypeURL: "type.googleapis.com/demo.EnrichInput", Payload: payload, CallbackURL: callbackURL}
	body, err := json.Marshal(q)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(backend, "/")+"/v1/submit", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("submit status=%d body=%q", resp.StatusCode, b)
	}
	var accepted struct{ WorkflowID, Status string }
	if err := json.NewDecoder(resp.Body).Decode(&accepted); err != nil {
		return err
	}
	if accepted.WorkflowID == "" || accepted.Status != "SUBMITTED" {
		return fmt.Errorf("invalid submission response: %+v", accepted)
	}
	fmt.Printf("SUBMITTED workflow=%s callback=%s\n", accepted.WorkflowID, callbackURL)
	for {
		select {
		case err := <-served:
			return fmt.Errorf("result receiver: %w", err)
		case <-ctx.Done():
			return fmt.Errorf("waiting for workflow %s result: %w", accepted.WorkflowID, ctx.Err())
		case got := <-results:
			if got.workflowID != accepted.WorkflowID {
				continue
			}
			if got.err != nil {
				return got.err
			}
			fmt.Printf("RESULT workflow=%s status=%s type=demo.FormatOutput text=%q\n", got.workflowID, got.status, got.output.GetText())
			return nil
		}
	}
}
