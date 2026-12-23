package measurementv1

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type fakeAggregationServer struct {
	UnimplementedMeasurementServiceServer
	received []*WindowReport
}

func (s *fakeAggregationServer) ReportWindow(_ context.Context, req *WindowReport) (*WindowAck, error) {
	s.received = append(s.received, proto.Clone(req).(*WindowReport))
	return &WindowAck{Accepted: true}, nil
}

func TestWindowReportWireFormatAndGRPCRoundTrip(t *testing.T) {
	report := &WindowReport{
		WindowId:          "win-123",
		Node:              "h100-node-1",
		ModelName:         "qwen25-7b",
		EnergyJoules:      1234.5,
		OutputTokens:      4200,
		PowerWatts:        411.5,
		Stable:            true,
		Cv:                0.012,
		EnergyProvider:    "dcgm",
		InferenceProvider: "vllm",
		TimestampUnixMs:   1760000000000,
	}

	raw, err := proto.Marshal(report)
	if err != nil {
		t.Fatalf("marshal WindowReport: %v", err)
	}
	seenFields := map[protowire.Number]bool{}
	for b := raw; len(b) > 0; {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			t.Fatalf("invalid wire tag")
		}
		b = b[n:]
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			t.Fatalf("invalid wire value for field %d", num)
		}
		b = b[m:]
		seenFields[num] = true
	}
	for num := protowire.Number(1); num <= 11; num++ {
		if !seenFields[num] {
			t.Fatalf("expected wire field %d to be encoded", num)
		}
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	srv := grpc.NewServer()
	fake := &fakeAggregationServer{}
	RegisterMeasurementServiceServer(srv, fake)
	go srv.Serve(lis)
	defer srv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc client: %v", err)
	}
	defer conn.Close()

	client := NewMeasurementServiceClient(conn)
	ack, err := client.ReportWindow(context.Background(), report)
	if err != nil {
		t.Fatalf("ReportWindow RPC: %v", err)
	}
	if !ack.Accepted {
		t.Fatalf("expected ack.Accepted=true")
	}
	if len(fake.received) != 1 || !proto.Equal(fake.received[0], report) {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", fake.received, report)
	}
}
