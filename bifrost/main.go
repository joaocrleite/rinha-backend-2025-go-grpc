package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/protobuf/types/known/emptypb"
	pb "joaocrleite.com/rinha-2025/api"
)

type PaymentJSON struct {
	CorrelationID string  `json:"correlationId"`
	Amount        float64 `json:"amount"`
}

func toCents(v float64) int64 {
	return int64(math.Round(v*100.0 + 1e-9))
}

type app struct {
	client pb.PaymentsClient
	queue  chan *pb.ProcessPaymentRequest
}

type summaryJSON struct {
	TotalRequests int64   `json:"totalRequests"`
	TotalAmount   float64 `json:"totalAmount"`
}

type summaryRespJSON struct {
	Default  summaryJSON `json:"default"`
	Fallback summaryJSON `json:"fallback"`
}

func newApp(client pb.PaymentsClient) *app {
	a := &app{
		client: client,
		queue:  make(chan *pb.ProcessPaymentRequest, 4096),
	}

	for i := 0; i < 4; i++ {
		go func() {
			for req := range a.queue {
				ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
				_, _ = a.client.ProcessPayment(ctx, req)
				cancel()
			}
		}()
	}

	return a
}

var Count = 0

func main() {

	log.SetOutput(os.Stderr)

	// TODO: use NewClient, Dial deprecated
	conn, err := grpc.Dial(
		"heimdall:50051",
		grpc.WithInsecure(),
		grpc.WithBlock(),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(16<<20), grpc.MaxCallSendMsgSize(16<<20),
		),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                30 * time.Second,
			Timeout:             5 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	if err != nil {
		log.Fatal("dial:", err)
	}
	defer conn.Close()

	app := newApp(pb.NewPaymentsClient(conn))

	mux := http.NewServeMux()
	mux.HandleFunc("/payments", func(w http.ResponseWriter, r *http.Request) {
		Count++
		fmt.Printf("Count=%d\n", Count)

		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"accepted"}`))

		var p PaymentJSON
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			return
		}
		if p.CorrelationID == "" {
			return
		}

		requestedAt := time.Now().UTC().UnixMilli()

		proto := &pb.ProcessPaymentRequest{
			CorrelationId: p.CorrelationID,
			AmountCents:   toCents(p.Amount),
			RequestedAt:   requestedAt,
		}

		app.queue <- proto
	})

	mux.HandleFunc("/payments-summary", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		fromStr := r.URL.Query().Get("from")
		toStr := r.URL.Query().Get("to")

		fromTime, err := time.Parse(time.RFC3339Nano, fromStr)
		if err != nil {
			http.Error(w, "invalid from", http.StatusBadRequest)
			return
		}

		toTime, err := time.Parse(time.RFC3339Nano, toStr)
		if err != nil {
			http.Error(w, "invalid to", http.StatusBadRequest)
			return
		}

		fromMs := fromTime.UTC().UnixMilli()
		toMs := toTime.UTC().UnixMilli()

		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		resp, err := app.client.GetSummary(ctx, &pb.GetSummaryRequest{
			FromMillis: fromMs,
			ToMillis:   toMs,
		})
		if err != nil {
			http.Error(w, "upstream unavailable", http.StatusBadGateway)
			return
		}

		out := summaryRespJSON{
			Default: summaryJSON{
				TotalRequests: resp.GetDefault().GetTotalRequests(),
				TotalAmount:   float64(resp.GetDefault().GetTotalAmountCents()) / 100.0,
			},
			Fallback: summaryJSON{
				TotalRequests: resp.GetFallback().GetTotalRequests(),
				TotalAmount:   float64(resp.GetFallback().GetTotalAmountCents()) / 100.0,
			},
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(out)
	})

	mux.HandleFunc("/purge-payments", func(w http.ResponseWriter, r *http.Request) {
		Count = 0
		fmt.Printf("Count=%d\n", Count)
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if _, err := app.client.PurgePayments(ctx, &emptypb.Empty{}); err != nil {
			http.Error(w, "upstream unavailable", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"purged"}`))
	})

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok"}`))
	})

	srv := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 2 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Println("Ingress HTTP on :8080")
	log.Fatal(srv.ListenAndServe())
}
