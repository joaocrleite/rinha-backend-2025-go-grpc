package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/protobuf/types/known/emptypb"
	pb "joaocrleite.com/rinha-2025/api"
)

type PaymentProvider int8

const (
	PaymentProviderNone     PaymentProvider = 0
	PaymentProviderDefault  PaymentProvider = 1
	PaymentProviderFallBack PaymentProvider = 2
)

type payment struct {
	corrID   string
	cents    int64
	whenMS   int64
	provider PaymentProvider
}

type store struct {
	mu  sync.RWMutex
	mem []payment
}

func (s *store) add(p payment) {
	s.mu.Lock()
	s.mem = append(s.mem, p)
	s.mu.Unlock()
}

func (s *store) purge() {
	s.mu.Lock()
	s.mem = s.mem[:0]
	s.mu.Unlock()
}

func (s *store) summary(fromMS, toMS int64) (dc int64, ds int64, fc int64, fs int64) {

	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, p := range s.mem {
		if p.whenMS >= fromMS && p.whenMS < toMS {
			if p.provider == PaymentProviderFallBack {
				fc++
				fs += p.cents
			} else {
				dc++
				ds += p.cents
			}
		}
	}
	return
}

type queuedReq struct {
	req *pb.ProcessPaymentRequest
	t   time.Time
}

type server struct {
	pb.UnimplementedPaymentsServer
	httpClient *http.Client
	st         *store

	mu              sync.Mutex
	defaultHealthy  bool
	fallbackHealthy bool

	inCh    chan *pb.ProcessPaymentRequest
	pending []queuedReq // kept when no provider healthy
	workers int
	quit    chan struct{}
}

func (s *server) healthLoop() {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()

	s.probeAndSet()

	for {
		select {
		case <-t.C:
			prevDefault, prevFallback := s.getHealth()
			s.probeAndSet()
			nowDefault, nowFallback := s.getHealth()

			if (!prevDefault && !prevFallback) && (nowDefault || nowFallback) {
				s.flushPending()
			}
		case <-s.quit:
			return
		}
	}
}

func (s *server) probeAndSet() {
	defaultURL := "http://payment-processor-default:8080/payments/service-health"
	fallbackURL := "http://payment-processor-fallback:8080/payments/service-health"

	defOK, defMs := s.httpHealthy(defaultURL)
	fbkOK, fbkMs := s.httpHealthy(fallbackURL)

	if defOK && fbkOK && defMs > fbkMs*10 {
		s.setHealth(false, true)
	}

	s.setHealth(defOK, fbkOK)
}
func (s *server) httpHealthy(url string) (bool, int) {
	req, _ := http.NewRequest("GET", url, nil)
	req = req.WithContext(context.Background())

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return false, 0
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false, 0
	}

	var body struct {
		Failing         bool `json:"failing"`
		MinResponseTime int  `json:"minResponseTime"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return false, 0
	}

	return !body.Failing, body.MinResponseTime
}

func (s *server) setHealth(defOK, fbkOK bool) {
	s.mu.Lock()
	s.defaultHealthy = defOK
	s.fallbackHealthy = fbkOK
	s.mu.Unlock()
}
func (s *server) getHealth() (defOK, fbkOK bool) {
	s.mu.Lock()
	defOK = s.defaultHealthy
	fbkOK = s.fallbackHealthy
	s.mu.Unlock()
	return
}

func (s *server) addPending(p *pb.ProcessPaymentRequest) {
	s.mu.Lock()
	s.pending = append(s.pending, queuedReq{req: p, t: time.Now()})
	s.mu.Unlock()
}

func (s *server) flushPending() {
	s.mu.Lock()
	if len(s.pending) == 0 {
		s.mu.Unlock()
		return
	}
	buf := s.pending
	s.pending = s.pending[:0]
	s.mu.Unlock()

	for _, it := range buf {
		select {
		case s.inCh <- it.req:
		default:
			s.addPending(it.req)
		}
	}
}

func (s *server) senderWorker() {
	for req := range s.inCh {
		defOK, fbkOK := s.getHealth()

		var provider PaymentProvider
		var url string

		switch {
		case defOK:
			provider = PaymentProviderDefault
			url = "http://payment-processor-default:8080/payments"
		case fbkOK:
			provider = PaymentProviderFallBack
			url = "http://payment-processor-fallback:8080/payments"
		default:

			s.addPending(req)
			continue
		}

		if s.trySend(url, provider, req) {
			s.st.add(payment{
				corrID:   req.GetCorrelationId(),
				cents:    req.GetAmountCents(),
				whenMS:   req.GetRequestedAt(),
				provider: provider,
			})
			continue
		}

		if provider == PaymentProviderDefault && fbkOK {
			if s.trySend("http://payment-processor-fallback:8080/payments", PaymentProviderFallBack, req) {
				s.st.add(payment{
					corrID:   req.GetCorrelationId(),
					cents:    req.GetAmountCents(),
					whenMS:   req.GetRequestedAt(),
					provider: PaymentProviderFallBack,
				})
				continue
			}
		}

		s.addPending(req)
	}
}

func (s *server) trySend(url string, provider PaymentProvider, p *pb.ProcessPaymentRequest) bool {
	body, _ := json.Marshal(struct {
		CorrelationID string  `json:"correlationId"`
		Amount        float64 `json:"amount"`
		RequestedAt   string  `json:"requestedAt"`
		Provider      string  `json:"provider"`
	}{
		CorrelationID: p.GetCorrelationId(),
		Amount:        float64(p.GetAmountCents()) / 100.0,
		RequestedAt:   time.UnixMilli(p.GetRequestedAt()).UTC().Format(time.RFC3339Nano),
		Provider:      providerString(provider),
	})

	req, _ := http.NewRequest("POST", url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	for i := 0; i < 2; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
		resp, err := s.httpClient.Do(req.WithContext(ctx))
		cancel()

		if err == nil && resp != nil && resp.StatusCode >= 200 && resp.StatusCode < 500 {
			if resp.Body != nil {
				_ = resp.Body.Close()
			}
			return resp.StatusCode < 300 // 2xx sucesso
		}
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		time.Sleep(150 * time.Millisecond)
	}
	return false
}

func providerString(p PaymentProvider) string {
	switch p {
	case PaymentProviderDefault:
		return "default"
	case PaymentProviderFallBack:
		return "fallback"
	default:
		return "none"
	}
}

func newServer() *server {
	s := &server{
		httpClient: &http.Client{
			Timeout: 3 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        512,
				MaxIdleConnsPerHost: 128,
				IdleConnTimeout:     90 * time.Second,
				ForceAttemptHTTP2:   true,
			},
		},
		st:      &store{},
		inCh:    make(chan *pb.ProcessPaymentRequest, 10000),
		pending: make([]queuedReq, 0, 10000),
		workers: 4,
		quit:    make(chan struct{}),
	}

	for i := 0; i < s.workers; i++ {
		go s.senderWorker()
	}
	go s.healthLoop()
	return s
}

func (s *server) ProcessPayment(ctx context.Context, p *pb.ProcessPaymentRequest) (*pb.Ack, error) {
	select {
	case s.inCh <- p:
	default:
		go func() {
			timer := time.NewTimer(10 * time.Millisecond)
			select {
			case s.inCh <- p:
			case <-timer.C:
				s.addPending(p)
			}
			timer.Stop()
		}()
	}

	return &pb.Ack{Status: "queued"}, nil
}

func (s *server) GetSummary(ctx context.Context, in *pb.GetSummaryRequest) (*pb.SummaryResponse, error) {
	dc, ds, fc, fs := s.st.summary(in.GetFromMillis(), in.GetToMillis())
	return &pb.SummaryResponse{
		Default: &pb.Summary{
			TotalRequests:    dc,
			TotalAmountCents: ds,
		},
		Fallback: &pb.Summary{
			TotalRequests:    fc,
			TotalAmountCents: fs,
		},
	}, nil
}

func (s *server) PurgePayments(ctx context.Context, _ *emptypb.Empty) (*pb.Ack, error) {
	s.st.purge()
	return &pb.Ack{Status: "ok"}, nil
}

type byteReader struct{ b []byte }

func (r *byteReader) Read(p []byte) (int, error) {
	if len(r.b) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.b)
	r.b = r.b[n:]
	return n, nil
}

func main() {

	log.SetOutput(os.Stderr)

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatal(err)
	}

	grpcServer := grpc.NewServer(
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    time.Minute,
			Timeout: 10 * time.Second,
		}),
		grpc.MaxRecvMsgSize(16<<20), grpc.MaxSendMsgSize(16<<20),
		grpc.MaxConcurrentStreams(2048),
	)

	pb.RegisterPaymentsServer(grpcServer, newServer())
	log.Println("Processor gRPC server on :50051")
	log.Fatal(grpcServer.Serve(lis))
}
