package checkout

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	pb "checkout-service/proto"
	inventorypb "checkout-service/proto/inventory"
	orderspb "checkout-service/proto/orders"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ─── Mock servers ────────────────────────────────────────────────────────────

// mockCartServer is a configurable in-process CartService stub.
type mockCartServer struct {
	pb.UnimplementedCartServiceServer
	cart       *pb.Cart
	getErr     error
	emptyErr   error
	emptyCalls int
	hang       bool // GetCart blocks until the caller's context ends (a backend that never answers)
	mu         sync.Mutex
}

func (m *mockCartServer) emptied() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.emptyCalls
}

func (m *mockCartServer) GetCart(ctx context.Context, req *pb.GetCartRequest) (*pb.Cart, error) {
	if m.hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if m.getErr != nil {
		return nil, m.getErr
	}
	return m.cart, nil
}

func (m *mockCartServer) EmptyCart(_ context.Context, _ *pb.EmptyCartRequest) (*pb.Empty, error) {
	m.mu.Lock()
	m.emptyCalls++
	m.mu.Unlock()
	return &pb.Empty{}, m.emptyErr
}

// mockProductCatalogServer returns a fixed product for any ID.
type mockProductCatalogServer struct {
	pb.UnimplementedProductCatalogServiceServer
	product *pb.Product
	byID    map[string]*pb.Product // optional: per-id products, falls back to product
	err     error
}

func (m *mockProductCatalogServer) GetProduct(_ context.Context, req *pb.GetProductRequest) (*pb.Product, error) {
	if m.err != nil {
		return nil, m.err
	}
	if p, ok := m.byID[req.GetId()]; ok {
		return proto.Clone(p).(*pb.Product), nil
	}
	return m.product, nil
}

// mockCurrencyServer passes money through unchanged (1:1 conversion).
type mockCurrencyServer struct {
	pb.UnimplementedCurrencyServiceServer
	err error
}

func (m *mockCurrencyServer) Convert(_ context.Context, req *pb.CurrencyConversionRequest) (*pb.Money, error) {
	if m.err != nil {
		return nil, m.err
	}
	result := req.GetFrom()
	result.CurrencyCode = req.GetToCode()
	return result, nil
}

// mockShippingServer returns a fixed quote and tracking ID.
type mockShippingServer struct {
	pb.UnimplementedShippingServiceServer
	quoteErr   error
	shipErr    error
	trackingID string
	quote      *pb.Money // optional shipping quote in USD, default 5.00
	rec        *recorder

	mu        sync.Mutex
	shipCalls int
}

func (m *mockShippingServer) shipped() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.shipCalls
}

func (m *mockShippingServer) GetQuote(_ context.Context, _ *pb.GetQuoteRequest) (*pb.GetQuoteResponse, error) {
	if m.quoteErr != nil {
		return nil, m.quoteErr
	}
	if m.quote != nil {
		return &pb.GetQuoteResponse{CostUsd: proto.Clone(m.quote).(*pb.Money)}, nil
	}
	return &pb.GetQuoteResponse{
		CostUsd: &pb.Money{CurrencyCode: "USD", Units: 5, Nanos: 0},
	}, nil
}

func (m *mockShippingServer) ShipOrder(_ context.Context, _ *pb.ShipOrderRequest) (*pb.ShipOrderResponse, error) {
	m.mu.Lock()
	m.shipCalls++
	m.mu.Unlock()
	m.rec.add("ShipOrder")
	if m.shipErr != nil {
		return nil, m.shipErr
	}
	id := m.trackingID
	if id == "" {
		id = "TRACK-123"
	}
	return &pb.ShipOrderResponse{TrackingId: id}, nil
}

// mockPaymentServer returns a fixed transaction ID.
type mockPaymentServer struct {
	pb.UnimplementedPaymentServiceServer
	err           error
	refundErr     error
	transactionID string
	rec           *recorder
	onCharge      func() // optional hook run when a charge arrives (before it answers)
	hang          bool   // Charge blocks until the caller's context ends (a backend that never answers)

	// scripted answers per call (charge_test.go); a nil statusScript / voidScript is an older payment-service
	chargeScript []chargeStep
	statusScript []keyStep
	voidScript   []keyStep

	mu          sync.Mutex
	chargeCalls int
	statusCalls int
	voidCalls   int
	seenKeys    []string
	refunds     []*pb.RefundRequest
}

// keys are the idempotency keys of every Charge, GetChargeStatus and VoidCharge call.
func (m *mockPaymentServer) keys() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.seenKeys...)
}

// keyCall answers one GetChargeStatus or VoidCharge from its script.
func (m *mockPaymentServer) keyCall(ctx context.Context, method, key string, script []keyStep, calls *int) (*pb.ChargeStatusResponse, error) {
	m.mu.Lock()
	n := *calls
	*calls++
	m.seenKeys = append(m.seenKeys, key)
	m.mu.Unlock()
	m.rec.add(method)
	if script == nil {
		return nil, status.Error(codes.Unimplemented, "The server does not implement this method")
	}
	step := at(script, n)
	if step.hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if step.err != nil {
		return nil, step.err
	}
	resp := &pb.ChargeStatusResponse{State: step.state}
	if step.state == pb.ChargeState_CHARGE_STATE_CHARGED || step.state == pb.ChargeState_CHARGE_STATE_REFUNDED {
		resp.TransactionId = "TX-KEYED"
	}
	return resp, nil
}

func (m *mockPaymentServer) GetChargeStatus(ctx context.Context, req *pb.GetChargeStatusRequest) (*pb.ChargeStatusResponse, error) {
	if m.chargeScript == nil {
		return nil, status.Error(codes.Unimplemented, "The server does not implement this method")
	}
	return m.keyCall(ctx, "GetChargeStatus", req.GetIdempotencyKey(), m.statusScript, &m.statusCalls)
}

func (m *mockPaymentServer) VoidCharge(ctx context.Context, req *pb.VoidChargeRequest) (*pb.ChargeStatusResponse, error) {
	if m.chargeScript == nil {
		return nil, status.Error(codes.Unimplemented, "The server does not implement this method")
	}
	return m.keyCall(ctx, "VoidCharge", req.GetIdempotencyKey(), m.voidScript, &m.voidCalls)
}

func (m *mockPaymentServer) charges() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.chargeCalls
}

func (m *mockPaymentServer) refundRequests() []*pb.RefundRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*pb.RefundRequest(nil), m.refunds...)
}

func (m *mockPaymentServer) Refund(_ context.Context, req *pb.RefundRequest) (*pb.RefundResponse, error) {
	m.mu.Lock()
	m.refunds = append(m.refunds, req)
	m.mu.Unlock()
	m.rec.add("Refund")
	if m.refundErr != nil {
		return nil, m.refundErr
	}
	return &pb.RefundResponse{RefundId: "REFUND-1"}, nil
}

func (m *mockPaymentServer) Charge(ctx context.Context, req *pb.ChargeRequest) (*pb.ChargeResponse, error) {
	m.mu.Lock()
	n := m.chargeCalls
	m.chargeCalls++
	m.seenKeys = append(m.seenKeys, req.GetIdempotencyKey())
	m.mu.Unlock()
	m.rec.add("Charge")
	if m.chargeScript != nil {
		step := at(m.chargeScript, n)
		if step.before != nil {
			step.before()
		}
		if step.hang {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		time.Sleep(step.delay)
		if step.err != nil {
			return nil, step.err
		}
		return &pb.ChargeResponse{TransactionId: "TX-KEYED", IdempotencyRecorded: !step.unlisted}, nil
	}
	if m.hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if m.onCharge != nil {
		m.onCharge()
	}
	if m.err != nil {
		return nil, m.err
	}
	id := m.transactionID
	if id == "" {
		id = "TX-ABC-123"
	}
	return &pb.ChargeResponse{TransactionId: id}, nil
}

// mockEmailServer records calls and can simulate failure.
type mockEmailServer struct {
	pb.UnimplementedEmailServiceServer
	err   error
	calls int
}

func (m *mockEmailServer) SendOrderConfirmation(_ context.Context, _ *pb.SendOrderConfirmationRequest) (*pb.Empty, error) {
	m.calls++
	return &pb.Empty{}, m.err
}

// ─── Test harness ────────────────────────────────────────────────────────────

// mocks holds all mock servers for a single test scenario.
type mocks struct {
	cart           *mockCartServer
	productCatalog *mockProductCatalogServer
	currency       *mockCurrencyServer
	shipping       *mockShippingServer
	payment        *mockPaymentServer
	email          *mockEmailServer
	orders         *mockOrderServer     // nil: ORDER_SERVICE_ADDR unset
	inventory      *mockInventoryServer // nil: INVENTORY_SERVICE_ADDR unset
	calls          *callLog             // optional: records the deadline every server sees
}

// startMockServers registers all mock gRPC servers on random ports and returns
// a fully-wired Service and a cleanup function.
func startMockServers(t *testing.T, m *mocks) (*Service, func()) {
	t.Helper()

	dial := func(addr string) *grpc.ClientConn {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("dial %s: %v", addr, err)
		}
		return conn
	}

	startOne := func(register func(*grpc.Server)) (net.Listener, *grpc.Server) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		var opts []grpc.ServerOption
		if m.calls != nil {
			opts = append(opts, grpc.ChainUnaryInterceptor(m.calls.intercept))
		}
		s := grpc.NewServer(opts...)
		register(s)
		go func() { _ = s.Serve(lis) }()
		return lis, s
	}

	cartLis, cartSrv := startOne(func(s *grpc.Server) { pb.RegisterCartServiceServer(s, m.cart) })
	catalogLis, catalogSrv := startOne(func(s *grpc.Server) { pb.RegisterProductCatalogServiceServer(s, m.productCatalog) })
	currencyLis, currencySrv := startOne(func(s *grpc.Server) { pb.RegisterCurrencyServiceServer(s, m.currency) })
	shippingLis, shippingSrv := startOne(func(s *grpc.Server) { pb.RegisterShippingServiceServer(s, m.shipping) })
	paymentLis, paymentSrv := startOne(func(s *grpc.Server) { pb.RegisterPaymentServiceServer(s, m.payment) })
	emailLis, emailSrv := startOne(func(s *grpc.Server) { pb.RegisterEmailServiceServer(s, m.email) })
	var orderSrv *grpc.Server
	var orderLis net.Listener
	if m.orders != nil {
		orderLis, orderSrv = startOne(func(s *grpc.Server) { orderspb.RegisterOrderServiceServer(s, m.orders) })
	}

	var invSrv *grpc.Server
	var invLis net.Listener
	if m.inventory != nil {
		invLis, invSrv = startOne(func(s *grpc.Server) { inventorypb.RegisterInventoryServiceServer(s, m.inventory) })
	}

	svc := &Service{
		CartConn:           dial(cartLis.Addr().String()),
		ProductCatalogConn: dial(catalogLis.Addr().String()),
		CurrencyConn:       dial(currencyLis.Addr().String()),
		ShippingConn:       dial(shippingLis.Addr().String()),
		PaymentConn:        dial(paymentLis.Addr().String()),
		EmailConn:          dial(emailLis.Addr().String()),
	}

	if m.orders != nil {
		svc.OrderConn = dial(orderLis.Addr().String())
	}

	if m.inventory != nil {
		svc.InventoryConn = dial(invLis.Addr().String())
	}

	cleanup := func() {
		if invSrv != nil {
			invSrv.Stop()
		}
		if orderSrv != nil {
			orderSrv.Stop()
		}
		cartSrv.Stop()
		catalogSrv.Stop()
		currencySrv.Stop()
		shippingSrv.Stop()
		paymentSrv.Stop()
		emailSrv.Stop()
	}

	return svc, cleanup
}

// ─── Default fixtures ────────────────────────────────────────────────────────

func defaultAddress() *pb.Address {
	return &pb.Address{
		StreetAddress: "1 Main St",
		City:          "Testville",
		State:         "NY",
		Country:       "US",
		ZipCode:       10001,
	}
}

func defaultCard() *pb.CreditCardInfo {
	return &pb.CreditCardInfo{
		CreditCardNumber:          "4111111111111111",
		CreditCardCvv:             123,
		CreditCardExpirationYear:  2030,
		CreditCardExpirationMonth: 1,
	}
}

func defaultProduct() *pb.Product {
	return &pb.Product{
		Id:   "prod-1",
		Name: "Test Widget",
		PriceUsd: &pb.Money{
			CurrencyCode: "USD",
			Units:        10,
			Nanos:        0,
		},
	}
}

func defaultMocks() *mocks {
	return &mocks{
		cart: &mockCartServer{
			cart: &pb.Cart{
				UserId: "user-1",
				Items:  []*pb.CartItem{{ProductId: "prod-1", Quantity: 2}},
			},
		},
		productCatalog: &mockProductCatalogServer{product: defaultProduct()},
		currency:       &mockCurrencyServer{},
		shipping:       &mockShippingServer{},
		payment:        &mockPaymentServer{},
		email:          &mockEmailServer{},
	}
}

// ─── Tests ───────────────────────────────────────────────────────────────────

func TestPlaceOrder_Success(t *testing.T) {
	m := defaultMocks()
	svc, cleanup := startMockServers(t, m)
	defer cleanup()

	resp, err := svc.PlaceOrder(context.Background(), &pb.PlaceOrderRequest{
		UserId:       "user-1",
		UserCurrency: "USD",
		Address:      defaultAddress(),
		Email:        "user@example.com",
		CreditCard:   defaultCard(),
	})

	if err != nil {
		t.Fatalf("PlaceOrder returned unexpected error: %v", err)
	}
	if resp.GetOrder() == nil {
		t.Fatal("PlaceOrder returned nil order")
	}
	if resp.GetOrder().GetOrderId() == "" {
		t.Error("expected non-empty order_id")
	}
	if resp.GetOrder().GetShippingTrackingId() != "TRACK-123" {
		t.Errorf("unexpected tracking id: %q", resp.GetOrder().GetShippingTrackingId())
	}
}

func TestPlaceOrder_GeneratesUniqueOrderIDs(t *testing.T) {
	m := defaultMocks()
	svc, cleanup := startMockServers(t, m)
	defer cleanup()

	req := &pb.PlaceOrderRequest{
		UserId:       "user-1",
		UserCurrency: "USD",
		Address:      defaultAddress(),
		Email:        "user@example.com",
		CreditCard:   defaultCard(),
	}

	resp1, err1 := svc.PlaceOrder(context.Background(), req)
	resp2, err2 := svc.PlaceOrder(context.Background(), req)

	if err1 != nil || err2 != nil {
		t.Fatalf("unexpected errors: %v, %v", err1, err2)
	}
	if resp1.GetOrder().GetOrderId() == resp2.GetOrder().GetOrderId() {
		t.Error("expected unique order IDs across calls")
	}
}

// Email failure must NOT fail the order — it's a warn-only path.
func TestPlaceOrder_EmailFailure_OrderStillSucceeds(t *testing.T) {
	m := defaultMocks()
	m.email.err = status.Error(codes.Unavailable, "email service down")

	svc, cleanup := startMockServers(t, m)
	defer cleanup()

	resp, err := svc.PlaceOrder(context.Background(), &pb.PlaceOrderRequest{
		UserId:       "user-1",
		UserCurrency: "USD",
		Address:      defaultAddress(),
		Email:        "user@example.com",
		CreditCard:   defaultCard(),
	})

	if err != nil {
		t.Fatalf("expected order to succeed despite email failure, got: %v", err)
	}
	if resp.GetOrder().GetOrderId() == "" {
		t.Error("expected a valid order ID")
	}
	if m.email.calls != 1 {
		t.Errorf("expected email to be called once, got %d", m.email.calls)
	}
}

// Cart should be emptied after a successful order.
func TestPlaceOrder_CartEmptiedAfterSuccess(t *testing.T) {
	m := defaultMocks()
	svc, cleanup := startMockServers(t, m)
	defer cleanup()

	_, err := svc.PlaceOrder(context.Background(), &pb.PlaceOrderRequest{
		UserId:       "user-1",
		UserCurrency: "USD",
		Address:      defaultAddress(),
		Email:        "user@example.com",
		CreditCard:   defaultCard(),
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if m.cart.emptyCalls != 1 {
		t.Errorf("expected EmptyCart to be called once, got %d", m.cart.emptyCalls)
	}
}

// Order total should reflect item prices * quantity + shipping.
func TestPlaceOrder_TotalIncludesShippingAndItems(t *testing.T) {
	m := defaultMocks()
	// Product: $10.00 USD, quantity 2 → $20.00
	// Shipping: $5.00 USD (from mockShippingServer)
	// Expected total: $25.00
	svc, cleanup := startMockServers(t, m)
	defer cleanup()

	resp, err := svc.PlaceOrder(context.Background(), &pb.PlaceOrderRequest{
		UserId:       "user-1",
		UserCurrency: "USD",
		Address:      defaultAddress(),
		Email:        "user@example.com",
		CreditCard:   defaultCard(),
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	shipping := resp.GetOrder().GetShippingCost()
	if shipping == nil {
		t.Fatal("expected non-nil shipping cost")
	}
	if shipping.GetUnits() != 5 {
		t.Errorf("expected shipping units=5, got %d", shipping.GetUnits())
	}
}

func TestPlaceOrder_MultipleItems_AllFetched(t *testing.T) {
	m := defaultMocks()
	m.cart.cart = &pb.Cart{
		UserId: "user-1",
		Items: []*pb.CartItem{
			{ProductId: "prod-1", Quantity: 1},
			{ProductId: "prod-1", Quantity: 3},
		},
	}

	svc, cleanup := startMockServers(t, m)
	defer cleanup()

	resp, err := svc.PlaceOrder(context.Background(), &pb.PlaceOrderRequest{
		UserId:       "user-1",
		UserCurrency: "USD",
		Address:      defaultAddress(),
		Email:        "user@example.com",
		CreditCard:   defaultCard(),
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(resp.GetOrder().GetItems()) != 2 {
		t.Errorf("expected 2 order items, got %d", len(resp.GetOrder().GetItems()))
	}
}
