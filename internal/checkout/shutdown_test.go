package checkout

import (
	"context"
	"net"
	"testing"
	"time"

	pb "checkout-service/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestRetryBudget(t *testing.T) {
	got := retryBudget(4, time.Second, []time.Duration{time.Second, 3 * time.Second})
	if want := 11 * time.Second; got != want { // 4 attempts, pauses of 1, 3 and 3 s
		t.Errorf("retryBudget = %s, want %s", got, want)
	}
}

// The drain relies on this: a graceful stop of the server waits for a PlaceOrder whose caller has already gone, so
// the work after the charge is finished before the process goes on to exit.
func TestShutdown_GracefulStopWaitsForTheWorkOfACallerThatLeft(t *testing.T) {
	m := sagaMocks()
	leave, left := context.WithCancel(context.Background())
	defer left()
	m.inventory.onCommit = func() {
		left()
		time.Sleep(500 * time.Millisecond) // the rest of the order is still to do
	}
	svc, cleanup := startMockServers(t, m)
	defer cleanup()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterCheckoutServiceServer(srv, svc)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}

	_, err = pb.NewCheckoutServiceClient(conn).PlaceOrder(leave, &pb.PlaceOrderRequest{
		UserId: "user-1", UserCurrency: "USD", Address: defaultAddress(), Email: "user@example.com", CreditCard: defaultCard(),
	})
	if err == nil {
		t.Fatal("the caller was supposed to leave before the answer")
	}
	_ = conn.Close() // and its connection is gone too

	srv.GracefulStop()

	if _, confirms, _ := m.orders.counts(); confirms != 1 {
		t.Errorf("order confirmed %d times when GracefulStop returned", confirms)
	}
	if m.cart.emptied() != 1 {
		t.Errorf("cart emptied %d times when GracefulStop returned", m.cart.emptied())
	}
}
