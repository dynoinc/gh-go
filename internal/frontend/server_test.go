package frontend

import (
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/health/grpc_health_v1"
)

func TestLameDuck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewServer(nil)
		done := make(chan struct{})

		go func() {
			s.Shutdown(10 * time.Second)
			close(done)
		}()

		synctest.Wait()

		resp, err := s.health.Check(t.Context(), &grpc_health_v1.HealthCheckRequest{})
		if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
			t.Fatalf("health during lame duck = %v, %v", resp, err)
		}

		synctest.Sleep(lameDuckDuration - time.Nanosecond)

		select {
		case <-done:
			t.Fatal("shutdown completed before the lame duck period ended")
		default:
		}

		synctest.Sleep(time.Nanosecond)

		select {
		case <-done:
		default:
			t.Fatal("idle server did not stop at the end of the lame duck period")
		}
	})
}
