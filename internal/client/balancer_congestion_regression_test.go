package client

import (
	"net"
	"sync"
	"testing"
	"time"
)

func congestionTestBalancer() *Balancer {
	b := NewBalancer(BalancingCongestionAware, nil)
	b.SetConnections([]*Connection{
		{Key: "a", Resolver: "127.0.0.1", ResolverPort: 53, IsValid: true},
		{Key: "b", Resolver: "127.0.0.2", ResolverPort: 53, IsValid: true},
	})
	b.SetConnectionValidity("a", true)
	b.SetConnectionValidity("b", true)
	return b
}

func TestCongestionAwareCandidatePreference(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(*Balancer)
	}{
		{"latency", func(b *Balancer) {
			b.ReportSuccess("a", 100*time.Millisecond)
			b.ReportSuccess("b", 20*time.Millisecond)
		}},
		{"inflight", func(b *Balancer) { b.statsForKey("a").inflight.Store(10) }},
		{"live loss", func(b *Balancer) {
			for i := 0; i < 40; i++ {
				b.ReportSend("a")
				b.ReportSend("b")
				if i < 20 {
					b.ReportTimeout("a", time.Now(), time.Second, 1)
				}
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := congestionTestBalancer()
			tc.prepare(b)
			got, ok := b.GetBestConnection()
			if !ok || got.Key != "b" {
				t.Fatalf("expected b for %s, got %+v (%v)", tc.name, got, ok)
			}
		})
	}
}

func TestCongestionInflightLifecycle(t *testing.T) {
	for _, outcome := range []string{"success", "failure", "timeout", "eviction", "reset"} {
		t.Run(outcome, func(t *testing.T) {
			b := congestionTestBalancer()
			now := time.Now()
			packet := []byte{0, 1}
			addr := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 53}
			send := func(key string) { b.TrackResolverSend(packet, addr.String(), "local", key, now, time.Second) }
			send("a")
			send("b")
			if b.statsForKey("a").inflight.Load() != 0 || b.statsForKey("b").inflight.Load() != 1 {
				t.Fatal("replacement must transfer inflight ownership")
			}
			if outcome == "reset" {
				b.ResetServerStats("b")
				if b.statsForKey("b").inflight.Load() != 1 {
					t.Fatal("stats reset discarded live request")
				}
			}
			switch outcome {
			case "failure":
				b.TrackResolverFailure(packet, addr, "local", now)
			case "timeout":
				b.CollectExpiredResolverTimeouts(now.Add(time.Hour), time.Second)
			case "eviction":
				b.evictSomePendingGlobal(1)
			default:
				b.TrackResolverSuccess(packet, addr, "local", now.Add(time.Millisecond), time.Millisecond)
			}
			b.TrackResolverSuccess(packet, addr, "local", now.Add(time.Hour), time.Millisecond)
			if got := b.statsForKey("b").inflight.Load(); got != 0 {
				t.Fatalf("inflight after %s = %d", outcome, got)
			}
		})
	}
}

func TestCongestionInflightParallelSendSuccess(t *testing.T) {
	b := congestionTestBalancer()
	packet := []byte{0, 1}
	addr := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 53}
	var wg sync.WaitGroup
	for worker := 0; worker < 16; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				now := time.Now()
				b.TrackResolverSend(packet, addr.String(), "local", "a", now, time.Second)
				b.TrackResolverSuccess(packet, addr, "local", now.Add(time.Millisecond), time.Millisecond)
			}
		}()
	}
	wg.Wait()
	b.TrackResolverSuccess(packet, addr, "local", time.Now(), time.Millisecond)
	if got := b.statsForKey("a").inflight.Load(); got != 0 {
		t.Fatalf("drained inflight = %d", got)
	}
	if got := b.pendingCount(); got != 0 {
		t.Fatalf("pending = %d", got)
	}
}

func TestLiveLossHalfLifeKeepsLossAndSentTogether(t *testing.T) {
	stats := &connectionStats{}
	now := time.Now()
	for i := 0; i < 1000; i++ {
		stats.observeSend(now)
		if i < 200 {
			stats.observeTimeout(now, false)
		}
	}
	stats.observeSend(now)
	obs := stats.evaluationObservations()
	if obs.LiveSentCount != 500 || obs.LiveLostCount != 100 || obs.LiveLossRatio != 0.2 {
		t.Fatalf("half-life corrupted live loss: %+v", obs)
	}
}
