package proxy

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/TheWor1d877/KVFerry/internal/drill"
	"github.com/TheWor1d877/KVFerry/internal/probe"
	"github.com/TheWor1d877/KVFerry/internal/route"
	"github.com/TheWor1d877/KVFerry/internal/telemetry"
)

// rerouteTransport 在响应头到达前的传输失败时改路重发一次（D20）。
type rerouteTransport struct {
	base    http.RoundTripper
	events  *drill.Buffer
	probes  *probe.Manager
	metrics *telemetry.Metrics
}

// newTransport 返回注入改路能力的传输层，底层用 http.DefaultTransport（D20、R10）。
func newTransport(events *drill.Buffer, probes *probe.Manager, metrics *telemetry.Metrics) http.RoundTripper {
	return &rerouteTransport{base: http.DefaultTransport, events: events, probes: probes, metrics: metrics}
}

// RoundTrip 首次失败后从健康副本改路重发一次，改路目标按同一路由键从排除原节点后的
// 健康集选取，成功时记事件与日志（D19、D20、D22）。
func (t *rerouteTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	start := time.Now()

	resp, err := t.base.RoundTrip(r)
	if err == nil {
		return resp, nil
	}

	ctx := r.Context()
	if marked, _ := ctx.Value(ctxReroutedKey).(bool); marked {
		return nil, err
	}

	from, _ := ctx.Value(ctxTargetKey).(string)
	if from == "" {
		return nil, err
	}

	routeKey, _ := ctx.Value(ctxRouteKey).(string)
	to := pickOther(routeKey, t.probes.Healthy(), from)
	if to == "" {
		t.metrics.Reroute(telemetry.RerouteFailed)
		return nil, err
	}

	var body io.ReadCloser
	hasBody := r.Body != nil && r.Body != http.NoBody
	if hasBody {
		if r.GetBody == nil {
			t.metrics.Reroute(telemetry.RerouteFailed)
			return nil, err
		}
		body, err = r.GetBody()
		if err != nil {
			t.metrics.Reroute(telemetry.RerouteFailed)
			return nil, err
		}
	}

	clone := r.Clone(context.WithValue(ctx, ctxReroutedKey, true))
	scheme, host := splitTarget(to)
	clone.URL.Scheme = scheme
	clone.URL.Host = host
	clone.Host = host
	if hasBody {
		clone.Body = body
	}

	resp2, err2 := t.base.RoundTrip(clone)
	if err2 != nil {
		t.metrics.Reroute(telemetry.RerouteFailed)
		return nil, err2
	}

	t.metrics.Reroute(telemetry.RerouteOK)

	session, _ := ctx.Value(ctxSessionKey).(string)
	requestID := r.Header.Get("X-Request-Id")
	t.events.Record(drill.Event{
		TsMs:      time.Now().UnixMilli(),
		Node:      to,
		Action:    drill.ActionReroute,
		RequestID: requestID,
	})
	slog.Info("reroute",
		"component", "gateway",
		"request_id", requestID,
		"session", session,
		"from", from,
		"to", to,
		"elapsed_ms", time.Since(start).Milliseconds(),
	)
	return resp2, nil
}

// pickOther 从健康副本中排除 failed 后按同一路由键做确定性选择，无候选时返回空串（D19、D20）。
func pickOther(routeKey string, healthy []string, failed string) string {
	candidates := make([]string, 0, len(healthy))
	for _, node := range healthy {
		if node != failed {
			candidates = append(candidates, node)
		}
	}
	return route.Pick(routeKey, candidates)
}
