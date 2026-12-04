package gateway

// 池子用的出口门槛探针。
//
// 关键点：请求体与头部不是自己搓的，而是走生产同一条路径——
//   probePayload（内部会调 prepareAnonymousBody：强制 stream、补官方 CLI 的
//   system prompt、补齐并改名四件官方工具）+ upstreamRequest（endpoint、头序、
//   公开 key）。手搓 body 会被上游当成"没过指纹重做的客户端"，一律回
//   429 FreeUsageLimitError，即使出口本身完全健康——Python 版踩过这个坑。
//
// 传输层复用 transportPool 的 BunTransport（BoringSSL ClientHello + bun 头序），
// 只是把代理换成待验出口，因此池子可以在一个进程里并发验证成千上万个出口。

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/ibelieve3212/opencode2api/internal/config"
	"github.com/ibelieve3212/opencode2api/internal/identity"
	"github.com/ibelieve3212/opencode2api/internal/models"
	wire "github.com/ibelieve3212/opencode2api/internal/protocol"
)

// ExitProbeResult 是一次出口门槛探测的结论。
type ExitProbeResult struct {
	Status  int    `json:"status"`
	Body    string `json:"body,omitempty"`
	Err     string `json:"err,omitempty"`
	Latency int64  `json:"latency_ms"`
	// RetryAfter 是上游 429 响应写明的等待时长（优先 retry-after-ms，回退
	// Retry-After，两者都支持秒/小数/HTTP 日期）。**只作参考，不能拿它给出口定时长**：
	// 实测它恒指向次日 08:00（北京时间）的日窗口重置（00:52 时给 7h8m20s），而同一个
	// 出口几分钟后就能再拿到 200。压多久由 internal/pool 的 429 阶梯决定。
	RetryAfter time.Duration `json:"retry_after_ms,omitempty"`
}

// ProbeExit 经 proxyURL（socks5://user:pass@host:port）发一次真实的免费模型请求。
func ProbeExit(ctx context.Context, proxyURL, baseURL, model string, timeout time.Duration) (out ExitProbeResult) {
	started := time.Now()
	defer func() { out.Latency = time.Since(started).Milliseconds() }()

	secs := int(timeout.Seconds())
	if secs < 1 {
		secs = 1
	}
	perf := config.PerformanceConfig{
		MaxIdleConns:           1,
		MaxIdleConnsPerHost:    1,
		MaxConnsPerHost:        1,
		IdleConnTimeoutSeconds: 5,
		ConnectTimeoutSeconds:  secs,
	}
	pool, err := transportPool([]string{proxyURL}, perf, timeout)
	if err != nil {
		out.Err = err.Error()
		return out
	}
	if len(pool.items) == 0 {
		out.Err = "no transport"
		return out
	}
	client := pool.items[0].bun
	defer client.CloseIdleConnections()

	protocol := wire.Chat
	v1 := models.IsV1Upstream(baseURL)
	body, err := probePayload(model, protocol, "", v1, nil)
	if err != nil {
		out.Err = "payload: " + err.Error()
		return out
	}
	ids := probeRequestIDs()
	ids.Request = identity.RandomID("req", 16)
	req, err := upstreamRequest(ctx, baseURL, protocol, body, ids, anonymousZenKey)
	if err != nil {
		out.Err = "request: " + err.Error()
		return out
	}
	resp, err := client.Do(req)
	if err != nil {
		out.Err = err.Error()
		return out
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	out.Status = resp.StatusCode
	out.Body = string(raw)
	// 429 时上游会写 retry-after-ms / Retry-After：这是它自己给出的解封时长，
	// 比从报文正文里正则抠时刻可靠。非 429 不记，免得误读成"该退役"。
	if resp.StatusCode == 429 {
		out.RetryAfter = retryAfterHint(resp.Header)
	}
	return out
}

// ProbeHTTP 经 proxyURL 发一次普通 GET，用来判断这个出口能不能承载流量。
//
// 与任何具体业务无关：只要拿到了 HTTP 响应（任何状态码）就说明隧道是通的，
// 4xx/5xx 是目标站自己的策略或故障，不能拿来给出口定性。只有连不上、超时、
// 空响应才是出口的问题。
func ProbeHTTP(ctx context.Context, proxyURL, rawURL string, timeout time.Duration) (out ExitProbeResult) {
	started := time.Now()
	defer func() { out.Latency = time.Since(started).Milliseconds() }()

	secs := int(timeout.Seconds())
	if secs < 1 {
		secs = 1
	}
	perf := config.PerformanceConfig{
		MaxIdleConns:           1,
		MaxIdleConnsPerHost:    1,
		MaxConnsPerHost:        1,
		IdleConnTimeoutSeconds: 5,
		ConnectTimeoutSeconds:  secs,
	}
	pool, err := transportPool([]string{proxyURL}, perf, timeout)
	if err != nil {
		out.Err = err.Error()
		return out
	}
	if len(pool.items) == 0 {
		out.Err = "no transport"
		return out
	}
	client := pool.items[0].bun
	defer client.CloseIdleConnections()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		out.Err = "request: " + err.Error()
		return out
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; poolproxy/1.0)")
	req.Header.Set("Accept", "*/*")

	resp, err := client.Do(req)
	if err != nil {
		out.Err = err.Error()
		return out
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	out.Status = resp.StatusCode
	return out
}
