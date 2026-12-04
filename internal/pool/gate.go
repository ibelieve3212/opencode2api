package pool

// 准入门槛：通用探活。
//
// 一个出口只有真的打通到目标、并拿回 HTTP 响应，才算可用。这里不针对任何
// 具体上游做业务判定 —— 池子只负责"这条隧道能不能承载流量"，至于目标返回
// 200 还是 429 是目标的策略，与出口好坏无关。
//
// 探针在进程内用 goroutine 并发，走与真实转发相同的传输栈（BunTransport），
// 所以"探到的"就是"下游真会遇到的"。
//
// 门槛按"抽样 + 租约"工作，不全量轮询：
//   - 每轮只从总池里取一小把候选，取样量由健康池缺口决定，不随池子变大；
//   - 探通的出口进健康池并挂一个租约，租约到期才回候选复验。
//
// 判定口径（通用）：
//   - 拿到任何 HTTP 状态码（2xx/3xx/4xx/5xx）→ healthy：隧道通了，出口无辜；
//   - 连不上（refused / 无路由 / DNS 失败）→ dead；
//   - 超时 / 隧道握手失败 → buffered，压一阵再验，不一次判死。

import (
	"context"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ibelieve3212/opencode2api/internal/gateway"
)

// Verdict 是一次探测的结论。
type Verdict struct {
	Kind    string // healthy | quota | buffered | dead
	Status  int
	Note    string // 缓冲池/坏池的错误分类
	Reason  string // 人类可读原因
	Latency time.Duration
}

// Classify 把探测结果归类。
//
// 通用口径：只要拿到了 HTTP 响应就算健康。4xx 说明请求完整送达并对端给出了
// 明确答复，5xx 是目标站自己出错 —— 两者都证明隧道可用，不能据此淘汰出口。
func Classify(res gateway.ExitProbeResult, cfg Config) Verdict {
	v := Verdict{Status: res.Status, Latency: time.Duration(res.Latency) * time.Millisecond}
	if res.Status > 0 {
		v.Kind, v.Reason = "healthy", "HTTP "+strconv.Itoa(res.Status)
		return v
	}
	low := strings.ToLower(res.Err)
	switch {
	case strings.Contains(low, "refused"), strings.Contains(low, "no route"),
		strings.Contains(low, "no such host"), strings.Contains(low, "network is unreachable"):
		v.Kind, v.Note, v.Reason = "dead", "connect", "连不上"
	case strings.Contains(low, "timeout"):
		v.Kind, v.Note, v.Reason = "buffered", "timeout", "超时"
	default:
		v.Kind, v.Note, v.Reason = "buffered", "tunnel", "隧道失败"
	}
	return v
}

// Gate 是并发门槛。
type Gate struct {
	Pool        *Pool
	Channels    *Channels
	URL         string // 门槛探活目标（完整 URL，任何 HTTP 响应都算通过）
	Timeout     time.Duration
	Concurrency int
	Target      int           // >0 时健康池达标就停止取样；0 = 一直扫
	Sample      int           // 每轮取样出口数；0 = 按健康池缺口自动算
	Pause       time.Duration // 两轮之间的间隔
	Log         func(format string, args ...any)
	// ProbeURL 返回探测该出口时使用的代理地址。变体协议不能直连拨号，
	// 必须经池子自己的 token 代理转发。留空则退回 e.ProxyURL()。
	ProbeURL func(e *Exit) string
	jobs     chan *Exit

	mu        sync.Mutex
	satisfied bool      // 达标提示只打一次
	noCand    time.Time // 上次提示"无候选可补"的时刻（节流）
}

func (g *Gate) log(format string, args ...any) {
	if g.Log != nil {
		g.Log(format, args...)
	}
}

// Run 启动并发探针，直到 ctx 结束。
//
// 只有"一个"调度器负责取样与投喂 worker：若让几十个 worker 各自去算候选与
// 目标，会把池子的锁抢死（实测 CPU 100%、渠道都入不了库）。
func (g *Gate) Run(ctx context.Context) {
	n := g.Concurrency
	if n <= 0 {
		n = 64
	}
	g.jobs = make(chan *Exit, n*2)
	for i := 0; i < n; i++ {
		go g.worker(ctx)
	}
	go g.rounds(ctx)
}

// rounds 是唯一的取样者：一轮取一小把、等它落地、歇一下，再决定下一轮。
func (g *Gate) rounds(ctx context.Context) {
	pause := g.Pause
	if pause <= 0 {
		pause = 20 * time.Second
	}
	for ctx.Err() == nil {
		now := time.Now()
		if expired := g.Pool.ExpireLeases(now); len(expired) > 0 {
			g.log("~ 租约到期：%d 个出口回候选复验", len(expired))
		}
		// 健康池轮换：待得最久的一批退回总池休息，位置留给新的一批。
		if retired, available := g.Pool.Rotate(now); len(retired) > 0 {
			st := g.Pool.Snapshot()
			g.log("~ 健康池轮换：%d 个出口退回总池休息 %s（在册 %d，休息 %d，可用候选 %d）",
				len(retired), g.Pool.Config().RotateRest.Round(time.Second),
				st.Health, st.Rest, available)
		} else if available == 0 && g.Pool.HealthCount() > 0 {
			g.noteNoCandidates()
		}
		if g.Target > 0 {
			if h := g.Pool.HealthCount(); h >= g.Target {
				g.noteSatisfied(h)
				if !sleepCtx(ctx, pause) {
					break
				}
				continue
			}
		}
		batch := g.Pool.Sample(g.sampleSize(), time.Now())
		if len(batch) == 0 {
			if !sleepCtx(ctx, pause) {
				break
			}
			continue
		}
		g.log("抽样探测：本轮 %d 个出口（健康池 %d/%d）", len(batch), g.Pool.HealthCount(), g.Target)
		for _, e := range batch {
			select {
			case g.jobs <- e:
			case <-ctx.Done():
				g.Pool.FinishProbe(e.IP)
			}
			if ctx.Err() != nil {
				break
			}
		}
		g.waitIdle(ctx)
		if !sleepCtx(ctx, pause) {
			break
		}
	}
	close(g.jobs)
}

// waitIdle 等本轮投出去的探测全部落地，再开下一轮。
func (g *Gate) waitIdle(ctx context.Context) {
	deadline := time.Now().Add(g.Timeout*3 + 30*time.Second)
	for g.Pool.InFlight() > 0 && time.Now().Before(deadline) {
		if !sleepCtx(ctx, 100*time.Millisecond) {
			return
		}
	}
}

// sampleSize 决定这一轮探几个：够补上健康池的缺口就行，绝不整池扫。
func (g *Gate) sampleSize() int {
	if g.Sample > 0 {
		return g.Sample
	}
	if g.Target <= 0 {
		return 300
	}
	need := g.Target - g.Pool.HealthCount()
	if need < 15 {
		need = 15
	}
	// 命中率不确定，取缺口的两倍，一次就够填满。
	return need * 2
}

func (g *Gate) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case e, ok := <-g.jobs:
			if !ok {
				return
			}
			g.probe(ctx, e)
		}
	}
}

// noteNoCandidates 在"该换批但没候选可补"时节流提示一次：否则轮换看起来
// 像是没生效，实际是总池里的出口全在坏池/冷却/休息里，换下来没人接。
func (g *Gate) noteNoCandidates() {
	g.mu.Lock()
	last := g.noCand
	g.noCand = time.Now()
	g.mu.Unlock()
	if last.IsZero() || time.Since(last) > 10*time.Minute {
		g.log("· 健康池到了换批时间，但总池里没有可补的候选（都在坏池/冷却/休息中），本轮跳过")
	}
}

func (g *Gate) probe(ctx context.Context, e *Exit) {
	v := Classify(g.probeOnce(ctx, e), g.Pool.Config())
	if ctx.Err() != nil {
		// 被关停/超时打断的探测没有结论，别拿半次抽样给出口定性。
		g.Pool.FinishProbe(e.IP)
		return
	}
	g.Pool.FinishProbe(e.IP)
	g.Pool.NoteProbe(v.Kind)
	g.apply(e, v)
}

func (g *Gate) probeOnce(ctx context.Context, e *Exit) gateway.ExitProbeResult {
	pctx, cancel := context.WithTimeout(ctx, g.Timeout+5*time.Second)
	defer cancel()
	target := e.ProxyURL()
	if g.ProbeURL != nil {
		target = g.ProbeURL(e)
	}
	return gateway.ProbeHTTP(pctx, target, g.URL, g.Timeout)
}

func (g *Gate) apply(e *Exit, v Verdict) {
	switch v.Kind {
	case "healthy":
		if g.Pool.Admit(e) {
			st := g.Pool.Snapshot()
			g.log("+ 健康池：%s <- %s（%s，%dms，租约 %s，在册 %d/%d）",
				e.Token(), e.Addr(), v.Reason, v.Latency.Milliseconds(),
				g.Pool.Config().HealthLease, st.Health, g.Target)
		}
	case "buffered":
		if e.Kind == KindUU && v.Note == "tunnel" {
			// 节点已经下线，别攒在缓冲池里等 10 分钟再验
			g.Pool.Forget(e.IP)
			g.log("- 丢弃：%s %s（节点已过期）", e.Token(), v.Reason)
			return
		}
		until, killed := g.Pool.Buffer(e, v.Note)
		if killed {
			g.log("x 坏池：%s %s 连续 %d 次，睡到 %s 再体检", e.Token(), v.Reason,
				g.Pool.Config().BufferStrikes, until.Format("01-02 15:04"))
		} else {
			g.log("~ 缓冲池：%s %s，%s 后再验", e.Token(), v.Reason,
				until.Sub(time.Now()).Round(time.Second))
		}
		if v.Note == "auth" && g.Channels != nil && e.Channel != "" {
			g.Channels.MarkDirty(e.Channel)
		}
	case "dead":
		if e.Kind == KindUU {
			g.Pool.Forget(e.IP)
			g.log("- 丢弃：%s %s（连不上，节点已过期）", e.Token(), v.Reason)
			return
		}
		until := g.Pool.Kill(e)
		g.log("x 坏池：%s %s，睡到 %s 再体检", e.Token(), v.Reason,
			until.Format("01-02 15:04"))
	}
}

// quotaResetRe 匹配上游 429 报文里的 "in 19h20m44s (at 2026-11-24 00:14:10 UTC)"。
var quotaResetRe = regexp.MustCompile(`in\s+(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?\s*\(at\s+([0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2} UTC)\)`)

// parseQuotaReset 取出该出口自己解封的时刻；取不到返回零值，由调用方兜底。
func parseQuotaReset(body string, now time.Time) time.Time {
	m := quotaResetRe.FindStringSubmatch(body)
	if m == nil {
		return time.Time{}
	}
	// 优先用绝对时刻：它是上游算好的，不受往返误差影响。
	if t, err := time.Parse("2006-01-02 15:04:05 MST", m[4]); err == nil && t.After(now) {
		return t
	}
	var hours, minutes, seconds int
	if m[1] != "" {
		hours, _ = strconv.Atoi(m[1])
	}
	if m[2] != "" {
		minutes, _ = strconv.Atoi(m[2])
	}
	if m[3] != "" {
		seconds, _ = strconv.Atoi(m[3])
	}
	d := time.Duration(hours)*time.Hour + time.Duration(minutes)*time.Minute +
		time.Duration(seconds)*time.Second
	if d <= 0 {
		return time.Time{}
	}
	return now.Add(d)
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// noteSatisfied 在健康池达标时提示一次：此时不再取样，把出口当天的免费额度
// 留给真实用户流量，而不是被门槛自己烧掉。
func (g *Gate) noteSatisfied(health int) {
	g.mu.Lock()
	noted := g.satisfied
	g.satisfied = true
	g.mu.Unlock()
	if !noted {
		g.log("健康池达标（%d/%d）：停止取样，额度留给真实流量", health, g.Target)
	}
}
