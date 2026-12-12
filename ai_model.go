package main

import (
    "encoding/json"
    "fmt"
    "math"
    "sort"
    "sync"
    "sync/atomic"
    "time"
)

type fillRing struct {
    samples []float64
}

type fastHit struct {
    dim int32
    cx  int32
    cz  int32
    ts  int64
}

var (
    aiMu          sync.Mutex
    aiTrainMode   int32
    aiLastPlayerX int32
    aiLastPlayerZ int32
    aiDirX        float64
    aiDirZ        float64
    aiHasPlayer   int32
    aiEnteredAt   = map[string]int64{}
    aiRings       = map[int]*fillRing{}
    aiRecentFast  []fastHit
    aiFastCount   int64
    aiSlowCount   int64
    aiFastSum     float64
    aiSlowSum     float64
    aiLastLogMs   int64
    aiLastMoveMs  int64
    aiCooldownUntil int64
    aiLastFill    float64
    aiLastMed     float64
)

func initAI(dir string) {
    aiMu.Lock()
    defer aiMu.Unlock()
    aiEnteredAt = map[string]int64{}
    aiRings = map[int]*fillRing{}
    aiRecentFast = nil
    aiFastCount, aiSlowCount = 0, 0
    aiFastSum, aiSlowSum = 0, 0
}

func touchPubUpdate() {}

func SetAITrainMode(mode int) {
    atomic.StoreInt32(&aiTrainMode, int32(mode))
}

func teachAIRedVirgin(dim, cx, cz int32) {}

func touchAIMove(pcx, pcz int32) {
    if atomic.LoadInt32(&aiHasPlayer) != 0 &&
        atomic.LoadInt32(&aiLastPlayerX) == pcx &&
        atomic.LoadInt32(&aiLastPlayerZ) == pcz {
        return
    }
    prevX := atomic.LoadInt32(&aiLastPlayerX)
    prevZ := atomic.LoadInt32(&aiLastPlayerZ)
    hadP := atomic.LoadInt32(&aiHasPlayer) != 0
    atomic.StoreInt32(&aiLastPlayerX, pcx)
    atomic.StoreInt32(&aiLastPlayerZ, pcz)
    atomic.StoreInt32(&aiHasPlayer, 1)

    nowMs := time.Now().UnixMilli()
    aiMu.Lock()
    defer aiMu.Unlock()

    if hadP {
        sdx, sdz := float64(pcx-prevX), float64(pcz-prevZ)
        jump := math.Abs(sdx) + math.Abs(sdz)
        if jump >= 3 || (aiLastMoveMs > 0 && nowMs-aiLastMoveMs > 1200) {
            aiCooldownUntil = nowMs + 5000
            aiEnteredAt = map[string]int64{}
            aiRecentFast = nil
        }
        aiLastMoveMs = nowMs
        slen := math.Sqrt(sdx*sdx + sdz*sdz)
        if slen > 0 {
            aiDirX = aiDirX*0.7 + (sdx/slen)*0.3
            aiDirZ = aiDirZ*0.7 + (sdz/slen)*0.3
        }
    }

    for dx := int32(-12); dx <= 12; dx++ {
        for dz := int32(-12); dz <= 12; dz++ {
            if dx*dx+dz*dz > 144 {
                continue
            }
            k := fmt.Sprintf("%d,%d", pcx+dx, pcz+dz)
            if _, ok := aiEnteredAt[k]; !ok {
                aiEnteredAt[k] = nowMs
            }
        }
    }

    if len(aiEnteredAt) > 2500 {
        cut := nowMs - 15000
        for k, ts := range aiEnteredAt {
            if ts < cut {
                delete(aiEnteredAt, k)
            }
        }
    }
}

func ringMedian(samples []float64) float64 {
    n := len(samples)
    if n == 0 {
        return 0
    }
    cp := make([]float64, n)
    copy(cp, samples)
    sort.Float64s(cp)
    mid := n / 2
    if n%2 == 0 {
        return (cp[mid-1] + cp[mid]) / 2
    }
    return cp[mid]
}

func processChunkAI(dim, cx, cz int32, rawBytes, subCount, tailBytes, maxBits, fmtFlags int, isConfirmedTrail bool) (isAITrail bool, patternAlert bool) {
    m := atomic.LoadInt32(&aiTrainMode)
    if m == -1 {
        return false, false
    }
    nowMs := time.Now().UnixMilli()
    pcx := atomic.LoadInt32(&aiLastPlayerX)
    pcz := atomic.LoadInt32(&aiLastPlayerZ)
    dx := float64(cx - pcx)
    dz := float64(cz - pcz)
    r := int(math.Round(math.Sqrt(dx*dx + dz*dz)))
    if r < 3 || r > 12 {
        return false, false
    }

    k := fmt.Sprintf("%d,%d", cx, cz)
    aiMu.Lock()
    defer aiMu.Unlock()

    if nowMs < aiCooldownUntil {
        return false, false
    }
    entered, ok := aiEnteredAt[k]
    if !ok {
        return false, false
    }
    delete(aiEnteredAt, k)

    dlen := math.Sqrt(aiDirX*aiDirX + aiDirZ*aiDirZ)
    dist := math.Sqrt(dx*dx + dz*dz)
    if dlen < 0.2 || dist < 1 {
        return false, false
    }
    if m == 0 {
        cosA := (dx*(aiDirX/dlen) + dz*(aiDirZ/dlen)) / dist
        if cosA < 0.45 {
            return false, false
        }
    }

    fillMs := float64(nowMs - entered)
    if fillMs < 0 || fillMs > 15000 {
        return false, false
    }

    rg := aiRings[r]
    if rg == nil {
        rg = &fillRing{}
        aiRings[r] = rg
    }

    med := ringMedian(rg.samples)
    rg.samples = append(rg.samples, fillMs)
    if len(rg.samples) > 100 {
        rg.samples = rg.samples[len(rg.samples)-100:]
    }

    // Require enough baseline samples and a genuinely slow median
    if len(rg.samples) < 20 || med < 1000 {
        return false, false
    }

    aiLastFill, aiLastMed = fillMs, med

    ratio, maxFill, reqNb := 0.25, 650.0, 3
    if m == 1 {
        ratio, maxFill, reqNb = 0.35, 900.0, 1 // TRAIL mode
    }

    // Prune fast-hit buffer to last 4 seconds
    cut := nowMs - 4000
    keep := aiRecentFast[:0]
    for _, h := range aiRecentFast {
        if h.ts >= cut {
            keep = append(keep, h)
        }
    }
    aiRecentFast = keep

    if fillMs <= maxFill && fillMs <= med*ratio {
        // Check for at least 1 other recent fast-fill chunk within 2 chunks
        nbCnt := 0
        for _, h := range aiRecentFast {
            if h.dim == dim && abs32(h.cx-cx) <= 3 && abs32(h.cz-cz) <= 3 {
                nbCnt++
            }
        }
        aiRecentFast = append(aiRecentFast, fastHit{dim: dim, cx: cx, cz: cz, ts: nowMs})
        if nbCnt >= reqNb {
            aiFastCount++
            aiFastSum += fillMs
            isAITrail = true
            if nowMs-aiLastLogMs > 2500 {
                aiLastLogMs = nowMs
                appendDiag(fmt.Sprintf("FILL FAST r=%d %.0fms med=%.0fms", r, fillMs, med))
            }
        }
    } else if fillMs >= med*1.5 {
        aiSlowCount++
        aiSlowSum += fillMs
    }

    if nowMs-aiLastLogMs > 5000 {
        aiLastLogMs = nowMs
        appendDiag(fmt.Sprintf("FILL r=%d %.0fms med=%.0fms fast=%d slow=%d", r, aiLastFill, aiLastMed, aiFastCount, aiSlowCount))
    }
    return isAITrail, false
}

func abs32(v int32) int32 {
    if v < 0 {
        return -v
    }
    return v
}

func GetAIStatsJSON() string {
    aiMu.Lock()
    defer aiMu.Unlock()
    oldDt, newDt := 0.0, 0.0
    if aiFastCount > 0 {
        oldDt = aiFastSum / float64(aiFastCount)
    }
    if aiSlowCount > 0 {
        newDt = aiSlowSum / float64(aiSlowCount)
    }
    pct := 0
    tot := aiFastCount + aiSlowCount
    if tot > 0 {
        pct = int((aiFastCount * 100) / tot)
    }
    out := map[string]interface{}{
        "mode":  atomic.LoadInt32(&aiTrainMode),
        "pos":   aiFastCount,
        "neg":   aiSlowCount,
        "oldDt": math.Round(oldDt),
        "newDt": math.Round(newDt),
        "acc":   pct,
    }
    b, _ := json.Marshal(out)
    return string(b)
}
