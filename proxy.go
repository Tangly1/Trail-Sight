package main

import (
    "bufio"
    "encoding/binary"
    "math"
    "context"
    "encoding/json"
    "fmt"
    "io"
    "net"
    "net/http"
    "os"
    "path/filepath"
    "runtime/debug"
    "strings"
    "sync"
    "sync/atomic"
    "time"

    "github.com/gorilla/websocket"
    "github.com/sandertv/gophertunnel/minecraft"
    "github.com/sandertv/gophertunnel/minecraft/auth"
    "github.com/sandertv/gophertunnel/minecraft/protocol/packet"
    "golang.org/x/oauth2"
)

type Callback interface {
    OnStatus(msg string)
    OnAuthCode(url string, code string)
    OnAlert(msg string)
}

type Chunk struct {
    Dim      int32  `json:"dim"`
    CX       int32  `json:"cx"`
    CZ       int32  `json:"cz"`
    Status   string `json:"status"`
    LoadedAt    int64  `json:"-"`
    FirstSeenAt int64  `json:"-"`
    Updates  int    `json:"-"`
}


var logPath string
var afkEnabled atomic.Bool
var lastAlertMs atomic.Int64
var sawNewInAFK atomic.Bool
var oldStreak atomic.Int64
var globalCB Callback
var lastPX, lastPZ atomic.Int64
var bedrockID atomic.Uint32
var airID atomic.Uint32

type ChunkEdges struct {
    N, S, W, E       [16]int16
    NB, SB, WB, EB   [16]uint32
    ND, SD, WD, ED   [16]int16
}
var edgeMap = make(map[string]*ChunkEdges)
var loggedChunkMode atomic.Bool
var lastPalLogMs atomic.Int64
var diagPath string
var diagMu sync.Mutex
var tagMode atomic.Bool
var liqMode atomic.Bool
var liqIDs = make(map[uint32]bool)
var autoLiqCounts = make(map[uint32]int)
var liqPath, hitsPath, wpPath string

type Hit struct {
    Time  string `json:"time"`
    Dim   int32  `json:"dim"`
    X     int64  `json:"x"`
    Z     int64  `json:"z"`
    Label string `json:"label"`
}

type Waypoint struct {
    Dim  int32  `json:"dim"`
    X    int64  `json:"x"`
    Z    int64  `json:"z"`
    Name string `json:"name"`
}

var taggedIDs = make(map[uint32]bool)
var storageCounts = make(map[string]int)
var tagPath string
var cntTCP, cnt19132, cnt20132, cntOther, sessionStartMs atomic.Int64
var hex20132, tcpPorts string

func logPanic(where string, cb Callback) {
    if r := recover(); r != nil {
        msg := fmt.Sprintf("PANIC in %s: %v\n%s", where, r, string(debug.Stack()))
        if logPath != "" {
            _ = os.WriteFile(logPath, []byte(msg), 0644)
        }
        if cb != nil {
            cb.OnStatus(fmt.Sprintf("Panic in %s: %v", where, r))
        }
    }
}

var (
    mu       sync.Mutex
    wsMu     sync.Mutex
    running  bool
    cancelFn context.CancelFunc
    chunks   = make(map[string]*Chunk)
    clients  = make(map[*websocket.Conn]bool)
    upgrader = websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
    saveFile *os.File
)

func StartVPN(targetAddr string, filesDir string, tunFd int, cb Callback) {
    Stop()
    time.Sleep(100 * time.Millisecond)
    mu.Lock()
    running = true
    ctx, cancel := context.WithCancel(context.Background())
    cancelFn = cancel
    mu.Unlock()

    go runAll(ctx, targetAddr, filesDir, tunFd, cb)
}

func Stop() {
    compactChunks()
    mu.Lock()
    defer mu.Unlock()
    if cancelFn != nil {
        cancelFn()
    }
    running = false
}

func runAll(ctx context.Context, targetAddr, filesDir string, tunFd int, cb Callback) {
    globalCB = cb
    logPath = filepath.Join(filesDir, "crash.log")
    loadSavedChunks(filepath.Join(filesDir, "chunks.jsonl"))
    loadTaggedIDs(filepath.Join(filesDir, "tagged_blocks.json"))
    cleanFlag := filepath.Join(filesDir, ".v126_clean")
    if _, err := os.Stat(cleanFlag); err != nil {
        _ = os.Remove(filepath.Join(filesDir, "liq_blocks.json"))
        _ = os.WriteFile(cleanFlag, []byte("1"), 0644)
    }
    loadLiqIDs(filepath.Join(filesDir, "liq_blocks.json"))
    hitsPath = filepath.Join(filesDir, "hits.json")
    diagPath = filepath.Join(filesDir, "diag.log")
    _ = os.WriteFile(diagPath, []byte("=== TrailSight PC Diag (Developed by Tangly2B) ===\n"), 0644)
    wpPath = filepath.Join(filesDir, "waypoints.json")
    initAI(filesDir)
    go startWebSocketServer(ctx)

    ts := loadOrAuthenticate(filesDir, cb)

    listener, err := minecraft.Listen("raknet", "127.0.0.1:19132")
    if err != nil {
        cb.OnStatus("Listen error: " + err.Error())
        Stop()
        return
    }
    defer listener.Close()

    go func() {
        l2, err := minecraft.Listen("raknet", "127.0.0.1:20132")
        if err != nil {
            return
        }
        defer l2.Close()
        go func() { <-ctx.Done(); _ = l2.Close() }()
        host, _, _ := net.SplitHostPort(targetAddr)
        t2 := net.JoinHostPort(host, "20132")
        for {
            c2, err := l2.Accept()
            if err != nil {
                if ctx.Err() != nil {
                    return
                }
                cb.OnStatus("20132 err: " + err.Error())
                continue
            }
            cb.OnStatus("Client accepted on 20132!")
            go handleSession(ctx, c2.(*minecraft.Conn), t2, ts, cb)
        }
    }()


    go func() {
        <-ctx.Done()
        _ = listener.Close()
    }()

    cb.OnStatus("TrailSight PC ready! Connect Minecraft to 127.0.0.1:19132 -> " + targetAddr + " in Minecraft Bedrock.")

    for {
        c, err := listener.Accept()
        if err != nil {
            if ctx.Err() != nil {
                return
            }
            cb.OnStatus("Accept err: " + err.Error())
            continue
        }
        cb.OnStatus("Client accepted! Dialing server...")
        go handleSession(ctx, c.(*minecraft.Conn), targetAddr, ts, cb)
    }
}

func handleSession(ctx context.Context, clientConn *minecraft.Conn, targetAddr string, ts oauth2.TokenSource, cb Callback) {
    defer func() {
        if r := recover(); r != nil {
            cb.OnStatus(fmt.Sprintf("Recovered: %v", r))
        }
    }()
    defer clientConn.Close()
    dialer := minecraft.Dialer{
        TokenSource: ts,
        ClientData:  clientConn.ClientData(),
    }
    serverConn, err := dialer.Dial("raknet", "http://"+targetAddr)
    if err != nil {
        serverConn, err = dialer.Dial("raknet", targetAddr)
    }
    if err != nil {
        serverConn, err = dialer.Dial("raknet", targetAddr)
    }
    if err != nil {
        cb.OnStatus("Dial error: " + err.Error())
        return
    }
    defer serverConn.Close()

    if err := serverConn.DoSpawnContext(ctx); err != nil {
        cb.OnStatus("Spawn error: " + err.Error())
        return
    }
    if err := clientConn.StartGame(serverConn.GameData()); err != nil {
        cb.OnStatus("StartGame error: " + err.Error())
        return
    }
    cb.OnStatus("Connected! Tracking chunks...")

    var px, pz float32
    dim := serverConn.GameData().Dimension
    sessionStartMs.Store(time.Now().UnixMilli())
    var posMu sync.RWMutex
    broadcastJSON(map[string]any{"type": "dim", "dim": dim})

    go func() {
        for {
            pk, err := clientConn.ReadPacket()
            if err != nil {
                return
            }
            if p, ok := pk.(*packet.MovePlayer); ok {
                posMu.Lock()
                px, pz = p.Position.X(), p.Position.Z()
                posMu.Unlock()
                lastPX.Store(int64(px)); lastPZ.Store(int64(pz))
                broadcastJSON(map[string]any{"type": "player", "x": px, "z": pz, "yaw": p.Yaw})
            } else if p, ok := pk.(*packet.PlayerAuthInput); ok {
                touchAIMove(int32(math.Floor(float64(p.Position.X())/16.0)), int32(math.Floor(float64(p.Position.Z())/16.0)))
                posMu.Lock()
                px, pz = p.Position.X(), p.Position.Z()
                posMu.Unlock()
                lastPX.Store(int64(px)); lastPZ.Store(int64(pz))
                broadcastJSON(map[string]any{"type": "player", "x": px, "z": pz, "yaw": p.Yaw})
            }
            if err := serverConn.WritePacket(pk); err != nil {
                return
            }
        }
    }()

    for {
        pk, err := serverConn.ReadPacket()
        if err != nil {
            return
        }
        now := time.Now().UnixMilli()

        switch p := pk.(type) {
        case *packet.ChangeDimension:
            dim = p.Dimension
            broadcastJSON(map[string]any{"type": "dim", "dim": dim})
        case *packet.NetworkChunkPublisherUpdate:
            touchPubUpdate()
        case *packet.LevelChunk:
            cx, cz := p.Position.X(), p.Position.Z()
            registerChunk(dim, cx, cz, now)
            if !p.CacheEnabled && len(p.RawPayload) > 8 && p.SubChunkCount > 0 && p.SubChunkCount <= 32 {
                if !loggedChunkMode.Swap(true) { nHex := 24; if len(p.RawPayload) < nHex { nHex = len(p.RawPayload) }; appendDiag(fmt.Sprintf("LC (%d,%d) cnt=%d bytes=%d hex=%x", cx, cz, p.SubChunkCount, len(p.RawPayload), p.RawPayload[:nHex])) }
                rawCopy := append([]byte(nil), p.RawPayload...)
                go scanLevelChunk(dim, cx, cz, p.SubChunkCount, rawCopy, now, cb)
            }
        case *packet.BlockActorData:
            if idVal, ok := p.NBTData["id"].(string); ok {
                cx := int32(math.Floor(float64(p.Position.X()) / 16))
                cz := int32(math.Floor(float64(p.Position.Z()) / 16))
                switch idVal {
                case "ShulkerBox", "EnderChest", "Beacon":
                    markChunkSpecial(dim, cx, cz, "stash", now)
                case "Bed":
                    markChunkSpecial(dim, cx, cz, "portal", now)
                case "Chest":
                    _, hasPX := p.NBTData["pairx"]
                    _, hasPZ := p.NBTData["pairz"]
                    if hasPX && hasPZ {
                        markChunkSpecial(dim, cx, cz, "stash", now)
                    }
                case "Barrel", "Hopper":
                    pk := fmt.Sprintf("%d:%d,%d,%d", dim, p.Position.X(), p.Position.Y(), p.Position.Z())
                    k := fmt.Sprintf("%d:%d,%d", dim, cx, cz)
                    mu.Lock()
                    if len(seenStorage) > 20000 { seenStorage = make(map[string]bool) }
                    if !seenStorage[pk] {
                        seenStorage[pk] = true
                        storageCounts[k]++
                    }
                    cnt := storageCounts[k]
                    mu.Unlock()
                    if cnt >= 4 {
                        markChunkSpecial(dim, cx, cz, "stash", now)
                    }
                }
            }
        case *packet.SubChunk:
            if !loggedChunkMode.Swap(true) && len(p.SubChunkEntries) > 0 {
                e0 := p.SubChunkEntries[0]
                cb.OnStatus(fmt.Sprintf("SC n=%d res=%d y=%d", len(p.SubChunkEntries), e0.Result, p.Position.Y()+int32(e0.Offset[1])))
            }
            for _, e := range p.SubChunkEntries {
                cx := p.Position.X() + int32(e.Offset[0])
                cz := p.Position.Z() + int32(e.Offset[2])
                registerChunk(dim, cx, cz, now)
                subY := p.Position.Y() + int32(e.Offset[1])
                if dim == 0 && subY == -1 && e.Result == 5 {
                    appendDiag(fmt.Sprintf("SEAM cliff at (%d,%d)", cx, cz))
        markChunkSpecial(dim, cx, cz, "ancient", now)
                }
                if e.Result == 1 {
                    if payload, ok := e.RawPayload.Value(); ok && len(payload) > 8 {
                        sy := p.Position.Y() + int32(e.Offset[1])
                        if payload[0] == 9 { sy = int32(int8(payload[2])) }
                        if sy == 4 {
                            pal := extractSubChunkPalette(payload)
                            p0 := uint32(0)
                            if len(pal) > 0 { p0 = pal[0] }
                            cb.OnStatus(fmt.Sprintf("subY=4 v=%d hm=%d p0=%d len=%d", payload[0], e.HeightMapType, p0, len(pal)))
                        }
                    }
                }
                if dim == 0 && e.Result == 1 {
                    if payload, ok := e.RawPayload.Value(); ok && len(payload) > 8 {
                        if payload[0] == 9 {
                            subY = int32(int8(payload[2]))
                        }
                        if subY == -4 && bedrockID.Load() == 0 {
                            if bid := extractFloorBedrockID(payload); bid != 0 {
                                bedrockID.Store(bid)
                                cb.OnStatus(fmt.Sprintf("Learned bedrock ID %d!", bid))
                            }
                        } else if subY == 0 {
                            if bid := bedrockID.Load(); bid != 0 && hasBedrockAboveY0(payload, bid) {
                                appendDiag(fmt.Sprintf("SEAM cliff at (%d,%d)", cx, cz))
        markChunkSpecial(dim, cx, cz, "ancient", now)
                            }
                        }
                    }
                }
                if payload, ok := e.RawPayload.Value(); ok && len(payload) > 4 {
                    ids := extractSubChunkPalette(payload)
                    if len(ids) > 0 {
                        mu.Lock()
                        hasTagged, hasLiq := false, false
                        for _, rid := range ids {
                            if taggedIDs[rid] { hasTagged = true }
                            if liqIDs[rid] { hasLiq = true }
                        }
                        mu.Unlock()
                        if hasTagged {
                            markChunkSpecial(dim, cx, cz, "highway", now)
                        } else if hasLiq {
                            recordUpdate(dim, cx, cz, now, 2)
                        } else if dim == 1 && len(ids) >= 14 {
                            recordUpdate(dim, cx, cz, now, 1)
                        }
                    }
                }
            }
        case *packet.UpdateBlock:
            if liqMode.Load() && p.NewBlockRuntimeID != 0 {
                liqMode.Store(false)
                mu.Lock()
                liqIDs[p.NewBlockRuntimeID] = true
                saveIDs(liqPath, liqIDs)
                mu.Unlock()
                broadcastJSON(map[string]any{"type": "liq", "enabled": false})
                cb.OnStatus(fmt.Sprintf("Tagged liquid ID %d!", p.NewBlockRuntimeID))
            }
            if tagMode.Load() && p.NewBlockRuntimeID != 0 {
                tagMode.Store(false)
                mu.Lock()
                taggedIDs[p.NewBlockRuntimeID] = true
                saveTaggedIDs()
                mu.Unlock()
                broadcastJSON(map[string]any{"type": "tag", "enabled": false})
                cb.OnStatus(fmt.Sprintf("Tagged block ID %d!", p.NewBlockRuntimeID))
            }
            bx, bz := float64(p.Position.X()), float64(p.Position.Z())
            posMu.RLock()
            dist := math.Hypot(bx-float64(px), bz-float64(pz))
            posMu.RUnlock()
            if dist >= 48 {

                recordUpdate(dim, int32(math.Floor(bx/16)), int32(math.Floor(bz/16)), now, 1)
            }
        case *packet.UpdateSubChunkBlocks:
            if len(p.Blocks) > 0 {
                bx, bz := float64(p.Position.X()), float64(p.Position.Z())
                posMu.RLock()
                dist := math.Hypot(bx-float64(px), bz-float64(pz))
                posMu.RUnlock()
                if dist >= 48 {
                    recordUpdate(dim, int32(math.Floor(bx/16)), int32(math.Floor(bz/16)), now, len(p.Blocks))
                }
            }
        }

        if err := clientConn.WritePacket(pk); err != nil {
            return
        }
    }
}

func registerChunk(dim, cx, cz int32, now int64) {
    key := fmt.Sprintf("%d:%d,%d", dim, cx, cz)
    mu.Lock()
    defer mu.Unlock()
    if c, ok := chunks[key]; ok {
        c.LoadedAt = now
        return
    }
    status := "old"
    c := &Chunk{Dim: dim, CX: cx, CZ: cz, Status: status, LoadedAt: now, FirstSeenAt: now}
    chunks[key] = c
    appendChunk(c)
    broadcastJSON(map[string]any{"type": "chunk", "data": c})

    if afkEnabled.Load() && now-sessionStartMs.Load() > 10000 {
        if status == "new" {
            sawNewInAFK.Store(true)
            oldStreak.Store(0)
        } else if sawNewInAFK.Load() {
            if oldStreak.Add(1) >= 6 && now-lastAlertMs.Load() > 15000 {
                lastAlertMs.Store(now)
                oldStreak.Store(0)
                appendHit(dim, lastPX.Load(), lastPZ.Load(), "AFK Trail")
                if globalCB != nil {
                    globalCB.OnAlert(fmt.Sprintf("Rendered chunks found near %d, %d!", lastPX.Load(), lastPZ.Load()))
                }
            }
        }
    }
}

func recordUpdate(dim, cx, cz int32, now int64, count int) {
    key := fmt.Sprintf("%d:%d,%d", dim, cx, cz)
    mu.Lock()
    defer mu.Unlock()
    c, ok := chunks[key]
    if !ok || c.Status == "ancient" || c.Status == "stash" || c.Status == "portal" || c.Status == "highway" || now-c.LoadedAt > 3500 || (c.FirstSeenAt > 0 && now-c.FirstSeenAt > 10000) {
        return
    }
    c.Updates += count
    reqUpdates := 1
    if c.Updates >= reqUpdates && c.Status != "new" {
        sawNewInAFK.Store(true)
        oldStreak.Store(0)
        c.Status = "new"
        appendChunk(c)
        go teachAIRedVirgin(dim, cx, cz)
        broadcastJSON(map[string]any{"type": "chunk", "data": c})
        for dx := int32(-2); dx <= 2; dx++ {
            for dz := int32(-2); dz <= 2; dz++ {
                hKey := fmt.Sprintf("%d:%d,%d", dim, cx+dx, cz+dz)
                if h, ok := chunks[hKey]; ok && h.Status == "old" && now-h.LoadedAt <= 4000 {
                    redNb := 0
                    for _, d := range [4][2]int32{{1, 0}, {-1, 0}, {0, 1}, {0, -1}} {
                        if n2, ok2 := chunks[fmt.Sprintf("%d:%d,%d", dim, cx+dx+d[0], cz+dz+d[1])]; ok2 && (n2.Status == "new" || n2.Status == "new_bleed") {
                            redNb++
                        }
                    }
                    if redNb >= 3 {
                        h.Status = "new"
                        appendChunk(h)
                        broadcastJSON(map[string]any{"type": "chunk", "data": h})
                    }
                }
            }
        }

    }
}

var binPath string

func loadSavedChunks(path string) {
    binPath = strings.TrimSuffix(path, ".jsonl") + ".bin"
    f, err := os.OpenFile(binPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
    if err != nil {
        return
    }
    saveFile = f
    var rec [10]byte
    for {
        if _, err := io.ReadFull(f, rec[:]); err != nil {
            break
        }
        dim := int32(int8(rec[0]))
        cx := int32(binary.LittleEndian.Uint32(rec[1:5]))
        cz := int32(binary.LittleEndian.Uint32(rec[5:9]))
        st := "old"
        switch rec[9] {
        case 1:
            st = "new"
        case 2:
            st = "stash"
        case 3:
            st = "highway"
        case 4:
            st = "portal"
        case 5:
            st = "ancient"
        case 7:
            st = "ai_trail"
        case 8:
            st = "explored"
        case 6:
            st = "new_bleed"
        }
        chunks[fmt.Sprintf("%d:%d,%d", dim, cx, cz)] = &Chunk{
            Dim: dim, CX: cx, CZ: cz, Status: st, FirstSeenAt: 1,
        }
    }
}

func appendChunk(c *Chunk) {
    if saveFile == nil {
        return
    }
    var rec [10]byte
    rec[0] = byte(int8(c.Dim))
    binary.LittleEndian.PutUint32(rec[1:5], uint32(c.CX))
    binary.LittleEndian.PutUint32(rec[5:9], uint32(c.CZ))
    switch c.Status {
    case "new":
        rec[9] = 1
    case "stash":
        rec[9] = 2
    case "highway":
        rec[9] = 3
    case "portal":
        rec[9] = 4
    case "ancient":
        rec[9] = 5
    case "new_bleed":
        rec[9] = 6
    case "ai_trail":
        rec[9] = 7
        case "explored":
            rec[9] = 8

    }
    _, _ = saveFile.Write(rec[:])
}

func compactChunks() {
    if binPath == "" {
        return
    }
    mu.Lock()
    defer mu.Unlock()
    tmp := binPath + ".tmp"
    f, err := os.Create(tmp)
    if err != nil {
        return
    }
    var rec [10]byte
    for _, c := range chunks {
        rec[0] = byte(int8(c.Dim))
        binary.LittleEndian.PutUint32(rec[1:5], uint32(c.CX))
        binary.LittleEndian.PutUint32(rec[5:9], uint32(c.CZ))
        switch c.Status {
        case "new":
            rec[9] = 1
        case "stash":
            rec[9] = 2
        case "highway":
            rec[9] = 3
        case "portal":
            rec[9] = 4
        case "ancient":
            rec[9] = 5
        case "new_bleed":
            rec[9] = 6
        case "ai_trail":
            rec[9] = 7
        case "explored":
            rec[9] = 8
        default:
            rec[9] = 0
        }
        _, _ = f.Write(rec[:])
    }
    _ = f.Close()
    if saveFile != nil {
        _ = saveFile.Close()
    }
    _ = os.Rename(tmp, binPath)
    saveFile, _ = os.OpenFile(binPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
}

func GetChunksJSON(filesDir string) string {
    mu.Lock()
    if len(chunks) == 0 {
        mu.Unlock()
        loadSavedChunks(filepath.Join(filesDir, "chunks.jsonl"))
    loadTaggedIDs(filepath.Join(filesDir, "tagged_blocks.json"))
    cleanFlag := filepath.Join(filesDir, ".v126_clean")
    if _, err := os.Stat(cleanFlag); err != nil {
        _ = os.Remove(filepath.Join(filesDir, "liq_blocks.json"))
        _ = os.WriteFile(cleanFlag, []byte("1"), 0644)
    }
    loadLiqIDs(filepath.Join(filesDir, "liq_blocks.json"))
    hitsPath = filepath.Join(filesDir, "hits.json")
    diagPath = filepath.Join(filesDir, "diag.log")
    _ = os.WriteFile(diagPath, []byte("=== TrailSight PC Diag (Developed by Tangly2B) ===\n"), 0644)
    wpPath = filepath.Join(filesDir, "waypoints.json")
        mu.Lock()
    }
    list := make([]*Chunk, 0, len(chunks))
    for _, c := range chunks {
        list = append(list, c)
    }
    mu.Unlock()
    b, err := json.Marshal(list)
    if err != nil {
        return "[]"
    }
    return string(b)
}

func startWebSocketServer(ctx context.Context) {
    mux := http.NewServeMux()
    mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
        conn, err := upgrader.Upgrade(w, r, nil)
        if err != nil {
            return
        }
        mu.Lock()
        list := make([]*Chunk, 0, len(chunks))
        for _, c := range chunks {
            list = append(list, c)
        }
        mu.Unlock()
        wsMu.Lock()
        clients[conn] = true
        _ = conn.WriteJSON(map[string]any{"type": "init", "chunks": list, "afk": afkEnabled.Load()})
        wsMu.Unlock()

        go func(c *websocket.Conn) {
            for {
                _, msg, err := c.ReadMessage()
                if err != nil {
                    return
                }
                if string(msg) == "liq" {
                    next := !liqMode.Load()
                    liqMode.Store(next)
                    broadcastJSON(map[string]any{"type": "liq", "enabled": next})
                } else if string(msg) == "tag" {
                    next := !tagMode.Load()
                    tagMode.Store(next)
                    broadcastJSON(map[string]any{"type": "tag", "enabled": next})
                } else if string(msg) == "afk_on" {
                    afkEnabled.Store(true)
                    sawNewInAFK.Store(false)
                    oldStreak.Store(0)
                    broadcastJSON(map[string]any{"type": "afk", "enabled": true})
                } else if string(msg) == "afk_off" {
                    afkEnabled.Store(false)
                    broadcastJSON(map[string]any{"type": "afk", "enabled": false})
                } else if string(msg) == "clear" {
                    mu.Lock()
                    chunks = make(map[string]*Chunk)
                    if saveFile != nil {
                        _ = saveFile.Close()
                        saveFile = nil
                    }
                    if binPath != "" {
                        _ = os.Remove(binPath)
                        saveFile, _ = os.OpenFile(binPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
                    }
                    mu.Unlock()
                    broadcastJSON(map[string]any{"type": "clear"})
                }
            }
        }(conn)
    })
    srv := &http.Server{Addr: "127.0.0.1:8080", Handler: mux}
    go func() {
        <-ctx.Done()
        _ = srv.Close()
    }()
    _ = srv.ListenAndServe()
}

func broadcastJSON(v any) {
    wsMu.Lock()
    defer wsMu.Unlock()
    for conn := range clients {
        if err := conn.WriteJSON(v); err != nil {
            _ = conn.Close()
            delete(clients, conn)
        }
    }
}

func loadOrAuthenticate(filesDir string, cb Callback) oauth2.TokenSource {
    tokenPath := filepath.Join(filesDir, "xbox_token.json")
    tok := new(oauth2.Token)
    if b, err := os.ReadFile(tokenPath); err == nil && json.Unmarshal(b, tok) == nil {
        return auth.RefreshTokenSource(tok)
    }

    oldStdout := os.Stdout
    r, w, err := os.Pipe()
    if err == nil {
        os.Stdout = w
        go func() {
            scanner := bufio.NewScanner(r)
            for scanner.Scan() {
                line := scanner.Text()
                fields := strings.Fields(line)
                code := line
                if len(fields) > 0 {
                    code = strings.TrimSuffix(fields[len(fields)-1], ".")
                }
                cb.OnAuthCode("https://www.microsoft.com/link", code)
            }
        }()
    }

    t, authErr := auth.RequestLiveToken()

    if err == nil {
        os.Stdout = oldStdout
        _ = w.Close()
        _ = r.Close()
    }

    if authErr != nil {
        cb.OnStatus("Auth failed: " + authErr.Error())
        return auth.TokenSource
    }
    if b, err := json.Marshal(t); err == nil {
        _ = os.WriteFile(tokenPath, b, 0600)
    }
    return auth.RefreshTokenSource(t)
}

func markChunkSpecial(dim, cx, cz int32, st string, now int64) {
    key := fmt.Sprintf("%d:%d,%d", dim, cx, cz)
    mu.Lock()
    defer mu.Unlock()
    c, ok := chunks[key]
    if !ok {
        c = &Chunk{Dim: dim, CX: cx, CZ: cz, Status: st, LoadedAt: now, FirstSeenAt: now}
        chunks[key] = c
    } else if st == "ai_trail" && (c.Status == "new" || c.Status == "new_bleed" || c.Status == "ancient" || c.Status == "portal" || c.Status == "highway" || c.Status == "explored") {
        return
    } else if c.Status == "stash" || c.Status == st {
        return
    } else {
        c.Status = st
    }
    appendChunk(c)
    if st == "stash" || st == "portal" {
        appendHit(dim, int64(cx)*16+8, int64(cz)*16+8, strings.ToUpper(st))
    }
    broadcastJSON(map[string]any{"type": "chunk", "data": c})
}

func loadLiqIDs(path string) {
    liqPath = path
    b, err := os.ReadFile(path)
    if err != nil { return }
    var list []uint32
    if json.Unmarshal(b, &list) == nil {
        mu.Lock()
        for _, id := range list { liqIDs[id] = true }
        mu.Unlock()
    }
}

func saveIDs(path string, m map[uint32]bool) {
    if path == "" { return }
    list := make([]uint32, 0, len(m))
    for id := range m { list = append(list, id) }
    if b, err := json.Marshal(list); err == nil { _ = os.WriteFile(path, b, 0644) }
}

func appendHit(dim int32, x, z int64, label string) {
    if hitsPath == "" { return }
    var list []Hit
    if b, err := os.ReadFile(hitsPath); err == nil { _ = json.Unmarshal(b, &list) }
    list = append(list, Hit{Time: time.Now().Format("15:04"), Dim: dim, X: x, Z: z, Label: label})
    if len(list) > 200 { list = list[len(list)-200:] }
    if b, err := json.Marshal(list); err == nil { _ = os.WriteFile(hitsPath, b, 0644) }
}

func GetHitsJSON(filesDir string) string {
    if b, err := os.ReadFile(filepath.Join(filesDir, "hits.json")); err == nil { return string(b) }
    return "[]"
}

func GetWaypointsJSON(filesDir string) string {
    if b, err := os.ReadFile(filepath.Join(filesDir, "waypoints.json")); err == nil { return string(b) }
    return "[]"
}

func AddWaypoint(filesDir string, dim int, x int, z int, name string) string {
    p := filepath.Join(filesDir, "waypoints.json")
    var list []Waypoint
    if b, err := os.ReadFile(p); err == nil { _ = json.Unmarshal(b, &list) }
    list = append(list, Waypoint{Dim: int32(dim), X: int64(x), Z: int64(z), Name: name})
    b, err := json.Marshal(list)
    if err != nil { return "[]" }
    _ = os.WriteFile(p, b, 0644)
    return string(b)
}

func loadTaggedIDs(path string) {
    tagPath = path
    b, err := os.ReadFile(path)
    if err != nil {
        return
    }
    var list []uint32
    if json.Unmarshal(b, &list) == nil {
        mu.Lock()
        for _, id := range list {
            taggedIDs[id] = true
        }
        mu.Unlock()
    }
}

func saveTaggedIDs() {
    if tagPath == "" {
        return
    }
    list := make([]uint32, 0, len(taggedIDs))
    for id := range taggedIDs {
        list = append(list, id)
    }
    if b, err := json.Marshal(list); err == nil {
        _ = os.WriteFile(tagPath, b, 0644)
    }
}

func extractSubChunkPalette(b []byte) []uint32 {
    if len(b) < 3 {
        return nil
    }
    ver := b[0]
    pos := 2
    if ver == 9 {
        pos = 3
    } else if ver != 8 {
        return nil
    }
    if pos >= len(b) {
        return nil
    }
    header := b[pos]
    pos++
    bits := int(header >> 1)
    if bits == 0 {
        val, n := binary.Varint(b[pos:])
        if n <= 0 {
            return nil
        }
        return []uint32{uint32(val)}
    }
    if bits > 16 {
        return nil
    }
    perWord := 32 / bits
    if perWord == 0 {
        return nil
    }
    words := (4096 + perWord - 1) / perWord
    pos += words * 4
    if pos >= len(b) {
        return nil
    }
    palLen, n := binary.Varint(b[pos:])
    if n <= 0 || palLen < 0 || palLen > 4096 {
        return nil
    }
    pos += n
    res := make([]uint32, 0, palLen)
    for i := int64(0); i < palLen && pos < len(b); i++ {
        rid, k := binary.Varint(b[pos:])
        if k <= 0 {
            break
        }
        pos += k
        res = append(res, uint32(rid))
    }
    return res
}

func ResetTags(filesDir string) {
    mu.Lock()
    taggedIDs = make(map[uint32]bool)
    liqIDs = make(map[uint32]bool)
    mu.Unlock()
    _ = os.Remove(filepath.Join(filesDir, "tagged_blocks.json"))
    _ = os.Remove(filepath.Join(filesDir, "liq_blocks.json"))
}

func extractFloorBedrockID(b []byte) uint32 {
    if len(b) < 8 {
        return 0
    }
    pos := 2
    if b[0] == 9 {
        pos = 3
    } else if b[0] != 8 {
        return 0
    }
    if pos >= len(b) {
        return 0
    }
    bits := int(b[pos] >> 1)
    pos++
    if bits <= 0 || bits > 16 || pos+4 > len(b) {
        return 0
    }
    firstWord := binary.LittleEndian.Uint32(b[pos : pos+4])
    idx := int(firstWord & ((1 << bits) - 1))
    pal := extractSubChunkPalette(b)
    if idx >= 0 && idx < len(pal) {
        return pal[idx]
    }
    return 0
}

func hasBedrockAboveY0(b []byte, bid uint32) bool {
    pal := extractSubChunkPalette(b)
    if len(pal) == 0 {
        return false
    }
    targetIdx := -1
    for i, rid := range pal {
        if rid == bid {
            targetIdx = i
            break
        }
    }
    if targetIdx < 0 {
        return false
    }
    pos := 2
    if b[0] == 9 {
        pos = 3
    } else if b[0] != 8 {
        return false
    }
    if pos >= len(b) {
        return false
    }
    bits := int(b[pos] >> 1)
    pos++
    if bits == 0 {
        return targetIdx == 0
    }
    if bits > 16 {
        return false
    }
    perWord := 32 / bits
    if perWord == 0 {
        return false
    }
    mask := uint32((1 << bits) - 1)
    for x := 0; x < 16; x++ {
        for z := 0; z < 16; z++ {
            for y := 1; y <= 4; y++ {
                blkIdx := (x << 8) | (z << 4) | y
                wordIdx := blkIdx / perWord
                bitOff := (blkIdx % perWord) * bits
                byteOff := pos + wordIdx*4
                if byteOff+4 > len(b) {
                    return false
                }
                w := binary.LittleEndian.Uint32(b[byteOff : byteOff+4])
                if int((w>>bitOff)&mask) == targetIdx {
                    return true
                }
            }
        }
    }
    return false
}

var loggedLCDetail atomic.Bool
func scanLevelChunk(dim, cx, cz int32, cnt uint32, b []byte, now int64, cb Callback) {
    pos := 0
    detail := cnt >= 7 && !loggedLCDetail.Swap(true)
    var edges ChunkEdges
    maxBits, fmtFlags := 0, 0
    var trace strings.Builder
    for i := uint32(0); i < cnt && pos+3 < len(b); i++ {
        startPos := pos
        ver := b[pos]
        if ver == 8 { fmtFlags |= 1 }
        if ver != 8 && ver != 9 {
            if detail { appendDiag(fmt.Sprintf("STOP i=%d bad ver=%d (%s)", i, ver, trace.String())) }
            return
        }
        numStorages := int(b[pos+1])
        if numStorages >= 2 { fmtFlags |= 2 }
        pos += 2
        subY := int32(i) - 4
        if ver == 9 {
            if pos >= len(b) {
                return
            }
            subY = int32(int8(b[pos]))
            pos++
        }
        var pal []uint32
        for s := 0; s < numStorages && pos < len(b); s++ {
            header := b[pos]
            pos++
            bits := int(header >> 1)
            if bits <= 16 && bits > maxBits { maxBits = bits }
            if bits == 0 {
                val, n := binary.Varint(b[pos:])
                if n <= 0 {
                    return
                }
                pos += n
                if s == 0 {
                    pal = []uint32{uint32(val)}
                    if subY >= 6 && airID.Load() == 0 {
                        airID.Store(uint32(val))
                    }
                }
            } else if bits <= 16 {
                perWord := 32 / bits
                if perWord == 0 {
                    return
                }
                words := (4096 + perWord - 1) / perWord
                pos += words * 4
                if pos >= len(b) {
                    return
                }
                palLen, n := binary.Varint(b[pos:])
                if n <= 0 || palLen < 0 || palLen > 4096 {
                    return
                }
                pos += n
                layerPal := make([]uint32, 0, palLen)
                for j := int64(0); j < palLen && pos < len(b); j++ {
                    rid, k := binary.Varint(b[pos:])
                    if k <= 0 {
                        return
                    }
                    pos += k
                    layerPal = append(layerPal, uint32(rid))
                }
                if s == 0 {
                    pal = layerPal
                }
            } else if bits == 127 {
                continue
            } else {
                if detail { appendDiag(fmt.Sprintf("STOP i=%d s=%d bits=%d pos=%d (%s)", i, s, bits, pos, trace.String())) }
                return
            }
        }
        if (subY == 2 || subY == 3) && len(pal) > 0 && now-lastPalLogMs.Load() > 2500 {
            lastPalLogMs.Store(now)
            p1 := uint32(0); if len(pal) > 1 { p1 = pal[1] }
            appendDiag(fmt.Sprintf("(%d,%d) y=%d v=%d st=%d p0=%d p1=%d len=%d", cx, cz, subY, ver, numStorages, pal[0], p1, len(pal)))
        }
        if len(pal) > 0 {
            mu.Lock()
            hasTagged, hasLiq := false, false
            for _, rid := range pal {
                if taggedIDs[rid] { hasTagged = true }
                if liqIDs[rid] { hasLiq = true }
            }
            mu.Unlock()
            if hasTagged {
                markChunkSpecial(dim, cx, cz, "highway", now)
            } else if hasLiq {
                recordUpdate(dim, cx, cz, now, 2)
            } else if dim == 1 && len(pal) >= 14 {
                recordUpdate(dim, cx, cz, now, 1)
            }
            if dim == 0 && subY >= 6 && airID.Load() == 0 {
                if aid := extractSkyAirID(b[startPos:pos]); aid != 0 {
                    airID.Store(aid)
                    appendDiag(fmt.Sprintf("Learned airID=%d at y=%d", aid, subY))
                }
            }
            if (dim == 0 && subY >= 2 && subY <= 7) || (dim == 1 && subY >= 2 && subY <= 6) {
                if aid := airID.Load(); aid != 0 {
                    updateEdges(&edges, b[startPos:pos], subY, aid)
                }
            }
            if dim == 0 && subY == -4 && bedrockID.Load() == 0 {
                if bid := extractFloorBedrockID(b[startPos:pos]); bid != 0 {
                    bedrockID.Store(bid)
                    cb.OnStatus(fmt.Sprintf("Learned bedrock ID %d!", bid))
                }
            } else if dim == 0 && subY == 0 {
                if bid := bedrockID.Load(); bid != 0 && hasBedrockAboveY0(b[startPos:pos], bid) {
                    appendDiag(fmt.Sprintf("SEAM cliff at (%d,%d)", cx, cz))
        markChunkSpecial(dim, cx, cz, "ancient", now)
                }
            }
        }
    }
    if detail { appendDiag("LC trace: " + trace.String()) }
    isSeam := false
    if (dim == 0 || dim == 1) && airID.Load() != 0 {
        isSeam = checkSeamAndSave(dim, cx, cz, &edges, now)
    }
    tailBytes := len(b) - pos
    if tailBytes < 0 { tailBytes = 0 }
    isAI, patAlert := processChunkAI(dim, cx, cz, len(b), int(cnt), tailBytes, maxBits, fmtFlags, isSeam)
    if isAI {
        markChunkSpecial(dim, cx, cz, "ai_trail", now)
    }
    _ = patAlert // AI trail notifications muted
}

func appendDiag(line string) {
    if diagPath == "" { return }
    diagMu.Lock(); defer diagMu.Unlock()
    if f, err := os.OpenFile(diagPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644); err == nil {
        _, _ = f.WriteString(time.Now().Format("15:04:05 ") + line + "\n"); _ = f.Close()
    }
}

func updateEdges(ed *ChunkEdges, b []byte, subY int32, aid uint32) {
    pal := extractSubChunkPalette(b)
    if len(pal) == 0 { return }
    airIdx := -1
    for i, rid := range pal {
        if rid == aid { airIdx = i; break }
    }
    pos := 2
    if b[0] == 9 { pos = 3 } else if b[0] != 8 { return }
    if pos >= len(b) { return }
    bits := int(b[pos] >> 1); pos++
    if bits == 0 {
        if airIdx == 0 { return }
        top := int16(subY*16 + 15)
        for i := 0; i < 16; i++ {
            if top > ed.N[i] { ed.N[i] = top; ed.NB[i] = pal[0] }
            if top > ed.S[i] { ed.S[i] = top; ed.SB[i] = pal[0] }
            if top > ed.W[i] { ed.W[i] = top; ed.WB[i] = pal[0] }
            if top > ed.E[i] { ed.E[i] = top; ed.EB[i] = pal[0] }
            if subY == 2 || subY == 3 {
                if top > ed.ND[i] { ed.ND[i] = top }
                if top > ed.SD[i] { ed.SD[i] = top }
                if top > ed.WD[i] { ed.WD[i] = top }
                if top > ed.ED[i] { ed.ED[i] = top }
            }
        }
        return
    }
    if bits > 16 { return }
    perWord := 32 / bits
    if perWord == 0 { return }
    mask := uint32((1 << bits) - 1)
    checkCol := func(x, z int, slot *int16, bSlot *uint32, dSlot *int16) {
        for y := 15; y >= 0; y-- {
            blkIdx := (x << 8) | (z << 4) | y
            byteOff := pos + (blkIdx/perWord)*4
            if byteOff+4 > len(b) { return }
            w := binary.LittleEndian.Uint32(b[byteOff : byteOff+4])
            pIdx := int((w >> ((blkIdx % perWord) * bits)) & mask)
            if pIdx != airIdx && pIdx < len(pal) {
                h := int16(subY*16 + int32(y))
                if h > *slot { *slot = h; *bSlot = pal[pIdx] }
                if (subY == 2 || subY == 3) && h > *dSlot { *dSlot = h }
                return
            }
        }
    }
    for i := 0; i < 16; i++ {
        checkCol(i, 0, &ed.N[i], &ed.NB[i], &ed.ND[i])
        checkCol(i, 15, &ed.S[i], &ed.SB[i], &ed.SD[i])
        checkCol(0, i, &ed.W[i], &ed.WB[i], &ed.WD[i])
        checkCol(15, i, &ed.E[i], &ed.EB[i], &ed.ED[i])
    }
}

func seamDiff(dim int32, a, b [16]int16, ab, bb [16]uint32, ad, bd [16]int16) bool {
    minJump := 5
    if dim == 1 { minJump = 12 }
    jumps, blkDiff, deepDiff := 0, 0, 0
    for i := 0; i < 16; i++ {
        if a[i] != 0 && b[i] != 0 {
            d := int(a[i]) - int(b[i])
            if d < 0 { d = -d }
            if d >= minJump { jumps++ }
            if ab[i] != 0 && bb[i] != 0 && ab[i] != bb[i] && d <= 1 {
                blkDiff++
            }
        }
        if ad[i] != 0 && bd[i] != 0 {
            dd := int(ad[i]) - int(bd[i])
            if dd < 0 { dd = -dd }
            if dd >= minJump { deepDiff++ }
        }
    }
    return jumps >= 14 || blkDiff >= 15 || deepDiff >= 14
}

func checkSeamAndSave(dim, cx, cz int32, ed *ChunkEdges, now int64) bool {
    k := fmt.Sprintf("%d:%d,%d", dim, cx, cz)
    mu.Lock()
    if len(edgeMap) > 2500 { edgeMap = make(map[string]*ChunkEdges) }
    edgeMap[k] = ed
    nNb := edgeMap[fmt.Sprintf("%d:%d,%d", dim, cx, cz-1)]
    sNb := edgeMap[fmt.Sprintf("%d:%d,%d", dim, cx, cz+1)]
    wNb := edgeMap[fmt.Sprintf("%d:%d,%d", dim, cx-1, cz)]
    eNb := edgeMap[fmt.Sprintf("%d:%d,%d", dim, cx+1, cz)]
    mu.Unlock()
    if (nNb != nil && seamDiff(dim, ed.N, nNb.S, ed.NB, nNb.SB, ed.ND, nNb.SD)) ||
       (sNb != nil && seamDiff(dim, ed.S, sNb.N, ed.SB, sNb.NB, ed.SD, sNb.ND)) ||
       (wNb != nil && seamDiff(dim, ed.W, wNb.E, ed.WB, wNb.EB, ed.WD, ed.ED)) ||
       (eNb != nil && seamDiff(dim, ed.E, eNb.W, ed.EB, eNb.WB, ed.ED, eNb.WD)) {
        appendDiag(fmt.Sprintf("SEAM cliff at (%d,%d)", cx, cz))
        markChunkSpecial(dim, cx, cz, "ancient", now)
        return true
    }
    return false
}

func extractSkyAirID(b []byte) uint32 {
    pal := extractSubChunkPalette(b)
    if len(pal) == 0 { return 0 }
    pos := 2
    if b[0] == 9 { pos = 3 } else if b[0] != 8 { return 0 }
    if pos >= len(b) { return 0 }
    bits := int(b[pos] >> 1); pos++
    if bits == 0 { return pal[0] }
    if bits > 16 { return 0 }
    perWord := 32 / bits
    if perWord == 0 { return 0 }
    // (x=0, z=0, y=15) is index 15 (top of the subchunk)
    byteOff := pos + (15/perWord)*4
    if byteOff+4 > len(b) { return 0 }
    w := binary.LittleEndian.Uint32(b[byteOff : byteOff+4])
    idx := int((w >> ((15 % perWord) * bits)) & uint32((1<<bits)-1))
    if idx >= 0 && idx < len(pal) { return pal[idx] }
    return 0
}

func EditChunks(filesDir string, dim int, cx int, cz int, radius int, action string) string {
    mu.Lock()
    for dx := -radius; dx <= radius; dx++ {
        for dz := -radius; dz <= radius; dz++ {
            k := fmt.Sprintf("%d:%d,%d", dim, cx+dx, cz+dz)
            if c, ok := chunks[k]; ok {
                if action == "explored" {
                    c.Status = "explored"
                } else if action == "clear_fp" {
                    if c.Status == "ai_trail" || c.Status == "ancient" || c.Status == "new" || c.Status == "new_bleed" || c.Status == "stash" || c.Status == "portal" || c.Status == "highway" {
                        c.Status = "old"
                    }
                }
            }
        }
    }
    mu.Unlock()
    compactChunks()
    return "ok"
}

var seenStorage = make(map[string]bool)
