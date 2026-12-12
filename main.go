package main

import (
    "context"
    "embed"
    "fmt"
    "io/fs"
    "net/http"
    "os"
    "os/exec"
    "runtime"
    "strconv"
    "strings"
)

//go:embed web/*
var webFS embed.FS

type consoleCB struct{}

func (consoleCB) OnStatus(msg string) {
    fmt.Println("[TrailSight]", msg)
}
func (consoleCB) OnAuthCode(url, code string) {
    fmt.Printf("\n=== Xbox Sign-In ===\nOpen: %s\nCode: %s\n====================\n\n", url, code)
}
func (consoleCB) OnAlert(msg string) {
    fmt.Println("[ALERT]", msg)
}

func main() {
    target := "2b2tpe.org:19132"
    if len(os.Args) > 1 && strings.TrimSpace(os.Args[1]) != "" {
        target = strings.TrimSpace(os.Args[1])
    }
    dataDir := "./data"
    _ = os.MkdirAll(dataDir, 0755)

    fmt.Println("==========================================")
    fmt.Println("  TrailSight PC v1.0")
    fmt.Println("  Developed by Tangly2B")
    fmt.Println("==========================================")
    fmt.Println("Target server:", target)
    fmt.Println("Local proxy:   127.0.0.1:19132")
    fmt.Println("Map UI:        http://127.0.0.1:8081/")
    fmt.Println("Overlay UI:    http://127.0.0.1:8081/overlay.html")
    fmt.Println("")
    fmt.Println("Quick Setup:")
    fmt.Println("  1) First time only, run in PowerShell (Admin):")
    fmt.Println("     CheckNetIsolation LoopbackExempt -a -n=\"Microsoft.MinecraftUWP_8wekyb3d8bbwe\"")
    fmt.Println("  2) Sign in via the official microsoft.com/link code below.")
    fmt.Println("     (Token stays strictly local in ./data/xbox_token.json)")
    fmt.Println("  3) In Minecraft Bedrock, add server 127.0.0.1 port 19132 and join.")
    fmt.Println("")

    ctx := context.Background()
    go runAll(ctx, target, dataDir, 0, consoleCB{})

    mux := http.NewServeMux()
    sub, _ := fs.Sub(webFS, "web")
    mux.Handle("/", http.FileServer(http.FS(sub)))
    mux.HandleFunc("/api/chunks", func(w http.ResponseWriter, r *http.Request) {
        w.Header().Set("Content-Type", "application/json")
        _, _ = w.Write([]byte(GetChunksJSON(dataDir)))
    })
    mux.HandleFunc("/api/hits", func(w http.ResponseWriter, r *http.Request) {
        w.Header().Set("Content-Type", "application/json")
        _, _ = w.Write([]byte(GetHitsJSON(dataDir)))
    })
    mux.HandleFunc("/api/waypoints", func(w http.ResponseWriter, r *http.Request) {
        w.Header().Set("Content-Type", "application/json")
        _, _ = w.Write([]byte(GetWaypointsJSON(dataDir)))
    })
    mux.HandleFunc("/api/ai-stats", func(w http.ResponseWriter, r *http.Request) {
        w.Header().Set("Content-Type", "application/json")
        _, _ = w.Write([]byte(GetAIStatsJSON()))
    })
    mux.HandleFunc("/api/ai-mode", func(w http.ResponseWriter, r *http.Request) {
        m, _ := strconv.Atoi(r.URL.Query().Get("mode"))
        SetAITrainMode(m)
        _, _ = w.Write([]byte("ok"))
    })
    mux.HandleFunc("/api/edit", func(w http.ResponseWriter, r *http.Request) {
        q := r.URL.Query()
        d, _ := strconv.Atoi(q.Get("dim"))
        cx, _ := strconv.Atoi(q.Get("cx"))
        cz, _ := strconv.Atoi(q.Get("cz"))
        rad, _ := strconv.Atoi(q.Get("rad"))
        _, _ = w.Write([]byte(EditChunks(dataDir, d, cx, cz, rad, q.Get("action"))))
    })

    if runtime.GOOS == "windows" {
        _ = exec.Command("rundll32", "url.dll,FileProtocolHandler", "http://127.0.0.1:8081/map_viewer.html").Start()
    }
    if err := http.ListenAndServe("127.0.0.1:8081", mux); err != nil {
        fmt.Println("HTTP err:", err)
    }
}
