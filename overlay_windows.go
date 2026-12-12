//go:build windows

package main

import (
    "os"
    "os/exec"
    "path/filepath"
    "strings"
    "syscall"
    "time"
    "unsafe"
)

var (
    user32             = syscall.NewLazyDLL("user32.dll")
    procEnumWindows    = user32.NewProc("EnumWindows")
    procGetWindowTextW = user32.NewProc("GetWindowTextW")
    procSetWindowPos   = user32.NewProc("SetWindowPos")
)

const (
    hwndTopMost   = ^uintptr(0)
    swpNoMove     = 0x0002
    swpNoSize     = 0x0001
    swpShowWindow = 0x0040
)

func findBrowser() string {
    cands := []string{
        filepath.Join(os.Getenv("ProgramFiles(x86)"), "Microsoft", "Edge", "Application", "msedge.exe"),
        filepath.Join(os.Getenv("ProgramFiles"), "Microsoft", "Edge", "Application", "msedge.exe"),
        filepath.Join(os.Getenv("ProgramFiles"), "Google", "Chrome", "Application", "chrome.exe"),
        filepath.Join(os.Getenv("ProgramFiles(x86)"), "Google", "Chrome", "Application", "chrome.exe"),
    }
    for _, p := range cands {
        if _, err := os.Stat(p); err == nil {
            return p
        }
    }
    return ""
}

func launchFloatingUI() {
    b := findBrowser()
    if b != "" {
        _ = exec.Command(b, "--app=http://127.0.0.1:8081/overlay.html", "--window-size=280,300").Start()
        go pinTopMost("TrailSight Radar")
    } else {
        _ = exec.Command("rundll32", "url.dll,FileProtocolHandler", "http://127.0.0.1:8081/map_viewer.html").Start()
    }
}

func pinTopMost(match string) {
    cb := syscall.NewCallback(func(hwnd uintptr, lparam uintptr) uintptr {
        buf := make([]uint16, 256)
        n, _, _ := procGetWindowTextW.Call(hwnd, uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)))
        if n > 0 {
            t := syscall.UTF16ToString(buf[:n])
            if strings.Contains(t, match) {
                _, _, _ = procSetWindowPos.Call(hwnd, hwndTopMost, 0, 0, 0, 0, swpNoMove|swpNoSize|swpShowWindow)
                return 0
            }
        }
        return 1
    })
    for i := 0; i < 30; i++ {
        time.Sleep(500 * time.Millisecond)
        _, _, _ = procEnumWindows.Call(cb, 0)
    }
}
