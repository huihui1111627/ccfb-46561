// Command blkstore starts the block-storage volume manager: the storage pool,
// the simulated TV systems and the web dashboard all run in one process.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"blkstore/internal/sim"
	"blkstore/internal/web"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	flag.Parse()

	runner := sim.NewRunner()
	runner.Start()

	srv := &http.Server{
		Addr:              *addr,
		Handler:           web.New(runner).Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("块存储卷管理器已启动: 网页控制台 http://localhost%s", *addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP 服务失败: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	log.Printf("收到退出信号, 正在关闭...")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("HTTP 关闭异常: %v", err)
	}
	runner.Stop()
	log.Printf("已退出")
}
