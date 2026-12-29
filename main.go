package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/danomagnum/gologix"
)

// IOInput is sent to the PLC (4 bytes).
type IOInput struct {
	Data [4]byte
}

// IOOutput is received from the PLC (496 bytes of process data).
type IOOutput struct {
	Data [496]byte
}

var addr = flag.String("addr", ":8000", "address for the web server to listen on")

func main() {
	flag.Parse()
	if err := LoadConfig(); err != nil {
		log.Printf("config: load error: %v (using defaults)", err)
	}

	// ioCh bridges the gologix channel provider to the historian.
	ioCh := make(chan [496]byte, 2048)

	provider := &gologix.IOChannelProvider[IOInput, IOOutput]{}

	// Bridge: receive from gologix -> buffered ioCh.
	go func() {
		dataCh := provider.GetOutputDataChannel()
		for data := range dataCh {
			// This is done here instead of in the historian so that graphs keep
			// working when the disk is slow or missing.
			hist.Add(time.Now(), data.Data[:], GetConfig())
			select {
			case ioCh <- data.Data:
			default:
				log.Println("io: buffer full, dropping sample")
			}
		}
	}()

	// Finish the files and exit when asked to stop, or when the terminal this runs in is closed.
	stopSignals := []os.Signal{syscall.SIGINT, syscall.SIGTERM}
	if !signal.Ignored(syscall.SIGHUP) { // it is with nohup
		stopSignals = append(stopSignals, syscall.SIGHUP)
	}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, stopSignals...)
	// Whatever the log is piped to can be gone before the files are finished.
	signal.Ignore(syscall.SIGPIPE)
	go func() {
		sig := <-sigCh
		log.Printf("main: received signal %s - shutting down", sig)
		shutdown(0)
	}()

	// Start the gologix EIP server.
	// Configure a Generic Ethernet Module in the PLC IO tree pointing at this
	// machine's IP: 496 bytes output (from PLC), 4 bytes input (to PLC).
	r := gologix.NewRouter()
	r.Handle([]byte{52, 4}, provider)
	eipServer := gologix.NewServer(r)
	go func() {
		log.Printf("io: starting gologix server (TCP 44818 / UDP 2222)")
		if err := eipServer.ListenAndServe(); err != nil {
			log.Printf("io: server exited: %v", err)
			shutdown(1)
		}
	}()

	// Another copy of this program can't get past here because the ports are taken.  Otherwise it would
	// try to recover the files that the first one is still writing.
	eipServer.WaitReady(context.Background())
	go recoverAll()
	go hist.Preload()
	writers.Add(1)
	go func() {
		defer writers.Done()
		runHistorian(ioCh)
	}()

	// Consumed tags arrive through the same server.
	tags.Start(eipServer)

	if err := serveWeb(*addr); err != nil {
		log.Printf("web: %v", err)
		shutdown(1)
	}
}

var (
	writers      sync.WaitGroup
	shutdownOnce sync.Once
)

// shutdownTimeout is how long the files can take to finish.  With a network disk that is gone it could
// be forever.  It has to be less than the 90 seconds that systemd waits.
const shutdownTimeout = 30 * time.Second

// shutdown finishes the files and exits.
func shutdown(code int) {
	shutdownOnce.Do(func() {
		finished := make(chan struct{})
		go func() {
			defer close(finished)
			close(ShutdownCh)
			tags.Stop()
			writers.Wait()
		}()
		select {
		case <-finished:
			log.Printf("main: historian stopped - exiting")
		case <-time.After(shutdownTimeout):
			log.Printf("main: giving up on finishing the files, they will be recovered at the next start")
			code = 1
		}
		os.Exit(code)
	})
}
