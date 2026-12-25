package yggsync

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"time"
)

// Port is where a device answers the others, TCP on its Yggdrasil address
// (unless Config.Port is another).
const Port = 7778

// Network is a Yggdrasil node inside the app. *ygg.Node of
// github.com/svanichkin/ygg is one as it is.
//
// What it promises, the sync stands on: a connection is encrypted end to
// end, and the address it comes from is truly its device's.
type Network interface {
	ListenTCP(port int) (net.Listener, error)
	DialTCP(address string, port int) (net.Conn, error)
}

// ErrNoYggdrasil: no Network was given, and no Yggdrasil runs on this
// computer.
var ErrNoYggdrasil = errors.New("yggsync: no Yggdrasil on this computer")

// system is the Yggdrasil installed on the computer.
type system struct {
	addrs func() ([]net.Addr, error) // net.InterfaceAddrs
}

func (s system) address() (string, error) {
	all, err := s.addrs()
	if err != nil {
		return "", err
	}
	for _, a := range all {
		if p, err := netip.ParsePrefix(a.String()); err == nil {
			if ip, ok := parse(p.Addr().WithZone("").String()); ok {
				return ip, nil
			}
		}
	}
	return "", ErrNoYggdrasil
}

func (s system) ListenTCP(port int) (net.Listener, error) {
	a, err := s.address()
	if err != nil {
		return nil, err
	}
	return net.Listen("tcp6", net.JoinHostPort(a, strconv.Itoa(port)))
}

// DialTCP goes from our Yggdrasil address alone: with Yggdrasil stopped it
// fails, and nothing leaves in the clear by another way.
func (s system) DialTCP(address string, port int) (net.Conn, error) {
	a, err := s.address()
	if err != nil {
		return nil, err
	}
	d := net.Dialer{
		Timeout: 10 * time.Second, LocalAddr: &net.TCPAddr{IP: net.ParseIP(a)},
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: 30 * time.Second, Interval: 10 * time.Second, Count: 3},
	}
	return d.Dial("tcp6", net.JoinHostPort(address, strconv.Itoa(port)))
}

// addressOn is the node's address, as its listener has it.
func addressOn(network Network, port int) (string, error) {
	ln, err := network.ListenTCP(port)
	if err != nil {
		return "", err
	}
	defer ln.Close()
	if a, ok := parse(hostOf(ln.Addr())); ok {
		return a, nil
	}
	return "", fmt.Errorf("yggsync: %s is not a Yggdrasil address: give Config.Address", ln.Addr())
}

func hostOf(a net.Addr) string {
	host, _, _ := net.SplitHostPort(a.String())
	return host
}

const (
	redial      = time.Minute // of a device not in touch
	acceptAgain = 100 * time.Millisecond
	lasted      = 10 * time.Second
	trimEvery   = 6 * time.Hour
)

// away is the devices not in touch.
func (n *Node) away() (out []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	in := map[string]bool{}
	for s := range n.sessions {
		in[s.peer] = in[s.peer] || !s.closed.Load()
	}
	for d := range n.devices {
		if !in[d] {
			out = append(out, d)
		}
	}
	return out
}

func (n *Node) dial(ctx context.Context, device string) (*Session, error) {
	type dialed struct {
		conn net.Conn
		err  error
	}
	ch := make(chan dialed, 1)
	go func() {
		conn, err := n.network.DialTCP(device, n.cfg.Port)
		ch <- dialed{conn, err}
	}()
	select {
	case d := <-ch:
		if d.err != nil {
			return nil, d.err
		}
		return n.Connect(ctx, d.conn, device), nil
	case <-ctx.Done():
		go func() {
			if d := <-ch; d.conn != nil {
				d.conn.Close()
			}
		}()
		return nil, ctx.Err()
	}
}

// Serve keeps in touch with the devices until ctx ends: it answers them,
// looks for those not in touch, and brings the collections up to date at
// every change. Of changes here Scan or Changed tells it. After
// Close it ends with ErrClosed.
func (n *Node) Serve(ctx context.Context) error {
	if n.ctx.Err() != nil {
		return ErrClosed
	}
	ln, err := n.network.ListenTCP(n.cfg.Port)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	defer context.AfterFunc(n.ctx, cancel)()
	defer context.AfterFunc(ctx, func() { ln.Close() })()

	wg.Go(func() {
		for {
			if err := n.Trim(); err != nil && !errors.Is(err, ErrClosed) && n.cfg.OnError != nil {
				n.cfg.OnError("", "", err)
			}
			if !sleep(ctx, trimEvery, nil) {
				return
			}
		}
	})
	wg.Go(func() {
		var mu sync.Mutex
		busy := map[string]bool{}
		for {
			n.mu.Lock()
			_ = n.savedLocked() // Close tells
			n.mu.Unlock()
			for _, device := range n.away() {
				mu.Lock()
				already := busy[device]
				busy[device] = true
				mu.Unlock()
				if already {
					continue
				}
				wg.Go(func() {
					s, err := n.dial(ctx, device)
					mu.Lock()
					delete(busy, device)
					mu.Unlock()
					if err == nil {
						n.run(ctx, s)
					}
				})
			}
			if !sleep(ctx, redial, n.wake) {
				return
			}
		}
	})
	for {
		conn, err := ln.Accept()
		if err != nil {
			if n.ctx.Err() != nil {
				return ErrClosed
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, net.ErrClosed) {
				return err
			}
			// Out of files, as under a flood: it passes.
			sleep(ctx, acceptAgain, nil)
			continue
		}
		device, ok := parse(hostOf(conn.RemoteAddr()))
		if !ok || !n.ours(device) {
			drop(conn)
			continue
		}
		wg.Go(func() {
			s := n.Connect(ctx, conn, device)
			n.run(ctx, s)
		})
	}
}

// drop is for a stranger: nothing is read, said, or started for it, and
// where the network can, the connection is reset, so that nothing of it
// stays behind.
func drop(conn net.Conn) {
	if c, ok := conn.(interface{ SetLinger(int) error }); ok {
		_ = c.SetLinger(0)
	}
	conn.Close()
}

// run is a session from its start to its end. One that had lasted and broke
// is looked for again at once; one refused, at the next redial.
func (n *Node) run(ctx context.Context, s *Session) {
	start := time.Now()
	_ = s.Run(ctx)
	<-s.done
	if time.Since(start) > lasted {
		n.seek()
	}
}

// seek has Serve look for the devices not in touch.
func (n *Node) seek() {
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

// sleep is false when ctx has ended.
func sleep(ctx context.Context, d time.Duration, wake <-chan struct{}) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-wake:
	case <-ctx.Done():
	}
	return ctx.Err() == nil
}

// Sync brings this device and each of the others that can be reached now up
// to date with one another, once. The others must Serve. The errors are by
// device; nil: with all of them it is done.
func (n *Node) Sync(ctx context.Context) error {
	if n.ctx.Err() != nil {
		return ErrClosed
	}
	devices := n.Devices()
	errs := make([]error, len(devices))
	var wg sync.WaitGroup
	for i, d := range devices {
		wg.Go(func() {
			if err := n.syncWith(ctx, d); err != nil {
				errs[i] = fmt.Errorf("%s: %w", d, err)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (n *Node) syncWith(ctx context.Context, device string) error {
	n.mu.Lock()
	var s *Session
	for o := range n.sessions {
		if o.peer == device && !o.closed.Load() {
			s = o
		}
	}
	n.mu.Unlock()
	if s == nil {
		var err error
		if s, err = n.dial(ctx, device); err != nil {
			return err
		}
		defer func() {
			s.Close()
			<-s.done
		}()
	}
	return s.Sync(ctx)
}
