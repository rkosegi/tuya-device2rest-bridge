/*
Copyright 2026 Richard Kosegi

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/rkosegi/tuya-device2rest-bridge/pkg/api"
	"github.com/rkosegi/tuya-proto/client"
	"github.com/rkosegi/tuya-proto/dto"
	"github.com/rkosegi/tuya-proto/proto"
)

// followUpWindow is how long after control command STATUS updates are attributed to it.
// Devices often report changed DPs in several packets (e.g. bulb reports switch and countdown separately),
// while only the first one is used as response.
const followUpWindow = time.Second

var (
	errResponseTimeout = errors.New("timeout waiting for response from device")
	errDeviceClosed    = errors.New("device was closed")
)

// devCtx holds long-running session to single device.
// Session is kept alive using heartbeats and is re-established automatically when connection is lost.
type devCtx struct {
	cfg    api.DeviceSpec
	ver    proto.Version
	l      *slog.Logger
	sess   client.Session
	cancel context.CancelFunc
	// closed once packet consumer exits (session was stopped)
	done chan struct{}

	// serializes commands, so that response can be correlated with request
	cmdMu sync.Mutex
	// guards waiter
	mu sync.Mutex
	// receives packets while command is in flight, nil otherwise
	waiter chan *proto.Packet
	// control command, which was answered by STATUS before its ACK arrived, so the ACK is still expected
	pendingAck    proto.CmdIdType
	hasPendingAck bool
	// STATUS updates received before this time are follow-ups of last control command
	followUpUntil time.Time
}

// DeviceStats are protocol statistics of device session.
type DeviceStats struct {
	dto.ProtoStats
	Connected bool `json:"connected"`
}

func (d *devMgr) newDevCtx(dev api.DeviceSpec) *devCtx {
	dc := &devCtx{
		cfg:  dev,
		ver:  dev.Protocol.AsProto(),
		l:    d.l.With("device", dev.Name, "address", dev.Address, "protocol", dev.Protocol),
		done: make(chan struct{}),
	}
	opts := []client.SessionOpt{
		client.WithSessionLogger(dc.l),
		client.WithDeviceId(dev.Id),
		client.WithClientOpts(
			client.WithTimeout(dev.ConnectTimeout),
			client.WithWriteTimeout(dev.WriteTimeout),
		),
		client.WithOnConnect(func(_ context.Context, _ client.Session) {
			dc.l.Info("connected to device")
		}),
	}
	if dev.HeartbeatInterval > 0 {
		opts = append(opts, client.WithHeartbeatInterval(dev.HeartbeatInterval))
	}
	dc.sess = client.NewSession(dc.ver, dev.Address, []byte(dev.Key), opts...)
	return dc
}

// start runs session in background until Close is called (or parent context is cancelled).
func (d *devCtx) start(ctx context.Context) {
	ctx, d.cancel = context.WithCancel(ctx)
	go func() {
		_ = d.sess.Run(ctx)
	}()
	go func() {
		defer close(d.done)
		// channel is closed by session once Run returns
		for pkt := range d.sess.Packets() {
			d.dispatch(pkt)
		}
	}()
}

// dispatch forwards packet to in-flight command, if any.
func (d *devCtx) dispatch(pkt *proto.Packet) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.waiter == nil {
		d.unsolicited(pkt)
		return
	}
	// non-blocking, so it's safe to hold the lock
	select {
	case d.waiter <- pkt:
	default:
		d.l.Warn("dropping packet, consumer is too slow", "cmdId", pkt.CmdId)
	}
}

// unsolicited handles packet received while no command is in flight. Must be called with d.mu held.
func (d *devCtx) unsolicited(pkt *proto.Packet) {
	if d.isLateAck(pkt) {
		return
	}
	if pkt.CmdId == proto.CmdIdTypeStatus && time.Now().Before(d.followUpUntil) {
		d.l.Debug("status update following command", "cmdId", d.pendingAck, "payload", string(pkt.DecryptedPayload))
		return
	}
	d.l.Debug("unsolicited packet", "cmdId", pkt.CmdId, "payload", string(pkt.DecryptedPayload))
}

// isLateAck reports whether packet is ACK of control command, which was already answered by STATUS.
// Such ACK is expected and silently consumed.
// Must be called with d.mu held.
func (d *devCtx) isLateAck(pkt *proto.Packet) bool {
	if !d.hasPendingAck || pkt.CmdId != d.pendingAck {
		return false
	}
	var m map[string]any
	if err := pkt.GetJsonPayload(&m); err != nil || m != nil {
		return false
	}
	d.hasPendingAck = false
	return true
}

func (d *devCtx) setWaiter(ch chan *proto.Packet) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.waiter = ch
	if ch != nil {
		// ACK and status updates of previous command are no longer expected
		d.hasPendingAck = false
		d.followUpUntil = time.Time{}
	}
}

// finishCommand stops forwarding packets to command, remembering whether ACK of control command is still expected.
// Packets already queued for command, but not consumed by it, are handled as unsolicited.
func (d *devCtx) finishCommand(cmd proto.CmdIdType, acked bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	ch := d.waiter
	d.waiter = nil
	d.pendingAck, d.hasPendingAck = cmd, isControlCmd(cmd) && !acked
	if isControlCmd(cmd) {
		d.followUpUntil = time.Now().Add(followUpWindow)
	}
	for {
		select {
		case pkt := <-ch:
			d.unsolicited(pkt)
		default:
			return
		}
	}
}

func isControlCmd(cmd proto.CmdIdType) bool {
	return cmd == proto.CmdIdTypeControl || cmd == proto.CmdIdTypeControlNew
}

// Command sends command to device over established session and waits for response.
// Device answers control commands (CONTROL, CONTROL_NEW) with empty ACK and STATUS (in any order),
// in such case content of first STATUS is returned.
// Returned map is empty if device only acknowledged command.
func (d *devCtx) Command(ctx context.Context, cmd proto.CmdIdType, payload any) (map[string]any, error) {
	if !d.sess.Connected() {
		return nil, client.ErrNotConnected
	}
	d.cmdMu.Lock()
	defer d.cmdMu.Unlock()

	ch := make(chan *proto.Packet, 16)
	d.setWaiter(ch)
	acked := false
	defer func() { d.finishCommand(cmd, acked) }()

	if err := d.sess.Send(cmd, payload); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, d.cfg.ReadTimeout)
	defer cancel()

	for {
		select {
		case pkt := <-ch:
			// some devices (e.g. v3.5 bulbs) send STATUS before ACK, so accept it regardless of order
			if pkt.CmdId != cmd && !(isControlCmd(cmd) && pkt.CmdId == proto.CmdIdTypeStatus) {
				d.l.Debug("ignoring unrelated packet", "cmdId", pkt.CmdId, "payload", string(pkt.DecryptedPayload))
				continue
			}
			var m map[string]any
			if err := pkt.GetJsonPayload(&m); err != nil {
				return nil, fmt.Errorf("unable to parse response (cmdId=%d): %w", pkt.CmdId, err)
			}
			if m != nil {
				return m, nil
			}
			// empty response
			if !isControlCmd(cmd) {
				return map[string]any{}, nil
			}
			// ACK of control command, STATUS should follow
			acked = true
		case <-d.done:
			return nil, errDeviceClosed
		case <-ctx.Done():
			if acked {
				// command was accepted, but device didn't report any status change (e.g. DP already had requested value)
				return map[string]any{}, nil
			}
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return nil, fmt.Errorf("%w after %v", errResponseTimeout, d.cfg.ReadTimeout)
			}
			return nil, ctx.Err()
		}
	}
}

func (d *devCtx) Stats() DeviceStats {
	return DeviceStats{
		ProtoStats: d.sess.Stats(),
		Connected:  d.sess.Connected(),
	}
}

// Close stops session and waits until it is terminated.
func (d *devCtx) Close() error {
	if d.cancel != nil {
		d.l.Debug("closing session")
		d.cancel()
		<-d.done
	}
	return nil
}

type devMgr struct {
	l      *slog.Logger
	ctx    context.Context
	cancel context.CancelFunc
	devs   map[string]*devCtx
}

// add creates device context and starts its session.
func (d *devMgr) add(dev api.DeviceSpec) *devCtx {
	dc := d.newDevCtx(dev)
	dc.start(d.ctx)
	d.devs[dev.Name] = dc
	return dc
}

// remove stops session of device (if exists) and forgets it.
func (d *devMgr) remove(name string) {
	if dc, exists := d.devs[name]; exists {
		_ = dc.Close()
		delete(d.devs, name)
	}
}

func (d *devMgr) Close() error {
	d.cancel()
	for name := range d.devs {
		d.remove(name)
	}
	return nil
}

func newDevMgr(cfg *api.AppConfig, l *slog.Logger) *devMgr {
	ctx, cancel := context.WithCancel(context.Background())
	dm := &devMgr{
		devs:   make(map[string]*devCtx),
		l:      l,
		ctx:    ctx,
		cancel: cancel,
	}
	for _, dev := range cfg.Devices {
		dm.add(dev)
	}
	return dm
}
