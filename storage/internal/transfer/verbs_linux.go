//go:build linux && cgo

package transfer

/*
#cgo LDFLAGS: -libverbs
#include "verbs_shim_linux.h"
#include <stdlib.h>
*/
import "C"

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"unsafe"
)

// cgoAPI 经 C shim 访问 libibverbs（R139）。shim 返回的句柄指针以 uintptr 存入
// 内部账本，后续调用按句柄取回真实指针，Go 侧不直接换算 C 指针；错误统一包装
// 成 error 交装配层，装配层再包装 ErrRDMAUnavailable（D121）。
type cgoAPI struct {
	mu   sync.Mutex
	seq  uintptr
	ptrs map[uintptr]unsafe.Pointer
}

// newCgoAPI 建立绑定层实例，句柄账本随实例生命周期。
func newCgoAPI() *cgoAPI {
	return &cgoAPI{ptrs: make(map[uintptr]unsafe.Pointer)}
}

// put 登记一个 C 指针并返回句柄。
func (c *cgoAPI) put(p unsafe.Pointer) uintptr {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	c.ptrs[c.seq] = p
	return c.seq
}

// get 取回句柄对应的 C 指针，未登记返回 nil。
func (c *cgoAPI) get(h uintptr) unsafe.Pointer {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ptrs[h]
}

// del 摘除句柄；被销毁的 C 资源句柄不可再取。
func (c *cgoAPI) del(h uintptr) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.ptrs, h)
}

func (c *cgoAPI) DeviceCount() (int, error) {
	n := int(C.kvf_device_count())
	if n <= 0 {
		return 0, errors.New("ibv_get_device_list found no device")
	}
	return n, nil
}

func (c *cgoAPI) DeviceName(index int) (string, error) {
	buf := make([]byte, 64)
	rc := C.kvf_device_name(C.int(index), (*C.char)(unsafe.Pointer(&buf[0])), C.int(len(buf)))
	if rc != 0 {
		return "", fmt.Errorf("ibv_get_device_name index %d failed", index)
	}
	return C.GoString((*C.char)(unsafe.Pointer(&buf[0]))), nil
}

func (c *cgoAPI) OpenDevice(name string) (uintptr, error) {
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))
	dev := C.kvf_device_open(cName)
	if dev == nil {
		return 0, fmt.Errorf("ibv_open_device %s failed", name)
	}
	return c.put(dev), nil
}

func (c *cgoAPI) CloseDevice(dev uintptr) error {
	rc := C.kvf_device_close(c.get(dev))
	c.del(dev)
	if rc != 0 {
		return fmt.Errorf("ibv_close_device failed: rc=%d", int(rc))
	}
	return nil
}

func (c *cgoAPI) QueryGID(dev uintptr, port uint8, index int) ([16]byte, error) {
	var gid [16]byte
	rc := C.kvf_query_gid(c.get(dev), C.uint8_t(port), C.int(index),
		(*C.uint8_t)(unsafe.Pointer(&gid[0])))
	if rc != 0 {
		return [16]byte{}, fmt.Errorf("ibv_query_gid port %d index %d failed: rc=%d", port, index, int(rc))
	}
	return gid, nil
}

func (c *cgoAPI) GIDTableLen(dev uintptr, port uint8) (int, error) {
	var n C.int
	rc := C.kvf_port_gid_tbl_len(c.get(dev), C.uint8_t(port), &n)
	if rc != 0 {
		return 0, fmt.Errorf("ibv_query_port gid table length failed: rc=%d", int(rc))
	}
	return int(n), nil
}

func (c *cgoAPI) AllocPD(dev uintptr) (uintptr, error) {
	pd := C.kvf_alloc_pd(c.get(dev))
	if pd == nil {
		return 0, errors.New("ibv_alloc_pd failed")
	}
	return c.put(pd), nil
}

func (c *cgoAPI) DeallocPD(pd uintptr) error {
	rc := C.kvf_dealloc_pd(c.get(pd))
	c.del(pd)
	if rc != 0 {
		return fmt.Errorf("ibv_dealloc_pd failed: rc=%d", int(rc))
	}
	return nil
}

func (c *cgoAPI) CreateCompChannel(dev uintptr) (uintptr, error) {
	ch := C.kvf_create_comp_channel(c.get(dev))
	if ch == nil {
		return 0, errors.New("ibv_create_comp_channel failed")
	}
	return c.put(ch), nil
}

func (c *cgoAPI) DestroyCompChannel(ch uintptr) error {
	rc := C.kvf_destroy_comp_channel(c.get(ch))
	c.del(ch)
	if rc != 0 {
		return fmt.Errorf("ibv_destroy_comp_channel failed: rc=%d", int(rc))
	}
	return nil
}

func (c *cgoAPI) CreateCQ(dev, ch uintptr, cqe int) (uintptr, error) {
	cq := C.kvf_create_cq(c.get(dev), c.get(ch), C.int(cqe))
	if cq == nil {
		return 0, errors.New("ibv_create_cq failed")
	}
	return c.put(cq), nil
}

func (c *cgoAPI) DestroyCQ(cq uintptr) error {
	rc := C.kvf_destroy_cq(c.get(cq))
	c.del(cq)
	if rc != 0 {
		return fmt.Errorf("ibv_destroy_cq failed: rc=%d", int(rc))
	}
	return nil
}

func (c *cgoAPI) CreateQP(pd, cq uintptr, maxSendWR, maxRecvWR uint32) (uintptr, error) {
	qp := C.kvf_create_qp(c.get(pd), c.get(cq), C.uint32_t(maxSendWR), C.uint32_t(maxRecvWR))
	if qp == nil {
		return 0, errors.New("ibv_create_qp failed")
	}
	return c.put(qp), nil
}

func (c *cgoAPI) QPNum(qp uintptr) uint32 {
	return uint32(C.kvf_qp_num(c.get(qp)))
}

func (c *cgoAPI) DestroyQP(qp uintptr) error {
	rc := C.kvf_destroy_qp(c.get(qp))
	c.del(qp)
	if rc != 0 {
		return fmt.Errorf("ibv_destroy_qp failed: rc=%d", int(rc))
	}
	return nil
}

func (c *cgoAPI) QPToInit(qp uintptr, p qpInitParams) error {
	// 访问标志两端统一置 LOCAL_WRITE 与 REMOTE_READ，与标定探针同口径（D239）：
	// READ 目标端依赖 REMOTE_READ 放开被读权限。
	flags := C.uint32_t(C.kvf_access_local_write()) | C.uint32_t(C.kvf_access_remote_read())
	rc := C.kvf_qp_to_init(c.get(qp), C.uint8_t(p.PortNum), flags)
	if rc != 0 {
		return fmt.Errorf("ibv_modify_qp to INIT failed: rc=%d", int(rc))
	}
	return nil
}

func (c *cgoAPI) QPToRTR(qp uintptr, p qpRTRParams) error {
	rc := C.kvf_qp_to_rtr(c.get(qp), C.uint32_t(p.DestQPN),
		(*C.uint8_t)(unsafe.Pointer(&p.DGID[0])), C.uint8_t(p.SGIDIndex),
		C.uint32_t(p.RQPSN), C.uint8_t(p.PortNum), C.uint32_t(p.PathMTU),
		C.uint32_t(p.MaxDestRDAtomic), C.uint32_t(p.MinRNRTimer))
	if rc != 0 {
		return fmt.Errorf("ibv_modify_qp to RTR failed: rc=%d", int(rc))
	}
	return nil
}

func (c *cgoAPI) QPToRTS(qp uintptr, p qpRTSParams) error {
	rc := C.kvf_qp_to_rts(c.get(qp), C.uint32_t(p.SQPSN), C.uint32_t(p.Timeout),
		C.uint32_t(p.RetryCnt), C.uint32_t(p.RNRRetryCnt), C.uint32_t(p.MaxRDAtomic))
	if rc != 0 {
		return fmt.Errorf("ibv_modify_qp to RTS failed: rc=%d", int(rc))
	}
	return nil
}

func (c *cgoAPI) RegMR(pd uintptr, size int64, remoteRead bool) (mrReg, error) {
	if size <= 0 {
		return mrReg{}, errors.New("reg mr size must be positive")
	}
	buf := C.malloc(C.size_t(size))
	if buf == nil {
		return mrReg{}, errors.New("mr buffer malloc failed")
	}
	var flags C.uint32_t
	flags |= C.uint32_t(C.kvf_access_local_write())
	if remoteRead {
		flags |= C.uint32_t(C.kvf_access_remote_read())
	}
	mr := C.kvf_reg_mr(c.get(pd), buf, C.uint64_t(size), flags)
	if mr == nil {
		C.free(buf)
		return mrReg{}, errors.New("ibv_reg_mr failed")
	}
	return mrReg{
		Handle: c.put(mr),
		Addr:   uint64(C.kvf_mr_addr(mr)),
		LKey:   uint32(C.kvf_mr_lkey(mr)),
		RKey:   uint32(C.kvf_mr_rkey(mr)),
		BufRef: c.put(buf),
	}, nil
}

func (c *cgoAPI) DeregMR(m mrReg) error {
	mrPtr := c.get(m.Handle)
	bufPtr := c.get(m.BufRef)
	c.del(m.Handle)
	c.del(m.BufRef)
	if mrPtr == nil {
		return nil
	}
	rc := C.kvf_dereg_mr(mrPtr)
	if bufPtr != nil {
		C.free(bufPtr)
	}
	if rc != 0 {
		return fmt.Errorf("ibv_dereg_mr failed: rc=%d", int(rc))
	}
	return nil
}

func (c *cgoAPI) MRView(m mrReg, size int) []byte {
	buf := c.get(m.BufRef)
	if buf == nil || size <= 0 {
		return nil
	}
	return unsafe.Slice((*byte)(buf), size)
}

func (c *cgoAPI) PostRead(qp uintptr, wrID uint64, localAddr uint64, lkey uint32, length uint32, remoteAddr uint64, rkey uint32) error {
	rc := C.kvf_post_read(c.get(qp), C.uint64_t(wrID), C.uint64_t(localAddr),
		C.uint32_t(lkey), C.uint32_t(length), C.uint64_t(remoteAddr),
		C.uint32_t(rkey))
	if rc != 0 {
		return fmt.Errorf("ibv_post_send rdma read failed: rc=%d", int(rc))
	}
	return nil
}

func (c *cgoAPI) PollCQ(cq uintptr, max int) ([]wcEntry, error) {
	if max <= 0 {
		return nil, nil
	}
	wcs := make([]C.struct_kvf_wc, max)
	var n C.int
	rc := C.kvf_poll_cq(c.get(cq), C.int(max), unsafe.Pointer(&wcs[0]), &n)
	if rc != 0 {
		return nil, fmt.Errorf("ibv_poll_cq failed: rc=%d", int(rc))
	}
	out := make([]wcEntry, int(n))
	for i := range out {
		out[i] = wcEntry{
			WrID:    uint64(wcs[i].wr_id),
			Status:  uint32(wcs[i].status),
			ByteLen: uint32(wcs[i].byte_len),
		}
	}
	return out, nil
}

// uverbsDevicePresent 运行时探测 ib_uverbs 字符设备（D121）：/dev/infiniband
// 下无 uverbs* 时 verbs 不可用，真实装配器按装配失败退出，不退化 TCP。
func uverbsDevicePresent() bool {
	entries, err := os.ReadDir("/dev/infiniband")
	if err != nil {
		return false
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "uverbs") {
			return true
		}
	}
	return false
}
