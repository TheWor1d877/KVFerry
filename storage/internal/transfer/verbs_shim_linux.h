/* verbs_shim_linux.h —— libibverbs 最小调用集的 C shim（R139）。
 *
 * 封装装配与 RDMA READ 数据面所需的 libibverbs 调用：设备枚举与打开、保护域、
 * 完成通道与完成队列、RC QP 生命周期与 INIT/RTR/RTS 三迁（D185）、内存注册、
 * READ post 与完成轮询。资源建立函数返回句柄指针，NULL 表示失败；动作函数
 * 返回整型错误码，0 成功，非 0 为 errno 或 ibv 状态。句柄对 Go 层不透明。
 *
 * 本文件由挂 build tag linux && cgo 的 Go 绑定层经 cgo 前导引入，文件名带
 * _linux 后缀，非 Linux 构建不参与编译。
 */
#ifndef KVF_TRANSFER_VERBS_SHIM_H
#define KVF_TRANSFER_VERBS_SHIM_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* 一条完成队列事件的精简形态：段完成按 wr_id 归段聚合（D185）。 */
struct kvf_wc {
    uint64_t wr_id;
    uint32_t status;
    uint32_t byte_len;
};

/* 设备枚举与打开。 */
int kvf_device_count(void);
int kvf_device_name(int index, char *out, int cap);
void *kvf_device_open(const char *name);
int kvf_device_close(void *dev);
int kvf_query_gid(void *dev, uint8_t port, int index, uint8_t gid_out[16]);
int kvf_port_gid_tbl_len(void *dev, uint8_t port, int *out_len);

/* 保护域、完成通道与完成队列。 */
void *kvf_alloc_pd(void *dev);
int kvf_dealloc_pd(void *pd);
void *kvf_create_comp_channel(void *dev);
int kvf_destroy_comp_channel(void *ch);
void *kvf_create_cq(void *dev, void *ch, int cqe);
int kvf_destroy_cq(void *cq);

/* RC QP 生命周期与三迁（D185）。 */
void *kvf_create_qp(void *pd, void *cq, uint32_t max_send_wr, uint32_t max_recv_wr);
uint32_t kvf_qp_num(void *qp);
int kvf_qp_to_init(void *qp, uint8_t port, uint32_t access_flags);
int kvf_qp_to_rtr(void *qp, uint32_t dest_qpn, const uint8_t *dgid,
                  uint8_t sgid_index, uint32_t rq_psn, uint8_t port,
                  uint32_t path_mtu, uint32_t max_dest_rd_atomic,
                  uint32_t min_rnr_timer);
int kvf_qp_to_rts(void *qp, uint32_t sq_psn, uint32_t timeout,
                  uint32_t retry_cnt, uint32_t rnr_retry,
                  uint32_t max_rd_atomic);
int kvf_destroy_qp(void *qp);

/* 内存注册。 */
void *kvf_reg_mr(void *pd, void *addr, uint64_t length, uint32_t access_flags);
uint64_t kvf_mr_addr(void *mr);
uint32_t kvf_mr_lkey(void *mr);
uint32_t kvf_mr_rkey(void *mr);
int kvf_dereg_mr(void *mr);

/* RDMA READ 数据面（D185）。 */
int kvf_post_read(void *qp, uint64_t wr_id, uint64_t local_addr,
                  uint32_t lkey, uint32_t length, uint64_t remote_addr,
                  uint32_t rkey);
int kvf_poll_cq(void *cq, int max_wc, void *out_wc, int *out_n);

/* ibv 头文件枚举值经访问器取，Go 侧不硬编码，避免头文件版本漂移。 */
uint32_t kvf_access_local_write(void);
uint32_t kvf_access_remote_read(void);
uint32_t kvf_mtu_1024(void);

#ifdef __cplusplus
}
#endif

#endif /* KVF_TRANSFER_VERBS_SHIM_H */