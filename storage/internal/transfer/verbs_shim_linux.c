/* verbs_shim_linux.c —— libibverbs 最小调用集的 C shim（R139）。
 * 只封装装配与 READ 数据面所需调用（D185）；资源建立失败返回 NULL 或非零
 * 错误码交 Go 层。文件名带 _linux 后缀，非 Linux 构建不参与编译。
 */

#include "verbs_shim_linux.h"

#include <infiniband/verbs.h>
#include <string.h>

int kvf_device_count(void)
{
    int n = 0;
    struct ibv_device **list = ibv_get_device_list(&n);
    if (list == NULL)
        return 0;
    ibv_free_device_list(list);
    return n < 0 ? 0 : n;
}

int kvf_device_name(int index, char *out, int cap)
{
    int n = 0;
    int rc = -1;
    struct ibv_device **list = ibv_get_device_list(&n);
    if (list != NULL && index >= 0 && index < n) {
        const char *name = ibv_get_device_name(list[index]);
        if (name != NULL && (int)strlen(name) < cap) {
            memcpy(out, name, strlen(name) + 1);
            rc = 0;
        }
    }
    if (list != NULL)
        ibv_free_device_list(list);
    return rc;
}

void *kvf_device_open(const char *name)
{
    int n = 0;
    struct ibv_context *ctx = NULL;
    struct ibv_device **list = ibv_get_device_list(&n);
    if (list == NULL)
        return NULL;
    for (int i = 0; i < n; i++) {
        const char *dn = ibv_get_device_name(list[i]);
        if (dn != NULL && strcmp(dn, name) == 0) {
            ctx = ibv_open_device(list[i]);
            break;
        }
    }
    ibv_free_device_list(list);
    return ctx;
}

int kvf_device_close(void *dev)
{
    return ibv_close_device((struct ibv_context *)dev);
}

int kvf_query_gid(void *dev, uint8_t port, int index, uint8_t gid_out[16])
{
    union ibv_gid gid;
    if (ibv_query_gid((struct ibv_context *)dev, port, index, &gid) != 0)
        return -1;
    memcpy(gid_out, gid.raw, 16);
    return 0;
}

int kvf_port_gid_tbl_len(void *dev, uint8_t port, int *out_len)
{
    struct ibv_port_attr attr;
    if (ibv_query_port((struct ibv_context *)dev, port, &attr) != 0)
        return -1;
    *out_len = (int)attr.gid_tbl_len;
    return 0;
}

void *kvf_alloc_pd(void *dev)
{
    return ibv_alloc_pd((struct ibv_context *)dev);
}

int kvf_dealloc_pd(void *pd)
{
    return ibv_dealloc_pd((struct ibv_pd *)pd);
}

void *kvf_create_comp_channel(void *dev)
{
    return ibv_create_comp_channel((struct ibv_context *)dev);
}

int kvf_destroy_comp_channel(void *ch)
{
    return ibv_destroy_comp_channel((struct ibv_comp_channel *)ch);
}

void *kvf_create_cq(void *dev, void *ch, int cqe)
{
    return ibv_create_cq((struct ibv_context *)dev, cqe, NULL,
                         (struct ibv_comp_channel *)ch, 0);
}

int kvf_destroy_cq(void *cq)
{
    return ibv_destroy_cq((struct ibv_cq *)cq);
}

void *kvf_create_qp(void *pd, void *cq, uint32_t max_send_wr,
                    uint32_t max_recv_wr)
{
    struct ibv_qp_init_attr attr;
    memset(&attr, 0, sizeof(attr));
    attr.qp_type = IBV_QPT_RC;
    attr.sq_sig_all = 0;
    attr.send_cq = (struct ibv_cq *)cq;
    attr.recv_cq = (struct ibv_cq *)cq;
    attr.cap.max_send_wr = max_send_wr;
    attr.cap.max_recv_wr = max_recv_wr;
    attr.cap.max_send_sge = 1;
    attr.cap.max_recv_sge = 1;
    return ibv_create_qp((struct ibv_pd *)pd, &attr);
}

uint32_t kvf_qp_num(void *qp)
{
    return ((struct ibv_qp *)qp)->qp_num;
}

int kvf_qp_to_init(void *qp, uint8_t port, uint32_t access_flags)
{
    struct ibv_qp_attr attr;
    memset(&attr, 0, sizeof(attr));
    attr.qp_state = IBV_QPS_INIT;
    attr.pkey_index = 0;
    attr.port_num = port;
    attr.qp_access_flags = access_flags;
    return ibv_modify_qp((struct ibv_qp *)qp, &attr,
                         IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT |
                             IBV_QP_ACCESS_FLAGS);
}

int kvf_qp_to_rtr(void *qp, uint32_t dest_qpn, const uint8_t *dgid,
                  uint8_t sgid_index, uint32_t rq_psn, uint8_t port,
                  uint32_t path_mtu, uint32_t max_dest_rd_atomic,
                  uint32_t min_rnr_timer)
{
    struct ibv_qp_attr attr;
    memset(&attr, 0, sizeof(attr));
    attr.qp_state = IBV_QPS_RTR;
    attr.path_mtu = (enum ibv_mtu)path_mtu;
    attr.dest_qp_num = dest_qpn;
    attr.rq_psn = rq_psn;
    attr.max_dest_rd_atomic = max_dest_rd_atomic;
    attr.min_rnr_timer = min_rnr_timer;
    /* RoCE 形态无 LID，寻址经全局路由头：对端 gid 作目的，本端 gid index 作源。 */
    attr.ah_attr.is_global = 1;
    attr.ah_attr.sl = 0;
    attr.ah_attr.src_path_bits = 0;
    attr.ah_attr.dlid = 0;
    attr.ah_attr.port_num = port;
    attr.ah_attr.grh.flow_label = 0;
    attr.ah_attr.grh.traffic_class = 0;
    attr.ah_attr.grh.hop_limit = 1;
    attr.ah_attr.grh.sgid_index = sgid_index;
    memcpy(&attr.ah_attr.grh.dgid, dgid, 16);
    return ibv_modify_qp((struct ibv_qp *)qp, &attr,
                         IBV_QP_STATE | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN |
                             IBV_QP_RQ_PSN | IBV_QP_MAX_DEST_RD_ATOMIC |
                             IBV_QP_MIN_RNR_TIMER | IBV_QP_AV);
}

int kvf_qp_to_rts(void *qp, uint32_t sq_psn, uint32_t timeout,
                  uint32_t retry_cnt, uint32_t rnr_retry,
                  uint32_t max_rd_atomic)
{
    struct ibv_qp_attr attr;
    memset(&attr, 0, sizeof(attr));
    attr.qp_state = IBV_QPS_RTS;
    attr.sq_psn = sq_psn;
    attr.timeout = timeout;
    attr.retry_cnt = retry_cnt;
    attr.rnr_retry = rnr_retry;
    attr.max_rd_atomic = max_rd_atomic;
    return ibv_modify_qp((struct ibv_qp *)qp, &attr,
                         IBV_QP_STATE | IBV_QP_SQ_PSN | IBV_QP_TIMEOUT |
                             IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY |
                             IBV_QP_MAX_QP_RD_ATOMIC);
}

int kvf_destroy_qp(void *qp)
{
    /* 销毁前迁错误态撤未完成段：被撤段以 flush 失败完成事件产出（D185）。 */
    struct ibv_qp_attr attr;
    memset(&attr, 0, sizeof(attr));
    attr.qp_state = IBV_QPS_ERR;
    (void)ibv_modify_qp((struct ibv_qp *)qp, &attr, IBV_QP_STATE);
    return ibv_destroy_qp((struct ibv_qp *)qp);
}

void *kvf_reg_mr(void *pd, void *addr, uint64_t length, uint32_t access_flags)
{
    return ibv_reg_mr((struct ibv_pd *)pd, addr, (size_t)length,
                      (int)access_flags);
}

uint64_t kvf_mr_addr(void *mr)
{
    return (uint64_t)(uintptr_t)((struct ibv_mr *)mr)->addr;
}

uint32_t kvf_mr_lkey(void *mr)
{
    return ((struct ibv_mr *)mr)->lkey;
}

uint32_t kvf_mr_rkey(void *mr)
{
    return ((struct ibv_mr *)mr)->rkey;
}

int kvf_dereg_mr(void *mr)
{
    return ibv_dereg_mr((struct ibv_mr *)mr);
}

int kvf_post_read(void *qp, uint64_t wr_id, uint64_t local_addr,
                  uint32_t lkey, uint32_t length, uint64_t remote_addr,
                  uint32_t rkey)
{
    struct ibv_sge sge;
    struct ibv_send_wr wr;
    struct ibv_send_wr *bad = NULL;
    memset(&sge, 0, sizeof(sge));
    memset(&wr, 0, sizeof(wr));
    sge.addr = local_addr;
    sge.length = length;
    sge.lkey = lkey;
    wr.wr_id = wr_id;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.opcode = IBV_WR_RDMA_READ;
    wr.send_flags = IBV_SEND_SIGNALED;
    wr.wr.rdma.remote_addr = remote_addr;
    wr.wr.rdma.rkey = rkey;
    return ibv_post_send((struct ibv_qp *)qp, &wr, &bad);
}

int kvf_poll_cq(void *cq, int max_wc, void *out_wc, int *out_n)
{
    struct kvf_wc *out = (struct kvf_wc *)out_wc;
    struct ibv_wc wc;
    int n = 0;
    while (n < max_wc) {
        int r = ibv_poll_cq((struct ibv_cq *)cq, 1, &wc);
        if (r < 0)
            return -1;
        if (r == 0)
            break;
        out[n].wr_id = wc.wr_id;
        out[n].status = (uint32_t)wc.status;
        out[n].byte_len = (uint32_t)wc.byte_len;
        n++;
    }
    *out_n = n;
    return 0;
}

uint32_t kvf_access_local_write(void)
{
    return (uint32_t)IBV_ACCESS_LOCAL_WRITE;
}

uint32_t kvf_access_remote_read(void)
{
    return (uint32_t)IBV_ACCESS_REMOTE_READ;
}

uint32_t kvf_mtu_1024(void)
{
    return (uint32_t)IBV_MTU_1024;
}