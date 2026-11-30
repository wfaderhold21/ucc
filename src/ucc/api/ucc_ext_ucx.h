/**
 * @file ucc_ext_ucx.h
 * @date 2025
 * @copyright (c) 2025, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 *
 * See file LICENSE for terms.
 */

/**
 * @page ext_ucx External UCX resources
 *
 * This header defines the "ucx" transport family for the generic
 * ucc_context_params_t::ext_resources mechanism. It intentionally contains no
 * UCX types: every UCX handle is passed as a void *, so an application can
 * include this header without any UCX include path.
 *
 * Ownership: the application owns every object referenced here. UCC never
 * calls ucp_cleanup() on a borrowed ucp_context_h and never releases a packed
 * rkey buffer. The application must destroy all UCC contexts that adopted a
 * resource before destroying the shared transport object, and it must not
 * deregister a memory segment that the resolver has resolved while any UCC
 * context using that resolver is alive.
 */

#ifndef UCC_EXT_UCX_H_
#define UCC_EXT_UCX_H_

#include <ucc/api/ucc.h>

#ifdef __cplusplus
extern "C" {
#endif

#define UCC_EXT_TRANSPORT_UCX "ucx"

enum ucc_ext_ucx_type {
    UCC_EXT_UCX_CONTEXT      = 1, /*!< borrow an application ucp_context */
    UCC_EXT_UCX_MEM_RESOLVER = 2  /*!< application-side memory registration
                                       lookup */
};

enum ucc_ext_ucx_context_flags {
    /* the ucp_context was created with ucp_params.mt_workers_shared = 1 */
    UCC_EXT_UCX_CTX_FLAG_MT_WORKERS_SHARED = UCC_BIT(0)
};

/**
 * @ingroup UCC_CONTEXT_DT
 *
 * @brief Descriptor of type @ref UCC_EXT_UCX_CONTEXT: a ucp_context created
 *        by the application that TL/UCP is allowed to reuse. TL/UCP still
 *        creates its own worker and endpoints on that context, so keys packed
 *        by the application can be unpacked on an endpoint of the same
 *        context.
 */
typedef struct ucc_ext_ucx_context {
    void     *ucp_context;  /*!< ucp_context_h */
    uint64_t  ucp_features; /*!< exact UCP_FEATURE_* mask passed to ucp_init() */
    uint64_t  flags;        /*!< ucc_ext_ucx_context_flags */
} ucc_ext_ucx_context_t;

/**
 * @ingroup UCC_CONTEXT_DT
 *
 * @brief Resolve a local VA inside application-registered memory to the
 *        peer's address and a packed rkey.
 *
 * @param ctx_ep        peer index in ucc_context_params_t.oob
 *                      (0..n_oob_eps-1)
 * @param local_va      address in the caller's (UCC's) address space
 * @param remote_va     out: corresponding address at the peer
 * @param packed_rkey   out: buffer from ucp_rkey_pack() on the SAME
 *                      ucp_context as @ref UCC_EXT_UCX_CONTEXT; only needs to
 *                      stay valid until the callback's caller returns (UCC
 *                      unpacks immediately)
 * @param segment_id    out: stable id < n_segments; UCC caches the unpacked
 *                      rkey per (ctx_ep, segment_id) for the context lifetime
 *
 * @return UCC_OK, or UCC_ERR_NOT_FOUND if local_va is not in such memory.
 *
 * Must be callable from inside ucc_context_progress / collective post.
 */
typedef ucc_status_t (*ucc_ext_ucx_remote_key_fn_t)(
    void *arg, uint64_t ctx_ep, const void *local_va, uint64_t *remote_va,
    const void **packed_rkey, uint32_t *segment_id);

/**
 * @ingroup UCC_CONTEXT_DT
 *
 * @brief Descriptor of type @ref UCC_EXT_UCX_MEM_RESOLVER.
 *
 * Only honored when TL/UCP also adopted a @ref UCC_EXT_UCX_CONTEXT, since an
 * application-packed rkey may only be unpacked on an endpoint of the context
 * that packed it.
 */
typedef struct ucc_ext_ucx_mem_resolver {
    ucc_ext_ucx_remote_key_fn_t remote_key; /*!< resolver callback */
    void                       *arg;        /*!< callback argument */
    uint32_t                    n_segments; /*!< upper bound for segment_id */
} ucc_ext_ucx_mem_resolver_t;

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif
