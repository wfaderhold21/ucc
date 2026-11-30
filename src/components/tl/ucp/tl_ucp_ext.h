/**
 * Copyright (c) 2025, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 *
 * See file LICENSE for terms.
 */

#ifndef UCC_TL_UCP_EXT_H_
#define UCC_TL_UCP_EXT_H_

#include "tl_ucp.h"

/* Look for a UCC_EXT_UCX_CONTEXT resource in params and adopt it.
   *ucp_ctx_out is set to the borrowed context on success, NULL otherwise.
   A resource that cannot be adopted is reported with tl_warn and silently
   ignored (the caller then falls back to its own ucp_init), unless the
   resource was flagged REQUIRED, which core verifies after create. */
ucc_status_t ucc_tl_ucp_ext_find_context(const ucc_base_context_params_t *params,
                                         ucc_tl_ucp_context_t *ctx,
                                         uint64_t required_features,
                                         ucp_context_h *ucp_ctx_out);

/* Adopt a UCC_EXT_UCX_MEM_RESOLVER resource. Only honored when a
   UCC_EXT_UCX_CONTEXT was adopted before (an application-packed rkey may only
   be unpacked on an endpoint of the context that packed it). */
void ucc_tl_ucp_ext_find_mem_resolver(const ucc_base_context_params_t *params,
                                      ucc_tl_ucp_context_t *ctx);

/* Resolve va on peer ctx_rank through the application resolver. Unpacked
   rkeys are cached per (ctx_rank, segment). Returns UCC_ERR_NOT_FOUND when
   the application does not recognize va, so the caller can fall back. */
ucc_status_t ucc_tl_ucp_ext_resolve(ucc_tl_ucp_context_t *ctx, ucp_ep_h ep,
                                    ucc_rank_t ctx_rank, void *va,
                                    uint64_t *rva, ucp_rkey_h *rkey);

/* Destroy all rkeys unpacked from application-packed keys. Must be called
   before the endpoints they were unpacked on are closed. */
void ucc_tl_ucp_ext_cleanup(ucc_tl_ucp_context_t *ctx);

#endif
