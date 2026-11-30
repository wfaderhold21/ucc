/**
 * Copyright (c) 2025, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 *
 * See file LICENSE for terms.
 */

#include "tl_ucp_ext.h"
#include "utils/ucc_malloc.h"
#include <string.h>
#include <ucs/type/status.h>

#define UCC_TL_UCP_EXT_MAX_SEGMENTS MAX_NR_SEGMENTS

static const ucc_ext_resource_t *
ucc_tl_ucp_ext_find(const ucc_base_context_params_t *params,
                    uint32_t type, int *index_p)
{
    const ucc_ext_resources_t *ext = &params->params.ext_resources;
    int                        i;

    for (i = 0; i < (int) ext->n_resources; i++) {
        if ((NULL != ext->resources[i].transport) &&
            (0 == strcmp(ext->resources[i].transport,
                         UCC_EXT_TRANSPORT_UCX)) &&
            (type == ext->resources[i].type)) {
            *index_p = i;
            return &ext->resources[i];
        }
    }
    *index_p = -1;
    return NULL;
}

static int ucc_tl_ucp_ext_enabled(const ucc_base_context_params_t *params)
{
    return (NULL != params->ext_adopted) &&
           !!(params->params.mask & UCC_CONTEXT_PARAM_FIELD_EXT_RESOURCES);
}

ucc_status_t ucc_tl_ucp_ext_find_context(const ucc_base_context_params_t *params,
                                         ucc_tl_ucp_context_t *ctx,
                                         uint64_t required_features,
                                         ucp_context_h *ucp_ctx_out)
{
    const ucc_ext_ucx_context_t *desc;
    const ucc_ext_resource_t    *res;
    uint64_t                     missing;
    int                          index;

    *ucp_ctx_out = NULL;
    if (! ucc_tl_ucp_ext_enabled(params)) {
        return UCC_OK;
    }

    res = ucc_tl_ucp_ext_find(params, UCC_EXT_UCX_CONTEXT, &index);
    if (NULL == res) {
        return UCC_OK;
    }

    if (res->desc_size < sizeof(ucc_ext_ucx_context_t)) {
        tl_warn(ctx->super.super.lib,
                "ext ucx context: desc size %zu < %zu, using own ucp_context",
                res->desc_size, sizeof(ucc_ext_ucx_context_t));
        return UCC_OK;
    }

    desc = (const ucc_ext_ucx_context_t *) res->desc;
    if (NULL == desc->ucp_context) {
        tl_warn(ctx->super.super.lib,
                "ext ucx context: ucp_context is NULL, using own ucp_context");
        return UCC_OK;
    }

    missing = required_features & ~desc->ucp_features;
    if (missing != 0) {
        tl_warn(ctx->super.super.lib,
                "ext ucx context %p is missing features 0x%lx (required 0x%lx),"
                " using own ucp_context", desc->ucp_context, missing,
                required_features);
        return UCC_OK;
    }

    if ((params->thread_mode == UCC_THREAD_MULTIPLE) &&
        ! (desc->flags & UCC_EXT_UCX_CTX_FLAG_MT_WORKERS_SHARED)) {
        tl_warn(ctx->super.super.lib,
                "ext ucx context %p was not created with mt_workers_shared,"
                " thread mode is multiple, using own ucp_context",
                desc->ucp_context);
        return UCC_OK;
    }

    *ucp_ctx_out          = (ucp_context_h) desc->ucp_context;
    ctx->ext.ctx_borrowed = 1;
    ctx->ext.adopted_bits |= UCC_BIT(index);
    tl_debug(ctx->super.super.lib,
             "using external ucp_context %p (features 0x%lx, flags 0x%lx)",
             desc->ucp_context, desc->ucp_features, desc->flags);
    return UCC_OK;
}

void ucc_tl_ucp_ext_find_mem_resolver(const ucc_base_context_params_t *params,
                                      ucc_tl_ucp_context_t *ctx)
{
    const ucc_ext_ucx_mem_resolver_t *desc;
    const ucc_ext_resource_t         *res;
    uint32_t                          n_eps, n_segments;
    int                               index;

    /* An application-packed rkey is only valid on an endpoint of the context
       that packed it, so the resolver requires a borrowed context. */
    if (! ctx->ext.ctx_borrowed ||
        ! (params->params.mask & UCC_CONTEXT_PARAM_FIELD_OOB)) {
        return;
    }

    res = ucc_tl_ucp_ext_find(params, UCC_EXT_UCX_MEM_RESOLVER, &index);
    if (NULL == res) {
        return;
    }

    if (res->desc_size < sizeof(ucc_ext_ucx_mem_resolver_t)) {
        tl_warn(ctx->super.super.lib,
                "ext ucx mem resolver: desc size %zu < %zu, ignored",
                res->desc_size, sizeof(ucc_ext_ucx_mem_resolver_t));
        return;
    }

    desc = (const ucc_ext_ucx_mem_resolver_t *) res->desc;
    if (NULL == desc->remote_key) {
        tl_warn(ctx->super.super.lib,
                "ext ucx mem resolver: remote_key is NULL, ignored");
        return;
    }

    n_segments = desc->n_segments;
    if ((0 == n_segments) || (n_segments > UCC_TL_UCP_EXT_MAX_SEGMENTS)) {
        tl_warn(ctx->super.super.lib,
                "ext ucx mem resolver: n_segments %u not in [1:%d], ignored",
                n_segments, UCC_TL_UCP_EXT_MAX_SEGMENTS);
        return;
    }

    n_eps = params->params.oob.n_oob_eps;
    if (0 == n_eps) {
        tl_warn(ctx->super.super.lib,
                "ext ucx mem resolver: n_oob_eps is 0, ignored");
        return;
    }

    ctx->ext.rkeys =
        (ucp_rkey_h *) ucc_calloc((size_t) n_eps * n_segments,
                                  sizeof(ucp_rkey_h), "tl_ucp_ext_rkeys");
    if (NULL == ctx->ext.rkeys) {
        tl_warn(ctx->super.super.lib,
                "ext ucx mem resolver: failed to allocate rkey cache for %u eps"
                " x %u segments, ignored", n_eps, n_segments);
        return;
    }

    ctx->ext.mem          = *desc;
    ctx->ext.n_eps        = n_eps;
    ctx->ext.adopted_bits |= UCC_BIT(index);
    tl_debug(ctx->super.super.lib,
             "using external ucx mem resolver %p (arg %p, %u eps, %u segments)",
             (void *) desc->remote_key, desc->arg, n_eps, n_segments);
}

ucc_status_t ucc_tl_ucp_ext_resolve(ucc_tl_ucp_context_t *ctx, ucp_ep_h ep,
                                    ucc_rank_t ctx_rank, void *va,
                                    uint64_t *rva, ucp_rkey_h *rkey)
{
    uint32_t    n_segments = ctx->ext.mem.n_segments;
    ucp_rkey_h *slot;
    ucs_status_t ucs_status;
    const void *packed;
    uint32_t    segment;
    size_t      index;
    ucc_status_t status;

    if (NULL == ctx->ext.mem.remote_key) {
        return UCC_ERR_NOT_FOUND;
    }

    if ((ctx_rank < 0) || (ctx_rank >= (ucc_rank_t) ctx->ext.n_eps)) {
        tl_error(ctx->super.super.lib,
                 "ext ucx mem resolver: ctx rank %d out of range [0:%u)",
                 ctx_rank, ctx->ext.n_eps);
        return UCC_ERR_INVALID_PARAM;
    }

    status = ctx->ext.mem.remote_key(ctx->ext.mem.arg, (uint64_t) ctx_rank, va,
                                     rva, &packed, &segment);
    if (UCC_OK != status) {
        return status;
    }

    if (segment >= n_segments) {
        tl_error(ctx->super.super.lib,
                 "ext ucx mem resolver returned segment %u >= n_segments %u",
                 segment, n_segments);
        return UCC_ERR_INVALID_PARAM;
    }

    if (NULL == packed) {
        tl_error(ctx->super.super.lib,
                 "ext ucx mem resolver returned NULL packed rkey for va %p",
                 va);
        return UCC_ERR_INVALID_PARAM;
    }

    index = (size_t) ctx_rank * n_segments + segment;
    slot  = &ctx->ext.rkeys[index];
    if (NULL == *slot) {
        ucs_status = ucp_ep_rkey_unpack(ep, packed, slot);
        if (UCS_OK != ucs_status) {
            tl_error(ctx->super.super.lib,
                     "failed to unpack external rkey for rank %d segment %u: %s",
                     ctx_rank, segment, ucs_status_string(ucs_status));
            *slot = NULL;
            return ucs_status_to_ucc_status(ucs_status);
        }
    }

    *rkey = *slot;
    return UCC_OK;
}

void ucc_tl_ucp_ext_cleanup(ucc_tl_ucp_context_t *ctx)
{
    size_t n, i;

    if (NULL == ctx->ext.rkeys) {
        return;
    }

    n = (size_t) ctx->ext.n_eps * ctx->ext.mem.n_segments;
    for (i = 0; i < n; i++) {
        if (NULL != ctx->ext.rkeys[i]) {
            ucp_rkey_destroy(ctx->ext.rkeys[i]);
            ctx->ext.rkeys[i] = NULL;
        }
    }
    ucc_free(ctx->ext.rkeys);
    ctx->ext.rkeys           = NULL;
    ctx->ext.n_eps           = 0;
    ctx->ext.mem.remote_key  = NULL;
    ctx->ext.mem.arg         = NULL;
    ctx->ext.mem.n_segments  = 0;
}
